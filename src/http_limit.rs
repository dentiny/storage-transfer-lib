use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use futures_util::Stream;
use http::header::RETRY_AFTER;
use http::{HeaderValue, Request, Response, StatusCode};
use opendal::raw::{Layer, Servicer};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep_until};

use crate::Result;
use crate::config::validate_limit;
use crate::stats::{Activity, Stats};

#[derive(Clone, Debug)]
pub struct HttpConcurrencyLimitLayer {
    /// Engine-wide HTTP concurrency budget shared across source and destination.
    shared_budget: Arc<Semaphore>,
    /// Optional tighter cap applied to one side (e.g. capping source reads below
    /// `shared_budget` so destination writes always have reserved headroom).
    side_cap: Option<Arc<Semaphore>>,
    stats: Option<Stats>,
}

impl HttpConcurrencyLimitLayer {
    pub fn new(max_ongoing_http_requests: usize) -> Result<Self> {
        let limit = validate_limit("max_ongoing_http_requests", max_ongoing_http_requests)?.get();
        Ok(Self {
            shared_budget: Arc::new(Semaphore::new(limit)),
            side_cap: None,
            stats: None,
        })
    }

    pub(crate) fn with_stats(mut self, stats: Stats) -> Self {
        self.stats = Some(stats);
        self
    }

    /// Derive a layer that shares `shared_budget` while capping this side to at
    /// most `max_requests` concurrent requests.
    pub(crate) fn with_side_cap(&self, max_requests: usize) -> Self {
        let mut derived = self.clone();
        derived.side_cap = Some(Arc::new(Semaphore::new(max_requests.max(1))));
        derived
    }

    #[cfg(feature = "s3-multipart-resume")]
    pub(crate) async fn acquire(&self) -> (tokio::sync::SemaphorePermit<'_>, Option<Activity>) {
        let permit = self
            .shared_budget
            .acquire()
            .await
            .expect("private semaphore is never closed");
        let activity = self
            .stats
            .as_ref()
            .map(|stats| stats.track(|s| &mut s.ongoing_http_requests));
        (permit, activity)
    }

    pub fn wrap(&self, inner: HttpTransporter) -> HttpTransporter {
        HttpTransporter::new(LimitedTransport {
            inner,
            shared_budget: self.shared_budget.clone(),
            side_cap: self.side_cap.clone(),
            stats: self.stats.clone(),
            retry_at: Mutex::new(None),
        })
    }
}

impl Layer for HttpConcurrencyLimitLayer {
    fn apply_context(&self, _service: Servicer, inner: OperationContext) -> OperationContext {
        inner.with_http_transport(self.wrap(inner.http_transport().clone()))
    }
}

/// Admitted HTTP request slot holding a permit from the engine-wide budget and,
/// when capped on one side, a permit from that side's sub-budget.
struct HttpSlot {
    _shared: OwnedSemaphorePermit,
    _side: Option<OwnedSemaphorePermit>,
}

struct LimitedTransport {
    inner: HttpTransporter,
    shared_budget: Arc<Semaphore>,
    side_cap: Option<Arc<Semaphore>>,
    stats: Option<Stats>,
    retry_at: Mutex<Option<Instant>>,
}

impl LimitedTransport {
    async fn acquire_slot(&self) -> HttpSlot {
        loop {
            // Acquire the tighter side cap before the shared budget so a capped
            // side never holds a shared slot while waiting on its own cap.
            let side = match &self.side_cap {
                Some(cap) => Some(
                    cap.clone()
                        .acquire_owned()
                        .await
                        .expect("private semaphore is never closed"),
                ),
                None => None,
            };
            let shared = self
                .shared_budget
                .clone()
                .acquire_owned()
                .await
                .expect("private semaphore is never closed");
            let slot = HttpSlot {
                _shared: shared,
                _side: side,
            };
            let retry_at = *self.retry_at.lock().expect("retry-after lock poisoned");
            let Some(deadline) = retry_at.filter(|deadline| *deadline > Instant::now()) else {
                return slot;
            };
            // Do not occupy any HTTP slot while this client waits for Retry-After.
            drop(slot);
            sleep_until(deadline).await;
        }
    }
}

impl HttpTransport for LimitedTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let slot = self.acquire_slot().await;
        let activity = self
            .stats
            .as_ref()
            .map(|stats| stats.track(|stats| &mut stats.ongoing_http_requests));
        let response = self.inner.fetch(request).await?;
        if let Some(deadline) = retry_after_deadline(&response) {
            let mut retry_at = self.retry_at.lock().expect("retry-after lock poisoned");
            *retry_at = (*retry_at).max(Some(deadline));
        }
        let (parts, body) = response.into_parts();
        let body = body.map_inner(|stream| {
            Box::new(PermitStream {
                inner: Some(stream),
                activity,
                slot: Some(slot),
            })
        });
        Ok(Response::from_parts(parts, body))
    }
}

fn retry_after_deadline(response: &Response<HttpBody>) -> Option<Instant> {
    let status = response.status();
    if status != StatusCode::TOO_MANY_REQUESTS && status != StatusCode::SERVICE_UNAVAILABLE {
        return None;
    }

    let value = response.headers().get(RETRY_AFTER)?;
    let delay = retry_after_delay(value, SystemTime::now())?;
    Instant::now().checked_add(delay)
}

fn retry_after_delay(value: &HeaderValue, now: SystemTime) -> Option<Duration> {
    let value = value.to_str().ok()?.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return value.parse().ok().map(Duration::from_secs);
    }
    let date = httpdate::parse_http_date(value).ok()?;
    Some(date.duration_since(now).unwrap_or_default())
}

// Field order ensures cancellation drops the underlying body before releasing
// admission to the next request. EOF/error also explicitly tears it down first.
struct PermitStream<S> {
    inner: Option<S>,
    activity: Option<Activity>,
    slot: Option<HttpSlot>,
}

impl<S> Stream for PermitStream<S>
where
    S: Stream<Item = opendal::Result<Buffer>> + Unpin,
{
    type Item = opendal::Result<Buffer>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        let result = Pin::new(inner).poll_next(cx);
        if matches!(result, Poll::Ready(None | Some(Err(_)))) {
            this.inner.take();
            this.activity.take();
            this.slot.take();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_accepts_http_dates() {
        let now = httpdate::parse_http_date("Fri, 31 Dec 1999 23:59:55 GMT").unwrap();
        let future = HeaderValue::from_static("Fri, 31 Dec 1999 23:59:59 GMT");
        let expired = HeaderValue::from_static("Fri, 31 Dec 1999 23:59:50 GMT");
        assert_eq!(
            retry_after_delay(&future, now),
            Some(Duration::from_secs(4))
        );
        assert_eq!(retry_after_delay(&expired, now), Some(Duration::ZERO));
    }
}
