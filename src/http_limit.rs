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
    budget: Arc<Semaphore>,
    stats: Option<Stats>,
}

impl HttpConcurrencyLimitLayer {
    pub fn new(max_ongoing_http_requests: usize) -> Result<Self> {
        let limit = validate_limit("max_ongoing_http_requests", max_ongoing_http_requests)?.get();
        Ok(Self {
            budget: Arc::new(Semaphore::new(limit)),
            stats: None,
        })
    }

    pub(crate) fn with_stats(mut self, stats: Stats) -> Self {
        self.stats = Some(stats);
        self
    }

    #[cfg(feature = "s3-multipart-resume")]
    pub(crate) async fn acquire(&self) -> (tokio::sync::SemaphorePermit<'_>, Option<Activity>) {
        let permit = self
            .budget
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
            budget: self.budget.clone(),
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

struct LimitedTransport {
    inner: HttpTransporter,
    budget: Arc<Semaphore>,
    stats: Option<Stats>,
    retry_at: Mutex<Option<Instant>>,
}

impl LimitedTransport {
    async fn acquire_slot(&self) -> OwnedSemaphorePermit {
        loop {
            let permit = self
                .budget
                .clone()
                .acquire_owned()
                .await
                .expect("private semaphore is never closed");
            let retry_at = *self.retry_at.lock().expect("retry-after lock poisoned");
            let Some(deadline) = retry_at.filter(|deadline| *deadline > Instant::now()) else {
                return permit;
            };
            // Do not occupy any HTTP slot while this client waits for Retry-After.
            drop(permit);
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
    slot: Option<OwnedSemaphorePermit>,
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
