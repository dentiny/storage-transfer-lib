use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use futures_util::Stream;
use http::header::RETRY_AFTER;
use http::uri::{Authority, Scheme};
use http::{HeaderValue, Request, Response, StatusCode, Uri};
use opendal::raw::{Layer, Servicer};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep_until};

use crate::Result;
use crate::config::validate_limit;
use crate::stats::{Activity, Stats};

#[derive(Clone, Debug)]
pub struct HttpConcurrencyLimitLayer {
    semaphore: Arc<Semaphore>,
    stats: Option<Stats>,
    retry_after: Arc<Mutex<HashMap<(Scheme, Authority), Instant>>>,
}

impl HttpConcurrencyLimitLayer {
    pub fn new(max_ongoing_http_requests: usize) -> Result<Self> {
        let limit = validate_limit("max_ongoing_http_requests", max_ongoing_http_requests)?.get();
        Ok(Self {
            semaphore: Arc::new(Semaphore::new(limit)),
            stats: None,
            retry_after: Arc::default(),
        })
    }

    pub(crate) fn with_stats(mut self, stats: Stats) -> Self {
        self.stats = Some(stats);
        self
    }

    pub fn wrap(&self, inner: HttpTransporter) -> HttpTransporter {
        HttpTransporter::new(LimitedTransport {
            inner,
            semaphore: self.semaphore.clone(),
            stats: self.stats.clone(),
            retry_after: self.retry_after.clone(),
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
    semaphore: Arc<Semaphore>,
    stats: Option<Stats>,
    retry_after: Arc<Mutex<HashMap<(Scheme, Authority), Instant>>>,
}

impl HttpTransport for LimitedTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let origin = http_origin(request.uri());
        let permit = loop {
            let permit = self
                .semaphore
                .clone()
                .acquire_owned()
                .await
                .expect("private semaphore is never closed");
            let deadline = origin.as_ref().and_then(|origin| {
                let mut deadlines = self.retry_after.lock().expect("retry-after lock poisoned");
                let deadline = *deadlines.get(origin)?;
                if deadline <= Instant::now() {
                    deadlines.remove(origin);
                    return None;
                }
                Some(deadline)
            });
            let Some(deadline) = deadline else {
                break permit;
            };
            // Recheck after admission in case another response extended the cooldown.
            drop(permit);
            sleep_until(deadline).await;
        };
        let activity = self
            .stats
            .as_ref()
            .map(|stats| stats.track(|stats| &mut stats.ongoing_http_requests));
        let response = self.inner.fetch(request).await?;
        if matches!(
            response.status(),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ) && let Some(origin) = origin
            && let Some(value) = response.headers().get(RETRY_AFTER)
            && let Some(delay) = retry_after_delay(value, SystemTime::now())
            && let Some(deadline) = Instant::now().checked_add(delay)
        {
            let mut deadlines = self.retry_after.lock().expect("retry-after lock poisoned");
            deadlines
                .entry(origin)
                .and_modify(|existing| *existing = (*existing).max(deadline))
                .or_insert(deadline);
        }
        let (parts, body) = response.into_parts();
        let body = body.map_inner(|stream| {
            Box::new(PermitStream {
                inner: Some(stream),
                activity,
                permit: Some(permit),
            })
        });
        Ok(Response::from_parts(parts, body))
    }
}

fn http_origin(uri: &Uri) -> Option<(Scheme, Authority)> {
    Some((uri.scheme()?.clone(), uri.authority()?.clone()))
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
    permit: Option<OwnedSemaphorePermit>,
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
            this.permit.take();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_accepts_delay_seconds_and_http_dates() {
        let now = httpdate::parse_http_date("Fri, 31 Dec 1999 23:59:55 GMT").unwrap();
        let delay = |value| retry_after_delay(&HeaderValue::from_static(value), now);
        assert_eq!(delay("5"), Some(Duration::from_secs(5)));
        assert_eq!(
            delay("Fri, 31 Dec 1999 23:59:59 GMT"),
            Some(Duration::from_secs(4))
        );
        assert_eq!(delay("Fri, 31 Dec 1999 23:59:50 GMT"), Some(Duration::ZERO));
        assert_eq!(delay("-1"), None);
        assert_eq!(delay("+5"), None);
        assert_eq!(delay("18446744073709551616"), None);
    }
}
