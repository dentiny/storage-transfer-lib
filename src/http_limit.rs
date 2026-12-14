use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use futures_util::Stream;
use http::header::RETRY_AFTER;
use http::{HeaderValue, Request, Response, StatusCode};
use opendal::raw::{Layer, Servicer};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

use crate::Result;
use crate::config::validate_limit;
use crate::stats::{Activity, Stats};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Priority {
    High,
    Low,
}

#[derive(Debug, Default)]
struct BudgetState {
    in_flight: usize,
    low_in_flight: usize,
    high_waiters: usize,
    low_waiters: usize,
}

#[derive(Debug)]
struct HttpBudget {
    max_total: usize,
    max_low: usize,
    state: Mutex<BudgetState>,
    high_notify: Notify,
    low_notify: Notify,
}

pub(crate) struct HttpPermit {
    budget: Arc<HttpBudget>,
    priority: Priority,
}

impl Drop for HttpPermit {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock().expect("http budget lock poisoned");
        state.in_flight -= 1;
        if self.priority == Priority::Low {
            state.low_in_flight -= 1;
        }
        self.budget.wake_locked(&state);
    }
}

impl HttpBudget {
    fn new(max_total: usize, max_low: usize) -> Self {
        Self {
            max_total,
            max_low: max_low.clamp(1, max_total),
            state: Mutex::new(BudgetState::default()),
            high_notify: Notify::new(),
            low_notify: Notify::new(),
        }
    }

    fn try_acquire_locked(&self, state: &mut BudgetState, priority: Priority) -> bool {
        if state.in_flight >= self.max_total {
            return false;
        }
        match priority {
            Priority::High => {
                state.in_flight += 1;
                true
            }
            Priority::Low => {
                if state.low_in_flight >= self.max_low || state.high_waiters > 0 {
                    return false;
                }
                state.in_flight += 1;
                state.low_in_flight += 1;
                true
            }
        }
    }

    fn wake_locked(&self, state: &BudgetState) {
        if state.in_flight >= self.max_total {
            return;
        }
        if state.high_waiters > 0 {
            self.high_notify.notify_one();
        } else if state.low_waiters > 0 && state.low_in_flight < self.max_low {
            self.low_notify.notify_one();
        }
    }

    async fn acquire(self: &Arc<Self>, priority: Priority) -> HttpPermit {
        struct WaitGuard<'a> {
            budget: &'a HttpBudget,
            priority: Priority,
            registered: bool,
        }
        impl Drop for WaitGuard<'_> {
            fn drop(&mut self) {
                if self.registered {
                    let mut state = self.budget.state.lock().expect("http budget lock poisoned");
                    match self.priority {
                        Priority::High => state.high_waiters -= 1,
                        Priority::Low => state.low_waiters -= 1,
                    }
                    self.budget.wake_locked(&state);
                }
            }
        }

        let notify = match priority {
            Priority::High => &self.high_notify,
            Priority::Low => &self.low_notify,
        };
        let mut guard = WaitGuard {
            budget: self,
            priority,
            registered: false,
        };

        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            {
                let mut state = self.state.lock().expect("http budget lock poisoned");
                if self.try_acquire_locked(&mut state, priority) {
                    if guard.registered {
                        match priority {
                            Priority::High => state.high_waiters -= 1,
                            Priority::Low => state.low_waiters -= 1,
                        }
                        guard.registered = false;
                    }
                    self.wake_locked(&state);
                    return HttpPermit {
                        budget: Arc::clone(self),
                        priority,
                    };
                }
                if !guard.registered {
                    match priority {
                        Priority::High => state.high_waiters += 1,
                        Priority::Low => state.low_waiters += 1,
                    }
                    guard.registered = true;
                }
                notified.as_mut().enable();
            }
            notified.await;
        }
    }
}

#[derive(Clone, Debug)]
pub struct HttpConcurrencyLimitLayer {
    budget: Arc<HttpBudget>,
    priority: Priority,
    stats: Option<Stats>,
}

impl HttpConcurrencyLimitLayer {
    pub fn new(max_ongoing_http_requests: usize) -> Result<Self> {
        let limit = validate_limit("max_ongoing_http_requests", max_ongoing_http_requests)?.get();
        Ok(Self {
            budget: Arc::new(HttpBudget::new(limit, limit)),
            priority: Priority::High,
            stats: None,
        })
    }

    pub(crate) fn with_low_priority_cap(
        max_ongoing_http_requests: usize,
        max_low_priority_requests: usize,
    ) -> Result<Self> {
        let limit = validate_limit("max_ongoing_http_requests", max_ongoing_http_requests)?.get();
        Ok(Self {
            budget: Arc::new(HttpBudget::new(limit, max_low_priority_requests)),
            priority: Priority::High,
            stats: None,
        })
    }

    pub(crate) fn with_stats(mut self, stats: Stats) -> Self {
        self.stats = Some(stats);
        self
    }

    /// Derive a low-priority layer sharing the same HTTP budget. Low-priority
    /// requests yield to waiting high-priority requests and respect `max_low`.
    pub(crate) fn low_priority(&self) -> Self {
        let mut derived = self.clone();
        derived.priority = Priority::Low;
        derived
    }

    #[cfg(feature = "s3-multipart-resume")]
    pub(crate) async fn acquire(&self) -> (HttpPermit, Option<Activity>) {
        let permit = self.budget.acquire(self.priority).await;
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
            priority: self.priority,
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
    budget: Arc<HttpBudget>,
    priority: Priority,
    stats: Option<Stats>,
    retry_at: Mutex<Option<Instant>>,
}

impl LimitedTransport {
    async fn acquire_slot(&self) -> HttpPermit {
        loop {
            let permit = self.budget.acquire(self.priority).await;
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
    slot: Option<HttpPermit>,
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
    use futures_util::poll;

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

    #[tokio::test]
    async fn high_priority_preempts_low_priority_and_cancels_cleanly() {
        // Total budget 2, low-priority cap 1 -> 1 slot always reserved for High.
        let budget = Arc::new(HttpBudget::new(2, 1));
        let low1 = budget.acquire(Priority::Low).await;

        // Second Low is blocked by max_low=1, while High acquires immediately.
        let mut low_waiter = Box::pin(budget.acquire(Priority::Low));
        assert!(poll!(&mut low_waiter).is_pending());
        let high1 = budget.acquire(Priority::High).await;

        // Budget is now full (2/2); queue a High waiter *after* the Low waiter.
        let mut high_waiter = Box::pin(budget.acquire(Priority::High));
        assert!(poll!(&mut high_waiter).is_pending());

        // Releasing low1 must wake High ahead of the earlier-queued Low waiter.
        drop(low1);
        let high2 = high_waiter.await;
        assert!(poll!(&mut low_waiter).is_pending());

        // Queue another High waiter and cancel it right after freeing a slot:
        // Low must still wake without losing the permit.
        let mut cancelled_high = Box::pin(budget.acquire(Priority::High));
        assert!(poll!(&mut cancelled_high).is_pending());
        drop(high1);
        drop(cancelled_high);
        let _low2 = low_waiter.await;
        drop(high2);
    }
}
