use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use tokio::sync::watch;

/// Default time-to-live for cached DNS records (`5` minutes).
pub const DEFAULT_DNS_CACHE_TTL: Duration = Duration::from_secs(300);

/// Maximum cooldown before retrying an upstream refresh after serving a stale
/// cached entry due to a DNS lookup error.
const MAX_STALE_RETRY_COOLDOWN: Duration = Duration::from_secs(30);

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type LookupFuture = Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>>;
type LookupFn = Arc<dyn Fn(String) -> LookupFuture + Send + Sync>;
type InFlightResult = Option<Result<(), String>>;

struct CacheEntry {
    addrs: Arc<[SocketAddr]>,
    expires_at: Instant,
    next_index: AtomicUsize,
}

impl CacheEntry {
    fn rotated_addrs(&self) -> Vec<SocketAddr> {
        let mut addrs = self.addrs.to_vec();
        if addrs.len() > 1 {
            let offset = self.next_index.fetch_add(1, Ordering::Relaxed) % addrs.len();
            addrs.rotate_left(offset);
        }
        addrs
    }
}

struct Inner {
    ttl: Duration,
    stale_while_error: bool,
    entries: RwLock<HashMap<String, CacheEntry>>,
    in_flight: Mutex<HashMap<String, watch::Receiver<InFlightResult>>>,
    lookup: LookupFn,
}

struct InFlightGuard<'a> {
    in_flight: &'a Mutex<HashMap<String, watch::Receiver<InFlightResult>>>,
    host: String,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(&self.host);
    }
}

fn system_lookup(host: String) -> LookupFuture {
    Box::pin(async move {
        tokio::task::spawn_blocking(move || {
            (host.as_str(), 0u16)
                .to_socket_addrs()
                .map(|iter| iter.collect::<Vec<_>>())
        })
        .await
        .map_err(|err| io::Error::other(format!("DNS lookup task failed: {err}")))?
    })
}

/// In-process caching DNS resolver for `reqwest` HTTP clients.
///
/// Designed for high-concurrency object storage transfers where opening large
/// HTTP/1.1 connection pools against a single S3 endpoint would otherwise flood
/// cluster DNS (e.g., CoreDNS / `ndots:5` search-domain amplification):
///
/// - **TTL cache**: serves resolved `SocketAddr`s from memory for `ttl`.
/// - **Singleflight coalescing**: concurrent cache misses for the same host
///   share a single upstream lookup instead of stampeding DNS.
/// - **Round-robin rotation**: rotates multi-IP answers across connections so
///   traffic spreads evenly across multi-VIP S3 endpoints.
/// - **Stale-while-error fallback** (enabled by default): if an upstream DNS
///   refresh fails after TTL expiry, continues serving the last-known-good
///   cached addresses and backs off refresh probes.
#[derive(Clone)]
pub struct CachingDnsResolver {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for CachingDnsResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachingDnsResolver")
            .field("ttl", &self.inner.ttl)
            .field("stale_while_error", &self.inner.stale_while_error)
            .finish()
    }
}

impl Default for CachingDnsResolver {
    fn default() -> Self {
        Self::new(DEFAULT_DNS_CACHE_TTL)
    }
}

impl CachingDnsResolver {
    /// Create a new caching DNS resolver with the given cache `ttl` and
    /// stale-while-error fallback enabled.
    #[must_use]
    pub fn new(ttl: Duration) -> Self {
        Self::with_lookup(ttl, true, Arc::new(system_lookup))
    }

    /// Configure whether stale cached addresses are served when an upstream DNS
    /// refresh fails (`true` by default).
    #[must_use]
    pub fn with_stale_while_error(self, enabled: bool) -> Self {
        Self::with_lookup(self.inner.ttl, enabled, Arc::clone(&self.inner.lookup))
    }

    fn with_lookup(ttl: Duration, stale_while_error: bool, lookup: LookupFn) -> Self {
        Self {
            inner: Arc::new(Inner {
                ttl,
                stale_while_error,
                entries: RwLock::new(HashMap::new()),
                in_flight: Mutex::new(HashMap::new()),
                lookup,
            }),
        }
    }

    /// Remove all cached DNS entries.
    pub fn clear(&self) {
        let mut entries = self
            .inner
            .entries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        entries.clear();
    }
}

impl Inner {
    fn get_fresh(&self, host: &str, now: Instant) -> Option<Vec<SocketAddr>> {
        let entries = self
            .entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = entries.get(host)?;
        if now < entry.expires_at {
            Some(entry.rotated_addrs())
        } else {
            None
        }
    }

    fn get_any(&self, host: &str) -> Option<Vec<SocketAddr>> {
        let entries = self
            .entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        entries.get(host).map(CacheEntry::rotated_addrs)
    }

    fn store_fresh(&self, host: &str, addrs: Vec<SocketAddr>, now: Instant) -> Vec<SocketAddr> {
        let entry = CacheEntry {
            addrs: Arc::from(addrs),
            expires_at: now + self.ttl,
            next_index: AtomicUsize::new(0),
        };
        let rotated = entry.rotated_addrs();
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        entries.insert(host.to_owned(), entry);
        rotated
    }

    fn extend_stale(&self, host: &str, now: Instant) -> Option<Vec<SocketAddr>> {
        let cooldown = self.ttl.min(MAX_STALE_RETRY_COOLDOWN);
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = entries.get_mut(host)?;
        entry.expires_at = now + cooldown;
        Some(entry.rotated_addrs())
    }

    async fn resolve_host(&self, host: String) -> Result<Addrs, BoxError> {
        let now = Instant::now();
        if let Some(addrs) = self.get_fresh(&host, now) {
            return Ok(Box::new(addrs.into_iter()));
        }

        loop {
            let role = {
                let mut inflight = self
                    .in_flight
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let now = Instant::now();
                if let Some(addrs) = self.get_fresh(&host, now) {
                    return Ok(Box::new(addrs.into_iter()));
                }
                if let Some(rx) = inflight.get(&host) {
                    Err(rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    inflight.insert(host.clone(), rx);
                    Ok(tx)
                }
            };

            match role {
                Err(mut rx) => {
                    let wait_res = rx.wait_for(|v| v.is_some()).await;
                    match wait_res {
                        Ok(val) => match val.as_ref() {
                            Some(Ok(())) => {
                                if let Some(addrs) = self.get_any(&host) {
                                    return Ok(Box::new(addrs.into_iter()));
                                }
                            }
                            Some(Err(msg)) => {
                                return Err(Box::new(io::Error::other(msg.clone())));
                            }
                            None => {}
                        },
                        Err(_) => {
                            // Leader was cancelled before completing; retry loop.
                        }
                    }
                }
                Ok(tx) => {
                    let _guard = InFlightGuard {
                        in_flight: &self.in_flight,
                        host: host.clone(),
                    };
                    let lookup_res = (self.lookup)(host.clone()).await;
                    let now = Instant::now();
                    match lookup_res {
                        Ok(addrs) if !addrs.is_empty() => {
                            let rotated = self.store_fresh(&host, addrs, now);
                            let _ = tx.send(Some(Ok(())));
                            return Ok(Box::new(rotated.into_iter()));
                        }
                        Ok(_) => {
                            let err_msg = format!("DNS lookup for '{host}' returned no addresses");
                            if self.stale_while_error
                                && let Some(stale) = self.extend_stale(&host, now)
                            {
                                let _ = tx.send(Some(Ok(())));
                                return Ok(Box::new(stale.into_iter()));
                            }
                            let _ = tx.send(Some(Err(err_msg.clone())));
                            return Err(Box::new(io::Error::new(io::ErrorKind::NotFound, err_msg)));
                        }
                        Err(err) => {
                            if self.stale_while_error
                                && let Some(stale) = self.extend_stale(&host, now)
                            {
                                let _ = tx.send(Some(Ok(())));
                                return Ok(Box::new(stale.into_iter()));
                            }
                            let err_msg = err.to_string();
                            let _ = tx.send(Some(Err(err_msg)));
                            return Err(Box::new(err));
                        }
                    }
                }
            }
        }
    }
}

impl Resolve for CachingDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let inner = Arc::clone(&self.inner);
        let host = name.as_str().to_owned();
        Box::pin(async move { inner.resolve_host(host).await })
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};
    use std::str::FromStr;
    use std::sync::atomic::AtomicBool;

    use super::*;

    fn addr(last_octet: u8) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 12, 1, last_octet)), 0)
    }

    fn make_name(host: &str) -> Name {
        Name::from_str(host).expect("valid host name")
    }

    #[tokio::test]
    async fn caches_lookup_within_ttl() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        let resolver = CachingDnsResolver::with_lookup(
            Duration::from_secs(60),
            true,
            Arc::new(move |_host| {
                let calls = Arc::clone(&calls_clone);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(vec![addr(208)])
                })
            }),
        );

        let first: Vec<_> = resolver
            .resolve(make_name("s3.example.internal"))
            .await
            .unwrap()
            .collect();
        let second: Vec<_> = resolver
            .resolve(make_name("s3.example.internal"))
            .await
            .unwrap()
            .collect();

        assert_eq!(first, vec![addr(208)]);
        assert_eq!(second, vec![addr(208)]);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn rotates_multiple_addresses_round_robin() {
        let resolver = CachingDnsResolver::with_lookup(
            Duration::from_secs(60),
            true,
            Arc::new(|_host| Box::pin(async { Ok(vec![addr(208), addr(209), addr(210)]) })),
        );

        let r1: Vec<_> = resolver
            .resolve(make_name("vast.example.internal"))
            .await
            .unwrap()
            .collect();
        let r2: Vec<_> = resolver
            .resolve(make_name("vast.example.internal"))
            .await
            .unwrap()
            .collect();
        let r3: Vec<_> = resolver
            .resolve(make_name("vast.example.internal"))
            .await
            .unwrap()
            .collect();

        assert_eq!(r1, vec![addr(208), addr(209), addr(210)]);
        assert_eq!(r2, vec![addr(209), addr(210), addr(208)]);
        assert_eq!(r3, vec![addr(210), addr(208), addr(209)]);
    }

    #[tokio::test]
    async fn coalesces_concurrent_lookups_singleflight() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        let resolver = CachingDnsResolver::with_lookup(
            Duration::from_secs(60),
            true,
            Arc::new(move |_host| {
                let calls = Arc::clone(&calls_clone);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    Ok(vec![addr(208), addr(209)])
                })
            }),
        );

        let mut handles = Vec::new();
        for _ in 0..16 {
            let r = resolver.clone();
            handles.push(tokio::spawn(async move {
                r.resolve(make_name("burst.example.internal"))
                    .await
                    .unwrap()
                    .collect::<Vec<_>>()
            }));
        }

        for h in handles {
            let res = h.await.unwrap();
            assert_eq!(res.len(), 2);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn refreshes_after_ttl_expiry() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        let resolver = CachingDnsResolver::with_lookup(
            Duration::from_millis(25),
            true,
            Arc::new(move |_host| {
                let calls = Arc::clone(&calls_clone);
                Box::pin(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        Ok(vec![addr(208)])
                    } else {
                        Ok(vec![addr(209)])
                    }
                })
            }),
        );

        let first: Vec<_> = resolver
            .resolve(make_name("ttl.example.internal"))
            .await
            .unwrap()
            .collect();
        assert_eq!(first, vec![addr(208)]);

        tokio::time::sleep(Duration::from_millis(40)).await;

        let second: Vec<_> = resolver
            .resolve(make_name("ttl.example.internal"))
            .await
            .unwrap()
            .collect();
        assert_eq!(second, vec![addr(209)]);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn falls_back_to_stale_entry_on_lookup_error() {
        let fail = Arc::new(AtomicBool::new(false));
        let fail_clone = Arc::clone(&fail);
        let resolver = CachingDnsResolver::with_lookup(
            Duration::from_millis(25),
            true,
            Arc::new(move |_host| {
                let fail = Arc::clone(&fail_clone);
                Box::pin(async move {
                    if fail.load(Ordering::SeqCst) {
                        Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "upstream DNS timeout",
                        ))
                    } else {
                        Ok(vec![addr(208), addr(209)])
                    }
                })
            }),
        );

        let initial: Vec<_> = resolver
            .resolve(make_name("stale.example.internal"))
            .await
            .unwrap()
            .collect();
        assert_eq!(initial, vec![addr(208), addr(209)]);

        fail.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;

        let fallback: Vec<_> = resolver
            .resolve(make_name("stale.example.internal"))
            .await
            .unwrap()
            .collect();
        assert_eq!(fallback.len(), 2);
    }

    #[tokio::test]
    async fn returns_error_when_uncached_lookup_fails() {
        let resolver = CachingDnsResolver::with_lookup(
            Duration::from_secs(60),
            true,
            Arc::new(|_host| {
                Box::pin(async {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "upstream DNS timeout",
                    ))
                })
            }),
        );

        let res = resolver
            .resolve(make_name("missing.example.internal"))
            .await;
        assert!(res.is_err());
    }
}
