use std::sync::Arc;
use std::time::Duration;

use opendal::{HttpTransporter, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;

use crate::dns::{CachingDnsResolver, DEFAULT_DNS_CACHE_TTL};
use crate::{Error, Result};

const DEFAULT_POOL_MAX_IDLE_PER_HOST: usize = 256;
const DEFAULT_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
const DEFAULT_TCP_KEEPALIVE: Duration = Duration::from_secs(30);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Settings for building an HTTP transport tuned for high-bandwidth, high-RTT
/// (high-BDP) object storage transfers.
///
/// OpenDAL's default `reqwest` client negotiates HTTP/2 via ALPN when the
/// server supports it. Over high-RTT WAN links, HTTP/2 multiplexes concurrent
/// object range reads onto a single TCP connection governed by small
/// flow-control windows and TCP head-of-line blocking, which severely caps
/// throughput. Forcing HTTP/1.1 (`http1_only: true`) with a large keep-alive
/// connection pool allows every concurrent range read to use its own TCP
/// connection and congestion window while avoiding repeated TLS handshakes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HttpTransportConfig {
    /// Force HTTP/1.1 instead of negotiating HTTP/2 via ALPN (`true` by default).
    pub http1_only: bool,
    /// Maximum idle keep-alive connections cached per host (`256` by default).
    pub pool_max_idle_per_host: usize,
    /// How long idle pooled connections stay open (`90s` by default).
    pub pool_idle_timeout: Duration,
    /// Disable Nagle's algorithm via `TCP_NODELAY` (`true` by default).
    pub tcp_nodelay: bool,
    /// TCP keep-alive probe interval (`Some(30s)` by default).
    pub tcp_keepalive: Option<Duration>,
    /// TCP connect timeout (`Some(10s)` by default).
    pub connect_timeout: Option<Duration>,
    /// In-process DNS cache TTL (`Some(300s)` by default).
    ///
    /// When `Some(ttl)`, configures a [`CachingDnsResolver`] with singleflight
    /// coalescing, multi-IP round-robin rotation, and stale-while-error
    /// fallback. Set to `None` to use `reqwest`'s default system resolver.
    pub dns_cache_ttl: Option<Duration>,
}

impl Default for HttpTransportConfig {
    fn default() -> Self {
        Self {
            http1_only: true,
            pool_max_idle_per_host: DEFAULT_POOL_MAX_IDLE_PER_HOST,
            pool_idle_timeout: DEFAULT_POOL_IDLE_TIMEOUT,
            tcp_nodelay: true,
            tcp_keepalive: Some(DEFAULT_TCP_KEEPALIVE),
            connect_timeout: Some(DEFAULT_CONNECT_TIMEOUT),
            dns_cache_ttl: Some(DEFAULT_DNS_CACHE_TTL),
        }
    }
}

impl HttpTransportConfig {
    /// Apply these transport settings to a caller-supplied `reqwest::ClientBuilder`
    /// (for example, one already configured with custom mTLS certificates).
    pub fn apply(&self, mut builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        if self.http1_only {
            builder = builder.http1_only();
        }
        builder = builder
            .pool_max_idle_per_host(self.pool_max_idle_per_host)
            .pool_idle_timeout(self.pool_idle_timeout)
            .tcp_nodelay(self.tcp_nodelay)
            .tcp_keepalive(self.tcp_keepalive);
        if let Some(connect_timeout) = self.connect_timeout {
            builder = builder.connect_timeout(connect_timeout);
        }
        if let Some(dns_cache_ttl) = self.dns_cache_ttl {
            builder = builder.dns_resolver(Arc::new(CachingDnsResolver::new(dns_cache_ttl)));
        }
        builder
    }

    /// Build a configured `reqwest::Client`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Storage`] if `reqwest` fails to initialize the client.
    pub fn build_client(&self) -> Result<reqwest::Client> {
        self.apply(reqwest::Client::builder()).build().map_err(|e| {
            Error::Storage(
                opendal::Error::new(
                    opendal::ErrorKind::ConfigInvalid,
                    "build high-throughput HTTP client",
                )
                .set_source(e),
            )
        })
    }

    /// Build an OpenDAL [`HttpTransporter`] using these settings.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Storage`] if `reqwest` fails to initialize the client.
    pub fn build_transport(&self) -> Result<HttpTransporter> {
        Ok(HttpTransporter::new(ReqwestTransport::new(
            self.build_client()?,
        )))
    }
}

/// Attach a caller-built `reqwest::Client` as the HTTP transport of an OpenDAL [`Operator`].
///
/// Useful when combining [`HttpTransportConfig::apply`] with custom TLS / mTLS
/// client settings without depending directly on `opendal-http-transport-reqwest`.
pub fn with_reqwest_client(operator: Operator, client: reqwest::Client) -> Operator {
    let transport = HttpTransporter::new(ReqwestTransport::new(client));
    let context = operator.base_context().with_http_transport(transport);
    operator.with_context(context)
}

/// Attach a high-throughput HTTP transport configured with `config` to an OpenDAL [`Operator`].
///
/// # Errors
///
/// Returns [`Error::Storage`] if `reqwest` fails to initialize the client.
pub fn with_http_transport(operator: Operator, config: &HttpTransportConfig) -> Result<Operator> {
    let client = config.build_client()?;
    Ok(with_reqwest_client(operator, client))
}
