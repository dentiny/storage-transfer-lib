use std::time::Duration;

use opendal::{HttpTransporter, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_default_high_throughput_transport() {
        let config = HttpTransportConfig::default();
        assert!(config.http1_only);
        assert_eq!(config.pool_max_idle_per_host, 256);
        assert_eq!(config.pool_idle_timeout, Duration::from_secs(90));
        assert!(config.tcp_nodelay);
        assert_eq!(config.tcp_keepalive, Some(Duration::from_secs(30)));
        assert_eq!(config.connect_timeout, Some(Duration::from_secs(10)));
        config.build_transport().expect("default transport builds");
    }

    #[test]
    fn applies_settings_to_custom_builder() {
        let config = HttpTransportConfig {
            pool_max_idle_per_host: 64,
            connect_timeout: None,
            ..HttpTransportConfig::default()
        };
        let client = config
            .apply(reqwest::Client::builder().user_agent("storage-transfer-test"))
            .build()
            .expect("custom client builds");
        drop(client);
    }
}
