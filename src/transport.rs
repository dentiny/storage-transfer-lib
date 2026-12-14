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
    /// Use `reqwest`'s built-in `hickory-dns` async resolver with in-process
    /// DNS caching instead of the system `getaddrinfo` resolver (`true` by default).
    pub hickory_dns: bool,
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
            hickory_dns: true,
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
            .tcp_keepalive(self.tcp_keepalive)
            .hickory_dns(self.hickory_dns);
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

    /// Build an `aws-sdk-s3` [`SharedHttpClient`](aws_sdk_s3::config::SharedHttpClient)
    /// using these settings so [`crate::S3MultipartResume`] uses the same tuned
    /// HTTP/1.1 connection pool and DNS resolver as OpenDAL operators.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Storage`] if `reqwest` fails to initialize the client.
    #[cfg(feature = "s3-multipart-resume")]
    pub fn build_s3_http_client(&self) -> Result<aws_sdk_s3::config::SharedHttpClient> {
        Ok(s3_http_client(self.build_client()?))
    }
}

/// Wrap a caller-built `reqwest::Client` as an `aws-sdk-s3`
/// [`SharedHttpClient`](aws_sdk_s3::config::SharedHttpClient) so
/// [`crate::S3MultipartResume`] can share the same tuned client and connection
/// pool as OpenDAL operators.
#[cfg(feature = "s3-multipart-resume")]
pub fn s3_http_client(client: reqwest::Client) -> aws_sdk_s3::config::SharedHttpClient {
    use aws_sdk_s3::primitives::SdkBody;
    use aws_smithy_runtime_api::client::{
        http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
        orchestrator::{HttpRequest, HttpResponse},
        result::ConnectorError,
    };

    #[derive(Clone, Debug)]
    struct ReqwestConnector(reqwest::Client);

    impl HttpConnector for ReqwestConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let client = self.0.clone();
            HttpConnectorFuture::new(async move {
                let (parts, body) = request
                    .try_into_http1x()
                    .map_err(|e| ConnectorError::other(e.into(), None))?
                    .into_parts();
                let req = client
                    .request(parts.method, parts.uri.to_string())
                    .headers(parts.headers)
                    .body(reqwest::Body::wrap(body))
                    .build()
                    .map_err(|e| ConnectorError::other(e.into(), None))?;
                let resp = client.execute(req).await.map_err(|e| {
                    if e.is_timeout() {
                        ConnectorError::timeout(e.into())
                    } else {
                        ConnectorError::io(e.into())
                    }
                })?;
                let http_resp =
                    http::Response::<reqwest::Body>::from(resp).map(SdkBody::from_body_1_x);
                HttpResponse::try_from(http_resp).map_err(|e| ConnectorError::other(e.into(), None))
            })
        }
    }

    let connector = SharedHttpConnector::new(ReqwestConnector(client));
    http_client_fn(move |_, _| connector.clone())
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
