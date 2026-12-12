use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use opendal::Operator;
use opendal::layers::{RetryLayer, TimeoutLayer};
use tokio::sync::Semaphore;

use crate::{Error, ExistingPolicy, Result};

const DEFAULT_MAX_QUEUED_OBJECTS: usize = 1024;
const DEFAULT_MAX_ONGOING_HTTP_REQUESTS: usize = 64;
pub(crate) const DEFAULT_MAX_RETRY_DELAY: Duration = Duration::from_secs(15);
pub(crate) const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_MAX_RETRIES: usize = 8;
pub(crate) const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(500);

const MAX_LIST_PAGE_SIZE: usize = 1000;
const DEFAULT_LIST_CONCURRENCY: usize = 128;
const DEFAULT_COPY_CONCURRENCY: usize = 64;
const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
const DEFAULT_MAX_PARTS: NonZeroU64 = NonZeroU64::new(10_000).unwrap();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferLimits {
    max_queued_objects: NonZeroUsize,
    max_ongoing_http_requests: NonZeroUsize,
    list_concurrency: NonZeroUsize,
    copy_concurrency: Option<NonZeroUsize>,
    write_concurrency: NonZeroUsize,
    max_parts: NonZeroU64,
}

impl TransferLimits {
    pub fn new(max_queued_objects: usize, max_ongoing_http_requests: usize) -> Result<Self> {
        Ok(Self {
            max_queued_objects: validate_limit("max_queued_objects", max_queued_objects)?,
            max_ongoing_http_requests: validate_limit(
                "max_ongoing_http_requests",
                max_ongoing_http_requests,
            )?,
            list_concurrency: validate_limit("list_concurrency", DEFAULT_LIST_CONCURRENCY)?,
            copy_concurrency: None,
            write_concurrency: NonZeroUsize::MIN,
            max_parts: DEFAULT_MAX_PARTS,
        })
    }

    /// Set the maximum simultaneous directory-list tasks (128 by default).
    /// HTTP listing requests still share the engine's HTTP concurrency limit.
    ///
    /// # Errors
    /// Returns an error for zero or values above Tokio's semaphore limit.
    pub fn with_list_concurrency(mut self, concurrency: usize) -> Result<Self> {
        self.list_concurrency = validate_limit("list_concurrency", concurrency)?;
        Ok(self)
    }

    /// Maximum simultaneous directory-list tasks.
    pub fn list_concurrency(self) -> usize {
        self.list_concurrency.get()
    }

    /// Set the maximum simultaneous object-copy worker tasks.
    ///
    /// By default this is `max_ongoing_http_requests.min(64)`. Increasing this
    /// up to `max_ongoing_http_requests` improves throughput for small and
    /// medium objects over high-latency WAN links.
    ///
    /// # Errors
    /// Returns an error for zero or values above Tokio's semaphore limit.
    pub fn with_copy_concurrency(mut self, concurrency: usize) -> Result<Self> {
        self.copy_concurrency = Some(
            validate_limit("copy_concurrency", concurrency)?.min(self.max_ongoing_http_requests),
        );
        Ok(self)
    }

    /// Maximum simultaneous object-copy worker tasks.
    pub fn copy_concurrency(self) -> usize {
        self.copy_concurrency
            .map(NonZeroUsize::get)
            .unwrap_or_else(|| {
                self.max_ongoing_http_requests()
                    .min(DEFAULT_COPY_CONCURRENCY)
            })
    }

    /// Set the maximum concurrent writes per object (one by default).
    ///
    /// The value is capped by the shared HTTP request limit.
    ///
    /// # Errors
    /// Returns an error for zero or values above Tokio's semaphore limit.
    pub fn with_write_concurrency(mut self, concurrency: usize) -> Result<Self> {
        self.write_concurrency =
            validate_limit("write_concurrency", concurrency)?.min(self.max_ongoing_http_requests);
        Ok(self)
    }

    /// Maximum concurrent writes per object.
    pub fn write_concurrency(self) -> usize {
        self.write_concurrency.get()
    }

    /// Set the maximum number of write parts per object (10,000 by default).
    ///
    /// # Errors
    /// Returns an error for zero.
    pub fn with_max_parts(mut self, max_parts: u64) -> Result<Self> {
        self.max_parts = NonZeroU64::new(max_parts).ok_or(Error::InvalidConfig("max_parts"))?;
        Ok(self)
    }

    /// Maximum number of write parts per object.
    pub fn max_parts(self) -> NonZeroU64 {
        self.max_parts
    }

    pub fn max_queued_objects(self) -> usize {
        self.max_queued_objects.get()
    }

    pub fn list_page_size(self) -> usize {
        self.max_queued_objects().min(MAX_LIST_PAGE_SIZE)
    }

    pub(crate) fn worker_count(self) -> usize {
        self.copy_concurrency()
    }

    pub fn max_ongoing_http_requests(self) -> usize {
        self.max_ongoing_http_requests.get()
    }
}

pub(crate) fn validate_limit(field: &'static str, value: usize) -> Result<NonZeroUsize> {
    NonZeroUsize::new(value)
        .filter(|n| n.get() <= Semaphore::MAX_PERMITS)
        .ok_or(Error::InvalidLimit { field, value })
}

impl Default for TransferLimits {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_QUEUED_OBJECTS,
            DEFAULT_MAX_ONGOING_HTTP_REQUESTS,
        )
        .expect("default limits are valid")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimeoutConfig {
    pub operation: Duration,
    pub io: Duration,
}

impl Default for TimeoutConfig {
    fn default() -> Self {
        Self {
            operation: DEFAULT_OPERATION_TIMEOUT,
            io: DEFAULT_OPERATION_TIMEOUT,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryConfig {
    /// Additional attempts after the initial attempt; zero disables retries.
    pub max_retries: usize,
    pub delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            delay: DEFAULT_RETRY_DELAY,
            max_delay: DEFAULT_MAX_RETRY_DELAY,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadConfig {
    /// Maximum concurrent chunk reads per object.
    pub concurrency: usize,
    /// Extra completed chunks that OpenDAL may buffer while reading ahead.
    pub prefetch: usize,
}

impl Default for ReadConfig {
    fn default() -> Self {
        Self {
            concurrency: 1,
            prefetch: 0,
        }
    }
}

/// How source directories/prefixes are traversed during listing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ListingMode {
    /// Traverse directories/prefixes hierarchically (with `/` delimiter on
    /// object stores) across concurrent listing workers.
    #[default]
    Hierarchical,
    /// List the source recursively without a delimiter using a single
    /// pagination chain. Reduces LIST requests on object stores (S3, GCS,
    /// Azure Blob, etc.) with many small prefixes.
    Flat,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ListingConfig {
    /// Traversal mode for listing the source backend
    /// ([`ListingMode::Hierarchical`] by default).
    pub mode: ListingMode,
    /// Skip symbolic links and hard-linked files (`nlink > 1` on Unix) when
    /// listing a local filesystem (`fs`) source (`true` by default).
    ///
    /// When disabled, symbolic links within the source root are followed and
    /// hard-linked files are copied.
    pub skip_links: bool,
}

impl Default for ListingConfig {
    fn default() -> Self {
        Self {
            mode: ListingMode::default(),
            skip_links: true,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferConfig {
    pub limits: TransferLimits,
    /// Read chunk size and minimum write part size in bytes (8 MiB by default).
    pub chunk_size: usize,
    pub timeout: TimeoutConfig,
    pub retry: RetryConfig,
    pub read: ReadConfig,
    pub listing: ListingConfig,
    pub existing_policy: ExistingPolicy,
    /// Continue after `PermissionDenied` or `NotFound` for individual link
    /// resolutions or object copies (`false` by default). Skipped entries are
    /// recorded when reporting is enabled.
    pub tolerate_errors: bool,
}

impl Default for TransferConfig {
    fn default() -> Self {
        Self {
            limits: TransferLimits::default(),
            chunk_size: DEFAULT_CHUNK_SIZE,
            timeout: TimeoutConfig::default(),
            retry: RetryConfig::default(),
            read: ReadConfig::default(),
            listing: ListingConfig::default(),
            existing_policy: ExistingPolicy::default(),
            tolerate_errors: false,
        }
    }
}

impl TransferConfig {
    pub(crate) fn apply_policies(&self, operator: Operator) -> Operator {
        operator
            .layer(
                TimeoutLayer::new()
                    .with_timeout(self.timeout.operation)
                    .with_io_timeout(self.timeout.io),
            )
            .layer(
                RetryLayer::new()
                    .with_jitter()
                    .with_max_times(self.retry.max_retries)
                    .with_min_delay(self.retry.delay)
                    .with_max_delay(self.retry.max_delay),
            )
    }
}
