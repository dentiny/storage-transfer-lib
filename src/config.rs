use std::num::NonZeroUsize;
use std::time::Duration;

use opendal::Operator;
use opendal::layers::{RetryLayer, TimeoutLayer};
use tokio::sync::Semaphore;

use crate::{Error, ExistingPolicy, Result};

const DEFAULT_MAX_QUEUED_OBJECTS: usize = 1024;
const DEFAULT_HTTP_CONCURRENCY: usize = 64;
pub(crate) const DEFAULT_MAX_RETRY_DELAY: Duration = Duration::from_secs(15);
pub(crate) const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_MAX_RETRIES: usize = 8;
pub(crate) const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(500);

const MAX_LIST_PAGE_SIZE: usize = 1000;
const DEFAULT_LIST_CONCURRENCY: usize = 128;
const DEFAULT_COPY_CONCURRENCY: usize = 64;
const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
const DEFAULT_MAX_PARTS: u64 = 10_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferLimits {
    /// Maximum waiting object descriptors in the copy queue (`1024` by default).
    pub max_queued_objects: usize,
    /// Maximum simultaneous HTTP requests to the source backend (`64` by default).
    pub read_http_concurrency: usize,
    /// Maximum simultaneous HTTP requests to the destination backend (`64` by default).
    pub write_http_concurrency: usize,
    /// Maximum simultaneous directory-list tasks (`128` by default).
    /// HTTP listing requests still respect `read_http_concurrency`.
    pub list_concurrency: usize,
    /// Maximum simultaneous object-copy worker tasks.
    /// Defaults to `None`, which uses `64` capped by `max(read_http_concurrency, write_http_concurrency)`.
    pub copy_concurrency: Option<usize>,
    /// Maximum concurrent writes per object (`1` by default).
    /// Values above `write_http_concurrency` are capped at runtime.
    pub write_concurrency: usize,
    /// Maximum number of write parts per object (`10,000` by default).
    pub max_parts: u64,
}

impl TransferLimits {
    pub fn list_page_size(self) -> usize {
        self.max_queued_objects.min(MAX_LIST_PAGE_SIZE)
    }

    pub(crate) fn effective_copy_concurrency(self) -> usize {
        self.copy_concurrency
            .unwrap_or(DEFAULT_COPY_CONCURRENCY)
            .min(self.read_http_concurrency.max(self.write_http_concurrency))
    }

    pub(crate) fn effective_write_concurrency(self) -> usize {
        self.write_concurrency.min(self.write_http_concurrency)
    }
}

pub(crate) fn validate_limit(field: &'static str, value: usize) -> Result<NonZeroUsize> {
    NonZeroUsize::new(value)
        .filter(|n| n.get() <= Semaphore::MAX_PERMITS)
        .ok_or(Error::InvalidLimit { field, value })
}

impl Default for TransferLimits {
    fn default() -> Self {
        Self {
            max_queued_objects: DEFAULT_MAX_QUEUED_OBJECTS,
            read_http_concurrency: DEFAULT_HTTP_CONCURRENCY,
            write_http_concurrency: DEFAULT_HTTP_CONCURRENCY,
            list_concurrency: DEFAULT_LIST_CONCURRENCY,
            copy_concurrency: None,
            write_concurrency: 1,
            max_parts: DEFAULT_MAX_PARTS,
        }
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
