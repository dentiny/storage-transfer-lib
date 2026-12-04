use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::sync::Semaphore;

use crate::{Error, Result};

const DEFAULT_MAX_QUEUED_OBJECTS: usize = 1024;
const DEFAULT_MAX_ONGOING_HTTP_REQUESTS: usize = 64;
pub(crate) const DEFAULT_MAX_RETRY_DELAY: Duration = Duration::from_secs(1);
pub(crate) const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_MAX_RETRIES: usize = 2;
pub(crate) const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(100);

const MAX_LIST_PAGE_SIZE: usize = 1000;
const DEFAULT_LIST_CONCURRENCY: usize = 128;
const MAX_COPY_WORKERS: usize = 32;
const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
pub(crate) const MAX_COPY_PARTS: u64 = 10_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferLimits {
    max_queued_objects: NonZeroUsize,
    max_ongoing_http_requests: NonZeroUsize,
    list_concurrency: NonZeroUsize,
    flat_s3_listing: bool,
    max_retry_duration: Option<Duration>,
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
            flat_s3_listing: false,
            max_retry_duration: None,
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

    /// List an S3 source without a delimiter. This can reduce LIST requests
    /// for many small prefixes and uses one pagination chain for the source.
    pub fn with_flat_s3_listing(mut self) -> Self {
        self.flat_s3_listing = true;
        self
    }

    pub(crate) fn flat_s3_listing(self) -> bool {
        self.flat_s3_listing
    }

    /// Set an elapsed deadline per storage operation, including attempts and backoff.
    ///
    /// This is independent of the per-attempt operation and I/O timeouts and
    /// the retry count in [`TransferConfig`]. The deadline is disabled by default.
    ///
    /// # Errors
    ///
    /// Returns an error if the duration is zero or cannot be used as a deadline.
    pub fn with_max_retry_duration(mut self, duration: Duration) -> Result<Self> {
        if duration.is_zero() || std::time::Instant::now().checked_add(duration).is_none() {
            return Err(Error::InvalidConfig("max_retry_duration"));
        }
        self.max_retry_duration = Some(duration);
        Ok(self)
    }

    /// The optional elapsed retry deadline per storage operation.
    pub fn max_retry_duration(self) -> Option<Duration> {
        self.max_retry_duration
    }

    pub fn max_queued_objects(self) -> usize {
        self.max_queued_objects.get()
    }

    pub fn list_page_size(self) -> usize {
        self.max_queued_objects().min(MAX_LIST_PAGE_SIZE)
    }

    pub(crate) fn worker_count(self) -> usize {
        self.max_ongoing_http_requests().min(MAX_COPY_WORKERS)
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferConfig {
    pub limits: TransferLimits,
    /// Read and write chunk size in bytes (8 MiB by default).
    pub chunk_size: usize,
    pub timeout: TimeoutConfig,
    pub retry: RetryConfig,
    pub read: ReadConfig,
}

impl Default for TransferConfig {
    fn default() -> Self {
        Self {
            limits: TransferLimits::default(),
            chunk_size: DEFAULT_CHUNK_SIZE,
            timeout: TimeoutConfig::default(),
            retry: RetryConfig::default(),
            read: ReadConfig::default(),
        }
    }
}
