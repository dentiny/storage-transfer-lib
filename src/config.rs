use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::sync::Semaphore;

use crate::{Error, Result};

const DEFAULT_MAX_QUEUED_OBJECTS: usize = 1024;
const DEFAULT_MAX_ONGOING_HTTP_REQUESTS: usize = 64;
const HTTP_CONCURRENCY_ENV: &str = "STORAGE_TRANSFER_MAX_ONGOING_HTTP_REQUESTS";
pub(crate) const DEFAULT_MAX_RETRY_DELAY: Duration = Duration::from_secs(1);
pub(crate) const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_MAX_RETRIES: usize = 2;
pub(crate) const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(100);

const MAX_LIST_PAGE_SIZE: usize = 1000;
const MAX_COPY_WORKERS: usize = 32;
const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
pub(crate) const MAX_COPY_PARTS: u64 = 10_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransferLimits {
    max_queued_objects: NonZeroUsize,
    max_ongoing_http_requests: NonZeroUsize,
}

impl TransferLimits {
    pub fn new(max_queued_objects: usize, max_ongoing_http_requests: usize) -> Result<Self> {
        Ok(Self {
            max_queued_objects: validate_limit("max_queued_objects", max_queued_objects)?,
            max_ongoing_http_requests: validate_limit(
                "max_ongoing_http_requests",
                max_ongoing_http_requests,
            )?,
        })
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

impl TransferConfig {
    /// Load defaults, overriding HTTP concurrency with
    /// `STORAGE_TRANSFER_MAX_ONGOING_HTTP_REQUESTS` when set.
    ///
    /// Unlike this method, [`Self::default`] does not read the environment.
    /// Callers can override the returned configuration explicitly afterward.
    ///
    /// # Errors
    /// Returns an error naming the variable if its value is not a UTF-8 integer
    /// in `1..=tokio::sync::Semaphore::MAX_PERMITS`.
    pub fn from_env() -> Result<Self> {
        let mut config = Self::default();
        let value = match std::env::var(HTTP_CONCURRENCY_ENV) {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Ok(config),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(Error::InvalidConfig(HTTP_CONCURRENCY_ENV));
            }
        };
        let concurrency = value
            .parse::<usize>()
            .map_err(|_| Error::InvalidConfig(HTTP_CONCURRENCY_ENV))?;
        let concurrency = validate_limit(HTTP_CONCURRENCY_ENV, concurrency)?.get();
        config.limits = TransferLimits::new(config.limits.max_queued_objects(), concurrency)?;
        Ok(config)
    }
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
