use opendal::raw::normalize_path;
use opendal::{Capability, Operator};

use crate::config::{COPY_BUFFER_SIZE, MAX_COPY_PARTS, validate_limit};
use crate::{Error, ObjectTask, Result, TransferConfig};

pub(crate) fn validate_copy(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
) -> Result<()> {
    validate_object(task)?;
    validate_operators(source, destination)?;
    validate_object_size(task.metadata.content_length(), destination)
}

pub(crate) fn validate_transfer(source: &Operator, destination: &Operator) -> Result<()> {
    validate_operators(source, destination)?;
    if !source.info().capability().list {
        return Err(Error::Unsupported(
            "source must support recursive listing".into(),
        ));
    }
    Ok(())
}

fn validate_operators(source: &Operator, destination: &Operator) -> Result<()> {
    let read = source.info().capability();
    let write = destination.info().capability();
    if !read.read || !read.stat || !write.write || !write.write_with_if_not_exists {
        return Err(Error::Unsupported(
            "source must support stat/read and destination must support create-only writes".into(),
        ));
    }
    validate_writer(write)
}

fn validate_object(task: &ObjectTask) -> Result<()> {
    if !task.metadata.is_file() || task.path.ends_with('/') {
        return Err(Error::UnsupportedEntry(task.path.clone()));
    }
    if normalize_path(&task.path) != task.path {
        return Err(Error::Unsupported(
            "object key cannot be preserved by OpenDAL path normalization".into(),
        ));
    }
    Ok(())
}

fn validate_writer(write: Capability) -> Result<()> {
    if !write.write_can_multi
        || !write.write_can_empty
        || write
            .write_multi_min_size
            .is_some_and(|min| COPY_BUFFER_SIZE < min)
        || write
            .write_multi_max_size
            .is_some_and(|max| COPY_BUFFER_SIZE > max)
    {
        return Err(Error::Unsupported(
            "destination cannot stream with the configured buffer size".into(),
        ));
    }
    Ok(())
}

fn validate_object_size(size: u64, destination: &Operator) -> Result<()> {
    let write = destination.info().capability();
    // OpenDAL's capability does not expose a multipart count limit. Retain the
    // existing S3 preflight bound instead of failing after 10,000 uploads.
    let part_limit = if destination.info().scheme() == "s3" {
        COPY_BUFFER_SIZE as u64 * MAX_COPY_PARTS
    } else {
        u64::MAX
    };
    let max_size = part_limit.min(
        write
            .write_total_max_size
            .map(|size| size as u64)
            .unwrap_or(u64::MAX),
    );
    if size > max_size {
        return Err(Error::Unsupported(format!(
            "object size {size} exceeds the supported maximum {max_size}"
        )));
    }
    Ok(())
}

pub(crate) fn validate_config(config: &TransferConfig) -> Result<()> {
    validate_limit("read_concurrency", config.copy.read_concurrency)?;
    if config
        .copy
        .read_concurrency
        .checked_add(config.copy.read_prefetch)
        .and_then(|chunks| chunks.checked_mul(COPY_BUFFER_SIZE))
        .is_none()
    {
        return Err(Error::InvalidConfig("read_prefetch"));
    }
    for (field, duration) in [
        ("operation_timeout", config.operation_timeout),
        ("io_timeout", config.io_timeout),
        ("retry_delay", config.retry_delay),
        ("max_retry_delay", config.max_retry_delay),
    ] {
        if duration.is_zero() || std::time::Instant::now().checked_add(duration).is_none() {
            return Err(Error::InvalidConfig(field));
        }
    }
    if config.max_retry_delay < config.retry_delay {
        return Err(Error::InvalidConfig(
            "max_retry_delay must be >= retry_delay",
        ));
    }
    Ok(())
}
