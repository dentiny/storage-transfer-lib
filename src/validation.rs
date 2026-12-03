use opendal::raw::normalize_path;
use opendal::{Capability, EntryMode, Operator};

use crate::config::{MAX_COPY_PARTS, validate_limit};
use crate::{Error, ObjectTask, Result, TransferConfig};

// Reject ancestors and out-of-directory entries before scheduling more work.
// Immediate children also ensure that a descendant cannot be visited twice.
pub(crate) fn validate_child(directory: &str, path: &str, mode: EntryMode) -> Result<()> {
    let prefix = if directory == "/" { "" } else { directory };
    let relative = path.strip_prefix(prefix).unwrap_or("");
    let name = if mode.is_dir() {
        relative.strip_suffix('/').unwrap_or("")
    } else {
        relative
    };
    if name.is_empty()
        || matches!(name, "." | "..")
        || name.contains('/')
        || normalize_path(path) != path
    {
        return Err(Error::UnsupportedEntry(path.to_owned()));
    }
    Ok(())
}

/// Reject keys that cannot be safely copied under the destination root.
pub(crate) fn validate_descendant(path: &str, mode: EntryMode) -> Result<()> {
    let name = if mode.is_dir() {
        path.strip_suffix('/').unwrap_or("")
    } else {
        path
    };
    if name.split('/').any(|part| matches!(part, "" | "." | "..")) || normalize_path(path) != path {
        return Err(Error::UnsupportedEntry(path.to_owned()));
    }
    Ok(())
}

pub(crate) fn validate_copy(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    chunk_size: usize,
) -> Result<()> {
    validate_object(task)?;
    validate_operators(source, destination, chunk_size)?;
    validate_object_size(task.metadata.content_length(), destination, chunk_size)
}

pub(crate) fn validate_transfer(
    source: &Operator,
    destination: &Operator,
    chunk_size: usize,
) -> Result<()> {
    validate_operators(source, destination, chunk_size)?;
    if !source.info().capability().list {
        return Err(Error::Unsupported(
            "source must support recursive listing".into(),
        ));
    }
    Ok(())
}

fn validate_operators(source: &Operator, destination: &Operator, chunk_size: usize) -> Result<()> {
    let read = source.info().capability();
    let write = destination.info().capability();
    if !read.read || !read.stat || !write.write || !write.write_with_if_not_exists {
        return Err(Error::Unsupported(
            "source must support stat/read and destination must support create-only writes".into(),
        ));
    }
    validate_writer(write, chunk_size)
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

fn validate_writer(write: Capability, chunk_size: usize) -> Result<()> {
    if !write.write_can_multi
        || !write.write_can_empty
        || write
            .write_multi_min_size
            .is_some_and(|min| chunk_size < min)
        || write
            .write_multi_max_size
            .is_some_and(|max| chunk_size > max)
    {
        return Err(Error::Unsupported(
            "destination cannot stream with the configured chunk size".into(),
        ));
    }
    Ok(())
}

fn validate_object_size(size: u64, destination: &Operator, chunk_size: usize) -> Result<()> {
    let write = destination.info().capability();
    // OpenDAL's capability does not expose a multipart count limit. Retain the
    // existing S3 preflight bound instead of failing after 10,000 uploads.
    let part_limit = if destination.info().scheme() == "s3" {
        (chunk_size as u64).saturating_mul(MAX_COPY_PARTS)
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
    if config.chunk_size == 0 {
        return Err(Error::InvalidConfig("chunk_size"));
    }
    validate_limit("read.concurrency", config.read.concurrency)?;
    if config
        .read
        .concurrency
        .checked_add(config.read.prefetch)
        .and_then(|chunks| chunks.checked_mul(config.chunk_size))
        .is_none()
    {
        return Err(Error::InvalidConfig("read.prefetch"));
    }
    for (field, duration) in [
        ("timeout.operation", config.timeout.operation),
        ("timeout.io", config.timeout.io),
        ("retry.delay", config.retry.delay),
        ("retry.max_delay", config.retry.max_delay),
    ] {
        if duration.is_zero() || std::time::Instant::now().checked_add(duration).is_none() {
            return Err(Error::InvalidConfig(field));
        }
    }
    if config.retry.max_delay < config.retry.delay {
        return Err(Error::InvalidConfig(
            "retry.max_delay must be >= retry.delay",
        ));
    }
    Ok(())
}
