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
) -> Result<usize> {
    validate_object(task)?;
    validate_operators(source, destination, chunk_size)?;
    let destination = destination.info();
    object_write_chunk_size(
        task.metadata.content_length(),
        destination.scheme() == "s3",
        destination.capability(),
        chunk_size,
    )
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

fn object_write_chunk_size(
    size: u64,
    s3: bool,
    write: Capability,
    chunk_size: usize,
) -> Result<usize> {
    let maximum_part_size = write.write_multi_max_size.unwrap_or(usize::MAX) as u64;
    let multipart_limit = if s3 {
        maximum_part_size.saturating_mul(MAX_COPY_PARTS)
    } else {
        u64::MAX
    };
    let max_size = multipart_limit.min(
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
    if s3 {
        // OpenDAL does not expose a part-count capability. Enlarge only the
        // write buffer as needed, leaving the configured read-ahead budget intact.
        let required_part_size = size.div_ceil(MAX_COPY_PARTS) as usize;
        Ok(chunk_size.max(required_part_size))
    } else {
        Ok(chunk_size)
    }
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

#[cfg(test)]
mod tests {
    use super::object_write_chunk_size;
    use crate::Error;
    use opendal::Capability;

    #[test]
    fn sizes_large_s3_parts_without_increasing_other_chunk_sizes() {
        let chunk = 8 * 1024 * 1024;
        let capability = Capability {
            write_multi_max_size: Some(64 * 1024 * 1024),
            ..Capability::default()
        };
        assert_eq!(
            object_write_chunk_size(chunk as u64 * 10_000, true, capability, chunk).unwrap(),
            chunk,
        );
        assert_eq!(
            object_write_chunk_size(chunk as u64 * 10_000 + 1, true, capability, chunk).unwrap(),
            chunk + 1,
        );
        // The OCI migration rejected both objects at the old 8 MiB × 10,000 limit.
        for (size, expected_part_size) in
            [(98_305_579_128, 9_830_558), (107_034_817_925, 10_703_482)]
        {
            let part_size = object_write_chunk_size(size, true, capability, chunk).unwrap();
            assert_eq!(part_size, expected_part_size);
            assert!(size.div_ceil(part_size as u64) <= super::MAX_COPY_PARTS);
        }
        assert_eq!(
            object_write_chunk_size(107_034_817_925, false, capability, chunk).unwrap(),
            chunk,
        );
    }

    #[test]
    fn still_rejects_objects_beyond_destination_limits() {
        let chunk = 8 * 1024 * 1024;
        let capability = Capability {
            write_multi_max_size: Some(chunk),
            ..Capability::default()
        };
        assert!(matches!(
            object_write_chunk_size(chunk as u64 * 10_000 + 1, true, capability, chunk),
            Err(Error::Unsupported(_)),
        ));
        let capability = Capability {
            write_total_max_size: Some(2 * chunk),
            ..capability
        };
        assert!(matches!(
            object_write_chunk_size((2 * chunk + 1) as u64, true, capability, chunk),
            Err(Error::Unsupported(_)),
        ));
    }
}
