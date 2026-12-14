use opendal::raw::normalize_path;
use opendal::{Capability, EntryMode, ErrorKind, Operator};

use crate::config::validate_limit;
use crate::{Error, ExistingLookup, ExistingPolicy, ObjectTask, Result, TransferConfig};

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
    config: &TransferConfig,
) -> Result<usize> {
    validate_object(task)?;
    validate_operators(source, destination, config)?;
    object_write_chunk_size(
        task.metadata.content_length(),
        config.limits.max_parts,
        destination.info().capability(),
        config.chunk_size,
    )
}

pub(crate) fn validate_source_size(
    expected_size: u64,
    actual_size: u64,
    has_data: bool,
) -> Result<()> {
    if (expected_size > 0 && !has_data) || actual_size != expected_size {
        return Err(opendal::Error::new(
            ErrorKind::ConditionNotMatch,
            "source size changed before copying",
        )
        .into());
    }
    Ok(())
}

pub(crate) fn validate_transfer(
    source: &Operator,
    destination: &Operator,
    config: &TransferConfig,
) -> Result<()> {
    validate_operators(source, destination, config)?;
    if !source.info().capability().list {
        return Err(Error::Unsupported(
            "source must support recursive listing".into(),
        ));
    }
    Ok(())
}

fn validate_operators(
    source: &Operator,
    destination: &Operator,
    config: &TransferConfig,
) -> Result<()> {
    let read = source.info().capability();
    let write = destination.info().capability();
    if !read.read || !read.stat || !write.write {
        return Err(Error::Unsupported(
            "source must support stat/read and destination must support writes".into(),
        ));
    }
    validate_existing_policy(write, config.existing_policy)?;
    validate_writer(write, config.chunk_size)
}

fn validate_existing_policy(write: Capability, policy: ExistingPolicy) -> Result<()> {
    if policy.is_create_only() && !write.write_with_if_not_exists {
        return Err(Error::Unsupported(
            "destination must support create-only writes".into(),
        ));
    }
    if matches!(policy, ExistingPolicy::Verify(_)) && !write.stat {
        return Err(Error::Unsupported(
            "checking existing objects requires destination stat".into(),
        ));
    }
    if policy.lookup() == Some(ExistingLookup::List) && !write.list {
        return Err(Error::Unsupported(
            "listing existing objects requires destination list".into(),
        ));
    }
    Ok(())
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
    max_parts: u64,
    write: Capability,
    chunk_size: usize,
) -> Result<usize> {
    let part_size = (chunk_size as u64).max(size.div_ceil(max_parts));
    if let Some(max_size) = write.write_total_max_size
        && size > max_size as u64
    {
        return Err(Error::Unsupported(format!(
            "object size {size} exceeds the supported maximum {max_size}"
        )));
    }
    let max_part_size = write.write_multi_max_size.unwrap_or(usize::MAX) as u64;
    if part_size > max_part_size {
        return Err(Error::Unsupported(format!(
            "write part size {part_size} exceeds the supported maximum {max_part_size}"
        )));
    }
    Ok(part_size as usize)
}

pub(crate) fn validate_config(config: &TransferConfig) -> Result<()> {
    validate_limit(
        "limits.max_queued_objects",
        config.limits.max_queued_objects,
    )?;
    validate_limit(
        "limits.read_http_concurrency",
        config.limits.read_http_concurrency,
    )?;
    validate_limit(
        "limits.write_http_concurrency",
        config.limits.write_http_concurrency,
    )?;
    validate_limit("limits.list_concurrency", config.limits.list_concurrency)?;
    if let Some(copy_concurrency) = config.limits.copy_concurrency {
        validate_limit("limits.copy_concurrency", copy_concurrency)?;
    }
    validate_limit("limits.write_concurrency", config.limits.write_concurrency)?;
    if config.limits.max_parts == 0 {
        return Err(Error::InvalidConfig("limits.max_parts"));
    }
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
    use opendal::{Capability, MetadataBuilder, Operator, services::Fs};

    use super::{object_write_chunk_size, validate_copy};
    use crate::{Error, ObjectTask, TransferConfig, TransferLimits};

    #[test]
    fn sizes_large_parts_with_the_default_limit() {
        let chunk = 8 * 1024 * 1024;
        let max_parts = TransferLimits::default().max_parts;
        let capability = Capability {
            write_multi_max_size: Some(64 * 1024 * 1024),
            ..Capability::default()
        };
        for (size, configured, expected) in [
            (chunk as u64 * 10_000, chunk, chunk),
            (chunk as u64 * 10_000 + 1, chunk, chunk + 1),
            (98_305_579_128, chunk, 9_830_558),
            (107_034_817_925, chunk, 10_703_482),
            (107_034_817_925, 2 * chunk, 2 * chunk),
        ] {
            assert_eq!(
                object_write_chunk_size(size, max_parts, capability, configured).unwrap(),
                expected,
            );
        }
    }

    #[test]
    fn uses_the_configured_part_limit_for_local_destinations() {
        let directory = tempfile::tempdir().unwrap();
        let operator =
            Operator::new(Fs::default().root(directory.path().to_str().unwrap())).unwrap();
        let task = ObjectTask {
            path: "object".into(),
            metadata: MetadataBuilder::file(10).build(),
        };
        let zero_parts = TransferConfig {
            limits: TransferLimits {
                max_parts: 0,
                ..TransferLimits::default()
            },
            ..TransferConfig::default()
        };
        assert!(super::validate_config(&zero_parts).is_err());
        let config = TransferConfig {
            chunk_size: 2,
            limits: TransferLimits {
                max_parts: 3,
                ..TransferLimits::default()
            },
            ..TransferConfig::default()
        };
        assert_eq!(
            validate_copy(&operator, &operator, &task, &config).unwrap(),
            4
        );
    }

    #[test]
    fn still_rejects_objects_beyond_destination_limits() {
        let chunk = 8 * 1024 * 1024;
        let max_parts = TransferLimits::default().max_parts;
        let capability = Capability {
            write_multi_max_size: Some(chunk),
            ..Capability::default()
        };
        assert!(matches!(
            object_write_chunk_size(chunk as u64 * 10_000 + 1, max_parts, capability, chunk),
            Err(Error::Unsupported(_)),
        ));
        let capability = Capability {
            write_total_max_size: Some(2 * chunk),
            ..capability
        };
        assert!(matches!(
            object_write_chunk_size((2 * chunk + 1) as u64, max_parts, capability, chunk),
            Err(Error::Unsupported(_)),
        ));
    }
}
