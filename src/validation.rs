use opendal::raw::normalize_path;
use opendal::{Capability, Metadata, MetadataBuilder, Operator};

use crate::config::{COPY_BUFFER_SIZE, MAX_COPY_PARTS};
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
    if !read.read
        || !read.stat
        || !write.write
        || !write.read
        || !write.stat
        || !write.write_with_if_not_exists
    {
        return Err(Error::Unsupported(
            "source must support stat/read and destination must support stat/read and create-only writes".into(),
        ));
    }
    validate_writer(write)?;
    Ok(())
}

fn validate_object(task: &ObjectTask) -> Result<()> {
    if !task.metadata.is_file() || task.path.ends_with('/') {
        return Err(Error::UnsupportedEntry(task.path.clone()));
    }
    validate_key(&task.path)
}

pub(crate) fn validate_key(path: &str) -> Result<()> {
    if normalize_path(path) != path {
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

pub(crate) fn validate_source<'a>(
    metadata: &'a Metadata,
    task: &ObjectTask,
    conditional: bool,
) -> Result<Option<&'a str>> {
    if !metadata.is_file()
        || metadata.content_length() != task.metadata.content_length()
        || task
            .metadata
            .etag()
            .is_some_and(|etag| metadata.etag() != Some(etag))
    {
        return Err(Error::SourceChanged(task.path.clone()));
    }
    if !conditional {
        validate_snapshot(&task.metadata, metadata, &task.path)?;
        return Ok(None);
    }
    metadata
        .etag()
        .filter(|etag| !etag.is_empty())
        .map(Some)
        .ok_or_else(|| {
            Error::Unsupported("source must provide an ETag for conditional range reads".into())
        })
}

// Without conditional reads, compare the available revision metadata around
// streaming. Callers must keep source data stable; this is not a snapshot.
pub(crate) fn validate_snapshot(expected: &Metadata, actual: &Metadata, path: &str) -> Result<()> {
    if !actual.is_file()
        || actual.content_length() != expected.content_length()
        || (expected.last_modified().is_some()
            && actual.last_modified() != expected.last_modified())
        || (expected.etag().is_some() && actual.etag() != expected.etag())
    {
        return Err(Error::SourceChanged(path.into()));
    }
    Ok(())
}

// Write and verify only metadata the destination advertises support for.
pub(crate) fn prepare_metadata(metadata: &Metadata, capability: Capability) -> Metadata {
    let mut copied = MetadataBuilder::file(metadata.content_length());
    if capability.write_with_content_type
        && let Some(value) = metadata.content_type()
    {
        copied.content_type(value);
    }
    if capability.write_with_content_encoding
        && let Some(value) = metadata.content_encoding()
    {
        copied.content_encoding(value);
    }
    if capability.write_with_content_disposition
        && let Some(value) = metadata.content_disposition()
    {
        copied.content_disposition(value);
    }
    if capability.write_with_cache_control
        && let Some(value) = metadata.cache_control()
    {
        copied.cache_control(value);
    }
    if capability.write_with_user_metadata
        && let Some(values) = metadata.user_metadata()
    {
        copied.user_metadata(
            values
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned())),
        );
    }
    copied.build()
}

pub(crate) fn validate_destination<'a>(
    source: &Metadata,
    destination: &'a Metadata,
    path: &str,
    conditional: bool,
) -> Result<Option<&'a str>> {
    if !destination.is_file() || destination.content_length() != source.content_length() {
        return Err(Error::VerificationFailed(path.into()));
    }
    for (expected, actual) in [
        (source.content_type(), destination.content_type()),
        (source.content_encoding(), destination.content_encoding()),
        (
            source.content_disposition(),
            destination.content_disposition(),
        ),
        (source.cache_control(), destination.cache_control()),
    ] {
        if expected.is_some() && expected != actual {
            return Err(Error::VerificationFailed(path.into()));
        }
    }
    if let Some(expected) = source.user_metadata() {
        let actual = destination.user_metadata();
        for (key, value) in expected {
            if actual.as_ref().and_then(|values| values.get(key)) != Some(value) {
                return Err(Error::VerificationFailed(path.into()));
            }
        }
    }
    if !conditional {
        return Ok(None);
    }
    destination
        .etag()
        .filter(|etag| !etag.is_empty())
        .map(Some)
        .ok_or_else(|| Error::VerificationFailed(path.into()))
}

pub(crate) fn validate_config(config: &TransferConfig) -> Result<()> {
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
