use std::path::{Component, Path, PathBuf};

use opendal::raw::{new_std_io_error, normalize_path};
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
    if (source.info().scheme() == "fs" || destination.info().scheme() == "fs")
        && task.path.split('/').any(|part| matches!(part, "." | ".."))
    {
        return Err(Error::Unsupported(
            "local paths must not contain dot components".into(),
        ));
    }
    validate_object_size(
        task.metadata.content_length(),
        destination.info().capability(),
        destination.info().scheme() == "s3",
    )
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
    validate_backends(source, destination)?;
    let read = source.info().capability();
    let write = destination.info().capability();
    if (source.info().scheme() != "fs" && (!read.read_with_if_match || !read.stat_with_if_match))
        || !read.read
        || !read.stat
        || !write.write
        || !write.write_with_if_not_exists
    {
        return Err(Error::Unsupported(
            "conditional S3 source reads and create-only writes are required".into(),
        ));
    }
    validate_multipart(write)?;
    if !write.stat
        || !write.read
        || (destination.info().scheme() != "fs" && !write.read_with_if_match)
    {
        return Err(Error::Unsupported(
            "destination must support conditional reads for verification".into(),
        ));
    }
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

pub(crate) async fn validate_local_path(
    operator: &Operator,
    path: &str,
    must_exist: bool,
) -> Result<()> {
    if operator.info().scheme() != "fs" {
        return Ok(());
    }
    let mut absolute = PathBuf::from(operator.info().root());
    for component in Path::new(path).components() {
        if !matches!(component, Component::Normal(_)) {
            return Err(Error::UnsupportedEntry(path.into()));
        }
        absolute.push(component);
        match tokio::fs::symlink_metadata(&absolute).await {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(Error::UnsupportedEntry(path.into()));
            }
            Ok(_) => {}
            Err(error) if !must_exist && error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(());
            }
            Err(error) => return Err(new_std_io_error(error).into()),
        }
    }
    Ok(())
}

fn validate_backends(source: &Operator, destination: &Operator) -> Result<()> {
    if !matches!(source.info().scheme(), "s3" | "fs")
        || !matches!(destination.info().scheme(), "s3" | "fs")
    {
        return Err(Error::Unsupported(
            "only S3-compatible buckets and local filesystem directories are supported".into(),
        ));
    }
    if source.info().scheme() == "fs" && destination.info().scheme() == "fs" {
        // Fs canonicalizes its roots when the operators are built. Overlap would
        // let recursive listing discover files created by this transfer.
        let source_root = source.info().root();
        let destination_root = destination.info().root();
        let source_path = std::path::Path::new(&source_root);
        let destination_path = std::path::Path::new(&destination_root);
        if source_path.starts_with(destination_path) || destination_path.starts_with(source_path) {
            return Err(Error::Unsupported(
                "local directory roots must not overlap".into(),
            ));
        }
    }
    Ok(())
}

fn validate_multipart(write: Capability) -> Result<()> {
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
            "destination cannot use the configured multipart buffer size".into(),
        ));
    }
    Ok(())
}

fn validate_object_size(size: u64, write: Capability, multipart: bool) -> Result<()> {
    let part_limit = if multipart {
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
    local: bool,
) -> Result<Option<&'a str>> {
    if !metadata.is_file() || metadata.content_length() != task.metadata.content_length() {
        return Err(Error::SourceChanged(task.path.clone()));
    }
    if local {
        validate_local_snapshot(&task.metadata, metadata, &task.path)?;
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

// Local files have no conditional range reads. Compare size and modification
// time before and after streaming; callers must keep local trees quiescent.
pub(crate) fn validate_local_snapshot(
    expected: &Metadata,
    actual: &Metadata,
    path: &str,
) -> Result<()> {
    if !actual.is_file()
        || actual.content_length() != expected.content_length()
        || expected.last_modified().is_none()
        || actual.last_modified() != expected.last_modified()
    {
        return Err(Error::SourceChanged(path.into()));
    }
    Ok(())
}

// Decide once which metadata will be written and verified. S3 requires full
// preservation; local files omit fields their backend cannot store.
pub(crate) fn prepare_metadata(
    metadata: &Metadata,
    capability: Capability,
    local: bool,
) -> Result<Metadata> {
    let mut copied = MetadataBuilder::file(metadata.content_length());
    if let Some(value) = metadata_field(
        metadata.content_type(),
        capability.write_with_content_type,
        local,
        "content type",
    )? {
        copied.content_type(value);
    }
    if let Some(value) = metadata_field(
        metadata.content_encoding(),
        capability.write_with_content_encoding,
        local,
        "content encoding",
    )? {
        copied.content_encoding(value);
    }
    if let Some(value) = metadata_field(
        metadata.content_disposition(),
        capability.write_with_content_disposition,
        local,
        "content disposition",
    )? {
        copied.content_disposition(value);
    }
    if let Some(value) = metadata_field(
        metadata.cache_control(),
        capability.write_with_cache_control,
        local,
        "cache control",
    )? {
        copied.cache_control(value);
    }
    if let Some(values) = metadata_field(
        metadata.user_metadata(),
        capability.write_with_user_metadata,
        local,
        "user metadata",
    )? {
        copied.user_metadata(
            values
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned())),
        );
    }
    Ok(copied.build())
}

fn metadata_field<T>(
    value: Option<T>,
    supported: bool,
    local: bool,
    name: &str,
) -> Result<Option<T>> {
    if supported {
        Ok(value)
    } else if value.is_some() && !local {
        Err(Error::Unsupported(format!(
            "destination cannot preserve {name}"
        )))
    } else {
        Ok(None)
    }
}

pub(crate) fn validate_destination<'a>(
    source: &Metadata,
    destination: &'a Metadata,
    path: &str,
    local: bool,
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
    if local {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_policy_keeps_s3_strict_and_filters_local_expectations() {
        let mut builder = MetadataBuilder::file(17);
        builder
            .content_type("application/octet-stream")
            .content_encoding("identity")
            .content_disposition("attachment")
            .cache_control("max-age=60")
            .user_metadata([("owner".into(), "test".into())]);
        let source = builder.build();
        assert!(matches!(
            prepare_metadata(&source, Capability::default(), false),
            Err(Error::Unsupported(_))
        ));
        let filtered = prepare_metadata(&source, Capability::default(), true).unwrap();
        assert_eq!(filtered.content_length(), 17);
        assert!(filtered.content_type().is_none());
        assert!(filtered.content_encoding().is_none());
        assert!(filtered.content_disposition().is_none());
        assert!(filtered.cache_control().is_none());
        assert!(filtered.user_metadata().is_none());
        let capability = Capability {
            write_with_content_type: true,
            write_with_content_encoding: true,
            write_with_content_disposition: true,
            write_with_cache_control: true,
            write_with_user_metadata: true,
            ..Default::default()
        };
        let copied = prepare_metadata(&source, capability, false).unwrap();
        assert!(validate_destination(&copied, &source, "file", true).is_ok());
        for (expected, actual) in [
            (source.content_type(), copied.content_type()),
            (source.content_encoding(), copied.content_encoding()),
            (source.content_disposition(), copied.content_disposition()),
            (source.cache_control(), copied.cache_control()),
        ] {
            assert_eq!(expected, actual);
        }
        assert_eq!(copied.user_metadata().unwrap().get("owner"), Some("test"));
        let mut changed = source.into_builder();
        changed.content_type("text/plain");
        assert!(matches!(
            validate_destination(&copied, &changed.build(), "file", true),
            Err(Error::VerificationFailed(_))
        ));
    }
}
