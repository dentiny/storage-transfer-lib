use opendal::options::{ReadOptions, WriteOptions};
use opendal::{ErrorKind, Metadata, Operator};

use crate::{Error, ObjectTask, Result};

pub(crate) async fn verify_existing(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    expected_metadata: &WriteOptions,
    chunk_size: usize,
) -> Result<bool> {
    let existing_error = |reason: String| Error::ExistingObject {
        path: task.path.clone(),
        reason,
    };
    let metadata = match destination.stat(&task.path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(existing_error(error.to_string())),
    };
    let size = task.metadata.content_length();
    if !metadata.is_file() || metadata.content_length() != size {
        return Err(existing_error("object type or size differs".into()));
    }
    if !metadata_matches(expected_metadata, &metadata) {
        return Err(existing_error("object metadata differs".into()));
    }
    let etag = metadata
        .etag()
        .ok_or_else(|| existing_error("destination did not return an ETag".into()))?;
    let mut offset = 0;
    while offset < size {
        let end = offset.saturating_add(chunk_size as u64).min(size);
        let range = offset..end;
        let expected = source
            .read_with(&task.path)
            .range(range.clone())
            .await
            .map_err(|error| existing_error(error.to_string()))?;
        let actual = destination
            .read_options(
                &task.path,
                ReadOptions {
                    range: range.into(),
                    if_match: Some(etag.to_owned()),
                    ..ReadOptions::default()
                },
            )
            .await
            .map_err(|error| existing_error(error.to_string()))?;
        if expected.len() as u64 != end - offset || actual.to_bytes() != expected.to_bytes() {
            return Err(existing_error(format!(
                "object contents differ at byte range {offset}..{end}"
            )));
        }
        offset = end;
    }
    Ok(true)
}

fn metadata_matches(expected: &WriteOptions, actual: &Metadata) -> bool {
    for (expected, actual) in [
        (expected.content_type.as_deref(), actual.content_type()),
        (
            expected.content_encoding.as_deref(),
            actual.content_encoding(),
        ),
        (
            expected.content_disposition.as_deref(),
            actual.content_disposition(),
        ),
        (expected.cache_control.as_deref(), actual.cache_control()),
    ] {
        if expected.is_some() && actual != expected {
            return false;
        }
    }
    expected.user_metadata.as_ref().is_none_or(|expected| {
        let actual = actual.user_metadata();
        expected
            .iter()
            .all(|(key, value)| actual.and_then(|actual| actual.get(key)) == Some(value.as_str()))
    })
}
