use opendal::{ErrorKind, Metadata, Operator};

use crate::{Error, Result};

pub(crate) async fn verify_existing(
    destination: &Operator,
    path: &str,
    source: &Metadata,
) -> Result<bool> {
    let mismatch = |reason: &str| Error::ExistingObject {
        path: path.to_owned(),
        reason: reason.into(),
    };
    let target = match destination.stat(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(mismatch(&error.to_string())),
    };
    if !target.is_file() {
        return Err(mismatch("destination is not a file"));
    }
    let (Some(source_etag), Some(target_etag)) = (source.etag(), target.etag()) else {
        return Ok(true);
    };
    if source_etag != target_etag {
        return Err(mismatch("ETag differs"));
    }
    if let (Some(source_time), Some(target_time)) = (source.last_modified(), target.last_modified())
        && target_time < source_time
    {
        return Err(mismatch("destination was modified before source"));
    }
    if let (Some(source_time), Some(target_time)) =
        (creation_timestamp(source), creation_timestamp(&target))
        && source_time != target_time
    {
        return Err(mismatch("creation timestamp differs"));
    }
    Ok(true)
}

fn creation_timestamp(metadata: &Metadata) -> Option<&str> {
    metadata.user_metadata()?.get("creation-timestamp")
}
