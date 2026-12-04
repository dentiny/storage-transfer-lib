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
    if let Some(reason) = metadata_mismatch(source, &target) {
        return Err(mismatch(reason));
    }
    Ok(true)
}

fn metadata_mismatch(source: &Metadata, target: &Metadata) -> Option<&'static str> {
    if !target.is_file() {
        return Some("destination is not a file");
    }
    let (source_etag, target_etag) = source.etag().zip(target.etag())?;
    if source_etag != target_etag {
        return Some("ETag differs");
    }
    if source
        .last_modified()
        .zip(target.last_modified())
        .is_some_and(|(source, target)| target < source)
    {
        return Some("destination was modified before source");
    }
    if creation_timestamp(source)
        .zip(creation_timestamp(target))
        .is_some_and(|(source, target)| source != target)
    {
        return Some("creation timestamp differs");
    }
    None
}

fn creation_timestamp(metadata: &Metadata) -> Option<&str> {
    metadata.user_metadata()?.get("creation-timestamp")
}

#[cfg(test)]
mod tests {
    use super::metadata_mismatch;
    use opendal::{MetadataBuilder, raw::Timestamp};

    #[test]
    fn resume_compares_metadata_when_both_etags_exist() {
        let metadata = |etag: Option<&str>, modified, created: &str| {
            let mut builder = MetadataBuilder::file(1);
            if let Some(etag) = etag {
                builder.etag(etag);
            }
            builder.last_modified(Timestamp::new(modified, 0).unwrap());
            builder.user_metadata([("creation-timestamp".into(), created.into())]);
            builder.build()
        };
        let source = metadata(Some("same"), 2, "original");
        for (etag, modified, created, expected) in [
            (Some("same"), 3, "original", None),
            (None, 1, "different", None),
            (Some("other"), 2, "original", Some("ETag differs")),
            (
                Some("same"),
                1,
                "original",
                Some("destination was modified before source"),
            ),
            (
                Some("same"),
                2,
                "different",
                Some("creation timestamp differs"),
            ),
        ] {
            let target = metadata(etag, modified, created);
            assert_eq!(metadata_mismatch(&source, &target), expected);
        }
        let no_etag = metadata(None, 3, "other");
        assert_eq!(metadata_mismatch(&no_etag, &source), None);
    }
}
