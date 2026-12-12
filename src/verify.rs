use opendal::{ErrorKind, Metadata, Operator};

use crate::dest_cache::{CacheLookup, DestinationDirCache};
use crate::{Error, Result};

/// Strategy used to fetch existing destination object metadata.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ExistingLookup {
    /// Issue a per-object `stat` (`HEAD`) request against the destination.
    #[default]
    Stat,
    /// Batch-list destination directory prefixes (`ListObjectsV2`, up to 1,000
    /// keys per page) into a bounded local cache, falling back to `stat` for
    /// oversized directories.
    List,
}

/// How to handle destination objects that already exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExistingPolicy {
    /// Do not check whether destination objects already exist; write directly
    /// and overwrite any existing object at the destination path.
    Overwrite,
    /// Check whether the destination object already exists using the given
    /// lookup strategy and skip it without fetching source metadata or
    /// comparing size, ETag, or modification time. Writes remain create-only.
    Skip(ExistingLookup),
    /// Check whether the destination object already exists using the given
    /// lookup strategy and verify its metadata against the source before
    /// skipping. Writes remain create-only.
    Verify(ExistingLookup),
}

impl Default for ExistingPolicy {
    fn default() -> Self {
        Self::Skip(ExistingLookup::Stat)
    }
}

impl ExistingPolicy {
    /// Returns the destination lookup strategy when existing objects are
    /// checked, or `None` for [`Self::Overwrite`].
    pub fn lookup(self) -> Option<ExistingLookup> {
        match self {
            Self::Overwrite => None,
            Self::Skip(lookup) | Self::Verify(lookup) => Some(lookup),
        }
    }

    /// Returns `true` when destination writes must not overwrite existing
    /// objects (`if_not_exists` / `If-None-Match: *`).
    pub fn is_create_only(self) -> bool {
        !matches!(self, Self::Overwrite)
    }
}

pub(crate) async fn lookup_existing(
    destination: &Operator,
    path: &str,
    lookup: ExistingLookup,
    dest_cache: Option<&DestinationDirCache>,
) -> Result<Option<Metadata>> {
    if lookup == ExistingLookup::List
        && let Some(cache) = dest_cache
    {
        match cache.lookup(destination, path).await? {
            CacheLookup::Found(metadata) => return Ok(Some(metadata)),
            CacheLookup::Missing => return Ok(None),
            CacheLookup::Fallback => {}
        }
    }
    if destination.info().capability().stat {
        existing_metadata(destination, path).await
    } else {
        Ok(None)
    }
}

pub(crate) async fn verify_existing(
    destination: &Operator,
    path: &str,
    source: &Metadata,
) -> Result<bool> {
    let Some(target) = existing_metadata(destination, path).await? else {
        return Ok(false);
    };
    verify_metadata(path, source, &target)?;
    Ok(true)
}

pub(crate) async fn existing_metadata(
    destination: &Operator,
    path: &str,
) -> Result<Option<Metadata>> {
    match destination.stat(path).await {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Error::ExistingObject {
            path: path.to_owned(),
            reason: error.to_string(),
        }),
    }
}

pub(crate) fn ensure_file(path: &str, target: &Metadata) -> Result<()> {
    if !target.is_file() {
        return Err(Error::ExistingObject {
            path: path.to_owned(),
            reason: "destination is not a file".into(),
        });
    }
    Ok(())
}

pub(crate) fn verify_metadata(path: &str, source: &Metadata, target: &Metadata) -> Result<()> {
    ensure_file(path, target)?;
    if let Some(reason) = metadata_mismatch(source, target) {
        return Err(Error::ExistingObject {
            path: path.to_owned(),
            reason: reason.into(),
        });
    }
    Ok(())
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
