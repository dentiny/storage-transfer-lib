use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use futures_util::TryStreamExt;
use opendal::{ErrorKind, Metadata, Operator};
use tokio::sync::OnceCell;

use crate::{Error, Result};

/// Maximum keys requested per destination `ListObjectsV2` page (S3 maximum).
const DEST_LIST_PAGE_SIZE: usize = 1000;

/// Maximum number of destination directories kept in the in-memory cache.
const DEFAULT_MAX_CACHED_DIRS: usize = 4096;

/// Maximum direct file entries cached for a single destination directory.
/// Directories exceeding this bound fall back to per-object `stat`.
const DEFAULT_MAX_DIR_ENTRIES: usize = 100_000;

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
    /// Write directly with create-only semantics (`If-None-Match: *`) without
    /// a pre-flight `HEAD` or `ListObjectsV2` check. Existing destination
    /// objects are left untouched and counted as skipped.
    CreateOnly,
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
    /// checked, or `None` for [`Self::Overwrite`] and [`Self::CreateOnly`].
    pub fn lookup(self) -> Option<ExistingLookup> {
        match self {
            Self::Overwrite | Self::CreateOnly => None,
            Self::Skip(lookup) | Self::Verify(lookup) => Some(lookup),
        }
    }

    /// Returns `true` when destination writes must not overwrite existing
    /// objects (`if_not_exists` / `If-None-Match: *`).
    pub fn is_create_only(self) -> bool {
        !matches!(self, Self::Overwrite)
    }
}

enum DirListing {
    Complete(HashMap<String, Metadata>),
    TooLarge,
}

enum CacheLookup {
    Found(Metadata),
    Missing,
    Fallback,
}

struct CacheState {
    entries: HashMap<String, Arc<OnceCell<DirListing>>>,
    order: VecDeque<String>,
}

/// Bounded per-directory destination listing cache.
///
/// Replaces per-object destination `HEAD` (`stat`) requests with a single
/// non-recursive `ListObjectsV2` (`max-keys=1000`) per directory prefix, shared
/// across all copy workers via `tokio::sync::OnceCell`.
#[derive(Clone)]
pub(crate) struct DestinationDirCache {
    state: Arc<Mutex<CacheState>>,
    max_cached_dirs: usize,
    max_dir_entries: usize,
}

impl Default for DestinationDirCache {
    fn default() -> Self {
        Self::with_limits(DEFAULT_MAX_CACHED_DIRS, DEFAULT_MAX_DIR_ENTRIES)
    }
}

impl DestinationDirCache {
    pub(crate) fn with_limits(max_cached_dirs: usize, max_dir_entries: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(CacheState {
                entries: HashMap::new(),
                order: VecDeque::new(),
            })),
            max_cached_dirs: max_cached_dirs.max(1),
            max_dir_entries,
        }
    }

    async fn lookup(&self, destination: &Operator, path: &str) -> Result<CacheLookup> {
        let (parent, file_name) = split_parent(path);
        if file_name.is_empty() {
            return Ok(CacheLookup::Fallback);
        }
        let cell = self.cell_for(parent);
        let listing = cell
            .get_or_try_init(|| list_directory(destination, parent, self.max_dir_entries))
            .await?;
        Ok(match listing {
            DirListing::Complete(files) => match files.get(file_name) {
                Some(metadata) => CacheLookup::Found(metadata.clone()),
                None => CacheLookup::Missing,
            },
            DirListing::TooLarge => CacheLookup::Fallback,
        })
    }

    fn cell_for(&self, parent: &str) -> Arc<OnceCell<DirListing>> {
        let mut state = self.state.lock().unwrap();
        if let Some(cell) = state.entries.get(parent) {
            return cell.clone();
        }
        if state.entries.len() >= self.max_cached_dirs
            && let Some(oldest) = state.order.pop_front()
        {
            state.entries.remove(&oldest);
        }
        let cell = Arc::new(OnceCell::new());
        state.entries.insert(parent.to_owned(), cell.clone());
        state.order.push_back(parent.to_owned());
        cell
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

async fn existing_metadata(destination: &Operator, path: &str) -> Result<Option<Metadata>> {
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

async fn list_directory(
    destination: &Operator,
    parent: &str,
    max_dir_entries: usize,
) -> Result<DirListing> {
    let list_path = if parent.is_empty() { "/" } else { parent };
    let mut lister = match destination
        .lister_with(list_path)
        .recursive(false)
        .limit(DEST_LIST_PAGE_SIZE)
        .await
    {
        Ok(lister) => lister,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(DirListing::Complete(HashMap::new()));
        }
        Err(error) => return Err(Error::from(error)),
    };

    let mut files = HashMap::new();
    loop {
        match lister.try_next().await {
            Ok(Some(entry)) => {
                if !entry.metadata().is_file() {
                    continue;
                }
                let rel = entry.path().trim_start_matches('/');
                let Some(child) = rel.strip_prefix(parent) else {
                    continue;
                };
                if child.is_empty() || child.contains('/') {
                    continue;
                }
                if files.len() >= max_dir_entries {
                    return Ok(DirListing::TooLarge);
                }
                files.insert(child.to_owned(), entry.metadata().clone());
            }
            Ok(None) => return Ok(DirListing::Complete(files)),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(DirListing::Complete(HashMap::new()));
            }
            Err(error) => return Err(Error::from(error)),
        }
    }
}

fn split_parent(path: &str) -> (&str, &str) {
    let trimmed = path.trim_start_matches('/');
    match trimmed.rfind('/') {
        Some(idx) => (&trimmed[..=idx], &trimmed[idx + 1..]),
        None => ("", trimmed),
    }
}

#[cfg(test)]
mod tests {
    use super::{CacheLookup, DestinationDirCache, metadata_mismatch, split_parent};
    use opendal::services::Fs;
    use opendal::{MetadataBuilder, Operator, raw::Timestamp};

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

    #[test]
    fn splits_parent_and_filename() {
        assert_eq!(split_parent("a/b/c.json"), ("a/b/", "c.json"));
        assert_eq!(split_parent("/a/b/c.json"), ("a/b/", "c.json"));
        assert_eq!(split_parent("root.txt"), ("", "root.txt"));
        assert_eq!(split_parent("/root.txt"), ("", "root.txt"));
        assert_eq!(split_parent("dir/"), ("dir/", ""));
    }

    #[tokio::test]
    async fn caches_directory_entries_and_falls_back_when_too_large() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("root.txt"), b"hi").unwrap();
        std::fs::write(dir.path().join("sub/a.txt"), b"a").unwrap();
        std::fs::write(dir.path().join("sub/b.txt"), b"b").unwrap();

        let builder = Fs::default().root(dir.path().to_str().unwrap());
        let op = Operator::new(builder).unwrap();

        let cache = DestinationDirCache::default();
        assert!(matches!(
            cache.lookup(&op, "root.txt").await.unwrap(),
            CacheLookup::Found(m) if m.is_file()
        ));
        assert!(matches!(
            cache.lookup(&op, "missing.txt").await.unwrap(),
            CacheLookup::Missing
        ));
        assert!(matches!(
            cache.lookup(&op, "sub/a.txt").await.unwrap(),
            CacheLookup::Found(m) if m.is_file()
        ));
        assert!(matches!(
            cache.lookup(&op, "sub/c.txt").await.unwrap(),
            CacheLookup::Missing
        ));
        assert!(matches!(
            cache.lookup(&op, "nonexistent/x.txt").await.unwrap(),
            CacheLookup::Missing
        ));

        let small_cache = DestinationDirCache::with_limits(4, 1);
        assert!(matches!(
            small_cache.lookup(&op, "sub/a.txt").await.unwrap(),
            CacheLookup::Fallback
        ));
    }
}
