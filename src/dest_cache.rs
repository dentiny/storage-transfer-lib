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

enum DirListing {
    Complete(HashMap<String, Metadata>),
    TooLarge,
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

    /// Looks up `path` on `destination` using a cached non-recursive directory
    /// listing.
    ///
    /// Returns:
    /// - `Ok(Some(Some(metadata)))` if the file is present in the listing.
    /// - `Ok(Some(None))` if the file is absent from the listing.
    /// - `Ok(None)` if the directory exceeded `max_dir_entries` and the caller
    ///   should fall back to `destination.stat(path)`.
    pub(crate) async fn lookup(
        &self,
        destination: &Operator,
        path: &str,
    ) -> Result<Option<Option<Metadata>>> {
        let (parent, file_name) = split_parent(path);
        if file_name.is_empty() {
            return Ok(None);
        }
        let cell = self.cell_for(parent);
        let listing = cell
            .get_or_try_init(|| list_directory(destination, parent, self.max_dir_entries))
            .await?;
        match listing {
            DirListing::Complete(files) => Ok(Some(files.get(file_name).cloned())),
            DirListing::TooLarge => Ok(None),
        }
    }

    fn cell_for(&self, parent: &str) -> Arc<OnceCell<DirListing>> {
        let mut state = self.state.lock().unwrap();
        if let Some(cell) = state.entries.get(parent) {
            return cell.clone();
        }
        while state.entries.len() >= self.max_cached_dirs {
            let Some(oldest) = state.order.pop_front() else {
                break;
            };
            state.entries.remove(&oldest);
        }
        let cell = Arc::new(OnceCell::new());
        state.entries.insert(parent.to_owned(), cell.clone());
        state.order.push_back(parent.to_owned());
        cell
    }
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
                let child = rel.strip_prefix(parent).unwrap_or(rel);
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
    use super::{DestinationDirCache, split_parent};
    use opendal::Operator;
    use opendal::services::Fs;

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
        assert!(
            cache
                .lookup(&op, "root.txt")
                .await
                .unwrap()
                .unwrap()
                .is_some_and(|m| m.is_file())
        );
        assert!(
            cache
                .lookup(&op, "missing.txt")
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .lookup(&op, "sub/a.txt")
                .await
                .unwrap()
                .unwrap()
                .is_some_and(|m| m.is_file())
        );
        assert!(
            cache
                .lookup(&op, "sub/c.txt")
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .lookup(&op, "nonexistent/x.txt")
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );

        let small_cache = DestinationDirCache::with_limits(4, 1);
        assert!(
            small_cache
                .lookup(&op, "sub/a.txt")
                .await
                .unwrap()
                .is_none()
        );
    }
}
