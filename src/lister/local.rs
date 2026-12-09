use std::fs::Metadata as FsMetadata;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

use ::opendal::raw::new_std_io_error;
use ::opendal::{EntryMode, Metadata, Operator};
use futures_util::{StreamExt, TryStreamExt, future::BoxFuture};

use crate::operator::with_policies;
use crate::validation::validate_child;
use crate::{Result, TransferConfig};

use super::opendal::open_directory;
use super::{DirectoryEntries, DirectoryLister};

pub(crate) struct LocalFsLister {
    source: Operator,
    root: PathBuf,
    skip_links: bool,
}

impl LocalFsLister {
    pub(crate) fn new(source: &Operator, config: &TransferConfig, skip_links: bool) -> Self {
        // Use the underlying lister so OpenDAL's CompleteLayer does not
        // follow unknown entries before we can resolve them against the root.
        let lister = Operator::from_parts(source.context().clone(), source.base_service().clone());
        Self {
            source: with_policies(lister, config),
            root: PathBuf::from(source.info().root()),
            skip_links,
        }
    }

    async fn symlink_metadata(&self, path: &str) -> Result<FsMetadata> {
        tokio::fs::symlink_metadata(self.root.join(path))
            .await
            .map_err(|error| new_std_io_error(error).with_context("path", path).into())
    }

    async fn resolve_link(&self, path: &str) -> Result<Option<Metadata>> {
        let target = match tokio::fs::canonicalize(self.root.join(path)).await {
            Ok(target) => target,
            Err(error) => return Err(new_std_io_error(error).with_context("path", path).into()),
        };
        if !target.starts_with(&self.root) {
            return Ok(None);
        }
        Ok(Some(self.source.stat(path).await?))
    }
}

fn is_hard_link(metadata: &FsMetadata) -> bool {
    #[cfg(unix)]
    {
        metadata.nlink() > 1
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        false
    }
}

impl DirectoryLister for LocalFsLister {
    fn list<'a>(
        &'a self,
        directory: &'a str,
        page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>> {
        Box::pin(async move {
            let entries = open_directory(&self.source, directory, page_size, false).await?;
            Ok(entries
                .try_filter_map(move |(path, metadata)| async move {
                    match metadata.mode() {
                        EntryMode::DIR => Ok(Some((path, Ok(metadata)))),
                        EntryMode::FILE => {
                            if !self.skip_links {
                                return Ok(Some((path, Ok(metadata))));
                            }
                            validate_child(directory, &path, EntryMode::FILE)?;
                            Ok(match self.symlink_metadata(&path).await {
                                Ok(fs_meta)
                                    if fs_meta.file_type().is_symlink()
                                        || is_hard_link(&fs_meta) =>
                                {
                                    None
                                }
                                Ok(_) => Some((path, Ok(metadata))),
                                Err(error) => Some((path, Err(error))),
                            })
                        }
                        EntryMode::Unknown => {
                            validate_child(directory, &path, EntryMode::Unknown)?;
                            if self.skip_links {
                                return Ok(match self.symlink_metadata(&path).await {
                                    Ok(fs_meta) if fs_meta.file_type().is_symlink() => None,
                                    Ok(_) => Some((path, Ok(metadata))),
                                    Err(error) => Some((path, Err(error))),
                                });
                            }
                            Ok(match self.resolve_link(&path).await {
                                Ok(Some(target)) => Some((path, Ok(target))),
                                Ok(None) => None,
                                Err(error) => Some((path, Err(error))),
                            })
                        }
                    }
                })
                .boxed())
        })
    }
}
