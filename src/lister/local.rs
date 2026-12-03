use std::io::ErrorKind;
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
}

impl LocalFsLister {
    pub(crate) fn new(source: &Operator, config: &TransferConfig) -> Self {
        // Use the underlying lister so OpenDAL's CompleteLayer does not
        // follow unknown entries before we can resolve them against the root.
        let lister = Operator::from_parts(source.context().clone(), source.base_service().clone());
        Self {
            source: with_policies(lister, config),
            root: PathBuf::from(source.info().root()),
        }
    }

    async fn resolve_link(&self, path: &str) -> Result<Option<Metadata>> {
        let source_path = self.root.join(path);
        // Checking the link itself avoids traversing absolute targets outside the root.
        if tokio::fs::read_link(&source_path)
            .await
            .is_ok_and(|target| target.is_absolute() && !target.starts_with(&self.root))
        {
            return Ok(None);
        }
        let target = match tokio::fs::canonicalize(source_path).await {
            Ok(target) => target,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(new_std_io_error(error).with_context("path", path).into()),
        };
        if !target.starts_with(&self.root) {
            return Ok(None);
        }
        Ok(Some(self.source.stat(path).await?))
    }
}

impl DirectoryLister for LocalFsLister {
    fn list<'a>(
        &'a self,
        directory: &'a str,
        page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>> {
        Box::pin(async move {
            let entries = open_directory(&self.source, directory, page_size).await?;
            Ok(entries
                .try_filter_map(move |(path, metadata)| async move {
                    if metadata.mode() != EntryMode::Unknown {
                        return Ok(Some((path, metadata)));
                    }
                    validate_child(directory, &path, EntryMode::Unknown)?;
                    Ok(self.resolve_link(&path).await?.map(|target| (path, target)))
                })
                .boxed())
        })
    }
}
