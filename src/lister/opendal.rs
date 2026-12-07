use ::opendal::{Metadata, Operator};
use futures_util::{Stream, StreamExt, TryStreamExt, future::BoxFuture};

use crate::{Error, Result, TransferLimits};

use super::{DirectoryEntries, DirectoryLister};

pub(crate) struct OpenDalLister {
    source: Operator,
    recursive: bool,
}

impl OpenDalLister {
    pub(crate) fn new(source: Operator, limits: TransferLimits) -> Self {
        let recursive = limits.flat_s3_listing() && source.info().scheme() == "s3";
        Self { source, recursive }
    }
}

impl DirectoryLister for OpenDalLister {
    fn lists_recursively(&self) -> bool {
        self.recursive
    }

    fn list<'a>(
        &'a self,
        directory: &'a str,
        page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>> {
        Box::pin(async move {
            Ok(
                open_directory(&self.source, directory, page_size, self.recursive)
                    .await?
                    .map_ok(|(path, metadata)| (path, Ok(metadata)))
                    .boxed(),
            )
        })
    }
}

pub(super) async fn open_directory(
    source: &Operator,
    directory: &str,
    page_size: usize,
    recursive: bool,
) -> Result<impl Stream<Item = Result<(String, Metadata)>> + Send> {
    Ok(source
        .lister_with(directory)
        .recursive(recursive)
        .limit(page_size)
        .await?
        .map_ok(|entry| entry.into_parts())
        .map_err(Error::from))
}
