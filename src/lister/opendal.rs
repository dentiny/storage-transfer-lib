use ::opendal::{Metadata, Operator};
use futures_util::{Stream, StreamExt, TryStreamExt, future::BoxFuture};

use crate::{Error, Result};

use super::{DirectoryEntries, DirectoryLister};

pub(crate) struct OpenDalLister(pub(crate) Operator);

impl DirectoryLister for OpenDalLister {
    fn list<'a>(
        &'a self,
        directory: &'a str,
        page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>> {
        Box::pin(async move {
            Ok(open_directory(&self.0, directory, page_size)
                .await?
                .map_ok(|(path, metadata)| (path, Ok(metadata)))
                .boxed())
        })
    }
}

pub(super) async fn open_directory(
    source: &Operator,
    directory: &str,
    page_size: usize,
) -> Result<impl Stream<Item = Result<(String, Metadata)>> + Send> {
    Ok(source
        .lister_with(directory)
        .recursive(false)
        .limit(page_size)
        .await?
        .map_ok(|entry| entry.into_parts())
        .map_err(Error::from))
}
