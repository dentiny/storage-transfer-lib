mod local;
mod opendal;

use ::opendal::Metadata;
use futures_util::{future::BoxFuture, stream::BoxStream};

use crate::Result;

pub(crate) use self::{local::LocalFsLister, opendal::OpenDalLister};

pub(crate) type DirectoryEntry = (String, Metadata);
pub(crate) type DirectoryEntries<'a> = BoxStream<'a, Result<DirectoryEntry>>;

pub(crate) trait DirectoryLister: Send + Sync {
    fn list<'a>(
        &'a self,
        directory: &'a str,
        page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>>;
}
