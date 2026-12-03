mod local;
mod opendal;

use ::opendal::Metadata;
use futures_util::{future::BoxFuture, stream::BoxStream};

use crate::Result;

pub(crate) use self::{local::LocalFsLister, opendal::OpenDalLister};

pub(crate) type DirectoryEntry = (String, Result<Metadata>);
pub(crate) type DirectoryEntries<'a> = BoxStream<'a, Result<DirectoryEntry>>;

/// Supplies source entries to the transfer's directory traversal.
pub(crate) trait DirectoryLister: Send + Sync {
    fn lists_recursively(&self) -> bool {
        false
    }

    /// Streams entries for one directory, including descendants when recursive.
    /// `directory` is relative to the source root, with `/` denoting the root
    /// itself. `page_size` is a pagination hint for the backend.
    ///
    /// # Errors
    ///
    /// Returns setup errors before yielding the stream. Enumeration errors
    /// fail the stream item. Link resolution errors are attached to an entry.
    fn list<'a>(
        &'a self,
        directory: &'a str,
        page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>>;
}
