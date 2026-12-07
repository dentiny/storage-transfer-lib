mod local;
mod opendal;

use ::opendal::Metadata;
use futures_util::{
    StreamExt,
    future::BoxFuture,
    stream::{self, BoxStream},
};

use crate::{Error, ObjectTask, Result};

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

pub(crate) struct ManifestLister(pub(crate) Vec<ObjectTask>);

impl DirectoryLister for ManifestLister {
    fn lists_recursively(&self) -> bool {
        true
    }

    fn list<'a>(
        &'a self,
        _directory: &'a str,
        _page_size: usize,
    ) -> BoxFuture<'a, Result<DirectoryEntries<'a>>> {
        Box::pin(async move {
            let entries = self.0.iter().cloned().map(|task| {
                if !task.metadata.is_file() {
                    return Err(Error::UnsupportedEntry(task.path));
                }
                Ok((task.path, Ok(task.metadata)))
            });
            Ok(stream::iter(entries).boxed())
        })
    }
}
