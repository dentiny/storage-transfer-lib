use std::path::{MAIN_SEPARATOR, PathBuf};

use futures_util::TryStreamExt;
use opendal::{EntryMode, Lister, Metadata, Operator, raw::new_std_io_error};
use tokio::fs::{ReadDir, read_dir};
use tokio::sync::{mpsc, watch};

use crate::validation::validate_key;
use crate::{Error, ObjectTask, Result, TransferLimits, TransferProgress};

enum SourceLister {
    Storage(Lister),
    Local {
        root: PathBuf,
        directories: Vec<ReadDir>,
    },
}

impl SourceLister {
    async fn new(source: &Operator, page_size: usize) -> Result<Self> {
        if source.info().scheme() == "fs" {
            let root = PathBuf::from(source.info().root());
            let directory = read_dir(&root).await.map_err(new_std_io_error)?;
            return Ok(Self::Local {
                root,
                directories: vec![directory],
            });
        }
        Ok(Self::Storage(
            source
                .lister_with("/")
                .recursive(true)
                .limit(page_size)
                .await?,
        ))
    }

    async fn next(&mut self, source: &Operator) -> Result<Option<(String, Metadata)>> {
        match self {
            Self::Storage(lister) => Ok(lister.try_next().await?.map(|entry| entry.into_parts())),
            Self::Local { root, directories } => {
                // OpenDAL 0.59.5's Fs lister normalizes names before traversal
                // and follows symlinks during metadata completion. Inspect the
                // original entries first; retain only one ReadDir per depth.
                while let Some(directory) = directories.last_mut() {
                    let Some(entry) = directory.next_entry().await.map_err(new_std_io_error)?
                    else {
                        directories.pop();
                        continue;
                    };
                    let absolute = entry.path();
                    let relative = absolute
                        .strip_prefix(&*root)
                        .expect("entry is inside listed root");
                    let path = relative
                        .to_str()
                        .ok_or_else(|| {
                            Error::UnsupportedEntry(relative.to_string_lossy().into_owned())
                        })?
                        .replace(MAIN_SEPARATOR, "/");
                    let kind = entry.file_type().await.map_err(new_std_io_error)?;
                    if kind.is_dir() {
                        directories.push(read_dir(absolute).await.map_err(new_std_io_error)?);
                    } else if kind.is_file() {
                        validate_key(&path)?;
                        let metadata = source.stat(&path).await?;
                        return Ok(Some((path, metadata)));
                    } else {
                        return Err(Error::UnsupportedEntry(path));
                    }
                }
                Ok(None)
            }
        }
    }
}

pub struct BucketProducer {
    source: Operator,
    sender: mpsc::Sender<ObjectTask>,
    list_page_size: usize,
    progress: Option<watch::Sender<TransferProgress>>,
}

impl BucketProducer {
    pub fn new(source: Operator, limits: TransferLimits) -> (Self, mpsc::Receiver<ObjectTask>) {
        let (sender, receiver) = mpsc::channel(limits.max_queued_objects());
        (
            Self {
                source,
                sender,
                list_page_size: limits.list_page_size(),
                progress: None,
            },
            receiver,
        )
    }

    pub(crate) fn with_progress(mut self, progress: watch::Sender<TransferProgress>) -> Self {
        self.progress = Some(progress);
        self
    }

    // Run alongside the consumer. Queue closure alone does not mean listing succeeded;
    // the caller must also check this result. Dropping this future stops production.
    pub async fn run(self) -> Result<()> {
        tokio::select! {
            biased;
            _ = self.sender.closed() => Err(Error::ConsumerClosed),
            result = self.produce() => result,
        }
    }

    async fn produce(&self) -> Result<()> {
        let mut lister = SourceLister::new(&self.source, self.list_page_size).await?;

        loop {
            // Reserve queue capacity before advancing the lister, including fetching another page.
            let permit = self
                .sender
                .reserve()
                .await
                .map_err(|_| Error::ConsumerClosed)?;
            let Some((path, metadata)) = lister.next(&self.source).await? else {
                return Ok(());
            };
            match metadata.mode() {
                EntryMode::FILE => {
                    if let Some(progress) = &self.progress {
                        progress.send_modify(|progress| {
                            progress.listed_objects += 1;
                        });
                    }
                    permit.send(ObjectTask { path, metadata });
                }
                EntryMode::DIR => continue,
                EntryMode::Unknown => return Err(Error::UnsupportedEntry(path)),
            }
        }
    }
}
