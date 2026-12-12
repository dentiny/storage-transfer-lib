use std::sync::{Arc, Mutex};

use futures_util::TryStreamExt;
use opendal::{EntryMode, Operator};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinSet;

use crate::lister::{DirectoryLister, OpenDalLister};
use crate::report::TransferObserver;
use crate::stats::Stats;
use crate::validation::{validate_child, validate_descendant};
use crate::{Error, ListingMode, ObjectTask, Result, TransferLimits, TransferProgress};

pub struct BucketProducer {
    lister: Box<dyn DirectoryLister>,
    sender: mpsc::Sender<ObjectTask>,
    list_page_size: usize,
    list_concurrency: usize,
    progress: Option<watch::Sender<TransferProgress>>,
    stats: Option<Stats>,
    tolerate_errors: bool,
    observer: Option<Arc<dyn TransferObserver>>,
}

#[derive(Default)]
struct PendingDirectories {
    paths: Mutex<Vec<String>>,
    ready: Notify,
}

impl BucketProducer {
    pub fn new(source: Operator, limits: TransferLimits) -> (Self, mpsc::Receiver<ObjectTask>) {
        Self::with_mode(source, limits, ListingMode::default())
    }

    pub fn with_mode(
        source: Operator,
        limits: TransferLimits,
        mode: ListingMode,
    ) -> (Self, mpsc::Receiver<ObjectTask>) {
        Self::with_lister(Box::new(OpenDalLister::new(source, mode)), limits)
    }

    pub(crate) fn with_lister(
        lister: Box<dyn DirectoryLister>,
        limits: TransferLimits,
    ) -> (Self, mpsc::Receiver<ObjectTask>) {
        let (sender, receiver) = mpsc::channel(limits.max_queued_objects.max(1));
        (
            Self {
                lister,
                sender,
                list_page_size: limits.list_page_size().max(1),
                list_concurrency: limits.list_concurrency.max(1),
                progress: None,
                stats: None,
                tolerate_errors: false,
                observer: None,
            },
            receiver,
        )
    }

    pub(crate) fn with_progress(mut self, progress: watch::Sender<TransferProgress>) -> Self {
        self.progress = Some(progress);
        self
    }

    pub(crate) fn with_stats(mut self, stats: Stats) -> Self {
        self.stats = Some(stats);
        self
    }

    pub(crate) fn with_error_tolerance(
        mut self,
        enabled: bool,
        observer: Option<Arc<dyn TransferObserver>>,
    ) -> Self {
        self.tolerate_errors = enabled;
        self.observer = observer;
        self
    }

    // Run alongside the consumer. Queue closure alone does not mean listing succeeded;
    // the caller must also check this result. Dropping this future stops production.
    pub async fn run(self) -> Result<()> {
        let producer = Arc::new(self);
        tokio::select! {
            biased;
            _ = producer.sender.closed() => Err(Error::ConsumerClosed),
            result = producer.produce() => {
                if result.is_ok()
                    && let Some(stats) = &producer.stats
                {
                    stats.update(|stats| stats.listing_finished = true);
                }
                result
            },
        }
    }

    async fn produce(self: &Arc<Self>) -> Result<()> {
        // Directory discovery must not wait for task slots or file capacity:
        // all listing tasks could otherwise block while trying to queue children.
        let pending = Arc::new(PendingDirectories::default());
        let mut tasks = JoinSet::new();
        tasks.spawn(self.clone().list_directory("/".into(), pending.clone()));
        loop {
            // Prefer newly discovered subtrees when a listing slot opens.
            while tasks.len() < self.list_concurrency {
                let Some(directory) = pending.paths.lock().unwrap().pop() else {
                    break;
                };
                if let Some(stats) = &self.stats {
                    stats.update(|stats| stats.list_queue_size -= 1);
                }
                tasks.spawn(self.clone().list_directory(directory, pending.clone()));
            }
            if tasks.is_empty() {
                break;
            }
            tokio::select! {
                Some(result) = tasks.join_next() => {
                    result.map_err(Error::Task)??;
                }
                _ = pending.ready.notified(), if tasks.len() < self.list_concurrency => {}
            }
        }
        Ok(())
    }

    async fn list_directory(
        self: Arc<Self>,
        directory: String,
        pending: Arc<PendingDirectories>,
    ) -> Result<()> {
        let _listing = self
            .stats
            .as_ref()
            .map(|stats| stats.track(|stats| &mut stats.active_listings));
        let recursive = self.lister.lists_recursively();
        let mut entries = self.lister.list(&directory, self.list_page_size).await?;
        while let Some((mut path, metadata)) = entries.try_next().await? {
            let metadata = match metadata {
                Ok(metadata) => metadata,
                Err(error) if self.tolerate_errors && error.is_tolerable() => {
                    if let Some(observer) = &self.observer {
                        observer.on_entry_error(&path, &error).await?;
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            if metadata.mode().is_dir() {
                if path == directory {
                    continue;
                }
                if !path.ends_with('/') {
                    // Resolved directory links and some S3 common prefixes
                    // arrive without a trailing delimiter.
                    path.push('/');
                }
            }
            if recursive {
                validate_descendant(&path, metadata.mode())?;
                if metadata.mode().is_dir() {
                    continue;
                }
            } else {
                validate_child(&directory, &path, metadata.mode())?;
            }
            match metadata.mode() {
                EntryMode::FILE => {
                    let permit = self
                        .sender
                        .reserve()
                        .await
                        .map_err(|_| Error::ConsumerClosed)?;
                    if let Some(progress) = &self.progress {
                        progress.send_modify(|progress| {
                            progress.listed_objects += 1;
                        });
                    }
                    if let Some(stats) = &self.stats {
                        stats.update(|stats| stats.copy_queue_size += 1);
                    }
                    permit.send(ObjectTask { path, metadata });
                }
                EntryMode::DIR => {
                    if let Some(stats) = &self.stats {
                        stats.update(|stats| stats.list_queue_size += 1);
                    }
                    pending.paths.lock().unwrap().push(path);
                    pending.ready.notify_one();
                }
                EntryMode::Unknown => {
                    let error = Error::UnsupportedEntry(path.clone());
                    if self.tolerate_errors && error.is_tolerable() {
                        if let Some(observer) = &self.observer {
                            observer.on_entry_error(&path, &error).await?;
                        }
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}
