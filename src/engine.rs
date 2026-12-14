use std::path::PathBuf;
use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

#[cfg(feature = "s3-multipart-resume")]
use crate::S3MultipartResume;
use crate::copy::ObjectCopier;
use crate::existing::{DestinationDirCache, ExistingLookup};
use crate::lister::{DirectoryLister, LocalFsLister, ManifestLister, OpenDalLister};
use crate::report::{Report, TransferObserver};
use crate::stats::StatsRun;
use crate::validation::{validate_config, validate_transfer};
use crate::worker::CopyWorker;
use crate::{
    BucketProducer, Error, HttpConcurrencyLimitLayer, ObjectTask, Result, TransferConfig,
    TransferProgress, TransferStats,
};

enum OutputObserver {
    None,
    Jsonl(PathBuf),
    Custom(Arc<dyn TransferObserver>),
}

pub struct TransferEngine {
    source: Operator,
    destination: Operator,
    config: TransferConfig,
    source_http: HttpConcurrencyLimitLayer,
    dest_http: HttpConcurrencyLimitLayer,
    progress: watch::Sender<TransferProgress>,
    stats: watch::Sender<TransferStats>,
    output: OutputObserver,
    #[cfg(feature = "s3-multipart-resume")]
    multipart: Option<S3MultipartResume>,
}

impl TransferEngine {
    /// Creates an engine that transfers objects from `source` to `destination`
    /// under `config`.
    ///
    /// Local filesystem (`fs`) sources automatically use symlink/hard-link
    /// aware listing governed by [`TransferConfig::listing`]. Pass operators
    /// without their own retry or timeout layers; set those policies through
    /// `config`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration or operator capabilities are invalid.
    pub fn new(source: Operator, destination: Operator, config: TransferConfig) -> Result<Self> {
        validate_config(&config)?;
        validate_transfer(&source, &destination, &config)?;
        let (source_http, dest_http) = match split_http_budget(&config) {
            Some((src, dst)) => (
                HttpConcurrencyLimitLayer::new(src)?,
                HttpConcurrencyLimitLayer::new(dst)?,
            ),
            None => {
                let shared =
                    HttpConcurrencyLimitLayer::new(config.limits.max_ongoing_http_requests)?;
                (shared.clone(), shared)
            }
        };
        let (progress, _) = watch::channel(TransferProgress::default());
        let (stats, _) = watch::channel(TransferStats::default());
        Ok(Self {
            source,
            destination,
            config,
            source_http,
            dest_http,
            progress,
            stats,
            output: OutputObserver::None,
            #[cfg(feature = "s3-multipart-resume")]
            multipart: None,
        })
    }

    /// Write a per-object JSONL audit report to `path` during transfer runs.
    /// Replaces any previously configured observer.
    pub fn with_report(mut self, path: impl Into<PathBuf>) -> Self {
        self.output = OutputObserver::Jsonl(path.into());
        self
    }

    /// Attach a custom [`TransferObserver`] to receive per-object, entry-error,
    /// and run-completion events. Replaces any previously configured report.
    pub fn with_observer(mut self, observer: impl TransferObserver + 'static) -> Self {
        self.output = OutputObserver::Custom(Arc::new(observer));
        self
    }

    /// Enable restart-safe multipart for large objects on an S3 destination.
    ///
    /// The supplied S3 client controls retries and timeouts for multipart
    /// requests. Those requests share the engine HTTP concurrency budget.
    #[cfg(feature = "s3-multipart-resume")]
    pub fn with_s3_multipart_resume(mut self, resume: S3MultipartResume) -> Result<Self> {
        resume.validate(&self.destination)?;
        self.multipart = Some(resume);
        Ok(self)
    }

    pub fn subscribe(&self) -> watch::Receiver<TransferProgress> {
        self.progress.subscribe()
    }

    /// Observe queue sizes and active work while a transfer is running.
    /// Release borrowed snapshots before awaiting, as with [`Self::subscribe`].
    pub fn subscribe_stats(&self) -> watch::Receiver<TransferStats> {
        self.stats.subscribe()
    }

    /// List the source backend and copy all discovered file objects.
    // A mutable borrow allows one transfer at a time per engine.
    pub async fn run(&mut self) -> Result<TransferProgress> {
        self.execute(None).await
    }

    /// Copy the supplied file tasks without listing the source backend.
    /// Paths must be unique and relative to the transfer roots.
    pub async fn run_tasks(&mut self, tasks: Vec<ObjectTask>) -> Result<TransferProgress> {
        self.execute(Some(ManifestLister(tasks))).await
    }

    async fn execute(&mut self, manifest: Option<ManifestLister>) -> Result<TransferProgress> {
        let observer: Option<Arc<dyn TransferObserver>> = match &self.output {
            OutputObserver::None => None,
            OutputObserver::Jsonl(path) => Some(Arc::new(
                Report::create(path, &self.source, &self.destination).await?,
            )),
            OutputObserver::Custom(observer) => Some(observer.clone()),
        };
        let result = self.run_inner(observer.clone(), manifest).await;
        let progress = *self.progress.borrow();
        let reported = match &observer {
            Some(observer) => observer.on_finished(progress, result.as_ref().err()).await,
            None => Ok(()),
        };
        let progress = result?;
        reported?;
        Ok(progress)
    }

    async fn run_inner(
        &mut self,
        observer: Option<Arc<dyn TransferObserver>>,
        manifest: Option<ManifestLister>,
    ) -> Result<TransferProgress> {
        self.progress.send_replace(TransferProgress::default());
        let stats_run = StatsRun::new(self.stats.clone());
        let stats = stats_run.stats.clone();
        let source_layer = self.source_http.clone().with_stats(stats.clone());
        let dest_layer = self.dest_http.clone().with_stats(stats.clone());
        let source = self
            .config
            .apply_policies(self.source.clone().layer(source_layer));
        let destination = self
            .config
            .apply_policies(self.destination.clone().layer(dest_layer.clone()));
        let lister: Box<dyn DirectoryLister> = match manifest {
            Some(manifest) => Box::new(manifest),
            None if self.source.info().scheme() == "fs" => Box::new(LocalFsLister::new(
                &source,
                &self.config,
                self.config.listing.skip_links,
            )),
            None => Box::new(OpenDalLister::new(source.clone(), self.config.listing.mode)),
        };
        let (producer, queue) = BucketProducer::with_lister(lister, self.config.limits);
        let producer = producer
            .with_progress(self.progress.clone())
            .with_stats(stats.clone())
            .with_error_tolerance(self.config.tolerate_errors, observer.clone());
        let mut tasks = JoinSet::new();
        let producer = tasks.spawn(producer.run());
        let queue = Arc::new(Mutex::new(queue));
        let dest_cache = (self.config.existing_policy.lookup() == Some(ExistingLookup::List))
            .then(DestinationDirCache::default);
        #[cfg(feature = "s3-multipart-resume")]
        let copier: Option<Arc<dyn ObjectCopier>> = self
            .multipart
            .clone()
            .map(|resume| Arc::new(resume.into_copier(dest_layer)) as Arc<dyn ObjectCopier>);
        #[cfg(not(feature = "s3-multipart-resume"))]
        let copier: Option<Arc<dyn ObjectCopier>> = None;
        let worker = CopyWorker {
            source,
            destination,
            queue: queue.clone(),
            config: self.config,
            progress: self.progress.clone(),
            stats: stats.clone(),
            observer,
            tolerate_errors: self.config.tolerate_errors,
            dest_cache,
            copier,
        };
        for _ in 0..self.config.limits.effective_copy_concurrency() {
            tasks.spawn(worker.clone().run());
        }

        let mut failure = None;
        // After failure, stop listing and queued work, then let active copies finish.
        while let Some(result) = tasks.join_next().await {
            let result = result.unwrap_or_else(|error| Err(Error::Task(error)));
            if let Err(error) = result
                && failure.is_none()
            {
                failure = Some(error);
                producer.abort();
                let mut queue = queue.lock().await;
                queue.close();
                while queue.try_recv().is_ok() {
                    stats.update(|stats| stats.copy_queue_size -= 1);
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(*self.progress.borrow())
    }
}

/// Split `max_ongoing_http_requests` into independent source (read) and
/// destination (write) budgets so slow source reads cannot block fast
/// destination writes in a shared FIFO semaphore. Returns `None` for small
/// budgets (`< 4`) where both sides share the single semaphore.
fn split_http_budget(config: &TransferConfig) -> Option<(usize, usize)> {
    let total = config.limits.max_ongoing_http_requests;
    if total < 4 {
        return None;
    }
    let write_demand = config
        .limits
        .effective_copy_concurrency()
        .saturating_mul(config.limits.effective_write_concurrency());
    let dest = write_demand.min(total / 2).max(1);
    Some((total - dest, dest))
}

#[cfg(test)]
mod tests {
    use super::split_http_budget;
    use crate::{TransferConfig, TransferLimits};

    #[test]
    fn splits_http_budget_between_source_and_destination() {
        let mut cfg = TransferConfig::default();
        cfg.limits.max_ongoing_http_requests = 2;
        assert_eq!(split_http_budget(&cfg), None);

        cfg.limits = TransferLimits {
            max_ongoing_http_requests: 64,
            copy_concurrency: Some(1),
            write_concurrency: 1,
            ..TransferLimits::default()
        };
        assert_eq!(split_http_budget(&cfg), Some((63, 1)));

        cfg.limits = TransferLimits {
            max_ongoing_http_requests: 256,
            copy_concurrency: Some(32),
            write_concurrency: 8,
            ..TransferLimits::default()
        };
        assert_eq!(split_http_budget(&cfg), Some((128, 128)));
    }
}
