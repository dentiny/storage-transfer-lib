use std::path::Path;
use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

#[cfg(feature = "s3-multipart-resume")]
use crate::S3MultipartResume;
use crate::dest_cache::DestinationDirCache;
use crate::lister::{DirectoryLister, LocalFsLister, ManifestLister, OpenDalLister};
use crate::operator::with_policies;
use crate::report::Report;
use crate::stats::StatsRun;
use crate::validation::{validate_config, validate_transfer};
use crate::verify::ExistingPolicy;
use crate::worker::CopyWorker;
use crate::{
    BucketProducer, Error, HttpConcurrencyLimitLayer, ObjectTask, Result, TransferConfig,
    TransferProgress, TransferStats,
};

pub struct TransferEngine {
    source: Source,
    destination: Operator,
    config: TransferConfig,
    http_limit: HttpConcurrencyLimitLayer,
    progress: watch::Sender<TransferProgress>,
    stats: watch::Sender<TransferStats>,
    tolerate_errors: bool,
    skip_links: bool,
    #[cfg(feature = "s3-multipart-resume")]
    multipart: Option<S3MultipartResume>,
}

enum Source {
    OpenDal(Operator),
    Local(Operator),
}

impl Source {
    fn operator(&self) -> &Operator {
        match self {
            Self::OpenDal(operator) | Self::Local(operator) => operator,
        }
    }
}

impl TransferEngine {
    /// Creates an engine that lists the source through the supplied OpenDAL operator.
    ///
    /// Pass operators without their own retry or timeout layers. Set those
    /// policies through `config`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration or operator capabilities are invalid.
    pub fn new(source: Operator, destination: Operator, config: TransferConfig) -> Result<Self> {
        Self::from_source(Source::OpenDal(source), destination, config)
    }

    /// Creates an engine for a source built with OpenDAL's `services::Fs`.
    /// By default, the local lister skips symbolic links and hard-linked files;
    /// call [`Self::with_skip_links`] with `false` to follow symbolic links
    /// within the source root and copy hard-linked files.
    ///
    /// Pass operators without their own retry or timeout layers. Set those
    /// policies through `config`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration or operator capabilities are invalid.
    pub fn new_local(
        source: Operator,
        destination: Operator,
        config: TransferConfig,
    ) -> Result<Self> {
        Self::from_source(Source::Local(source), destination, config)
    }

    fn from_source(source: Source, destination: Operator, config: TransferConfig) -> Result<Self> {
        validate_config(&config)?;
        validate_transfer(source.operator(), &destination, &config)?;
        let http_limit = HttpConcurrencyLimitLayer::new(config.limits.max_ongoing_http_requests())?;
        let (progress, _) = watch::channel(TransferProgress::default());
        let (stats, _) = watch::channel(TransferStats::default());
        Ok(Self {
            source,
            destination,
            config,
            http_limit,
            progress,
            stats,
            tolerate_errors: false,
            skip_links: true,
            #[cfg(feature = "s3-multipart-resume")]
            multipart: None,
        })
    }

    /// Continue after `PermissionDenied` or `NotFound` for individual
    /// link resolutions or object copies. This option is off by default.
    /// Skipped entries are recorded when reporting is enabled.
    /// Other errors, including directory enumeration and report failures,
    /// still stop the run.
    pub fn with_tolerate_errors(mut self, tolerate_errors: bool) -> Self {
        self.tolerate_errors = tolerate_errors;
        self
    }

    /// Skip symbolic links and hard-linked files (`nlink > 1` on Unix) when
    /// listing a local filesystem source via [`Self::new_local`]. This option
    /// is enabled by default.
    ///
    /// When disabled, symbolic links within the source root are followed and
    /// hard-linked files are copied.
    pub fn with_skip_links(mut self, skip_links: bool) -> Self {
        self.skip_links = skip_links;
        self
    }

    /// Configure how existing destination objects are handled.
    /// Defaults to [`ExistingPolicy::Skip`]. Writes remain create-only.
    ///
    /// # Errors
    /// [`ExistingPolicy::Verify`] requires the destination to support stat.
    pub fn with_existing_policy(mut self, policy: ExistingPolicy) -> Result<Self> {
        if policy == ExistingPolicy::Verify && !self.destination.info().capability().stat {
            return Err(Error::Unsupported(
                "checking existing objects requires destination stat".into(),
            ));
        }
        self.config.existing_policy = policy;
        Ok(self)
    }

    /// Verify existing destination object metadata instead of blindly skipping
    /// existing destination objects. Shorthand for
    /// [`Self::with_existing_policy`] with [`ExistingPolicy::Verify`].
    ///
    /// # Errors
    /// The destination must support stat.
    pub fn with_verify_existing(self) -> Result<Self> {
        self.with_existing_policy(ExistingPolicy::Verify)
    }

    /// Enable or disable batched per-directory destination `ListObjectsV2`
    /// caching when [`ExistingPolicy::Skip`] is active. Disabled by default
    /// (falls back to per-object destination `stat`).
    pub fn with_batch_list_existing(mut self, enabled: bool) -> Self {
        self.config.batch_list_existing = enabled;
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

    // A mutable borrow allows one transfer at a time per engine.
    pub async fn run(&mut self) -> Result<TransferProgress> {
        self.run_inner(None, None).await
    }

    /// Copy the supplied file tasks without listing the source backend.
    /// Paths must be unique and relative to the transfer roots.
    pub async fn run_tasks(&mut self, tasks: Vec<ObjectTask>) -> Result<TransferProgress> {
        self.run_inner(None, Some(ManifestLister(tasks))).await
    }

    pub async fn run_with_report(&mut self, path: &Path) -> Result<TransferProgress> {
        self.run_reporting(path, None).await
    }

    /// Copy an explicit manifest and write the usual per-object audit report.
    pub async fn run_tasks_with_report(
        &mut self,
        tasks: Vec<ObjectTask>,
        path: &Path,
    ) -> Result<TransferProgress> {
        self.run_reporting(path, Some(ManifestLister(tasks))).await
    }

    async fn run_reporting(
        &mut self,
        path: &Path,
        manifest: Option<ManifestLister>,
    ) -> Result<TransferProgress> {
        let report = Report::create(path).await?;
        let result = self.run_inner(Some(report.clone()), manifest).await;
        let progress = *self.progress.borrow();
        let reported = report.finished(progress, &result).await;
        let progress = result?;
        reported?;
        Ok(progress)
    }

    async fn run_inner(
        &mut self,
        report: Option<Report>,
        manifest: Option<ManifestLister>,
    ) -> Result<TransferProgress> {
        self.progress.send_replace(TransferProgress::default());
        let stats_run = StatsRun::new(self.stats.clone());
        let stats = stats_run.stats.clone();
        let layer = self.http_limit.clone().with_stats(stats.clone());
        let total_http = self.config.limits.max_ongoing_http_requests();
        // When the HTTP budget is large enough, reserve a slice of permits so
        // fast destination writes are never starved in FIFO order behind slow
        // WAN source reads, while still enforcing the single shared HTTP limit.
        let source_layer = if total_http >= 4 {
            let write_reserve = self
                .config
                .limits
                .write_concurrency()
                .min(total_http / 4)
                .max(1);
            layer.with_side_cap(total_http - write_reserve)
        } else {
            layer.clone()
        };
        let source = with_policies(
            self.source.operator().clone().layer(source_layer),
            &self.config,
        );
        let destination =
            with_policies(self.destination.clone().layer(layer.clone()), &self.config);
        let lister: Box<dyn DirectoryLister> = match (manifest, &self.source) {
            (Some(manifest), _) => Box::new(manifest),
            (None, Source::Local(_)) => {
                Box::new(LocalFsLister::new(&source, &self.config, self.skip_links))
            }
            (None, Source::OpenDal(_)) => {
                Box::new(OpenDalLister::new(source.clone(), self.config.limits))
            }
        };
        let (producer, queue) = BucketProducer::with_lister(lister, self.config.limits);
        let producer = producer
            .with_progress(self.progress.clone())
            .with_stats(stats.clone())
            .with_error_tolerance(self.tolerate_errors, report.clone());
        let mut tasks = JoinSet::new();
        let producer = tasks.spawn(producer.run());
        let queue = Arc::new(Mutex::new(queue));
        let dest_cache = (self.config.batch_list_existing
            && self.config.existing_policy == ExistingPolicy::Skip
            && destination.info().capability().list)
            .then(DestinationDirCache::default);
        let worker = CopyWorker {
            source,
            destination,
            queue: queue.clone(),
            config: self.config,
            progress: self.progress.clone(),
            stats: stats.clone(),
            report,
            tolerate_errors: self.tolerate_errors,
            dest_cache,
            #[cfg(feature = "s3-multipart-resume")]
            multipart: self.multipart.clone().map(|resume| (resume, layer)),
        };
        for _ in 0..self.config.limits.worker_count() {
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
