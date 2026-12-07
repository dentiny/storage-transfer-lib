use std::path::Path;
use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinSet;

use crate::lister::LocalFsLister;
use crate::operator::with_policies;
use crate::report::Report;
use crate::stats::StatsRun;
use crate::validation::{validate_config, validate_descendant, validate_transfer};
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
    resume: bool,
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
    /// # Errors
    ///
    /// Returns an error if the configuration or operator capabilities are invalid.
    pub fn new(source: Operator, destination: Operator, config: TransferConfig) -> Result<Self> {
        Self::from_source(Source::OpenDal(source), destination, config)
    }

    /// Creates an engine for a source built with OpenDAL's `services::Fs`.
    /// The local lister resolves symbolic links within the source root.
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
        validate_transfer(source.operator(), &destination, config.chunk_size)?;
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
            resume: false,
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

    /// Resume by checking existing destination object metadata. If either ETag
    /// is unavailable, skip the existing object. Writes remain create-only.
    ///
    /// # Errors
    /// The destination must support stat.
    pub fn with_verify_existing(mut self) -> Result<Self> {
        if !self.destination.info().capability().stat {
            return Err(Error::Unsupported(
                "checking existing objects requires destination stat".into(),
            ));
        }
        self.resume = true;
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

    /// Copy an explicit stream of file tasks instead of enumerating the source.
    ///
    /// Task paths are relative to the same source and destination roots as
    /// [`Self::run`]. The caller must supply unique paths and their expected file
    /// sizes. The engine retains the usual bounded queue, shared HTTP limit,
    /// source-size checks, and create-only writes.
    pub async fn run_tasks<I>(&mut self, tasks: I) -> Result<TransferProgress>
    where
        I: IntoIterator<Item = ObjectTask>,
        I::IntoIter: Send + 'static,
    {
        self.run_inner(None, Some(Box::new(tasks.into_iter())))
            .await
    }

    pub async fn run_with_report(&mut self, path: &Path) -> Result<TransferProgress> {
        let report = Report::create(path).await?;
        let result = self.run_inner(Some(report.clone()), None).await;
        let progress = *self.progress.borrow();
        let reported = report.finished(progress, &result).await;
        let progress = result?;
        reported?;
        Ok(progress)
    }

    async fn run_inner(
        &mut self,
        report: Option<Report>,
        manifest: Option<Box<dyn Iterator<Item = ObjectTask> + Send>>,
    ) -> Result<TransferProgress> {
        self.progress.send_replace(TransferProgress::default());
        let stats_run = StatsRun::new(self.stats.clone());
        let stats = stats_run.stats.clone();
        let layer = self.http_limit.clone().with_stats(stats.clone());
        let source = with_policies(
            self.source.operator().clone().layer(layer.clone()),
            &self.config,
        );
        let destination = with_policies(self.destination.clone().layer(layer), &self.config);
        let mut tasks = JoinSet::new();
        let (producer, queue) = if let Some(manifest) = manifest {
            let (sender, queue) = mpsc::channel(self.config.limits.max_queued_objects());
            let progress = self.progress.clone();
            let stats = stats.clone();
            let producer = tasks.spawn(async move {
                for task in manifest {
                    validate_descendant(&task.path, task.metadata.mode())?;
                    if !task.metadata.is_file() {
                        return Err(Error::UnsupportedEntry(task.path));
                    }
                    let permit = sender.reserve().await.map_err(|_| Error::ConsumerClosed)?;
                    progress.send_modify(|progress| progress.listed_objects += 1);
                    stats.update(|stats| stats.copy_queue_size += 1);
                    permit.send(task);
                }
                stats.update(|stats| stats.listing_finished = true);
                Ok(())
            });
            (producer, queue)
        } else {
            let (producer, queue) = match &self.source {
                Source::Local(_) => BucketProducer::with_lister(
                    Box::new(LocalFsLister::new(&source, &self.config)),
                    self.config.limits,
                ),
                Source::OpenDal(_) => BucketProducer::new(source.clone(), self.config.limits),
            };
            let producer = producer
                .with_progress(self.progress.clone())
                .with_stats(stats.clone())
                .with_error_tolerance(self.tolerate_errors, report.clone());
            (tasks.spawn(producer.run()), queue)
        };
        let queue = Arc::new(Mutex::new(queue));
        let worker = CopyWorker {
            source,
            destination,
            queue: queue.clone(),
            config: self.config,
            progress: self.progress.clone(),
            stats: stats.clone(),
            report,
            tolerate_errors: self.tolerate_errors,
            resume: self.resume,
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
