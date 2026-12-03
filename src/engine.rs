use std::path::Path;
use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

use crate::lister::{DirectoryLister, LocalFsLister, OpenDalLister};
use crate::operator::with_policies;
use crate::report::Report;
use crate::stats::StatsRun;
use crate::validation::{validate_config, validate_transfer};
use crate::worker::CopyWorker;
use crate::{
    BucketProducer, Error, HttpConcurrencyLimitLayer, Result, TransferConfig, TransferProgress,
    TransferStats,
};

pub struct TransferEngine {
    source: Source,
    destination: Operator,
    config: TransferConfig,
    http_limit: HttpConcurrencyLimitLayer,
    progress: watch::Sender<TransferProgress>,
    stats: watch::Sender<TransferStats>,
    tolerate_errors: bool,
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
        })
    }

    /// Continue after `PermissionDenied` or `NotFound` for individual
    /// link resolutions or object copies. This option is off by default.
    /// Failed entries are recorded when reporting is enabled. A run that
    /// reaches the end with tolerable failures returns [`Error::PartialTransfer`].
    /// Other errors, including directory enumeration and report failures,
    /// still stop the run.
    pub fn with_tolerate_errors(mut self, tolerate_errors: bool) -> Self {
        self.tolerate_errors = tolerate_errors;
        self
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
        self.run_inner(None).await
    }

    pub async fn run_with_report(&mut self, path: &Path) -> Result<TransferProgress> {
        let report = Report::create(path).await?;
        let result = self.run_inner(Some(report.clone())).await;
        let progress = *self.progress.borrow();
        let reported = report.finished(progress, &result).await;
        let progress = result?;
        reported?;
        Ok(progress)
    }

    async fn run_inner(&mut self, report: Option<Report>) -> Result<TransferProgress> {
        self.progress.send_replace(TransferProgress::default());
        let stats_run = StatsRun::new(self.stats.clone());
        let stats = stats_run.stats.clone();
        let layer = self.http_limit.clone().with_stats(stats.clone());
        let source = with_policies(
            self.source.operator().clone().layer(layer.clone()),
            &self.config,
        );
        let destination = with_policies(self.destination.clone().layer(layer), &self.config);
        let lister: Box<dyn DirectoryLister> = match &self.source {
            Source::Local(_) => Box::new(LocalFsLister::new(&source, &self.config)),
            Source::OpenDal(_) => Box::new(OpenDalLister(source.clone())),
        };
        let (producer, queue) = BucketProducer::with_lister(lister, self.config.limits);
        let producer = producer
            .with_progress(self.progress.clone())
            .with_stats(stats.clone());
        let producer = if self.tolerate_errors {
            producer.tolerate_errors(report.clone())
        } else {
            producer
        };
        let mut tasks = JoinSet::new();
        let producer = tasks.spawn(producer.run_counting_failures());
        let queue = Arc::new(Mutex::new(queue));
        let worker = CopyWorker {
            source,
            destination,
            queue: queue.clone(),
            read: self.config.read,
            chunk_size: self.config.chunk_size,
            progress: self.progress.clone(),
            stats: stats.clone(),
            report,
            tolerate_errors: self.tolerate_errors,
        };
        for _ in 0..self.config.limits.worker_count() {
            tasks.spawn(worker.clone().run());
        }

        let mut failure = None;
        let mut failed_entries = 0;
        // After failure, stop listing and queued work, then let active copies finish.
        while let Some(result) = tasks.join_next().await {
            match result.unwrap_or_else(|error| Err(Error::Task(error))) {
                Ok(count) => failed_entries += count,
                Err(error) if failure.is_none() => {
                    failure = Some(error);
                    producer.abort();
                    let mut queue = queue.lock().await;
                    queue.close();
                    while queue.try_recv().is_ok() {
                        stats.update(|stats| stats.copy_queue_size -= 1);
                    }
                }
                Err(_) => {}
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        if failed_entries > 0 {
            return Err(Error::PartialTransfer { failed_entries });
        }
        Ok(*self.progress.borrow())
    }
}
