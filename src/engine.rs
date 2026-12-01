use std::path::Path;
use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

use crate::operator::with_policies;
use crate::report::Report;
use crate::validation::{validate_config, validate_transfer};
use crate::worker::CopyWorker;
use crate::{
    BucketProducer, CopyOptions, Error, HttpConcurrencyLimitLayer, Result, TransferConfig,
    TransferLimits, TransferProgress,
};

pub struct TransferEngine {
    source: Operator,
    destination: Operator,
    limits: TransferLimits,
    copy: CopyOptions,
    progress: watch::Sender<TransferProgress>,
}

impl TransferEngine {
    pub fn new(source: Operator, destination: Operator, config: TransferConfig) -> Result<Self> {
        validate_config(&config)?;
        let limits = config.limits;
        validate_transfer(&source, &destination)?;
        let layer = HttpConcurrencyLimitLayer::new(limits.max_ongoing_http_requests())?;
        let (progress, _) = watch::channel(TransferProgress::default());
        Ok(Self {
            source: with_policies(source.layer(layer.clone()), &config),
            destination: with_policies(destination.layer(layer), &config),
            limits,
            copy: config.copy,
            progress,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<TransferProgress> {
        self.progress.subscribe()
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
        let (producer, queue) = BucketProducer::new(self.source.clone(), self.limits);
        let producer = producer.with_progress(self.progress.clone());
        let mut tasks = JoinSet::new();
        let producer = tasks.spawn(producer.run());
        let queue = Arc::new(Mutex::new(queue));
        let worker = CopyWorker {
            source: self.source.clone(),
            destination: self.destination.clone(),
            queue: queue.clone(),
            options: self.copy,
            progress: self.progress.clone(),
            report,
        };
        for _ in 0..self.limits.worker_count() {
            tasks.spawn(worker.clone().run());
        }

        let mut failure = None;
        // After failure, stop listing and queued work, then let active copies finish.
        while let Some(result) = tasks.join_next().await {
            let result = match result {
                // Only the producer is aborted, after preserving the original failure.
                Err(error)
                    if error.id() == producer.id() && error.is_cancelled() && failure.is_some() =>
                {
                    continue;
                }
                result => result.unwrap_or_else(|error| Err(Error::Task(error))),
            };
            if let Err(error) = result
                && failure.is_none()
            {
                failure = Some(error);
                producer.abort();
                let mut queue = queue.lock().await;
                queue.close();
                while queue.try_recv().is_ok() {}
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(*self.progress.borrow())
    }
}
