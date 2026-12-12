use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, mpsc, watch};

use crate::copy::{CopyOutcome, copy_prepared};
use crate::dest_cache::DestinationDirCache;
use crate::report::Report;
use crate::stats::Stats;

#[cfg(feature = "s3-multipart-resume")]
use crate::{HttpConcurrencyLimitLayer, S3MultipartResume};
use crate::{ObjectTask, Result, TransferConfig, TransferProgress};

#[derive(Clone)]
pub(crate) struct CopyWorker {
    pub source: Operator,
    pub destination: Operator,
    pub queue: Arc<Mutex<mpsc::Receiver<ObjectTask>>>,
    pub config: TransferConfig,
    pub progress: watch::Sender<TransferProgress>,
    pub stats: Stats,
    pub report: Option<Report>,
    pub tolerate_errors: bool,
    pub dest_cache: Option<DestinationDirCache>,
    #[cfg(feature = "s3-multipart-resume")]
    pub multipart: Option<(S3MultipartResume, HttpConcurrencyLimitLayer)>,
}

impl CopyWorker {
    async fn copy(&self, task: &ObjectTask) -> Result<CopyOutcome> {
        #[cfg(feature = "s3-multipart-resume")]
        if let Some((resume, http)) = &self.multipart
            && resume.covers(task)
        {
            return resume
                .copy(
                    &self.source,
                    &self.destination,
                    task,
                    &self.config,
                    http,
                    &self.progress,
                    self.dest_cache.as_ref(),
                )
                .await;
        }
        copy_prepared(
            &self.source,
            &self.destination,
            task,
            &self.config,
            Some(&self.progress),
            self.dest_cache.as_ref(),
        )
        .await
    }

    pub async fn run(self) -> Result<()> {
        loop {
            let task = self.queue.lock().await.recv().await;
            let Some(task) = task else {
                return Ok(());
            };
            self.stats.update(|stats| stats.copy_queue_size -= 1);
            let _copy = self.stats.track(|stats| &mut stats.active_copies);
            let result = self.copy(&task).await;
            if matches!(result, Ok(CopyOutcome::Copied)) {
                self.progress.send_modify(|progress| {
                    progress.copied_objects += 1;
                    progress.copied_bytes += task.metadata.content_length();
                });
            }
            let reported = match &self.report {
                Some(report) => {
                    report
                        .object(&task, &result, &self.source, &self.destination)
                        .await
                }
                None => Ok(()),
            };
            if self.tolerate_errors && result.as_ref().is_err_and(|error| error.is_tolerable()) {
                reported?;
            } else {
                result.and(reported)?;
            }
        }
    }
}
