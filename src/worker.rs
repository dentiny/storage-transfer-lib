use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, mpsc, watch};

use crate::copy::{CopyContext, CopyOutcome, ObjectCopier, copy_prepared};
use crate::existing::DestinationDirCache;
use crate::report::Report;
use crate::stats::Stats;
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
    pub copier: Option<Arc<dyn ObjectCopier>>,
}

impl CopyWorker {
    async fn copy(&self, task: &ObjectTask) -> Result<CopyOutcome> {
        let ctx = CopyContext {
            source: &self.source,
            destination: &self.destination,
            config: &self.config,
            progress: Some(&self.progress),
            dest_cache: self.dest_cache.as_ref(),
        };
        if let Some(copier) = &self.copier
            && copier.handles(task)
        {
            return copier.copy(&ctx, task).await;
        }
        copy_prepared(&ctx, task).await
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
