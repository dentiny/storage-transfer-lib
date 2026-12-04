use std::sync::Arc;

use opendal::Operator;
use tokio::sync::{Mutex, mpsc, watch};

use crate::copy::{CopyOutcome, copy_prepared};
use crate::report::Report;
use crate::stats::Stats;

use crate::{ObjectTask, ReadConfig, Result, TransferProgress};

#[derive(Clone)]
pub(crate) struct CopyWorker {
    pub source: Operator,
    pub destination: Operator,
    pub queue: Arc<Mutex<mpsc::Receiver<ObjectTask>>>,
    pub read: ReadConfig,
    pub chunk_size: usize,
    pub progress: watch::Sender<TransferProgress>,
    pub stats: Stats,
    pub report: Option<Report>,
    pub tolerate_errors: bool,
    pub resume: bool,
}

impl CopyWorker {
    pub async fn run(self) -> Result<()> {
        loop {
            let task = self.queue.lock().await.recv().await;
            let Some(task) = task else {
                return Ok(());
            };
            self.stats.update(|stats| stats.copy_queue_size -= 1);
            let _copy = self.stats.track(|stats| &mut stats.active_copies);
            let result = copy_prepared(
                &self.source,
                &self.destination,
                &task,
                self.read,
                self.chunk_size,
                self.resume,
                Some(&self.progress),
            )
            .await;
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
