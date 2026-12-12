use std::path::Path;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use opendal::Operator;
use serde::Serialize;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;

use crate::{Error, ObjectTask, Result, TransferProgress};

const REPORT_BUFFER_CAPACITY: usize = 64 * 1024;

/// Outcome of processing a single object during a transfer run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectStatus {
    Copied,
    SkippedExisting,
    Failed,
}

impl ObjectStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Copied => "copied",
            Self::SkippedExisting => "skipped_existing",
            Self::Failed => "failed",
        }
    }
}

/// Receives lifecycle events during a transfer run.
pub trait TransferObserver: Send + Sync {
    fn on_object<'a>(
        &'a self,
        task: &'a ObjectTask,
        status: ObjectStatus,
        error: Option<&'a Error>,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (task, status, error);
        Box::pin(async { Ok(()) })
    }

    fn on_entry_error<'a>(&'a self, path: &'a str, error: &'a Error) -> BoxFuture<'a, Result<()>> {
        let _ = (path, error);
        Box::pin(async { Ok(()) })
    }

    fn on_finished<'a>(
        &'a self,
        progress: TransferProgress,
        error: Option<&'a Error>,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (progress, error);
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone)]
pub(crate) struct Report {
    file: Arc<Mutex<BufWriter<File>>>,
    source_root: String,
    destination_root: String,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Record<'a> {
    Object {
        path: &'a str,
        source_path: String,
        destination_path: String,
        bytes: u64,
        status: &'static str,
        error: Option<String>,
    },
    EntryError {
        path: &'a str,
        error: String,
    },
    Finished {
        progress: TransferProgress,
        error: Option<String>,
    },
}

impl Report {
    pub async fn create(path: &Path, source: &Operator, destination: &Operator) -> Result<Self> {
        let file = File::options()
            .write(true)
            .create_new(true)
            .open(path)
            .await
            .map_err(Error::Report)?;
        Ok(Self {
            file: Arc::new(Mutex::new(BufWriter::with_capacity(
                REPORT_BUFFER_CAPACITY,
                file,
            ))),
            source_root: normalized_root(source),
            destination_root: normalized_root(destination),
        })
    }

    async fn write_record(&self, record: &Record<'_>, flush: bool) -> Result<()> {
        let mut bytes = serde_json::to_vec(record)
            .map_err(|error| Error::Report(std::io::Error::other(error)))?;
        bytes.push(b'\n');
        let mut file = self.file.lock().await;
        file.write_all(&bytes).await.map_err(Error::Report)?;
        if flush {
            file.flush().await.map_err(Error::Report)?;
        }
        Ok(())
    }
}

impl TransferObserver for Report {
    fn on_object<'a>(
        &'a self,
        task: &'a ObjectTask,
        status: ObjectStatus,
        error: Option<&'a Error>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.write_record(
                &Record::Object {
                    path: &task.path,
                    source_path: format!("{}{}", self.source_root, task.path),
                    destination_path: format!("{}{}", self.destination_root, task.path),
                    bytes: task.metadata.content_length(),
                    status: status.as_str(),
                    error: error.map(ToString::to_string),
                },
                false,
            )
            .await
        })
    }

    fn on_entry_error<'a>(&'a self, path: &'a str, error: &'a Error) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.write_record(
                &Record::EntryError {
                    path,
                    error: error.to_string(),
                },
                false,
            )
            .await
        })
    }

    fn on_finished<'a>(
        &'a self,
        progress: TransferProgress,
        error: Option<&'a Error>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.write_record(
                &Record::Finished {
                    progress,
                    error: error.map(ToString::to_string),
                },
                true,
            )
            .await
        })
    }
}

fn normalized_root(operator: &Operator) -> String {
    let root = operator.info().root();
    if operator.info().scheme() == "fs" {
        root
    } else {
        root.trim_start_matches('/').to_owned()
    }
}
