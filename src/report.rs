use std::path::Path;
use std::sync::Arc;

use opendal::Operator;
use serde::Serialize;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;

use crate::copy::CopyOutcome;
use crate::{Error, ObjectTask, Result, TransferProgress};

const REPORT_BUFFER_CAPACITY: usize = 64 * 1024;

#[derive(Clone)]
pub(crate) struct Report(Arc<Mutex<BufWriter<File>>>);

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
    pub async fn create(path: &Path) -> Result<Self> {
        let file = File::options()
            .write(true)
            .create_new(true)
            .open(path)
            .await
            .map_err(Error::Report)?;
        Ok(Self(Arc::new(Mutex::new(BufWriter::with_capacity(
            REPORT_BUFFER_CAPACITY,
            file,
        )))))
    }

    pub async fn object(
        &self,
        task: &ObjectTask,
        result: &Result<CopyOutcome>,
        source: &Operator,
        destination: &Operator,
    ) -> Result<()> {
        self.append(&Record::Object {
            path: &task.path,
            source_path: full_path(source, &task.path),
            destination_path: full_path(destination, &task.path),
            bytes: task.metadata.content_length(),
            status: match result {
                Ok(CopyOutcome::Copied) => "copied",
                Ok(CopyOutcome::SkippedExisting) => "skipped_existing",
                Err(_) => "failed",
            },
            error: result.as_ref().err().map(ToString::to_string),
        })
        .await
    }

    pub async fn finished(
        &self,
        progress: TransferProgress,
        result: &Result<TransferProgress>,
    ) -> Result<()> {
        self.append_and_flush(&Record::Finished {
            progress,
            error: result.as_ref().err().map(ToString::to_string),
        })
        .await
    }

    pub async fn entry_error(&self, path: &str, error: &Error) -> Result<()> {
        self.append(&Record::EntryError {
            path,
            error: error.to_string(),
        })
        .await
    }

    async fn append(&self, record: &Record<'_>) -> Result<()> {
        let mut bytes = serde_json::to_vec(record)
            .map_err(|error| Error::Report(std::io::Error::other(error)))?;
        bytes.push(b'\n');
        let mut file = self.0.lock().await;
        file.write_all(&bytes).await.map_err(Error::Report)
    }

    async fn append_and_flush(&self, record: &Record<'_>) -> Result<()> {
        let mut bytes = serde_json::to_vec(record)
            .map_err(|error| Error::Report(std::io::Error::other(error)))?;
        bytes.push(b'\n');
        let mut file = self.0.lock().await;
        file.write_all(&bytes).await.map_err(Error::Report)?;
        file.flush().await.map_err(Error::Report)
    }
}

fn full_path(operator: &Operator, path: &str) -> String {
    let root = operator.info().root();
    let root = if operator.info().scheme() == "fs" {
        root.as_str()
    } else {
        root.trim_start_matches('/')
    };
    format!("{root}{path}")
}
