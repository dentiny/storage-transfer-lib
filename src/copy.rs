use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use opendal::options::{ReaderOptions, WriteOptions};
use opendal::{Buffer, Capability, ErrorKind, Metadata, Operator, Writer};
use tokio::sync::watch;

use crate::operator::with_policies;
use crate::validation::{validate_config, validate_copy};
use crate::verify::{existing_metadata, verify_existing, verify_metadata};
use crate::{
    Error, HttpConcurrencyLimitLayer, ObjectTask, Result, TransferConfig, TransferProgress,
};

pub(crate) enum CopyOutcome {
    Copied,
    SkippedExisting,
}

// Apply a shared HTTP limiter and retry/timeout policies to this copy.
pub async fn copy_object(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    config: &TransferConfig,
) -> Result<()> {
    validate_config(config)?;
    let layer = HttpConcurrencyLimitLayer::new(config.limits.max_ongoing_http_requests())?;
    copy_prepared(
        &with_policies(source.clone().layer(layer.clone()), config),
        &with_policies(destination.clone().layer(layer), config),
        task,
        config,
        false,
        None,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn copy_prepared(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    config: &TransferConfig,
    resume: bool,
    progress: Option<&watch::Sender<TransferProgress>>,
) -> Result<CopyOutcome> {
    let write_chunk_size = validate_copy(source, destination, task, config)?;
    let size = task.metadata.content_length();
    let metadata = if config.limits.s3_read_metadata()
        && source.info().scheme() == "s3"
        && size > 0
        && size <= config.chunk_size as u64
    {
        if resume && let Some(target) = existing_metadata(destination, &task.path).await? {
            let source_metadata = source.stat(&task.path).await?;
            verify_metadata(&task.path, &source_metadata, &target)?;
            return Ok(CopyOutcome::SkippedExisting);
        }
        None
    } else {
        // Listing lacks headers such as Content-Type and user metadata.
        let metadata = source.stat(&task.path).await?;
        if resume && verify_existing(destination, &task.path, &metadata).await? {
            return Ok(CopyOutcome::SkippedExisting);
        }
        Some(metadata)
    };
    let reader = source
        .reader_options(
            &task.path,
            ReaderOptions {
                chunk: Some(config.chunk_size),
                concurrent: config.read.concurrency,
                prefetch: config.read.prefetch,
                ..Default::default()
            },
        )
        .await?;
    // Poll the same bounded stream used for copying so the first GET can also
    // supply metadata. Keep that first buffer for the write.
    let mut stream = reader.clone().into_stream(0..size).await?;
    let (metadata, first) = match metadata {
        Some(metadata) => (metadata, None),
        None => {
            let first = stream.try_next().await?;
            let metadata = match reader.metadata() {
                Some(metadata) => metadata.clone(),
                None => source.stat(&task.path).await?,
            };
            if first.is_none() || metadata.content_length() != size {
                return Err(opendal::Error::new(
                    ErrorKind::ConditionNotMatch,
                    "source size changed before copying",
                )
                .into());
            }
            (metadata, first)
        }
    };
    let write = write_options(&metadata, destination.info().capability(), write_chunk_size);
    let data = stream::iter(first.map(Ok)).chain(stream);
    match write_object(destination, task, write, data, progress).await {
        Ok(()) => Ok(CopyOutcome::Copied),
        Err(Error::Storage(error))
            if resume
                && matches!(
                    error.kind(),
                    ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists
                ) =>
        {
            // Check the object created by the concurrent writer.
            if verify_existing(destination, &task.path, &metadata).await? {
                Ok(CopyOutcome::SkippedExisting)
            } else {
                Err(error.into())
            }
        }
        Err(error) => Err(error),
    }
}

async fn write_object(
    destination: &Operator,
    task: &ObjectTask,
    write: WriteOptions,
    data: impl Stream<Item = opendal::Result<Buffer>> + Unpin,
    progress: Option<&watch::Sender<TransferProgress>>,
) -> Result<()> {
    let mut writer = destination.writer_options(&task.path, write).await?;
    if let Err(error) = write_data(data, &mut writer, progress).await {
        return abort(&mut writer, error).await;
    }

    // Drain close under the operator's retry/timeout policy before using the writer again.
    if let Err(error) = writer.close().await {
        return abort(&mut writer, error.into()).await;
    }
    Ok(())
}

async fn write_data(
    mut stream: impl Stream<Item = opendal::Result<Buffer>> + Unpin,
    writer: &mut Writer,
    progress: Option<&watch::Sender<TransferProgress>>,
) -> Result<()> {
    while let Some(buffer) = stream.try_next().await? {
        if let Some(progress) = progress {
            progress.send_modify(|progress| progress.read_bytes += buffer.len() as u64);
        }
        // Let the bounded retry finish so abort retains the underlying writer state.
        writer.write(buffer).await?;
    }
    Ok(())
}

async fn abort(writer: &mut Writer, original: Error) -> Result<()> {
    let _ = writer.abort().await;
    Err(original)
}

fn write_options(metadata: &Metadata, capability: Capability, chunk_size: usize) -> WriteOptions {
    WriteOptions {
        if_not_exists: true,
        chunk: Some(chunk_size),
        concurrent: 1,
        content_type: metadata
            .content_type()
            .filter(|_| capability.write_with_content_type)
            .map(str::to_owned),
        content_encoding: metadata
            .content_encoding()
            .filter(|_| capability.write_with_content_encoding)
            .map(str::to_owned),
        content_disposition: metadata
            .content_disposition()
            .filter(|_| capability.write_with_content_disposition)
            .map(str::to_owned),
        cache_control: metadata
            .cache_control()
            .filter(|_| capability.write_with_cache_control)
            .map(str::to_owned),
        user_metadata: metadata
            .user_metadata()
            .filter(|_| capability.write_with_user_metadata)
            .map(|values| {
                values
                    .into_iter()
                    .map(|(key, value)| (key.to_owned(), value.to_owned()))
                    .collect()
            }),
        ..Default::default()
    }
}
