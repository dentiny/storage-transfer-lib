use futures_util::future::BoxFuture;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use opendal::options::{ReaderOptions, WriteOptions};
use opendal::{Buffer, Capability, ErrorKind, Metadata, Operator, Writer};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::existing::{
    DestinationDirCache, ExistingPolicy, ensure_file, lookup_existing, verify_existing,
    verify_metadata,
};
use crate::validation::{validate_config, validate_copy, validate_source_size};
use crate::{
    Error, HttpConcurrencyLimitLayer, ObjectTask, Result, TransferConfig, TransferProgress,
};

pub(crate) enum CopyOutcome {
    Copied,
    SkippedExisting,
}

pub(crate) struct CopyContext<'a> {
    pub source: &'a Operator,
    pub destination: &'a Operator,
    pub config: &'a TransferConfig,
    pub progress: Option<&'a watch::Sender<TransferProgress>>,
    pub dest_cache: Option<&'a DestinationDirCache>,
}

pub(crate) trait ObjectCopier: Send + Sync {
    fn handles(&self, task: &ObjectTask) -> bool;

    fn copy<'a>(
        &'a self,
        ctx: &'a CopyContext<'a>,
        task: &'a ObjectTask,
    ) -> BoxFuture<'a, Result<CopyOutcome>>;
}

/// Copies a single object using the retry and timeout policies in `config`.
/// Pass operators without their own `RetryLayer` or `TimeoutLayer` so the
/// transfer has one retry policy and one per-attempt timeout.
pub async fn copy_object(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    config: &TransferConfig,
) -> Result<()> {
    validate_config(config)?;
    let source_http = HttpConcurrencyLimitLayer::new(config.limits.read_http_concurrency)?;
    let dest_http = HttpConcurrencyLimitLayer::new(config.limits.write_http_concurrency)?;
    let source = config.apply_policies(source.clone().layer(source_http));
    let destination = config.apply_policies(destination.clone().layer(dest_http));
    let ctx = CopyContext {
        source: &source,
        destination: &destination,
        config,
        progress: None,
        dest_cache: None,
    };
    copy_prepared(&ctx, task).await.map(|_| ())
}

pub(crate) async fn copy_prepared(ctx: &CopyContext<'_>, task: &ObjectTask) -> Result<CopyOutcome> {
    let CopyContext {
        source,
        destination,
        config,
        dest_cache,
        ..
    } = *ctx;
    let write_chunk_size = validate_copy(source, destination, task, config)?;
    let size = task.metadata.content_length();
    match config.existing_policy {
        ExistingPolicy::Overwrite | ExistingPolicy::CreateOnly => {}
        ExistingPolicy::Skip(lookup) => {
            if let Some(target) =
                lookup_existing(destination, &task.path, lookup, dest_cache).await?
            {
                ensure_file(&task.path, &target)?;
                return Ok(CopyOutcome::SkippedExisting);
            }
        }
        ExistingPolicy::Verify(lookup) => {
            if let Some(target) =
                lookup_existing(destination, &task.path, lookup, dest_cache).await?
            {
                let metadata = source.stat(&task.path).await?;
                verify_metadata(&task.path, &metadata, &target)?;
                return Ok(CopyOutcome::SkippedExisting);
            }
        }
    }
    let (metadata, write_result) = if size <= config.chunk_size as u64 {
        copy_single_chunk(ctx, task, size, write_chunk_size).await?
    } else {
        copy_multi_chunk(ctx, task, size, write_chunk_size).await?
    };
    match write_result {
        Ok(()) => Ok(CopyOutcome::Copied),
        Err(Error::Storage(error))
            if config.existing_policy.is_create_only()
                && matches!(
                    error.kind(),
                    ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists
                ) =>
        {
            if matches!(
                config.existing_policy,
                ExistingPolicy::CreateOnly | ExistingPolicy::Skip(_)
            ) || verify_existing(destination, &task.path, &metadata).await?
            {
                Ok(CopyOutcome::SkippedExisting)
            } else {
                Err(error.into())
            }
        }
        Err(error) => Err(error),
    }
}

async fn copy_single_chunk(
    ctx: &CopyContext<'_>,
    task: &ObjectTask,
    size: u64,
    write_chunk_size: usize,
) -> Result<(Metadata, Result<()>)> {
    let CopyContext {
        source,
        destination,
        config,
        progress,
        ..
    } = *ctx;
    let (buffer, metadata) = if size == 0 {
        (Buffer::new(), source.stat(&task.path).await?)
    } else {
        let reader = source
            .reader_options(
                &task.path,
                ReaderOptions {
                    chunk: Some(config.chunk_size),
                    concurrent: 1,
                    prefetch: 0,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| error.with_context("transfer_phase", "open_source_reader"))?;
        let buffer = reader
            .read(0..size)
            .await
            .map_err(|error| error.with_context("transfer_phase", "read_source"))?;
        let metadata = match reader.metadata() {
            Some(metadata) => metadata.clone(),
            None => source.stat(&task.path).await?,
        };
        (buffer, metadata)
    };
    validate_source_size(size, metadata.content_length(), !buffer.is_empty())?;
    if let Some(progress) = progress {
        progress.send_modify(|p| p.read_bytes += buffer.len() as u64);
    }
    let write = write_options(
        &metadata,
        destination.info().capability(),
        write_chunk_size,
        config.existing_policy.is_create_only(),
    );
    let write_result = destination
        .write_options(&task.path, buffer, write)
        .await
        .map(|_| ())
        .map_err(|error| {
            error
                .with_context("transfer_phase", "write_destination")
                .into()
        });
    Ok((metadata, write_result))
}

async fn copy_multi_chunk(
    ctx: &CopyContext<'_>,
    task: &ObjectTask,
    size: u64,
    write_chunk_size: usize,
) -> Result<(Metadata, Result<()>)> {
    let CopyContext {
        source,
        destination,
        config,
        progress,
        ..
    } = *ctx;
    // Split the caller's prefetch budget between OpenDAL's ChunkedReader and
    // the decoupled reader->writer channel so peak buffered chunks remain
    // bounded while reads never stall on writes.
    let (reader_prefetch, channel_capacity) = if config.read.prefetch > 0 {
        let channel = (config.read.prefetch / 2).max(1);
        (config.read.prefetch - channel, channel)
    } else {
        (0, 1)
    };
    let reader = source
        .reader_options(
            &task.path,
            ReaderOptions {
                chunk: Some(config.chunk_size),
                concurrent: config.read.concurrency,
                prefetch: reader_prefetch,
                ..Default::default()
            },
        )
        .await
        .map_err(|error| error.with_context("transfer_phase", "open_source_reader"))?;
    let mut stream = reader
        .clone()
        .into_stream(0..size)
        .await
        .map_err(|error| error.with_context("transfer_phase", "read_source"))?;
    let first = stream
        .try_next()
        .await
        .map_err(|error| error.with_context("transfer_phase", "read_source"))?;
    let metadata = match reader.metadata() {
        Some(metadata) => metadata.clone(),
        None => source.stat(&task.path).await?,
    };
    validate_source_size(size, metadata.content_length(), first.is_some())?;
    let write = WriteOptions {
        concurrent: config.limits.effective_write_concurrency(),
        ..write_options(
            &metadata,
            destination.info().capability(),
            write_chunk_size,
            config.existing_policy.is_create_only(),
        )
    };
    let data = stream::iter(first.map(Ok)).chain(PrefetchStream::spawn(stream, channel_capacity));
    let write_result = write_object(destination, task, write, data, progress).await;
    Ok((metadata, write_result))
}

async fn write_object(
    destination: &Operator,
    task: &ObjectTask,
    write: WriteOptions,
    data: impl Stream<Item = opendal::Result<Buffer>> + Unpin,
    progress: Option<&watch::Sender<TransferProgress>>,
) -> Result<()> {
    let mut writer = destination
        .writer_options(&task.path, write)
        .await
        .map_err(|error| error.with_context("transfer_phase", "open_destination_writer"))?;
    if let Err(error) = write_data(data, &mut writer, progress).await {
        return abort(&mut writer, error).await;
    }

    // Drain close under the operator's retry/timeout policy before using the writer again.
    if let Err(error) = writer.close().await {
        let error = error.with_context("transfer_phase", "close_destination");
        return abort(&mut writer, error.into()).await;
    }
    Ok(())
}

async fn write_data(
    mut stream: impl Stream<Item = opendal::Result<Buffer>> + Unpin,
    writer: &mut Writer,
    progress: Option<&watch::Sender<TransferProgress>>,
) -> Result<()> {
    while let Some(buffer) = stream
        .try_next()
        .await
        .map_err(|error| error.with_context("transfer_phase", "read_source"))?
    {
        if let Some(progress) = progress {
            progress.send_modify(|progress| progress.read_bytes += buffer.len() as u64);
        }
        // Let the bounded retry finish so abort retains the underlying writer state.
        writer
            .write(buffer)
            .await
            .map_err(|error| error.with_context("transfer_phase", "write_destination"))?;
    }
    Ok(())
}

async fn abort(writer: &mut Writer, original: Error) -> Result<()> {
    let _ = writer.abort().await;
    Err(original)
}

struct PrefetchStream<T> {
    rx: mpsc::Receiver<T>,
    task: JoinHandle<()>,
}

impl<T: Send + 'static> PrefetchStream<T> {
    fn spawn(mut source: impl Stream<Item = T> + Send + Unpin + 'static, capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity);
        let task = tokio::spawn(async move {
            while let Some(item) = source.next().await {
                if tx.send(item).await.is_err() {
                    break;
                }
            }
        });
        Self { rx, task }
    }
}

impl<T> Drop for PrefetchStream<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<T> Stream for PrefetchStream<T> {
    type Item = T;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

fn write_options(
    metadata: &Metadata,
    capability: Capability,
    chunk_size: usize,
    if_not_exists: bool,
) -> WriteOptions {
    WriteOptions {
        if_not_exists,
        chunk: Some(chunk_size),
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
