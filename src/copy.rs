use opendal::options::WriteOptions;
use opendal::{Capability, Metadata, Operator, Reader, Writer};

use crate::operator::with_policies;
use crate::validation::{validate_config, validate_copy};
use crate::{
    CancellationToken, Error, HttpConcurrencyLimitLayer, ObjectTask, Result, TransferConfig,
};

// Apply a shared HTTP limiter and retry/timeout policies to this copy.
pub async fn copy_object(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    config: &TransferConfig,
    cancellation: &CancellationToken,
) -> Result<()> {
    validate_config(config)?;
    let layer = HttpConcurrencyLimitLayer::new(config.limits.max_ongoing_http_requests())?;
    copy_prepared(
        &with_policies(source.clone().layer(layer.clone()), config),
        &with_policies(destination.clone().layer(layer), config),
        task,
        config.chunk_size,
        cancellation,
    )
    .await
}

pub(crate) async fn copy_prepared(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    chunk_size: usize,
    cancellation: &CancellationToken,
) -> Result<()> {
    validate_copy(source, destination, task, chunk_size)?;
    // Listing may omit metadata that needs to be preserved on writes.
    let metadata = tokio::select! {
        biased;
        _ = cancellation.cancelled() => return Err(Error::Cancelled),
        result = source.stat(&task.path) => result?,
    };
    let reader = source
        .reader_with(&task.path)
        .chunk(chunk_size)
        .concurrent(1)
        .await?;
    let mut writer = destination
        .writer_options(
            &task.path,
            write_options(&metadata, destination.info().capability(), chunk_size),
        )
        .await?;
    if let Err(error) = write_data(&reader, &mut writer, task, chunk_size, cancellation).await {
        return abort(&mut writer, error).await;
    }

    // Drain close under the operator's retry/timeout policy before using the writer again.
    if let Err(error) = writer.close().await {
        return abort(&mut writer, error.into()).await;
    }
    Ok(())
}

async fn write_data(
    reader: &Reader,
    writer: &mut Writer,
    task: &ObjectTask,
    chunk_size: usize,
    cancellation: &CancellationToken,
) -> Result<()> {
    let size = task.metadata.content_length();
    let mut offset = 0;
    while offset < size {
        let end = offset.saturating_add(chunk_size as u64).min(size);
        let buffer = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            result = reader.read(offset..end) => result?,
        };
        // Let the bounded retry finish so abort retains the underlying writer state.
        writer.write(buffer).await?;
        offset = end;
    }
    if cancellation.is_cancelled() {
        return Err(Error::Cancelled);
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
