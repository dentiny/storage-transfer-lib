use opendal::options::WriteOptions;
use opendal::{Capability, Metadata, Operator, Reader, Writer};
use sha2::{Digest, Sha256};

use crate::common::Sha256Digest;
use crate::config::COPY_BUFFER_SIZE;
use crate::operator::with_policies;
use crate::validation::{
    validate_config, validate_copy, validate_local_path, validate_local_snapshot,
    validate_metadata, validate_source,
};
use crate::verify::verify_object;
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
        cancellation,
    )
    .await
}

pub(crate) async fn copy_prepared(
    source: &Operator,
    destination: &Operator,
    task: &ObjectTask,
    cancellation: &CancellationToken,
) -> Result<()> {
    validate_copy(source, destination, task)?;
    validate_local_path(source, &task.path, true).await?;
    validate_local_path(destination, &task.path, false).await?;
    let mut stat = source.stat_with(&task.path);
    let local_source = source.info().scheme() == "fs";
    if !local_source && let Some(etag) = task.metadata.etag() {
        stat = stat.if_match(etag);
    }
    let metadata = tokio::select! {
        biased;
        _ = cancellation.cancelled() => return Err(Error::Cancelled),
        result = stat => result?,
    };
    let etag = validate_source(&metadata, task, local_source)?;
    let capability = destination.info().capability();
    if destination.info().scheme() != "fs" {
        validate_metadata(&metadata, capability)?;
    }
    let mut reader = source
        .reader_with(&task.path)
        .chunk(COPY_BUFFER_SIZE)
        .concurrent(1);
    if let Some(etag) = etag {
        reader = reader.if_match(etag);
    }
    let reader = reader.await?;
    let mut writer = destination
        .writer_options(&task.path, write_options(&metadata, capability))
        .await?;
    let digest = match write_data(&reader, &mut writer, task, cancellation).await {
        Ok(digest) => digest,
        Err(error) => return abort(&mut writer, error).await,
    };

    if local_source {
        let unchanged = async {
            validate_local_path(source, &task.path, true).await?;
            let current = source.stat(&task.path).await?;
            validate_local_snapshot(&metadata, &current, &task.path)
        }
        .await;
        if let Err(error) = unchanged {
            return abort(&mut writer, error).await;
        }
    }

    // Drain close under the operator's retry/timeout policy before using the writer again.
    if let Err(error) = writer.close().await {
        return abort(&mut writer, error.into()).await;
    }
    verify_object(destination, &task.path, &metadata, digest, cancellation).await
}

async fn write_data(
    reader: &Reader,
    writer: &mut Writer,
    task: &ObjectTask,
    cancellation: &CancellationToken,
) -> Result<Sha256Digest> {
    let mut hash = Sha256::new();
    let size = task.metadata.content_length();
    let mut offset = 0;
    while offset < size {
        let end = (offset + COPY_BUFFER_SIZE as u64).min(size);
        let buffer = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            result = reader.read(offset..end) => result?,
        };
        if buffer.len() as u64 != end - offset {
            return Err(Error::SourceChanged(task.path.clone()));
        }
        for chunk in buffer.clone() {
            hash.update(chunk);
        }
        // Let the bounded retry finish so abort retains the underlying writer state.
        writer.write(buffer).await?;
        offset = end;
    }
    if cancellation.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(hash.finalize().into())
}

async fn abort(writer: &mut Writer, original: Error) -> Result<()> {
    let _ = writer.abort().await;
    Err(original)
}

fn write_options(metadata: &Metadata, capability: Capability) -> WriteOptions {
    WriteOptions {
        if_not_exists: true,
        chunk: Some(COPY_BUFFER_SIZE),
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
