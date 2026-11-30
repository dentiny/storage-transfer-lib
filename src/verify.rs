use opendal::{Metadata, Operator};
use sha2::{Digest, Sha256};

use crate::common::Sha256Digest;
use crate::config::COPY_BUFFER_SIZE;
use crate::validation::{validate_destination, validate_local_path};
use crate::{CancellationToken, Error, Result};

pub(crate) async fn verify_object(
    destination: &Operator,
    path: &str,
    source: &Metadata,
    expected: Sha256Digest,
    cancellation: &CancellationToken,
) -> Result<()> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        result = async {
            validate_local_path(destination, path, true).await?;
            let metadata = destination.stat(path).await?;
            let local = destination.info().scheme() == "fs";
            let etag = validate_destination(source, &metadata, path, destination.info().capability(), local)?;
            let mut reader = destination.reader_with(path).chunk(COPY_BUFFER_SIZE).concurrent(1);
            if let Some(etag) = etag {
                reader = reader.if_match(etag);
            }
            let reader = reader.await?;
            let mut hash = Sha256::new();
            let mut offset = 0;
            while offset < metadata.content_length() {
                let end = (offset + COPY_BUFFER_SIZE as u64).min(metadata.content_length());
                let buffer = reader.read(offset..end).await?;
                if buffer.len() as u64 != end - offset {
                    return Err(Error::VerificationFailed(path.into()));
                }
                for chunk in buffer { hash.update(chunk); }
                offset = end;
            }
            let actual: Sha256Digest = hash.finalize().into();
            if actual != expected { return Err(Error::VerificationFailed(path.into())); }
            if local {
                let current = destination.stat(path).await?;
                crate::validation::validate_local_snapshot(&metadata, &current, path)
                    .map_err(|_| Error::VerificationFailed(path.into()))?;
            }
            Ok(())
        } => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_same_size_corruption_on_local_destination() {
        let directory = tempfile::tempdir().unwrap();
        let destination = Operator::new(
            opendal::services::Fs::default().root(directory.path().to_str().unwrap()),
        )
        .unwrap();
        let original = vec![0x5a; COPY_BUFFER_SIZE + 13];
        destination.write("file", original.clone()).await.unwrap();
        let metadata = destination.stat("file").await.unwrap();
        let expected = Sha256::digest(&original).into();
        let mut corrupt = original;
        *corrupt.last_mut().unwrap() ^= 1;
        destination.write("file", corrupt).await.unwrap();
        assert!(matches!(
            verify_object(
                &destination,
                "file",
                &metadata,
                expected,
                &CancellationToken::new()
            )
            .await,
            Err(Error::VerificationFailed(_))
        ));
    }
}
