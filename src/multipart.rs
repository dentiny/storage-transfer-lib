use std::{
    collections::BTreeMap,
    fs::{File, TryLockError},
    path::{Path, PathBuf},
};

use aws_sdk_s3::{
    Client,
    error::ProvideErrorMetadata,
    primitives::ByteStream,
    types::{CompletedMultipartUpload, CompletedPart},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use opendal::{Metadata, Operator};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{io::AsyncWriteExt, sync::watch};
use uuid::Uuid;

use crate::{
    Error, HttpConcurrencyLimitLayer, ObjectTask, Result, TransferConfig, TransferProgress,
    copy::CopyOutcome, verify::verify_existing,
};

const MIB: u64 = 1024 * 1024;
const MIN_PART_SIZE: u64 = 5 * MIB;
const MAX_PART_SIZE: u64 = 5 * 1024 * MIB;
const MARKER: &str = "storage-transfer-upload";

/// Opt-in, restart-safe multipart uploads to an S3-compatible destination.
///
/// Supply a client for the same endpoint and credentials as the destination
/// operator, a durable state directory shared by replacement workers, and a
/// stable scope that identifies both the source and destination storage roots.
/// The filesystem must support atomic rename and advisory file locking.
#[derive(Clone)]
pub struct S3MultipartResume {
    client: Client,
    state_dir: PathBuf,
    scope: String,
}

impl S3MultipartResume {
    /// The scope must be unique to the endpoint and source root combination.
    /// Use the same scope and state directory when retrying a transfer.
    pub fn new(client: Client, state_dir: impl Into<PathBuf>, scope: impl Into<String>) -> Self {
        Self {
            client,
            state_dir: state_dir.into(),
            scope: scope.into(),
        }
    }

    pub(crate) fn validate(&self, destination: &Operator) -> Result<()> {
        if destination.info().scheme() != "s3" {
            return Err(Error::InvalidConfig(
                "multipart resume requires an S3 destination",
            ));
        }
        if self.scope.trim().is_empty() || self.state_dir.as_os_str().is_empty() {
            return Err(Error::InvalidConfig(
                "multipart resume state directory and scope",
            ));
        }
        Ok(())
    }

    pub(crate) fn covers(&self, task: &ObjectTask) -> bool {
        task.metadata.content_length() > MIN_PART_SIZE
    }

    pub(crate) async fn copy(
        &self,
        source: &Operator,
        destination: &Operator,
        task: &ObjectTask,
        config: &TransferConfig,
        http: &HttpConcurrencyLimitLayer,
        progress: &watch::Sender<TransferProgress>,
    ) -> Result<CopyOutcome> {
        crate::validation::validate_copy(source, destination, task, config)?;
        let info = destination.info();
        let bucket = info.name();
        let key = format!("{}{}", info.root().trim_start_matches('/'), task.path);
        let state_key = digest(&(1, &self.scope, &bucket, &key))?;
        let state = StateFile::lock(&self.state_dir, &state_key).await?;
        let metadata = source.stat(&task.path).await?;
        let fingerprint = Fingerprint::new(&metadata, task.metadata.content_length())?;
        let token = digest(&(&state_key, &fingerprint))?;
        let upload = Upload {
            client: &self.client,
            bucket: &bucket,
            key: &key,
            http,
        };
        if let Some(head) = upload.head().await? {
            let same_source = match head.metadata().and_then(|m| m.get(MARKER)) {
                Some(marker) => marker == &token,
                None => verify_existing(destination, &task.path, &metadata).await?,
            };
            if head.content_length() == Some(fingerprint.size as i64) && same_source {
                state.remove().await?;
                return Ok(CopyOutcome::SkippedExisting);
            }
            return Err(Error::ExistingObject {
                path: task.path.clone(),
                reason: "destination differs from the source".into(),
            });
        }
        let max_parts = config.limits.max_parts().get().min(10_000);
        let part_size = MIN_PART_SIZE
            .max((config.chunk_size as u64).min(fingerprint.size))
            .max(fingerprint.size.div_ceil(max_parts));
        let session = state.load().await?;
        let (session, existing_parts) = if let Some(session) = session {
            if session.fingerprint != fingerprint {
                return Err(failure("source identity changed since upload started"));
            }
            session.validate()?;
            if let Some(parts) = upload.parts(&session).await? {
                (session, parts)
            } else {
                // Expired or explicitly aborted upload. Keep source identity checks
                // and allocate a new session only after a definite NoSuchUpload.
                (
                    upload
                        .start(&state, &metadata, fingerprint.clone(), part_size, &token)
                        .await?,
                    BTreeMap::new(),
                )
            }
        } else {
            (
                upload
                    .start(&state, &metadata, fingerprint.clone(), part_size, &token)
                    .await?,
                BTreeMap::new(),
            )
        };
        let mut completed: BTreeMap<_, _> = existing_parts;
        let pending: Vec<_> = (1..=session.count())
            .filter(|n| !completed.contains_key(n))
            .collect();
        let mut pending = pending.into_iter();
        let mut new_parts = FuturesUnordered::new();
        let write_part = |number| upload.part(&session, source, &task.path, number, progress);
        for number in pending.by_ref().take(config.limits.write_concurrency()) {
            new_parts.push(write_part(number));
        }
        // Drain pending writes on failure while holding the lease. The remote
        // parts survive so the replacement worker can reconcile them.
        let mut error = None;
        while let Some(result) = new_parts.next().await {
            match result {
                Ok((number, etag)) => {
                    completed.insert(number, etag);
                    if error.is_none()
                        && let Some(number) = pending.next()
                    {
                        new_parts.push(write_part(number));
                    }
                }
                Err(err) => {
                    error.get_or_insert(err);
                }
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        if Fingerprint::new(&source.stat(&task.path).await?, fingerprint.size)? != fingerprint {
            return Err(failure("source identity changed while uploading"));
        }
        upload.complete(&session, completed).await?;
        state.remove().await?;
        Ok(CopyOutcome::Copied)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Fingerprint {
    size: u64,
    version: Option<String>,
    etag: Option<String>,
    modified: Option<String>,
}

impl Fingerprint {
    fn new(metadata: &Metadata, expected_size: u64) -> Result<Self> {
        let value = Self {
            size: metadata.content_length(),
            version: metadata
                .version()
                .filter(|s| *s != "null")
                .map(str::to_owned),
            etag: metadata.etag().map(str::to_owned),
            modified: metadata.last_modified().map(|t| t.to_string()),
        };
        if value.size != expected_size
            || !metadata.is_file()
            || (value.version.is_none() && value.etag.is_none() && value.modified.is_none())
        {
            return Err(failure(
                "source must have a stable version, ETag, or modification time and match the manifest size",
            ));
        }
        Ok(value)
    }
}

#[derive(Deserialize, Serialize)]
struct Session {
    upload_id: String,
    fingerprint: Fingerprint,
    part_size: u64,
}

impl Session {
    fn validate(&self) -> Result<()> {
        if self.upload_id.is_empty()
            || !(MIN_PART_SIZE..=MAX_PART_SIZE).contains(&self.part_size)
            || self.fingerprint.size == 0
            || self.fingerprint.size.div_ceil(self.part_size) > 10_000
        {
            return Err(failure("invalid multipart checkpoint"));
        }
        Ok(())
    }

    fn count(&self) -> i32 {
        self.fingerprint.size.div_ceil(self.part_size) as i32
    }

    fn range(&self, part: i32) -> std::ops::Range<u64> {
        let start = (part as u64 - 1) * self.part_size;
        start..(start + self.part_size).min(self.fingerprint.size)
    }
}

struct Upload<'a> {
    client: &'a Client,
    bucket: &'a str,
    key: &'a str,
    http: &'a HttpConcurrencyLimitLayer,
}

impl Upload<'_> {
    async fn head(&self) -> Result<Option<aws_sdk_s3::operation::head_object::HeadObjectOutput>> {
        let _permit = self.http.acquire().await;
        match self
            .client
            .head_object()
            .bucket(self.bucket)
            .key(self.key)
            .send()
            .await
        {
            Ok(head) => Ok(Some(head)),
            Err(err)
                if err
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 404) =>
            {
                Ok(None)
            }
            Err(err) => Err(s3_error(
                "HEAD",
                err.as_service_error().and_then(|e| e.code()),
            )),
        }
    }

    async fn start(
        &self,
        state: &StateFile,
        metadata: &Metadata,
        fingerprint: Fingerprint,
        part_size: u64,
        token: &str,
    ) -> Result<Session> {
        if part_size > MAX_PART_SIZE {
            return Err(failure("required part size exceeds the S3 limit"));
        }
        let mut user_metadata = metadata
            .user_metadata()
            .map(|m| {
                m.into_iter()
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect::<std::collections::HashMap<_, _>>()
            })
            .unwrap_or_default();
        user_metadata.insert(MARKER.into(), token.into());
        let response = {
            let _permit = self.http.acquire().await;
            self.client
                .create_multipart_upload()
                .bucket(self.bucket)
                .key(self.key)
                .set_content_type(metadata.content_type().map(str::to_owned))
                .set_content_encoding(metadata.content_encoding().map(str::to_owned))
                .set_content_disposition(metadata.content_disposition().map(str::to_owned))
                .set_cache_control(metadata.cache_control().map(str::to_owned))
                .set_metadata(Some(user_metadata))
                .send()
                .await
                .map_err(|e| {
                    s3_error(
                        "create multipart upload",
                        e.as_service_error().and_then(|x| x.code()),
                    )
                })?
        };
        let session = Session {
            upload_id: response
                .upload_id()
                .ok_or_else(|| failure("S3 omitted the upload ID"))?
                .to_owned(),
            fingerprint,
            part_size,
        };
        session.validate()?;
        state.save(&session).await?;
        Ok(session)
    }

    async fn parts(&self, session: &Session) -> Result<Option<BTreeMap<i32, String>>> {
        let mut parts = BTreeMap::new();
        let mut marker = None;
        loop {
            let page = {
                let _permit = self.http.acquire().await;
                self.client
                    .list_parts()
                    .bucket(self.bucket)
                    .key(self.key)
                    .upload_id(&session.upload_id)
                    .set_part_number_marker(marker.clone())
                    .send()
                    .await
            };
            let page = match page {
                Ok(page) => page,
                Err(err)
                    if err.as_service_error().and_then(|e| e.code()) == Some("NoSuchUpload") =>
                {
                    return Ok(None);
                }
                Err(err) => {
                    return Err(s3_error(
                        "list parts",
                        err.as_service_error().and_then(|e| e.code()),
                    ));
                }
            };
            for part in page.parts() {
                let number = part
                    .part_number()
                    .filter(|n| (1..=session.count()).contains(n))
                    .ok_or_else(|| failure("S3 listed an out-of-range part number"))?;
                let etag = part
                    .e_tag()
                    .filter(|e| !e.is_empty())
                    .ok_or_else(|| failure("S3 listed a part without an ETag"))?;
                let range = session.range(number);
                if part.size() != Some((range.end - range.start) as i64)
                    || parts.insert(number, etag.into()).is_some()
                {
                    return Err(failure(
                        "S3 listed duplicate parts or parts with unexpected lengths",
                    ));
                }
            }
            if !page.is_truncated().unwrap_or(false) {
                return Ok(Some(parts));
            }
            let next = page
                .next_part_number_marker()
                .and_then(|v| v.parse::<i32>().ok())
                .filter(|number| {
                    *number
                        > marker
                            .as_deref()
                            .and_then(|s: &str| s.parse().ok())
                            .unwrap_or(0)
                })
                .ok_or_else(|| failure("invalid S3 ListParts pagination marker"))?;
            marker = Some(next.to_string());
        }
    }

    async fn part(
        &self,
        session: &Session,
        source: &Operator,
        path: &str,
        number: i32,
        progress: &watch::Sender<TransferProgress>,
    ) -> Result<(i32, String)> {
        let range = session.range(number);
        let length = range.end - range.start;
        let mut read = source.read_with(path).range(range);
        let capability = source.info().capability();
        if let Some(version) = session
            .fingerprint
            .version
            .as_deref()
            .filter(|_| capability.read_with_version)
        {
            read = read.version(version);
        }
        if let Some(etag) = session
            .fingerprint
            .etag
            .as_deref()
            .filter(|_| capability.read_with_if_match)
        {
            read = read.if_match(etag);
        }
        let buffer = read.await?;
        if buffer.len() as u64 != length {
            return Err(failure("source returned a short part"));
        }
        progress.send_modify(|p| p.read_bytes += length);
        let _permit = self.http.acquire().await;
        let response = self
            .client
            .upload_part()
            .bucket(self.bucket)
            .key(self.key)
            .upload_id(&session.upload_id)
            .part_number(number)
            .body(ByteStream::from(buffer.to_bytes()))
            .send()
            .await
            .map_err(|e| s3_error("upload part", e.as_service_error().and_then(|x| x.code())))?;
        let etag = response
            .e_tag()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| failure("S3 omitted the uploaded part ETag"))?;
        Ok((number, etag.into()))
    }

    async fn complete(&self, session: &Session, parts: BTreeMap<i32, String>) -> Result<()> {
        let parts = parts
            .into_iter()
            .map(|(n, e)| CompletedPart::builder().part_number(n).e_tag(e).build())
            .collect();
        let _permit = self.http.acquire().await;
        self.client
            .complete_multipart_upload()
            .bucket(self.bucket)
            .key(self.key)
            .upload_id(&session.upload_id)
            .if_none_match("*")
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .send()
            .await
            .map_err(|e| {
                s3_error(
                    "complete multipart upload",
                    e.as_service_error().and_then(|x| x.code()),
                )
            })?;
        Ok(())
    }
}

struct StateFile {
    _lease: File,
    path: PathBuf,
}

impl StateFile {
    async fn lock(dir: &Path, id: &str) -> Result<Self> {
        tokio::fs::create_dir_all(dir).await.map_err(state_error)?;
        let lease = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(format!("{id}.lock")))
            .await
            .map_err(state_error)?
            .into_std()
            .await;
        match lease.try_lock() {
            Ok(()) => Ok(Self {
                _lease: lease,
                path: dir.join(format!("{id}.json")),
            }),
            Err(TryLockError::WouldBlock) => {
                Err(failure("multipart upload already has an active worker"))
            }
            Err(TryLockError::Error(error)) => Err(state_error(error)),
        }
    }

    async fn load(&self) -> Result<Option<Session>> {
        match tokio::fs::read(&self.path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| failure(&format!("invalid multipart state: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(state_error(e)),
        }
    }

    async fn save(&self, session: &Session) -> Result<()> {
        let bytes = serde_json::to_vec(session)
            .map_err(|e| failure(&format!("multipart state encoding: {e}")))?;
        let temporary = self.path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let mut file = tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)
            .await
            .map_err(state_error)?;
        file.write_all(&bytes).await.map_err(state_error)?;
        file.sync_all().await.map_err(state_error)?;
        drop(file);
        tokio::fs::rename(&temporary, &self.path)
            .await
            .map_err(state_error)?;
        tokio::fs::File::open(self.path.parent().expect("state path has parent"))
            .await
            .map_err(state_error)?
            .sync_all()
            .await
            .map_err(state_error)
    }

    async fn remove(&self) -> Result<()> {
        match tokio::fs::remove_file(&self.path).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => result.map_err(state_error),
        }
    }
}

fn digest(value: &impl Serialize) -> Result<String> {
    let bytes =
        serde_json::to_vec(value).map_err(|e| failure(&format!("multipart key encoding: {e}")))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn failure(message: &str) -> Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, message).into()
}

fn state_error(error: std::io::Error) -> Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, "multipart state I/O failed")
        .set_source(error)
        .into()
}

fn s3_error(operation: &str, code: Option<&str>) -> Error {
    failure(&format!(
        "S3 {operation} failed ({})",
        code.unwrap_or("transport or response error")
    ))
}
