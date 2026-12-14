use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    convert::Infallible,
    pin::Pin,
    task::{Context, Poll},
};

use aws_sdk_s3::{
    Client,
    error::{ProvideErrorMetadata, SdkError},
    primitives::{ByteStream, SdkBody},
    types::{CompletedMultipartUpload, CompletedPart},
};
use bytes::Bytes;
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use http_body::{Body as HttpBody, Frame, SizeHint};
use opendal::{Buffer, Metadata, Operator};

use crate::{
    Error, HttpConcurrencyLimitLayer, ObjectTask, Result,
    copy::{CopyContext, CopyOutcome, ObjectCopier},
    existing::{ExistingPolicy, ensure_file, lookup_existing, verify_metadata},
};

const MIB: u64 = 1024 * 1024;
const MIN_PART_SIZE: u64 = 5 * MIB;
const MAX_PART_SIZE: u64 = 5 * 1024 * MIB;
const MAX_PARTS: u64 = 10_000;

/// Resumable multipart uploads to an S3-compatible destination.
///
/// Supply a client for the same endpoint and credentials as the destination
/// operator. New upload IDs and part sizes are logged via `tracing`. On retry,
/// pass the recorded upload ID (and optionally part size) to list existing
/// parts on S3 and upload only missing ranges.
#[derive(Clone)]
pub struct S3MultipartResume {
    client: Client,
    sessions: HashMap<String, ResumeHint>,
}

#[derive(Clone, Debug)]
struct ResumeHint {
    upload_id: String,
    part_size: Option<u64>,
}

impl S3MultipartResume {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            sessions: HashMap::new(),
        }
    }

    /// Resume an in-progress multipart upload for `path` using a previously logged `upload_id`.
    /// The part size is inferred from part 1 if present on S3, or falls back to `TransferConfig`.
    pub fn with_upload_id(mut self, path: impl Into<String>, upload_id: impl Into<String>) -> Self {
        self.sessions.insert(
            path.into(),
            ResumeHint {
                upload_id: upload_id.into(),
                part_size: None,
            },
        );
        self
    }

    /// Resume an in-progress multipart upload for `path` with an explicit `upload_id` and `part_size`.
    pub fn with_upload(
        mut self,
        path: impl Into<String>,
        upload_id: impl Into<String>,
        part_size: u64,
    ) -> Self {
        self.sessions.insert(
            path.into(),
            ResumeHint {
                upload_id: upload_id.into(),
                part_size: Some(part_size),
            },
        );
        self
    }

    pub(crate) fn validate(&self, destination: &Operator) -> Result<()> {
        if destination.info().scheme() != "s3" {
            return Err(Error::InvalidConfig(
                "multipart resume requires an S3 destination",
            ));
        }
        Ok(())
    }

    pub(crate) fn into_copier(self, http: HttpConcurrencyLimitLayer) -> MultipartCopier {
        MultipartCopier { resume: self, http }
    }

    async fn copy(
        &self,
        ctx: &CopyContext<'_>,
        task: &ObjectTask,
        http: &HttpConcurrencyLimitLayer,
    ) -> Result<CopyOutcome> {
        let CopyContext {
            source,
            destination,
            config,
            dest_cache,
            ..
        } = *ctx;
        crate::validation::validate_copy(source, destination, task, config)?;
        let size = task.metadata.content_length();
        let (metadata, existing) = match config.existing_policy {
            ExistingPolicy::Overwrite => {
                (source.stat(&task.path).await.map_err(Error::from)?, None)
            }
            ExistingPolicy::Skip(lookup) => {
                match lookup_existing(destination, &task.path, lookup, dest_cache).await? {
                    Some(target) => {
                        ensure_file(&task.path, &target)?;
                        return Ok(CopyOutcome::SkippedExisting);
                    }
                    None => (source.stat(&task.path).await.map_err(Error::from)?, None),
                }
            }
            ExistingPolicy::Verify(lookup) => tokio::try_join!(
                async { source.stat(&task.path).await.map_err(Error::from) },
                lookup_existing(destination, &task.path, lookup, dest_cache),
            )?,
        };
        if !metadata.is_file() || metadata.content_length() != size {
            return Err(failure("source size changed before copying"));
        }
        if let Some(target) = existing {
            if target.content_length() != size {
                return Err(Error::ExistingObject {
                    path: task.path.clone(),
                    reason: "destination differs from the source".into(),
                });
            }
            verify_metadata(&task.path, &metadata, &target)?;
            return Ok(CopyOutcome::SkippedExisting);
        }

        let info = destination.info();
        let bucket = info.name();
        let key = format!("{}{}", info.root().trim_start_matches('/'), task.path);
        let max_parts = config.limits.max_parts.min(MAX_PARTS);
        let default_part_size = MIN_PART_SIZE
            .max((config.chunk_size as u64).min(size))
            .max(size.div_ceil(max_parts));
        let upload = Upload {
            client: &self.client,
            bucket: &bucket,
            key: &key,
            http,
        };

        let resumed = match self.sessions.get(&task.path) {
            Some(hint) => upload.resume(hint, size, default_part_size).await?,
            None => None,
        };
        let (session, mut completed) = match resumed {
            Some((session, parts)) => {
                tracing::info!(
                    path = %task.path,
                    bucket = %bucket,
                    key = %key,
                    upload_id = %session.upload_id,
                    part_size = session.part_size,
                    existing_parts = parts.len(),
                    "resuming S3 multipart upload"
                );
                (session, parts)
            }
            None => {
                let session = upload
                    .start(&task.path, &metadata, size, default_part_size)
                    .await?;
                (session, BTreeMap::new())
            }
        };

        upload
            .upload_missing(ctx, &session, &task.path, &metadata, &mut completed)
            .await?;
        upload
            .complete(&session, completed, config.existing_policy.is_create_only())
            .await?;
        Ok(CopyOutcome::Copied)
    }
}

pub(crate) struct MultipartCopier {
    resume: S3MultipartResume,
    http: HttpConcurrencyLimitLayer,
}

impl ObjectCopier for MultipartCopier {
    fn handles(&self, task: &ObjectTask) -> bool {
        task.metadata.content_length() > MIN_PART_SIZE
    }

    fn copy<'a>(
        &'a self,
        ctx: &'a CopyContext<'a>,
        task: &'a ObjectTask,
    ) -> BoxFuture<'a, Result<CopyOutcome>> {
        Box::pin(self.resume.copy(ctx, task, &self.http))
    }
}

struct Session {
    upload_id: String,
    size: u64,
    part_size: u64,
}

impl Session {
    fn new(upload_id: String, size: u64, part_size: u64) -> Result<Self> {
        if upload_id.is_empty()
            || !(MIN_PART_SIZE..=MAX_PART_SIZE).contains(&part_size)
            || size == 0
            || size.div_ceil(part_size) > MAX_PARTS
        {
            return Err(failure("invalid multipart upload parameters"));
        }
        Ok(Self {
            upload_id,
            size,
            part_size,
        })
    }

    fn count(&self) -> i32 {
        self.size.div_ceil(self.part_size) as i32
    }

    fn range(&self, part: i32) -> std::ops::Range<u64> {
        let start = (part as u64 - 1) * self.part_size;
        start..(start + self.part_size).min(self.size)
    }
}

struct Upload<'a> {
    client: &'a Client,
    bucket: &'a str,
    key: &'a str,
    http: &'a HttpConcurrencyLimitLayer,
}

impl Upload<'_> {
    async fn start(
        &self,
        path: &str,
        metadata: &Metadata,
        size: u64,
        part_size: u64,
    ) -> Result<Session> {
        if part_size > MAX_PART_SIZE {
            return Err(failure("required part size exceeds the S3 limit"));
        }
        let user_metadata: Option<HashMap<String, String>> = metadata.user_metadata().map(|m| {
            m.into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect()
        });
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
                .set_metadata(user_metadata)
                .send()
                .await
                .map_err(|e| s3_error("create multipart upload", e))?
        };
        let upload_id = response
            .upload_id()
            .ok_or_else(|| failure("S3 omitted the upload ID"))?
            .to_owned();
        let session = Session::new(upload_id, size, part_size)?;
        tracing::info!(
            path,
            bucket = self.bucket,
            key = self.key,
            upload_id = %session.upload_id,
            part_size = session.part_size,
            "started S3 multipart upload"
        );
        Ok(session)
    }

    async fn resume(
        &self,
        hint: &ResumeHint,
        size: u64,
        default_part_size: u64,
    ) -> Result<Option<(Session, BTreeMap<i32, String>)>> {
        let mut raw_parts = Vec::new();
        let mut marker: Option<i32> = None;
        loop {
            let page = {
                let _permit = self.http.acquire().await;
                self.client
                    .list_parts()
                    .bucket(self.bucket)
                    .key(self.key)
                    .upload_id(&hint.upload_id)
                    .set_part_number_marker(marker.map(|n| n.to_string()))
                    .send()
                    .await
            };
            let page = match page {
                Ok(page) => page,
                Err(err) if error_code(&err) == Some("NoSuchUpload") => return Ok(None),
                Err(err) => return Err(s3_error("list parts", err)),
            };
            for part in page.parts() {
                let number = part
                    .part_number()
                    .ok_or_else(|| failure("S3 listed a part without a part number"))?;
                let etag = part
                    .e_tag()
                    .filter(|e| !e.is_empty())
                    .ok_or_else(|| failure("S3 listed a part without an ETag"))?;
                let part_len = part
                    .size()
                    .and_then(|s| u64::try_from(s).ok())
                    .ok_or_else(|| failure("S3 listed a part without a valid length"))?;
                raw_parts.push((number, etag.to_owned(), part_len));
            }
            if !page.is_truncated().unwrap_or(false) {
                break;
            }
            let next = page
                .next_part_number_marker()
                .and_then(|v| v.parse::<i32>().ok())
                .filter(|&n| n > marker.unwrap_or(0))
                .ok_or_else(|| failure("invalid S3 ListParts pagination marker"))?;
            marker = Some(next);
        }

        let part_size = hint
            .part_size
            .or_else(|| {
                raw_parts
                    .iter()
                    .find(|(n, _, _)| *n == 1)
                    .map(|(_, _, len)| *len)
            })
            .unwrap_or(default_part_size);
        let session = Session::new(hint.upload_id.clone(), size, part_size)?;
        let mut parts = BTreeMap::new();
        for (number, etag, part_len) in raw_parts {
            if !(1..=session.count()).contains(&number) {
                return Err(failure("S3 listed an out-of-range part number"));
            }
            let range = session.range(number);
            if part_len != range.end - range.start || parts.insert(number, etag).is_some() {
                return Err(failure(
                    "S3 listed duplicate parts or parts with unexpected lengths",
                ));
            }
        }
        Ok(Some((session, parts)))
    }

    async fn upload_missing(
        &self,
        ctx: &CopyContext<'_>,
        session: &Session,
        path: &str,
        metadata: &Metadata,
        completed: &mut BTreeMap<i32, String>,
    ) -> Result<()> {
        let mut pending = (1..=session.count())
            .filter(|n| !completed.contains_key(n))
            .collect::<Vec<_>>()
            .into_iter();
        let read_limit = ctx.config.read.concurrency.max(1);
        let read_prefetch = ctx.config.read.prefetch;
        let write_concurrency = ctx.config.limits.effective_write_concurrency();
        let mut reads = FuturesUnordered::new();
        let mut writes = FuturesUnordered::new();
        let mut ready: VecDeque<(i32, Buffer)> = VecDeque::new();
        let mut error = None;

        // Fill initial read pipeline bounded by `read_concurrency` and `write_concurrency + read_prefetch`.
        while can_schedule_read(
            reads.len(),
            ready.len(),
            writes.len(),
            read_limit,
            read_prefetch,
            write_concurrency,
        ) && let Some(number) = pending.next()
        {
            reads.push(self.read_part(ctx, session, path, metadata, number));
        }

        // Drain in-flight writes on failure without aborting the multipart upload
        // so uploaded parts can be reused on retry.
        while !reads.is_empty() || !writes.is_empty() {
            tokio::select! {
                Some(result) = reads.next(), if !reads.is_empty() => {
                    match result {
                        Ok((number, buffer)) => {
                            if error.is_none() {
                                if writes.len() < write_concurrency {
                                    writes.push(self.write_part(session, number, buffer));
                                } else {
                                    ready.push_back((number, buffer));
                                }
                            }
                        }
                        Err(err) => {
                            error.get_or_insert(err);
                            ready.clear();
                        }
                    }
                }
                Some(result) = writes.next(), if !writes.is_empty() => {
                    match result {
                        Ok((number, etag)) => {
                            completed.insert(number, etag);
                            if error.is_none()
                                && let Some((next_num, next_buf)) = ready.pop_front()
                            {
                                writes.push(self.write_part(session, next_num, next_buf));
                            }
                        }
                        Err(err) => {
                            error.get_or_insert(err);
                            ready.clear();
                        }
                    }
                }
            }

            if error.is_none() {
                while can_schedule_read(
                    reads.len(),
                    ready.len(),
                    writes.len(),
                    read_limit,
                    read_prefetch,
                    write_concurrency,
                ) && let Some(number) = pending.next()
                {
                    reads.push(self.read_part(ctx, session, path, metadata, number));
                }
            }
        }
        match error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    async fn read_part(
        &self,
        ctx: &CopyContext<'_>,
        session: &Session,
        path: &str,
        metadata: &Metadata,
        number: i32,
    ) -> Result<(i32, Buffer)> {
        let range = session.range(number);
        let length = range.end - range.start;
        let mut read = ctx.source.read_with(path).range(range);
        let cap = ctx.source.info().capability();
        if cap.read_with_version
            && let Some(version) = metadata.version().filter(|s| *s != "null")
        {
            read = read.version(version);
        }
        if cap.read_with_if_match
            && let Some(etag) = metadata.etag()
        {
            read = read.if_match(etag);
        }
        let buffer = read.await?;
        if buffer.len() as u64 != length {
            return Err(failure("source returned a short part"));
        }
        if let Some(progress) = ctx.progress {
            progress.send_modify(|p| p.read_bytes += length);
        }
        Ok((number, buffer))
    }

    async fn write_part(
        &self,
        session: &Session,
        number: i32,
        buffer: Buffer,
    ) -> Result<(i32, String)> {
        let _permit = self.http.acquire().await;
        let content_length =
            i64::try_from(buffer.len()).map_err(|_| failure("part size exceeds i64::MAX"))?;
        let body = buffer_to_byte_stream(buffer);
        let response = self
            .client
            .upload_part()
            .bucket(self.bucket)
            .key(self.key)
            .upload_id(&session.upload_id)
            .part_number(number)
            .content_length(content_length)
            .body(body)
            .send()
            .await
            .map_err(|e| s3_error("upload part", e))?;
        let etag = response
            .e_tag()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| failure("S3 omitted the uploaded part ETag"))?;
        Ok((number, etag.into()))
    }

    async fn complete(
        &self,
        session: &Session,
        parts: BTreeMap<i32, String>,
        create_only: bool,
    ) -> Result<()> {
        let parts = parts
            .into_iter()
            .map(|(n, e)| CompletedPart::builder().part_number(n).e_tag(e).build())
            .collect();
        let _permit = self.http.acquire().await;
        let mut request = self
            .client
            .complete_multipart_upload()
            .bucket(self.bucket)
            .key(self.key)
            .upload_id(&session.upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            );
        if create_only {
            request = request.if_none_match("*");
        }
        request
            .send()
            .await
            .map_err(|e| s3_error("complete multipart upload", e))?;
        Ok(())
    }
}

struct BufferBody(Buffer);

impl HttpBody for BufferBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        loop {
            match Iterator::next(&mut self.0) {
                Some(chunk) if chunk.is_empty() => continue,
                Some(chunk) => return Poll::Ready(Some(Ok(Frame::data(chunk)))),
                None => return Poll::Ready(None),
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.0.len() as u64)
    }
}

/// Convert an OpenDAL [`Buffer`] into a retryable [`ByteStream`] without
/// flattening non-contiguous chunks into a contiguous allocation.
///
/// Single-chunk buffers use `ByteStream::from(Bytes)` directly (zero-copy).
/// Multi-chunk buffers stream their ref-counted `Bytes` chunks via
/// `SdkBody::retryable` + `http_body::Body` with an exact `SizeHint`, avoiding
/// per-part heap allocation and `memcpy` while preserving AWS SDK retries.
fn buffer_to_byte_stream(buffer: Buffer) -> ByteStream {
    if buffer.is_empty() {
        return ByteStream::from_static(&[]);
    }
    let first = buffer.current();
    if first.len() == buffer.len() {
        return ByteStream::from(first);
    }
    ByteStream::new(SdkBody::retryable(move || {
        SdkBody::from_body_1_x(BufferBody(buffer.clone()))
    }))
}

fn can_schedule_read(
    reads_len: usize,
    ready_len: usize,
    writes_len: usize,
    read_limit: usize,
    read_prefetch: usize,
    write_concurrency: usize,
) -> bool {
    let total_budget = write_concurrency.saturating_add(read_prefetch);
    reads_len < read_limit && writes_len + ready_len + reads_len < total_budget
}

fn failure(message: &str) -> Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, message).into()
}

fn error_code<E: ProvideErrorMetadata, R>(err: &SdkError<E, R>) -> Option<&str> {
    err.as_service_error().and_then(|e| e.code())
}

fn s3_error<E: ProvideErrorMetadata, R>(operation: &str, err: SdkError<E, R>) -> Error {
    let code = error_code(&err).unwrap_or("transport or response error");
    failure(&format!("S3 {operation} failed ({code})"))
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use bytes::Bytes;
    use http_body::Body as HttpBody;
    use opendal::Buffer;

    use super::{buffer_to_byte_stream, can_schedule_read};

    async fn collect_chunks(mut body: aws_sdk_s3::primitives::SdkBody) -> Vec<Bytes> {
        let mut chunks = Vec::new();
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            if let Ok(data) = frame.unwrap().into_data() {
                chunks.push(data);
            }
        }
        chunks
    }

    #[test]
    fn pipeline_respects_read_concurrency_and_prefetch_bounds() {
        // Default single-stream config: 1 read, 0 prefetch, 1 write -> max 1 part in flight.
        assert!(can_schedule_read(0, 0, 0, 1, 0, 1));
        assert!(!can_schedule_read(1, 0, 0, 1, 0, 1));
        assert!(!can_schedule_read(0, 0, 1, 1, 0, 1));

        // Memory-bounded config: read_limit=2, prefetch=1, write=4 -> max 5 parts total.
        assert!(can_schedule_read(0, 0, 0, 2, 1, 4));
        assert!(can_schedule_read(1, 0, 0, 2, 1, 4));
        assert!(!can_schedule_read(2, 0, 0, 2, 1, 4)); // capped by read_limit
        assert!(can_schedule_read(0, 0, 4, 2, 1, 4)); // 1 prefetch allowed when writes are full
        assert!(!can_schedule_read(1, 0, 4, 2, 1, 4)); // total would exceed 4 + 1
        assert!(!can_schedule_read(0, 1, 4, 2, 1, 4)); // ready already holds the 1 prefetch

        // Zero prefetch with multiple writers: never exceed write_concurrency.
        assert!(can_schedule_read(0, 0, 3, 2, 0, 4));
        assert!(!can_schedule_read(1, 0, 3, 2, 0, 4));
        assert!(!can_schedule_read(0, 0, 4, 2, 0, 4));

        // High-BDP WAN config: read=8, prefetch=8, write=8 -> max 16 parts total.
        assert!(can_schedule_read(7, 0, 8, 8, 8, 8));
        assert!(!can_schedule_read(8, 0, 8, 8, 8, 8));
    }

    #[tokio::test]
    async fn buffer_to_byte_stream_handles_empty_and_single_chunk_without_copy() {
        let empty = buffer_to_byte_stream(Buffer::new()).into_inner();
        assert_eq!(empty.content_length(), Some(0));
        assert!(empty.try_clone().is_some());
        assert!(collect_chunks(empty).await.is_empty());

        let owned = Bytes::from(vec![7u8; 4096]);
        let ptr = owned.as_ptr();
        let single = buffer_to_byte_stream(Buffer::from(owned)).into_inner();
        assert_eq!(single.content_length(), Some(4096));
        assert!(single.try_clone().is_some());
        let chunks = collect_chunks(single).await;
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].as_ptr(), ptr);
        assert_eq!(chunks[0].len(), 4096);
    }

    #[tokio::test]
    async fn buffer_to_byte_stream_streams_multi_chunk_zero_copy_and_is_retryable() {
        let c1 = Bytes::from(vec![1u8; 1024]);
        let c2 = Bytes::from(vec![2u8; 2048]);
        let c3 = Bytes::from(vec![3u8; 512]);
        let expected_ptrs = [c1.as_ptr(), c2.as_ptr(), c3.as_ptr()];
        let buffer = Buffer::from(vec![c1, c2, c3]);

        let body = buffer_to_byte_stream(buffer).into_inner();
        assert_eq!(body.content_length(), Some(1024 + 2048 + 512));

        // Verify AWS SDK retryability via try_clone().
        let retry_body = body
            .try_clone()
            .expect("multi-chunk body must be retryable");
        assert_eq!(retry_body.content_length(), Some(1024 + 2048 + 512));

        for attempt in [body, retry_body] {
            let chunks = collect_chunks(attempt).await;
            assert_eq!(chunks.len(), 3);
            assert_eq!(chunks[0].as_ptr(), expected_ptrs[0]);
            assert_eq!(chunks[1].as_ptr(), expected_ptrs[1]);
            assert_eq!(chunks[2].as_ptr(), expected_ptrs[2]);
            assert_eq!(chunks[0].len(), 1024);
            assert_eq!(chunks[1].len(), 2048);
            assert_eq!(chunks[2].len(), 512);
        }
    }

    #[tokio::test]
    async fn buffer_to_byte_stream_preserves_sliced_non_contiguous_bounds() {
        let c1 = Bytes::from_static(b"hello ");
        let c2 = Bytes::from_static(b"world!");
        let sliced = Buffer::from(vec![c1, c2]).slice(3..9); // "lo wor"

        let body = buffer_to_byte_stream(sliced).into_inner();
        assert_eq!(body.content_length(), Some(6));
        let retry = body.try_clone().expect("sliced body must be retryable");

        let bytes: Vec<u8> = collect_chunks(body)
            .await
            .into_iter()
            .flat_map(|b| b.to_vec())
            .collect();
        assert_eq!(bytes, b"lo wor");

        let retry_bytes: Vec<u8> = collect_chunks(retry)
            .await
            .into_iter()
            .flat_map(|b| b.to_vec())
            .collect();
        assert_eq!(retry_bytes, b"lo wor");
    }
}
