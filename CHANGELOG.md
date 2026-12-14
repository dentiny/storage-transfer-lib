# Changelog

## Unreleased

## 0.4.0

- **Breaking**: Unify `TransferConfig` and `TransferLimits` as plain public structs validated in `validate_config`, simplifying the `TransferEngine` surface (`TransferEngine::new(source, destination, config)`). (#61, #62, #63)
- **Breaking**: Split `TransferLimits::max_ongoing_http_requests` into independent `read_http_concurrency` and `write_http_concurrency` budgets so slow source reads and fast destination writes do not contend on a shared FIFO semaphore. (#67)
- Decouple reporting via the `TransferObserver` trait (`TransferEngine::with_observer`). (#64, #65)
- Add opt-in batch `ListObjectsV2` destination cache (`ExistingLookup::List`) and `ExistingPolicy::Overwrite` / `ExistingPolicy::CreateOnly`, plus a single-chunk small-file fast path in `copy_object`. (#60, #69)
- Stream OpenDAL `Buffer` zero-copy into `aws-sdk-s3` `UploadPart` via a retryable `http_body::Body` adapter, eliminating per-part heap allocation and `memcpy`. (#66)
- Expose `HttpTransportConfig::build_s3_http_client()` and `s3_http_client(reqwest::Client)` so `S3MultipartResume` shares the same tuned HTTP/1.1 connection pool and DNS resolver as OpenDAL operators. (#68)

## 0.3.18

- Add public `ExistingPolicy` enum (`Skip` [default], `Verify`) in `TransferConfig::existing_policy` and `TransferEngine::with_existing_policy()`. By default, existing destination objects are skipped without fetching source metadata (`source.stat`) or verifying size/ETag/modification time while keeping create-only writes. (#58, #59)

## 0.3.17

- Enable `reqwest`'s `hickory-dns` async resolver with in-process DNS caching in `HttpTransportConfig` (`hickory_dns: true` by default). (#57)

## 0.3.16

- Add `TransferEngine::with_skip_links()` (default `true`) to skip symlinks and hardlinks during local filesystem listing. (#55)
- Treat `Error::UnsupportedEntry` (such as Unix domain sockets returning `EntryMode::Unknown`) as tolerable when `with_tolerate_errors(true)` is enabled, recording the entry error in the transfer report instead of aborting the transfer. (#56)

## 0.3.15

- Strictly bound `S3MultipartResume` in-flight buffers by `read_concurrency` and `write_concurrency + read_prefetch`, and drop the OpenDAL `Buffer` before awaiting `upload_part` to avoid double-buffering multi-chunk parts. (#54)

## 0.3.14

- Add `TransferLimits::with_copy_concurrency()` (defaulting to `max_ongoing_http_requests.min(64)`), decouple multi-chunk read/write pipelines in `copy_object` and `S3MultipartResume`, reserve destination write headroom under the shared HTTP limit, and buffer JSONL audit report writes. (#53)

## 0.3.13

- Add `HttpTransportConfig`, `with_http_transport()`, and `with_reqwest_client()` to configure HTTP/1.1 keep-alive connection pools for high-BDP WAN S3 transfers and avoid HTTP/2 single-connection multiplexing bottlenecks. (#52)

## 0.3.12

- Include the transfer phase in OpenDAL copy errors to identify failures during source reads, destination writes, and writer close.

## 0.3.11

- Add opt-in `s3-multipart-resume` feature with `S3MultipartResume` and `TransferEngine::with_s3_multipart_resume()` to resume interrupted S3 multipart uploads via `ListParts` using logged upload IDs. (#51)

## 0.3.10

- Preserve per-object audit reports for explicit manifests with `TransferEngine::run_tasks_with_report()`.

## 0.3.9

- Allow `TransferEngine::run_tasks()` to copy an explicit file manifest without enumerating the source.

## 0.3.8

- Add `TransferLimits::with_write_concurrency()` to configure concurrent writes per object. The default is one, capped by the shared HTTP request limit. (#45)

## 0.3.7

- Reuse source reader metadata to avoid a separate HEAD on non-empty S3 objects. Sources that do not return metadata with data still use stat. (#43)

## 0.3.6

- Add opt-in resume verification with `TransferEngine::with_verify_existing()`. Report existing objects accepted by the metadata check as `skipped_existing` and keep create-only writes for new objects. (#37)

## 0.3.5

- Honor HTTP `Retry-After` on 429 and 503 responses, including delay seconds and HTTP dates. (#38)
- Use jittered exponential backoff for transient failures, with eight retries by default. (#35)
- Choose write part sizes based on the object size and a configurable part-count limit that defaults to 10,000 for every backend. (#36, #40)

## 0.3.4

- Prefer newly discovered directories during traversal to reduce directory backlog on wide trees. (#32)
- Add `TransferLimits::with_flat_s3_listing()` to list S3 sources without a delimiter. This can reduce LIST requests when the source has many small prefixes. (#33)

## 0.3.3

- Add opt-in tolerance for individual `PermissionDenied` and `NotFound` errors. Missing symlink targets now use this policy and are errors by default. (#30)

## 0.3.2

- Add `TransferEngine::new_local` for local sources. It follows file and directory symlinks within the source root and skips missing targets while propagating other resolution errors. (#27)

## 0.3.1

- Descend into S3 common prefixes returned without a trailing delimiter (e.g. `rclone serve s3` v1.68) instead of skipping them, which made a bucket-root transfer finish with zero objects.

## 0.3.0

- Add `TransferEngine::subscribe_stats()` for live directory/file queue sizes, active listing/copy tasks, HTTP occupancy and listing completion, separate from cumulative progress.
- List directories concurrently with non-recursive OpenDAL listers, using independently paginated S3 prefixes and a separate directory-discovery queue. Add `TransferLimits::with_list_concurrency()` (default 128); file backpressure and the shared HTTP limit still apply.
- Raise default HTTP concurrency from 32 to 64.

## 0.2.0

- Make S3 and reqwest support a default-enabled `s3` feature that local-only applications can disable.
- Report logical `read_bytes` incrementally during copying and retain them in final reports on failure.
- Configure the shared read/write chunk size with `TransferConfig::chunk_size` (8 MiB by default).
- Remove transfer cancellation tokens, `Error::Cancelled`, and the `cancelled` report status. Call `run()` or `run_with_report(path)` without a token; `copy_object` also no longer takes a token.
- Stop listing and discard queued work after an error, then wait for active copies to finish and preserve the first error.
- Group settings under `TransferConfig::{timeout, retry, read}` using `TimeoutConfig`, `RetryConfig` and `ReadConfig`; stream ordered chunks to enable bounded read-ahead while writing.
- Require immutable source files throughout listing and copying; remove conditional source reads, change detection and `Error::SourceChanged`.
- Count copies as complete when the destination writer closes successfully; remove destination read-back verification, `Error::VerificationFailed`, and destination read/stat permission requirements.
- Support folder transfers using OpenDAL operators, including local directories and S3, through the existing engine, progress and report APIs.
- Preserve metadata supported by the destination operator; keep absolute filesystem paths in local reports.

## 0.1.2

- Release the current transfer implementation with OpenDAL 0.59.5 as the minimum supported version.
