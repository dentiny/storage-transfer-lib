# storage-transfer-lib

A Rust library for copying files between S3-compatible buckets and local filesystem directories using Apache OpenDAL. It preserves relative paths and streams data in bounded chunks. A file counts as copied when its destination writer closes successfully.

The engine lists directories concurrently into a bounded file queue. All transfers use the same Operator-based listing, copy workers, progress tracking, and reports. Copy workers share one HTTP concurrency limit across source and destination, including listing, reads, multipart writes and retries.

**Source files must remain unchanged for the entire transfer**, including listing
and copying. This includes contents, sizes, names, copied metadata and the set of files
under the source root. The caller must enforce this: the library does not use
conditional source reads or detect changes. Modifying the source during a run can
produce incomplete or inconsistent output even when the run succeeds.

## Setup

Requires Rust 1.91 or newer and a Tokio runtime. Add these dependencies to your application's `Cargo.toml`:

```toml
[dependencies]
storage-transfer-lib = "0.3.6"
opendal = { version = "0.59.5", default-features = false, features = ["services-s3", "http-transport-reqwest", "executors-tokio"] }
tokio = { version = "1.53.3", features = ["macros", "rt"] }
```

The default `s3` feature enables OpenDAL’s S3 backend and reqwest HTTP transport.

Call `opendal::install_default()` before constructing S3 operators to install the
default HTTP transport.

## Copy a bucket on OCI

Use existing source and destination buckets. The credentials need permission to list/read the source and write the destination, including multipart operations. Destination read permission is not required.

For OCI, use a **Customer Secret Key** access-key/secret-key pair and the namespace's S3 compatibility endpoint. See [Oracle's S3 compatibility setup](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi.htm).

Set these environment variables in your application environment:

```sh
export OCI_REGION='us-ashburn-1'
export OCI_S3_ENDPOINT='https://<namespace>.compat.objectstorage.us-ashburn-1.oci.customer-oci.com'
export AWS_ACCESS_KEY_ID='<customer-secret-key-access-key>'
export AWS_SECRET_ACCESS_KEY='<customer-secret-key-secret>'
export SOURCE_BUCKET='source-bucket'
export DESTINATION_BUCKET='destination-bucket'
```

The following `src/main.rs` copies all file objects to the same keys in the destination. Both operators cover the bucket root in this example. This example uses the same region and credentials for both buckets; operators can also be built separately for different endpoints or credentials.

```rust
use std::{env, error::Error, path::Path, time::Duration};

use opendal::{services::S3, Operator};
use storage_transfer_lib::{RetryConfig, TimeoutConfig, TransferConfig, TransferEngine};

fn bucket(name: &str) -> Result<Operator, Box<dyn Error>> {
    Ok(Operator::new(
        S3::default()
            .bucket(name)
            .root("/")
            .endpoint(&env::var("OCI_S3_ENDPOINT")?)
            .region(&env::var("OCI_REGION")?)
            .access_key_id(&env::var("AWS_ACCESS_KEY_ID")?)
            .secret_access_key(&env::var("AWS_SECRET_ACCESS_KEY")?)
            .disable_config_load()
            .disable_ec2_metadata(),
    )?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    opendal::install_default();
    let source = bucket(&env::var("SOURCE_BUCKET")?)?;
    let destination = bucket(&env::var("DESTINATION_BUCKET")?)?;
    let config = TransferConfig {
        retry: RetryConfig {
            max_retries: 3,
            ..RetryConfig::default()
        },
        timeout: TimeoutConfig {
            operation: Duration::from_secs(30),
            io: Duration::from_secs(30),
        },
        ..TransferConfig::default()
    };
    let mut engine = TransferEngine::new(source, destination, config)?
        .with_report(Path::new("transfer.jsonl"));
    let summary = engine.run().await?;
    println!("Copied {} objects ({} bytes)", summary.copied_objects, summary.copied_bytes);
    Ok(())
}
```

Run your application with `cargo run --release`. `transfer.jsonl` must not already exist. Use a new report path for each run. For a transfer without a report, call `engine.run().await` instead.

If listing or a worker fails, the engine stops listing, discards queued objects,
and waits for active copies to finish before returning the first error. Completed
objects remain in place. Failed copies attempt to abort unfinished writes under
the configured timeout and retry policy; cleanup errors are ignored. Dropping
the transfer future or terminating the process cannot guarantee cleanup of
unfinished multipart uploads.

By default (`ExistingPolicy::Skip(ExistingLookup::Stat)`), existing destination
objects are checked via per-object `stat` (`HEAD`) and skipped without fetching
source metadata or comparing size, ETag, or modification time. Writes remain
create-only and skipped objects are reported as `skipped_existing` and excluded
from copied-object and copied-byte totals.

Use `TransferConfig::existing_policy` to choose how existing destination objects
are handled and how destination metadata is fetched:

- `ExistingPolicy::Overwrite`: skip destination existence checks and overwrite
  any existing object directly.
- `ExistingPolicy::Skip(ExistingLookup::Stat)` / `Skip(ExistingLookup::List)`:
  skip existing destination objects without verifying metadata (using per-object
  `stat` or batched per-directory `ListObjectsV2` caching).
- `ExistingPolicy::Verify(ExistingLookup::Stat)` / `Verify(ExistingLookup::List)`:
  verify existing destination metadata against the source before skipping. If either side has no
  ETag, the existing destination object is skipped. Otherwise the ETags must
  match, and when both modification times are available the destination must be
  at least as recent as the source. Creation timestamps are compared when both
  objects expose the `creation-timestamp` user metadata field. The same check
  applies if a concurrent writer creates the object before the conditional write
  finishes.

## Resume an interrupted S3 multipart upload

Enable the optional `s3-multipart-resume` feature to reuse uploaded parts after
a process restart. Pass an AWS SDK for Rust S3 client configured for the same
endpoint, region, and destination bucket as the OpenDAL destination.

```rust,ignore
use storage_transfer_lib::{S3MultipartResume, TransferEngine};

// First attempt: new upload_id and part_size are logged via `tracing`.
let resume = S3MultipartResume::new(s3_client);

// Retry: pass the logged upload_id (and optionally part_size) to resume via ListParts.
let resume = S3MultipartResume::new(s3_client)
    .with_upload_id("large.bin", "previous-upload-id");
// Or with an explicit part size:
// .with_upload("large.bin", "previous-upload-id", part_size);

let mut engine = TransferEngine::new(source, destination, config)?
    .with_s3_multipart_resume(resume)?;
let progress = engine.run_tasks(manifest).await?;
```

For objects larger than 5 MiB, the engine logs the server-assigned `upload_id`
and `part_size` via `tracing` before uploading parts. Failed attempts do not
abort the multipart upload so uploaded parts remain available on S3.

On retry, supplying the `upload_id` causes the engine to call paginated
`ListParts` on S3 and only read and upload missing ranges. If `part_size` is
omitted, it is inferred from part 1 when present, or falls back to the
configured chunk size. Expired sessions (`NoSuchUpload`) automatically start a
new upload. Configure the bucket's incomplete multipart lifecycle for abandoned
sessions. The server must support conditional completion (`If-None-Match: *`)
to enforce create-only writes.

Part uploads use the configured per-object write concurrency and share the
engine's global HTTP request budget. Configure multipart request retry and
timeout policies on the supplied S3 client. Objects at or below 5 MiB use the
regular transfer path.

## Copy local folders

For local-only applications, set `default-features = false` on both this library
and OpenDAL, and enable OpenDAL’s `services-fs` feature instead of its S3 and
reqwest features. Inside a Tokio runtime, pass local operators to the same engine:

```rust
use opendal::{services::Fs, Operator};
use storage_transfer_lib::{TransferConfig, TransferEngine};

let source = Operator::new(Fs::default().root("/data/input"))?;
let destination = Operator::new(Fs::default().root("/data/output"))?;
let mut engine = TransferEngine::new(source, destination, TransferConfig::default())?;
engine.run().await?;
```

`/data/input/nested/a.csv` maps to `/data/output/nested/a.csv`. Either endpoint
can also be an S3 operator. All listing and I/O use OpenDAL; capabilities select
the metadata supported by the destination.
Reports retain relative `path` values and absolute paths for local endpoints.

Supply non-overlapping roots and an existing source directory. For an `Fs` source,
Local filesystem (`fs`) sources automatically skip symbolic links (including
dangling links) and hard-linked files (`nlink > 1` on Unix) by default. Set
`config.listing.skip_links = false`
to follow symbolic links within the source root (storing their contents at the
link's relative path) and copy hard-linked files; links outside the root are
still skipped and other link resolution errors fail the transfer. When following
links, the source must not contain directory link cycles. Use UTF-8 names without
leading/trailing whitespace.
Empty directories, permissions, ownership and timestamps are not preserved.
Use `Fs` without `atomic_write_dir` for create-only writes. Failed
writes can leave partial files; inspect them before retrying. Keep reports
outside the source tree.

## Configuration

`TransferConfig` groups `timeout: TimeoutConfig`, `retry: RetryConfig`, and
`read: ReadConfig`, alongside `limits: TransferLimits` and `chunk_size`.
Each group implements `Default`; override only the groups and fields you need:

| Setting | Default | Meaning |
| --- | --- | --- |
| `limits.max_queued_objects` | 1024 | Waiting object descriptors; excludes active copies and per-directory listing buffers |
| `limits.read_http_concurrency` | 64 | Maximum simultaneous HTTP requests to the source backend |
| `limits.write_http_concurrency` | 64 | Maximum simultaneous HTTP requests to the destination backend |
| `limits.list_concurrency` | 128 | Maximum simultaneous non-recursive directory-list tasks |
| `chunk_size` | 8 MiB | Read chunk size and base write chunk size in bytes |
| `limits.max_parts` | 10,000 | Maximum number of write parts per object |
| `limits.write_concurrency` | 1 | Maximum concurrent writes per object |
| `read.concurrency` | 1 | Maximum simultaneous chunk reads per object |
| `read.prefetch` | 0 | Extra completed chunks OpenDAL may buffer during concurrent reads |
| `timeout.operation` | 30 seconds | Timeout for each operation attempt, such as stat or opening a reader/writer |
| `timeout.io` | 30 seconds | Timeout for each I/O attempt, such as reading, writing, closing, or aborting |
| `retry.max_retries` | 8 | Additional attempts after the first attempt; `0` disables retries |
| `retry.delay` | 500 milliseconds | Initial exponential backoff interval and upper bound on added jitter |
| `retry.max_delay` | 15 seconds | Maximum exponential backoff interval before jitter |

Set queue capacity, HTTP concurrency, and other limits directly on `TransferLimits`. Limits must be positive. Durations must be positive and representable as deadlines; `retry.max_delay` must be at least `retry.delay`.

Pass OpenDAL operators without `RetryLayer` or `TimeoutLayer` to
`TransferEngine` and `copy_object`. The library installs its own layers, with
the timeout inside the retry policy so it applies to each attempt. Configure
longer I/O attempts and retry limits through `TransferConfig`. With OpenDAL
0.59.5, a timeout around an in-flight retry can discard a multipart writer's
state, causing the next write or abort to return `retry layer is in bad state`.
Remove the extra policies and start a fresh copy for the affected object.
Copy I/O errors include `transfer_phase` to identify the source read or
destination write step that failed.

Directory traversal follows the same pattern as
[storage-deletion-lib](https://github.com/dentiny/storage-deletion-lib): each
directory is listed non-recursively in its own task, and discovered subdirectories
are dispatched as task slots become available. S3 requests use a `/` delimiter;
each prefix has its own sequential pagination. Different directories can be listed
in parallel, but pages within one directory are sequential. Listing order is
unspecified. Empty directories are scanned but are not copied.

Tune directory-task concurrency independently of the file queue and HTTP limit:

```rust
use storage_transfer_lib::TransferLimits;

let limits = TransferLimits {
    max_queued_objects: 1024,
    read_http_concurrency: 64,
    write_http_concurrency: 64,
    list_concurrency: 8,
    ..TransferLimits::default()
};
```

For an object-store source (S3, GCS, Azure Blob, etc.) with many small prefixes, `config.listing.mode = ListingMode::Flat`
selects a delimiter-free listing. This can reduce LIST requests and uses one
sequential pagination chain for the source. File copies remain concurrent.

The transfer uses metadata supplied by the source reader to populate the
destination's supported headers. For example, S3 supplies this metadata with
the payload GET. A source stat supplies metadata for empty objects, existing
objects that need resume verification, or reads that return no metadata.

Directory discovery uses a separate, unbounded pending-path queue so it cannot
deadlock behind the bounded file queue or occupied task slots. Memory includes
those discovered directory paths, plus up to one backend page and one file
waiting to be queued per active directory task. A full file queue pauses tasks
at the next file; it does not cap the total number of files or directories.
Lower `list_concurrency` when filesystem directory handles or listing buffers
are constrained. HTTP listing requests share the same engine-wide request limit
as copying. Dropping the producer future or its receiver, or encountering a
listing error, cancels outstanding directory tasks.

Set `chunk_size` in bytes. It must be positive and within the destination’s
streaming write limits (5 MiB to 5 GiB for S3). The engine increases write
part sizes as needed to stay within the configured part count. Set a custom
count with `limits.max_parts` using a value supported by the
destination. Reads use the configured chunk size.

The engine installs OpenDAL timeout and retry layers on both operators. HTTP capacity is held through the response body and released before retry backoff. An exponential backoff with random jitter spreads retries from concurrent workers. Worker count is derived as `min(http_concurrency, 32)`. Multiple engine instances have separate limits.

For HTTP 429 and 503, the engine also honors a valid `Retry-After` header (delay in seconds or an HTTP date). The affected storage client waits until the indicated time without holding an HTTP slot. The configured retry and timeout policies still apply.

For large files, enable concurrent reads and read-ahead through `TransferConfig`:

```rust
use storage_transfer_lib::{ReadConfig, TransferConfig};

let config = TransferConfig {
    chunk_size: 16 * 1024 * 1024,
    read: ReadConfig {
        concurrency: 4,
        prefetch: 2,
    },
    ..TransferConfig::default()
};
```

The reader uses one ordered stream across the object, so pending chunk reads can
continue while the destination writes earlier chunks. `read.concurrency` must be
positive; `read.prefetch` may be zero. Extra prefetch buffering is useful with
concurrent reads (`read.concurrency > 1`). Source reads and destination writes
use separate HTTP concurrency budgets (`limits.read_http_concurrency` and
`limits.write_http_concurrency`), so slow source reads cannot block destination
writes. Set `limits.copy_concurrency = Some(128)` to tune simultaneous
object-copy workers (defaults to `64`, capped by
`max(read_http_concurrency, write_http_concurrency)`) and
`limits.write_concurrency = 2` to allow two parts to upload concurrently per
object. Memory use grows with the
number of active objects, `chunk_size`, and `read.concurrency + read.prefetch`,
plus buffers held by the copy and writer.

### High-BDP WAN HTTP transport

OpenDAL's default `reqwest` client negotiates HTTP/2 via ALPN when the server
advertises it. Over high-RTT WAN links, HTTP/2 multiplexes concurrent object
range reads onto a single TCP connection bounded by HTTP/2 flow-control windows
and TCP head-of-line blocking. Use `HttpTransportConfig` and
`with_http_transport` to force HTTP/1.1 with a large keep-alive connection pool
so concurrent range reads open parallel TCP connections without repeated TLS
handshakes:

```rust,ignore
use storage_transfer_lib::{HttpTransportConfig, with_http_transport};

let transport = HttpTransportConfig::default();
let source = with_http_transport(source, &transport)?;
```

When configuring custom TLS or mTLS settings on a `reqwest::ClientBuilder`,
apply the same transport defaults and attach the client with
`with_reqwest_client`:

```rust,ignore
use storage_transfer_lib::{HttpTransportConfig, with_reqwest_client};

let client = HttpTransportConfig::default()
    .apply(mtls_reqwest_builder)
    .build()?;
let source = with_reqwest_client(source, client);
```

## Progress and reports

`engine.subscribe_stats()` returns a separate `watch::Receiver<TransferStats>`
for runtime bottleneck diagnosis. Subscribe before starting the transfer:

```rust
let mut stats = engine.subscribe_stats();
let transfer = engine.run();
tokio::pin!(transfer);
loop {
    tokio::select! {
        result = &mut transfer => { result?; break; }
        changed = stats.changed() => {
            changed?;
            let snapshot = *stats.borrow_and_update();
            println!("{snapshot:?}");
        }
    }
}
let final_stats = *stats.borrow();
```

| Gauge | Meaning |
| --- | --- |
| `list_queue_size` | Discovered directories waiting for a listing task |
| `copy_queue_size` | Files waiting for a copy worker, excluding active copies and listing buffers |
| `active_listings` | Running directory tasks, including those blocked on the copy queue |
| `active_copies` | File tasks in progress, including audit report writes |
| `ongoing_http_requests` | Occupied HTTP slots across source and destination, including unread response bodies |
| `listing_finished` | All source directories were listed successfully; copying may still be running |

A persistently full copy queue suggests copying is slower than listing. An empty
copy queue with idle copy workers and unfinished listing suggests insufficient
listing supply. Check HTTP occupancy too: listing and copying share that limit.
Directory tasks blocked by file backpressure also count as active listings.

Gauges reset at each run and clear on completion, failure, or cancellation;
`listing_finished` retains whether enumeration completed. Watch updates retain
only the latest snapshot and can coalesce transitions. Queue publication and
consumption update gauges at separate steps, so use sustained samples rather
than interpreting one snapshot as an atomic view of the entire pipeline.
Stats do not change the cumulative progress or report formats below.

Call `engine.subscribe()` before starting a run to obtain a `tokio::sync::watch::Receiver<TransferProgress>`. Use `changed().await` to observe updates and `borrow_and_update()` to read the latest counters. Watch receivers retain the latest snapshot rather than every update. Release the borrowed snapshot before awaiting again.

Progress includes `listed_objects`, `read_bytes`, `copied_objects`, and `copied_bytes`.
`read_bytes` advances whenever a buffer is delivered from the source stream to a
copy worker, before writing it. It counts logical bytes, excluding duplicate HTTP
retry traffic and prefetched buffers not yet delivered to the worker. Read progress
is retained if a later read or write fails. Copied counters advance after the
destination writer closes successfully. A successful run returns the final
`TransferProgress`; after an error, the receiver still exposes partial progress.
Counters reset when a new transfer run starts.

`engine.with_report(path)` writes JSONL records incrementally for attempted objects, followed by a final progress/error record when the run returns. For example:

```jsonl
{"type":"object","path":"nested/example.bin","bytes":17,"status":"copied","error":null}
{"type":"finished","progress":{"listed_objects":1,"read_bytes":17,"copied_objects":1,"copied_bytes":17},"error":null}
```

Object statuses are `copied` or `failed`. A failed run can leave listed objects unattempted; the report is not a complete bucket inventory or a resume database. Process termination can leave a partial report without a `finished` record.

Set `config.tolerate_errors = true` to continue after `PermissionDenied`
or `NotFound` during individual link resolution or object copies. With the
option disabled, these failures (including dangling symlinks when
`config.listing.skip_links = false` is set) stop the run.
Link resolution failures produce an `entry_error` record with the relative
path and error. Copy failures use the existing `failed` object status. The run
succeeds once the remaining entries finish. Other errors, including directory
enumeration and report writing failures, still stop the run.

## Directory-scoped transfers

Set the source and destination S3 operator roots independently:

```rust
use opendal::services::S3;

let source = S3::default().root("input/raw/");
let destination = S3::default().root("brightdata/");
```

Configure each builder's bucket, endpoint, region and credentials as in the OCI
example, then pass the operators to `TransferEngine::new` as usual.
`input/raw/nested/a.csv` maps to `brightdata/nested/a.csv`: the source directory
is stripped and the destination directory is prepended. Listing is constrained
to `input/raw/`, so `input/raw-other/` is outside the transfer. Empty prefixes
select bucket roots. Directory roots use OpenDAL's normal root normalization;
this library adds no filesystem-style prefix validation.

The caller chooses the source and destination buckets. The library does not infer
bucket identity from operator names or compare directory overlap. Create-only
writes also apply to scoped transfers. Report `path` stays relative to the configured source root;
new `source_path` and `destination_path` fields contain complete bucket-relative
keys for auditing.

## Tests

Run `cargo test` with Rust 1.91 or newer.

`tests/s3s.rs` starts an authenticated S3 server in the test process on an ephemeral
loopback port, then closes it after testing local → S3 → S3 → local transfers.
It uses temporary storage and needs no Docker, external service or credentials.
Run it alone with `cargo test --test s3s`.

The s3s 0.11 test uses ListObjects V1 and covers HTTP round trips, multipart
data and user metadata.
The mock transport tests cover pagination, other metadata and create-only writes,
which this older emulator does not fully implement.
