# storage-transfer-lib

A Rust library for copying files between S3-compatible buckets and local filesystem directories using Apache OpenDAL. It preserves relative paths, streams data in bounded chunks, and verifies the destination with SHA-256 and supported metadata before counting a file as copied.

The engine recursively lists file objects into a bounded queue. S3 and local transfers use the same producer, copy workers, progress tracking, and reports. Copy workers share one HTTP concurrency limit across source and destination, including listing, reads, multipart writes, verification, and retries.

## Setup

Requires Rust 1.91 or newer and a Tokio runtime. Add these dependencies to your application's `Cargo.toml`:

```toml
[dependencies]
storage-transfer-lib = "0.1.1"
opendal = { version = "0.59.5", default-features = false, features = ["services-s3", "http-transport-reqwest-rustls", "executors-tokio"] }
tokio = { version = "1.53.3", features = ["macros", "rt", "signal"] }
```

## Copy a bucket on OCI

Use existing source and destination buckets. The credentials need permission to list/read the source and read/write the destination, including multipart operations. Destination reads are required for verification.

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
use storage_transfer_lib::{CancellationToken, TransferConfig, TransferEngine, TransferLimits};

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
    let source = bucket(&env::var("SOURCE_BUCKET")?)?;
    let destination = bucket(&env::var("DESTINATION_BUCKET")?)?;
    let config = TransferConfig {
        limits: TransferLimits::new(1024, 32)?,
        max_retries: 3,
        operation_timeout: Duration::from_secs(30),
        io_timeout: Duration::from_secs(30),
        ..TransferConfig::default()
    };
    let mut engine = TransferEngine::new(source, destination, config)?;
    let cancellation = CancellationToken::new();
    let transfer = engine.run_with_report(&cancellation, Path::new("transfer.jsonl"));
    tokio::pin!(transfer);

    let summary = tokio::select! {
        result = &mut transfer => result?,
        signal = tokio::signal::ctrl_c() => {
            signal?;
            cancellation.cancel();
            transfer.await?
        }
    };
    println!("Copied {} objects ({} bytes)", summary.copied_objects, summary.copied_bytes);
    Ok(())
}
```

Run your application with `cargo run --release`. `transfer.jsonl` must not already exist. Use a new report path for each run. For a transfer without a report, call `engine.run(&cancellation).await` instead.

Ctrl+C requests cancellation and waits for the engine to finish its best-effort cleanup. Completed objects remain in place. Active write/close operations can take time to finish under the configured timeout and retry policy. Cleanup errors are ignored and the first task error is returned. Dropping the transfer future or terminating the process cannot guarantee cleanup of unfinished multipart uploads.

## Copy local folders

Enable OpenDAL's `services-fs` feature in your application to build local operators:

```toml
opendal = { version = "0.59.5", default-features = false, features = ["services-fs", "executors-tokio"] }
```

Pass `Fs` operators to the same `TransferEngine` API:

```rust
use opendal::{services::Fs, Operator};
use storage_transfer_lib::{CancellationToken, TransferConfig, TransferEngine};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let source = Operator::new(Fs::default().root("/data/input"))?;
    let destination = Operator::new(Fs::default().root("/data/output"))?;
    let mut engine = TransferEngine::new(source, destination, TransferConfig::default())?;
    let summary = engine.run(&CancellationToken::new()).await?;
    println!("Copied {} files ({} bytes)", summary.copied_objects, summary.copied_bytes);
    Ok(())
}
```

`/data/input/nested/a.csv` maps to `/data/output/nested/a.csv`. Local-to-local,
local-to-S3, and S3-to-local transfers all use the same bounded queue, 8 MiB
streaming buffer, cancellation, progress, and JSONL report APIs. Either endpoint
can be replaced by an S3 operator from the example above. `BucketProducer` and
`copy_object` also accept local operators.

Only regular files are transferred; empty directories and filesystem attributes
such as permissions, ownership and timestamps are not preserved. Local destinations
omit unsupported S3 content headers (content type, encoding, disposition and cache
control). User metadata is copied and verified when the destination supports it
(OpenDAL uses extended attributes on Unix). S3-to-S3 metadata requirements remain
unchanged. Reports keep `path` relative and use absolute filesystem paths for local
`source_path` and `destination_path`; S3 paths remain bucket-relative keys.

Use separate, non-overlapping local roots. The engine rejects equal or nested
local roots. OpenDAL's `Fs` builder creates missing roots; check that your source
directory exists before constructing its operator. Keep local trees stable during
the transfer: files have no ETag or conditional reads, so the engine checks size
and modification time before and after copying and checks the destination again
after SHA-256 verification. These checks are best effort, not filesystem snapshots.
Use regular files in trusted directories. Listing rejects symlinks (including
directory and dangling links) and special files. Copying also rejects symlinks in
either endpoint's path. These checks assume a stable tree; they do not provide
race-free filesystem confinement against concurrent directory replacement.

Local enumeration inspects native directory entries before OpenDAL can normalize
them or follow links. Directory names such as `folder ` keep their spaces in file
paths. File paths that OpenDAL cannot preserve (including leading/trailing
whitespace and non-UTF-8 names) fail explicitly instead of being silently skipped.
The queue and copy pipeline are shared with S3; local traversal retains one open
directory per nesting level.

Local writes use create-only semantics and fail if a destination file already
exists. Use `Fs` without `atomic_write_dir`: OpenDAL 0.59.5's temporary-file rename
mode cannot guarantee create-only publication when another writer races the
transfer. Without that option, a failed or cancelled write can leave a partial
local file, which is never counted as copied. Inspect and remove incomplete files
before retrying. Keep report files outside the source tree so listing does not
include a growing report.

## Configuration

Create a configuration with `TransferConfig::default()` and override the fields you need:

| Setting | Default | Meaning |
| --- | --- | --- |
| `limits.max_queued_objects()` | 1024 | Waiting object descriptors; excludes objects being copied and the current listing page |
| `limits.max_ongoing_http_requests()` | 32 | Shared HTTP request limit across both operators in one engine |
| `operation_timeout` | 30 seconds | Timeout for each operation attempt, such as stat or opening a reader/writer |
| `io_timeout` | 30 seconds | Timeout for each I/O attempt, such as reading, writing, closing, or aborting |
| `max_retries` | 2 | Additional attempts after the first attempt; `0` disables retries |
| `retry_delay` | 100 milliseconds | Initial exponential retry delay |
| `max_retry_delay` | 1 second | Maximum retry delay |

Set both concurrency limits with `TransferLimits::new(queue_capacity, http_concurrency)`. Limits must be positive. Durations must be positive and representable as deadlines; `max_retry_delay` must be at least `retry_delay`.

The engine installs OpenDAL timeout and retry layers on both operators. HTTP capacity is held through the response body and released before retry backoff. Worker count is derived as `min(http_concurrency, 32)`. Multiple engine instances have separate limits.

## Progress and reports

Call `engine.subscribe()` before starting a run to obtain a `tokio::sync::watch::Receiver<TransferProgress>`. Use `changed().await` to observe updates and `borrow_and_update()` to read the latest counters. Watch receivers retain the latest snapshot rather than every update. Release the borrowed snapshot before awaiting again.

Progress includes `listed_objects`, `copied_objects`, and `copied_bytes`. Copied counters advance only after destination verification succeeds. A successful run returns the final `TransferProgress`; after an error, the receiver still exposes partial progress.

`run_with_report` writes JSONL records incrementally for attempted objects, followed by a final progress/error record when the run returns. For example:

```jsonl
{"type":"object","path":"nested/example.bin","bytes":17,"status":"copied","error":null}
{"type":"finished","progress":{"listed_objects":1,"copied_objects":1,"copied_bytes":17},"error":null}
```

Object statuses are `copied`, `failed`, or `cancelled`. A failed run can leave listed objects unattempted; the report is not a complete bucket inventory or a resume database. Process termination can leave a partial report without a `finished` record.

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
writes, conditional source reads, cancellation and destination verification also
apply to scoped transfers. Report `path` stays relative to the configured source root;
new `source_path` and `destination_path` fields contain complete bucket-relative
keys for auditing.
