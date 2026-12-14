#![cfg(feature = "s3-multipart-resume")]

use std::{
    collections::BTreeMap,
    convert::Infallible,
    pin::Pin,
    sync::{Arc, Mutex},
};

use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, retry::RetryConfig,
};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use opendal::{
    MetadataBuilder, Operator,
    services::{Fs, S3},
};
use storage_transfer_lib::{
    ExistingLookup, ExistingPolicy, ObjectTask, Result as TransferResult, S3MultipartResume,
    TransferConfig, TransferEngine, TransferProgress,
};
use tokio::{net::TcpListener, task::JoinSet};

const PART: usize = 5 * 1024 * 1024;
const SIZE: usize = PART + 17;

#[derive(Default)]
struct Bucket {
    allow_second: bool,
    fail_part_once: Option<i32>,
    initiated: usize,
    writes: Vec<i32>,
    uploaded: BTreeMap<i32, Vec<u8>>,
    committed: Option<Vec<u8>>,
    expire_on_list: bool,
    lose_complete_response: bool,
}

fn ok(body: impl Into<String>) -> Response<String> {
    Response::new(body.into())
}

fn err(status: StatusCode, code: &str) -> Response<String> {
    Response::builder()
        .status(status)
        .body(format!("<Error><Code>{code}</Code></Error>"))
        .unwrap()
}

async fn read_body(mut input: Incoming) -> Vec<u8> {
    let mut result = Vec::new();
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut input).poll_frame(cx)).await {
        if let Ok(bytes) = frame.unwrap().into_data() {
            result.extend_from_slice(&bytes);
        }
    }
    result
}

async fn handle(
    req: Request<Incoming>,
    state: Arc<Mutex<Bucket>>,
) -> Result<Response<String>, Infallible> {
    let (req, input) = req.into_parts();
    let query: BTreeMap<_, _> =
        form_urlencoded::parse(req.uri.query().unwrap_or_default().as_bytes()).collect();
    if req.method == Method::GET && query.get("list-type").map(|v| v.as_ref()) == Some("2") {
        assert_eq!(req.uri.path(), "/bucket");
        let s = state.lock().unwrap();
        let contents = match &s.committed {
            Some(bytes) => format!(
                "<Contents><Key>prefix/large</Key><Size>{}</Size><ETag>\"complete\"</ETag><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>",
                bytes.len()
            ),
            None => String::new(),
        };
        return Ok(ok(format!(
            "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
        )));
    }
    assert_eq!(req.uri.path(), "/bucket/prefix/large");
    let content = read_body(input).await;
    let mut s = state.lock().unwrap();
    let current_id = format!("upload-{}", s.initiated);
    let resp = match (req.method, query.get("uploadId"), query.get("partNumber")) {
        (Method::HEAD, _, _) => match &s.committed {
            Some(bytes) => Response::builder()
                .header("content-length", bytes.len())
                .body(String::new())
                .unwrap(),
            None => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(String::new())
                .unwrap(),
        },
        (Method::POST, None, _) if query.contains_key("uploads") => {
            s.initiated += 1;
            ok(format!(
                "<InitiateMultipartUploadResult><UploadId>upload-{}</UploadId></InitiateMultipartUploadResult>",
                s.initiated
            ))
        }
        (Method::PUT, Some(id), Some(number)) => {
            assert_eq!(id.as_ref(), current_id);
            let content_lengths: Vec<_> = req.headers.get_all("content-length").iter().collect();
            assert_eq!(
                content_lengths.len(),
                1,
                "UploadPart must send exactly one Content-Length header"
            );
            assert_eq!(content_lengths[0], &content.len().to_string());
            let n = number.parse().unwrap();
            s.writes.push(n);
            if s.fail_part_once == Some(n) {
                s.fail_part_once = None;
                err(StatusCode::SERVICE_UNAVAILABLE, "SlowDown")
            } else if n == 2 && !s.allow_second {
                err(StatusCode::SERVICE_UNAVAILABLE, "SlowDown")
            } else {
                s.uploaded.insert(n, content);
                Response::builder()
                    .header("etag", format!("\"part-{n}\""))
                    .body(String::new())
                    .unwrap()
            }
        }
        (Method::GET, Some(id), None) => {
            assert_eq!(id.as_ref(), current_id);
            if s.expire_on_list {
                s.expire_on_list = false;
                s.uploaded.clear();
                err(StatusCode::NOT_FOUND, "NoSuchUpload")
            } else {
                let parts: String = s
                    .uploaded
                    .iter()
                    .map(|(n, data)| {
                        format!(
                            "<Part><PartNumber>{n}</PartNumber><ETag>\"part-{n}\"</ETag><Size>{}</Size></Part>",
                            data.len()
                        )
                    })
                    .collect();
                ok(format!(
                    "<ListPartsResult><IsTruncated>false</IsTruncated>{parts}</ListPartsResult>"
                ))
            }
        }
        (Method::POST, Some(id), None) => {
            assert_eq!(id.as_ref(), current_id);
            if let Some(if_none_match) = req.headers.get("if-none-match") {
                assert_eq!(if_none_match, "*");
                assert!(s.committed.is_none());
            }
            let xml = String::from_utf8(content).unwrap();
            assert!(
                xml.contains("<PartNumber>1</PartNumber>")
                    && xml.contains("<PartNumber>2</PartNumber>")
            );
            s.committed = Some(s.uploaded.values().flatten().copied().collect());
            if s.lose_complete_response {
                err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
            } else {
                ok(
                    "<CompleteMultipartUploadResult><ETag>complete</ETag></CompleteMultipartUploadResult>",
                )
            }
        }
        (Method::DELETE, _, _) => panic!("failed uploads must remain resumable"),
        unexpected => panic!("unexpected S3 request {unexpected:?}"),
    };
    Ok(resp)
}

struct Fixture {
    _server: JoinSet<()>,
    endpoint: String,
    bucket: Arc<Mutex<Bucket>>,
    input: tempfile::TempDir,
}

impl Fixture {
    async fn new(bucket: Bucket, data: &[u8]) -> Self {
        opendal::install_default();
        let bucket = Arc::new(Mutex::new(bucket));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state_ref = bucket.clone();
        let mut _server = JoinSet::new();
        _server.spawn(async move {
            let mut conns = JoinSet::new();
            while let Ok((socket, _)) = listener.accept().await {
                let state = state_ref.clone();
                conns.spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |req| handle(req, state.clone())),
                        )
                        .await;
                });
            }
        });
        let input = tempfile::tempdir().unwrap();
        std::fs::write(input.path().join("large"), data).unwrap();
        Self {
            _server,
            endpoint,
            bucket,
            input,
        }
    }

    async fn run(&self, upload_id: Option<&str>) -> TransferResult<TransferProgress> {
        self.run_with(upload_id, ExistingPolicy::Skip(ExistingLookup::Stat))
            .await
    }

    async fn run_with(
        &self,
        upload_id: Option<&str>,
        policy: ExistingPolicy,
    ) -> TransferResult<TransferProgress> {
        self.run_with_retry(upload_id, policy, RetryConfig::disabled())
            .await
    }

    async fn run_with_retry(
        &self,
        upload_id: Option<&str>,
        policy: ExistingPolicy,
        retry_config: RetryConfig,
    ) -> TransferResult<TransferProgress> {
        let source =
            Operator::new(Fs::default().root(self.input.path().to_str().unwrap())).unwrap();
        let destination = Operator::new(
            S3::default()
                .bucket("bucket")
                .root("prefix")
                .region("us-ashburn-1")
                .endpoint(&self.endpoint)
                .access_key_id("test-key")
                .secret_access_key("test-secret")
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .unwrap();
        let client = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-ashburn-1"))
                .credentials_provider(Credentials::new(
                    "test-key",
                    "test-secret",
                    None,
                    None,
                    "test",
                ))
                .endpoint_url(&self.endpoint)
                .force_path_style(true)
                .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
                .retry_config(retry_config)
                .build(),
        );
        let mut resume = S3MultipartResume::new(client);
        if let Some(id) = upload_id {
            resume = resume.with_upload_id("large", id);
        }
        let config = TransferConfig {
            chunk_size: PART,
            existing_policy: policy,
            ..TransferConfig::default()
        };
        let task = ObjectTask {
            path: "large".into(),
            metadata: MetadataBuilder::file(SIZE as u64).build(),
        };
        TransferEngine::new(source, destination, config)
            .unwrap()
            .with_s3_multipart_resume(resume)
            .unwrap()
            .run_tasks(vec![task])
            .await
    }
}

#[tokio::test]
async fn reuses_committed_parts_from_upload_id() {
    let data: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    let fixture = Fixture::new(Bucket::default(), &data).await;
    assert!(
        fixture
            .run(None)
            .await
            .unwrap_err()
            .to_string()
            .contains("SlowDown")
    );
    {
        let mut s = fixture.bucket.lock().unwrap();
        assert_eq!(s.writes, [1, 2]);
        assert_eq!(s.uploaded.len(), 1);
        s.allow_second = true;
    }
    let progress = fixture.run(Some("upload-1")).await.unwrap();
    assert_eq!(progress.read_bytes, 17);
    assert_eq!(progress.copied_bytes, SIZE as u64);
    assert_eq!(fixture.run(Some("upload-1")).await.unwrap().read_bytes, 0);

    let s = fixture.bucket.lock().unwrap();
    assert_eq!(s.writes, [1, 2, 2]);
    assert_eq!(s.initiated, 1);
    assert_eq!(s.committed.as_deref(), Some(data.as_slice()));
}

#[tokio::test]
async fn starts_new_upload_when_old_session_is_gone() {
    let fixture = Fixture::new(Bucket::default(), &vec![42; SIZE]).await;
    assert!(fixture.run(None).await.is_err());
    {
        let mut s = fixture.bucket.lock().unwrap();
        s.allow_second = true;
        s.expire_on_list = true;
    }
    assert_eq!(
        fixture.run(Some("upload-1")).await.unwrap().read_bytes,
        SIZE as u64
    );
    let s = fixture.bucket.lock().unwrap();
    assert_eq!(s.initiated, 2);
    assert_eq!(s.writes, [1, 2, 1, 2]);
}

#[tokio::test]
async fn recognizes_completion_when_response_is_lost() {
    let fixture = Fixture::new(
        Bucket {
            allow_second: true,
            lose_complete_response: true,
            ..Bucket::default()
        },
        &vec![9; SIZE],
    )
    .await;
    assert!(fixture.run(None).await.is_err());
    assert!(fixture.bucket.lock().unwrap().committed.is_some());
    assert_eq!(fixture.run(Some("upload-1")).await.unwrap().read_bytes, 0);
    assert_eq!(fixture.bucket.lock().unwrap().writes, [1, 2]);
}

#[tokio::test]
async fn default_skips_existing_multipart_destination_even_when_size_differs() {
    let expected = vec![9; SIZE];
    let fixture = Fixture::new(
        Bucket {
            committed: Some(vec![1; 128]),
            allow_second: true,
            ..Bucket::default()
        },
        &expected,
    )
    .await;
    // Default behavior skips without failing or reading source.
    let progress = fixture.run(None).await.unwrap();
    assert_eq!(progress.copied_objects, 0);
    assert_eq!(progress.read_bytes, 0);
    assert_eq!(
        fixture.bucket.lock().unwrap().committed.as_deref(),
        Some(&[1u8; 128][..])
    );

    // Skip(List) also skips existing multipart destinations via ListObjectsV2.
    let progress = fixture
        .run_with(None, ExistingPolicy::Skip(ExistingLookup::List))
        .await
        .unwrap();
    assert_eq!(progress.copied_objects, 0);
    assert_eq!(progress.read_bytes, 0);

    // Opt-in ExistingPolicy::Verify fails when destination size differs from source (both Stat and List).
    for lookup in [ExistingLookup::Stat, ExistingLookup::List] {
        assert!(
            fixture
                .run_with(None, ExistingPolicy::Verify(lookup))
                .await
                .is_err()
        );
    }

    // Opt-in ExistingPolicy::Overwrite overwrites the existing multipart destination directly.
    let progress = fixture
        .run_with(None, ExistingPolicy::Overwrite)
        .await
        .unwrap();
    assert_eq!(progress.copied_objects, 1);
    assert_eq!(progress.read_bytes, SIZE as u64);
    assert_eq!(
        fixture.bucket.lock().unwrap().committed.as_deref(),
        Some(expected.as_slice())
    );
}

#[tokio::test]
async fn retries_streaming_upload_part_body_on_transient_error() {
    let data: Vec<u8> = (0..SIZE).map(|i| ((i * 7) % 251) as u8).collect();
    let fixture = Fixture::new(
        Bucket {
            allow_second: true,
            fail_part_once: Some(1),
            ..Bucket::default()
        },
        &data,
    )
    .await;

    let progress = fixture
        .run_with_retry(
            None,
            ExistingPolicy::Skip(ExistingLookup::Stat),
            RetryConfig::standard().with_max_attempts(3),
        )
        .await
        .unwrap();
    assert_eq!(progress.copied_objects, 1);
    assert_eq!(progress.copied_bytes, SIZE as u64);

    let s = fixture.bucket.lock().unwrap();
    assert_eq!(s.writes, [1, 1, 2]);
    assert_eq!(s.committed.as_deref(), Some(data.as_slice()));
}
