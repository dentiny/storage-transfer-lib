#![cfg(feature = "s3-multipart-resume")]

use std::{
    collections::BTreeMap,
    convert::Infallible,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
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
use storage_transfer_lib::{ObjectTask, S3MultipartResume, TransferConfig, TransferEngine};
use tokio::{net::TcpListener, task::JoinSet};

const PART: usize = 5 * 1024 * 1024;
const SIZE: usize = PART + 17;

#[derive(Default)]
struct Bucket {
    allow_second: bool,
    initiated: usize,
    writes: Vec<i32>,
    uploaded: BTreeMap<i32, Vec<u8>>,
    upload_marker: String,
    committed: Option<Vec<u8>>,
    aborted: bool,
    expire_on_list: bool,
    lose_complete_response: bool,
}

async fn body(mut input: Incoming) -> Vec<u8> {
    let mut result = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut input).poll_frame(cx)).await
    {
        if let Ok(bytes) = frame.unwrap().into_data() {
            result.extend_from_slice(&bytes);
        }
    }
    result
}

async fn request(
    req: Request<Incoming>,
    state: Arc<Mutex<Bucket>>,
) -> Result<Response<String>, Infallible> {
    let (req, input) = req.into_parts();
    assert_eq!(req.uri.path(), "/bucket/prefix/large");
    let content = body(input).await;
    let query: BTreeMap<_, _> =
        form_urlencoded::parse(req.uri.query().unwrap_or_default().as_bytes()).collect();
    let mut s = state.lock().unwrap();
    let response = match (req.method, query.get("uploadId"), query.get("partNumber")) {
        (Method::HEAD, _, _) => match &s.committed {
            Some(bytes) => Response::builder()
                .header("content-length", bytes.len())
                .header("x-amz-meta-storage-transfer-upload", &s.upload_marker)
                .body(String::new())
                .unwrap(),
            None => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(String::new())
                .unwrap(),
        },
        (Method::POST, None, _) if query.contains_key("uploads") => {
            s.initiated += 1;
            s.upload_marker = req.headers["x-amz-meta-storage-transfer-upload"]
                .to_str()
                .unwrap()
                .to_owned();
            Response::new(format!(
                "<InitiateMultipartUploadResult><UploadId>upload-{}</UploadId></InitiateMultipartUploadResult>",
                s.initiated
            ))
        }
        (Method::PUT, Some(id), Some(number)) => {
            assert_eq!(id, &format!("upload-{}", s.initiated));
            let n = number.parse().unwrap();
            s.writes.push(n);
            if n == 2 && !s.allow_second {
                Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body("<Error><Code>SlowDown</Code></Error>".into())
                    .unwrap()
            } else {
                s.uploaded.insert(n, content);
                Response::builder()
                    .header("etag", format!("\"part-{n}\""))
                    .body(String::new())
                    .unwrap()
            }
        }
        (Method::GET, Some(id), None) => {
            assert_eq!(id, &format!("upload-{}", s.initiated));
            if s.expire_on_list {
                s.expire_on_list = false;
                s.uploaded.clear();
                return Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body("<Error><Code>NoSuchUpload</Code></Error>".into())
                    .unwrap());
            }
            let parts = s.uploaded.iter().map(|(n, data)| format!(
                "<Part><PartNumber>{n}</PartNumber><ETag>\"part-{n}\"</ETag><Size>{}</Size></Part>", data.len()
            )).collect::<String>();
            Response::new(format!(
                "<ListPartsResult><IsTruncated>false</IsTruncated>{parts}</ListPartsResult>"
            ))
        }
        (Method::POST, Some(id), None) => {
            assert_eq!(id, &format!("upload-{}", s.initiated));
            assert_eq!(req.headers["if-none-match"], "*");
            assert!(s.committed.is_none());
            let xml = String::from_utf8(content).unwrap();
            assert!(
                xml.contains("<PartNumber>1</PartNumber>")
                    && xml.contains("<PartNumber>2</PartNumber>")
            );
            s.committed = Some(s.uploaded.values().flatten().copied().collect());
            if s.lose_complete_response {
                return Ok(Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body("<Error><Code>ServiceUnavailable</Code></Error>".into())
                    .unwrap());
            }
            Response::new("<CompleteMultipartUploadResult><ETag>complete</ETag></CompleteMultipartUploadResult>".into())
        }
        (Method::DELETE, _, _) => {
            s.aborted = true;
            panic!("failed uploads must remain resumable");
        }
        unexpected => panic!("unexpected S3 request {unexpected:?}"),
    };
    Ok(response)
}

async fn serve(state: Arc<Mutex<Bucket>>) -> (JoinSet<()>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut server = JoinSet::new();
    server.spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let state = state.clone();
            connections.spawn(async move {
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |req| request(req, state.clone())),
                    )
                    .await
                    .unwrap();
            });
        }
    });
    (server, endpoint)
}

fn engine(endpoint: &str, source: &Path, state: &Path) -> TransferEngine {
    let input = Operator::new(Fs::default().root(source.to_str().unwrap())).unwrap();
    let destination = Operator::new(
        S3::default()
            .bucket("bucket")
            .root("prefix")
            .region("us-ashburn-1")
            .endpoint(endpoint)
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
            .endpoint_url(endpoint)
            .force_path_style(true)
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .retry_config(RetryConfig::disabled())
            .build(),
    );
    let config = TransferConfig {
        chunk_size: PART,
        ..TransferConfig::default()
    };
    TransferEngine::new(input, destination, config)
        .unwrap()
        .with_s3_multipart_resume(S3MultipartResume::new(client, state, "fixture"))
        .unwrap()
}

fn task() -> Vec<ObjectTask> {
    vec![ObjectTask {
        path: "large".into(),
        metadata: MetadataBuilder::file(SIZE as u64).build(),
    }]
}

#[tokio::test]
async fn reuses_committed_parts_after_worker_replacement() {
    opendal::install_default();
    let bucket = Arc::new(Mutex::new(Bucket::default()));
    let (_server, endpoint) = serve(bucket.clone()).await;
    let input = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let data: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    tokio::fs::write(input.path().join("large"), &data)
        .await
        .unwrap();
    let fresh = || engine(&endpoint, input.path(), state.path());
    let failed = fresh().run_tasks(task()).await.unwrap_err();
    assert!(failed.to_string().contains("SlowDown"));
    {
        let mut s = bucket.lock().unwrap();
        assert_eq!(s.writes, [1, 2]);
        assert_eq!(s.uploaded.len(), 1);
        assert!(!s.aborted);
        s.allow_second = true;
    }
    let progress = fresh().run_tasks(task()).await.unwrap();
    assert_eq!(progress.read_bytes, 17);
    assert_eq!(progress.copied_bytes, SIZE as u64);
    let progress = fresh().run_tasks(task()).await.unwrap();
    assert_eq!(progress.read_bytes, 0);

    let s = bucket.lock().unwrap();
    assert_eq!(s.writes, [1, 2, 2]);
    assert_eq!(s.initiated, 1);
    assert_eq!(s.committed.as_deref(), Some(data.as_slice()));
}

#[tokio::test]
async fn refuses_to_reuse_parts_after_source_changes() {
    opendal::install_default();
    let bucket = Arc::new(Mutex::new(Bucket::default()));
    let (_server, endpoint) = serve(bucket.clone()).await;
    let input = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let path = input.path().join("large");
    let fresh = || engine(&endpoint, input.path(), state.path());
    std::fs::write(&path, vec![1; SIZE]).unwrap();
    assert!(fresh().run_tasks(task()).await.is_err());
    std::fs::write(&path, vec![2; SIZE]).unwrap();
    std::fs::File::open(&path)
        .unwrap()
        .set_modified(SystemTime::now() + Duration::from_secs(60))
        .unwrap();
    let failed = fresh().run_tasks(task()).await.unwrap_err();
    assert!(failed.to_string().contains("source identity changed"));
    let s = bucket.lock().unwrap();
    assert_eq!(s.writes, [1, 2]);
    assert!(s.committed.is_none());
}

#[tokio::test]
async fn starts_new_upload_only_when_old_session_is_gone() {
    opendal::install_default();
    let bucket = Arc::new(Mutex::new(Bucket::default()));
    let (_server, endpoint) = serve(bucket.clone()).await;
    let input = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    std::fs::write(input.path().join("large"), vec![42; SIZE]).unwrap();
    let fresh = || engine(&endpoint, input.path(), state.path());
    assert!(fresh().run_tasks(task()).await.is_err());
    {
        let mut s = bucket.lock().unwrap();
        s.allow_second = true;
        s.expire_on_list = true;
    }
    let progress = fresh().run_tasks(task()).await.unwrap();
    assert_eq!(progress.read_bytes, SIZE as u64);
    let s = bucket.lock().unwrap();
    assert_eq!(s.initiated, 2);
    assert_eq!(s.writes, [1, 2, 1, 2]);
}

#[tokio::test]
async fn recognizes_completion_when_response_is_lost() {
    opendal::install_default();
    let bucket = Arc::new(Mutex::new(Bucket {
        allow_second: true,
        lose_complete_response: true,
        ..Bucket::default()
    }));
    let (_server, endpoint) = serve(bucket.clone()).await;
    let input = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    std::fs::write(input.path().join("large"), vec![9; SIZE]).unwrap();
    let fresh = || engine(&endpoint, input.path(), state.path());

    assert!(fresh().run_tasks(task()).await.is_err());
    assert!(bucket.lock().unwrap().committed.is_some());
    let progress = fresh().run_tasks(task()).await.unwrap();
    assert_eq!(progress.read_bytes, 0);
    assert_eq!(bucket.lock().unwrap().writes, [1, 2]);
}
