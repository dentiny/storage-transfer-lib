use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures_util::{StreamExt, stream};
use http::{Request, Response, StatusCode};
use opendal::{
    Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, services::S3,
};
use storage_transfer_lib::{BucketProducer, HttpConcurrencyLimitLayer, ObjectTask, TransferLimits};
use tokio::sync::{Semaphore, mpsc};

const ROOT: &str = "scope/";

#[derive(Default)]
struct State {
    active: usize,
    peak: usize,
    requests: Vec<(String, usize)>,
}

#[derive(Clone)]
pub struct DirectoryBucket {
    keys: Arc<[String]>,
    state: Arc<Mutex<State>>,
    gate: Option<Arc<Semaphore>>,
    failure: Option<(String, bool)>,
}

impl DirectoryBucket {
    pub fn new(keys: &[&str]) -> Self {
        Self {
            keys: keys.iter().map(|key| format!("{ROOT}{key}")).collect(),
            state: Arc::new(Mutex::new(State::default())),
            gate: None,
            failure: None,
        }
    }

    pub fn gated(mut self, gate: Arc<Semaphore>) -> Self {
        self.gate = Some(gate);
        self
    }

    pub fn fail_on(mut self, prefix: &str, panic: bool) -> Self {
        self.failure = Some((format!("{ROOT}{prefix}"), panic));
        self
    }

    pub fn producer(&self, limits: TransferLimits) -> (BucketProducer, mpsc::Receiver<ObjectTask>) {
        let source = Operator::new(
            S3::default()
                .bucket("source")
                .root(ROOT)
                .region("us-east-1")
                .endpoint("https://storage.invalid")
                .access_key_id("test-key")
                .secret_access_key("test-secret")
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .unwrap()
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(self.clone())),
        )
        .layer(HttpConcurrencyLimitLayer::new(limits.max_ongoing_http_requests()).unwrap());
        BucketProducer::new(source, limits)
    }

    pub fn active(&self) -> usize {
        self.state.lock().unwrap().active
    }

    pub fn peak(&self) -> usize {
        self.state.lock().unwrap().peak
    }

    pub fn requests(&self) -> Vec<(String, usize)> {
        self.state.lock().unwrap().requests.clone()
    }
}

struct ActiveRequest(Arc<Mutex<State>>);

impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.0.lock().unwrap().active -= 1;
    }
}

impl HttpTransport for DirectoryBucket {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let query: BTreeMap<_, _> =
            form_urlencoded::parse(request.uri().query().unwrap().as_bytes()).collect();
        assert_eq!(
            query.get("list-type").map(|value| value.as_ref()),
            Some("2")
        );
        assert_eq!(
            query.get("delimiter").map(|value| value.as_ref()),
            Some("/")
        );
        let prefix = query.get("prefix").unwrap().as_ref();
        assert!(prefix.starts_with(ROOT));
        let start = query.get("continuation-token").map_or(0, |token| {
            let (token_prefix, start) = token.rsplit_once('|').unwrap();
            assert_eq!(
                token_prefix, prefix,
                "continuation token crossed directory scopes"
            );
            start.parse::<usize>().unwrap()
        });
        let limit = query.get("max-keys").unwrap().parse::<usize>().unwrap();
        let active = {
            let mut state = self.state.lock().unwrap();
            state.active += 1;
            state.peak = state.peak.max(state.active);
            state.requests.push((prefix.to_owned(), start));
            ActiveRequest(self.state.clone())
        };
        let mut status = StatusCode::OK;
        let failure = self.failure.as_ref().filter(|(path, _)| path == prefix);
        let xml = if let Some((_, panic)) = failure {
            assert!(!*panic, "injected directory-list panic");
            status = StatusCode::FORBIDDEN;
            "<Error><Code>AccessDenied</Code></Error>".to_owned()
        } else {
            if prefix != ROOT
                && let Some(gate) = &self.gate
            {
                let _ = gate.acquire().await.unwrap();
            }
            let mut entries = BTreeMap::new();
            for key in self.keys.iter() {
                let Some(relative) = key.strip_prefix(prefix) else {
                    continue;
                };
                if let Some((directory, _)) = relative.split_once('/') {
                    entries.insert(format!("{prefix}{directory}/"), None);
                } else {
                    entries.insert(key.clone(), Some(relative.len()));
                }
            }
            let end = (start + limit).min(entries.len());
            let mut xml = format!(
                "<ListBucketResult><IsTruncated>{}</IsTruncated>",
                end < entries.len()
            );
            if end < entries.len() {
                xml.push_str(&format!(
                    "<NextContinuationToken>{}|{end}</NextContinuationToken>",
                    escape(prefix)
                ));
            }
            for (key, size) in entries.into_iter().skip(start).take(limit) {
                let key = escape(&key);
                if let Some(size) = size {
                    xml.push_str(&format!(
                        "<Contents><Key>{key}</Key><Size>{size}</Size><ETag>listed-etag</ETag><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>"
                    ));
                } else {
                    xml.push_str(&format!(
                        "<CommonPrefixes><Prefix>{key}</Prefix></CommonPrefixes>"
                    ));
                }
            }
            xml.push_str("</ListBucketResult>");
            xml
        };
        let body = Buffer::from(xml);
        let size = body.len() as u64;
        let body = stream::iter([Ok(body)]).map(move |chunk| {
            let _ = &active;
            chunk
        });
        Ok(Response::builder()
            .status(status)
            .body(HttpBody::new(body, Some(size)))
            .unwrap())
    }
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}
