use std::collections::HashMap;
use std::sync::Arc;

use futures_util::stream;
use http::{Request, Response};
use opendal::{
    Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, services::S3,
};
use storage_transfer_lib::HttpConcurrencyLimitLayer;
use tokio::sync::Barrier;

#[derive(Clone)]
pub struct DirectoryBucket {
    barrier: Option<Arc<Barrier>>,
    recursive: bool,
}

impl DirectoryBucket {
    pub fn source(require_parallel: bool) -> Operator {
        Self::operator(false, require_parallel)
    }

    pub fn flat_source() -> Operator {
        Self::operator(true, false)
    }

    fn operator(recursive: bool, require_parallel: bool) -> Operator {
        Operator::new(
            S3::default()
                .bucket("source")
                .root("scope/")
                .region("us-east-1")
                .endpoint("https://storage.invalid")
                .access_key_id("test-key")
                .secret_access_key("test-secret")
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .unwrap()
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(Self {
                barrier: require_parallel.then(|| Arc::new(Barrier::new(2))),
                recursive,
            })),
        )
        .layer(HttpConcurrencyLimitLayer::new(2).unwrap())
    }
}

impl HttpTransport for DirectoryBucket {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let query: HashMap<_, _> =
            form_urlencoded::parse(request.uri().query().unwrap().as_bytes()).collect();
        assert_eq!(
            query.get("delimiter").map(|value| value.as_ref()),
            (!self.recursive).then_some("/")
        );
        assert_eq!(query.get("max-keys").unwrap(), "1");
        let prefix = query.get("prefix").unwrap().strip_prefix("scope/").unwrap();
        let page = query.get("continuation-token").map_or(0, |token| {
            token
                .strip_prefix(&format!("{prefix}:"))
                .unwrap()
                .parse::<usize>()
                .unwrap()
        });
        // A serial lister cannot reach both first pages and will time out.
        if page == 0
            && matches!(prefix, "a/" | "b/")
            && let Some(barrier) = &self.barrier
        {
            barrier.wait().await;
        }
        let entries: &[&str] = match (self.recursive, prefix) {
            (true, "") => &["a/", "a/deep/file", "a/one", "a/two", "b/one", "b/two"],
            (false, "") => &["a/", "b/"],
            (false, "a/") => &["a/one", "a/two", "a/deep/"],
            (false, "b/") => &["b/one", "b/two"],
            (false, "a/deep/") => &["a/deep/file"],
            _ => panic!("unexpected prefix: {prefix}"),
        };
        let key = entries[page];
        let mut xml = format!(
            "<ListBucketResult><IsTruncated>{}</IsTruncated>",
            page + 1 < entries.len()
        );
        if page + 1 < entries.len() {
            xml.push_str(&format!(
                "<NextContinuationToken>{prefix}:{}</NextContinuationToken>",
                page + 1
            ));
        }
        if !self.recursive && key.ends_with('/') {
            xml.push_str(&format!(
                "<CommonPrefixes><Prefix>scope/{key}</Prefix></CommonPrefixes>"
            ));
        } else {
            xml.push_str(&format!("<Contents><Key>scope/{key}</Key><Size>1</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>"));
        }
        xml.push_str("</ListBucketResult>");
        let body = Buffer::from(xml);
        let size = body.len() as u64;
        Ok(Response::new(HttpBody::new(
            stream::iter([Ok(body)]),
            Some(size),
        )))
    }
}
