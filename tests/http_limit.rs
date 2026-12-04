use std::time::Duration;

use futures_util::{poll, stream};
use http::header::RETRY_AFTER;
use http::{Request, Response, StatusCode};
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Result};
use storage_transfer_lib::HttpConcurrencyLimitLayer;
use tokio::sync::mpsc;

type BodySender = mpsc::UnboundedSender<Result<Buffer>>;

struct TestTransport {
    calls: mpsc::UnboundedSender<BodySender>,
    status: StatusCode,
    retry_after: Option<&'static str>,
}

impl HttpTransport for TestTransport {
    async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.calls.send(tx).unwrap();
        let body = HttpBody::new(stream::poll_fn(move |cx| rx.poll_recv(cx)), None);
        let mut response = Response::builder().status(self.status);
        if let Some(retry_after) = self.retry_after {
            response = response.header(RETRY_AFTER, retry_after);
        }
        Ok(response.body(body).unwrap())
    }
}

struct TestClient {
    transport: HttpTransporter,
    calls: mpsc::UnboundedReceiver<BodySender>,
}

impl TestClient {
    fn new(layer: &HttpConcurrencyLimitLayer) -> Self {
        Self::with_response(layer, StatusCode::OK, None)
    }

    fn with_response(
        layer: &HttpConcurrencyLimitLayer,
        status: StatusCode,
        retry_after: Option<&'static str>,
    ) -> Self {
        let (tx, calls) = mpsc::unbounded_channel();
        let transport = TestTransport {
            calls: tx,
            status,
            retry_after,
        };
        Self {
            transport: layer.wrap(HttpTransporter::new(transport)),
            calls,
        }
    }

    fn request() -> Request<Buffer> {
        Request::new(Buffer::new())
    }

    // Send a test request and return its unread body so tests control when the permit is released.
    async fn fetch(&self) -> HttpBody {
        self.transport
            .fetch(Self::request())
            .await
            .unwrap()
            .into_body()
    }
}

#[tokio::test]
async fn source_and_destination_share_limit_until_body_eof() {
    let layer = HttpConcurrencyLimitLayer::new(2).unwrap();
    let mut source = TestClient::new(&layer);
    let mut destination = TestClient::new(&layer.clone());
    let mut first = source.fetch().await;
    let _second = destination.fetch().await;
    let sender = source.calls.try_recv().unwrap();
    let _second_sender = destination.calls.try_recv().unwrap();

    let mut waiting = Box::pin(destination.transport.fetch(TestClient::request()));
    assert!(poll!(&mut waiting).is_pending());
    assert!(destination.calls.try_recv().is_err());

    sender.send(Ok(Buffer::from("data"))).unwrap();
    drop(sender);
    assert_eq!(first.to_buffer().await.unwrap().to_vec(), b"data");
    // EOF releases capacity even while the exhausted body remains alive.
    let _response = waiting.await.unwrap();
    assert!(destination.calls.try_recv().is_ok());
}

#[tokio::test]
async fn body_error_and_drop_release_capacity() {
    let layer = HttpConcurrencyLimitLayer::new(1).unwrap();
    let mut client = TestClient::new(&layer);
    let mut body = client.fetch().await;
    let sender = client.calls.try_recv().unwrap();
    sender
        .send(Err(Error::new(ErrorKind::Unexpected, "test error")))
        .unwrap();
    assert!(body.to_buffer().await.is_err());

    let next = client.fetch().await;
    let sender = client.calls.try_recv().unwrap();
    drop(next);
    assert!(sender.is_closed());
    let _body = client.fetch().await;
    assert!(client.calls.try_recv().is_ok());
}

#[tokio::test(start_paused = true)]
async fn retry_after_delays_only_the_throttled_client() {
    let cases = [
        (StatusCode::TOO_MANY_REQUESTS, Some("2"), 2),
        (StatusCode::SERVICE_UNAVAILABLE, Some("2"), 2),
        (StatusCode::TOO_MANY_REQUESTS, None, 0),
        (StatusCode::SERVICE_UNAVAILABLE, Some("invalid"), 0),
        (StatusCode::OK, Some("2"), 0),
    ];
    for (status, header, seconds) in cases {
        let layer = HttpConcurrencyLimitLayer::new(1).unwrap();
        let client = TestClient::with_response(&layer, status, header);
        drop(client.fetch().await);

        let start = tokio::time::Instant::now();
        let mut next = Box::pin(client.fetch());
        if seconds > 0 {
            assert!(poll!(&mut next).is_pending());
            let other = TestClient::new(&layer);
            assert!(poll!(Box::pin(other.fetch())).is_ready());
        }
        drop(next.await);
        assert_eq!(start.elapsed(), Duration::from_secs(seconds));
    }
}
