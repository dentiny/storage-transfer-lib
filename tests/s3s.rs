use std::{collections::HashMap, path::Path, time::Duration};

use hyper_util::rt::TokioIo;
use s3s::{auth::SimpleAuth, service::S3ServiceBuilder};
use tokio::{net::TcpListener, task::JoinSet};

use opendal::{
    Operator,
    services::{Fs, S3},
};
use storage_transfer_lib::{
    CancellationToken, Error, ObjectTask, TransferConfig, TransferEngine, TransferLimits,
    copy_object,
};

fn bucket(endpoint: &str, name: &str, root: &str) -> Operator {
    Operator::new(
        S3::default()
            .bucket(name)
            .root(root)
            .endpoint(endpoint)
            .region("us-east-1")
            .access_key_id("AKEXAMPLES3S")
            .secret_access_key("SKEXAMPLES3S")
            .disable_config_load()
            .disable_ec2_metadata(),
    )
    .unwrap()
}

fn local(path: &Path) -> Operator {
    Operator::new(Fs::default().root(path.to_str().unwrap())).unwrap()
}

async fn transfer(source: Operator, destination: Operator) {
    let mut engine = TransferEngine::new(
        source,
        destination,
        TransferConfig {
            limits: TransferLimits::new(1, 1).unwrap(),
            ..TransferConfig::default()
        },
    )
    .unwrap();
    let summary = tokio::time::timeout(
        Duration::from_secs(30),
        engine.run(&CancellationToken::new()),
    )
    .await
    .expect("transfer timed out")
    .unwrap();
    assert_eq!(summary.copied_objects, 3);
}

#[tokio::test]
async fn transfers_folders_over_s3_http() {
    opendal::install_default();
    let storage = tempfile::tempdir().unwrap();
    for bucket in ["source", "destination"] {
        std::fs::create_dir(storage.path().join(bucket)).unwrap();
    }
    let mut builder = S3ServiceBuilder::new(s3s_fs::FileSystem::new(storage.path()).unwrap());
    builder.set_auth(SimpleAuth::from_single("AKEXAMPLES3S", "SKEXAMPLES3S"));
    let service = builder.build();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let mut server = JoinSet::new();
    server.spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let (socket, _) = tokio::select! {
                _ = stop.cancelled() => break,
                result = listener.accept() => result.unwrap(),
            };
            let service = service.clone();
            connections.spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
        connections.shutdown().await;
    });
    let input = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let root = "prefix/";
    let source = bucket(&endpoint, "source", root);
    let destination = bucket(&endpoint, "destination", root);
    let files = [
        ("empty.bin", Vec::new()),
        ("nested/text.txt", b"metadata payload".to_vec()),
        (
            "nested/中文 & spaces.bin",
            (0..8 * 1024 * 1024 + 13).map(|i| (i % 251) as u8).collect(),
        ),
    ];
    for (path, data) in &files {
        let path = input.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, data).unwrap();
    }

    transfer(local(input.path()), source.clone()).await;
    source
        .write_with("nested/text.txt", files[1].1.clone())
        .content_type("text/plain")
        .cache_control("max-age=60")
        .user_metadata(HashMap::from([("owner".into(), "integration".into())]))
        .await
        .unwrap();
    transfer(source.clone(), destination.clone()).await;
    transfer(destination.clone(), local(output.path())).await;
    for (path, expected) in &files {
        assert_eq!(std::fs::read(output.path().join(path)).unwrap(), *expected);
    }
    let metadata = destination.stat("nested/text.txt").await.unwrap();
    assert_eq!(metadata.content_type(), Some("text/plain"));
    assert_eq!(metadata.cache_control(), Some("max-age=60"));
    assert_eq!(
        metadata.user_metadata().unwrap().get("owner"),
        Some("integration")
    );

    // Exercise create-only completion of a real multipart upload.
    let path = files[2].0;
    destination
        .write(path, "existing destination")
        .await
        .unwrap();
    let task = ObjectTask {
        path: path.into(),
        metadata: source.stat(path).await.unwrap(),
    };
    let result = copy_object(
        &source,
        &destination,
        &task,
        &TransferConfig::default(),
        &CancellationToken::new(),
    )
    .await;
    assert!(matches!(result,
        Err(Error::Storage(error)) if error.kind() == opendal::ErrorKind::ConditionNotMatch));
    assert_eq!(
        destination.read(path).await.unwrap().to_bytes().as_ref(),
        b"existing destination"
    );
    shutdown.cancel();
    server.join_next().await.unwrap().unwrap();
}
