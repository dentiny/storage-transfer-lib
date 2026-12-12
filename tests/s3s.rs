use std::{collections::HashMap, path::Path, time::Duration};

use hyper_util::rt::TokioIo;
use s3s::{auth::SimpleAuth, service::S3ServiceBuilder};
use tokio::{net::TcpListener, task::JoinSet};

use opendal::{
    Operator,
    services::{Fs, S3},
};
use storage_transfer_lib::{
    HttpTransportConfig, ReadConfig, TransferConfig, TransferEngine, with_http_transport,
    with_reqwest_client,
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
            // s3s-fs 0.11 supports V1 markers, not V2 continuation tokens.
            .disable_list_objects_v2()
            .disable_config_load()
            .disable_ec2_metadata(),
    )
    .unwrap()
}

fn local(path: &Path) -> Operator {
    Operator::new(Fs::default().root(path.to_str().unwrap())).unwrap()
}

async fn transfer(source: Operator, destination: Operator) {
    let mut config = TransferConfig {
        chunk_size: 5 * 1024 * 1024,
        read: ReadConfig {
            concurrency: 4,
            prefetch: 2,
        },
        ..TransferConfig::default()
    };
    // s3s-fs returns nested objects directly even when given a delimiter.
    // Exercise hierarchical S3 listing separately with the paged transport fixture.
    if source.info().scheme() == "s3" {
        config.listing.mode = storage_transfer_lib::ListingMode::FlatS3;
    }
    let mut engine = TransferEngine::new(source, destination, config).unwrap();
    let summary = tokio::time::timeout(Duration::from_secs(30), engine.run())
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
        tokio::fs::create_dir(storage.path().join(bucket))
            .await
            .unwrap();
    }
    let mut builder = S3ServiceBuilder::new(s3s_fs::FileSystem::new(storage.path()).unwrap());
    builder.set_auth(SimpleAuth::from_single("AKEXAMPLES3S", "SKEXAMPLES3S"));
    let service = builder.build().into_shared();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut server = JoinSet::new();
    server.spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let service = service.clone();
            connections.spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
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
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(path, data).await.unwrap();
    }

    transfer(local(input.path()), source.clone()).await;
    source
        .write_with("nested/text.txt", files[1].1.clone())
        .user_metadata(HashMap::from([("owner".into(), "integration".into())]))
        .await
        .unwrap();
    transfer(source.clone(), destination.clone()).await;
    transfer(destination.clone(), local(output.path())).await;
    for (path, expected) in &files {
        assert_eq!(
            tokio::fs::read(output.path().join(path)).await.unwrap(),
            *expected
        );
    }
    let metadata = destination.stat("nested/text.txt").await.unwrap();
    assert_eq!(
        metadata.user_metadata().unwrap().get("owner"),
        Some("integration")
    );

    server.shutdown().await;
}

#[tokio::test]
async fn transfers_over_http1_wan_transport() {
    opendal::install_default();
    let storage = tempfile::tempdir().unwrap();
    for bucket in ["source", "destination"] {
        tokio::fs::create_dir(storage.path().join(bucket))
            .await
            .unwrap();
    }
    let mut builder = S3ServiceBuilder::new(s3s_fs::FileSystem::new(storage.path()).unwrap());
    builder.set_auth(SimpleAuth::from_single("AKEXAMPLES3S", "SKEXAMPLES3S"));
    let service = builder.build().into_shared();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut server = JoinSet::new();
    server.spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let service = service.clone();
            connections.spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    });

    let transport_config = HttpTransportConfig::default();
    let source = with_http_transport(bucket(&endpoint, "source", "wan/"), &transport_config)
        .expect("attach HTTP/1.1 transport to source");
    let custom_client = transport_config
        .build_client()
        .expect("build custom HTTP/1.1 client");
    let destination = with_reqwest_client(bucket(&endpoint, "destination", "wan/"), custom_client);

    let input = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let files = [
        ("empty.bin", Vec::new()),
        ("nested/small.txt", b"http1 transport payload".to_vec()),
        (
            "nested/large.bin",
            (0..6 * 1024 * 1024 + 7).map(|i| (i % 251) as u8).collect(),
        ),
    ];
    for (path, data) in &files {
        let path = input.path().join(path);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(path, data).await.unwrap();
    }

    transfer(local(input.path()), source.clone()).await;
    transfer(source.clone(), destination.clone()).await;
    transfer(destination.clone(), local(output.path())).await;
    for (path, expected) in &files {
        assert_eq!(
            tokio::fs::read(output.path().join(path)).await.unwrap(),
            *expected
        );
    }

    server.shutdown().await;
}
