use std::path::Path;

use opendal::{Operator, services::Fs};
use storage_transfer_lib::{
    Error, ExistingLookup, ExistingPolicy, ListingConfig, TransferConfig, TransferEngine,
};

fn local(root: &Path) -> Operator {
    Operator::new(Fs::default().root(root.to_str().unwrap())).unwrap()
}

#[tokio::test]
async fn recursively_copies_local_folders_and_reports_absolute_paths() {
    let directory = tempfile::tempdir().unwrap();
    let source = local(&directory.path().join("input"));
    let destination = local(&directory.path().join("output"));
    let files = [
        ("empty", Vec::new()),
        ("nested/深い/file with spaces", b"hello".to_vec()),
        ("large.bin", vec![0x5a; 8 * 1024 * 1024 + 13]),
    ];
    for (path, data) in &files {
        source.write(path, data.clone()).await.unwrap();
    }
    source.create_dir("empty-directory/").await.unwrap();
    let report = directory.path().join("report.jsonl");
    let mut engine = TransferEngine::new(
        source.clone(),
        destination.clone(),
        TransferConfig::default(),
    )
    .unwrap()
    .with_report(&report);
    engine.run().await.unwrap();
    for (path, data) in &files {
        assert_eq!(
            tokio::fs::read(directory.path().join("output").join(path))
                .await
                .unwrap(),
            *data
        );
    }
    // Only files are transferred; no directory markers are created.
    assert!(!destination.exists("empty-directory/").await.unwrap());
    let records: Vec<serde_json::Value> = tokio::fs::read_to_string(report)
        .await
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 4);
    for record in &records[..3] {
        let path = record["path"].as_str().unwrap();
        assert_eq!(
            record["source_path"],
            format!("{}{path}", source.info().root())
        );
        assert_eq!(
            record["destination_path"],
            format!("{}{path}", destination.info().root())
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_transfer_skips_symlinks_and_hardlinks_by_default() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    let source = local(&input);
    let output = directory.path().join("output");
    let destination = local(&output);
    source.write("regular.txt", "keep").await.unwrap();
    source.write("nested/keep.txt", "nested").await.unwrap();
    source.write("checkpoints/shard", "weights").await.unwrap();

    symlink("regular.txt", input.join("file-link")).unwrap();
    symlink("nested", input.join("directory-link")).unwrap();
    symlink("missing", input.join("dangling")).unwrap();
    tokio::fs::hard_link(input.join("checkpoints/shard"), input.join("hard-link"))
        .await
        .unwrap();
    let outside = directory.path().join("outside");
    tokio::fs::write(&outside, "external").await.unwrap();
    symlink(&outside, input.join("external")).unwrap();

    let mut engine = TransferEngine::new(source, destination, TransferConfig::default()).unwrap();
    assert_eq!(engine.run().await.unwrap().copied_objects, 2);
    assert_eq!(
        tokio::fs::read(output.join("regular.txt")).await.unwrap(),
        b"keep"
    );
    assert_eq!(
        tokio::fs::read(output.join("nested/keep.txt"))
            .await
            .unwrap(),
        b"nested"
    );
    for skipped in [
        "checkpoints/shard",
        "hard-link",
        "file-link",
        "directory-link/keep.txt",
        "dangling",
        "external",
    ] {
        assert!(
            !output.join(skipped).exists(),
            "{skipped} should be skipped"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_transfer_follows_links_within_its_root_when_skip_links_disabled() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    let source = local(&input);
    let output = directory.path().join("output");
    let destination = local(&output);
    source.write("checkpoints/shard", "weights").await.unwrap();

    symlink("checkpoints/shard", input.join("file-link")).unwrap();
    symlink("checkpoints", input.join("directory-link")).unwrap();
    tokio::fs::hard_link(input.join("checkpoints/shard"), input.join("hard-link"))
        .await
        .unwrap();
    let outside = directory.path().join("outside");
    tokio::fs::write(&outside, "external").await.unwrap();
    symlink(&outside, input.join("external")).unwrap();

    let config = TransferConfig {
        listing: ListingConfig {
            skip_links: false,
            ..ListingConfig::default()
        },
        ..TransferConfig::default()
    };
    let mut engine = TransferEngine::new(source, destination, config).unwrap();
    assert_eq!(engine.run().await.unwrap().copied_objects, 4);
    for path in [
        "checkpoints/shard",
        "file-link",
        "directory-link/shard",
        "hard-link",
    ] {
        assert_eq!(
            tokio::fs::read(output.join(path)).await.unwrap(),
            b"weights"
        );
    }
}

#[tokio::test]
async fn local_collisions_are_create_only_for_empty_and_nonempty_files() {
    for size in [0, 17] {
        let source_dir = tempfile::tempdir().unwrap();
        let destination_dir = tempfile::tempdir().unwrap();
        let source = local(source_dir.path());
        let destination = local(destination_dir.path());
        source.write("file", vec![0x5a; size]).await.unwrap();
        destination.write("file", "original").await.unwrap();
        let mut engine =
            TransferEngine::new(source, destination.clone(), TransferConfig::default()).unwrap();
        assert_eq!(engine.run().await.unwrap().copied_objects, 0);
        assert_eq!(
            destination.read("file").await.unwrap().to_bytes().as_ref(),
            b"original"
        );
    }
}

#[tokio::test]
async fn resume_skips_existing_files_without_etags() {
    let directory = tempfile::tempdir().unwrap();
    let source = local(&directory.path().join("input"));
    let destination = local(&directory.path().join("output"));
    source.write("exists", "source").await.unwrap();
    source.write("missing", "new").await.unwrap();
    destination.write("exists", "original").await.unwrap();
    let report = directory.path().join("resume.jsonl");
    let config = TransferConfig {
        existing_policy: ExistingPolicy::Verify(ExistingLookup::Stat),
        ..TransferConfig::default()
    };
    let mut engine = TransferEngine::new(source, destination.clone(), config)
        .unwrap()
        .with_report(&report);
    let progress = engine.run().await.unwrap();
    assert_eq!(progress.copied_objects, 1);
    assert_eq!(progress.copied_bytes, 3);
    assert_eq!(
        destination.read("exists").await.unwrap().to_vec(),
        b"original"
    );
    assert_eq!(destination.read("missing").await.unwrap().to_vec(), b"new");
    let records = tokio::fs::read_to_string(report).await.unwrap();
    assert!(records.contains("\"status\":\"skipped_existing\""));
}

#[cfg(unix)]
#[tokio::test]
async fn tolerates_and_reports_dangling_links_only_when_enabled() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    let source = local(&input);
    let destination = local(&directory.path().join("output"));
    symlink("missing", input.join("dangling")).unwrap();
    let mut config = TransferConfig {
        listing: ListingConfig {
            skip_links: false,
            ..ListingConfig::default()
        },
        ..TransferConfig::default()
    };
    let mut engine = TransferEngine::new(source.clone(), destination.clone(), config).unwrap();
    assert!(matches!(
        engine.run().await,
        Err(Error::Storage(error)) if error.kind() == opendal::ErrorKind::NotFound
    ));
    source.write("good", "checkpoint").await.unwrap();

    let report = directory.path().join("report.jsonl");
    config.tolerate_errors = true;
    let mut engine = TransferEngine::new(source, destination.clone(), config)
        .unwrap()
        .with_report(&report);
    let progress = engine.run().await.unwrap();
    assert_eq!(progress.copied_objects, 1);
    assert_eq!(
        destination.read("good").await.unwrap().to_bytes().as_ref(),
        b"checkpoint"
    );
    let records: Vec<serde_json::Value> = tokio::fs::read_to_string(report)
        .await
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(records.iter().any(|record| {
        record["type"] == "entry_error"
            && record["path"] == "dangling"
            && record["error"]
                .as_str()
                .is_some_and(|error| error.contains("NotFound"))
    }));
    assert_eq!(records.last().unwrap()["type"], "finished");
    assert_eq!(records.last().unwrap()["progress"]["copied_objects"], 1);
    assert!(records.last().unwrap()["error"].is_null());
}

#[tokio::test]
async fn copies_memory_objects_to_a_directory() {
    let source = Operator::new(opendal::services::Memory::default()).unwrap();
    source.write("nested/file", "payload").await.unwrap();
    let destination = tempfile::tempdir().unwrap();
    let mut engine =
        TransferEngine::new(source, local(destination.path()), TransferConfig::default()).unwrap();
    engine.run().await.unwrap();
    assert_eq!(
        tokio::fs::read(destination.path().join("nested/file"))
            .await
            .unwrap(),
        b"payload"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn tolerates_unix_socket_entries_when_error_tolerance_is_enabled() {
    use std::os::unix::net::UnixListener;

    let source = tempfile::tempdir().unwrap();
    let strict_dest = tempfile::tempdir().unwrap();
    let tolerant_dest = tempfile::tempdir().unwrap();
    let report_dir = tempfile::tempdir().unwrap();
    let report_path = report_dir.path().join("report.jsonl");
    tokio::fs::write(source.path().join("regular.txt"), b"ok")
        .await
        .unwrap();
    let socket_path = source.path().join("daemon.ipc");
    let _listener = UnixListener::bind(&socket_path).unwrap();

    // Default (tolerate_errors = false) still fails with UnsupportedEntry.
    let mut strict = TransferEngine::new(
        local(source.path()),
        local(strict_dest.path()),
        TransferConfig::default(),
    )
    .unwrap();
    let err = strict.run().await.unwrap_err();
    assert!(
        matches!(err, storage_transfer_lib::Error::UnsupportedEntry(ref p) if p == "daemon.ipc"),
        "expected UnsupportedEntry for daemon.ipc, got {err:?}"
    );

    // With tolerate_errors = true, the socket is skipped and recorded in the report.
    let mut tolerant = TransferEngine::new(
        local(source.path()),
        local(tolerant_dest.path()),
        TransferConfig {
            tolerate_errors: true,
            ..TransferConfig::default()
        },
    )
    .unwrap()
    .with_report(&report_path);
    tolerant.run().await.unwrap();

    assert_eq!(
        tokio::fs::read(tolerant_dest.path().join("regular.txt"))
            .await
            .unwrap(),
        b"ok"
    );
    assert!(!tolerant_dest.path().join("daemon.ipc").exists());
    let report_body = tokio::fs::read_to_string(&report_path).await.unwrap();
    assert!(
        report_body.contains("daemon.ipc") && report_body.contains("unknown entry type"),
        "expected socket error in report, got: {report_body}"
    );
}
