use std::path::Path;

use opendal::{Operator, services::Fs};
use storage_transfer_lib::{TransferConfig, TransferEngine};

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
    .unwrap();
    engine.run_with_report(&report).await.unwrap();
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
async fn local_transfer_skips_symlinks_and_copies_regular_files() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    let source = local(&input);
    let destination = local(&directory.path().join("output"));
    source.write("checkpoints/shard", "weights").await.unwrap();
    source.write("wandb/summary.json", "{}").await.unwrap();

    // A readable file target outside the source must not be copied either.
    let outside = directory.path().join("outside");
    tokio::fs::write(&outside, "outside the source")
        .await
        .unwrap();
    symlink(&outside, input.join("file-link")).unwrap();
    symlink("checkpoints", input.join("directory-link")).unwrap();
    symlink("..", input.join("checkpoints/cycle")).unwrap();
    symlink("missing", input.join("wandb/dangling")).unwrap();
    // Deterministically fail a following stat, even for a privileged test user.
    symlink(&outside, input.join("wandb/file-as-directory")).unwrap();
    symlink(
        "file-as-directory/debug-core.log",
        input.join("wandb/debug-core.log"),
    )
    .unwrap();

    let mut engine =
        TransferEngine::new(source, destination.clone(), TransferConfig::default()).unwrap();
    let progress = engine.run().await.unwrap();
    assert_eq!(progress.listed_objects, 2);
    assert_eq!(progress.copied_objects, 2);
    assert_eq!(
        destination
            .read("checkpoints/shard")
            .await
            .unwrap()
            .to_bytes(),
        "weights"
    );
    assert_eq!(
        destination
            .read("wandb/summary.json")
            .await
            .unwrap()
            .to_bytes(),
        "{}"
    );
    for path in [
        "file-link",
        "directory-link/",
        "checkpoints/cycle/",
        "wandb/dangling",
        "wandb/file-as-directory",
        "wandb/debug-core.log",
    ] {
        assert!(
            !destination.exists(path).await.unwrap(),
            "unexpected copy of {path}"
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
        assert!(engine.run().await.is_err());
        assert_eq!(
            destination.read("file").await.unwrap().to_bytes().as_ref(),
            b"original"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_transfer_rejects_unknown_non_symlink_entries() {
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("input");
    let source = local(&input);
    let destination = local(&directory.path().join("output"));
    let _socket = std::os::unix::net::UnixListener::bind(input.join("socket")).unwrap();
    let mut engine = TransferEngine::new(source, destination, TransferConfig::default()).unwrap();
    assert!(matches!(
        engine.run().await,
        Err(storage_transfer_lib::Error::UnsupportedEntry(path)) if path == "socket"
    ));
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
