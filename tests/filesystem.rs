use std::path::Path;
use std::time::{Duration, SystemTime};

use opendal::{Operator, services::Fs};
use storage_transfer_lib::{
    CancellationToken, Error, ObjectTask, TransferConfig, TransferEngine, TransferLimits,
    TransferProgress, copy_object,
};

fn local(root: &Path) -> Operator {
    Operator::new(Fs::default().root(root.to_str().unwrap())).unwrap()
}

fn config() -> TransferConfig {
    TransferConfig {
        limits: TransferLimits::new(1, 1).unwrap(),
        ..TransferConfig::default()
    }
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
    let mut engine = TransferEngine::new(source.clone(), destination.clone(), config()).unwrap();
    let progress = engine.subscribe();
    let summary = engine
        .run_with_report(&CancellationToken::new(), &report)
        .await
        .unwrap();
    assert_eq!(
        summary,
        TransferProgress {
            listed_objects: 3,
            copied_objects: 3,
            copied_bytes: files.iter().map(|(_, data)| data.len() as u64).sum(),
        }
    );
    assert_eq!(*progress.borrow(), summary);
    for (path, data) in &files {
        assert_eq!(
            destination.read(path).await.unwrap().to_bytes().as_ref(),
            data
        );
    }
    // Only files are transferred; no directory markers are created.
    assert!(!destination.exists("empty-directory/").await.unwrap());
    let records: Vec<serde_json::Value> = std::fs::read_to_string(report)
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
        assert!(Path::new(record["destination_path"].as_str().unwrap()).is_absolute());
        assert_eq!(record["status"], "copied");
    }
}

#[tokio::test]
async fn preserves_trailing_spaces_in_directory_names() {
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    std::fs::create_dir(source.path().join("folder ")).unwrap();
    std::fs::write(source.path().join("folder /data.txt"), b"payload").unwrap();
    let mut engine =
        TransferEngine::new(local(source.path()), local(destination.path()), config()).unwrap();
    assert_eq!(
        engine
            .run(&CancellationToken::new())
            .await
            .unwrap()
            .copied_objects,
        1
    );
    assert_eq!(
        std::fs::read(destination.path().join("folder /data.txt")).unwrap(),
        b"payload"
    );
}

#[tokio::test]
async fn rejects_paths_that_opendal_cannot_preserve() {
    for path in [" file", "file ", " folder/data.txt"] {
        let source = tempfile::tempdir().unwrap();
        let destination = tempfile::tempdir().unwrap();
        let file = source.path().join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, b"payload").unwrap();
        let mut engine =
            TransferEngine::new(local(source.path()), local(destination.path()), config()).unwrap();
        assert!(matches!(
            engine.run(&CancellationToken::new()).await,
            Err(Error::Unsupported(_))
        ));
        assert_eq!(std::fs::read_dir(destination.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn local_collisions_are_create_only_including_empty_files() {
    for size in [0, 17, 8 * 1024 * 1024 + 13] {
        let source_dir = tempfile::tempdir().unwrap();
        let destination_dir = tempfile::tempdir().unwrap();
        let source = local(source_dir.path());
        let destination = local(destination_dir.path());
        source.write("file", vec![0x5a; size]).await.unwrap();
        destination.write("file", "original").await.unwrap();
        let mut engine = TransferEngine::new(source, destination.clone(), config()).unwrap();
        let progress = engine.subscribe();
        assert!(engine.run(&CancellationToken::new()).await.is_err());
        assert_eq!(progress.borrow().copied_objects, 0);
        assert_eq!(
            destination.read("file").await.unwrap().to_bytes().as_ref(),
            b"original"
        );
    }
}

#[tokio::test]
async fn rejects_local_roots_that_overlap() {
    let directory = tempfile::tempdir().unwrap();
    let root = local(directory.path());
    let child = local(&directory.path().join("child"));
    for (source, destination) in [
        (root.clone(), root.clone()),
        (root.clone(), child.clone()),
        (child, root),
    ] {
        assert!(matches!(
            TransferEngine::new(source, destination, config()),
            Err(Error::Unsupported(_))
        ));
    }
}

#[tokio::test]
async fn detects_local_source_changes_since_listing() {
    for change_size in [false, true] {
        let source_dir = tempfile::tempdir().unwrap();
        let destination_dir = tempfile::tempdir().unwrap();
        let source = local(source_dir.path());
        let destination = local(destination_dir.path());
        source.write("file", "original").await.unwrap();
        let task = ObjectTask {
            path: "file".into(),
            metadata: source.stat("file").await.unwrap(),
        };
        if change_size {
            source.write("file", "different size").await.unwrap();
        } else {
            // Deterministic same-size modification without timing assumptions.
            std::fs::File::options()
                .write(true)
                .open(source_dir.path().join("file"))
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(10))
                .unwrap();
        }
        assert!(
            matches!(copy_object(&source, &destination, &task, &config(), &CancellationToken::new()).await,
            Err(Error::SourceChanged(path)) if path == "file")
        );
        assert!(!destination.exists("file").await.unwrap());
    }
}

#[tokio::test]
async fn empty_folders_and_cancelled_transfers_copy_no_files() {
    let source_dir = tempfile::tempdir().unwrap();
    let destination_dir = tempfile::tempdir().unwrap();
    let source = local(source_dir.path());
    let destination = local(destination_dir.path());
    let mut engine = TransferEngine::new(source.clone(), destination.clone(), config()).unwrap();
    assert_eq!(
        engine.run(&CancellationToken::new()).await.unwrap(),
        TransferProgress::default()
    );
    source.write("file", "data").await.unwrap();
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    assert!(matches!(
        engine.run(&cancellation).await,
        Err(Error::Cancelled)
    ));
    assert!(!destination.exists("file").await.unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_symlink_files_even_when_timestamps_match() {
    let source_dir = tempfile::tempdir().unwrap();
    let destination_dir = tempfile::tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(outside.path(), b"outside source root").unwrap();
    let link = source_dir.path().join("link");
    std::os::unix::fs::symlink(outside.path(), &link).unwrap();
    outside
        .as_file()
        .set_modified(std::fs::symlink_metadata(link).unwrap().modified().unwrap())
        .unwrap();
    let source = local(source_dir.path());
    let destination = local(destination_dir.path());
    let task = ObjectTask {
        path: "link".into(),
        metadata: source.stat("link").await.unwrap(),
    };
    assert!(
        matches!(copy_object(&source, &destination, &task, &config(), &CancellationToken::new()).await,
        Err(Error::UnsupportedEntry(path)) if path == "link")
    );
    let mut engine = TransferEngine::new(source, destination, config()).unwrap();
    assert!(matches!(engine.run(&CancellationToken::new()).await,
        Err(Error::UnsupportedEntry(path)) if path == "link"));
    assert!(!destination_dir.path().join("link").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_directory_and_dangling_symlinks_during_listing() {
    let outside = tempfile::tempdir().unwrap();
    for target in [outside.path().to_owned(), outside.path().join("missing")] {
        let source = tempfile::tempdir().unwrap();
        let destination = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(target, source.path().join("link")).unwrap();
        let mut engine =
            TransferEngine::new(local(source.path()), local(destination.path()), config()).unwrap();
        assert!(matches!(engine.run(&CancellationToken::new()).await,
            Err(Error::UnsupportedEntry(path)) if path == "link"));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn copy_object_rejects_symlinked_parent_directories_at_either_endpoint() {
    for source_link in [false, true] {
        let source_dir = tempfile::tempdir().unwrap();
        let destination_dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let root = if source_link {
            source_dir.path()
        } else {
            destination_dir.path()
        };
        std::os::unix::fs::symlink(outside.path(), root.join("nested")).unwrap();
        let source = local(source_dir.path());
        let destination = local(destination_dir.path());
        source.write("nested/file", "payload").await.unwrap();
        let task = ObjectTask {
            path: "nested/file".into(),
            metadata: source.stat("nested/file").await.unwrap(),
        };
        assert!(
            matches!(copy_object(&source, &destination, &task, &config(), &CancellationToken::new()).await,
            Err(Error::UnsupportedEntry(path)) if path == "nested/file")
        );
        assert!(!destination_dir.path().join("nested/file").exists());
    }
}
