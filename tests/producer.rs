mod common;
#[path = "common/directory.rs"]
mod directory;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use common::TestBucket;
use directory::DirectoryBucket;
use storage_transfer_lib::{Error, TransferLimits};
use tokio::sync::Semaphore;

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("listing did not reach the expected state");
}

#[tokio::test]
async fn lists_all_pages_with_queue_backpressure() {
    for total in [0, 12, 10_000] {
        let bucket = TestBucket::new(total);
        let (producer, mut queue) = bucket.producer(2);
        let run = tokio::spawn(producer.run());

        if total > 0 {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while queue.len() < 2 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("producer did not fill its bounded queue");
            // One additional page can be fetched before the next file waits
            // for queue space; listing must then stop advancing.
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(queue.len(), 2);
            assert_eq!(bucket.request_count(), 2);
        }
        let (result, ()) = tokio::join!(run, async {
            for index in 0..total {
                let task = queue.recv().await.unwrap();
                assert_eq!(task.path, TestBucket::key(index));
                assert_eq!(task.metadata.etag(), Some(format!("etag-{index}").as_str()));
                assert!(task.metadata.is_file());
                assert_eq!(task.metadata.content_length(), index as u64);
            }
            assert!(queue.recv().await.is_none());
        });
        result.unwrap().unwrap();
        assert_eq!(bucket.request_count(), total.div_ceil(2).max(1));
    }
}

#[tokio::test]
async fn lists_sibling_directories_concurrently_with_independent_limits() {
    let keys = ["a/file", "b/file", "c/file", "d/file"];
    for (directory_limit, http_limit) in [(1, 4), (2, 4), (4, 2)] {
        let expected = directory_limit.min(http_limit);
        let gate = Arc::new(Semaphore::new(0));
        let bucket = DirectoryBucket::new(&keys).gated(gate.clone());
        // A one-file queue must not reduce directory-request concurrency to one.
        let limits = TransferLimits::new(1, http_limit)
            .unwrap()
            .with_list_concurrency(directory_limit)
            .unwrap();
        let (producer, mut queue) = bucket.producer(limits);
        let run = tokio::spawn(producer.run());
        wait_until(|| {
            bucket
                .requests()
                .iter()
                .filter(|(prefix, _)| prefix != "scope/")
                .count()
                == expected
        })
        .await;
        assert_eq!(bucket.active(), expected);
        gate.add_permits(32);
        let paths = tokio::time::timeout(Duration::from_secs(2), async {
            let mut paths = BTreeSet::new();
            while let Some(task) = queue.recv().await {
                assert!(paths.insert(task.path), "duplicate file");
            }
            paths
        })
        .await
        .unwrap();
        run.await.unwrap().unwrap();
        assert_eq!(paths, keys.map(str::to_owned).into_iter().collect());
        assert_eq!(bucket.peak(), expected);
        assert_eq!(bucket.active(), 0);
    }
}

#[tokio::test]
async fn paginates_each_directory_and_drains_nested_discovery_under_backpressure() {
    let mut keys = vec!["".to_owned(), "empty/".to_owned()];
    for directory in 0..32 {
        for name in ["file", "another", "nested/深い/file with spaces"] {
            keys.push(format!("dir-{directory}/{name}"));
        }
    }
    let expected: BTreeSet<_> = keys
        .iter()
        .filter(|key| !key.ends_with('/') && !key.is_empty())
        .cloned()
        .collect();
    for concurrency in [1, 2] {
        let bucket = DirectoryBucket::new(&keys.iter().map(String::as_str).collect::<Vec<_>>());
        let limits = TransferLimits::new(1, 2)
            .unwrap()
            .with_list_concurrency(concurrency)
            .unwrap();
        let (producer, mut queue) = bucket.producer(limits);
        let run = tokio::spawn(producer.run());
        let paths = tokio::time::timeout(Duration::from_secs(5), async {
            let mut paths = BTreeSet::new();
            while let Some(task) = queue.recv().await {
                assert_eq!(task.metadata.etag(), Some("listed-etag"));
                assert!(task.metadata.is_file());
                assert!(paths.insert(task.path), "duplicate file");
                tokio::task::yield_now().await;
            }
            paths
        })
        .await
        .expect("directory discovery deadlocked behind the file queue");
        run.await.unwrap().unwrap();
        assert_eq!(paths, expected);
        let mut pages: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (prefix, start) in bucket.requests() {
            pages.entry(prefix).or_default().push(start);
        }
        assert!(pages.contains_key("scope/empty/"));
        assert!(pages["scope/"].len() > 1);
        for starts in pages.values() {
            assert_eq!(*starts, (0..starts.len()).collect::<Vec<_>>());
        }
    }
}

#[tokio::test]
async fn errors_and_cancellation_stop_outstanding_directory_tasks() {
    for panic in [false, true] {
        let bucket = DirectoryBucket::new(&["a/file", "b/file", "c/file"])
            .gated(Arc::new(Semaphore::new(0)))
            .fail_on("b/", panic);
        let limits = TransferLimits::new(1, 2)
            .unwrap()
            .with_list_concurrency(2)
            .unwrap();
        let (producer, mut queue) = bucket.producer(limits);
        let result = tokio::time::timeout(Duration::from_secs(2), producer.run())
            .await
            .unwrap();
        if panic {
            assert!(matches!(result, Err(Error::Task(error)) if error.is_panic()));
        } else {
            assert!(
                matches!(result, Err(Error::Storage(error)) if error.kind() == opendal::ErrorKind::PermissionDenied)
            );
        }
        wait_until(|| bucket.active() == 0).await;
        assert!(queue.recv().await.is_none());
    }
    for drop_receiver in [true, false] {
        let bucket = DirectoryBucket::new(&["a/file", "b/file", "c/file"])
            .gated(Arc::new(Semaphore::new(0)));
        let limits = TransferLimits::new(1, 2)
            .unwrap()
            .with_list_concurrency(2)
            .unwrap();
        let (producer, queue) = bucket.producer(limits);
        let run = tokio::spawn(producer.run());
        wait_until(|| bucket.active() == 2).await;
        if drop_receiver {
            drop(queue);
            assert!(matches!(run.await.unwrap(), Err(Error::ConsumerClosed)));
        } else {
            run.abort();
            assert!(run.await.unwrap_err().is_cancelled());
        }
        wait_until(|| bucket.active() == 0).await;
    }
}

#[test]
fn validates_directory_concurrency_without_changing_existing_constructor_arguments() {
    let limits = TransferLimits::new(1, 2).unwrap();
    assert_eq!(limits.list_concurrency(), 128);
    assert_eq!(
        limits.with_list_concurrency(3).unwrap().list_concurrency(),
        3
    );
    for concurrency in [0, usize::MAX] {
        assert!(matches!(
            limits.with_list_concurrency(concurrency),
            Err(Error::InvalidLimit {
                field: "list_concurrency",
                ..
            })
        ));
    }
}

#[tokio::test]
async fn rejects_parent_directory_entries_before_dispatch() {
    let bucket = DirectoryBucket::new(&["../outside"]);
    let (producer, _queue) = bucket.producer(TransferLimits::new(1, 2).unwrap());
    let result = tokio::time::timeout(Duration::from_secs(2), producer.run())
        .await
        .unwrap();
    assert!(matches!(result, Err(Error::UnsupportedEntry(path)) if path == "../"));
    assert_eq!(bucket.requests().len(), 1);
}
