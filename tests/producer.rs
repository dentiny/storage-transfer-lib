mod common;
#[path = "common/directory.rs"]
mod directory;

use common::TestBucket;
use directory::DirectoryBucket;
use storage_transfer_lib::{BucketProducer, TransferLimits};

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
async fn lists_directories_in_parallel_with_pagination_and_backpressure() {
    let limits = TransferLimits {
        max_queued_objects: 1,
        read_http_concurrency: 2,
        write_http_concurrency: 2,
        list_concurrency: 2,
        ..TransferLimits::default()
    };
    let (producer, mut queue) = BucketProducer::new(DirectoryBucket::source(true), limits);
    let (result, mut paths) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(producer.run(), async {
            let mut paths = Vec::new();
            while let Some(task) = queue.recv().await {
                paths.push(task.path);
            }
            paths
        })
    })
    .await
    .expect("parallel directory listing deadlocked");
    result.unwrap();
    paths.sort();
    assert_eq!(paths, ["a/deep/file", "a/one", "a/two", "b/one", "b/two"]);
}

#[tokio::test]
async fn lists_s3_objects_without_a_delimiter_when_enabled() {
    let limits = TransferLimits {
        max_queued_objects: 1,
        read_http_concurrency: 2,
        write_http_concurrency: 2,
        ..TransferLimits::default()
    };
    let (producer, mut queue) = BucketProducer::with_mode(
        DirectoryBucket::flat_source(),
        limits,
        storage_transfer_lib::ListingMode::Flat,
    );
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(producer.run(), async {
            for path in ["a/deep/file", "a/one", "a/two", "b/one", "b/two"] {
                let task = queue.recv().await.unwrap();
                assert_eq!(task.path, path);
                assert_eq!(task.metadata.content_length(), 1);
            }
            assert!(queue.recv().await.is_none());
        })
    })
    .await
    .expect("flat listing deadlocked");
    result.unwrap();
}

#[tokio::test]
async fn prefers_newly_discovered_directories() {
    let limits = TransferLimits {
        max_queued_objects: 1,
        read_http_concurrency: 2,
        write_http_concurrency: 2,
        list_concurrency: 1,
        ..TransferLimits::default()
    };
    let (producer, mut queue) = BucketProducer::new(DirectoryBucket::source(false), limits);
    let (result, paths) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(producer.run(), async {
            let mut paths = Vec::new();
            while let Some(task) = queue.recv().await {
                paths.push(task.path);
            }
            paths
        })
    })
    .await
    .expect("directory listing deadlocked");
    result.unwrap();
    assert_eq!(paths, ["b/one", "b/two", "a/one", "a/two", "a/deep/file"]);
}
