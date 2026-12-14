#[path = "common/bucket.rs"]
mod common;

use std::time::Duration;

use common::{BUFFER_SIZE, Fault, TestBucket};
use more_asserts::{assert_gt, assert_lt};
use opendal::MetadataBuilder;
use storage_transfer_lib::{
    Error, ObjectTask, ReadConfig, RetryConfig, TimeoutConfig, TransferConfig, TransferLimits,
    TransferProgress, copy_object,
};

fn limits(max_queued_objects: usize, http_concurrency: usize) -> TransferLimits {
    TransferLimits {
        max_queued_objects,
        read_http_concurrency: http_concurrency,
        write_http_concurrency: http_concurrency,
        ..TransferLimits::default()
    }
}

#[tokio::test(start_paused = true)]
async fn multipart_timeout_reports_write_phase_and_aborts_upload() {
    let size = 2 * BUFFER_SIZE + 1;
    let task = ObjectTask {
        path: "objects/0".to_owned(),
        metadata: MetadataBuilder::file(size as u64).build(),
    };
    let config = TransferConfig {
        timeout: TimeoutConfig {
            io: Duration::from_secs(5),
            ..TimeoutConfig::default()
        },
        retry: RetryConfig {
            max_retries: 1,
            delay: Duration::from_millis(1),
            ..RetryConfig::default()
        },
        ..TransferConfig::default()
    };

    let bucket = TestBucket::new(&[size], Fault::SlowWrite);
    let (source, destination) = bucket.operators();
    let error = copy_object(&source, &destination, &task, &config)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("timeout"), "{error}");
    assert!(
        error.contains("transfer_phase: write_destination"),
        "{error}"
    );
    bucket.assert_failures(0, 0, 1);
}

#[tokio::test]
async fn copies_an_explicit_manifest_without_listing_the_source() {
    let sizes = [17, BUFFER_SIZE + 1];
    let bucket = TestBucket::new(&sizes, Fault::None);
    let mut engine = bucket.engine(limits(1, 1));
    let tasks = sizes.into_iter().enumerate().map(|(i, size)| ObjectTask {
        path: format!("objects/{i}"),
        metadata: MetadataBuilder::file(size as u64).build(),
    });
    let progress = engine.run_tasks(tasks.collect()).await.unwrap();
    assert_eq!(progress.listed_objects, 2);
    assert_eq!(progress.copied_objects, 2);
    assert_eq!(
        progress.copied_bytes,
        sizes.into_iter().sum::<usize>() as u64
    );
    bucket.assert_no_list_requests();
    bucket.assert_completed(1);
}

#[tokio::test]
async fn reports_failed_and_copied_manifest_objects_without_listing() {
    let bucket = TestBucket::new(&[17, 18], Fault::Copy);
    let directory = tempfile::tempdir().unwrap();
    let report = directory.path().join("report.jsonl");
    let mut engine = bucket
        .engine_with_config(TransferConfig {
            limits: limits(1, 1),
            tolerate_errors: true,
            ..TransferConfig::default()
        })
        .with_report(&report);
    let tasks = [17, 18]
        .into_iter()
        .enumerate()
        .map(|(index, size)| ObjectTask {
            path: format!("objects/{index}"),
            metadata: MetadataBuilder::file(size).build(),
        })
        .collect();
    assert_eq!(engine.run_tasks(tasks).await.unwrap().copied_bytes, 18);
    let content = tokio::fs::read_to_string(report).await.unwrap();
    let records: Vec<serde_json::Value> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        records
            .iter()
            .any(|record| record["path"] == "objects/0" && record["status"] == "failed")
    );
    assert!(
        records
            .iter()
            .any(|record| record["path"] == "objects/1" && record["status"] == "copied")
    );
    assert_eq!(records.last().unwrap()["type"], "finished");
    bucket.assert_no_list_requests();
}

#[tokio::test]
async fn rejects_out_of_scope_manifest_paths() {
    let bucket = TestBucket::new(&[17], Fault::None);
    let mut engine = bucket.engine(limits(1, 1));
    let progress = engine.subscribe();
    let result = engine
        .run_tasks(vec![ObjectTask {
            path: "../objects/0".to_owned(),
            metadata: MetadataBuilder::file(17).build(),
        }])
        .await;
    assert!(matches!(result, Err(Error::UnsupportedEntry(_))));
    assert_eq!(progress.borrow().copied_objects, 0);
    bucket.assert_no_list_requests();
}

#[tokio::test]
async fn reads_ahead_of_a_slow_writer_with_bounded_buffers() {
    let config = TransferConfig {
        limits: limits(1, 3),
        chunk_size: 5 * 1024 * 1024,
        read: ReadConfig {
            concurrency: 2,
            prefetch: 2,
        },
        ..TransferConfig::default()
    };
    let bucket = TestBucket::new(&[10 * BUFFER_SIZE + 13], Fault::SlowWrite)
        .with_chunk_size(config.chunk_size);
    let mut engine = bucket.engine_with_config(config);
    let progress = engine.subscribe();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let run = engine.run();
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => panic!("finished before the blocked write: {result:?}"),
            _ = bucket.write_started.notified() => {}
        }
        // Let background reads finish while the destination stays blocked.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        let snapshot = *progress.borrow();
        assert_gt!(snapshot.read_bytes, 0);
        assert_lt!(snapshot.read_bytes, (10 * BUFFER_SIZE + 13) as u64);
        assert_eq!(snapshot.copied_bytes, 0);
        bucket.assert_bounded_read_ahead(config.read.concurrency + config.read.prefetch + 2);
        bucket.resume_write.notify_one();
        run.await.unwrap();
    })
    .await
    .expect("read-ahead or writer deadlocked");
    bucket.assert_completed(3);
}

#[tokio::test]
async fn concurrent_reads_preserve_order_and_share_the_http_limit() {
    for (concurrency, prefetch) in [(4, 0), (2, 3)] {
        let bucket = TestBucket::new(&[4 * BUFFER_SIZE + 13], Fault::ConcurrentRead);
        let mut engine = bucket.engine_with_config(TransferConfig {
            limits: limits(1, 2),
            read: ReadConfig {
                concurrency,
                prefetch,
            },
            ..TransferConfig::default()
        });
        let summary = tokio::time::timeout(std::time::Duration::from_secs(10), engine.run())
            .await
            .expect("concurrent reads deadlocked")
            .unwrap();
        assert_eq!(summary.copied_objects, 1);
        bucket.assert_completed(2);
    }
}

#[tokio::test]
async fn read_ahead_with_one_http_permit_does_not_deadlock() {
    let bucket = TestBucket::new(&[4 * BUFFER_SIZE + 13], Fault::None);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        bucket.copy_with_config(
            0,
            TransferConfig {
                limits: limits(1, 1),
                read: ReadConfig {
                    concurrency: 4,
                    prefetch: 2,
                },
                ..TransferConfig::default()
            },
        ),
    )
    .await
    .expect("read-ahead deadlocked with writes")
    .unwrap();
    bucket.assert_completed(1);
}

#[tokio::test]
async fn rejects_invalid_read_options() {
    let bucket = TestBucket::new(&[17], Fault::None);
    assert!(matches!(
        bucket
            .copy_with_config(
                0,
                TransferConfig {
                    read: ReadConfig {
                        concurrency: 0,
                        ..ReadConfig::default()
                    },
                    ..TransferConfig::default()
                }
            )
            .await,
        Err(Error::InvalidLimit {
            field: "read.concurrency",
            ..
        })
    ));
    assert!(matches!(
        bucket
            .copy_with_config(
                0,
                TransferConfig {
                    read: ReadConfig {
                        concurrency: 2,
                        prefetch: usize::MAX
                    },
                    ..TransferConfig::default()
                }
            )
            .await,
        Err(Error::InvalidConfig("read.prefetch"))
    ));
}

#[tokio::test]
async fn copies_objects_in_bounded_ranges_with_one_http_permit() {
    for chunk_size in [5 * 1024 * 1024, BUFFER_SIZE] {
        for size in [0, 17, chunk_size, chunk_size + 13, 3 * chunk_size + 7] {
            let bucket = TestBucket::new(&[size], Fault::None).with_chunk_size(chunk_size);
            bucket.copy(0).await.unwrap();
            bucket.assert_completed(1);
        }
    }
}

#[tokio::test]
async fn existing_destination_is_not_overwritten() {
    for size in [17, 2 * BUFFER_SIZE + 13] {
        let bucket = TestBucket::new(&[size], Fault::ExistingDestination);
        assert!(bucket.copy(0).await.is_ok());
        bucket.assert_destination_unchanged();
        bucket.assert_source_requests(&[(0, 0)]);

        // The mock tracks one multipart upload per object. Give the engine
        // its own fixture so it starts with a fresh upload and the same collision.
        let bucket = TestBucket::new(&[size], Fault::ExistingDestination);
        let mut engine = bucket.engine_with_config(TransferConfig {
            limits: limits(1, 1),
            tolerate_errors: true,
            ..TransferConfig::default()
        });
        assert_eq!(engine.run().await.unwrap().copied_objects, 0);
        bucket.assert_destination_unchanged();
        bucket.assert_source_requests(&[(0, 0)]);
    }
}

#[tokio::test]
async fn resume_accepts_an_object_created_after_the_destination_check() {
    use storage_transfer_lib::{ExistingLookup, ExistingPolicy};

    for size in [17, BUFFER_SIZE + 13] {
        let bucket = TestBucket::new(&[size], Fault::ConcurrentDestination);
        let mut engine = bucket.engine_with_config(TransferConfig {
            limits: limits(1, 1),
            existing_policy: ExistingPolicy::Verify(ExistingLookup::Stat),
            ..TransferConfig::default()
        });
        assert_eq!(engine.run().await.unwrap().copied_objects, 0);
        bucket.assert_destination_unchanged();
    }
}

#[tokio::test]
async fn nonempty_s3_objects_use_payload_get_metadata_by_default() {
    use storage_transfer_lib::{ExistingLookup, ExistingPolicy};

    for resume in [false, true] {
        let limits = limits(2, 1);
        let bucket = TestBucket::new(&[0, 17, BUFFER_SIZE + 13], Fault::None);
        let mut engine = bucket.engine_with_config(TransferConfig {
            limits,
            existing_policy: if resume {
                ExistingPolicy::Verify(ExistingLookup::Stat)
            } else {
                ExistingPolicy::default()
            },
            ..TransferConfig::default()
        });
        let summary = engine.run().await.unwrap();
        assert_eq!(summary.copied_objects, 3);
        assert_eq!(summary.read_bytes, (BUFFER_SIZE + 30) as u64);
        bucket.assert_completed(1);
        bucket.assert_source_requests(&[(1, 0), (0, 1), (0, 2)]);
    }

    let bucket = TestBucket::new(&[17], Fault::ExistingDestination);
    let mut engine = bucket.engine_with_config(TransferConfig {
        limits: limits(2, 1),
        existing_policy: ExistingPolicy::Verify(ExistingLookup::Stat),
        ..TransferConfig::default()
    });
    assert_eq!(engine.run().await.unwrap().copied_objects, 0);
    bucket.assert_destination_unchanged();
    bucket.assert_source_requests(&[(1, 0)]);
}

#[tokio::test]
async fn default_skips_existing_without_source_stat_or_metadata_verification() {
    use storage_transfer_lib::{ExistingLookup, ExistingPolicy};

    let bucket = TestBucket::new(&[17], Fault::ExistingDestination);
    let mut engine = bucket.engine_with_config(TransferConfig {
        limits: limits(2, 1),
        existing_policy: ExistingPolicy::Skip(ExistingLookup::Stat),
        ..TransferConfig::default()
    });
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 0);
    assert_eq!(summary.copied_bytes, 0);
    bucket.assert_destination_unchanged();
    bucket.assert_source_requests(&[(0, 0)]);

    for size in [17, BUFFER_SIZE + 13] {
        let bucket = TestBucket::new(&[size], Fault::ConcurrentDestination);
        let mut engine = bucket.engine(limits(1, 1));
        assert_eq!(engine.run().await.unwrap().copied_objects, 0);
        bucket.assert_destination_unchanged();
    }
}

#[tokio::test]
async fn existing_policy_overwrite_and_list_lookup() {
    use storage_transfer_lib::{ExistingLookup, ExistingPolicy};

    let sizes = vec![17; 50];
    let config = |existing_policy| TransferConfig {
        limits: limits(8, 8),
        existing_policy,
        ..TransferConfig::default()
    };

    // Default (Skip(Stat)) uses per-object destination HEADs.
    let bucket = TestBucket::new(&sizes, Fault::ExistingDestination);
    let mut engine = bucket.engine(limits(8, 8));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 0);
    bucket.assert_destination_lookup_requests(0, 50);

    // Overwrite skips all destination checks (0 LISTs, 0 HEADs) and overwrites directly.
    let bucket = TestBucket::new(&sizes, Fault::ExistingDestination);
    let mut engine = bucket.engine_with_config(config(ExistingPolicy::Overwrite));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 50);
    bucket.assert_completed(8);
    bucket.assert_destination_lookup_requests(0, 0);

    // Skip(List) with existing objects: 1 destination ListObjectsV2, 0 destination HEADs.
    let bucket = TestBucket::new(&sizes, Fault::ExistingDestination);
    let mut engine = bucket.engine_with_config(config(ExistingPolicy::Skip(ExistingLookup::List)));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.listed_objects, 50);
    assert_eq!(summary.copied_objects, 0);
    bucket.assert_destination_unchanged();
    bucket.assert_destination_lookup_requests(1, 0);

    // Skip(List) with new objects: 1 destination ListObjectsV2, 0 destination HEADs.
    let bucket = TestBucket::new(&sizes, Fault::None);
    let mut engine = bucket.engine_with_config(config(ExistingPolicy::Skip(ExistingLookup::List)));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 50);
    bucket.assert_completed(8);
    bucket.assert_destination_lookup_requests(1, 0);

    // CreateOnly skips all destination pre-checks (0 LISTs, 0 HEADs) while
    // keeping create-only semantics (If-None-Match: *).
    let bucket = TestBucket::new(&sizes, Fault::None);
    let mut engine = bucket.engine_with_config(config(ExistingPolicy::CreateOnly));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 50);
    bucket.assert_completed(8);
    bucket.assert_destination_lookup_requests(0, 0);

    let bucket = TestBucket::new(&sizes, Fault::ExistingDestination);
    let mut engine = bucket.engine_with_config(config(ExistingPolicy::CreateOnly));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 0);
    bucket.assert_destination_unchanged();
    bucket.assert_destination_lookup_requests(0, 0);

    // Verify(List) with matching existing objects: 1 destination ListObjectsV2, 0 destination HEADs.
    let bucket = TestBucket::new(&sizes, Fault::ExistingDestination);
    let mut engine =
        bucket.engine_with_config(config(ExistingPolicy::Verify(ExistingLookup::List)));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.listed_objects, 50);
    assert_eq!(summary.copied_objects, 0);
    bucket.assert_destination_unchanged();
    bucket.assert_destination_lookup_requests(1, 0);
}

#[tokio::test]
async fn transfers_bucket_with_shared_http_limit() {
    let sizes = [0, 17, 2048, BUFFER_SIZE + 13].repeat(2);
    for sizes in [&[][..], sizes.as_slice()] {
        for (queue_size, http_limit) in [(1, 1), (2, 3)] {
            let bucket = TestBucket::new(sizes, Fault::None);
            let mut engine = bucket.engine(limits(queue_size, http_limit));
            let progress = engine.subscribe();
            let summary = engine.run().await.unwrap();
            assert_eq!(
                summary,
                TransferProgress {
                    listed_objects: sizes.len() as u64,
                    read_bytes: sizes.iter().sum::<usize>() as u64,
                    copied_objects: sizes.len() as u64,
                    copied_bytes: sizes.iter().sum::<usize>() as u64,
                }
            );
            assert_eq!(*progress.borrow(), summary);
            bucket.assert_completed(http_limit);
        }
    }
}

#[tokio::test]
async fn propagates_listing_worker_and_panic_failures_after_stopping_tasks() {
    for fault in [Fault::Listing, Fault::Copy, Fault::Panic] {
        let bucket = TestBucket::new(&[0, 17, BUFFER_SIZE + 13], fault);
        let mut engine = bucket.engine_with_config(TransferConfig {
            limits: limits(1, 2),
            tolerate_errors: matches!(fault, Fault::Listing),
            ..TransferConfig::default()
        });
        let error = engine.run().await.unwrap_err();
        match fault {
            Fault::Panic => assert!(matches!(error, Error::Task(error) if error.is_panic())),
            Fault::Listing | Fault::Copy => assert!(
                matches!(error, Error::Storage(error) if error.kind() == opendal::ErrorKind::PermissionDenied)
            ),
            _ => unreachable!(),
        }
        bucket.assert_stopped();
    }
}

#[tokio::test]
async fn tolerates_permission_denied_on_one_object_and_copies_the_rest() {
    let bucket = TestBucket::new(&[17, 18], Fault::Copy);
    let mut engine = bucket.engine_with_config(TransferConfig {
        limits: limits(1, 1),
        tolerate_errors: true,
        ..TransferConfig::default()
    });
    let progress = engine.run().await.unwrap();
    assert_eq!(progress.copied_objects, 1);
    assert_eq!(progress.copied_bytes, 18);
    bucket.assert_stopped();
}

#[tokio::test(start_paused = true)]
async fn retries_both_operators() {
    for size in [17, BUFFER_SIZE + 13] {
        let bucket = TestBucket::new(&[size], Fault::Throttled);
        let mut engine = bucket.engine(limits(1, 1));
        let summary = engine.run().await.unwrap();
        assert_eq!(summary.copied_objects, 1);
        assert_eq!(summary.read_bytes, size as u64);
        bucket.assert_completed(1);
        bucket.assert_failures(1, 1, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn retries_sustained_multipart_throttling() {
    let bucket = TestBucket::new(&[BUFFER_SIZE + 13], Fault::MultipartThrottled);
    let mut engine = bucket.engine(limits(1, 1));
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 1);
    bucket.assert_completed(1);
    bucket.assert_failures(0, 4, 0);
}

#[tokio::test(start_paused = true)]
async fn write_failure_attempts_cleanup_and_preserves_first_error() {
    for fault in [Fault::AbortDenied, Fault::AbortHang] {
        let bucket = TestBucket::new(&[BUFFER_SIZE + 13, 17, 17, 17], fault);
        let mut engine = bucket.engine(limits(1, 1));
        let error = engine.run().await.unwrap_err();
        assert!(
            matches!(error, Error::Storage(error) if error.kind() == opendal::ErrorKind::PermissionDenied)
        );
        bucket.assert_failures(
            0,
            0,
            if matches!(fault, Fault::AbortHang) {
                TransferConfig::default().retry.max_retries + 1
            } else {
                1
            },
        );
        bucket.assert_stopped();
    }
}

#[tokio::test(start_paused = true)]
async fn reports_completed_and_incomplete_objects() {
    for (fault, expected, read_bytes) in [
        (Fault::None, "copied", 17),
        (Fault::UnavailableDestination, "failed", 17),
        (Fault::TimeoutRead, "failed", 0),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("report.jsonl");
        let bucket = TestBucket::new(&[17], fault);
        let mut engine = bucket.engine(limits(1, 1)).with_report(&path);
        let result = engine.run().await;
        match fault {
            Fault::None => assert_eq!(result.unwrap().copied_objects, 1),
            Fault::UnavailableDestination => {
                assert!(matches!(result, Err(Error::Storage(_))));
                bucket.assert_failures(0, TransferConfig::default().retry.max_retries + 1, 0);
            }
            Fault::TimeoutRead => {
                assert!(matches!(result, Err(Error::Storage(_))));
                bucket.assert_failures(TransferConfig::default().retry.max_retries + 1, 0, 0);
            }
            _ => unreachable!(),
        }
        let report = tokio::fs::read_to_string(&path).await.unwrap();
        let records: Vec<serde_json::Value> = report
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["path"], "objects/0");
        assert_eq!(records[0]["status"], expected);
        assert_eq!(records[1]["type"], "finished");
        assert_eq!(records[1]["progress"]["read_bytes"], read_bytes);
        assert_eq!(
            records[1]["progress"]["copied_objects"],
            u64::from(expected == "copied")
        );
        assert!(matches!(engine.run().await, Err(Error::Report(_))));
        assert_eq!(tokio::fs::read_to_string(path).await.unwrap(), report);
    }
}

#[tokio::test]
async fn copies_relative_paths_between_directory_roots_and_reports_full_keys() {
    for (source, destination) in [
        ("", "brightdata/"),
        ("raw/", ""),
        ("input/raw", "datasets/brightdata"),
    ] {
        let bucket = TestBucket::new(&[0, 17, BUFFER_SIZE + 13], Fault::None)
            .with_prefixes(source, destination);
        let directory = tempfile::tempdir().unwrap();
        let report = directory.path().join("report.jsonl");
        let mut engine = bucket.engine(limits(1, 1)).with_report(&report);
        let summary = tokio::time::timeout(std::time::Duration::from_secs(30), engine.run())
            .await
            .expect("directory copy deadlocked")
            .unwrap();
        assert_eq!(summary.copied_objects, 3);
        bucket.assert_completed(1);
        let source = opendal::raw::normalize_root(source)
            .trim_start_matches('/')
            .to_owned();
        let destination = opendal::raw::normalize_root(destination)
            .trim_start_matches('/')
            .to_owned();
        let records: Vec<serde_json::Value> = tokio::fs::read_to_string(report)
            .await
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for record in &records[..3] {
            let path = record["path"].as_str().unwrap();
            assert_eq!(record["source_path"], format!("{source}{path}"));
            assert_eq!(record["destination_path"], format!("{destination}{path}"));
        }
    }
}

#[tokio::test]
async fn prefixed_collisions_leave_destination_unchanged() {
    let bucket = TestBucket::new(&[BUFFER_SIZE + 13], Fault::ExistingDestination)
        .with_prefixes("raw/", "brightdata/");
    assert!(bucket.copy(0).await.is_ok());
    bucket.assert_destination_unchanged();
}

#[tokio::test]
async fn rejects_invalid_chunk_sizes_and_excess_object_size_before_io() {
    use opendal::MetadataBuilder;
    use storage_transfer_lib::{ObjectTask, TransferEngine, copy_object};

    let (source, destination) = TestBucket::new(&[1], Fault::Panic).operators();
    let mut task = ObjectTask {
        path: "objects/0".into(),
        metadata: MetadataBuilder::file(1).build(),
    };
    let too_large = destination
        .info()
        .capability()
        .write_multi_max_size
        .unwrap()
        .checked_add(1);
    for chunk_size in [Some(0), Some(1), too_large].into_iter().flatten() {
        let config = TransferConfig {
            chunk_size,
            ..TransferConfig::default()
        };
        let construction = TransferEngine::new(source.clone(), destination.clone(), config)
            .err()
            .unwrap();
        let copy = copy_object(&source, &destination, &task, &config)
            .await
            .unwrap_err();
        for error in [construction, copy] {
            if chunk_size == 0 {
                assert!(matches!(error, Error::InvalidConfig("chunk_size")));
            } else {
                assert!(matches!(error, Error::Unsupported(_)));
            }
        }
    }
    let overflow = TransferConfig {
        chunk_size: usize::MAX / 2 + 1,
        read: ReadConfig {
            concurrency: 2,
            prefetch: 0,
        },
        ..TransferConfig::default()
    };
    assert!(matches!(
        copy_object(&source, &destination, &task, &overflow).await,
        Err(Error::InvalidConfig("read.prefetch"))
    ));
    let config = TransferConfig {
        chunk_size: 5 * 1024 * 1024,
        ..TransferConfig::default()
    };
    let capability = destination.info().capability();
    let max_size = capability
        .write_total_max_size
        .map(|size| size as u64)
        .unwrap_or_else(|| capability.write_multi_max_size.unwrap() as u64 * 10_000);
    task.metadata = MetadataBuilder::file(max_size + 1).build();
    assert!(matches!(
        copy_object(&source, &destination, &task, &config).await,
        Err(Error::Unsupported(_))
    ));
}

#[tokio::test]
async fn high_copy_concurrency_and_write_headroom_respect_shared_http_limit() {
    let sizes = vec![17; 80];
    let bucket = TestBucket::new(&sizes, Fault::None);
    let limits = TransferLimits {
        max_queued_objects: 128,
        read_http_concurrency: 32,
        write_http_concurrency: 64,
        copy_concurrency: Some(64),
        write_concurrency: 4,
        ..TransferLimits::default()
    };
    let config = TransferConfig {
        limits,
        read: ReadConfig {
            concurrency: 8,
            prefetch: 4,
        },
        ..TransferConfig::default()
    };
    let mut engine = bucket.engine_with_config(config);
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 80);
    assert_eq!(summary.copied_bytes, 80 * 17);
    bucket.assert_completed(64);
}

#[tokio::test]
async fn custom_transfer_observer_receives_object_and_finish_events() {
    use std::sync::{Arc, Mutex};
    use storage_transfer_lib::{ObjectStatus, TransferObserver};

    #[derive(Clone, Default)]
    struct RecordingObserver {
        events: Arc<Mutex<Vec<(String, ObjectStatus)>>>,
        finished: Arc<Mutex<Option<TransferProgress>>>,
    }

    impl TransferObserver for RecordingObserver {
        fn on_object<'a>(
            &'a self,
            task: &'a ObjectTask,
            status: ObjectStatus,
            _error: Option<&'a Error>,
        ) -> futures_util::future::BoxFuture<'a, storage_transfer_lib::Result<()>> {
            self.events
                .lock()
                .unwrap()
                .push((task.path.clone(), status));
            Box::pin(async { Ok(()) })
        }

        fn on_finished<'a>(
            &'a self,
            progress: TransferProgress,
            _error: Option<&'a Error>,
        ) -> futures_util::future::BoxFuture<'a, storage_transfer_lib::Result<()>> {
            *self.finished.lock().unwrap() = Some(progress);
            Box::pin(async { Ok(()) })
        }
    }

    let bucket = TestBucket::new(&[17, 18], Fault::Copy);
    let observer = RecordingObserver::default();
    let mut engine = bucket
        .engine_with_config(TransferConfig {
            limits: limits(1, 1),
            tolerate_errors: true,
            ..TransferConfig::default()
        })
        .with_observer(observer.clone());
    let summary = engine.run().await.unwrap();
    assert_eq!(summary.copied_objects, 1);

    let events = observer.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.contains(&("objects/0".to_owned(), ObjectStatus::Failed)));
    assert!(events.contains(&("objects/1".to_owned(), ObjectStatus::Copied)));
    assert_eq!(*observer.finished.lock().unwrap(), Some(summary));
}
