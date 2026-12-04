//! Full-directory query ownership, independent scopes and immutable-file boundaries.

use prometheus_tsdb::ErrorKind;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
};

use prometheus_tsdb::{
    Block, CancellationToken, Error, Matcher, QueryOptions, Result, Sample, SampleValue, Tsdb,
};

struct Directory(PathBuf);
impl Directory {
    fn empty() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-full-directory-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn with_block() -> Self {
        let directory = Self::empty();
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
        let block = Block::open(&fixture).unwrap();
        let destination = directory.0.join(&block.meta().ulid);
        fs::create_dir_all(destination.join("chunks")).unwrap();
        for name in ["index", "meta.json", "tombstones", "chunks/000001"] {
            fs::copy(fixture.join(name), destination.join(name)).unwrap();
        }
        directory
    }

    fn with_replayed_head() -> Self {
        fn copy_tree(source: &Path, target: &Path) {
            fs::create_dir_all(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                let destination = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_tree(&entry.path(), &destination);
                } else {
                    fs::copy(entry.path(), destination).unwrap();
                }
            }
        }
        let directory = Self::empty();
        copy_tree(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tsdb/st"),
            &directory.0,
        );
        directory
    }
}

#[derive(Debug, PartialEq)]
struct SeriesSnapshot {
    labels: Vec<(String, String)>,
    samples: Vec<Sample<SampleValue>>,
}

fn snapshot(database: &Tsdb) -> Result<Vec<SeriesSnapshot>> {
    database
        .querier(i64::MIN..i64::MAX)?
        .select(&[])?
        .map(|series| {
            let series = series?;
            Ok(SeriesSnapshot {
                labels: series
                    .labels()
                    .iter()
                    .map(|label| (label.name.to_owned(), label.value.to_owned()))
                    .collect(),
                samples: series.samples()?.collect::<Result<Vec<_>>>()?,
            })
        })
        .collect()
}

#[test]
fn owned_head_is_unchanged_by_writes_that_bypass_directory_lock() -> Result<()> {
    let directory = Directory::with_replayed_head();
    let database = Tsdb::open(&directory.0)?;
    assert!(matches!(
        (Tsdb::open(&directory.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::DatabaseLocked(_))
    ));
    assert!(database.replay_stats().wal_records > 0);
    assert!(database.replay_stats().wbl_records > 0);
    assert!(database.replay_stats().head_chunks > 0);
    let original = snapshot(&database)?;
    let query = database.querier(i64::MIN..i64::MAX)?;
    let labels = query.label_names(&[])?;
    let handle = query.select_selector("scalar")?.next().unwrap()?;
    let pending = handle.samples()?;
    let expected_scalar = original
        .iter()
        .find(|series| {
            series
                .labels
                .iter()
                .any(|(name, value)| name == "__name__" && value == "scalar")
        })
        .unwrap();

    // Deliberately bypass the advisory lock to test WAL/WBL ownership, not a
    // supported concurrent-writer protocol. Persisted block files and
    // disk-backed `chunks_head` segments stay untouched during in-place writes.
    for name in ["wal", "wbl"] {
        for entry in fs::read_dir(directory.0.join(name))? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                fs::write(entry.path(), [0xff])?;
            }
        }
    }
    assert_eq!(snapshot(&database)?, original);
    assert_eq!(
        pending.collect::<Result<Vec<_>>>()?,
        expected_scalar.samples
    );
    assert_eq!(query.label_names(&[])?, labels);
    assert!(matches!(
        (Tsdb::open(&directory.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::DatabaseLocked(_))
    ));

    // Removing WAL and WBL leaves the replayed head unchanged; on Unix, open
    // `chunks_head` file handles also survive directory removal.
    for name in ["wal", "wbl"] {
        fs::remove_dir_all(directory.0.join(name))?;
    }
    #[cfg(unix)]
    fs::remove_dir_all(directory.0.join("chunks_head"))?;
    assert_eq!(snapshot(&database)?, original);
    assert_eq!(
        handle.samples()?.collect::<Result<Vec<_>>>()?,
        expected_scalar.samples
    );

    let block_count = database.store().blocks().len();
    drop(handle);
    drop(query);
    drop(database);
    #[cfg(not(unix))]
    fs::remove_dir_all(directory.0.join("chunks_head"))?;
    let reopened = Tsdb::open(&directory.0)?;
    assert_eq!(reopened.replay_stats().samples, 0);
    assert_eq!(reopened.replay_stats().head_chunks, 0);
    assert_eq!(reopened.store().blocks().len(), block_count);
    assert_ne!(snapshot(&reopened)?, original);
    Ok(())
}

#[test]
fn noncooperating_block_truncation_reports_error_despite_directory_lock() -> Result<()> {
    let directory = Directory::with_block();
    let database = Tsdb::open(&directory.0)?;
    let ulid = &database.store().blocks()[0].meta().ulid;
    let segment = directory.0.join(ulid).join("chunks/000001");
    // Bypass the advisory lock intentionally; cooperating processes cannot do this.
    // Truncating the open segment in place proves chunk payloads are still read
    // lazily from disk rather than copied into memory at open.
    fs::OpenOptions::new()
        .write(true)
        .open(&segment)?
        .set_len(8)?;
    assert!(matches!(
        (database
            .querier(0..21)?
            .select_selector("query_metric")?
            .next()
            .unwrap()?
            .samples()?
            .next())
        .as_ref()
        .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Io(error))) if error.kind() == std::io::ErrorKind::UnexpectedEof
    ));
    Ok(())
}

#[test]
fn concurrent_queriers_keep_independent_limits_on_the_same_database() -> Result<()> {
    let directory = Directory::with_replayed_head();
    let database = Tsdb::open(&directory.0)?;
    let start = Barrier::new(8);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8).map(|worker| {
            let database = &database;
            let start = &start;
            scope.spawn(move || {
                let limit = worker + 1;
                let query = database.querier(i64::MIN..i64::MAX).unwrap().with_options(QueryOptions { max_series: Some(1), max_samples: Some(limit), ..Default::default() });
                let prepared = (|| {
                    let series = query.select_selector("scalar")?.next().ok_or_else(|| prometheus_tsdb::Error::from(ErrorKind::InvalidData("fixture scalar series missing")))??;
                    series.samples()
                })();
                // Synchronize before checking results so a failed preparation cannot strand peers.
                start.wait();
                let mut samples = prepared.unwrap();
                assert_eq!(samples.by_ref().take(limit).collect::<Result<Vec<_>>>().unwrap().len(), limit);
                assert!(matches!(samples.next().as_ref().map(|r| r.as_ref().map_err(|e| e.kind())), Some(Err(ErrorKind::LimitExceeded { resource: "samples", limit: actual })) if *actual == limit));
                assert!(samples.next().is_none());
                let mut again = query.select_selector("scalar").unwrap();
                assert!(matches!(again.next().as_ref().map(|r| r.as_ref().map_err(|e| e.kind())), Some(Err(ErrorKind::LimitExceeded { resource: "series", limit: 1 }))));
                assert!(again.next().is_none());
            })
        }).collect();
        for worker in workers {
            worker.join().unwrap();
        }
    });
    assert!(
        database
            .querier(i64::MIN..i64::MAX)?
            .select_selector("scalar")?
            .next()
            .unwrap()?
            .samples()?
            .collect::<Result<Vec<_>>>()?
            .len()
            > 8
    );
    Ok(())
}

#[test]
fn cancelling_one_concurrent_querier_does_not_cancel_another() -> Result<()> {
    let directory = Directory::with_replayed_head();
    let database = Tsdb::open(&directory.0)?;
    let cancellation = CancellationToken::new();
    let cancelled = database
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            cancellation: cancellation.clone(),
            ..Default::default()
        });
    let independent = database
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_samples: Some(3),
            ..Default::default()
        });
    let prepared = Barrier::new(2);
    let cancelled_signal = Barrier::new(2);
    std::thread::scope(|scope| {
        let stopping = scope.spawn(|| {
            let result = (|| {
                let mut samples = cancelled
                    .select_selector("scalar")?
                    .next()
                    .ok_or_else(|| {
                        prometheus_tsdb::Error::from(ErrorKind::InvalidData(
                            "fixture scalar series missing",
                        ))
                    })??
                    .samples()?;
                let first = samples.next().transpose()?;
                Ok::<_, Error>((samples, first))
            })();
            prepared.wait();
            cancellation.cancel();
            cancelled_signal.wait();
            let (mut samples, first) = result.unwrap();
            assert!(first.is_some());
            assert!(matches!(
                samples
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind())),
                Some(Err(ErrorKind::Cancelled))
            ));
            assert!(samples.next().is_none());
        });
        let continuing = scope.spawn(|| {
            let result = (|| {
                let mut samples = independent
                    .select_selector("scalar")?
                    .next()
                    .ok_or_else(|| {
                        prometheus_tsdb::Error::from(ErrorKind::InvalidData(
                            "fixture scalar series missing",
                        ))
                    })??
                    .samples()?;
                let first = samples.next().transpose()?;
                Ok::<_, Error>((samples, first))
            })();
            prepared.wait();
            cancelled_signal.wait();
            let (mut samples, first) = result.unwrap();
            assert!(first.is_some());
            assert!(samples.next().unwrap().is_ok());
            assert!(samples.next().unwrap().is_ok());
            assert!(matches!(
                samples
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind())),
                Some(Err(ErrorKind::LimitExceeded {
                    resource: "samples",
                    limit: 3
                }))
            ));
            assert!(samples.next().is_none());
        });
        stopping.join().unwrap();
        continuing.join().unwrap();
    });
    assert!(matches!(
        (cancelled.select_selector("scalar"))
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    assert!(
        database
            .querier(i64::MIN..i64::MAX)?
            .select_selector("scalar")?
            .next()
            .unwrap()
            .is_ok()
    );
    Ok(())
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn empty_directory_has_empty_selection_and_discovery() -> Result<()> {
    let directory = Directory::empty();
    let database = Tsdb::open(&directory.0)?;
    assert!(database.store().blocks().is_empty());
    let query = database.querier(i64::MIN..i64::MAX)?;
    let mut series = query.select_selector("{}")?;
    assert!(series.next().is_none());
    assert!(series.next().is_none());
    assert_eq!(series.size_hint(), (0, Some(0)));
    assert!(query.label_names(&[])?.is_empty());
    assert!(query.label_values("absent", &[])?.is_empty());
    // Reversed ranges are accepted, as Go's mint > maxt (empty-range oracle).
    assert!(
        database
            .querier(std::ops::Range { start: 1, end: 0 })?
            .select(&[])?
            .next()
            .is_none()
    );
    Ok(())
}

#[test]
fn cost_sampling_empty_ranges_and_native_controls() -> Result<()> {
    let empty = Directory::empty();
    let database = Tsdb::open(&empty.0)?;
    let query = database
        .cost_sampling_queryable()
        .querier(i64::MIN..i64::MAX)?;
    assert!(query.select(&[])?.next().is_none());
    assert!(query.label_names(&[])?.is_empty());
    // Reversed ranges are accepted, as Go's mint > maxt (empty-range oracle).
    assert!(
        database
            .cost_sampling_queryable()
            .querier(std::ops::Range { start: 1, end: 0 })?
            .select(&[])?
            .next()
            .is_none()
    );

    let directory = Directory::with_block();
    let database = Tsdb::open(&directory.0)?;
    // Go's DB.Querier(10, 9) still opens the block spanning 10, so wider
    // hints select its series (empty-range oracle).
    let empty = database.cost_sampling_queryable().querier(10..10)?;
    assert!(
        empty
            .select_with_hints(
                &[],
                prometheus_tsdb::SelectHints {
                    range: Some(i64::MIN..i64::MAX),
                    ..Default::default()
                }
            )?
            .next()
            .is_some()
    );
    let native = database.cost_sampling_queryable().querier(0..21)?;
    assert_eq!(
        native.label_names(&[])?,
        database.querier(0..21)?.label_names(&[])?
    );
    assert_eq!(
        native.label_values("id", &[])?,
        database.querier(0..21)?.label_values("id", &[])?
    );
    let limited = native.clone().with_options(QueryOptions {
        max_samples: Some(1),
        ..Default::default()
    });
    let series = limited
        .select(&[Matcher::equal("id", "empty")])?
        .next()
        .unwrap()?;
    let mut samples = series.samples()?;
    assert_eq!(samples.seek(10).unwrap()?.timestamp, 10);
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            limit: 1
        }))
    ));
    assert!(samples.next().is_none());
    assert!(matches!(
        (series.chunks()?.next())
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            limit: 1
        }))
    ));
    let cancellation = CancellationToken::new();
    let cancelled = native.clone().with_options(QueryOptions {
        cancellation: cancellation.clone(),
        ..Default::default()
    });
    cancellation.cancel();
    assert!(matches!(
        (cancelled.select(&[])).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    assert!(native.select(&[])?.next().unwrap().is_ok());
    Ok(())
}

#[test]
fn cost_sampling_preserves_lazy_payload_errors() -> Result<()> {
    let directory = Directory::with_block();
    // Keep only the 8-byte segment header so opening and metadata selection
    // succeed while lazy chunk and sample reads fail on the missing payload.
    let ulid = fs::read_dir(&directory.0)?
        .filter_map(|e| e.ok())
        .find(|e| e.path().join("chunks/000001").is_file())
        .expect("block directory")
        .file_name();
    let path = directory.0.join(ulid).join("chunks/000001");
    let mut bytes = fs::read(&path)?;
    bytes.truncate(8);
    fs::write(&path, bytes)?;
    let database = Tsdb::open(&directory.0)?;
    let query = database.cost_sampling_queryable().querier(0..21)?;
    let selected = query.select_selector("query_metric")?.next().unwrap()?;
    let mut chunks = selected.chunks()?;
    let mut samples = selected.samples()?;
    drop(selected);
    drop(query);
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::UnexpectedEof))
    ));
    assert!(chunks.next().is_none());
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::UnexpectedEof))
    ));
    assert!(samples.next().is_none());
    Ok(())
}

#[test]
fn block_only_directory_matches_existing_store_queries() -> Result<()> {
    let directory = Directory::with_block();
    let database = Tsdb::open(&directory.0)?;
    assert_eq!(database.store().blocks().len(), 1);
    let query = database.querier(0..21)?;
    assert_eq!(
        query.label_values("id", &[])?,
        ["deleted", "empty", "missing", "newline", "unicode", "value"]
    );
    assert_eq!(
        query.label_names(&[])?,
        ["__name__", "deleted_only", "id", "opt", "region"]
    );
    let series = query
        .select_selector("query_metric{opt=~\"prod|東京\"}")?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(series.len(), 2);
    assert_eq!(series[0].source_count(), 1);
    assert_eq!(series[1].source_count(), 1);
    assert_eq!(series[0].samples()?.collect::<Result<Vec<_>>>()?.len(), 3);
    assert_eq!(series[1].samples()?.collect::<Result<Vec<_>>>()?.len(), 2);
    let empty_series = database
        .querier(1..10)?
        .select(&[])?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(empty_series.len(), 5);
    for series in empty_series {
        assert!(series.samples()?.next().is_none());
    }
    Ok(())
}

#[test]
fn public_handles_outlive_queries_and_seek_consumes_exactly_one_output() -> Result<()> {
    let directory = Directory::with_block();
    let database = Tsdb::open(&directory.0)?;
    let handle = {
        let query = database.querier(0..21)?.with_options(QueryOptions {
            max_series: Some(1),
            max_samples: Some(1),
            ..Default::default()
        });
        query
            .select(&[Matcher::equal("id", "empty")])?
            .next()
            .unwrap()?
    };
    let mut samples = handle.samples()?;
    assert_eq!(samples.seek(10).unwrap()?.timestamp, 10);
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            limit: 1
        }))
    ));
    assert!(samples.next().is_none());
    assert!(samples.seek(0).is_none());
    assert!(matches!(
        (Tsdb::open(&directory.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::DatabaseLocked(_))
    ));
    drop(samples);
    drop(handle);
    drop(database);
    let reopened = Tsdb::open(&directory.0)?;
    assert!(
        reopened
            .querier(0..21)?
            .select(&[])?
            .next()
            .unwrap()
            .is_ok()
    );
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_directory_matches_buffered_queries_and_releases_files() -> Result<()> {
    let directory = Directory::with_block();
    let buffered = Tsdb::open(&directory.0)?;
    let expected = snapshot(&buffered)?;
    let names = buffered
        .querier(0..21)?
        .label_names(&[])?
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    drop(buffered);
    // SAFETY: This test keeps block files immutable until the mapped view is dropped.
    let mapped = unsafe { Tsdb::open_mmap(&directory.0)? };
    let right = mapped.querier(0..21)?;
    assert_eq!(names, right.label_names(&[])?);
    assert_eq!(expected, snapshot(&mapped)?);
    drop(mapped);
    fs::remove_dir_all(&directory.0)?;
    Ok(())
}
