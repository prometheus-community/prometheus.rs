//! Appender behavior that the Go oracle does not cover: atomic visibility under
//! concurrency, segment rotation, compression, locking and WAL record order.

use prometheus_tsdb::{
    ChunkSnapshotStatus, Db, DbOptions, ErrorKind, FloatChunkEncoding, ReplayOptions, Result,
    Sample, SampleValue, Tsdb, WalCompression, WalReader, WalRecord, WalSegmentsReader,
    decode_record,
};
use std::path::PathBuf;

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tsdb-rs-append-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

type Dump = Vec<(Vec<(String, String)>, Vec<(i64, Option<i64>, u64)>)>;

fn dump(db: &Tsdb) -> Result<Dump> {
    let query = db.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let labels = series
            .labels()
            .iter()
            .map(|l| (l.name.to_owned(), l.value.to_owned()))
            .collect();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float sample");
            };
            samples.push((sample.timestamp, sample.start_timestamp, value.to_bits()));
        }
        out.push((labels, samples));
    }
    Ok(out)
}

fn records(dir: &std::path::Path) -> Result<Vec<WalRecord>> {
    WalReader::new(WalSegmentsReader::open(dir)?)
        .map(|record| decode_record(&record?))
        .collect()
}

#[test]
fn views_are_isolated_and_survive_reopen() -> Result<()> {
    let path = dir("isolation");
    let options = DbOptions {
        out_of_order_time_window_ms: 1000,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let empty = db.view()?;
    let mut app = db.appender();
    let r = app.append(None, &[("__name__", "a"), ("job", "x")], 100, 1.0)?;
    app.append(Some(r), &[("__name__", "a")], 200, 2.0)?;
    // Uncommitted data is invisible.
    assert!(dump(&db.view()?)?.is_empty());
    app.commit()?;
    let first = db.view()?;
    let mut app = db.appender();
    app.append(Some(r), &[("__name__", "a")], 150, 1.5)?;
    let error = app
        .append(Some(r), &[("__name__", "a")], 200, 3.0)
        .unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::DuplicateSampleForTimestamp
    ));
    app.commit()?;
    let second = db.view()?;
    // Earlier views keep their version, including for out-of-order commits.
    assert!(dump(&empty)?.is_empty());
    assert_eq!(dump(&first)?[0].1.len(), 2);
    let live = dump(&second)?;
    assert_eq!(
        live[0].1.iter().map(|s| s.0).collect::<Vec<_>>(),
        [100, 150, 200]
    );
    // The lock is held while the database or any view lives.
    assert!(matches!(
        Tsdb::open(&path).unwrap_err().kind(),
        ErrorKind::DatabaseLocked(_)
    ));
    drop(db);
    assert!(Tsdb::open(&path).is_err());
    drop((empty, first, second));
    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    Ok(())
}

#[test]
fn views_read_while_the_database_drops() -> Result<()> {
    // Readers of unread series race the drop of the last handle, which fills
    // live views; they must get the series, not panic on the dropped database.
    let path = dir("view-drop");
    let db = Db::open(&path)?;
    let series = 2000;
    let mut app = db.appender();
    for i in 0..series {
        let value = i.to_string();
        app.append(None, &[("__name__", "m"), ("i", value.as_str())], 1, 1.0)?;
    }
    app.commit()?;
    // Each view has its own epoch and unread cells.
    let mut views = Vec::new();
    for t in 0..20 {
        views.push(db.view()?);
        let mut app = db.appender();
        app.append(None, &[("__name__", "m"), ("i", "0")], 2 + t, 1.0)?;
        app.commit()?;
    }
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| -> Result<()> {
        let reader = scope.spawn(|| -> Result<()> {
            barrier.wait();
            // Newest first, against the drop's fill order.
            for (t, view) in views.iter().enumerate().rev() {
                let dumped = dump(view)?;
                assert_eq!(dumped.len(), series);
                let first = dumped.iter().find(|s| s.0[1].1 == "0").expect("series 0");
                assert_eq!(first.1.len(), t + 1);
            }
            Ok(())
        });
        barrier.wait();
        drop(db);
        reader.join().expect("reader")
    })
}

#[test]
fn concurrent_commits_are_atomic_for_every_view() -> Result<()> {
    let path = dir("concurrent");
    let db = Db::open(&path)?;
    let writers = 4;
    let commits = 200;
    std::thread::scope(|scope| -> Result<()> {
        for writer in 0..writers {
            let db = db.clone();
            scope.spawn(move || -> Result<()> {
                let name = format!("w{writer}");
                for commit in 0..commits {
                    let mut app = db.appender();
                    // Each commit touches two series; views must see both or neither.
                    for pair in ["a", "b"] {
                        for sample in 0..3 {
                            let t = (commit * 3 + sample) as i64;
                            app.append(None, &[("__name__", pair), ("w", &name)], t, t as f64)?;
                        }
                    }
                    app.commit()?;
                }
                Ok(())
            });
        }
        let reader = db.clone();
        scope.spawn(move || -> Result<()> {
            for _ in 0..200 {
                let view = reader.view()?;
                let series = dump(&view)?;
                for (labels, samples) in &series {
                    assert_eq!(samples.len() % 3, 0, "partial commit in {labels:?}");
                    let pair = series
                        .iter()
                        .find(|(other, _)| other[1] == labels[1] && other[0] != labels[0])
                        .expect("both series of a commit");
                    assert_eq!(pair.1.len(), samples.len(), "torn commit");
                }
            }
            Ok(())
        });
        Ok(())
    })?;
    let total: usize = dump(&db.view()?)?.iter().map(|s| s.1.len()).sum();
    assert_eq!(total, writers * commits * 6);
    drop(db);
    let reopened: usize = dump(&Tsdb::open(&path)?)?.iter().map(|s| s.1.len()).sum();
    assert_eq!(reopened, total);
    Ok(())
}

#[test]
fn segments_rotate_and_compress_and_reopen_appends_after_them() -> Result<()> {
    let mut sizes = Vec::new();
    for compression in [
        WalCompression::None,
        WalCompression::Snappy,
        WalCompression::Zstd,
    ] {
        let path = dir(&format!("rotate-{compression:?}"));
        let options = DbOptions {
            wal_segment_size: 32 * 1024,
            wal_compression: compression,
            ..Default::default()
        };
        let mut expected = Vec::new();
        for round in 0..3 {
            let db = Db::open_with_options(&path, options.clone())?;
            for commit in 0..50 {
                let mut app = db.appender();
                for series in 0..100 {
                    let t = (round * 50 + commit) as i64 * 1000;
                    app.append(
                        None,
                        &[("__name__", "m"), ("s", &series.to_string())],
                        t,
                        1.0,
                    )?;
                }
                app.commit()?;
            }
            expected = dump(&db.view()?)?;
        }
        let segments = prometheus_tsdb::wal_segment_refs(path.join("wal"))?;
        // Each open starts a segment; uncompressed rounds also rotate inside.
        let minimum = if compression == WalCompression::None {
            6
        } else {
            3
        };
        assert!(
            segments.len() >= minimum,
            "{compression:?}: {}",
            segments.len()
        );
        sizes.push(
            segments
                .iter()
                .map(|segment| std::fs::metadata(&segment.path).unwrap().len())
                .sum::<u64>(),
        );
        assert_eq!(expected.len(), 100);
        assert_eq!(expected[0].1.len(), 150);
        assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    }
    assert!(sizes[1] < sizes[0], "{sizes:?}");
    assert!(sizes[2] < sizes[0], "{sizes:?}");
    Ok(())
}

#[test]
fn writable_open_refuses_a_checkpoint_without_wal_segments() -> Result<()> {
    // Go would write segment 0, which the next opening skips because replay
    // starts after the checkpoint. Read-only openings read it like Go.
    let path = dir("checkpoint-without-segments");
    let wal = path.join("wal");
    {
        let db = Db::open(&path)?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1000, 1.0)?;
        app.commit()?;
    }
    // The only segment becomes checkpoint 0: its records replay the same way.
    std::fs::create_dir_all(wal.join("checkpoint.00000000"))?;
    std::fs::rename(
        wal.join("00000000"),
        wal.join("checkpoint.00000000").join("00000000"),
    )?;
    // An interrupted checkpoint, which a refused open must not remove.
    std::fs::create_dir_all(wal.join("checkpoint.00000001.tmp"))?;
    std::fs::write(wal.join("checkpoint.00000001.tmp").join("00000000"), [])?;
    let kept = ["checkpoint.00000000", "checkpoint.00000001.tmp"];
    let expected = [(
        vec![("__name__".to_owned(), "m".to_owned())],
        vec![(1000, None, 1.0f64.to_bits())],
    )];
    let names = |wal: &std::path::Path| -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(wal)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    let error = match Db::open(&path) {
        Ok(_) => panic!("opened a checkpoint without WAL segments"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.kind(),
            ErrorKind::CheckpointWithoutWalSegments { checkpoint: 0, .. }
        ),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&wal.canonicalize()?.display().to_string()),
        "{message}"
    );
    assert!(message.contains("empty segment file 00000001"), "{message}");
    assert_eq!(names(&wal), kept);
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let read_only = prometheus_tsdb::ReadOnlyDb::open(&path)?;
    let series = read_only.querier(i64::MIN..i64::MAX)?.select(&[])?.count();
    assert_eq!(series, 1);
    drop(read_only);
    assert_eq!(names(&wal), kept);
    // The fix the message gives. The writable open then removes the
    // interrupted checkpoint, like Go.
    std::fs::write(wal.join("00000001"), [])?;
    let db = Db::open(&path)?;
    assert!(!wal.join("checkpoint.00000001.tmp").exists());
    assert_eq!(dump(&db.view()?)?, expected);
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 2000, 2.0)?;
    app.commit()?;
    drop(db);
    let db = Db::open(&path)?;
    assert_eq!(dump(&db.view()?)?[0].1.len(), 2);
    Ok(())
}

#[test]
fn writable_open_refuses_wal_segments_only_below_the_checkpoint() -> Result<()> {
    // Go would write segment 1, at the checkpoint index, which the next
    // opening skips because replay starts at segment 2.
    let path = dir("segments-below-checkpoint");
    let wal = path.join("wal");
    {
        let db = Db::open(&path)?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1000, 1.0)?;
        app.commit()?;
    }
    // Checkpoint 1 holds the records of segment 0, which stays behind.
    std::fs::create_dir_all(wal.join("checkpoint.00000001"))?;
    std::fs::copy(
        wal.join("00000000"),
        wal.join("checkpoint.00000001").join("00000000"),
    )?;
    let expected = [(
        vec![("__name__".to_owned(), "m".to_owned())],
        vec![(1000, None, 1.0f64.to_bits())],
    )];
    let names = |wal: &std::path::Path| -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(wal)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    assert_eq!(names(&wal), ["00000000", "checkpoint.00000001"]);
    let error = match Db::open(&path) {
        Ok(_) => panic!("opened WAL segments only below the checkpoint"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.kind(),
            ErrorKind::WalSegmentsBelowCheckpoint {
                checkpoint: 1,
                last_segment: 0,
                ..
            }
        ),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&wal.canonicalize()?.display().to_string()),
        "{message}"
    );
    assert!(message.contains("start at segment 00000001"), "{message}");
    assert!(message.contains("empty segment file 00000002"), "{message}");
    assert_eq!(names(&wal), ["00000000", "checkpoint.00000001"]);
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    assert_eq!(names(&wal), ["00000000", "checkpoint.00000001"]);
    // The fix the message gives.
    std::fs::remove_file(wal.join("00000000"))?;
    std::fs::write(wal.join("00000002"), [])?;
    let db = Db::open(&path)?;
    assert_eq!(dump(&db.view()?)?, expected);
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 2000, 2.0)?;
    app.commit()?;
    drop(db);
    let db = Db::open(&path)?;
    assert_eq!(dump(&db.view()?)?[0].1.len(), 2);
    Ok(())
}

#[test]
fn commits_log_series_first_and_rollbacks_log_created_series() -> Result<()> {
    let path = dir("records");
    let db = Db::open(&path)?;
    let mut created = db.appender();
    created.append(None, &[("__name__", "rolled")], 10, 1.0)?;
    // Another appender commits first; the pending series record precedes it.
    let mut other = db.appender();
    other.append(None, &[("__name__", "rolled")], 20, 2.0)?;
    other.commit()?;
    created.rollback()?;
    let mut lonely = db.appender();
    lonely.append(None, &[("__name__", "lonely")], 30, 3.0)?;
    lonely.rollback()?;
    let records = records(&path.join("wal"))?;
    let kinds: Vec<_> = records
        .iter()
        .map(|record| match record {
            WalRecord::Series(series) => format!("series {}", series[0].labels[0].1),
            WalRecord::Samples(samples) => format!("samples {}", samples.len()),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(kinds, ["series rolled", "samples 1", "series lonely"]);
    // The rolled-back series has no samples and stays invisible.
    assert_eq!(dump(&db.view()?)?.len(), 1);
    Ok(())
}

#[test]
fn non_positive_min_block_duration_is_rejected() {
    // Zero used to divide by zero in compaction and a negative width looped.
    for min in [0, -1, i64::MIN] {
        let path = dir(&format!("min-block-{min}"));
        let options = DbOptions {
            min_block_duration_ms: min,
            ..Default::default()
        };
        assert!(matches!(
            Db::open_with_options(&path, options).unwrap_err().kind(),
            ErrorKind::InvalidData(_)
        ));
    }
}

#[test]
fn start_timestamps_need_xor2_and_survive_reopen() -> Result<()> {
    let path = dir("st");
    let invalid = DbOptions {
        store_start_timestamps: true,
        replay: ReplayOptions {
            float_chunk_encoding: FloatChunkEncoding::Xor,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        Db::open_with_options(&path, invalid).unwrap_err().kind(),
        ErrorKind::UnsupportedFeature(_)
    ));
    // Like Go, start timestamp storage needs XOR2 chosen explicitly; XOR2
    // without storage still drops start timestamps.
    for (store, xor2) in [(false, false), (false, true), (true, true)] {
        let path = dir(&format!("st-{store}-{xor2}"));
        let mut options = DbOptions {
            store_start_timestamps: store,
            out_of_order_time_window_ms: 3_600_000,
            ..Default::default()
        };
        if xor2 {
            options.replay.float_chunk_encoding = FloatChunkEncoding::Xor2;
        }
        let db = Db::open_with_options(&path, options.clone())?;
        let mut app = db.appender();
        app.append_sample(
            None,
            &[("__name__", "c")],
            Sample {
                timestamp: 100,
                start_timestamp: Some(50),
                value: SampleValue::Float(1.0),
            },
        )?;
        app.commit()?;
        // An out-of-order sample keeps or drops its start timestamp the same way.
        let mut app = db.appender();
        app.append_sample(
            None,
            &[("__name__", "c")],
            Sample {
                timestamp: 90,
                start_timestamp: Some(40),
                value: SampleValue::Float(2.0),
            },
        )?;
        app.commit()?;
        let live = dump(&db.view()?)?;
        let starts: Vec<_> = live[0].1.iter().map(|sample| sample.1).collect();
        assert_eq!(starts, [store.then_some(40), store.then_some(50)]);
        drop(db);
        let replay = options.replay.clone();
        assert_eq!(dump(&Tsdb::open_with_options(&path, replay)?)?, live);
    }
    Ok(())
}

#[test]
fn invalid_appends_change_nothing() -> Result<()> {
    let path = dir("invalid");
    let db = Db::open(&path)?;
    let mut app = db.appender();
    let empty: [(&str, &str); 1] = [("job", "")];
    assert!(matches!(
        app.append(None, &empty, 1, 1.0).unwrap_err().kind(),
        ErrorKind::EmptyLabels
    ));
    assert!(matches!(
        app.append(None, &[("a", "1"), ("a", "2")], 1, 1.0)
            .unwrap_err()
            .kind(),
        ErrorKind::DuplicateLabelName(name) if name == "a"
    ));
    let histogram = prometheus_tsdb::Histogram {
        count: 3,
        ..Default::default()
    };
    assert!(matches!(
        app.append_histogram(None, &[("__name__", "h")], 1, histogram)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidHistogram(_)
    ));
    assert!(matches!(
        app.append_exemplar(
            None,
            &[("__name__", "missing")],
            prometheus_tsdb::Exemplar {
                labels: vec![],
                timestamp: 1,
                value: 1.0,
                has_timestamp: true
            }
        )
        .unwrap_err()
        .kind(),
        ErrorKind::SeriesNotFound
    ));
    app.commit()?;
    assert!(records(&path.join("wal"))?.is_empty());
    Ok(())
}

// Without an out-of-order window, Go's Append returns ErrOutOfBounds before
// getOrCreate, so the series is neither created nor logged.
#[test]
fn out_of_bounds_appends_do_not_create_series() -> Result<()> {
    let path = dir("out-of-bounds");
    let db = Db::open(&path)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 10 * 3_600_000, 1.0)?;
    app.commit()?;
    let mut app = db.appender();
    assert!(matches!(
        app.append(None, &[("__name__", "b")], 0, 1.0)
            .unwrap_err()
            .kind(),
        ErrorKind::OutOfBounds
    ));
    app.commit()?;
    let series: Vec<String> = records(&path.join("wal"))?
        .into_iter()
        .filter_map(|record| match record {
            WalRecord::Series(series) => Some(series),
            _ => None,
        })
        .flatten()
        .map(|series| format!("{:?}", series.labels))
        .collect();
    assert_eq!(series.len(), 1, "{series:?}");
    assert_eq!(dump(&db.view()?)?.len(), 1);
    Ok(())
}

#[test]
fn closing_mmaps_all_but_the_newest_head_chunk_like_go() -> Result<()> {
    let path = dir("mmap");
    let db = Db::open(&path)?;
    for scrape in 0..500 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], scrape * 15_000, scrape as f64)?;
        app.commit()?;
    }
    let live = dump(&db.view()?)?;
    drop(db);
    let files = std::fs::read_dir(path.join("chunks_head"))?.count();
    assert_eq!(files, 1);
    let reopened = Tsdb::open(&path)?;
    // 500 samples at 120 per chunk: four full chunks persisted, the newest replayed.
    assert_eq!(reopened.replay_stats().head_chunks, 4);
    assert_eq!(reopened.replay_stats().samples_in_chunks, 480);
    assert_eq!(dump(&reopened)?, live);
    drop(reopened);
    // A second session appends after them and writes the next file.
    let db = Db::open(&path)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 500 * 15_000, 1.0)?;
    app.commit()?;
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?[0].1.len(), 501);
    Ok(())
}

fn head_file_names(path: &std::path::Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(path.join("chunks_head"))? {
        names.push(entry?.file_name().into_string().unwrap());
    }
    names.sort();
    Ok(names)
}

#[test]
fn writable_open_deletes_corrupt_head_chunk_files_like_go() -> Result<()> {
    // Go's removeCorruptedMmappedChunks deletes the damaged file and every
    // later one. Kept, they made every opening discard the files written
    // since and replay the whole WAL (#31).
    let path = dir("corrupt-head-chunks");
    let db = Db::open(&path)?;
    for scrape in 0..400 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], scrape * 15_000, scrape as f64)?;
        app.commit()?;
    }
    let live = dump(&db.view()?)?;
    drop(db);
    let file = path.join("chunks_head").join("000001");
    let mut bytes = std::fs::read(&file)?;
    // A payload byte of the first chunk: its CRC no longer matches.
    bytes[40] ^= 1;
    std::fs::write(&file, &bytes)?;
    // A shadowed alias of the damaged sequence goes too.
    std::fs::write(path.join("chunks_head").join("1"), &bytes)?;
    assert_eq!(Tsdb::open(&path)?.replay_stats().discarded_head_files, 1);
    let db = Db::open(&path)?;
    assert!(head_file_names(&path)?.is_empty());
    assert_eq!(dump(&db.view()?)?, live);
    drop(db);
    // Closing m-mapped the full chunks again, into a new file 000001.
    assert_eq!(head_file_names(&path)?, ["000001"]);
    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.replay_stats().discarded_head_files, 0);
    assert_eq!(dump(&reopened)?, live);
    drop(reopened);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn corrupt_head_chunk_repair_deletes_chunk_snapshots() -> Result<()> {
    // Replay drops a chunk snapshot with damaged head files. Once the repair
    // deleted them, the snapshot would load again and replay would start
    // after the WAL it covers, here past the series record.
    let path = dir("corrupt-head-snapshot");
    let options = DbOptions {
        auto_compaction: false,
        replay: ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    for scrape in 0..400 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], scrape * 15_000, scrape as f64)?;
        app.commit()?;
    }
    let live = dump(&db.view()?)?;
    drop(db);
    // An empty snapshot taken at the end of WAL segment 0.
    let end = std::fs::metadata(path.join("wal").join("00000000"))?.len();
    let snapshot = path.join(format!("chunk_snapshot.000000.{end:010}"));
    std::fs::create_dir(&snapshot)?;
    std::fs::write(snapshot.join("00000000"), [])?;
    let file = path.join("chunks_head").join("000001");
    let mut bytes = std::fs::read(&file)?;
    bytes[40] ^= 1;
    std::fs::write(&file, &bytes)?;

    let db = Db::open_with_options(&path, options.clone())?;
    assert!(!snapshot.exists());
    assert_eq!(dump(&db.view()?)?, live);
    drop(db);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(dump(&db.view()?)?, live);
    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn corrupt_head_chunk_repair_keeps_out_of_order_samples_across_reopens() -> Result<()> {
    // A WBL marker names the out-of-order chunk at 1:8 of the damaged file.
    // Once the repair deleted it and new chunks reach that reference again,
    // the marker must not drop the samples before it (#31, #139). Like Go,
    // replay m-maps them again first.
    let path = dir("corrupt-head-ooo");
    let options = DbOptions {
        out_of_order_time_window_ms: 1_000_000,
        auto_compaction: false,
        ..Default::default()
    };
    write_marked_out_of_order_chunk(&path, &options)?;
    let file = path.join("chunks_head").join("000001");
    let mut bytes = std::fs::read(&file)?;
    // A payload byte of the out-of-order chunk at 1:8.
    bytes[40] ^= 1;
    std::fs::write(&file, &bytes)?;

    let db = Db::open_with_options(&path, options.clone())?;
    // The damaged file is gone; the new 000001 holds the 32 samples replay
    // sealed again, like Go's replay.
    assert_eq!(head_file_names(&path)?, ["000001"]);
    assert_eq!(dump(&db.view()?)?[0].1.len(), 34);
    write_in_order_chunks(&db)?;
    let live = dump(&db.view()?)?;
    assert_eq!(live[0].1.len(), 334);
    drop(db);

    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.replay_stats().discarded_head_files, 0);
    assert_eq!(dump(&reopened)?, live);
    drop(reopened);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(dump(&db.view()?)?, live);
    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn new_series_does_not_inherit_unattached_head_chunks() -> Result<()> {
    let path = dir("unattached");
    let options = DbOptions {
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    for scrape in 0..300 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "old")], scrape * 15_000, 1.0)?;
        app.commit()?;
    }
    drop(db);
    // Without the WAL, the m-mapped chunks of series 1 have no series.
    std::fs::remove_dir_all(path.join("wal"))?;
    std::fs::create_dir(path.join("wal"))?;
    let db = Db::open_with_options(&path, options.clone())?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "new")], 400 * 15_000, 2.0)?;
    app.commit()?;
    let view = db.view()?;
    assert_eq!(
        dump(&view)?,
        vec![(
            vec![("__name__".to_owned(), "new".to_owned())],
            vec![(400 * 15_000, None, 2f64.to_bits())]
        )]
    );
    assert_eq!(view.replay_stats().unknown_series_chunks, 2);
    drop(view);
    drop(db);
    // The old frames are still in chunks_head: a new series that reused
    // reference 1 would get them on the next open.
    let db = Db::open_with_options(&path, options)?;
    let view = db.view()?;
    assert_eq!(
        dump(&view)?,
        vec![(
            vec![("__name__".to_owned(), "new".to_owned())],
            vec![(400 * 15_000, None, 2f64.to_bits())]
        )]
    );
    assert_eq!(view.replay_stats().unknown_series_chunks, 2);
    Ok(())
}

fn write_tombstone_snapshot(root: &std::path::Path, stones: &[(u64, i64, i64)]) -> Result<()> {
    fn put_uvarint(buf: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            buf.push((value as u8) | 0x80);
            value >>= 7;
        }
        buf.push(value as u8);
    }

    let mut payload = vec![1u8]; // Tombstones format version 1.
    for &(reference, start, end) in stones {
        put_uvarint(&mut payload, reference);
        put_uvarint(&mut payload, ((start << 1) ^ (start >> 63)) as u64);
        put_uvarint(&mut payload, ((end << 1) ^ (end >> 63)) as u64);
    }
    let mut record = vec![2u8]; // chunkSnapshotRecordTypeTombstones.
    put_uvarint(&mut record, payload.len() as u64);
    record.extend_from_slice(&payload);

    let mut frame = Vec::with_capacity(7 + record.len());
    frame.push(1u8); // Full WAL record.
    frame.extend_from_slice(&(record.len() as u16).to_be_bytes());
    frame.extend_from_slice(&crc32c::crc32c(&record).to_be_bytes());
    frame.extend_from_slice(&record);

    let snapshot = root.join("chunk_snapshot.000000.0000000000");
    std::fs::create_dir(&snapshot)?;
    std::fs::write(snapshot.join("00000000"), frame)?;
    Ok(())
}

#[test]
fn new_series_does_not_inherit_orphan_snapshot_tombstones() -> Result<()> {
    let path = dir("orphan-tombstones");
    let options = DbOptions {
        auto_compaction: false,
        min_block_duration_ms: 1_000,
        replay: ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "old")], 100, 1.0)?;
    app.commit()?;
    drop(db);

    // Snapshot has an orphan tombstone at reference 2 (= last_series_id + 1).
    write_tombstone_snapshot(&path, &[(2, 100, 300)])?;

    let db = Db::open_with_options(&path, options.clone())?;
    let view = db.view()?;
    assert_eq!(
        view.replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|s| s.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(view.head_reader().tombstones_total(), 1);
    drop(view);

    // Creating a new series must not reuse reference 2 or inherit its tombstone.
    let mut app = db.appender();
    app.append(None, &[("__name__", "new")], 200, 2.0)?;
    app.commit()?;

    let expected = vec![
        (
            vec![("__name__".to_owned(), "new".to_owned())],
            vec![(200, None, 2f64.to_bits())],
        ),
        (
            vec![("__name__".to_owned(), "old".to_owned())],
            vec![(100, None, 1f64.to_bits())],
        ),
    ];
    let view = db.view()?;
    assert_eq!(dump(&view)?, expected);
    assert_eq!(view.head_reader().tombstones_total(), 1);
    drop(view);
    drop(db);

    // Reopening with the same snapshot still on disk must also keep "new" clean.
    let db = Db::open_with_options(&path, options)?;
    let view = db.view()?;
    assert_eq!(dump(&view)?, expected);
    assert_eq!(view.head_reader().tombstones_total(), 1);
    drop(view);

    // Compacting past the orphan tombstone's range truncates it like Go's gc.
    let mut app = db.appender();
    app.append(None, &[("__name__", "new")], 2_000, 3.0)?;
    app.commit()?;
    db.compact()?;
    let view = db.view()?;
    assert_eq!(view.store().blocks().len(), 1);
    assert_eq!(view.head_reader().tombstones_total(), 0);
    Ok(())
}

#[test]
fn startup_truncated_orphan_tombstones_do_not_revive_on_earlier_append() -> Result<()> {
    let path = dir("orphan-tombstones-startup-gc");
    let options = DbOptions {
        auto_compaction: false,
        replay: ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "old")], 500, 1.0)?;
    app.commit()?;
    drop(db);

    // Reference 2 ends before startup min_time (500), so startup GC drops it
    // like Go's Head.Init, while still reserving reference 2.
    write_tombstone_snapshot(&path, &[(2, 100, 200)])?;

    let db = Db::open_with_options(&path, options.clone())?;
    assert_eq!(db.view()?.head_reader().tombstones_total(), 0);

    let mut app = db.appender();
    app.append(None, &[("__name__", "new")], 150, 2.0)?;
    app.commit()?;

    let view = db.view()?;
    assert_eq!(
        dump(&view)?,
        vec![
            (
                vec![("__name__".to_owned(), "new".to_owned())],
                vec![(150, None, 2f64.to_bits())],
            ),
            (
                vec![("__name__".to_owned(), "old".to_owned())],
                vec![(500, None, 1f64.to_bits())],
            ),
        ]
    );
    assert_eq!(view.head_reader().tombstones_total(), 0);
    drop(view);
    drop(db);

    // On reopen, reference 2 was never reused, so "new" still keeps its sample.
    let db = Db::open_with_options(&path, options)?;
    let view = db.view()?;
    assert_eq!(
        dump(&view)?,
        vec![
            (
                vec![("__name__".to_owned(), "new".to_owned())],
                vec![(150, None, 2f64.to_bits())],
            ),
            (
                vec![("__name__".to_owned(), "old".to_owned())],
                vec![(500, None, 1f64.to_bits())],
            ),
        ]
    );
    Ok(())
}

// Chunk frames written to the first head chunk file, 0 when it is missing:
// an 8-byte header, then series ref, min and max time, encoding, uvarint
// length, data and CRC32 per chunk.
fn head_chunk_frames(path: &std::path::Path) -> usize {
    let Ok(file) = std::fs::read(path.join("chunks_head/000001")) else {
        return 0;
    };
    let (mut frames, mut at) = (0, 8);
    while at + 25 <= file.len() && file[at..at + 25].iter().any(|&b| b != 0) {
        let (mut length, mut shift, mut next) = (0usize, 0, at + 25);
        loop {
            let Some(&byte) = file.get(next) else {
                return frames;
            };
            next += 1;
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        at = next + length + 4;
        frames += 1;
    }
    frames
}

// Go's `DB.run` m-maps on its timer (db.go:1326 at bd517f66), whatever the
// commits carried; its commits never m-map. Before #86 Rust m-mapped from
// sample commits only, so with only exemplar and metadata commits after the
// interval, nothing was written before close.
#[test]
fn background_mmap_writes_completed_chunks_after_ancillary_commits() -> Result<()> {
    let path = dir("background-mmap");
    let defaults = DbOptions::default();
    let options = DbOptions {
        replay: ReplayOptions {
            max_exemplars: 16,
            ..defaults.replay.clone()
        },
        // Raised to one second, like Go's MinBlockReloadInterval.
        head_chunks_mmap_interval: Some(std::time::Duration::ZERO),
        // The timer runs without background compaction, as Go's DB.run does.
        auto_compaction: false,
        ..defaults
    };
    // Before opening, which starts the timer: the first tick comes at least
    // a second after this.
    let opened = std::time::Instant::now();
    let db = Db::open_with_options(&path, options)?;
    // One commit of 400 samples at 120 per chunk: three completed chunks.
    let mut app = db.appender();
    for scrape in 0..400 {
        app.append(None, &[("__name__", "m")], scrape * 15_000, 1.0)?;
    }
    app.commit()?;
    // Before the first tick, the commit wrote nothing. Read before checking
    // the time, so that a pause in between cannot let the tick through.
    let frames = head_chunk_frames(&path);
    if opened.elapsed() < std::time::Duration::from_millis(500) {
        assert_eq!(frames, 0, "the commit m-mapped head chunks");
    }
    // After the interval, only an exemplar and a metadata commit.
    std::thread::sleep(std::time::Duration::from_secs(1).saturating_sub(opened.elapsed()));
    let mut app = db.appender();
    app.append_exemplar(
        None,
        &[("__name__", "m")],
        prometheus_tsdb::Exemplar {
            labels: vec![("trace".into(), "a".into())],
            timestamp: 399 * 15_000,
            value: 1.0,
            has_timestamp: true,
        },
    )?;
    app.commit()?;
    let mut app = db.appender();
    app.update_metadata(
        None,
        &[("__name__", "m")],
        prometheus_tsdb::Metadata {
            metric_type: 2,
            unit: String::new(),
            help: "m".into(),
        },
    )?;
    app.commit()?;
    // The timer writes them while the database stays open.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while head_chunk_frames(&path) < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "completed chunks not written while open: {} of 3",
            head_chunk_frames(&path)
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(head_chunk_frames(&path), 3);
    let live = dump(&db.view()?)?;
    drop(db);
    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.replay_stats().head_chunks, 3);
    assert_eq!(dump(&reopened)?, live);
    drop(reopened);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

// A failure of the background m-mapping disables writes, like Go's panic on
// a chunk write error, and the next call returns it instead of hiding it
// behind `WritesDisabled`.
#[test]
fn background_mmap_failure_is_returned_by_the_next_call() -> Result<()> {
    let path = dir("background-mmap-failure");
    let options = DbOptions {
        head_chunks_mmap_interval: Some(std::time::Duration::from_secs(1)),
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    // A regular file where the head chunk directory goes. Commits do not
    // write head chunks, so the commit below still succeeds.
    let _ = std::fs::remove_dir_all(path.join("chunks_head"));
    std::fs::write(path.join("chunks_head"), b"x")?;
    let mut app = db.appender();
    for scrape in 0..400 {
        app.append(None, &[("__name__", "m")], scrape * 15_000, 1.0)?;
    }
    app.commit()?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let error = loop {
        let mut app = db.appender();
        if let Err(error) = app.append(None, &[("__name__", "m")], 400 * 15_000, 1.0) {
            break error;
        }
        drop(app);
        assert!(
            std::time::Instant::now() < deadline,
            "m-mapping did not fail"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(matches!(error.kind(), ErrorKind::Io(_)), "{error:?}");
    let mut app = db.appender();
    let again = app
        .append(None, &[("__name__", "m")], 400 * 15_000, 1.0)
        .unwrap_err();
    assert!(
        matches!(again.kind(), ErrorKind::WritesDisabled),
        "{again:?}"
    );
    drop(app);
    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn default_options_write_go_default_chunk_encodings() -> Result<()> {
    // Go DefaultOptions: XOR float chunks, histogram chunks without start
    // timestamps (EnableHistogramSTEncoding false).
    let path = dir("default-encodings");
    let options = DbOptions {
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    for scrape in 0..600 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "f")], scrape * 15_000, scrape as f64)?;
        app.append_histogram(
            None,
            &[("__name__", "h")],
            scrape * 15_000,
            prometheus_tsdb::Histogram::default(),
        )?;
        app.commit()?;
    }
    drop(db);
    // chunks_head: an 8-byte header, then series ref, min and max time,
    // encoding, uvarint length, data and CRC32 per chunk.
    let file = std::fs::read(path.join("chunks_head/000001"))?;
    let mut encodings = std::collections::BTreeSet::new();
    let mut at = 8;
    while at + 25 <= file.len() && file[at..at + 25].iter().any(|&b| b != 0) {
        encodings.insert(file[at + 24]);
        let (mut length, mut shift, mut next) = (0usize, 0, at + 25);
        loop {
            let byte = file[next];
            next += 1;
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        at = next + length + 4;
    }
    assert_eq!(encodings, std::collections::BTreeSet::from([1, 2]));
    Ok(())
}

#[test]
fn views_after_every_commit_read_exactly_the_committed_samples() -> Result<()> {
    // Views share the open chunk's bytes with the head; every view must decode
    // what was committed before it, across chunk cuts and buffer growth, in
    // both float encodings, and keep it while later commits append.
    for (encoding, st) in [
        (FloatChunkEncoding::Xor, false),
        (FloatChunkEncoding::Xor2, false),
        (FloatChunkEncoding::Xor2, true),
    ] {
        let path = dir(&format!("view-every-commit-{encoding:?}-{st}"));
        let mut options = DbOptions {
            auto_compaction: false,
            store_start_timestamps: st,
            ..Default::default()
        };
        options.replay.float_chunk_encoding = encoding;
        let db = Db::open_with_options(&path, options)?;
        let mut expected: Vec<(i64, Option<i64>, u64)> = Vec::new();
        let mut kept = Vec::new();
        for scrape in 0..400i64 {
            let mut app = db.appender();
            // Irregular values and intervals grow the chunk unevenly.
            let t = scrape * 15_000 + (scrape * scrape) % 7;
            let value = (scrape as f64 * 1.37).sin() * 1e6 + scrape as f64;
            // Start timestamps that change now and then rewrite the XOR2
            // start timestamp header.
            let start = st.then_some(t - 1_000 - (scrape / 50) * 7);
            app.append_sample(
                None,
                &[("__name__", "m")],
                Sample {
                    timestamp: t,
                    start_timestamp: start,
                    value: SampleValue::Float(value),
                },
            )?;
            app.commit()?;
            expected.push((t, start, value.to_bits()));
            let view = db.view()?;
            assert_eq!(dump(&view)?[0].1, expected, "view after scrape {scrape}");
            if scrape % 37 == 0 {
                kept.push((view, expected.clone()));
            }
        }
        for (view, samples) in &kept {
            assert_eq!(&dump(view)?[0].1, samples);
        }
    }
    Ok(())
}

#[test]
fn views_list_series_in_label_order_whatever_the_creation_order() -> Result<()> {
    let path = dir("creation-order");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    // Descending, then interleaved, across views that merge new series.
    let mut created = Vec::new();
    for round in 0..4i64 {
        let mut app = db.appender();
        for i in (0..300i64).rev() {
            let name = format!("{:04}", i * 4 + (3 - round));
            app.append(
                None,
                &[("__name__", "m"), ("s", name.as_str())],
                1_000 + round,
                1.0,
            )?;
            created.push(name);
        }
        app.commit()?;
        let names: Vec<String> = dump(&db.view()?)?
            .into_iter()
            .map(|(labels, _)| labels[1].1.clone())
            .collect();
        let mut expected = created.clone();
        expected.sort();
        assert_eq!(names, expected, "round {round}");
    }
    Ok(())
}

fn exemplar_db(path: &std::path::Path) -> Result<Db> {
    let defaults = DbOptions::default();
    Db::open_with_options(
        path,
        DbOptions {
            replay: ReplayOptions {
                max_exemplars: 16,
                ..defaults.replay.clone()
            },
            auto_compaction: false,
            ..defaults
        },
    )
}

// Appends and commits one exemplar to series `{__name__="m", s=<series>}`.
fn add_exemplar(db: &Db, series: &str, timestamp: i64, value: f64, has_ts: bool) -> Result<()> {
    let mut app = db.appender();
    app.append_exemplar(
        None,
        &[("__name__", "m"), ("s", series)],
        prometheus_tsdb::Exemplar {
            labels: vec![("trace".into(), "a".into())],
            timestamp,
            value,
            has_timestamp: has_ts,
        },
    )?;
    app.commit()
}

type ExemplarDump = Vec<(String, Vec<(i64, u64, bool)>)>;

fn exemplar_dump(db: &Tsdb) -> Result<ExemplarDump> {
    let query = db.exemplar_querier(i64::MIN..i64::MAX)?;
    let groups: [&[prometheus_tsdb::Matcher]; 1] = [&[]];
    let mut out = Vec::new();
    for result in query.select(&groups)? {
        let result = result?;
        let series = result
            .labels()
            .find(|l| l.name == "s")
            .map_or(String::new(), |l| l.value.to_owned());
        let exemplars = result
            .exemplars()
            .iter()
            .map(|e| (e.timestamp, e.value.to_bits(), e.has_timestamp))
            .collect();
        out.push((series, exemplars));
    }
    out.sort();
    Ok(out)
}

fn wal_exemplars(path: &std::path::Path) -> Result<usize> {
    Ok(records(&path.join("wal"))?
        .iter()
        .map(|record| match record {
            WalRecord::Exemplars(exemplars) => exemplars.len(),
            _ => 0,
        })
        .sum())
}

// Go `Exemplar.Equals` decides duplicates at append and at commit alike:
// timestamps count only when one is explicit, and values compare as floats.
#[test]
fn exemplar_duplicates_follow_go_equals() -> Result<()> {
    let path = dir("exemplar-equals");
    let db = exemplar_db(&path)?;
    let mut app = db.appender();
    for series in ["explicit", "implicit", "nan", "zero"] {
        app.append(None, &[("__name__", "m"), ("s", series)], 0, 0.0)?;
    }
    app.commit()?;
    // Explicit timestamps keep equal exemplars at other times apart.
    add_exemplar(&db, "explicit", 100, 1.0, true)?;
    add_exemplar(&db, "explicit", 200, 1.0, true)?;
    // Without one, a scrape repeating the exemplar is a duplicate.
    add_exemplar(&db, "implicit", 100, 1.0, false)?;
    add_exemplar(&db, "implicit", 200, 1.0, false)?;
    // NaN equals nothing, and -0.0 equals 0.0.
    add_exemplar(&db, "nan", 100, f64::NAN, true)?;
    add_exemplar(&db, "nan", 100, f64::NAN, true)?;
    add_exemplar(&db, "zero", 100, 0.0, false)?;
    add_exemplar(&db, "zero", 100, -0.0, false)?;
    let one = 1f64.to_bits();
    let nan = f64::NAN.to_bits();
    assert_eq!(
        exemplar_dump(&db.view()?)?,
        [
            ("explicit".into(), vec![(100, one, true), (200, one, true)]),
            ("implicit".into(), vec![(100, one, false)]),
            ("nan".into(), vec![(100, nan, true), (100, nan, true)]),
            ("zero".into(), vec![(100, 0, false)]),
        ]
    );
    // Duplicates are not logged.
    assert_eq!(wal_exemplars(&path)?, 6);
    Ok(())
}

// Go `ValidateExemplar` rejects repeated label names, and an empty name as a
// repeat of the empty start, before anything reaches the WAL.
#[test]
fn exemplars_with_repeated_or_empty_label_names_are_rejected() -> Result<()> {
    let path = dir("exemplar-label-names");
    let db = exemplar_db(&path)?;
    let series = [("__name__", "m")];
    let mut app = db.appender();
    app.append(None, &series, 0, 0.0)?;
    app.commit()?;
    let mut app = db.appender();
    for (labels, repeated) in [
        (vec![("trace", "x"), ("", "y")], ""),
        (vec![("a", "1"), ("a", "2")], "a"),
    ] {
        let error = app
            .append_exemplar(
                None,
                &series,
                prometheus_tsdb::Exemplar {
                    labels: labels
                        .into_iter()
                        .map(|(n, v)| (n.into(), v.into()))
                        .collect(),
                    timestamp: 100,
                    value: 1.0,
                    has_timestamp: true,
                },
            )
            .unwrap_err();
        assert!(
            matches!(error.kind(), ErrorKind::DuplicateLabelName(name) if name == repeated),
            "{error}"
        );
    }
    app.commit()?;
    assert_eq!(wal_exemplars(&path)?, 0);
    assert_eq!(exemplar_dump(&db.view()?)?, []);
    Ok(())
}

// Go's commitExemplars keeps exemplars before the head's minimum valid time;
// only WAL replay drops them.
#[test]
fn committed_exemplars_ignore_min_valid_time() -> Result<()> {
    const HOUR: i64 = 3_600_000;
    let path = dir("exemplar-min-valid-time");
    let db = exemplar_db(&path)?;
    let mut app = db.appender();
    for t in [0, 5 * HOUR] {
        app.append(None, &[("__name__", "m"), ("s", "a")], t, 1.0)?;
    }
    app.commit()?;
    db.compact()?;
    assert!(!db.store()?.blocks().is_empty());
    add_exemplar(&db, "a", 1000, 1.0, true)?;
    assert_eq!(
        exemplar_dump(&db.view()?)?,
        [("a".into(), vec![(1000, 1f64.to_bits(), true)])]
    );
    Ok(())
}

#[test]
fn series_records_above_64_mib_survive_reopen() -> Result<()> {
    let path = dir("large-records");
    // About 70 MB of label values, logged by one commit in one series record.
    let padding = "x".repeat(70_000);
    let values: Vec<String> = (0..1000).map(|i| format!("{i:04}{padding}")).collect();
    let db = Db::open(&path)?;
    let mut app = db.appender();
    for value in &values {
        app.append(None, &[("__name__", "big"), ("v", value)], 10, 1.0)?;
    }
    app.commit()?;
    drop(db);
    let mut reader =
        WalReader::with_max_record_bytes(WalSegmentsReader::open(path.join("wal"))?, usize::MAX);
    let largest = reader.try_fold(0, |largest, record| record.map(|r| r.len().max(largest)))?;
    assert!(largest > 64 << 20, "{largest}");
    // Go's wlog.Reader has no record cap: a Db reads back what it wrote.
    let db = Db::open(&path)?;
    let series = dump(&db.view()?)?;
    let reopened: Vec<&str> = series.iter().map(|s| s.0[1].1.as_str()).collect();
    assert_eq!(reopened, values);
    assert!(series.iter().all(|s| s.1 == [(10, None, 1f64.to_bits())]));
    Ok(())
}

// A metadata-only commit changes the metadata count that views report, so a
// live earlier view must not be reused for the next one (#59).
#[test]
fn view_after_metadata_commit_reports_new_metadata() -> Result<()> {
    let path = dir("view-metadata");
    let db = Db::open(&path)?;
    let labels = [("__name__", "up")];
    let mut appender = db.appender();
    appender.append(None, &labels, 1000, 1.0)?;
    appender.commit()?;
    let first = db.view()?;
    let before = first.replay_stats().metadata;
    let mut appender = db.appender();
    appender.update_metadata(
        None,
        &labels,
        prometheus_tsdb::Metadata {
            metric_type: 1,
            unit: String::new(),
            help: "help".into(),
        },
    )?;
    appender.commit()?;
    assert_eq!(db.view()?.replay_stats().metadata, before + 1);
    drop(first);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// `init_time` initializes the head time range on the first appended sample
// before commit (matching Go's `initTime`). `Db::view()` must not reuse an
// earlier live view with `time_range == None`, so views see the same range
// whether or not a prior view is alive (#59).
#[test]
fn view_after_init_time_reports_initialized_range_while_prior_view_lives() -> Result<()> {
    let path_live = dir("view-init-time-live");
    let db_live = Db::open(&path_live)?;
    let prior = db_live.view()?;
    assert_eq!(prior.head_reader().min_time(), None);
    assert_eq!(prior.head_reader().max_time(), None);
    let mut app_live = db_live.appender();
    app_live.append(None, &[("__name__", "up")], 1000, 1.0)?;
    // Take a second view while `prior` is still alive and before commit.
    let while_live = db_live.view()?;
    assert_eq!(prior.head_reader().min_time(), None);
    assert_eq!(prior.head_reader().max_time(), None);
    assert_eq!(while_live.head_reader().min_time(), Some(1000));
    assert_eq!(while_live.head_reader().max_time(), Some(1000));

    // Compare with a database whose prior view was dropped before `init_time`.
    let path_dropped = dir("view-init-time-dropped");
    let db_dropped = Db::open(&path_dropped)?;
    drop(db_dropped.view()?);
    let mut app_dropped = db_dropped.appender();
    app_dropped.append(None, &[("__name__", "up")], 1000, 1.0)?;
    let after_drop = db_dropped.view()?;
    assert_eq!(
        (
            while_live.head_reader().min_time(),
            while_live.head_reader().max_time(),
        ),
        (
            after_drop.head_reader().min_time(),
            after_drop.head_reader().max_time(),
        ),
    );

    drop((app_live, while_live, prior, db_live));
    drop((app_dropped, after_drop, db_dropped));
    let _ = std::fs::remove_dir_all(&path_live);
    let _ = std::fs::remove_dir_all(&path_dropped);
    Ok(())
}

fn encodings(db: &Tsdb) -> Result<Vec<(i64, i64, u8)>> {
    let query = db.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        for chunk in series?.chunks()? {
            let chunk = chunk?;
            out.push((chunk.min_time, chunk.max_time, chunk.chunk.encoding()));
        }
    }
    Ok(out)
}

#[test]
fn default_tsdb_open_encodes_floats_like_a_db_view() -> Result<()> {
    // Go DefaultOptions uses XOR, as DbOptions does: Tsdb::open must replay
    // and merge float chunks with it too, not with XOR2.
    assert_eq!(
        ReplayOptions::default().float_chunk_encoding,
        FloatChunkEncoding::Xor
    );
    const HOUR: i64 = 3_600_000;
    let path = dir("default-encoding");
    let options = DbOptions {
        out_of_order_time_window_ms: 2 * HOUR,
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let labels = [("__name__", "a")];
    let mut r = None;
    for t in (0..7 * HOUR).step_by(60_000) {
        let mut app = db.appender();
        r = Some(app.append(r, &labels, t, t as f64)?);
        app.commit()?;
    }
    // Out-of-order compaction writes this sample to the block [4h, 6h),
    // which overlaps the in-order head: queries merge the two sources and
    // re-encode the overlap with the opening float encoding.
    let mut app = db.appender();
    app.append(r, &labels, 5 * HOUR + 30 * 60_000 + 30_000, -1.0)?;
    app.commit()?;
    db.compact()?;
    let overlapping = db
        .store()?
        .blocks()
        .iter()
        .any(|block| block.meta().min_time < 6 * HOUR && block.meta().max_time > 4 * HOUR);
    assert!(overlapping, "an out-of-order block over the head");
    let live = encodings(&db.view()?)?;
    drop(db);
    let reopened = encodings(&Tsdb::open(&path)?)?;
    let _ = std::fs::remove_dir_all(&path);
    assert!(!live.is_empty());
    assert!(
        live.iter().all(|&(_, _, encoding)| encoding == 1),
        "{live:?}"
    );
    assert_eq!(reopened, live);
    Ok(())
}

#[test]
fn wal_segment_size_above_isize_max_does_not_overflow() -> Result<()> {
    // The free space of a segment overflowed isize for such sizes.
    let path = dir("huge-segment");
    let options = DbOptions {
        wal_segment_size: usize::MAX,
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 100, 1.0)?;
    app.commit()?;
    let live = dump(&db.view()?)?;
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn out_of_order_float_staleness_marker_follows_the_histogram_type() -> Result<()> {
    // Go `commitFloats` types a float staleness marker by the series' newest
    // in-order value before placing it, so an out-of-order marker on a
    // histogram series is stored and logged to the WBL as a histogram.
    let path = dir("ooo-stale");
    let options = DbOptions {
        out_of_order_time_window_ms: 1000,
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let labels = [("__name__", "h")];
    let mut app = db.appender();
    let histogram = prometheus_tsdb::Histogram::default();
    let r = app.append_histogram(None, &labels, 100, histogram)?;
    app.commit()?;
    let mut app = db.appender();
    app.append(Some(r), &labels, 50, f64::from_bits(0x7ff0_0000_0000_0002))?;
    app.commit()?;
    // Timestamp, whether the value is an integer histogram, and staleness.
    let kinds = |db: &Tsdb| -> Result<Vec<(i64, bool, bool)>> {
        let mut out = Vec::new();
        for series in db.querier(i64::MIN..i64::MAX)?.select(&[])? {
            for sample in series?.samples()? {
                let sample = sample?;
                let histogram = matches!(sample.value, SampleValue::Histogram(_));
                out.push((sample.timestamp, histogram, sample.value.is_stale()));
            }
        }
        Ok(out)
    };
    let expected = [(50, true, true), (100, true, false)];
    assert_eq!(kinds(&db.view()?)?, expected);
    drop(db);
    assert_eq!(kinds(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_file_cut_before_a_crash_is_deleted_and_reopening_succeeds() -> Result<()> {
    let path = dir("unwritten-head-file");
    std::fs::create_dir_all(path.join("chunks_head"))?;
    // A file cut just before a crash: preallocated, its magic still buffered.
    std::fs::write(path.join("chunks_head/000001"), vec![0; 128 * 1024])?;
    let options = DbOptions {
        head_chunks_mmap_interval: Some(std::time::Duration::ZERO),
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    // Deleted on opening, like Go's repairLastChunkFile.
    assert!(!path.join("chunks_head/000001").exists());
    for scrape in 0..400 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], scrape * 15_000, 1.0)?;
        app.commit()?;
    }
    let live = dump(&db.view()?)?;
    drop(db);
    // The writer reused the first name instead of cutting a file after the
    // one without magic, which the next opening would refuse.
    let mut names = Vec::new();
    for entry in std::fs::read_dir(path.join("chunks_head"))? {
        names.push(entry?.file_name().into_string().unwrap());
    }
    names.sort();
    assert_eq!(names, ["000001"]);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(dump(&db.view()?)?, live);
    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

// Session 1 of the stale-marker tests: one in-order sample, then 33
// out-of-order ones. The 33rd m-maps the first 32 into `000001` at 1:8 and
// logs that WBL marker before itself.
fn write_marked_out_of_order_chunk(path: &std::path::Path, options: &DbOptions) -> Result<()> {
    let labels = [("__name__", "m")];
    let db = Db::open_with_options(path, options.clone())?;
    let mut app = db.appender();
    app.append(None, &labels, 1_000_000, 0.0)?;
    app.commit()?;
    for i in 0..33 {
        let mut app = db.appender();
        app.append(None, &labels, 1_000 + i, i as f64)?;
        app.commit()?;
    }
    Ok(())
}

// In-order chunks into the new `000001`, past the old marker's reference.
fn write_in_order_chunks(db: &Db) -> Result<()> {
    for scrape in 1..=300 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000_000 + scrape * 15_000, 1.0)?;
        app.commit()?;
    }
    Ok(())
}

fn stale_marker_options() -> DbOptions {
    DbOptions {
        out_of_order_time_window_ms: 1_000_000,
        auto_compaction: false,
        ..Default::default()
    }
}

// Lose the newest head file the way a crash does: its magic never written.
fn zero_head_file_magic(path: &std::path::Path) -> Result<()> {
    let file = path.join("chunks_head").join("000001");
    let mut bytes = std::fs::read(&file)?;
    bytes[..4].fill(0);
    std::fs::write(&file, &bytes)?;
    Ok(())
}

#[test]
fn stale_wbl_marker_into_a_reused_head_file_keeps_out_of_order_samples() -> Result<()> {
    // A lost newest head file, here with a zero magic, is deleted and its
    // sequence reused. Like Go's replay, the opening m-maps the 32 samples
    // it seals again, at 1:8 in the new 000001, so the old marker 1:8 names
    // a chunk holding them at the next opening (#139). Go keeps all 34.
    let path = dir("stale-marker");
    let options = stale_marker_options();
    write_marked_out_of_order_chunk(&path, &options)?;
    zero_head_file_magic(&path)?;
    let file = path.join("chunks_head").join("000001");

    let db = Db::open_with_options(&path, options.clone())?;
    // Written by the opening, before any in-order chunk.
    assert!(file.exists());
    assert_eq!(dump(&db.view()?)?[0].1.len(), 34);
    write_in_order_chunks(&db)?;
    let live = dump(&db.view()?)?;
    assert_eq!(live[0].1.len(), 334);
    drop(db);
    assert!(file.exists());

    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(dump(&db.view()?)?, live);
    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn writable_open_deletes_outdated_chunk_snapshots_like_go() -> Result<()> {
    // Go's Head.Init deletes every chunk snapshot when the WAL ends before
    // the newest one. Kept, it loads once the WAL reaches segment 3, and
    // replay skips segments 0 to 2 (#133).
    let path = dir("outdated-snapshot");
    let options = DbOptions {
        auto_compaction: false,
        replay: ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let snapshot = path.join("chunk_snapshot.000003.0000000000");
    std::fs::create_dir_all(&snapshot)?;
    std::fs::write(snapshot.join("00000000"), [])?;
    // Readers only ignore it.
    let status = Tsdb::open_with_options(&path, options.replay.clone())?
        .replay_stats()
        .chunk_snapshot
        .as_ref()
        .map(|stats| stats.status);
    assert_eq!(status, Some(prometheus_tsdb::ChunkSnapshotStatus::Outdated));
    assert!(snapshot.exists());
    // Each opening writes one sample to a new segment.
    for session in 0..5 {
        let db = Db::open_with_options(&path, options.clone())?;
        assert!(!snapshot.exists());
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], session * 1000, 1.0)?;
        app.commit()?;
    }
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(dump(&db.view()?)?[0].1.len(), 5);
    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

// Go `DB.Open` removes `isTmpDir` entries and temporary checkpoints from the
// data directory and `wal/`, and keeps everything else.
#[test]
fn open_removes_temporary_directories_like_go() -> Result<()> {
    let path = dir("tmp-dirs");
    let ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let removed = [
        format!("{ulid}.tmp"),
        format!("{ulid}.tmp-for-creation"),
        format!("{ulid}.tmp-for-deletion"),
        "chunk_snapshot.000001.0000000000.tmp".to_owned(),
        "wal/checkpoint.00000001.tmp".to_owned(),
        format!("wal/{ulid}.tmp-for-creation"),
    ];
    let kept = ["notes.tmp-for-creation".to_owned(), format!("{ulid}.tmp2")];
    for name in removed.iter().chain(&kept) {
        std::fs::create_dir_all(path.join(name).join("inner"))?;
    }
    // Temporary checkpoints go even as files; other temporary names only
    // as directories.
    std::fs::write(path.join("checkpoint.00000003.tmp"), b"x")?;
    let kept_file = path.join("01BX5ZZKBKACTAV9WEVGEMMVRZ.tmp");
    std::fs::write(&kept_file, b"x")?;

    let db = Db::open(&path)?;
    drop(db);
    for name in &removed {
        assert!(!path.join(name).exists(), "{name} was kept");
    }
    assert!(!path.join("checkpoint.00000003.tmp").exists());
    for name in &kept {
        assert!(path.join(name).is_dir(), "{name} was removed");
    }
    assert!(kept_file.is_file());
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn commit_with_stats_reports_duplicate_conflicts_and_aggregates_per_series() -> Result<()> {
    let path = dir("commit-stats-conflict");
    let db = Db::open(&path)?;

    // Empty commit reports zero stats.
    let empty_stats = db.appender().commit_with_stats()?;
    assert_eq!(empty_stats, prometheus_tsdb::CommitStats::default());
    assert_eq!(empty_stats.total_dropped(), 0);

    let mut app1 = db.appender();
    let mut app2 = db.appender();
    let r = app1.append(None, &[("__name__", "m"), ("job", "a")], 1000, 1.0)?;
    // Second appender queues two conflicting samples at timestamp 1000 before app1 commits.
    app2.append(Some(r), &[("__name__", "m"), ("job", "a")], 1000, 2.0)?;
    app2.append(Some(r), &[("__name__", "m"), ("job", "a")], 1000, 3.0)?;

    let stats1 = app1.commit_with_stats()?;
    assert_eq!(stats1.total_dropped(), 0);

    let stats2 = app2.commit_with_stats()?;
    assert_eq!(stats2.discarded_samples.total_different_value(), 2);
    assert_eq!(stats2.discarded_samples.total_same_value(), 0);
    assert_eq!(stats2.out_of_order, 0);
    assert_eq!(stats2.out_of_bounds, 0);
    assert_eq!(stats2.too_old, 0);
    assert_eq!(stats2.total_dropped(), 2);
    assert_eq!(
        stats2.discarded_samples.same_timestamp_different_value,
        vec![prometheus_tsdb::DiscardedSeriesSamples {
            reference: r,
            labels: vec![
                ("__name__".to_owned(), "m".to_owned()),
                ("job".to_owned(), "a".to_owned()),
            ],
            count: 2,
        }]
    );

    // First sample's value won.
    let samples = &dump(&db.view()?)?[0].1;
    assert_eq!(samples, &[(1000, None, 1.0_f64.to_bits())]);

    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn commit_with_stats_reports_exact_and_out_of_order_duplicates() -> Result<()> {
    let path = dir("commit-stats-dup-ooo");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 10_000,
            auto_compaction: false,
            ..Default::default()
        },
    )?;

    let mut init = db.appender();
    let r = init.append(None, &[("__name__", "m")], 2000, 10.0)?;
    init.commit()?;

    // In-order exact duplicate at t=2000.
    let mut dup_in_order = db.appender();
    dup_in_order.append(Some(r), &[("__name__", "m")], 2000, 10.0)?;
    let in_order_stats = dup_in_order.commit_with_stats()?;
    assert_eq!(in_order_stats.discarded_samples.total_same_value(), 1);
    assert_eq!(in_order_stats.discarded_samples.total_different_value(), 0);
    assert_eq!(
        in_order_stats.discarded_samples.same_timestamp_same_value,
        vec![prometheus_tsdb::DiscardedSeriesSamples {
            reference: r,
            labels: vec![("__name__".to_owned(), "m".to_owned())],
            count: 1,
        }]
    );

    // Seed active OOO chunk with t=1500 -> 5.0 and t=1600 -> 6.0.
    let mut ooo_seed = db.appender();
    ooo_seed.append(Some(r), &[("__name__", "m")], 1500, 5.0)?;
    ooo_seed.append(Some(r), &[("__name__", "m")], 1600, 6.0)?;
    assert_eq!(ooo_seed.commit_with_stats()?.total_dropped(), 0);

    // Active OOO chunk exact duplicate (t=1500, 5.0) and conflict (t=1600, 99.0).
    let mut ooo_dup = db.appender();
    ooo_dup.append(Some(r), &[("__name__", "m")], 1500, 5.0)?;
    ooo_dup.append(Some(r), &[("__name__", "m")], 1600, 99.0)?;
    let ooo_stats = ooo_dup.commit_with_stats()?;
    assert_eq!(ooo_stats.discarded_samples.total_same_value(), 1);
    assert_eq!(ooo_stats.discarded_samples.total_different_value(), 1);
    assert_eq!(ooo_stats.total_dropped(), 2);

    // Stored OOO samples keep their original values.
    let samples = &dump(&db.view()?)?[0].1;
    assert_eq!(
        samples,
        &[
            (1500, None, 5.0_f64.to_bits()),
            (1600, None, 6.0_f64.to_bits()),
            (2000, None, 10.0_f64.to_bits()),
        ]
    );

    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn commit_with_stats_reports_commit_time_out_of_order_and_too_old() -> Result<()> {
    // 1. OutOfOrderSample at commit time when OOO window is 0.
    let path_ooo = dir("commit-stats-ooo-reject");
    let db = Db::open_with_options(
        &path_ooo,
        DbOptions {
            out_of_order_time_window_ms: 0,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app1 = db.appender();
    let r = app1.append(None, &[("__name__", "m")], 1000, 1.0)?;
    app1.commit()?;

    let mut slow = db.appender();
    let mut fast = db.appender();
    slow.append(Some(r), &[("__name__", "m")], 2000, 2.0)?;
    fast.append(Some(r), &[("__name__", "m")], 3000, 3.0)?;
    fast.commit()?;

    let slow_stats = slow.commit_with_stats()?;
    assert_eq!(slow_stats.out_of_order, 1);
    assert_eq!(slow_stats.out_of_bounds, 0);
    assert_eq!(slow_stats.too_old, 0);
    assert_eq!(slow_stats.total_dropped(), 1);
    drop(db);
    std::fs::remove_dir_all(&path_ooo)?;

    // 2. TooOldSample at commit time when 0 < window < chunk_range / 2.
    let path_old = dir("commit-stats-too-old-reject");
    let db = Db::open_with_options(
        &path_old,
        DbOptions {
            min_block_duration_ms: 100_000,
            max_block_duration_ms: 100_000,
            out_of_order_time_window_ms: 1_000,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    // Establish head_max = 100_000 (min_valid = 50_000, ooo floor = 99_000).
    let mut seed = db.appender();
    seed.append(None, &[("__name__", "other")], 100_000, 1.0)?;
    seed.commit()?;

    // Both appenders capture min_valid = 50_000, head_max = 100_000, window = 1_000.
    // Series "m" has no samples yet, so t=60_000 is in-order at append time
    // (>= min_valid) but below head_max - window (99_000).
    let mut slow = db.appender();
    let mut fast = db.appender();
    let r = slow.append(None, &[("__name__", "m")], 60_000, 1.0)?;
    fast.append(Some(r), &[("__name__", "m")], 70_000, 2.0)?;
    fast.commit()?;

    let slow_stats = slow.commit_with_stats()?;
    assert_eq!(slow_stats.too_old, 1);
    assert_eq!(slow_stats.out_of_order, 0);
    assert_eq!(slow_stats.out_of_bounds, 0);
    assert_eq!(slow_stats.total_dropped(), 1);

    drop(db);
    std::fs::remove_dir_all(&path_old)?;
    Ok(())
}

#[test]
fn st_zero_sample_appends_zero_before_sample_and_survives_reopen() -> Result<()> {
    // Default (disabled) does not inject a zero sample.
    let path_off = dir("st-zero-off");
    let db_off = Db::open(&path_off)?;
    let mut app = db_off.appender();
    app.append_sample(
        None,
        &[("__name__", "c")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_999),
            value: SampleValue::Float(5.0),
        },
    )?;
    app.commit()?;
    assert_eq!(
        dump(&db_off.view()?)?[0].1,
        vec![(10_000, None, 5.0_f64.to_bits())]
    );
    drop(db_off);
    std::fs::remove_dir_all(&path_off)?;

    // Enabled with store_start_timestamps = false: injects 0.0 at st, drops ST on stored samples.
    let path = dir("st-zero-on");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            enable_start_timestamp_zero_sample: true,
            store_start_timestamps: false,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    app.append_sample(
        None,
        &[("__name__", "c")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_999),
            value: SampleValue::Float(5.0),
        },
    )?;
    app.commit()?;

    let expected = vec![
        (9_999, None, 0.0_f64.to_bits()),
        (10_000, None, 5.0_f64.to_bits()),
    ];
    assert_eq!(dump(&db.view()?)?[0].1, expected);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?[0].1, expected);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn st_zero_sample_skips_invalid_out_of_order_and_stale_cases() -> Result<()> {
    const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
    let path = dir("st-zero-skips");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: 100_000,
            max_block_duration_ms: 100_000,
            out_of_order_time_window_ms: 100_000,
            enable_start_timestamp_zero_sample: true,
            auto_compaction: false,
            ..Default::default()
        },
    )?;

    // Fresh series with start_timestamp: Some(0) (Go's unknown-ST sentinel)
    // must not synthesize a sample at t = 0 even when 0 >= min_valid.
    let path_zero = dir("st-zero-sentinel");
    let db_zero = Db::open_with_options(
        &path_zero,
        DbOptions {
            min_block_duration_ms: 100_000,
            max_block_duration_ms: 100_000,
            enable_start_timestamp_zero_sample: true,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app_zero = db_zero.appender();
    app_zero.append_sample(
        None,
        &[("__name__", "fresh_zero_st")],
        Sample {
            timestamp: 100,
            start_timestamp: Some(0),
            value: SampleValue::Float(1.0),
        },
    )?;
    app_zero.commit()?;
    assert_eq!(
        dump(&db_zero.view()?)?[0].1,
        vec![(100, None, 1.0_f64.to_bits())]
    );
    drop(db_zero);
    std::fs::remove_dir_all(&path_zero)?;

    // First sample establishes head_max = 100_000, min_valid = 50_000.
    // st == t and st > t are skipped without failing the real sample.
    let mut app = db.appender();
    let r = app.append_sample(
        None,
        &[("__name__", "c")],
        Sample {
            timestamp: 100_000,
            start_timestamp: Some(100_000),
            value: SampleValue::Float(1.0),
        },
    )?;
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_005,
            start_timestamp: Some(100_006),
            value: SampleValue::Float(2.0),
        },
    )?;
    // st < min_valid (50_000) is skipped.
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_010,
            start_timestamp: Some(10_000),
            value: SampleValue::Float(3.0),
        },
    )?;
    app.commit()?;

    // Even with OOO window > 0, st <= committed newest (100_010) is skipped.
    let mut app = db.appender();
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_050,
            start_timestamp: Some(100_005),
            value: SampleValue::Float(4.0),
        },
    )?;
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_060,
            start_timestamp: Some(100_010),
            value: SampleValue::Float(5.0),
        },
    )?;
    // Counter reset inside the batch: st = 100_065 injects one zero, and the
    // second sample in the same batch with the same st = 100_065 does not
    // inject a duplicate OOO zero.
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_070,
            start_timestamp: Some(100_065),
            value: SampleValue::Float(1.0),
        },
    )?;
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_080,
            start_timestamp: Some(100_065),
            value: SampleValue::Float(2.0),
        },
    )?;
    // Stale NaN skips ST zero sample.
    app.append_sample(
        Some(r),
        &[("__name__", "c")],
        Sample {
            timestamp: 100_090,
            start_timestamp: Some(100_085),
            value: SampleValue::Float(f64::from_bits(STALE_NAN_BITS)),
        },
    )?;
    let stats = app.commit_with_stats()?;
    assert_eq!(stats.total_dropped(), 0);

    let expected = vec![
        (100_000, None, 1.0_f64.to_bits()),
        (100_005, None, 2.0_f64.to_bits()),
        (100_010, None, 3.0_f64.to_bits()),
        (100_050, None, 4.0_f64.to_bits()),
        (100_060, None, 5.0_f64.to_bits()),
        (100_065, None, 0.0_f64.to_bits()),
        (100_070, None, 1.0_f64.to_bits()),
        (100_080, None, 2.0_f64.to_bits()),
        (100_090, None, STALE_NAN_BITS),
    ];
    assert_eq!(dump(&db.view()?)?[0].1, expected);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?[0].1, expected);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn st_zero_sample_histograms_and_float_histograms_skip_gauges() -> Result<()> {
    use prometheus_tsdb::{CounterResetHint, FloatHistogram, Histogram, Span};

    let path = dir("st-zero-histograms");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            enable_start_timestamp_zero_sample: true,
            auto_compaction: false,
            ..Default::default()
        },
    )?;

    let counter_h = Histogram {
        counter_reset_hint: CounterResetHint::Unknown,
        schema: 2,
        zero_threshold: 0.001,
        zero_count: 1,
        count: 3,
        sum: 4.5,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![2],
        ..Default::default()
    };
    let custom_h = Histogram {
        counter_reset_hint: CounterResetHint::NotReset,
        schema: -53,
        count: 2,
        sum: 3.0,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![2],
        custom_values: vec![1.0, 5.0],
        ..Default::default()
    };
    let counter_fh = FloatHistogram {
        counter_reset_hint: CounterResetHint::Unknown,
        schema: 1,
        zero_threshold: 0.01,
        zero_count: 1.5,
        count: 3.5,
        sum: 6.25,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![2.0],
        ..Default::default()
    };
    let gauge_h = Histogram {
        counter_reset_hint: CounterResetHint::Gauge,
        ..counter_h.clone()
    };
    let gauge_fh = FloatHistogram {
        counter_reset_hint: CounterResetHint::Gauge,
        ..counter_fh.clone()
    };

    let mut app = db.appender();
    app.append_sample(
        None,
        &[("__name__", "h_counter")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_500),
            value: SampleValue::Histogram(Box::new(counter_h)),
        },
    )?;
    app.append_sample(
        None,
        &[("__name__", "h_custom")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_500),
            value: SampleValue::Histogram(Box::new(custom_h)),
        },
    )?;
    app.append_sample(
        None,
        &[("__name__", "fh_counter")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_500),
            value: SampleValue::FloatHistogram(Box::new(counter_fh)),
        },
    )?;
    app.append_sample(
        None,
        &[("__name__", "h_gauge")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_500),
            value: SampleValue::Histogram(Box::new(gauge_h)),
        },
    )?;
    app.append_sample(
        None,
        &[("__name__", "fh_gauge")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_500),
            value: SampleValue::FloatHistogram(Box::new(gauge_fh)),
        },
    )?;
    app.commit()?;

    let check = |tsdb: &Tsdb| -> Result<()> {
        let query = tsdb.querier(0..20_000)?;
        let mut by_name = std::collections::BTreeMap::new();
        for series in query.select(&[])? {
            let series = series?;
            let name = series
                .labels()
                .iter()
                .find(|l| l.name == "__name__")
                .unwrap()
                .value
                .to_owned();
            let samples: Vec<_> = series.samples()?.collect::<Result<_>>()?;
            by_name.insert(name, samples);
        }

        let h_samples = &by_name["h_counter"];
        assert_eq!(h_samples.len(), 2);
        assert_eq!(h_samples[0].timestamp, 9_500);
        let SampleValue::Histogram(z) = &h_samples[0].value else {
            panic!("expected histogram zero sample");
        };
        assert_eq!(z.schema, 2);
        assert_eq!(z.zero_threshold, 0.001);
        assert_eq!(z.zero_count, 0);
        assert_eq!(z.count, 0);
        assert_eq!(z.sum, 0.0);
        assert!(z.positive_buckets.iter().all(|&b| b == 0));
        assert_eq!(h_samples[1].timestamp, 10_000);

        let custom_samples = &by_name["h_custom"];
        assert_eq!(custom_samples.len(), 2);
        assert_eq!(custom_samples[0].timestamp, 9_500);
        let SampleValue::Histogram(zc) = &custom_samples[0].value else {
            panic!("expected custom histogram zero sample");
        };
        assert_eq!(zc.schema, -53);
        assert_eq!(zc.custom_values, vec![1.0, 5.0]);
        assert_eq!(zc.count, 0);
        assert_eq!(zc.sum, 0.0);

        let fh_samples = &by_name["fh_counter"];
        assert_eq!(fh_samples.len(), 2);
        assert_eq!(fh_samples[0].timestamp, 9_500);
        let SampleValue::FloatHistogram(zf) = &fh_samples[0].value else {
            panic!("expected float histogram zero sample");
        };
        assert_eq!(zf.schema, 1);
        assert_eq!(zf.zero_threshold, 0.01);
        assert_eq!(zf.zero_count, 0.0);
        assert_eq!(zf.count, 0.0);
        assert_eq!(zf.sum, 0.0);
        assert!(zf.positive_buckets.iter().all(|&b| b == 0.0));
        assert_eq!(fh_samples[1].timestamp, 10_000);

        // Gauge histograms must not get a synthetic zero sample.
        assert_eq!(by_name["h_gauge"].len(), 1);
        assert_eq!(by_name["h_gauge"][0].timestamp, 10_000);
        assert_eq!(by_name["fh_gauge"].len(), 1);
        assert_eq!(by_name["fh_gauge"][0].timestamp, 10_000);
        Ok(())
    };

    check(&db.view()?)?;
    drop(db);
    check(&Tsdb::open(&path)?)?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn st_zero_sample_with_xor2_start_timestamp_storage() -> Result<()> {
    let path = dir("st-zero-xor2");
    let replay = ReplayOptions {
        float_chunk_encoding: FloatChunkEncoding::Xor2,
        ..ReplayOptions::default()
    };
    let db = Db::open_with_options(
        &path,
        DbOptions {
            replay: replay.clone(),
            store_start_timestamps: true,
            enable_start_timestamp_zero_sample: true,
            auto_compaction: false,
            ..Default::default()
        },
    )?;

    let mut app = db.appender();
    app.append_sample(
        None,
        &[("__name__", "c")],
        Sample {
            timestamp: 10_000,
            start_timestamp: Some(9_999),
            value: SampleValue::Float(7.0),
        },
    )?;
    app.commit()?;

    let expected = vec![
        (9_999, Some(9_999), 0.0_f64.to_bits()),
        (10_000, Some(9_999), 7.0_f64.to_bits()),
    ];
    assert_eq!(dump(&db.view()?)?[0].1, expected);
    drop(db);
    assert_eq!(
        dump(&Tsdb::open_with_options(&path, replay)?)?[0].1,
        expected
    );
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn st_zero_sample_interleaved_commit_does_not_enter_ooo_or_displace_real_sample() -> Result<()> {
    let path = dir("st-zero-interleaved-ooo");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 1_000,
            enable_start_timestamp_zero_sample: true,
            auto_compaction: false,
            ..Default::default()
        },
    )?;

    let mut app1 = db.appender();
    let r = app1.append_sample(
        None,
        &[("__name__", "c")],
        Sample {
            timestamp: 400,
            start_timestamp: Some(200),
            value: SampleValue::Float(10.0),
        },
    )?;

    // Another appender commits 300 before app1 commits, making app1's
    // synthetic zero at 200 out of order.
    let mut app2 = db.appender();
    app2.append(Some(r), &[("__name__", "c")], 300, 5.0)?;
    app2.commit()?;

    // app1's synthetic zero at 200 must be dropped rather than entering OOO.
    let stats1 = app1.commit_with_stats()?;
    assert_eq!(stats1.total_dropped(), 0);
    assert_eq!(
        dump(&db.view()?)?[0].1,
        vec![
            (300, None, 5.0_f64.to_bits()),
            (400, None, 10.0_f64.to_bits()),
        ]
    );

    // A subsequent real OOO sample at 200 must succeed without conflict.
    let mut app3 = db.appender();
    app3.append(Some(r), &[("__name__", "c")], 200, 99.0)?;
    let stats3 = app3.commit_with_stats()?;
    assert_eq!(stats3.total_dropped(), 0);

    let expected = vec![
        (200, None, 99.0_f64.to_bits()),
        (300, None, 5.0_f64.to_bits()),
        (400, None, 10.0_f64.to_bits()),
    ];
    assert_eq!(dump(&db.view()?)?[0].1, expected);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?[0].1, expected);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn commit_with_stats_counts_identical_histogram_stale_markers_as_exact_duplicates() -> Result<()> {
    use prometheus_tsdb::{Histogram, Span};
    const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

    let path = dir("commit-stats-hist-stale");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;

    let mut seed = db.appender();
    let r = seed.append_histogram(
        None,
        &[("__name__", "h")],
        1000,
        Histogram {
            schema: 0,
            count: 1,
            sum: 2.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        },
    )?;
    seed.commit()?;

    // Two concurrent appenders queue the same float stale marker at t=2000.
    let stale = f64::from_bits(STALE_NAN_BITS);
    let mut app1 = db.appender();
    let mut app2 = db.appender();
    app1.append(Some(r), &[("__name__", "h")], 2000, stale)?;
    app2.append(Some(r), &[("__name__", "h")], 2000, stale)?;

    assert_eq!(app1.commit_with_stats()?.total_dropped(), 0);
    let stats2 = app2.commit_with_stats()?;
    assert_eq!(stats2.discarded_samples.total_same_value(), 1);
    assert_eq!(stats2.discarded_samples.total_different_value(), 0);
    assert_eq!(stats2.total_dropped(), 1);

    drop(db);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn zstd_wal_wbl_and_checkpoint_round_trip() -> Result<()> {
    const HOUR: i64 = 3_600_000;
    const ZSTD_FLAG: u8 = 0x10;

    fn has_zstd_record(dir: &std::path::Path) -> bool {
        let Ok(segments) = prometheus_tsdb::wal_segment_refs(dir) else {
            return false;
        };
        for seg in segments {
            let bytes = std::fs::read(&seg.path).unwrap();
            let mut pos = 0;
            while pos < bytes.len() {
                let page_rem = 32 * 1024 - (pos % (32 * 1024));
                let first = bytes[pos];
                if first == 0 {
                    pos += page_rem;
                    continue;
                }
                if first & 0x18 == ZSTD_FLAG {
                    return true;
                }
                let len = u16::from_be_bytes([bytes[pos + 1], bytes[pos + 2]]) as usize;
                pos += 7 + len;
            }
        }
        false
    }

    let path = dir("zstd-round-trip");
    let opts = DbOptions {
        wal_compression: WalCompression::Zstd,
        wal_segment_size: 32 * 1024,
        out_of_order_time_window_ms: 4 * HOUR,
        auto_compaction: false,
        head_chunks_mmap_interval: None,
        replay: ReplayOptions {
            max_exemplars: 100,
            ..DbOptions::default().replay
        },
        ..DbOptions::default()
    };

    let expected_after_writes = {
        // Open across 4 sessions so WAL has enough segments for truncation to
        // write a checkpoint on compaction even with high Zstd compression.
        for session in 0..4 {
            let db = Db::open_with_options(&path, opts.clone())?;
            for step in 0..20 {
                let mut app = db.appender();
                let t = (session * 20 + step) * 3 * 60_000; // 0..4h across 4 sessions
                for i in 0..40 {
                    let label = format!("series_{i:03}");
                    app.append(None, &[("__name__", "metric"), ("s", &label)], t, i as f64)?;
                }
                app.commit()?;
            }
        }
        let db = Db::open_with_options(&path, opts.clone())?;
        // Append an exemplar and out-of-order samples (written to WBL).
        let mut app = db.appender();
        app.append_exemplar(
            None,
            &[("__name__", "metric"), ("s", "series_000")],
            prometheus_tsdb::Exemplar {
                labels: vec![("trace_id".to_owned(), "abc1234567890".to_owned())],
                timestamp: 3 * HOUR,
                value: 42.0,
                has_timestamp: true,
            },
        )?;
        for step in 0..5 {
            for i in 0..40 {
                let label = format!("series_{i:03}");
                app.append(
                    None,
                    &[("__name__", "metric"), ("s", &label)],
                    HOUR + 30_000 + step * 1_000,
                    99.0,
                )?;
            }
        }
        app.commit()?;

        // Delete a narrow time range (away from OOO samples) to exercise tombstone WAL records.
        db.delete(
            30 * 60_000..=35 * 60_000,
            &[prometheus_tsdb::Matcher::equal("s", "series_001")],
        )?;

        assert!(
            has_zstd_record(&path.join("wal")),
            "expected Zstd-flagged (0x10) WAL records on disk"
        );
        assert!(
            has_zstd_record(&path.join("wbl")),
            "expected Zstd-flagged (0x10) WBL records on disk"
        );

        // Compact head to write a block and produce a Zstd-compressed WAL checkpoint.
        db.compact()?;
        let checkpoint = prometheus_tsdb::last_wal_checkpoint(path.join("wal"))?
            .expect("expected WAL checkpoint after compaction");
        assert!(
            has_zstd_record(&checkpoint.path),
            "expected Zstd-flagged (0x10) records in WAL checkpoint"
        );

        // Append more samples + WBL data after compaction so replay reads both
        // the Zstd checkpoint, Zstd WAL segments, and Zstd WBL segments.
        let mut app = db.appender();
        for i in 0..40 {
            let label = format!("series_{i:03}");
            app.append(
                None,
                &[("__name__", "metric"), ("s", &label)],
                4 * HOUR + 60_000,
                200.0 + i as f64,
            )?;
            app.append(
                None,
                &[("__name__", "metric"), ("s", &label)],
                3 * HOUR + 45_000,
                300.0 + i as f64,
            )?;
        }
        app.commit()?;
        dump(&db.view()?)?
    };

    // Reopen with Tsdb, ReadOnlyDb, and Db and verify full round-trip fidelity.
    let tsdb = Tsdb::open_with_options(&path, opts.replay.clone())?;
    assert_eq!(dump(&tsdb)?, expected_after_writes);
    let ex_querier = tsdb.exemplar_querier(i64::MIN..i64::MAX)?;
    let ex_groups: [&[prometheus_tsdb::Matcher]; 1] = [&[]];
    let ex_count: usize = ex_querier
        .select(&ex_groups)?
        .map(|r| r.unwrap().exemplars().len())
        .sum();
    assert_eq!(ex_count, 1);
    drop(tsdb);

    let ro = prometheus_tsdb::ReadOnlyDb::open_with_options(&path, opts.replay.clone())?;
    let ro_query = ro.querier(i64::MIN..i64::MAX)?;
    let mut ro_dump = Vec::new();
    for series in ro_query.select(&[])? {
        let series = series?;
        let labels: Vec<(String, String)> = series
            .labels()
            .iter()
            .map(|label| (label.name.to_owned(), label.value.to_owned()))
            .collect();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float");
            };
            samples.push((sample.timestamp, sample.start_timestamp, value.to_bits()));
        }
        ro_dump.push((labels, samples));
    }
    assert_eq!(ro_dump, expected_after_writes);
    drop(ro_query);
    drop(ro);

    let reopened = Db::open_with_options(&path, opts)?;
    assert_eq!(dump(&reopened.view()?)?, expected_after_writes);
    drop(reopened);

    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn zstd_respects_small_max_record_bytes_on_reopen() -> Result<()> {
    let path = dir("zstd-small-max-record");
    let opts = DbOptions {
        wal_compression: WalCompression::Zstd,
        auto_compaction: false,
        head_chunks_mmap_interval: None,
        replay: ReplayOptions {
            max_record_bytes: 16 * 1024,
            ..DbOptions::default().replay
        },
        ..DbOptions::default()
    };
    let expected = {
        let db = Db::open_with_options(&path, opts.clone())?;
        // One commit producing a > 4 KiB compressible series record.
        let mut app = db.appender();
        for i in 0..80 {
            let label = format!("series_with_long_name_{i:04}");
            app.append(
                None,
                &[("__name__", "metric"), ("s", &label)],
                1_000,
                i as f64,
            )?;
        }
        app.commit()?;
        dump(&db.view()?)?
    };
    // Reopening with the same 16 KiB max_record_bytes must succeed instead of
    // rejecting a 128 KiB Zstandard window.
    let tsdb = Tsdb::open_with_options(&path, opts.replay.clone())?;
    assert_eq!(dump(&tsdb)?, expected);
    drop(tsdb);
    let reopened = Db::open_with_options(&path, opts)?;
    assert_eq!(dump(&reopened.view()?)?, expected);
    drop(reopened);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn close_reports_chunks_head_error_and_still_closes_wal() -> Result<()> {
    let path = dir("close-chunks-head-error");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    // Replace chunks_head with a regular file so mmap_head_chunks fails on close.
    let _ = std::fs::remove_dir_all(path.join("chunks_head"));
    std::fs::write(path.join("chunks_head"), b"not a directory")?;

    let mut app = db.appender();
    for scrape in 0..400 {
        app.append(None, &[("__name__", "m")], scrape * 15_000, scrape as f64)?;
    }
    app.commit()?;
    let expected = dump(&db.view()?)?;

    let error = db
        .close()
        .expect_err("close should report chunks_head I/O error");
    assert!(matches!(error.kind(), ErrorKind::Io(_)), "{error:?}");

    // Even though chunks_head failed, WAL was still padded and synced cleanly.
    let wal_len = std::fs::metadata(path.join("wal/00000000"))?.len();
    assert!(
        wal_len > 0 && wal_len % (32 * 1024) == 0,
        "wal_len={wal_len}"
    );
    std::fs::remove_file(path.join("chunks_head"))?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(dump(&reopened)?, expected);
    drop(reopened);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn close_marks_clones_and_appenders_closed_and_keeps_views_readable() -> Result<()> {
    let path = dir("close-clones-and-views");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            replay: ReplayOptions {
                max_exemplars: 16,
                ..Default::default()
            },
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    let reference = app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
    app.commit()?;

    // Keep an unread lazy view, a clone, and open appenders across close.
    let view = db.view()?;
    let clone = db.clone();
    let mut open_app = db.appender();
    let rollback_app = db.appender();
    let mut commit_app = db.appender();
    commit_app.append(Some(reference), &[("__name__", "m")], 2_000, 2.0)?;
    let mut commit_stats_app = db.appender();
    commit_stats_app.append(Some(reference), &[("__name__", "m")], 2_500, 2.5)?;

    db.close()?;

    // Existing views materialize before close and remain readable afterwards.
    let expected = vec![(
        vec![("__name__".into(), "m".into())],
        vec![(1_000, None, 1.0f64.to_bits())],
    )];
    assert_eq!(dump(&view)?, expected);

    // Operations on pre-existing appenders fail with Closed.
    assert!(matches!(
        open_app
            .append(Some(reference), &[("__name__", "m")], 3_000, 3.0)
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        open_app
            .append_exemplar(
                Some(reference),
                &[("__name__", "m")],
                prometheus_tsdb::Exemplar {
                    labels: vec![("trace".into(), "1".into())],
                    timestamp: 1_000,
                    value: 1.0,
                    has_timestamp: true,
                },
            )
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        open_app
            .update_metadata(
                Some(reference),
                &[("__name__", "m")],
                prometheus_tsdb::Metadata::default(),
            )
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        open_app
            .append_histogram(
                Some(reference),
                &[("__name__", "m")],
                3_000,
                prometheus_tsdb::Histogram {
                    schema: 99,
                    ..Default::default()
                },
            )
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        commit_app.commit().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        commit_stats_app.commit_with_stats().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        rollback_app.rollback().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    drop(open_app);

    // Operations on a cloned Db fail with Closed.
    assert!(matches!(
        clone.view().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.sync().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.mmap_head_chunks().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.compact().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone
            .delete(
                0..=10_000,
                &[prometheus_tsdb::Matcher::equal("__name__", "m")]
            )
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone
            .delete(
                std::ops::RangeInclusive::new(10_000, 0),
                &[prometheus_tsdb::Matcher::equal("__name__", "m")]
            )
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.clean_tombstones().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.snapshot(path.join("snap"), true).unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.memory_stats().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.store().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    let mut new_app = clone.appender();
    assert!(matches!(
        new_app
            .append(None, &[("__name__", "n")], 4_000, 4.0)
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        new_app.commit().unwrap_err().kind(),
        ErrorKind::Closed
    ));
    assert!(matches!(
        clone.close().unwrap_err().kind(),
        ErrorKind::Closed
    ));

    // The view still holds the directory lock until dropped.
    assert!(matches!(
        Db::open(&path).unwrap_err().kind(),
        ErrorKind::DatabaseLocked(_)
    ));
    drop(view);

    // Once all handles and views are gone, the directory can be reopened.
    let reopened = Db::open(&path)?;
    assert_eq!(dump(&reopened.view()?)?, expected);
    reopened.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn close_releases_writer_file_descriptors_while_clone_lives() -> Result<()> {
    let path = dir("close-releases-fds");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 60_000,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    for i in 0..200i64 {
        app.append(None, &[("__name__", "m")], (i + 1) * 1_000, i as f64)?;
    }
    app.commit()?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 190_500, 99.0)?;
    app.commit()?;
    db.mmap_head_chunks()?;

    let clone = db.clone();
    db.close()?;

    let root = path.canonicalize()?;
    let writer_dirs = [root.join("wal"), root.join("wbl"), root.join("chunks_head")];
    for entry in std::fs::read_dir("/proc/self/fd")? {
        let Ok(target) = std::fs::read_link(entry?.path()) else {
            continue;
        };
        for dir in &writer_dirs {
            assert!(
                !target.starts_with(dir),
                "writer fd still open after close: {}",
                target.display()
            );
        }
    }
    // Directory lock remains held while the clone lives, and releases on drop.
    assert!(matches!(
        Db::open(&path).unwrap_err().kind(),
        ErrorKind::DatabaseLocked(_)
    ));
    drop(clone);
    let reopened = Db::open(&path)?;
    reopened.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn apply_config_enables_and_disables_out_of_order_and_creates_wbl() -> Result<()> {
    let path = dir("apply-config-ooo");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 0,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    assert!(!path.join("wbl").exists());

    // Initial in-order sample; OOO is rejected while window is 0.
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 100_000, 1.0)?;
    app.commit()?;
    let mut app = db.appender();
    assert!(matches!(
        app.append(None, &[("__name__", "m")], 90_000, 2.0)
            .unwrap_err()
            .kind(),
        ErrorKind::OutOfOrderSample
    ));
    drop(app);

    // Enable OOO at runtime: creates WBL and accepts OOO samples.
    db.apply_config(prometheus_tsdb::DbConfig {
        out_of_order_time_window_ms: Some(60_000),
        ..Default::default()
    })?;
    assert!(path.join("wbl").is_dir());

    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 90_000, 2.0)?;
    app.commit()?;

    // Disable OOO again: subsequent OOO appends are rejected.
    db.apply_config(prometheus_tsdb::DbConfig {
        out_of_order_time_window_ms: Some(0),
        ..Default::default()
    })?;
    let mut app = db.appender();
    assert!(matches!(
        app.append(None, &[("__name__", "m")], 95_000, 3.0)
            .unwrap_err()
            .kind(),
        ErrorKind::OutOfOrderSample
    ));
    drop(app);

    let expected = dump(&db.view()?)?;
    assert_eq!(
        expected,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![
                (90_000, None, 2.0f64.to_bits()),
                (100_000, None, 1.0f64.to_bits())
            ]
        )]
    );
    db.close()?;

    // Reopen and verify the OOO sample survived via the runtime-created WBL.
    let reopened = Tsdb::open(&path)?;
    assert_eq!(dump(&reopened)?, expected);
    drop(reopened);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn apply_config_updates_exemplars_retention_and_float_encoding() -> Result<()> {
    let path = dir("apply-config-runtime");
    const HOUR: i64 = 3_600_000;
    let db = Db::open_with_options(
        &path,
        DbOptions {
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            retention_duration_ms: 0,
            max_bytes: 0,
            replay: ReplayOptions {
                max_exemplars: 4,
                float_chunk_encoding: FloatChunkEncoding::Xor,
                ..Default::default()
            },
            ..Default::default()
        },
    )?;

    // Append 3 exemplars, then shrink max_exemplars to 2 and verify oldest is evicted.
    let mut app = db.appender();
    let r = app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
    app.commit()?;
    for i in 1..=3i64 {
        let mut app = db.appender();
        app.append_exemplar(
            Some(r),
            &[("__name__", "m")],
            prometheus_tsdb::Exemplar {
                labels: vec![("id".into(), i.to_string())],
                timestamp: i * 1_000,
                value: i as f64,
                has_timestamp: true,
            },
        )?;
        app.commit()?;
    }
    db.apply_config(prometheus_tsdb::DbConfig {
        max_exemplars: Some(2),
        ..Default::default()
    })?;
    let view = db.view()?;
    let eq = view.exemplar_querier(0..10_000)?;
    let retained: Vec<i64> = eq
        .select(&[&[]])?
        .flat_map(|res| {
            res.unwrap()
                .exemplars()
                .iter()
                .map(|e| e.timestamp)
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(retained, vec![2_000, 3_000]);
    drop(view);

    // Switch float chunk encoding to XOR2 and verify a new series gets XOR2 (tag 4).
    db.apply_config(prometheus_tsdb::DbConfig {
        float_chunk_encoding: Some(FloatChunkEncoding::Xor2),
        ..Default::default()
    })?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "xor2_metric")], 2_000, 42.0)?;
    app.commit()?;
    let view = db.view()?;
    let mut saw_xor2 = false;
    for series in view
        .querier(0..10_000)?
        .select(&[prometheus_tsdb::Matcher::equal("__name__", "xor2_metric")])?
    {
        for chunk in series?.chunks()? {
            assert_eq!(chunk?.chunk.encoding(), 4);
            saw_xor2 = true;
        }
    }
    assert!(saw_xor2);
    drop(view);

    // Produce several 2h blocks with retention disabled, then enable retention_ms at runtime.
    for hour in 0..11 {
        let mut app = db.appender();
        app.append(
            None,
            &[("__name__", "ret")],
            hour * HOUR + 60_000,
            hour as f64,
        )?;
        app.commit()?;
    }
    db.compact()?;
    let initial_blocks = db.store()?.blocks().len();
    assert!(initial_blocks >= 4, "initial_blocks={initial_blocks}");

    // Lower retention_ms to 2 hours and compact: older blocks are deleted.
    db.apply_config(prometheus_tsdb::DbConfig {
        retention_ms: Some(2 * HOUR),
        ..Default::default()
    })?;
    db.compact()?;
    let after_time_retention = db.store()?.blocks().len();
    assert!(
        after_time_retention < initial_blocks,
        "after={after_time_retention}, initial={initial_blocks}"
    );

    // Lower max_bytes to 1 byte (keeping retention_ms disabled): deletes oldest remaining blocks.
    db.apply_config(prometheus_tsdb::DbConfig {
        retention_ms: Some(0),
        max_bytes: Some(1),
        ..Default::default()
    })?;
    db.compact()?;
    assert!(db.store()?.blocks().len() < after_time_retention);

    db.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn apply_config_rejects_invalid_values_without_mutating_state() -> Result<()> {
    let path = dir("apply-config-invalid");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 60_000,
            store_start_timestamps: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            replay: ReplayOptions {
                float_chunk_encoding: FloatChunkEncoding::Xor2,
                max_exemplars: 4,
                ..Default::default()
            },
            ..Default::default()
        },
    )?;

    // Negative out_of_order_time_window_ms must fail without mutating max_exemplars.
    assert!(matches!(
        db.apply_config(prometheus_tsdb::DbConfig {
            out_of_order_time_window_ms: Some(-1),
            max_exemplars: Some(0),
            ..Default::default()
        })
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidData(_)
    ));
    // Negative retention_ms must fail.
    assert!(matches!(
        db.apply_config(prometheus_tsdb::DbConfig {
            retention_ms: Some(-10),
            out_of_order_time_window_ms: Some(0),
            ..Default::default()
        })
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidData(_)
    ));
    // Negative max_bytes must fail.
    assert!(matches!(
        db.apply_config(prometheus_tsdb::DbConfig {
            max_bytes: Some(-1),
            out_of_order_time_window_ms: Some(0),
            ..Default::default()
        })
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidData(_)
    ));
    // XOR is rejected when store_start_timestamps is enabled.
    assert!(matches!(
        db.apply_config(prometheus_tsdb::DbConfig {
            float_chunk_encoding: Some(FloatChunkEncoding::Xor),
            out_of_order_time_window_ms: Some(0),
            ..Default::default()
        })
        .unwrap_err()
        .kind(),
        ErrorKind::UnsupportedFeature(_)
    ));

    // Original OOO window (60_000) and max_exemplars (4) remain intact.
    let mut app = db.appender();
    let r = app.append(None, &[("__name__", "m")], 100_000, 1.0)?;
    app.commit()?;
    let mut app = db.appender();
    app.append(Some(r), &[("__name__", "m")], 90_000, 2.0)?;
    app.append_exemplar(
        Some(r),
        &[("__name__", "m")],
        prometheus_tsdb::Exemplar {
            labels: vec![("k".into(), "v".into())],
            timestamp: 100_000,
            value: 1.0,
            has_timestamp: true,
        },
    )?;
    app.commit()?;
    let view = db.view()?;
    assert_eq!(
        view.exemplar_querier(0..200_000)?.select(&[&[]])?.count(),
        1
    );
    drop(view);

    // Closed DB rejects apply_config with Closed.
    let clone = db.clone();
    db.close()?;
    assert!(matches!(
        clone
            .apply_config(prometheus_tsdb::DbConfig::default())
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    ));
    drop(clone);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn apply_config_allocation_failure_leaves_no_wbl_on_disk() -> Result<()> {
    let path = dir("apply-config-atomic-wbl");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 0,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let err = db
        .apply_config(prometheus_tsdb::DbConfig {
            out_of_order_time_window_ms: Some(60_000),
            max_exemplars: Some(usize::MAX),
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(err.kind(), ErrorKind::AllocationFailed), "{err:?}");
    assert!(!path.join("wbl").exists());

    // A valid retry creates segment 00000000 cleanly.
    db.apply_config(prometheus_tsdb::DbConfig {
        out_of_order_time_window_ms: Some(60_000),
        ..Default::default()
    })?;
    assert!(path.join("wbl/00000000").is_file());
    assert!(!path.join("wbl/00000001").exists());
    db.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn apply_config_float_encoding_preserves_pre_switch_views_and_updates_ooo() -> Result<()> {
    let path = dir("apply-config-ooo-encoding");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 60_000,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            replay: ReplayOptions {
                float_chunk_encoding: FloatChunkEncoding::Xor,
                ..Default::default()
            },
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 10_000, 1.0)?;
    app.commit()?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 5_000, 2.0)?;
    app.commit()?;

    let ooo_encoding = |view: &Tsdb| -> Result<u8> {
        let mut encodings = Vec::new();
        for series in view.head_reader().series() {
            for chunk in series.chunks().filter(|chunk| chunk.is_out_of_order()) {
                encodings.push(chunk.encoded()?.encoding());
            }
        }
        assert_eq!(encodings.len(), 1, "{encodings:?}");
        Ok(encodings[0])
    };

    // Take two pre-switch views: read one before the switch, leave the other unread.
    let read_before = db.view()?;
    let unread_before = db.view()?;
    assert_eq!(ooo_encoding(&read_before)?, 1);

    // Switch encoding from XOR to XOR2 at runtime.
    db.apply_config(prometheus_tsdb::DbConfig {
        float_chunk_encoding: Some(FloatChunkEncoding::Xor2),
        ..Default::default()
    })?;

    // Both pre-switch views keep XOR (1), while a fresh post-switch view sees XOR2 (4).
    assert_eq!(ooo_encoding(&read_before)?, 1);
    assert_eq!(ooo_encoding(&unread_before)?, 1);
    let after_switch = db.view()?;
    assert_eq!(ooo_encoding(&after_switch)?, 4);

    drop(after_switch);
    drop(unread_before);
    drop(read_before);
    db.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn concurrent_views_and_full_reads_preserve_isolation_and_memory_stats() -> Result<()> {
    use prometheus_tsdb::{Exemplar, Histogram, Matcher, Span};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    let path = dir("concurrent-views-isolation");
    let mut options = DbOptions {
        auto_compaction: false,
        head_chunks_mmap_interval: None,
        out_of_order_time_window_ms: 60_000,
        ..Default::default()
    };
    options.replay.max_exemplars = 4_096;
    let db = Db::open_with_options(&path, options)?;

    // Seed an initial set of float and histogram series.
    let initial_floats = 64usize;
    let initial_hists = 16usize;
    let base_ts = 1_700_000_000_000i64;
    let mut float_refs = Vec::with_capacity(initial_floats);
    let mut hist_refs = Vec::with_capacity(initial_hists);
    let make_hist = |k: u64| Histogram {
        schema: 0,
        zero_threshold: 0.001,
        zero_count: k,
        count: k + 2,
        sum: k as f64,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![1, 0],
        ..Default::default()
    };
    {
        let mut app = db.appender();
        for i in 0..initial_floats {
            let id = format!("f{i:04}");
            float_refs.push(app.append(
                None,
                &[("__name__", "m_float"), ("id", &id), ("kind", "float")],
                base_ts,
                0.0,
            )?);
        }
        for i in 0..initial_hists {
            let id = format!("h{i:04}");
            hist_refs.push(app.append_histogram(
                None,
                &[("__name__", "m_hist"), ("id", &id), ("kind", "hist")],
                base_ts,
                make_hist(1),
            )?);
        }
        app.commit()?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let views_verified = Arc::new(AtomicUsize::new(0));
    let total_batches = 40usize;
    let new_per_batch = 8usize;

    std::thread::scope(|scope| -> Result<()> {
        let reader_db = db.clone();
        let reader_stop = Arc::clone(&stop);
        let reader_views = Arc::clone(&views_verified);
        let reader = scope.spawn(move || -> Result<()> {
            let mut prev_view: Option<Tsdb> = None;
            while !reader_stop.load(Ordering::Acquire) || reader_views.load(Ordering::Acquire) < 4 {
                let view = reader_db.view()?;
                let index = view.head_reader().index();
                let mut seen_refs = Vec::new();
                let mut float_max_ts: Option<i64> = None;
                for series in view.head_reader().series() {
                    let reference = series.reference();
                    seen_refs.push(reference);
                    assert!(
                        index.series(reference).is_some(),
                        "series {reference:?} missing from view index"
                    );
                }
                assert_eq!(seen_refs.len(), index.len());

                // Read every float series via Querier and verify atomic commit visibility:
                // every seeded float series updated in batch k has the exact same max timestamp.
                let querier = view.querier(i64::MIN..i64::MAX)?;
                let mut first_pass = Vec::new();
                for series in querier.select(&[Matcher::equal("kind", "float")])? {
                    let series = series?;
                    let mut timestamps = Vec::new();
                    for sample in series.samples()? {
                        let sample = sample?;
                        timestamps.push(sample.timestamp);
                    }
                    assert!(!timestamps.is_empty());
                    assert!(timestamps.windows(2).all(|w| w[0] < w[1]));
                    if series
                        .labels()
                        .iter()
                        .any(|l| l.name == "id" && l.value.starts_with('f'))
                    {
                        let last = *timestamps.last().unwrap();
                        if let Some(expected) = float_max_ts {
                            assert_eq!(
                                last, expected,
                                "partial commit observed across seeded float series in one view"
                            );
                        } else {
                            float_max_ts = Some(last);
                        }
                    }
                    first_pass.push(timestamps);
                }

                // Also read all histogram series and exemplars.
                let mut hist_count = 0usize;
                for series in querier.select(&[Matcher::equal("kind", "hist")])? {
                    let series = series?;
                    assert!(series.samples()?.count() > 0);
                    hist_count += 1;
                }
                assert_eq!(hist_count, initial_hists);

                let eq = view.exemplar_querier(i64::MIN..i64::MAX)?;
                for ex in eq.select(&[&[]])? {
                    let ex = ex?;
                    assert!(!ex.exemplars().is_empty());
                }

                // Re-reading the same view must produce the exact same float timestamps.
                let mut second_pass = Vec::new();
                for series in querier.select(&[Matcher::equal("kind", "float")])? {
                    let timestamps: Vec<i64> = series?
                        .samples()?
                        .map(|s| Ok(s?.timestamp))
                        .collect::<Result<_>>()?;
                    second_pass.push(timestamps);
                }
                assert_eq!(first_pass, second_pass);

                prev_view = Some(view);
                reader_views.fetch_add(1, Ordering::Release);
            }
            drop(prev_view);
            Ok(())
        });

        for batch in 1..=total_batches {
            let ts = base_ts + (batch as i64) * 10_000;
            let mut app = db.appender();
            for &reference in &float_refs {
                app.append(
                    Some(reference),
                    &[("__name__", "m_float")],
                    ts,
                    batch as f64,
                )?;
            }
            for (i, &reference) in hist_refs.iter().enumerate() {
                app.append_histogram(
                    Some(reference),
                    &[("__name__", "m_hist")],
                    ts,
                    make_hist(batch as u64 + 1),
                )?;
                if batch > 1 && i % 4 == 0 {
                    app.append_histogram(
                        Some(reference),
                        &[("__name__", "m_hist")],
                        ts - 5_000,
                        make_hist(batch as u64 + 100),
                    )?;
                }
            }
            for j in 0..new_per_batch {
                let id = format!("c{batch:03}_{j:02}");
                let new_ref = app.append(
                    None,
                    &[("__name__", "m_float"), ("id", &id), ("kind", "float")],
                    ts,
                    batch as f64,
                )?;
                app.append_exemplar(
                    Some(new_ref),
                    &[("__name__", "m_float"), ("id", &id), ("kind", "float")],
                    Exemplar {
                        labels: vec![("trace_id".into(), format!("tr-{batch}-{j}"))],
                        timestamp: ts,
                        value: batch as f64,
                        has_timestamp: true,
                    },
                )?;
            }
            app.commit()?;
        }
        stop.store(true, Ordering::Release);
        reader.join().expect("reader thread")?;
        Ok(())
    })?;

    assert!(views_verified.load(Ordering::Acquire) >= 4);
    let expected_series = initial_floats + initial_hists + total_batches * new_per_batch;
    let stats = db.memory_stats()?;
    assert_eq!(stats.series, expected_series);
    assert_eq!(
        (
            stats.views,
            stats.kept_series,
            stats.kept_bytes,
            stats.view_bytes
        ),
        (0, 0, 0, 0)
    );

    // Verify holding a view across a commit accurately accounts kept series and releases on drop.
    let held = db.view()?;
    assert_eq!(held.head_reader().series().count(), expected_series);
    {
        let mut app = db.appender();
        for &reference in &float_refs {
            app.append(
                Some(reference),
                &[("__name__", "m_float")],
                base_ts + (total_batches as i64 + 1) * 10_000,
                999.0,
            )?;
        }
        app.commit()?;
    }
    let with_held = db.memory_stats()?;
    assert_eq!(with_held.views, 1);
    assert_eq!(with_held.kept_series, initial_floats);
    assert!(with_held.kept_bytes > 0);
    drop(held);
    let after_drop = db.memory_stats()?;
    assert_eq!(
        (
            after_drop.views,
            after_drop.kept_series,
            after_drop.kept_bytes,
            after_drop.view_bytes,
        ),
        (0, 0, 0, 0)
    );

    db.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn concurrent_views_racing_with_compaction_gc_keep_consistent_index_and_series() -> Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    let path = dir("concurrent-views-compaction-gc");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;

    let stop = Arc::new(AtomicBool::new(false));
    let views_checked = Arc::new(AtomicUsize::new(0));
    let hour = 3_600_000i64;

    std::thread::scope(|scope| -> Result<()> {
        let reader_db = db.clone();
        let reader_stop = Arc::clone(&stop);
        let reader_views = Arc::clone(&views_checked);
        let reader = scope.spawn(move || -> Result<()> {
            while !reader_stop.load(Ordering::Acquire) || reader_views.load(Ordering::Acquire) < 5 {
                let view = reader_db.view()?;
                let head = view.head_reader();
                let index = head.index();
                let mut from_index = Vec::new();
                for reference in index.all_postings() {
                    let s = index
                        .series(reference)
                        .expect("posting reference must exist in head series");
                    from_index.push((reference.get(), s.labels().count()));
                }
                assert_eq!(from_index.len(), head.series().count());
                // Reading every sample through Querier (blocks + head) must stay consistent.
                let first: Vec<usize> = view
                    .querier(i64::MIN..i64::MAX)?
                    .select(&[])?
                    .map(|s| Ok(s?.samples()?.count()))
                    .collect::<Result<_>>()?;
                let second: Vec<usize> = view
                    .querier(i64::MIN..i64::MAX)?
                    .select(&[])?
                    .map(|s| Ok(s?.samples()?.count()))
                    .collect::<Result<_>>()?;
                assert_eq!(first, second);
                reader_views.fetch_add(1, Ordering::Release);
            }
            Ok(())
        });

        // Advance time across several 2-hour head block ranges, creating short-lived
        // series that head GC deletes and reclaims during compaction.
        for block_idx in 0..5i64 {
            for step in 0..8i64 {
                let ts = block_idx * 2 * hour + step * 15 * 60_000;
                let mut app = db.appender();
                for i in 0..15usize {
                    let name = format!("ephemeral_{block_idx}_{i:02}");
                    app.append(None, &[("__name__", "m"), ("s", &name)], ts, ts as f64)?;
                }
                for i in 0..10usize {
                    let name = format!("steady_{i:02}");
                    app.append(None, &[("__name__", "m"), ("s", &name)], ts, ts as f64)?;
                }
                app.commit()?;
            }
            if block_idx >= 2 {
                db.compact()?;
            }
        }
        stop.store(true, Ordering::Release);
        reader.join().expect("reader thread")?;
        Ok(())
    })?;

    assert!(views_checked.load(Ordering::Acquire) >= 5);
    assert!(!db.store()?.blocks().is_empty());
    let stats = db.memory_stats()?;
    assert_eq!(
        (
            stats.views,
            stats.kept_series,
            stats.kept_bytes,
            stats.view_bytes
        ),
        (0, 0, 0, 0)
    );
    db.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn concurrent_view_creation_and_drop_never_deadlocks_on_last_view() -> Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let path = dir("concurrent-view-drop-last-view");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;

    let stop = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| -> Result<()> {
        let mut readers = Vec::new();
        for _ in 0..6 {
            let db = db.clone();
            let stop = Arc::clone(&stop);
            readers.push(scope.spawn(move || -> Result<()> {
                while !stop.load(Ordering::Acquire) {
                    let view = db.view()?;
                    let _ = view.head_reader().index().len();
                    drop(view);
                }
                Ok(())
            }));
        }
        for round in 0..80i64 {
            let mut app = db.appender();
            for j in 0..8usize {
                let id = format!("s_{round}_{j}");
                app.append(None, &[("__name__", "m"), ("id", &id)], round * 1000, 1.0)?;
            }
            app.commit()?;
        }
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("reader thread")?;
        }
        Ok(())
    })?;

    let stats = db.memory_stats()?;
    assert_eq!(
        (
            stats.views,
            stats.kept_series,
            stats.kept_bytes,
            stats.view_bytes
        ),
        (0, 0, 0, 0)
    );
    db.close()?;
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn concurrent_appenders_existing_churn_rollback_view_and_reopen() -> Result<()> {
    use std::sync::{
        Arc, Barrier,
        atomic::{AtomicBool, Ordering},
    };

    let path = dir("concurrent-append-churn-rollback-view");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;

    // Seed 64 existing series per thread across 4 threads (256 total).
    let base_ts = 1_700_000_000_000i64;
    let mut seed_refs = Vec::new();
    for t in 0..4usize {
        let mut refs = Vec::new();
        let mut app = db.appender();
        for s in 0..64usize {
            let inst = format!("t{t}-s{s:03}");
            let r = app.append(
                None,
                &[("__name__", "req_total"), ("instance", &inst)],
                base_ts,
                0.0,
            )?;
            refs.push((inst, r));
        }
        app.commit()?;
        seed_refs.push(refs);
    }

    let stop_reader = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(5));
    let rounds = 25usize;

    std::thread::scope(|scope| -> Result<()> {
        let reader = {
            let db = db.clone();
            let stop = Arc::clone(&stop_reader);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || -> Result<usize> {
                barrier.wait();
                let mut views = 0usize;
                while !stop.load(Ordering::Acquire) {
                    let view = db.view()?;
                    let q = view.querier(i64::MIN..i64::MAX)?;
                    for series in q.select(&[])? {
                        let _ = series?.samples()?.count();
                    }
                    views += 1;
                }
                Ok(views)
            })
        };

        let mut writers = Vec::new();
        for (t, series) in seed_refs.iter().enumerate() {
            let db = db.clone();
            let barrier = Arc::clone(&barrier);
            let use_hints = t % 2 == 0;
            writers.push(scope.spawn(move || -> Result<()> {
                barrier.wait();
                for round in 1..=rounds {
                    let ts = base_ts + (round as i64) * 1000;
                    // Every 5th round, also exercise rollback on a separate appender.
                    if round % 5 == 0 {
                        let mut rb = db.appender();
                        let (inst, r) = &series[0];
                        let hint = use_hints.then_some(*r);
                        rb.append(
                            hint,
                            &[("__name__", "req_total"), ("instance", inst)],
                            ts + 500,
                            -999.0,
                        )?;
                        let churn = format!("rb-t{t}-r{round}");
                        rb.append(
                            None,
                            &[("__name__", "req_total"), ("instance", &churn)],
                            ts + 500,
                            -999.0,
                        )?;
                        rb.rollback()?;
                    }

                    let mut app = db.appender();
                    for (s, (inst, r)) in series.iter().enumerate() {
                        let hint = use_hints.then_some(*r);
                        let labels = [("__name__", "req_total"), ("instance", inst.as_str())];
                        // Verify immediate OutOfOrderSample rejection on fast path.
                        let ooo_err = app
                            .append(hint, &labels, base_ts - 1, 1.0)
                            .expect_err("older sample must fail at append time");
                        assert!(matches!(ooo_err.kind(), ErrorKind::OutOfOrderSample));
                        // Verify immediate same-timestamp duplicate conflict detection.
                        if round > 1 && s == 0 {
                            let prev_ts = base_ts + ((round - 1) as i64) * 1000;
                            let dup_err = app
                                .append(hint, &labels, prev_ts, -12345.0)
                                .expect_err("conflicting duplicate timestamp must fail at append");
                            assert!(matches!(
                                dup_err.kind(),
                                ErrorKind::DuplicateSampleForTimestamp
                            ));
                        }
                        let got = app.append(hint, &labels, ts, (round * 100 + s) as f64)?;
                        assert_eq!(got, *r);
                    }
                    // Also create 4 brand-new churn series per round.
                    for c in 0..4usize {
                        let inst = format!("new-t{t}-r{round:03}-c{c}");
                        app.append(
                            None,
                            &[("__name__", "req_total"), ("instance", &inst)],
                            ts,
                            round as f64,
                        )?;
                    }
                    app.commit()?;
                }
                Ok(())
            }));
        }

        for w in writers {
            w.join().expect("writer thread")?;
        }
        stop_reader.store(true, Ordering::Release);
        let views = reader.join().expect("reader thread")?;
        assert!(views >= 1);
        Ok(())
    })?;

    let live = dump(&db.view()?)?;
    // 256 seeded series + 4 threads * 25 rounds * 4 churn series = 656 series with samples.
    // Rolled-back series have no samples and must not appear as -999.0.
    assert_eq!(live.len(), 256 + 4 * rounds * 4);
    for (_, samples) in &live {
        assert!(
            samples
                .iter()
                .all(|&(_, _, bits)| bits != (-999.0f64).to_bits()),
            "rolled-back sample leaked into committed view"
        );
    }
    db.close()?;
    let reopened = dump(&Tsdb::open(&path)?)?;
    assert_eq!(reopened, live);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn concurrent_appenders_with_compaction_renumbering_and_stale_ref_hints() -> Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    const HOUR: i64 = 3_600_000;
    let path = dir("concurrent-append-compact-renumber");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            min_block_duration_ms: 2 * HOUR,
            max_block_duration_ms: 2 * HOUR,
            ..Default::default()
        },
    )?;

    // Seed ephemeral series in [0, 2h) that head compaction GC will delete,
    // plus long-lived series whose positions will be renumbered by reclaim.
    let mut ephemeral_refs = Vec::new();
    let mut survivor_refs = Vec::new();
    {
        let mut app = db.appender();
        for i in 0..80usize {
            let id = format!("eph-{i:03}");
            let r = app.append(None, &[("__name__", "m"), ("id", &id)], 1000, 1.0)?;
            ephemeral_refs.push((id, r));
        }
        for i in 0..40usize {
            let id = format!("surv-{i:03}");
            let r = app.append(None, &[("__name__", "m"), ("id", &id)], 1000, 1.0)?;
            survivor_refs.push((id, r));
        }
        app.commit()?;
    }

    // Advance head into [4h, 6h) so [0, 2h) becomes compactable while survivors
    // remain live at 4h.
    {
        let mut app = db.appender();
        for (id, r) in &survivor_refs {
            app.append(Some(*r), &[("__name__", "m"), ("id", id)], 4 * HOUR, 2.0)?;
        }
        app.commit()?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| -> Result<()> {
        let compactor = {
            let db = db.clone();
            let stop = Arc::clone(&stop);
            scope.spawn(move || -> Result<()> {
                for _ in 0..4 {
                    db.compact()?;
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Ok(())
            })
        };

        let reader = {
            let db = db.clone();
            let stop = Arc::clone(&stop);
            scope.spawn(move || -> Result<()> {
                while !stop.load(Ordering::Acquire) {
                    let view = db.view()?;
                    let _ = view.head_reader().series().count();
                }
                Ok(())
            })
        };

        // Two writers update surviving series (one with ref hints, one without)
        // across head compaction and renumbering.
        let mut writers = Vec::new();
        for writer_idx in 0..2usize {
            let db = db.clone();
            let slice: Vec<_> = survivor_refs
                .iter()
                .skip(writer_idx * 20)
                .take(20)
                .cloned()
                .collect();
            let use_hints = writer_idx == 0;
            writers.push(scope.spawn(move || -> Result<()> {
                for step in 1..=40i64 {
                    let ts = 4 * HOUR + step * 30_000;
                    let mut app = db.appender();
                    for (id, r) in &slice {
                        let hint = use_hints.then_some(*r);
                        let got =
                            app.append(hint, &[("__name__", "m"), ("id", id)], ts, step as f64)?;
                        assert_eq!(got, *r);
                    }
                    app.commit()?;
                }
                Ok(())
            }));
        }

        for w in writers {
            w.join().expect("writer thread")?;
        }
        stop.store(true, Ordering::Release);
        compactor.join().expect("compactor thread")?;
        reader.join().expect("reader thread")?;
        Ok(())
    })?;

    // Run one final compaction to ensure ephemeral series were collected, then
    // verify passing their now-stale ref hints falls back cleanly to labels.
    db.compact()?;
    {
        let mut app = db.appender();
        for (id, stale_ref) in ephemeral_refs.iter().take(10) {
            let fresh = app.append(
                Some(*stale_ref),
                &[("__name__", "m"), ("id", id)],
                5 * HOUR,
                42.0,
            )?;
            assert_ne!(fresh, *stale_ref, "evicted series must get a fresh ref");
        }
        app.commit()?;
    }

    let live = dump(&db.view()?)?;
    db.close()?;
    let reopened = dump(&Tsdb::open(&path)?)?;
    assert_eq!(reopened, live);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn concurrent_appenders_and_db_close_return_closed_cleanly() -> Result<()> {
    use std::sync::{Arc, Barrier};

    let path = dir("concurrent-append-close");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;

    let base_ts = 1_700_000_000_000i64;
    let mut seed_refs = Vec::new();
    for t in 0..4usize {
        let mut refs = Vec::new();
        let mut app = db.appender();
        for s in 0..32usize {
            let inst = format!("c{t}-{s:02}");
            let r = app.append(None, &[("__name__", "m"), ("inst", &inst)], base_ts, 1.0)?;
            refs.push((inst, r));
        }
        app.commit()?;
        seed_refs.push(refs);
    }

    let mut open_before_close = db.appender();
    let barrier = Arc::new(Barrier::new(5));
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (t, series) in seed_refs.iter().enumerate() {
            let db = db.clone();
            let barrier = Arc::clone(&barrier);
            let use_hints = t % 2 == 0;
            handles.push(scope.spawn(move || {
                barrier.wait();
                for step in 1..=200i64 {
                    let ts = base_ts + step * 100;
                    let mut app = db.appender();
                    for (inst, r) in series {
                        let hint = use_hints.then_some(*r);
                        match app.append(
                            hint,
                            &[("__name__", "m"), ("inst", inst)],
                            ts,
                            step as f64,
                        ) {
                            Ok(_) => {}
                            Err(err) => {
                                assert!(
                                    matches!(err.kind(), ErrorKind::Closed),
                                    "unexpected append error during close: {err:?}"
                                );
                                return;
                            }
                        }
                    }
                    match app.commit() {
                        Ok(()) => {}
                        Err(err) => {
                            assert!(
                                matches!(err.kind(), ErrorKind::Closed),
                                "unexpected commit error during close: {err:?}"
                            );
                            return;
                        }
                    }
                }
            }));
        }

        let closer_db = db.clone();
        barrier.wait();
        std::thread::sleep(std::time::Duration::from_millis(2));
        closer_db.close().expect("close succeeds");

        for h in handles {
            h.join().expect("writer thread did not panic");
        }
    });

    // Both an appender opened before close and a fresh one must report Closed.
    let err = open_before_close
        .append(
            Some(seed_refs[0][0].1),
            &[("__name__", "m"), ("inst", &seed_refs[0][0].0)],
            base_ts + 999_999,
            1.0,
        )
        .expect_err("append after close must fail");
    assert!(matches!(err.kind(), ErrorKind::Closed), "{err:?}");
    let mut fresh = db.appender();
    let err = fresh
        .append(
            None,
            &[("__name__", "m"), ("inst", "after")],
            base_ts + 999_999,
            1.0,
        )
        .expect_err("fresh append after close must fail");
    assert!(matches!(err.kind(), ErrorKind::Closed), "{err:?}");
    drop((open_before_close, fresh, db));

    // Reopening the closed directory must succeed cleanly.
    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.head_reader().series().count(), 4 * 32);
    drop(reopened);
    std::fs::remove_dir_all(&path)?;
    Ok(())
}
