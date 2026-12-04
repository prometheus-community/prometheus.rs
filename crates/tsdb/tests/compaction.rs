//! Compaction behavior that the Go oracle does not cover directly.

use prometheus_tsdb::{
    Block, Db, DbConfig, DbOptions, ErrorKind, Exemplar, Metadata, ReplayOptions, Result,
    SampleValue, Tsdb,
};
use std::path::PathBuf;
use std::sync::Arc;

const HOUR: i64 = 3_600_000;

fn dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("tsdb-rs-compaction-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..Default::default()
    }
}

type Dump = Vec<(String, Vec<(i64, u64)>)>;

fn dump(db: &Tsdb) -> Result<Dump> {
    let query = db.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let name = format!("{:?}", series.labels());
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float");
            };
            samples.push((sample.timestamp, value.to_bits()));
        }
        out.push((name, samples));
    }
    Ok(out)
}

fn scrape(db: &Db, from: i64, to: i64) -> Result<()> {
    scrape_series(db, from, to, &["a", "b"])
}

fn scrape_series(db: &Db, from: i64, to: i64, series: &[&str]) -> Result<()> {
    let mut t = from;
    while t < to {
        let mut app = db.appender();
        for _ in 0..10 {
            for name in series {
                app.append(None, &[("__name__", "m"), ("s", name)], t, t as f64)?;
            }
            t += 60_000;
        }
        app.commit()?;
    }
    Ok(())
}

#[test]
fn head_compaction_writes_blocks_truncates_and_survives_reopen() -> Result<()> {
    let path = dir("head");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 0, 7 * HOUR)?;
    let before = dump(&db.view()?)?;
    let old_view = db.view()?;
    db.compact()?;
    let store = db.store()?;
    let ranges: Vec<_> = store
        .blocks()
        .iter()
        .map(|b| (b.meta().min_time, b.meta().max_time))
        .collect();
    assert_eq!(ranges, [(0, 2 * HOUR), (2 * HOUR, 4 * HOUR)]);
    // Views opened before compaction still read everything.
    assert_eq!(dump(&old_view)?, before);
    assert_eq!(dump(&db.view()?)?, before);
    drop((db, old_view, store));
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    Ok(())
}

fn blocks(db: &Db) -> Result<Vec<(i64, i64, i64)>> {
    Ok(db
        .store()?
        .blocks()
        .iter()
        .map(|b| {
            (
                b.meta().min_time,
                b.meta().max_time,
                b.meta().compaction.level,
            )
        })
        .collect())
}

#[test]
fn out_of_order_chunks_compact_without_a_wbl() -> Result<()> {
    // Like Go, the WBL is optional for out-of-order compaction: chunks_head
    // can hold out-of-order chunks after a reopen without a window or WBL.
    let path = dir("ooo-no-wbl");
    let first = DbOptions {
        out_of_order_time_window_ms: 2 * HOUR,
        replay: ReplayOptions {
            out_of_order_cap_max: 2,
            ..options().replay
        },
        ..options()
    };
    let db = Db::open_with_options(&path, first)?;
    let labels = [("__name__", "o")];
    let mut app = db.appender();
    let r = app.append(None, &labels, 3 * HOUR, 0.0)?;
    app.commit()?;
    // With a cap of two, the fifth sample m-maps two full chunks.
    for k in 1..=5 {
        let mut app = db.appender();
        app.append(Some(r), &labels, HOUR + k * 60_000, k as f64)?;
        app.commit()?;
    }
    drop(db);
    std::fs::remove_dir_all(path.join("wbl"))?;
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 3 * HOUR, 8 * HOUR)?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    assert!(
        blocks(&db)?.iter().any(|&(_, max, _)| max <= 2 * HOUR),
        "an out-of-order block: {:?}",
        blocks(&db)?
    );
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_chunk_range_follows_the_minimum_block_duration() -> Result<()> {
    // Go `DB.Open` sets the head chunk range to the first block range, so a
    // one-hour minimum cuts one-hour head blocks, not two-hour ones.
    let path = dir("one-hour");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: HOUR,
            max_block_duration_ms: HOUR,
            ..options()
        },
    )?;
    scrape(&db, 0, 5 * HOUR)?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    let ranges: Vec<_> = blocks(&db)?
        .into_iter()
        .map(|(min, max, _)| (min, max))
        .collect();
    assert_eq!(
        ranges,
        [
            (0, HOUR),
            (HOUR, 2 * HOUR),
            (2 * HOUR, 3 * HOUR),
            (3 * HOUR, 4 * HOUR)
        ]
    );
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn leveled_compaction_merges_blocks_and_deletes_parents() -> Result<()> {
    let path = dir("leveled");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            max_block_duration_ms: 6 * HOUR,
            ..options()
        },
    )?;
    scrape(&db, 0, 15 * HOUR)?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    // Ranges 2h and 6h. Like Go, the newest block is never compacted the
    // usual way, so only the first 6h range is complete.
    assert_eq!(
        blocks(&db)?,
        [
            (0, 6 * HOUR, 2),
            (6 * HOUR, 8 * HOUR, 1),
            (8 * HOUR, 10 * HOUR, 1),
            (10 * HOUR, 12 * HOUR, 1)
        ]
    );
    assert_eq!(dump(&db.view()?)?, before);
    let dirs = std::fs::read_dir(&path)?
        .filter(|e| e.as_ref().unwrap().path().join("meta.json").exists())
        .count();
    assert_eq!(dirs, 4, "parents deleted once unused");
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    Ok(())
}

#[test]
fn time_retention_deletes_old_blocks() -> Result<()> {
    let path = dir("retention");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            retention_duration_ms: 4 * HOUR,
            ..options()
        },
    )?;
    scrape(&db, 0, 13 * HOUR)?;
    db.compact()?;
    let kept = blocks(&db)?;
    let newest = kept.iter().map(|b| b.1).max().unwrap();
    assert!(kept.iter().all(|b| newest - b.1 < 4 * HOUR), "{kept:?}");
    let first = dump(&db.view()?)?[0].1[0].0;
    assert!(first >= newest - 6 * HOUR, "{first}");
    Ok(())
}

#[test]
fn out_of_order_compaction_writes_hinted_blocks_and_truncates_the_wbl() -> Result<()> {
    let path = dir("ooo");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 3 * HOUR,
            ..options()
        },
    )?;
    scrape(&db, 0, 5 * HOUR)?;
    let mut app = db.appender();
    let mut t = 2 * HOUR + 30_000;
    while t < 4 * HOUR {
        app.append(None, &[("__name__", "m"), ("s", "a")], t, -1.0)?;
        app.append(None, &[("__name__", "m"), ("s", "late")], t, -2.0)?;
        t += 5 * 60_000;
    }
    app.commit()?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    let store = db.store()?;
    let hinted: Vec<_> = store
        .blocks()
        .iter()
        .filter(|b| b.meta().compaction.from_out_of_order())
        .map(|b| (b.meta().min_time, b.meta().max_time))
        .collect();
    assert_eq!(hinted, [(2 * HOUR, 4 * HOUR)]);
    assert_eq!(dump(&db.view()?)?, before);
    assert!(db.view()?.head_reader().min_ooo_time().is_none());
    drop((db, store));
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    Ok(())
}

#[test]
fn out_of_order_compaction_cuts_and_truncates_the_wbl_without_out_of_order_data() -> Result<()> {
    // Go's compactOOOHead cuts the WBL whenever out-of-order ingestion is
    // enabled, then deletes the older segments (#83).
    let path = dir("ooo-empty");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 3 * HOUR,
            ..options()
        },
    )?;
    let wbl = |path: &std::path::Path| -> Result<Vec<i64>> {
        let refs = prometheus_tsdb::wal_segment_refs(path.join("wbl"))?;
        Ok(refs.iter().map(|reference| reference.index).collect())
    };
    scrape(&db, 2 * HOUR, 6 * HOUR)?;
    assert_eq!(wbl(&path)?, [0]);
    let before = dump(&db.view()?)?;
    db.compact()?;
    assert!(!db.store()?.blocks().is_empty());
    assert!(db.view()?.head_reader().min_ooo_time().is_none());
    assert_eq!(wbl(&path)?, [1]);
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    Ok(())
}

// The next append, or its commit, must fail with `WritesDisabled`.
fn assert_writes_disabled(db: &Db, timestamp: i64) {
    let mut app = db.appender();
    let error = match app.append(None, &[("__name__", "m"), ("s", "a")], timestamp, 1.0) {
        Ok(_) => app.commit().expect_err("commit after a failed compaction"),
        Err(error) => error,
    };
    assert!(
        matches!(error.kind(), ErrorKind::WritesDisabled),
        "{error:?}"
    );
}

// Create the segment after the newest one of `log`, so the next cut fails.
fn block_next_segment(log: &std::path::Path) -> Result<()> {
    let last = prometheus_tsdb::wal_segment_refs(log)?
        .last()
        .map_or(0, |reference| reference.index);
    std::fs::write(log.join(format!("{:08}", last + 1)), b"")?;
    Ok(())
}

#[test]
fn a_failed_wal_cut_in_head_truncation_disables_writes() -> Result<()> {
    // Like a failed commit, it leaves the WAL in an unknown state (#61).
    let path = dir("failed-wal-cut");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 0, 4 * HOUR)?;
    block_next_segment(&path.join("wal"))?;
    db.compact().unwrap_err();
    assert_writes_disabled(&db, 5 * HOUR);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn a_failed_wbl_cut_in_out_of_order_compaction_disables_writes() -> Result<()> {
    // Like a failed commit, it leaves the WBL in an unknown state (#61).
    let path = dir("failed-wbl-cut");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 3 * HOUR,
            ..options()
        },
    )?;
    scrape(&db, 0, 5 * HOUR)?;
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "m"), ("s", "a")],
        2 * HOUR + 30_000,
        -1.0,
    )?;
    app.commit()?;
    block_next_segment(&path.join("wbl"))?;
    db.compact().unwrap_err();
    // An in-order sample: only the WBL writer failed.
    assert_writes_disabled(&db, 6 * HOUR);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_truncation_checkpoints_and_deletes_old_wal_segments() -> Result<()> {
    let path = dir("checkpoint");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            wal_segment_size: 32 * 1024,
            ..options()
        },
    )?;
    let names: Vec<String> = (0..50).map(|i| i.to_string()).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    scrape_series(&db, 0, 9 * HOUR, &names)?;
    let segments = prometheus_tsdb::wal_segment_refs(path.join("wal"))?.len();
    let before = dump(&db.view()?)?;
    db.compact()?;
    let checkpoint = prometheus_tsdb::last_wal_checkpoint(path.join("wal"))?.expect("checkpoint");
    let remaining = prometheus_tsdb::wal_segment_refs(path.join("wal"))?;
    assert!(
        remaining.len() < segments,
        "{} of {segments}",
        remaining.len()
    );
    assert!(remaining[0].index > checkpoint.index);
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    Ok(())
}

#[test]
fn compaction_waits_for_an_overlapping_appender_and_keeps_its_series() -> Result<()> {
    let path = dir("open-appender");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 0, 5 * HOUR)?;
    // A new series created before compaction, committed after the reload.
    let mut pending = db.appender();
    let reference = pending.append(None, &[("__name__", "late")], 5 * HOUR, 42.0)?;
    scrape(&db, 5 * HOUR, 6 * HOUR)?;
    // Like Go's WaitForAppendersOverlapping, head compaction waits for the
    // appender: its minimum valid time is inside the second block range.
    let compaction = std::thread::spawn({
        let db = db.clone();
        move || db.compact()
    });
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!compaction.is_finished(), "compaction did not wait");
    pending.append(Some(reference), &[("__name__", "late")], 6 * HOUR, 43.0)?;
    pending.commit()?;
    compaction.join().unwrap()?;
    assert!(!blocks(&db)?.is_empty());
    let live = dump(&db.view()?)?;
    let late = live
        .iter()
        .find(|(name, _)| name.contains("late"))
        .expect("late series");
    assert_eq!(late.1.len(), 2);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    Ok(())
}

// Go runs head GC from truncateOOO: a series whose only remaining head data
// was out-of-order is deleted once that data is compacted. Expected values
// come from Go bd517f66 with the same script: after Compact the head holds
// one series and Querier(2h, 5h).LabelValues("__name__") is [keep], while
// Querier(0, 5h) still finds `a` in the block.
#[test]
fn out_of_order_compaction_deletes_series_left_without_data() -> Result<()> {
    let path = dir("ooo-gc");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 6 * HOUR,
            ..options()
        },
    )?;
    let mut app = db.appender();
    for t in [0, HOUR / 2, HOUR] {
        app.append(None, &[("__name__", "a")], t, 1.0)?;
    }
    for t in (0..=4 * HOUR).step_by((HOUR / 4) as usize) {
        app.append(None, &[("__name__", "keep")], t, 2.0)?;
    }
    app.commit()?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], HOUR / 4, 3.0)?;
    app.commit()?;
    let old = db.view()?;
    let before = dump(&old)?;
    db.compact()?;
    let names = |view: &Tsdb, from: i64| -> Result<Vec<String>> {
        let query = view.querier(from..5 * HOUR)?;
        let values = query.label_values("__name__", &[])?;
        Ok(values.into_iter().map(str::to_owned).collect())
    };
    let view = db.view()?;
    assert_eq!(names(&view, 2 * HOUR)?, ["keep"]);
    assert_eq!(view.querier(2 * HOUR..5 * HOUR)?.select(&[])?.count(), 1);
    assert_eq!(names(&view, 0)?, ["a", "keep"]);
    assert_eq!(dump(&view)?, before);
    // A view opened before compaction keeps the deleted series and its data.
    assert_eq!(names(&old, 2 * HOUR)?, ["a", "keep"]);
    assert_eq!(dump(&old)?, before);
    drop((old, view, db));
    let reopened = Tsdb::open(&path)?;
    // Like Go: WAL replay recreates `a` from its series record, with no
    // samples, until the next head GC.
    assert_eq!(names(&reopened, 2 * HOUR)?, ["a", "keep"]);
    assert_eq!(dump(&reopened)?, before);
    Ok(())
}

// Go's head GC keeps a series without samples while it has an exemplar at or
// after the head minimum, also when the GC runs from truncateOOO. Go bd517f66
// with the same script: after Compact the head holds both series,
// AppendExemplar by reference succeeds, Querier(2h, 5h) lists [keep x] and
// `x` has 2 exemplars.
#[test]
fn out_of_order_compaction_keeps_a_series_with_a_recent_exemplar() -> Result<()> {
    let path = dir("ooo-gc-exemplar");
    let mut options = DbOptions {
        out_of_order_time_window_ms: 6 * HOUR,
        ..options()
    };
    options.replay.max_exemplars = 100;
    let db = Db::open_with_options(&path, options)?;
    let exemplar = |trace: &str, timestamp: i64, value: f64| prometheus_tsdb::Exemplar {
        labels: vec![("trace_id".into(), trace.into())],
        timestamp,
        value,
        has_timestamp: true,
    };
    let mut app = db.appender();
    let x = app.append(None, &[("__name__", "x")], 0, 1.0)?;
    app.append(Some(x), &[("__name__", "x")], HOUR, 1.0)?;
    for t in (0..=4 * HOUR).step_by((HOUR / 4) as usize) {
        app.append(None, &[("__name__", "keep")], t, 2.0)?;
    }
    app.commit()?;
    // Head compaction drops the in-order samples of `x`; the out-of-order
    // one goes with out-of-order compaction. The exemplar is newer than the
    // head minimum (2h) afterwards.
    let mut app = db.appender();
    app.append(Some(x), &[("__name__", "x")], HOUR / 2, 3.0)?;
    app.append_exemplar(Some(x), &[("__name__", "x")], exemplar("a", 3 * HOUR, 1.0))?;
    app.commit()?;
    db.compact()?;
    let mut app = db.appender();
    let no_labels: &[(&str, &str)] = &[];
    let got = app.append_exemplar(Some(x), no_labels, exemplar("b", 3 * HOUR + 1, 2.0))?;
    assert_eq!(got, x);
    app.commit()?;
    let view = db.view()?;
    let query = view.querier(2 * HOUR..5 * HOUR)?;
    let names: Vec<&str> = query.label_values("__name__", &[])?;
    assert_eq!(names, ["keep", "x"]);
    let matchers = [prometheus_tsdb::Matcher::equal("__name__", "x")];
    let groups: [&[prometheus_tsdb::Matcher]; 1] = [&matchers];
    let exemplars: Vec<usize> = view
        .exemplar_querier(0..5 * HOUR)?
        .select(&groups)?
        .map(|result| result.map(|result| result.exemplars().len()))
        .collect::<Result<_>>()?;
    assert_eq!(exemplars, [2]);
    Ok(())
}

#[test]
fn head_truncation_checkpoints_series_records_above_64_mib() -> Result<()> {
    let path = dir("large-checkpoint");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            wal_segment_size: 32 * 1024,
            ..options()
        },
    )?;
    // About 70 MB of label values, logged by one commit in one series record.
    let padding = "x".repeat(70_000);
    let values: Vec<String> = (0..1000).map(|i| format!("{i:04}{padding}")).collect();
    let mut app = db.appender();
    let refs = values
        .iter()
        .map(|value| app.append(None, &[("__name__", "big"), ("v", value)], 0, 1.0))
        .collect::<Result<Vec<_>>>()?;
    app.commit()?;
    scrape(&db, 0, 9 * HOUR)?;
    // Samples past truncation keep the large series in the checkpoint.
    let mut app = db.appender();
    for (value, reference) in values.iter().zip(refs) {
        app.append(
            Some(reference),
            &[("__name__", "big"), ("v", value)],
            9 * HOUR,
            2.0,
        )?;
    }
    app.commit()?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    assert!(prometheus_tsdb::last_wal_checkpoint(path.join("wal"))?.is_some());
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    let db = Db::open_with_options(&path, options())?;
    assert_eq!(dump(&db.view()?)?, before);
    Ok(())
}

#[test]
fn newer_appender_series_survives_gc_after_older_appender_touches_it() -> Result<()> {
    let path = dir("mark-used-max");
    let db = Db::open_with_options(&path, options())?;
    let mut init = db.appender();
    init.append(None, &[("__name__", "m"), ("s", "keep")], 0, 1.0)?;
    init.append(
        None,
        &[("__name__", "m"), ("s", "keep")],
        3 * HOUR + 60_000,
        2.0,
    )?;
    init.commit()?;

    // Both appenders capture min_valid = 2h + 1m, so compacting [0, 2h) does
    // not wait for them, but head GC must keep the series created by `newer`
    // even after `older` appends to it and rolls back.
    let mut older = db.appender();
    let mut newer = db.appender();
    let reference = newer.append(
        None,
        &[("__name__", "m"), ("s", "pinned")],
        3 * HOUR + 2 * 60_000,
        99.0,
    )?;
    older.append(
        Some(reference),
        &[("__name__", "m"), ("s", "pinned")],
        3 * HOUR + 60_000,
        1.0,
    )?;
    older.rollback()?;

    db.compact()?;
    newer.commit()?;

    let live = dump(&db.view()?)?;
    let pinned = live
        .iter()
        .find(|(name, _)| name.contains("pinned"))
        .expect("pinned series survived GC");
    assert_eq!(pinned.1, [(3 * HOUR + 2 * 60_000, 99.0_f64.to_bits())]);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_truncation_rolls_a_legacy_checkpoint_with_a_large_first_record() -> Result<()> {
    let path = dir("large-legacy-checkpoint");
    let options = DbOptions {
        wal_segment_size: 32 * 1024,
        ..options()
    };
    // About 70 MB of label values, logged by one commit in one series record.
    let padding = "x".repeat(70_000);
    let values: Vec<String> = (0..1000).map(|i| format!("{i:04}{padding}")).collect();
    let db = Db::open_with_options(&path, options.clone())?;
    let mut app = db.appender();
    for value in &values {
        app.append(None, &[("__name__", "big"), ("v", value)], 0, 1.0)?;
    }
    app.commit()?;
    drop(db);
    // Move the WAL into a checkpoint that starts with the series record and
    // has no MinValidTime record, as older Go versions wrote, then add an
    // empty segment after it.
    let wal = path.join("wal");
    let segments = prometheus_tsdb::wal_segment_refs(&wal)?;
    let last = segments.last().expect("segments").index;
    let checkpoint = wal.join(format!("checkpoint.{last:08}"));
    std::fs::create_dir(&checkpoint)?;
    for segment in &segments {
        let name = format!("{:08}", segment.index);
        std::fs::rename(wal.join(&name), checkpoint.join(&name))?;
    }
    std::fs::write(wal.join(format!("{:08}", last + 1)), b"")?;

    let db = Db::open_with_options(&path, options.clone())?;
    let names: Vec<String> = (0..100).map(|i| format!("s{i}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    scrape_series(&db, 0, 9 * HOUR, &names)?;
    // Samples past truncation keep the large series in the next checkpoint.
    let mut app = db.appender();
    for value in &values {
        app.append(None, &[("__name__", "big"), ("v", value)], 9 * HOUR, 2.0)?;
    }
    app.commit()?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    let rolled = prometheus_tsdb::last_wal_checkpoint(&wal)?.expect("checkpoint");
    assert!(rolled.index > last, "{} <= {last}", rolled.index);
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(dump(&db.view()?)?, before);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Issue #48: head chunk file truncation must keep the files holding chunks
// m-mapped this session that are still in the head. Reopening skips the WAL
// samples before the newest m-mapped chunk, so a deleted file loses them.
#[test]
fn chunk_file_truncation_keeps_chunks_mmapped_this_session() -> Result<()> {
    let path = dir("live-chunk-files");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            head_chunks_mmap_interval: None,
            ..options()
        },
    )?;
    // Every 30s, so head chunks span one hour.
    let append = |from: i64, to: i64| -> Result<()> {
        let mut app = db.appender();
        let mut t = from;
        while t <= to {
            app.append(None, &[("__name__", "m")], t, t as f64)?;
            t += 30_000;
        }
        app.commit()
    };
    append(0, 5 * HOUR)?;
    // 000001 holds the chunks up to [4h, 5h).
    assert!(db.mmap_head_chunks()? > 0);
    // Compacts [0, 2h) and closes 000001; [4h, 5h) is still in the head.
    db.compact()?;
    append(5 * HOUR + 30_000, 6 * HOUR)?;
    // 000002 holds [5h, 6h).
    assert!(db.mmap_head_chunks()? > 0);
    // Compacts [2h, 4h): 000001 must survive for [4h, 5h).
    db.compact()?;
    assert!(path.join("chunks_head").join("000001").exists());
    let before = dump(&db.view()?)?;
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

fn exemplar_options() -> DbOptions {
    DbOptions {
        replay: ReplayOptions {
            max_exemplars: 100,
            ..Default::default()
        },
        ..options()
    }
}

fn exemplar(timestamp: i64) -> Exemplar {
    Exemplar {
        labels: vec![("trace_id".to_owned(), "a".to_owned())],
        timestamp,
        value: 1.0,
        has_timestamp: true,
    }
}

// Whether the head index of a fresh view lists `__name__=name`.
fn head_lists(db: &Db, name: &str) -> Result<bool> {
    let view = db.view()?;
    Ok(view
        .head_reader()
        .index()
        .postings("__name__", name)
        .next()
        .is_some())
}

// Issue #14 review: an uncommitted exemplar protects its series from head
// GC, but must not publish an uncommitted series definition.
#[test]
fn uncommitted_exemplar_keeps_pending_definition_private() -> Result<()> {
    let path = dir("exemplar-private");
    let db = Db::open_with_options(&path, exemplar_options())?;
    let mut app = db.appender();
    let labels = [("__name__", "new")];
    let reference = app.append(None, &labels, 0, 1.0)?;
    app.append_exemplar(Some(reference), &labels, exemplar(0))?;
    assert!(!head_lists(&db, "new")?, "listed before commit");
    app.rollback()?;
    assert!(!head_lists(&db, "new")?, "listed after rollback");
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Issue #14: head GC keeps a series whose samples moved to a block while an
// exemplar appended at or after the new head minimum protects it, even if
// that appender rolled back, as Go's AppendExemplar does.
#[test]
fn rolled_back_exemplar_keeps_series_through_head_gc() -> Result<()> {
    let path = dir("exemplar-gc");
    let db = Db::open_with_options(&path, exemplar_options())?;
    let labels = [("__name__", "ex")];
    let mut app = db.appender();
    let reference = app.append(None, &labels, 0, 1.0)?;
    app.commit()?;
    let mut app = db.appender();
    app.append_exemplar(Some(reference), &labels, exemplar(3 * HOUR))?;
    app.rollback()?;
    scrape(&db, 0, 4 * HOUR)?;
    db.compact()?;
    // The block holds [0, 2h); the rolled back exemplar at 3h keeps ex.
    let mut app = db.appender();
    app.append_exemplar(None, &labels, exemplar(3 * HOUR + 1))?;
    app.commit()?;
    assert!(head_lists(&db, "ex")?);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

fn dir_size(path: &std::path::Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .map(|entry| entry.unwrap())
        .map(|entry| match entry.file_type().unwrap().is_dir() {
            true => dir_size(&entry.path()),
            false => entry.metadata().unwrap().len(),
        })
        .sum()
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        if entry.file_name() == "lock" {
            continue;
        }
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

// A deliberate difference from Go (owner decision, #40): Go's DB.Open runs
// size retention over every block on disk, so compacted parents that a crash
// left next to their merged child count against the limit and can push the
// child out, deleting its data with the parents. Db::open drops the parents
// first, so they never count. The oracle cannot script a crash; the parents
// are copied back from before the compaction instead.
#[test]
fn startup_size_retention_ignores_compacted_parents_left_on_disk() -> Result<()> {
    let path = dir("startup-parents");
    let leveled = DbOptions {
        max_block_duration_ms: 6 * HOUR,
        ..options()
    };
    let db = Db::open_with_options(&path, leveled.clone())?;
    scrape(&db, 0, 15 * HOUR)?;
    db.compact()?;
    let before = dir("startup-parents-before");
    copy_dir(&path, &before)?;
    scrape(&db, 15 * HOUR, 21 * HOUR)?;
    db.compact()?;
    assert_eq!(
        blocks(&db)?,
        [
            (0, 6 * HOUR, 2),
            (6 * HOUR, 12 * HOUR, 2),
            (12 * HOUR, 14 * HOUR, 1),
            (14 * HOUR, 16 * HOUR, 1),
            (16 * HOUR, 18 * HOUR, 1)
        ]
    );
    let store = db.store()?;
    let child = Arc::clone(&store.blocks()[1]);
    let newer: u64 = store.blocks()[2..].iter().map(|b| b.size()).sum();
    drop((store, db));
    let crashed = dir("startup-parents-crashed");
    copy_dir(&path, &crashed)?;
    // The parents come back under fixed directory names, which sort before
    // the child's: Go orders blocks newest first by maximum time and keeps
    // directory order for the child and its newest parent, which tie.
    let mut newest_parent = None;
    for (i, parent) in child.meta().compaction.parents.iter().enumerate() {
        let name = format!("{:026}", i + 1);
        copy_dir(&before.join(&parent.ulid), &crashed.join(&name))?;
        if parent.max_time == child.meta().max_time {
            newest_parent = Some(Block::open(crashed.join(&name))?);
        }
    }
    let newest_parent = newest_parent.expect("a parent ends with the child");
    let head: u64 = ["wal", "wbl", "chunks_head"]
        .iter()
        .map(|name| dir_size(&crashed.join(name)))
        .sum();
    // Go: the newer blocks, the newest parent, then the child exceeds the
    // limit, so Go deletes the child and everything older. Rust: the newer
    // blocks and the child fit; only the oldest block exceeds it.
    let max_bytes = head + newer + newest_parent.size() + child.size() - 1;
    drop(newest_parent);
    let reopened = Db::open_with_options(
        &crashed,
        DbOptions {
            max_bytes: i64::try_from(max_bytes).unwrap(),
            ..leveled
        },
    )?;
    assert_eq!(
        blocks(&reopened)?,
        [
            (6 * HOUR, 12 * HOUR, 2),
            (12 * HOUR, 14 * HOUR, 1),
            (14 * HOUR, 16 * HOUR, 1),
            (16 * HOUR, 18 * HOUR, 1)
        ]
    );
    let dirs = std::fs::read_dir(&crashed)?
        .filter(|e| e.as_ref().unwrap().path().join("meta.json").exists())
        .count();
    assert_eq!(dirs, 4, "parents and the oldest block deleted");
    drop(reopened);
    for dir in [path, before, crashed] {
        let _ = std::fs::remove_dir_all(dir);
    }
    Ok(())
}

// Like Go's reloadBlocks (owner decision, #40): size retention after a
// leveled compaction counts the compacted parents, still on disk. The
// newest parent shares the child's maximum time and sorts before it, so
// its bytes push the child over `max_bytes`, and the child is deleted with
// its parents although the child alone fits (the case found in the PR #115
// review). `Db::open` differs on purpose: see the test above.
#[test]
fn size_retention_after_leveled_compaction_counts_parents_like_go() -> Result<()> {
    let path = dir("leveled-retention-child");
    // Four 2h blocks without leveled compaction, and a head of 8h to 11h.
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 0, 11 * HOUR)?;
    db.compact()?;
    assert_eq!(
        blocks(&db)?,
        [
            (0, 2 * HOUR, 1),
            (2 * HOUR, 4 * HOUR, 1),
            (4 * HOUR, 6 * HOUR, 1),
            (6 * HOUR, 8 * HOUR, 1)
        ]
    );
    let names: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|b| b.path().to_path_buf())
        .collect();
    drop(db);
    // Fixed directory names, oldest first, so the tied parent always sorts
    // before the child, whose name is a fresh ULID.
    for (i, from) in names.iter().enumerate() {
        std::fs::rename(from, path.join(format!("{:026}", i + 1)))?;
    }
    let leveled = DbOptions {
        max_block_duration_ms: 6 * HOUR,
        ..options()
    };
    // A dry run on a copy, without a limit, gives the sizes the real run sees.
    let dry = dir("leveled-retention-child-dry");
    copy_dir(&path, &dry)?;
    let db = Db::open_with_options(&dry, leveled.clone())?;
    let head: u64 = ["wal", "wbl", "chunks_head"]
        .iter()
        .map(|name| dir_size(&dry.join(name)))
        .sum();
    let parents: Vec<u64> = db.store()?.blocks()[..3].iter().map(|b| b.size()).collect();
    db.compact()?;
    assert_eq!(
        blocks(&db)?,
        [(0, 6 * HOUR, 2), (6 * HOUR, 8 * HOUR, 1)],
        "the dry run merges the first three blocks"
    );
    let store = db.store()?;
    let (child, newer) = (store.blocks()[0].size(), store.blocks()[1].size());
    let newer_samples = dump(&db.view()?)?
        .iter()
        .map(|(_, samples)| samples.iter().filter(|s| s.0 >= 6 * HOUR).count())
        .sum::<usize>();
    drop((store, db));
    // Opening keeps the four blocks, and the child and the newer block fit
    // without the parents; counting the newest parent before the child does
    // not.
    let max_bytes = (head + parents.iter().sum::<u64>() + newer).max(head + newer + child);
    assert!(head + newer + parents[2] + child > max_bytes);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            max_bytes: i64::try_from(max_bytes).unwrap(),
            ..leveled
        },
    )?;
    assert_eq!(blocks(&db)?.len(), 4, "opening deletes nothing");
    db.compact()?;
    // Go deletes the child and, as parents, the three source blocks.
    assert_eq!(blocks(&db)?, [(6 * HOUR, 8 * HOUR, 1)]);
    let dirs = std::fs::read_dir(&path)?
        .filter(|e| e.as_ref().unwrap().path().join("meta.json").exists())
        .count();
    assert_eq!(dirs, 1);
    let left = dump(&db.view()?)?
        .iter()
        .map(|(_, samples)| samples.len())
        .sum::<usize>();
    assert_eq!(
        left, newer_samples,
        "only the newer block and the head remain"
    );
    drop(db);
    for dir in [path, dry] {
        let _ = std::fs::remove_dir_all(dir);
    }
    Ok(())
}

// A WAL segment holding `record` in one full record, padded to a page.
fn wal_segment(record: &[u8]) -> Vec<u8> {
    wal_segment_records(&[record])
}

// A WAL segment holding each of `records` in one full record, padded to a
// page.
fn wal_segment_records(records: &[&[u8]]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for record in records {
        let mut crc = !0u32;
        for &byte in *record {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
            }
        }
        bytes.push(1);
        bytes.extend_from_slice(&(record.len() as u16).to_be_bytes());
        bytes.extend_from_slice(&(!crc).to_be_bytes());
        bytes.extend_from_slice(record);
    }
    assert!(bytes.len() <= 32 * 1024);
    bytes.resize(32 * 1024, 0);
    bytes
}

fn varint(out: &mut Vec<u8>, value: i64) {
    let mut value = ((value << 1) ^ (value >> 63)) as u64;
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

#[test]
fn checkpoint_keeps_wal_series_aliases() -> Result<()> {
    // Two series records give one label set the references 1 and 2; the
    // samples after them use 2. Checkpointing the series segments must keep
    // the alias, or reopening drops the samples as unknown series.
    let path = dir("alias");
    let wal = path.join("wal");
    std::fs::create_dir_all(&wal).unwrap();
    let series = alias_series_record;
    let samples = alias_samples_record();
    std::fs::write(wal.join("00000000"), wal_segment(&series(1))).unwrap();
    std::fs::write(wal.join("00000001"), wal_segment(&series(2))).unwrap();
    std::fs::write(wal.join("00000002"), wal_segment(&samples)).unwrap();
    let db = Db::open_with_options(&path, options())?;
    let before = dump(&db.view()?)?;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].1.len(), 10);
    db.compact()?;
    let checkpoint = prometheus_tsdb::last_wal_checkpoint(&wal)?.expect("checkpoint");
    assert_eq!(checkpoint.index, 1);
    assert_eq!(dump(&db.view()?)?, before);
    drop(db);
    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.replay_stats().unknown_series_samples, 0);
    assert_eq!(dump(&reopened)?, before);
    Ok(())
}

// A series record giving `{__name__="m"}` the reference `reference`.
fn alias_series_record(reference: u64) -> Vec<u8> {
    let mut record = vec![1];
    record.extend_from_slice(&reference.to_be_bytes());
    record.extend_from_slice(&[1, 8]);
    record.extend_from_slice(b"__name__");
    record.push(1);
    record.extend_from_slice(b"m");
    record
}

// Ten hourly float samples on reference 2.
fn alias_samples_record() -> Vec<u8> {
    let mut samples = vec![2];
    samples.extend_from_slice(&2u64.to_be_bytes());
    samples.extend_from_slice(&0i64.to_be_bytes());
    for hour in 0..10 {
        varint(&mut samples, 0);
        varint(&mut samples, hour * HOUR);
        samples.extend_from_slice(&(hour as f64).to_bits().to_be_bytes());
    }
    samples
}

#[test]
fn checkpoint_keeps_latest_metadata_across_wal_aliases() -> Result<()> {
    // References 1 and 2 alias one series. An older metadata update on 2 is
    // followed by a newer one on 1. The checkpoint keeps both, and must
    // replay the newer one last, or reopening restores the older value.
    let path = dir("alias-metadata");
    let wal = path.join("wal");
    std::fs::create_dir_all(&wal).unwrap();
    let mut metadata = vec![6];
    for (reference, help) in [(2u8, "old"), (1, "new")] {
        metadata.extend_from_slice(&[reference, 1, 2]);
        for value in ["UNIT", "", "HELP", help] {
            metadata.push(value.len() as u8);
            metadata.extend_from_slice(value.as_bytes());
        }
    }
    std::fs::write(wal.join("00000000"), wal_segment(&alias_series_record(1))).unwrap();
    std::fs::write(
        wal.join("00000001"),
        wal_segment_records(&[&alias_series_record(2), &metadata]),
    )
    .unwrap();
    std::fs::write(wal.join("00000002"), wal_segment(&alias_samples_record())).unwrap();
    let db = Db::open_with_options(&path, options())?;
    db.compact()?;
    let checkpoint = prometheus_tsdb::last_wal_checkpoint(&wal)?.expect("checkpoint");
    assert_eq!(checkpoint.index, 1);
    drop(db);
    // Like Go, only metadata differing from the replayed one is logged.
    let db = Db::open_with_options(&path, options())?;
    let mut app = db.appender();
    app.update_metadata(
        None,
        &[("__name__", "m")],
        Metadata {
            metric_type: 1,
            unit: String::new(),
            help: "new".to_owned(),
        },
    )?;
    app.commit()?;
    drop(db);
    let logged = prometheus_tsdb::WalReader::new(prometheus_tsdb::WalSegmentsReader::open(&wal)?)
        .map(|record| prometheus_tsdb::decode_record(&record?))
        .filter(|record| matches!(record, Ok(prometheus_tsdb::WalRecord::Metadata(_))))
        .count();
    assert_eq!(logged, 0, "reopen restored the older metadata");
    Ok(())
}

#[test]
fn checkpoint_keeps_aliases_of_collected_series_until_they_expire() -> Result<()> {
    // References 1 and 2 alias `m`, whose samples on 2 are all below the
    // head block. Head GC collects `m` and drops its references from the
    // index, but like Go's walExpiries they expire at the head minimum, so
    // the first checkpoint still holds both series records.
    let path = dir("collected-alias");
    let wal = path.join("wal");
    std::fs::create_dir_all(&wal).unwrap();
    let mut keep = vec![1];
    keep.extend_from_slice(&3u64.to_be_bytes());
    keep.extend_from_slice(&[1, 8]);
    keep.extend_from_slice(b"__name__");
    keep.push(4);
    keep.extend_from_slice(b"keep");
    let samples = |reference: u64, hours: std::ops::RangeInclusive<i64>| {
        let mut record = vec![2];
        record.extend_from_slice(&reference.to_be_bytes());
        record.extend_from_slice(&0i64.to_be_bytes());
        for hour in hours {
            varint(&mut record, 0);
            varint(&mut record, hour * HOUR);
            record.extend_from_slice(&(hour as f64).to_bits().to_be_bytes());
        }
        record
    };
    std::fs::write(wal.join("00000000"), wal_segment(&alias_series_record(1))).unwrap();
    std::fs::write(wal.join("00000001"), wal_segment(&alias_series_record(2))).unwrap();
    std::fs::write(
        wal.join("00000002"),
        wal_segment_records(&[&keep, &samples(3, 0..=5)]),
    )
    .unwrap();
    std::fs::write(wal.join("00000003"), wal_segment(&samples(2, 0..=1))).unwrap();
    let db = Db::open_with_options(&path, options())?;
    assert_eq!(dump(&db.view()?)?.len(), 2);
    db.compact()?;
    let checkpoint = prometheus_tsdb::last_wal_checkpoint(&wal)?.expect("checkpoint");
    assert_eq!(checkpoint.index, 2);
    let mut references = Vec::new();
    for record in
        prometheus_tsdb::WalReader::new(prometheus_tsdb::WalSegmentsReader::open(&checkpoint.path)?)
    {
        if let prometheus_tsdb::WalRecord::Series(series) =
            prometheus_tsdb::decode_record(&record?)?
        {
            references.extend(series.iter().map(|series| series.reference));
        }
    }
    references.sort_unstable();
    assert_eq!(references, [1, 2, 3]);
    let live = dump(&db.view()?)?;
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    Ok(())
}

#[test]
fn head_gc_raises_min_time_to_appendable_min_valid_time() -> Result<()> {
    // Issue #17: old series 0..2h, new series 5h..5h30. After compacting
    // [0, 2h), head GC raises head min time to min(actualMint=5h,
    // appendableMinValidTime=5.5h-1h=4.5h) = 4.5h (16_200_000 ms) and does
    // not cut an empty [2h, 4h) block.
    let path = dir("gc-actual-min-clamped");
    let db = Db::open_with_options(&path, options())?;
    scrape_series(&db, 0, 2 * HOUR, &["old"])?;
    scrape_series(&db, 5 * HOUR, 5 * HOUR + 30 * 60_000, &["new"])?;
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "m"), ("s", "new")],
        5 * HOUR + 30 * 60_000,
        (5 * HOUR + 30 * 60_000) as f64,
    )?;
    app.commit()?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    assert_eq!(blocks(&db)?, [(0, 2 * HOUR, 1)]);
    let view = db.view()?;
    assert_eq!(view.head_reader().min_time(), Some(16_200_000));
    assert_eq!(dump(&view)?, before);
    drop((view, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_raises_min_time_to_actual_min_below_appendable_window() -> Result<()> {
    // When surviving series start at 3h while appendableMinValidTime is 4.5h,
    // head GC raises head min time to 3h (actualMint), not 4.5h.
    let path = dir("gc-actual-min-unclamped");
    let db = Db::open_with_options(&path, options())?;
    scrape_series(&db, 0, 2 * HOUR, &["old"])?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m"), ("s", "mid")], 3 * HOUR, 1.0)?;
    app.append(
        None,
        &[("__name__", "m"), ("s", "new")],
        5 * HOUR + 30 * 60_000,
        2.0,
    )?;
    app.commit()?;
    let before = dump(&db.view()?)?;
    db.compact()?;
    assert_eq!(blocks(&db)?, [(0, 2 * HOUR, 1)]);
    let view = db.view()?;
    assert_eq!(view.head_reader().min_time(), Some(3 * HOUR));
    assert_eq!(dump(&view)?, before);
    drop((view, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_raising_min_time_preserves_tombstones_for_surviving_ooo_samples() -> Result<()> {
    // Regression test: with in-order samples at 0h, 1h, 4.75h and a deleted OOO
    // sample at 3h, compacting [0, 2h) raises the head minimum to 3.75h, but
    // the 3h tombstone must survive through OOO compaction so the deleted OOO
    // sample is never resurrected in an OOO block.
    let path = dir("gc-ooo-tombstone");
    let opts = DbOptions {
        out_of_order_time_window_ms: 6 * HOUR,
        ..options()
    };
    let db = Db::open_with_options(&path, opts)?;
    let labels = [("__name__", "m")];
    let mut app = db.appender();
    let r = app.append(None, &labels, 0, 0.0)?;
    app.append(Some(r), &labels, HOUR, 1.0)?;
    app.append(Some(r), &labels, 19 * HOUR / 4, 4.75)?;
    app.commit()?;
    let mut app = db.appender();
    app.append(Some(r), &labels, 3 * HOUR, 3.0)?;
    app.commit()?;

    db.delete(
        3 * HOUR..=3 * HOUR,
        &[prometheus_tsdb::Matcher::equal("__name__", "m")],
    )?;
    let before = dump(&db.view()?)?;
    assert_eq!(before.len(), 1);
    assert_eq!(
        before[0].1.iter().map(|&(t, _)| t).collect::<Vec<_>>(),
        [0, HOUR, 19 * HOUR / 4]
    );

    db.compact()?;
    let view = db.view()?;
    assert_eq!(view.head_reader().min_time(), Some(15 * HOUR / 4));
    assert_eq!(dump(&view)?, before);
    drop((view, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, before);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_ooo_only_survivor_holds_back_min_time_raise_until_ooo_gc() -> Result<()> {
    // Match Go bd517f66: when an OOO-only series survives the first head GC
    // while another series starts at 5.5h, head GC holds back raising the
    // minimum (checkpointing at 4h) until OOO GC removes the OOO-only series
    // and raises the head minimum to 4.5h (16_200_000 ms).
    let path = dir("gc-ooo-only-survivor");
    let opts = DbOptions {
        out_of_order_time_window_ms: 6 * HOUR,
        ..options()
    };
    {
        let db = Db::open_with_options(&path, opts.clone())?;
        let old = [("__name__", "only_ooo")];
        let mut app = db.appender();
        let r = app.append(None, &old, 0, 0.0)?;
        app.append(Some(r), &old, HOUR, 1.0)?;
        app.commit()?;
        let mut app = db.appender();
        app.append(Some(r), &old, HOUR / 2, 0.5)?;
        app.commit()?;
    }
    // Create enough WAL segments so compaction writes a checkpoint.
    for _ in 0..3 {
        let _ = Db::open_with_options(&path, opts.clone())?;
    }
    let db = Db::open_with_options(&path, opts)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "keep")], 11 * HOUR / 2, 5.5)?;
    app.commit()?;

    db.compact()?;
    let view = db.view()?;
    assert_eq!(view.head_reader().min_time(), Some(16_200_000));
    assert_eq!(
        prometheus_tsdb::read_min_valid_time(path.join("wal"))?,
        Some(4 * HOUR)
    );
    drop((view, db));
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_ooo_only_survivor_expires_collected_series_at_checkpoint() -> Result<()> {
    // When an OOO-only survivor holds back raising the head minimum during the
    // first head GC (at 2h), a series collected at 2h must expire at the 4h
    // checkpoint rather than being pinned to a later in-order series' 5.5h min.
    let path = dir("gc-ooo-only-expiry");
    let opts = DbOptions {
        out_of_order_time_window_ms: 6 * HOUR,
        ..options()
    };
    {
        let db = Db::open_with_options(&path, opts.clone())?;
        let old = [("__name__", "only_ooo")];
        let mut app = db.appender();
        app.append(None, &[("__name__", "collected")], 0, 0.0)?;
        let r = app.append(None, &old, 0, 0.0)?;
        app.append(Some(r), &old, HOUR, 1.0)?;
        app.commit()?;
        let mut app = db.appender();
        app.append(Some(r), &old, HOUR / 2, 0.5)?;
        app.commit()?;
    }
    for _ in 0..3 {
        let _ = Db::open_with_options(&path, opts.clone())?;
    }
    let db = Db::open_with_options(&path, opts)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "keep")], 11 * HOUR / 2, 5.5)?;
    app.commit()?;

    db.compact()?;
    let wal = path.join("wal");
    assert_eq!(prometheus_tsdb::read_min_valid_time(&wal)?, Some(4 * HOUR));
    let checkpoint = prometheus_tsdb::last_wal_checkpoint(&wal)?.expect("checkpoint");
    let mut names = Vec::new();
    for record in
        prometheus_tsdb::WalReader::new(prometheus_tsdb::WalSegmentsReader::open(&checkpoint.path)?)
    {
        if let prometheus_tsdb::WalRecord::Series(series) =
            prometheus_tsdb::decode_record(&record?)?
        {
            for s in series {
                names.extend(s.labels);
            }
        }
    }
    assert!(
        !names
            .iter()
            .any(|(key, value)| key == "__name__" && value == "collected"),
        "{names:?}"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn reversed_wal_tombstones_are_not_double_normalized_on_live_open() -> Result<()> {
    // Regression test: LiveHead::open must not normalize reversed WAL
    // tombstones ahead of finish_series, or double normalization changes the
    // resulting intervals and which samples compaction writes.
    let path = dir("reversed-tombstones");
    let opts = options();
    let reference = {
        let db = Db::open_with_options(&path, opts.clone())?;
        let labels = [("__name__", "m")];
        let mut app = db.appender();
        let mut reference = None;
        for t in (0..17).chain([4 * HOUR]) {
            reference = Some(app.append(reference, &labels, t, t as f64)?);
        }
        app.commit()?;
        reference.unwrap().get()
    };
    let stones = [(11u8, 13u8), (15, 7), (10, 4), (13, 5), (7, 11), (6, 1)];
    let mut record = vec![3];
    for (a, b) in stones {
        record.extend_from_slice(&reference.to_be_bytes());
        record.extend_from_slice(&[a * 2, b * 2]);
    }
    std::fs::write(path.join("wal/00000001"), wal_segment(&record))?;

    let tsdb = Tsdb::open(&path)?;
    let tsdb_intervals: Vec<_> = tsdb
        .head_reader()
        .series()
        .next()
        .unwrap()
        .tombstones()
        .to_vec();
    drop(tsdb);

    let db = Db::open_with_options(&path, opts)?;
    let view = db.view()?;
    let live_intervals: Vec<_> = view
        .head_reader()
        .series()
        .next()
        .unwrap()
        .tombstones()
        .to_vec();
    assert_eq!(live_intervals, tsdb_intervals);
    drop(view);

    db.compact()?;
    let after = dump(&db.view()?)?;
    assert_eq!(
        after[0].1.iter().map(|&(t, _)| t).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 5, 6, 14, 15, 16, 4 * HOUR]
    );
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, after);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_raising_min_time_keeps_exemplar_only_series_when_ooo_is_empty() -> Result<()> {
    // Match Go: with OOO enabled but no OOO data, truncateOOO does not run a
    // second head GC after head compaction raised minTime to 3.75h, so a
    // series kept through 2h GC by a 3h exemplar remains valid for later
    // exemplar appends.
    let path = dir("gc-exemplar-no-ooo");
    let opts = DbOptions {
        out_of_order_time_window_ms: 6 * HOUR,
        replay: ReplayOptions {
            max_exemplars: 100,
            ..options().replay
        },
        ..options()
    };
    let db = Db::open_with_options(&path, opts)?;
    let old = [("__name__", "x")];
    let mut app = db.appender();
    let reference = app.append(None, &old, 0, 1.0)?;
    app.append(Some(reference), &old, HOUR, 2.0)?;
    app.append(None, &[("__name__", "keep")], 19 * HOUR / 4, 3.0)?;
    app.append_exemplar(
        Some(reference),
        &old,
        Exemplar {
            labels: vec![("trace_id".to_owned(), "a".to_owned())],
            timestamp: 3 * HOUR,
            value: 1.0,
            has_timestamp: true,
        },
    )?;
    app.commit()?;

    db.compact()?;
    let view = db.view()?;
    assert_eq!(view.head_reader().min_time(), Some(15 * HOUR / 4));
    assert_eq!(view.head_reader().stats("__name__", 10).num_series, 2);
    drop(view);

    let mut app = db.appender();
    let got = app.append_exemplar(
        Some(reference),
        &[] as &[(&str, &str)],
        Exemplar {
            labels: vec![("trace_id".to_owned(), "b".to_owned())],
            timestamp: 3 * HOUR + 1,
            value: 1.0,
            has_timestamp: true,
        },
    )?;
    assert_eq!(got, reference);
    app.rollback()?;
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_raising_min_time_keeps_exemplar_only_series_visible_in_index() -> Result<()> {
    // Reopen with an exemplar-only series at 5h, then compact through 4h while
    // another series starts at 6.75h (raising head min to 5.75h): the retained
    // exemplar-only series must remain visible in the head index and views.
    let path = dir("gc-exemplar-visible-index");
    let opts = DbOptions {
        replay: ReplayOptions {
            max_exemplars: 100,
            ..options().replay
        },
        ..options()
    };
    {
        let db = Db::open_with_options(&path, opts.clone())?;
        let ex_labels = [("__name__", "ex_only")];
        let mut app = db.appender();
        let r = app.append(None, &ex_labels, 2 * HOUR, 1.0)?;
        app.append(None, &[("__name__", "keep")], 2 * HOUR, 1.0)?;
        app.append(None, &[("__name__", "keep")], 27 * HOUR / 4, 2.0)?;
        app.append_exemplar(
            Some(r),
            &ex_labels,
            Exemplar {
                labels: vec![("trace_id".to_owned(), "t".to_owned())],
                timestamp: 5 * HOUR,
                value: 1.0,
                has_timestamp: true,
            },
        )?;
        app.commit()?;
    }
    let db = Db::open_with_options(&path, opts)?;
    db.compact()?;
    let view = db.view()?;
    assert_eq!(view.head_reader().min_time(), Some(23 * HOUR / 4));
    let query = view.querier(4 * HOUR..7 * HOUR)?;
    assert_eq!(query.label_values("__name__", &[])?, ["ex_only", "keep"]);
    assert_eq!(view.head_reader().stats("__name__", 10).num_series, 2);
    drop(query);
    drop(view);

    // Compacting the next range while `ex_only` is still retained by `gc_cutoff`
    // (4h) must keep its label symbol in the block's symbol table, matching Go's
    // `MemPostings.Symbols`.
    let mut app = db.appender();
    app.append(None, &[("__name__", "other")], 23 * HOUR / 4 + 1000, 1.0)?;
    app.append(None, &[("__name__", "other")], 9 * HOUR, 2.0)?;
    app.commit()?;
    db.compact()?;
    let store = db.store()?;
    let second = store
        .blocks()
        .iter()
        .find(|block| block.meta().max_time == 6 * HOUR)
        .expect("compacted block for [5.75h, 6h)");
    let symbols: Vec<&str> = second.index().symbols().collect();
    assert!(
        symbols.contains(&"ex_only"),
        "expected retained exemplar-only series symbol in block table, got {symbols:?}"
    );
    drop((store, db));
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

fn dump_store(store: &prometheus_tsdb::Store) -> Result<Dump> {
    let query = store.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let name = format!("{:?}", series.labels());
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float");
            };
            samples.push((sample.timestamp, value.to_bits()));
        }
        out.push((name, samples));
    }
    Ok(out)
}

fn dump_read_only(db: &prometheus_tsdb::ReadOnlyDb) -> Result<Dump> {
    let end = db.store()?.blocks().last().map_or(0, |b| b.meta().max_time);
    let query = db.querier(i64::MIN..end)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let name = format!("{:?}", series.labels());
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float");
            };
            samples.push((sample.timestamp, value.to_bits()));
        }
        out.push((name, samples));
    }
    Ok(out)
}

#[test]
fn snapshot_without_head_copies_blocks_and_survives_source_mutations() -> Result<()> {
    let path = dir("snapshot-no-head");
    let snap = dir("snapshot-no-head-out");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 0, 7 * HOUR)?;
    db.compact()?;

    let source_store = db.store()?;
    assert_eq!(source_store.blocks().len(), 2);
    let expected_blocks = dump_store(&source_store)?;

    db.snapshot(&snap, false)?;

    // Snapshot has only persisted blocks, excluding head-only samples.
    let snap_store = prometheus_tsdb::Store::open(&snap)?;
    assert_eq!(snap_store.blocks().len(), 2);
    assert_eq!(dump_store(&snap_store)?, expected_blocks);
    let snap_ro = prometheus_tsdb::ReadOnlyDb::open(&snap)?;
    assert_eq!(dump_read_only(&snap_ro)?, expected_blocks);

    // Persisted block files are hard-linked on Unix.
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let src_block = &source_store.blocks()[0];
        let snap_block_dir = snap.join(&src_block.meta().ulid);
        assert_eq!(
            std::fs::metadata(src_block.path().join("index"))?.ino(),
            std::fs::metadata(snap_block_dir.join("index"))?.ino()
        );
        assert_eq!(
            std::fs::metadata(src_block.path().join("meta.json"))?.ino(),
            std::fs::metadata(snap_block_dir.join("meta.json"))?.ino()
        );
    }

    // Mutate, delete, clean tombstones, compact further, and drop source DB.
    db.delete(0..=4 * HOUR, &[prometheus_tsdb::Matcher::equal("s", "a")])?;
    db.clean_tombstones()?;
    scrape(&db, 7 * HOUR, 10 * HOUR)?;
    db.compact()?;
    drop(source_store);
    drop(db);
    std::fs::remove_dir_all(&path)?;

    // Snapshot remains intact and readable after source mutations and removal.
    let snap_store_after = prometheus_tsdb::Store::open(&snap)?;
    assert_eq!(dump_store(&snap_store_after)?, expected_blocks);
    let snap_ro_after = prometheus_tsdb::ReadOnlyDb::open(&snap)?;
    assert_eq!(dump_read_only(&snap_ro_after)?, expected_blocks);

    std::fs::remove_dir_all(&snap)?;
    Ok(())
}

#[test]
fn snapshot_with_head_includes_blocks_and_head_without_mutating_source() -> Result<()> {
    let path = dir("snapshot-with-head");
    let snap = dir("snapshot-with-head-out");
    let db = Db::open_with_options(&path, options())?;

    // Empty head writes no blocks.
    let empty_snap = dir("snapshot-empty-head");
    db.snapshot(&empty_snap, true)?;
    assert!(
        prometheus_tsdb::Store::open(&empty_snap)?
            .blocks()
            .is_empty()
    );
    std::fs::remove_dir_all(&empty_snap)?;

    scrape(&db, 0, 7 * HOUR)?;
    db.compact()?;
    // Add one more head-only sample after compaction.
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "m"), ("s", "c")],
        7 * HOUR + 60_000,
        42.0,
    )?;
    app.commit()?;

    let expected = dump(&db.view()?)?;
    let source_block_count = db.store()?.blocks().len();
    assert_eq!(source_block_count, 2);

    db.snapshot(&snap, true)?;

    // Snapshot includes the 2 persisted blocks + 1 head block with identical data.
    let snap_store = prometheus_tsdb::Store::open(&snap)?;
    assert_eq!(snap_store.blocks().len(), source_block_count + 1);
    assert_eq!(dump_store(&snap_store)?, expected);
    let snap_ro = prometheus_tsdb::ReadOnlyDb::open(&snap)?;
    assert_eq!(dump_read_only(&snap_ro)?, expected);

    // Source DB head and blocks were not mutated or truncated.
    assert_eq!(db.store()?.blocks().len(), source_block_count);
    assert_eq!(dump(&db.view()?)?, expected);

    drop(db);
    std::fs::remove_dir_all(&path)?;
    std::fs::remove_dir_all(&snap)?;

    // Head with a sample at i64::MAX cannot fit in a half-open [min, max)
    // block range and must fail cleanly without overflow or partial output;
    // samples up to i64::MAX - 1 snapshot cleanly with max_time == i64::MAX.
    let max_path = dir("snapshot-max-i64");
    let max_snap = dir("snapshot-max-i64-out");
    let db = Db::open_with_options(&max_path, options())?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "max_ts")], i64::MAX - 1000, 1.0)?;
    app.append(None, &[("__name__", "max_ts")], i64::MAX - 1, 2.0)?;
    app.commit()?;
    db.snapshot(&max_snap, true)?;
    let max_store = prometheus_tsdb::Store::open(&max_snap)?;
    assert_eq!(max_store.blocks().len(), 1);
    let max_block = &max_store.blocks()[0];
    assert_eq!(max_block.meta().min_time, i64::MAX - 1000);
    assert_eq!(max_block.meta().max_time, i64::MAX);
    assert_eq!(
        dump_store(&max_store)?[0].1,
        vec![
            (i64::MAX - 1000, 1.0_f64.to_bits()),
            (i64::MAX - 1, 2.0_f64.to_bits()),
        ]
    );
    std::fs::remove_dir_all(&max_snap)?;

    let mut app = db.appender();
    app.append(None, &[("__name__", "max_ts")], i64::MAX, 3.0)?;
    app.commit()?;
    let err_max = db.snapshot(&max_snap, true).unwrap_err();
    assert!(
        matches!(err_max.kind(), ErrorKind::InvalidData(_)),
        "{err_max:?}"
    );
    assert!(!max_snap.exists());

    drop(db);
    std::fs::remove_dir_all(&max_path)?;
    Ok(())
}

#[test]
fn snapshot_rejects_base_dir_and_ulid_dir() -> Result<()> {
    let path = dir("snapshot-reject");
    let db = Db::open_with_options(&path, options())?;

    let err_root = db.snapshot(&path, true).unwrap_err();
    assert!(
        matches!(err_root.kind(), ErrorKind::InvalidData(_)),
        "{err_root:?}"
    );

    let err_dot = db.snapshot(path.join("."), false).unwrap_err();
    assert!(
        matches!(err_dot.kind(), ErrorKind::InvalidData(_)),
        "{err_dot:?}"
    );

    let ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let err_bare_ulid = db.snapshot(ulid, false).unwrap_err();
    assert!(
        matches!(err_bare_ulid.kind(), ErrorKind::InvalidData(_)),
        "{err_bare_ulid:?}"
    );

    let ulid_dir = path.join(ulid);
    let err_path_ulid = db.snapshot(&ulid_dir, true).unwrap_err();
    assert!(
        matches!(err_path_ulid.kind(), ErrorKind::InvalidData(_)),
        "{err_path_ulid:?}"
    );
    assert!(!ulid_dir.exists());

    // Reserved database-managed storage paths must be rejected before creating
    // any directories, so the source database stays reopenable.
    for reserved in [
        path.join("wal/00000001"),
        path.join("wal/00000002/../../backup"),
        path.join("wbl/sub/snap"),
        path.join("chunks_head/sub/snap"),
        path.join(ulid).join("nested"),
    ] {
        let err = db.snapshot(&reserved, true).unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::InvalidData(_)),
            "{reserved:?}: {err:?}"
        );
        assert!(!reserved.exists());
    }
    assert!(!path.join("wal/00000002").exists());
    assert!(!path.join("backup").exists());
    assert!(!path.join("wbl").exists());
    assert!(!path.join("chunks_head").exists());

    // Subdirectories like `<root>/snapshots/<name>` (Prometheus admin API
    // convention) are allowed and leave the source database reopenable.
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 1000, 1.0)?;
    app.commit()?;
    let in_root_snap = path.join("snapshots/backup-1");
    db.snapshot(&in_root_snap, true)?;
    assert_eq!(
        dump_store(&prometheus_tsdb::Store::open(&in_root_snap)?)?[0].1,
        vec![(1000, 1.0_f64.to_bits())]
    );

    drop(db);
    // Source DB reopens cleanly after rejected reserved paths and in-root snapshot.
    let reopened = Db::open_with_options(&path, options())?;
    assert_eq!(
        dump(&reopened.view()?)?[0].1,
        vec![(1000, 1.0_f64.to_bits())]
    );
    drop(reopened);
    std::fs::remove_dir_all(&path)?;

    // When `root/wal` is a symlink to another directory, snapshotting into
    // that resolved WAL directory must also be rejected.
    #[cfg(unix)]
    {
        let sym_db_path = dir("snapshot-symlink-wal-db");
        let ext_wal = dir("snapshot-symlink-wal-target");
        std::fs::create_dir_all(&sym_db_path)?;
        std::fs::create_dir_all(&ext_wal)?;
        std::os::unix::fs::symlink(&ext_wal, sym_db_path.join("wal"))?;
        let sym_db = Db::open_with_options(&sym_db_path, options())?;
        let bad_target = ext_wal.join("00000001");
        let err = sym_db.snapshot(&bad_target, true).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::InvalidData(_)), "{err:?}");
        assert!(!bad_target.exists());
        drop(sym_db);
        let reopened = Db::open_with_options(&sym_db_path, options())?;
        drop(reopened);
        std::fs::remove_dir_all(&sym_db_path)?;
        std::fs::remove_dir_all(&ext_wal)?;

        // When a loaded block's `chunks` directory is a symlink to an external
        // directory, snapshotting into that resolved chunks directory must also
        // be rejected so the source database stays reopenable.
        let sym_chunks_db = dir("snapshot-symlink-chunks-db");
        let ext_chunks = dir("snapshot-symlink-chunks-target");
        let block_ulid = {
            let db = Db::open_with_options(&sym_chunks_db, options())?;
            scrape(&db, 0, 5 * HOUR)?;
            db.compact()?;
            db.store()?.blocks()[0].meta().ulid.clone()
        };
        let block_chunks = sym_chunks_db.join(&block_ulid).join("chunks");
        std::fs::rename(&block_chunks, &ext_chunks)?;
        std::os::unix::fs::symlink(&ext_chunks, &block_chunks)?;
        let db = Db::open_with_options(&sym_chunks_db, options())?;
        let bad_chunk_target = ext_chunks.join("000002");
        let err = db.snapshot(&bad_chunk_target, false).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::InvalidData(_)), "{err:?}");
        assert!(!bad_chunk_target.exists());
        drop(db);
        let reopened = Db::open_with_options(&sym_chunks_db, options())?;
        assert_eq!(reopened.store()?.blocks().len(), 1);
        drop(reopened);
        std::fs::remove_dir_all(&sym_chunks_db)?;
        std::fs::remove_dir_all(&ext_chunks)?;

        // When `root/chunks_head` is a dangling symlink to a not-yet-existing
        // directory, snapshotting beneath it must fail before creating any
        // parent directories.
        let dangling_db_path = dir("snapshot-dangling-chunks-head-db");
        let missing_chunks_head = dir("snapshot-dangling-chunks-head-target");
        std::fs::create_dir_all(&dangling_db_path)?;
        std::os::unix::fs::symlink(&missing_chunks_head, dangling_db_path.join("chunks_head"))?;
        let db = Db::open_with_options(&dangling_db_path, options())?;
        let bad_target = missing_chunks_head.join("000001").join("backup");
        let err = db.snapshot(&bad_target, true).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::InvalidData(_)), "{err:?}");
        assert!(!missing_chunks_head.exists());
        drop(db);
        let reopened = Db::open_with_options(&dangling_db_path, options())?;
        drop(reopened);
        std::fs::remove_dir_all(&dangling_db_path)?;

        // Also when `root/chunks_head` points through a dangling ancestor link
        // (`chunks_head -> link_parent/sub`, `link_parent -> missing_root`).
        let chain_db_path = dir("snapshot-dangling-ancestor-db");
        let link_parent = dir("snapshot-dangling-ancestor-link");
        let missing_root = dir("snapshot-dangling-ancestor-target");
        std::fs::create_dir_all(&chain_db_path)?;
        std::os::unix::fs::symlink(&missing_root, &link_parent)?;
        std::os::unix::fs::symlink(link_parent.join("sub"), chain_db_path.join("chunks_head"))?;
        let db = Db::open_with_options(&chain_db_path, options())?;
        let bad_chain_target = missing_root.join("sub").join("000001").join("backup");
        let err = db.snapshot(&bad_chain_target, true).unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::InvalidData(_)), "{err:?}");
        assert!(!missing_root.exists());
        drop(db);
        let reopened = Db::open_with_options(&chain_db_path, options())?;
        drop(reopened);
        std::fs::remove_file(&link_parent)?;
        std::fs::remove_dir_all(&chain_db_path)?;
    }

    Ok(())
}

#[test]
fn snapshot_rejects_nonempty_destination_and_preserves_existing_files() -> Result<()> {
    let path = dir("snapshot-nonempty");
    let snap = dir("snapshot-nonempty-out");
    let snap_fresh = dir("snapshot-nonempty-fresh");
    let snap_with_tmp = dir("snapshot-with-tmp");

    let db = Db::open_with_options(&path, options())?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 100, 1.0)?;
    app.append(None, &[("__name__", "m")], 200, 2.0)?;
    app.commit()?;

    // Existing empty directory is rejected so snapshot never drops its ACLs
    // or permissions.
    let snap_existing_empty = dir("snapshot-existing-empty");
    std::fs::create_dir_all(&snap_existing_empty)?;
    let err_empty = db.snapshot(&snap_existing_empty, true).unwrap_err();
    assert!(
        matches!(err_empty.kind(), ErrorKind::InvalidData(_)),
        "{err_empty:?}"
    );
    assert!(std::fs::read_dir(&snap_existing_empty)?.next().is_none());
    std::fs::remove_dir_all(&snap_existing_empty)?;

    // Existing dangling symlink at the destination path is rejected without
    // creating its target.
    #[cfg(unix)]
    {
        let alias = dir("snapshot-dangling-alias");
        let missing = dir("snapshot-dangling-alias-target");
        std::os::unix::fs::symlink(&missing, &alias)?;
        let err_alias = db.snapshot(&alias, true).unwrap_err();
        assert!(
            matches!(err_alias.kind(), ErrorKind::InvalidData(_)),
            "{err_alias:?}"
        );
        assert!(!missing.exists());
        std::fs::remove_file(&alias)?;
    }

    // Snapshot into `snap`, delete sample 100, then refuse reusing `snap`
    // (reusing it would leave the old head block and resurrect 100).
    db.snapshot(&snap, true)?;
    db.delete(0..=150, &[prometheus_tsdb::Matcher::equal("__name__", "m")])?;
    let err_reuse = db.snapshot(&snap, true).unwrap_err();
    assert!(
        matches!(err_reuse.kind(), ErrorKind::InvalidData(_)),
        "{err_reuse:?}"
    );
    // Fresh snapshot reflects the deletion cleanly.
    db.snapshot(&snap_fresh, true)?;
    assert_eq!(
        dump_store(&prometheus_tsdb::Store::open(&snap_fresh)?)?[0].1,
        vec![(200, 2.0_f64.to_bits())]
    );

    // Pre-existing `<ulid>.tmp` directory in destination must never be deleted.
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let block_ulid = db.store()?.blocks()[0].meta().ulid.clone();
    let existing_tmp = snap_with_tmp.join(format!("{block_ulid}.tmp"));
    std::fs::create_dir_all(&existing_tmp)?;
    let precious = existing_tmp.join("precious.txt");
    std::fs::write(&precious, b"keep")?;
    let err_tmp = db.snapshot(&snap_with_tmp, false).unwrap_err();
    assert!(
        matches!(err_tmp.kind(), ErrorKind::InvalidData(_)),
        "{err_tmp:?}"
    );
    assert_eq!(std::fs::read(&precious)?, b"keep");

    drop(db);
    for d in [path, snap, snap_fresh, snap_with_tmp] {
        std::fs::remove_dir_all(d)?;
    }
    Ok(())
}

#[test]
fn snapshot_preserves_distinct_block_directory_names_sharing_meta_ulid() -> Result<()> {
    let path = dir("snapshot-dup-ulid");
    let snap = dir("snapshot-dup-ulid-out");

    // Create one persisted block, close DB, and clone it under a second valid
    // ULID directory name that shares the same metadata ULID.
    let ulid_a = {
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 5 * HOUR)?;
        db.compact()?;
        let blocks = db.store()?.blocks().to_vec();
        assert_eq!(blocks.len(), 1);
        blocks[0].meta().ulid.clone()
    };
    let ulid_b = if ulid_a == "01ARZ3NDEKTSV4RRFFQ69G5FAV" {
        "01BX5ZZKBKACTAV9WEVGEMMVRZ"
    } else {
        "01ARZ3NDEKTSV4RRFFQ69G5FAV"
    };
    let src = path.join(&ulid_a);
    let dst = path.join(ulid_b);
    std::fs::create_dir_all(dst.join("chunks"))?;
    for name in ["meta.json", "index", "tombstones"] {
        if src.join(name).exists() {
            std::fs::copy(src.join(name), dst.join(name))?;
        }
    }
    for entry in std::fs::read_dir(src.join("chunks"))? {
        let entry = entry?;
        std::fs::copy(entry.path(), dst.join("chunks").join(entry.file_name()))?;
    }

    let db = Db::open_with_options(&path, options())?;
    assert_eq!(db.store()?.blocks().len(), 2);
    db.snapshot(&snap, false)?;
    assert!(snap.join(&ulid_a).is_dir());
    assert!(snap.join(ulid_b).is_dir());
    assert_eq!(prometheus_tsdb::Store::open(&snap)?.blocks().len(), 2);

    drop(db);
    std::fs::remove_dir_all(&path)?;
    std::fs::remove_dir_all(&snap)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn snapshot_resolves_symlinked_block_files() -> Result<()> {
    let path = dir("snapshot-symlink-file");
    let snap = dir("snapshot-symlink-file-out");

    let ulid = {
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 5 * HOUR)?;
        db.compact()?;
        db.store()?.blocks()[0].meta().ulid.clone()
    };

    // Replace `index` with a relative symlink `index -> index.data`, and add a
    // non-numeric `chunks/ignored/` directory that the block reader skips.
    let block_dir = path.join(&ulid);
    std::fs::rename(block_dir.join("index"), block_dir.join("index.data"))?;
    std::os::unix::fs::symlink("index.data", block_dir.join("index"))?;
    std::fs::create_dir_all(block_dir.join("chunks").join("ignored"))?;

    let db = Db::open_with_options(&path, options())?;
    let source_store = db.store()?;
    let expected = dump_store(&source_store)?;
    db.snapshot(&snap, false)?;

    // The snapshot must contain a real file, not a dangling relative symlink,
    // and must skip non-numeric entries in `chunks/`.
    let snap_index = snap.join(&ulid).join("index");
    assert!(
        !std::fs::symlink_metadata(&snap_index)?
            .file_type()
            .is_symlink()
    );
    assert!(!snap.join(&ulid).join("chunks").join("ignored").exists());
    assert_eq!(dump_store(&prometheus_tsdb::Store::open(&snap)?)?, expected);

    drop(db);
    std::fs::remove_dir_all(&path)?;
    std::fs::remove_dir_all(&snap)?;
    Ok(())
}

#[test]
fn max_block_chunk_segment_size_splits_chunk_segments() -> Result<()> {
    let path = dir("max-block-chunk-segment-size");
    let invalid = Db::open_with_options(
        &path,
        DbOptions {
            max_block_chunk_segment_size: Some(0),
            ..options()
        },
    )
    .unwrap_err();
    assert!(matches!(invalid.kind(), ErrorKind::InvalidData(_)));
    let oversized = Db::open_with_options(
        &path,
        DbOptions {
            max_block_chunk_segment_size: Some(u64::from(u32::MAX) + 1),
            ..options()
        },
    )
    .unwrap_err();
    assert!(matches!(oversized.kind(), ErrorKind::InvalidData(_)));

    let db = Db::open_with_options(
        &path,
        DbOptions {
            max_block_chunk_segment_size: Some(256),
            ..options()
        },
    )?;
    scrape_series(&db, 0, 5 * HOUR, &["s0", "s1", "s2", "s3", "s4", "s5"])?;
    let expected = dump(&db.view()?)?;
    db.compact()?;
    let store = db.store()?;
    assert!(!store.blocks().is_empty());
    let mut saw_multi_segment = false;
    for block in store.blocks() {
        let mut segments: Vec<String> = std::fs::read_dir(block.path().join("chunks"))?
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        segments.sort();
        if segments.len() >= 2 {
            assert_eq!(segments[0], "000001");
            assert_eq!(segments[1], "000002");
            saw_multi_segment = true;
        }
    }
    assert!(
        saw_multi_segment,
        "expected at least one block with multiple chunk segment files"
    );
    assert_eq!(dump(&db.view()?)?, expected);
    drop((store, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn block_reload_interval_triggers_background_compaction_and_clamps_short_values() -> Result<()> {
    use std::time::{Duration, Instant};

    let path = dir("block-reload-interval");
    {
        // Populate a compactable head without compacting it.
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 5 * HOUR)?;
        assert!(db.store()?.blocks().is_empty());
    }
    // Reopen with a sub-second interval (clamped to 1s) and no new commits:
    // only the background reload tick can trigger compaction.
    let started = Instant::now();
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: true,
            head_chunks_mmap_interval: None,
            block_reload_interval: Some(Duration::from_millis(10)),
            ..DbOptions::default()
        },
    )?;
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        db.store()?.blocks().is_empty(),
        "sub-second block_reload_interval should be clamped to at least 1s"
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    while db.store()?.blocks().is_empty() {
        assert!(
            Instant::now() < deadline,
            "background compaction did not run on the 1s block_reload_interval tick"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "tick fired too early: {:?}",
        started.elapsed()
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn block_compaction_exclude_stops_leveled_compaction_at_first_excluded_block() -> Result<()> {
    let path = dir("block-compaction-exclude");
    {
        // Produce 5 level-1 2h blocks: [0,2h), [2h,4h), [4h,6h), [6h,8h), [8h,10h).
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 12 * HOUR)?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [
                (0, 2 * HOUR, 1),
                (2 * HOUR, 4 * HOUR, 1),
                (4 * HOUR, 6 * HOUR, 1),
                (6 * HOUR, 8 * HOUR, 1),
                (8 * HOUR, 10 * HOUR, 1),
            ]
        );
    }

    // Excluding [4h, 6h) stops planning there: only [0,2h) and [2h,4h) are seen,
    // and after dropping the newest of that prefix nothing merges.
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                max_block_duration_ms: 6 * HOUR,
                block_compaction_exclude: Some(Arc::new(|meta| meta.min_time == 4 * HOUR)),
                ..options()
            },
        )?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [
                (0, 2 * HOUR, 1),
                (2 * HOUR, 4 * HOUR, 1),
                (4 * HOUR, 6 * HOUR, 1),
                (6 * HOUR, 8 * HOUR, 1),
                (8 * HOUR, 10 * HOUR, 1),
            ]
        );
    }

    // Excluding [8h, 10h) exposes the first four blocks, so [0,2h), [2h,4h),
    // [4h,6h) merge to level 2 while [6h,8h) and [8h,10h) remain level 1.
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                max_block_duration_ms: 6 * HOUR,
                block_compaction_exclude: Some(Arc::new(|meta| meta.min_time == 8 * HOUR)),
                ..options()
            },
        )?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [
                (0, 6 * HOUR, 2),
                (6 * HOUR, 8 * HOUR, 1),
                (8 * HOUR, 10 * HOUR, 1)
            ]
        );
    }

    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn blocks_to_delete_controls_retention_on_open_and_compact() -> Result<()> {
    let path = dir("blocks-to-delete");
    {
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 8 * HOUR)?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [
                (0, 2 * HOUR, 1),
                (2 * HOUR, 4 * HOUR, 1),
                (4 * HOUR, 6 * HOUR, 1)
            ]
        );
    }

    // Custom callback replaces default time/size retention: even with a tight
    // retention_duration_ms, only the block chosen by blocks_to_delete is removed.
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                retention_duration_ms: HOUR,
                blocks_to_delete: Some(Arc::new(|blocks| {
                    blocks
                        .iter()
                        .filter(|b| b.meta().min_time == 2 * HOUR)
                        .map(|b| b.meta().ulid.clone())
                        .collect()
                })),
                ..options()
            },
        )?;
        assert_eq!(blocks(&db)?, [(0, 2 * HOUR, 1), (4 * HOUR, 6 * HOUR, 1)]);
    }

    // During compaction reload, blocks_to_delete deletes [0, 2h) once [6h, 8h) lands.
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                retention_duration_ms: 0,
                blocks_to_delete: Some(Arc::new(|blocks| {
                    blocks
                        .iter()
                        .filter(|b| b.meta().min_time == 0)
                        .map(|b| b.meta().ulid.clone())
                        .collect()
                })),
                ..options()
            },
        )?;
        scrape(&db, 8 * HOUR, 10 * HOUR)?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [(4 * HOUR, 6 * HOUR, 1), (6 * HOUR, 8 * HOUR, 1)]
        );
    }

    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compaction_delay_delays_head_compaction_until_elapsed() -> Result<()> {
    use std::time::Duration;

    let path = dir("compaction-delay");
    let delay = Duration::from_millis(250);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            compaction_delay: delay,
            ..options()
        },
    )?;

    // Head spans 6h (compactable for [0,2h) and [2h,4h)).
    scrape(&db, 0, 6 * HOUR)?;

    // First compact starts the delay timer without compacting the head.
    db.compact()?;
    assert!(blocks(&db)?.is_empty());

    // Still before the delay expires: head remains uncompacted.
    std::thread::sleep(Duration::from_millis(50));
    db.compact()?;
    assert!(blocks(&db)?.is_empty());

    // Once the delay expires, both head ranges compact in a single pass with
    // no extra delay between consecutive ranges.
    std::thread::sleep(delay);
    db.compact()?;
    assert_eq!(blocks(&db)?, [(0, 2 * HOUR, 1), (2 * HOUR, 4 * HOUR, 1)]);

    // After head becomes uncompactable, the delay timer resets for future
    // head compactions.
    scrape(&db, 6 * HOUR, 8 * HOUR)?;
    db.compact()?;
    assert_eq!(blocks(&db)?, [(0, 2 * HOUR, 1), (2 * HOUR, 4 * HOUR, 1)]);

    std::thread::sleep(delay + Duration::from_millis(20));
    db.compact()?;
    assert_eq!(
        blocks(&db)?,
        [
            (0, 2 * HOUR, 1),
            (2 * HOUR, 4 * HOUR, 1),
            (4 * HOUR, 6 * HOUR, 1)
        ]
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compaction_delay_still_allows_leveled_block_compaction() -> Result<()> {
    use std::time::Duration;

    let path = dir("compaction-delay-leveled");
    {
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 10 * HOUR)?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [
                (0, 2 * HOUR, 1),
                (2 * HOUR, 4 * HOUR, 1),
                (4 * HOUR, 6 * HOUR, 1),
                (6 * HOUR, 8 * HOUR, 1),
            ]
        );
    }

    // Reopen with a long head compaction delay and 6h max block duration.
    // Make the head compactable; head compaction waits for the delay while
    // leveled block compaction still merges [0, 6h) (Go db.go:2051).
    let db = Db::open_with_options(
        &path,
        DbOptions {
            max_block_duration_ms: 6 * HOUR,
            compaction_delay: Duration::from_secs(60),
            ..options()
        },
    )?;
    scrape(&db, 10 * HOUR, 12 * HOUR)?;
    db.compact()?;
    assert_eq!(blocks(&db)?, [(0, 6 * HOUR, 2), (6 * HOUR, 8 * HOUR, 1)]);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn blocks_to_delete_receives_directory_order_on_open_and_reload() -> Result<()> {
    let path = dir("blocks-to-delete-order");
    // Delete the first block in slice order whenever at least 3 exist, and
    // record the exact directory names passed to the callback.
    let seen = Arc::new(std::sync::Mutex::new(Vec::<Vec<String>>::new()));
    let drop_first_of_three: prometheus_tsdb::BlocksToDeleteFn = {
        let seen = Arc::clone(&seen);
        Arc::new(move |blocks: &[Arc<Block>]| {
            let names: Vec<String> = blocks
                .iter()
                .map(|b| b.path().file_name().unwrap().to_str().unwrap().to_owned())
                .collect();
            let mut sorted = names.clone();
            sorted.sort();
            assert_eq!(
                names, sorted,
                "blocks_to_delete must receive lexical dir order"
            );
            seen.lock().unwrap().push(names);
            if blocks.len() >= 3 {
                vec![blocks[0].meta().ulid.clone()]
            } else {
                Vec::new()
            }
        })
    };

    // Produce two initial blocks and rename them to deterministic lexical names
    // that sort before any real current-epoch ULID, so the test never depends
    // on wall-clock millisecond progression between generated ULIDs.
    {
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 0, 6 * HOUR)?;
        db.compact()?;
        let paths: Vec<_> = db
            .store()?
            .blocks()
            .iter()
            .map(|b| b.path().to_path_buf())
            .collect();
        drop(db);
        assert_eq!(paths.len(), 2);
        std::fs::rename(&paths[0], path.join("00000000000000000000000001"))?;
        std::fs::rename(&paths[1], path.join("00000000000000000000000002"))?;
    }

    // Reload path: compact [4h,6h) (its ULID sorts after "000...02") ->
    // blocks_to_delete sees ["000...01", "000...02", <new>] and deletes [0,2h).
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                blocks_to_delete: Some(Arc::clone(&drop_first_of_three)),
                ..options()
            },
        )?;
        assert_eq!(blocks(&db)?, [(0, 2 * HOUR, 1), (2 * HOUR, 4 * HOUR, 1)]);
        scrape(&db, 6 * HOUR, 8 * HOUR)?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [(2 * HOUR, 4 * HOUR, 1), (4 * HOUR, 6 * HOUR, 1)]
        );
    }

    // Add a third block [6h,8h) without deleting, rename all three to fixed
    // lexical names, then reopen with the same callback: open path must also
    // pass lexical directory order and delete [2h,4h).
    {
        let db = Db::open_with_options(&path, options())?;
        scrape(&db, 8 * HOUR, 10 * HOUR)?;
        db.compact()?;
        let paths: Vec<_> = db
            .store()?
            .blocks()
            .iter()
            .map(|b| b.path().to_path_buf())
            .collect();
        drop(db);
        assert_eq!(paths.len(), 3);
        for (i, block_path) in paths.iter().enumerate() {
            let target = path.join(format!("{:026}", i + 10));
            if *block_path != target {
                std::fs::rename(block_path, target)?;
            }
        }
    }
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                blocks_to_delete: Some(drop_first_of_three),
                ..options()
            },
        )?;
        assert_eq!(
            blocks(&db)?,
            [(4 * HOUR, 6 * HOUR, 1), (6 * HOUR, 8 * HOUR, 1)]
        );
    }

    assert!(!seen.lock().unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn blocks_to_delete_keeps_consistent_duplicate_sample_across_reload_and_reopen() -> Result<()> {
    fn base_opts(chunk_range: i64) -> DbOptions {
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            min_block_duration_ms: chunk_range,
            max_block_duration_ms: chunk_range,
            enable_overlapping_compaction: false,
            ..DbOptions::default()
        }
    }
    fn append_one(db: &Db, ts: i64, val: f64) -> Result<()> {
        let mut app = db.appender();
        app.append(None, &[("__name__", "x")], ts, val)?;
        app.commit()
    }
    fn write_block_named(
        root: &std::path::Path,
        name: &str,
        chunk_range: i64,
        val: f64,
    ) -> Result<()> {
        let tmp = root.join(format!("tmp-{name}"));
        let db = Db::open_with_options(&tmp, base_opts(chunk_range))?;
        append_one(&db, 0, val)?;
        append_one(&db, chunk_range * 2, val)?;
        db.compact()?;
        let store = db.store()?;
        assert_eq!(store.blocks().len(), 1);
        let src = store.blocks()[0].path().to_path_buf();
        drop((store, db));
        std::fs::rename(src, root.join(name))?;
        std::fs::remove_dir_all(tmp)?;
        Ok(())
    }
    fn sample_at_zero(db: &Db) -> Result<f64> {
        let view = db.view()?;
        let query = view.querier(0..1)?;
        let series = query.select(&[])?.next().unwrap()?;
        let sample = series.samples()?.next().unwrap()?;
        let SampleValue::Float(value) = sample.value else {
            panic!("expected float");
        };
        Ok(value)
    }

    let path = dir("blocks-to-delete-reopen-consistency");
    std::fs::create_dir_all(&path)?;
    // Two overlapping blocks [0, 100) and [0, 200) in that lexical directory order.
    write_block_named(&path, "00000000000000000000000001", 100, 1.0)?;
    write_block_named(&path, "00000000000000000000000002", 200, 2.0)?;

    let opts = DbOptions {
        blocks_to_delete: Some(Arc::new(|_| Vec::new())),
        ..base_opts(100)
    };
    let db = Db::open_with_options(&path, opts.clone())?;
    let at_open = sample_at_zero(&db)?;
    // Trigger an unrelated head compaction + reload.
    append_one(&db, 300, 3.0)?;
    append_one(&db, 500, 5.0)?;
    db.compact()?;
    let after_reload = sample_at_zero(&db)?;
    drop(db);

    let reopened = Db::open_with_options(&path, opts)?;
    let after_reopen = sample_at_zero(&reopened)?;
    drop(reopened);

    assert_eq!(at_open, after_reload);
    assert_eq!(after_reload, after_reopen);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn apply_config_updates_and_validates_retention_max_percentage() -> Result<()> {
    let path = dir("apply-config-retention-max-pct");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            retention_duration_ms: 0,
            max_bytes: 1,
            retention_max_percentage: Some(50.0),
            fs_size: Some(Arc::new(|_| 100_000_000)),
            ..options()
        },
    )?;

    // Produce 3 compacted blocks; 50% of 100 MB keeps all 3 despite max_bytes = 1.
    scrape(&db, 0, 8 * HOUR)?;
    db.compact()?;
    assert_eq!(blocks(&db)?.len(), 3);

    // Invalid percentages are rejected without mutating live config (neither
    // retention_max_percentage nor retention_ms / max_bytes).
    for invalid in [f64::NAN, -1.0, 100.1, f64::INFINITY, f64::NEG_INFINITY] {
        let err = db
            .apply_config(prometheus_tsdb::DbConfig {
                retention_ms: Some(HOUR),
                max_bytes: Some(0),
                retention_max_percentage: Some(invalid),
                ..Default::default()
            })
            .unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::InvalidData(_)),
            "pct={invalid}: {err:?}"
        );
    }
    db.compact()?;
    assert_eq!(blocks(&db)?.len(), 3);

    // Lowering retention_max_percentage to a tiny positive value shrinks the
    // retained blocks on compaction even though max_bytes is updated to 0.
    db.apply_config(prometheus_tsdb::DbConfig {
        max_bytes: Some(0),
        retention_max_percentage: Some(0.0001),
        ..Default::default()
    })?;
    db.compact()?;
    assert!(blocks(&db)?.is_empty());

    // Produce 3 new blocks ([6h,8h), [8h,10h), [10h,12h)) under a generous
    // percentage, then disable percentage retention via `Some(0.0)` and set
    // `max_bytes: Some(1)` so the byte limit takes over on compaction.
    db.apply_config(prometheus_tsdb::DbConfig {
        retention_max_percentage: Some(50.0),
        max_bytes: Some(1),
        ..Default::default()
    })?;
    scrape(&db, 8 * HOUR, 14 * HOUR)?;
    db.compact()?;
    assert_eq!(blocks(&db)?.len(), 3);

    db.apply_config(prometheus_tsdb::DbConfig {
        retention_max_percentage: Some(0.0),
        ..Default::default()
    })?;
    db.compact()?;
    assert!(blocks(&db)?.is_empty());

    db.close()?;
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

fn dump_all_kinds(tsdb: &Tsdb) -> Result<Dump> {
    let query = tsdb.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let name = series
            .labels()
            .iter()
            .find(|l| l.name == "__name__")
            .unwrap()
            .value
            .to_owned();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let bits = match sample.value {
                SampleValue::Float(v) => v.to_bits(),
                SampleValue::Histogram(h) => h.sum.to_bits(),
                SampleValue::FloatHistogram(h) => h.sum.to_bits(),
            };
            samples.push((sample.timestamp, bits));
        }
        out.push((name, samples));
    }
    Ok(out)
}

#[test]
fn stale_series_compaction_threshold_validation() -> Result<()> {
    for bad in [
        -0.01,
        -1.0,
        1.01,
        2.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        let path = dir(&format!("stale-threshold-bad-{}", bad.to_bits()));
        let err = Db::open_with_options(
            &path,
            DbOptions {
                stale_series_compaction_threshold: bad,
                ..options()
            },
        )
        .expect_err("invalid stale_series_compaction_threshold must fail");
        assert!(
            matches!(err.kind(), ErrorKind::InvalidData(_)),
            "expected InvalidData for {bad}, got {:?}",
            err.kind()
        );
        let _ = std::fs::remove_dir_all(&path);
    }
    for good in [0.0_f64, 0.5, 1.0] {
        let path = dir(&format!("stale-threshold-good-{}", good.to_bits()));
        let db = Db::open_with_options(
            &path,
            DbOptions {
                stale_series_compaction_threshold: good,
                ..options()
            },
        )?;
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
    }
    Ok(())
}

#[test]
fn compact_stale_head_empty_head_is_noop() -> Result<()> {
    let path = dir("stale-empty-head");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: 1000,
            max_block_duration_ms: 1000,
            ..options()
        },
    )?;
    assert_eq!(db.view()?.head_reader().num_series(), 0);
    assert_eq!(db.view()?.head_reader().num_stale_series(), 0);
    db.compact_stale_head()?;
    assert!(db.store()?.blocks().is_empty());
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compact_stale_head_floats_histograms_boundaries_views_and_reopen() -> Result<()> {
    use prometheus_tsdb::{FloatHistogram, Histogram, Span};

    let path = dir("stale-mixed-types-boundaries");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let hist = Histogram {
        schema: 0,
        count: 3,
        sum: 7.5,
        zero_threshold: 0.001,
        zero_count: 1,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![1, 0],
        ..Default::default()
    };
    let stale_h = Histogram {
        sum: stale_f,
        ..Default::default()
    };
    let fhist = FloatHistogram {
        schema: 0,
        count: 3.0,
        sum: 7.5,
        zero_threshold: 0.001,
        zero_count: 1.0,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![1.0, 1.0],
        ..Default::default()
    };
    let stale_fh = FloatHistogram {
        sum: stale_f,
        ..Default::default()
    };

    let db_opts = DbOptions {
        min_block_duration_ms: 1000,
        max_block_duration_ms: 1000,
        retention_duration_ms: 0,
        ..options()
    };
    let db = Db::open_with_options(&path, db_opts.clone())?;
    {
        let mut app = db.appender();
        // Active (non-stale) series: float, histogram, float histogram.
        let r = app.append(None, &[("__name__", "active_f")], 100, 10.0)?;
        app.append(Some(r), &[("__name__", "active_f")], 200, 20.0)?;
        app.append(Some(r), &[("__name__", "active_f")], 300, 30.0)?;
        let r = app.append_histogram(None, &[("__name__", "active_h")], 100, hist.clone())?;
        app.append_histogram(Some(r), &[("__name__", "active_h")], 200, hist.clone())?;
        let r =
            app.append_float_histogram(None, &[("__name__", "active_fh")], 100, fhist.clone())?;
        app.append_float_histogram(Some(r), &[("__name__", "active_fh")], 200, fhist.clone())?;

        // Stale series within [0, 1000).
        let r = app.append(None, &[("__name__", "stale_f")], 100, 10.0)?;
        app.append(Some(r), &[("__name__", "stale_f")], 200, stale_f)?;
        let r = app.append_histogram(None, &[("__name__", "stale_h")], 100, hist.clone())?;
        app.append_histogram(Some(r), &[("__name__", "stale_h")], 200, stale_h.clone())?;
        let r =
            app.append_float_histogram(None, &[("__name__", "stale_fh")], 100, fhist.clone())?;
        app.append_float_histogram(Some(r), &[("__name__", "stale_fh")], 200, stale_fh.clone())?;

        // Stale series crossing chunk-range boundary (1000) and landing on boundary.
        let r = app.append(None, &[("__name__", "stale_cross")], 300, 1.0)?;
        app.append(Some(r), &[("__name__", "stale_cross")], 700, 2.0)?;
        app.append(Some(r), &[("__name__", "stale_cross")], 1100, 3.0)?;
        app.append(Some(r), &[("__name__", "stale_cross")], 1200, stale_f)?;

        let r = app.append(None, &[("__name__", "stale_boundary")], 500, 4.0)?;
        app.append(Some(r), &[("__name__", "stale_boundary")], 1000, stale_f)?;
        app.commit()?;
    }

    assert_eq!(db.view()?.head_reader().num_series(), 8);
    assert_eq!(db.view()?.head_reader().num_stale_series(), 5);

    // Hold a live view across compact_stale_head().
    let view_before = db.view()?;
    let expected = dump_all_kinds(&view_before)?;

    db.compact_stale_head()?;

    // Pre-eviction view remains intact.
    assert_eq!(dump_all_kinds(&view_before)?, expected);
    assert_eq!(view_before.head_reader().num_series(), 8);

    // Post-eviction head keeps only the 3 active series and 0 stale series.
    let view_after = db.view()?;
    assert_eq!(view_after.head_reader().num_series(), 3);
    assert_eq!(view_after.head_reader().num_stale_series(), 0);
    assert_eq!(dump_all_kinds(&view_after)?, expected);

    // Two from-stale-series blocks: [0, 1000) and [1000, 2000).
    let store = db.store()?;
    assert_eq!(store.blocks().len(), 2);
    assert_eq!(
        (
            store.blocks()[0].meta().min_time,
            store.blocks()[0].meta().max_time
        ),
        (0, 1000)
    );
    assert_eq!(
        (
            store.blocks()[1].meta().min_time,
            store.blocks()[1].meta().max_time
        ),
        (1000, 2000)
    );
    for block in store.blocks() {
        assert!(block.meta().compaction.from_stale_series());
        assert!(!block.meta().compaction.from_out_of_order());
    }
    drop((store, view_before, view_after, db));

    // Reopen as read-only Tsdb and writable Db: evicted stale series stay
    // evicted from head, active series survive in head, all samples match.
    let tsdb = Tsdb::open(&path)?;
    assert_eq!(tsdb.head_reader().num_series(), 3);
    assert_eq!(tsdb.head_reader().num_stale_series(), 0);
    assert_eq!(tsdb.store().blocks().len(), 2);
    assert_eq!(dump_all_kinds(&tsdb)?, expected);
    drop(tsdb);

    let reopened = Db::open_with_options(&path, db_opts)?;
    assert_eq!(reopened.view()?.head_reader().num_series(), 3);
    assert_eq!(reopened.view()?.head_reader().num_stale_series(), 0);
    assert_eq!(dump_all_kinds(&reopened.view()?)?, expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compact_stale_head_single_timestamp_head_is_evicted() -> Result<()> {
    let path = dir("stale-single-timestamp");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: 1000,
            max_block_duration_ms: 1000,
            ..options()
        },
    )?;
    {
        let mut app = db.appender();
        app.append(None, &[("__name__", "single")], 1000, stale_f)?;
        app.commit()?;
    }
    assert_eq!(db.view()?.head_reader().num_stale_series(), 1);
    db.compact_stale_head()?;
    assert_eq!(db.view()?.head_reader().num_series(), 0);
    assert_eq!(db.view()?.head_reader().num_stale_series(), 0);
    let store = db.store()?;
    assert_eq!(store.blocks().len(), 1);
    assert_eq!(
        (
            store.blocks()[0].meta().min_time,
            store.blocks()[0].meta().max_time
        ),
        (1000, 2000)
    );
    assert!(store.blocks()[0].meta().compaction.from_stale_series());
    let expected = dump(&db.view()?)?;
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0].1, vec![(1000, STALE_NAN_BITS)]);
    drop((store, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compact_stale_head_excludes_out_of_order_series() -> Result<()> {
    let path = dir("stale-excludes-ooo");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: 1000,
            max_block_duration_ms: 1000,
            out_of_order_time_window_ms: 1000,
            ..options()
        },
    )?;
    {
        let mut app = db.appender();
        let rx = app.append(None, &[("__name__", "in_order_stale")], 100, 10.0)?;
        let ry = app.append(None, &[("__name__", "ooo_stale")], 100, 10.0)?;
        app.append(Some(rx), &[("__name__", "in_order_stale")], 200, stale_f)?;
        app.append(Some(ry), &[("__name__", "ooo_stale")], 200, stale_f)?;
        app.commit()?;
    }
    // Give `ooo_stale` an out-of-order sample at t=50.
    {
        let mut app = db.appender();
        app.append(None, &[("__name__", "ooo_stale")], 50, 10.0)?;
        app.commit()?;
    }
    assert_eq!(db.view()?.head_reader().num_series(), 2);
    assert_eq!(db.view()?.head_reader().num_stale_series(), 2);

    db.compact_stale_head()?;

    let store = db.store()?;
    assert_eq!(store.blocks().len(), 1);
    let meta = store.blocks()[0].meta();
    assert!(meta.compaction.from_stale_series());
    assert!(!meta.compaction.from_out_of_order());

    // Only `in_order_stale` entered the block; `ooo_stale` stayed in the head.
    let block_query = store.querier(i64::MIN..i64::MAX)?;
    let block_names: Vec<String> = block_query
        .select(&[])?
        .map(|s| {
            s.unwrap()
                .labels()
                .iter()
                .find(|l| l.name == "__name__")
                .unwrap()
                .value
                .to_owned()
        })
        .collect();
    assert_eq!(block_names, vec!["in_order_stale"]);

    let view = db.view()?;
    assert_eq!(view.head_reader().num_series(), 1);
    assert_eq!(view.head_reader().num_stale_series(), 1);
    drop(block_query);
    drop((store, view, db));

    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.head_reader().num_series(), 1);
    assert_eq!(reopened.head_reader().num_stale_series(), 1);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compact_stale_head_resurrection_and_regular_compaction_do_not_merge() -> Result<()> {
    let path = dir("stale-resurrection-no-merge");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: 1000,
            max_block_duration_ms: 3000,
            retention_duration_ms: 0,
            enable_overlapping_compaction: true,
            ..options()
        },
    )?;
    // Initial stale series in [0, 1000).
    {
        let mut app = db.appender();
        let r = app.append(None, &[("__name__", "resur")], 100, 1.0)?;
        app.append(Some(r), &[("__name__", "resur")], 200, stale_f)?;
        app.commit()?;
    }
    db.compact_stale_head()?;
    assert_eq!(db.view()?.head_reader().num_series(), 0);
    assert_eq!(db.store()?.blocks().len(), 1);
    assert!(
        db.store()?.blocks()[0]
            .meta()
            .compaction
            .from_stale_series()
    );

    // Resurrect `resur` in the same [0, 1000) range, then advance past 1500 so
    // regular head compaction persists [0, 1000) into a non-hint block.
    {
        let mut app = db.appender();
        let r = app.append(None, &[("__name__", "resur")], 500, 2.0)?;
        app.append(Some(r), &[("__name__", "resur")], 2500, 3.0)?;
        app.commit()?;
    }
    db.compact()?;

    // Both overlapping [0, 1000) blocks must stay separate: the stale block
    // keeps its hint and is never merged with the regular block (#18379).
    let store = db.store()?;
    let stale_blocks: Vec<_> = store
        .blocks()
        .iter()
        .filter(|b| b.meta().compaction.from_stale_series())
        .collect();
    let regular_blocks: Vec<_> = store
        .blocks()
        .iter()
        .filter(|b| !b.meta().compaction.from_stale_series())
        .collect();
    assert_eq!(stale_blocks.len(), 1);
    assert!(!regular_blocks.is_empty());

    let expected = dump(&db.view()?)?;
    assert_eq!(expected.len(), 1);
    assert_eq!(
        expected[0].1,
        vec![
            (100, 1.0f64.to_bits()),
            (200, STALE_NAN_BITS),
            (500, 2.0f64.to_bits()),
            (2500, 3.0f64.to_bits()),
        ]
    );
    drop((store, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn stale_series_compaction_threshold_background_trigger() -> Result<()> {
    use std::time::{Duration, Instant};

    let stale_f = f64::from_bits(STALE_NAN_BITS);

    // 1) Disabled (0.0): even 100% stale series do NOT trigger background
    //    stale-series compaction when the head is below normal compactable span.
    {
        let path = dir("stale-bg-disabled");
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: true,
                head_chunks_mmap_interval: None,
                block_reload_interval: Some(Duration::from_secs(1)),
                min_block_duration_ms: 2 * HOUR,
                max_block_duration_ms: 2 * HOUR,
                stale_series_compaction_threshold: 0.0,
                ..DbOptions::default()
            },
        )?;
        {
            let mut app = db.appender();
            for i in 0..4 {
                let name = format!("s{i}");
                let r = app.append(None, &[("__name__", name.as_str())], 100, 1.0)?;
                app.append(Some(r), &[("__name__", name.as_str())], 200, stale_f)?;
            }
            app.commit()?;
        }
        std::thread::sleep(Duration::from_millis(1400));
        assert!(
            db.store()?.blocks().is_empty(),
            "threshold 0.0 must not compact a non-compactable head even if 100% stale"
        );
        assert_eq!(db.view()?.head_reader().num_stale_series(), 4);
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
    }

    // 2) Threshold 0.5: below threshold (1/4 = 0.25) does NOT compact; once
    //    3/4 (= 0.75 >= 0.5) are stale, the 1s reload tick triggers
    //    compact_stale_head automatically, keeping the active series and
    //    preserving all samples across reopen.
    {
        let path = dir("stale-bg-threshold");
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: true,
                head_chunks_mmap_interval: None,
                block_reload_interval: Some(Duration::from_secs(1)),
                min_block_duration_ms: 2 * HOUR,
                max_block_duration_ms: 2 * HOUR,
                stale_series_compaction_threshold: 0.5,
                ..DbOptions::default()
            },
        )?;
        let refs = {
            let mut app = db.appender();
            let mut refs = Vec::new();
            for i in 0..4 {
                let name = format!("m{i}");
                let r = app.append(None, &[("__name__", name.as_str())], 100, i as f64)?;
                refs.push(r);
            }
            // Mark 1 of 4 stale (ratio = 0.25 < 0.5).
            app.append(Some(refs[0]), &[("__name__", "m0")], 200, stale_f)?;
            app.commit()?;
            refs
        };
        std::thread::sleep(Duration::from_millis(1400));
        assert!(
            db.store()?.blocks().is_empty(),
            "stale ratio 0.25 below threshold 0.5 must not trigger stale compaction"
        );
        assert_eq!(db.view()?.head_reader().num_stale_series(), 1);

        // Mark 2 more stale -> 3 of 4 stale (ratio = 0.75 >= 0.5).
        {
            let mut app = db.appender();
            app.append(Some(refs[1]), &[("__name__", "m1")], 200, stale_f)?;
            app.append(Some(refs[2]), &[("__name__", "m2")], 200, stale_f)?;
            app.append(Some(refs[3]), &[("__name__", "m3")], 200, 99.0)?;
            app.commit()?;
        }
        let expected = dump(&db.view()?)?;

        let deadline = Instant::now() + Duration::from_secs(15);
        while db.store()?.blocks().is_empty() {
            assert!(
                Instant::now() < deadline,
                "background stale-series compaction did not run once stale ratio crossed 0.5"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        // Wait briefly for eviction after block reload if we raced the reload line.
        while db.view()?.head_reader().num_stale_series() > 0 {
            assert!(
                Instant::now() < deadline,
                "stale series were not evicted from head"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        let store = db.store()?;
        assert_eq!(store.blocks().len(), 1);
        assert!(store.blocks()[0].meta().compaction.from_stale_series());
        let view = db.view()?;
        assert_eq!(view.head_reader().num_series(), 1);
        assert_eq!(view.head_reader().num_stale_series(), 0);
        assert_eq!(dump(&view)?, expected);
        drop((store, view, db));

        let reopened = Tsdb::open(&path)?;
        assert_eq!(reopened.head_reader().num_series(), 1);
        assert_eq!(reopened.head_reader().num_stale_series(), 0);
        assert_eq!(dump(&reopened)?, expected);
        let _ = std::fs::remove_dir_all(&path);
    }
    Ok(())
}

#[test]
fn compact_stale_head_returns_closed_after_close() -> Result<()> {
    let path = dir("stale-closed");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            min_block_duration_ms: 1000,
            max_block_duration_ms: 1000,
            ..options()
        },
    )?;
    {
        let mut app = db.appender();
        let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
        app.append(Some(r), &[("__name__", "s")], 200, stale_f)?;
        app.commit()?;
    }
    let clone = db.clone();
    db.close()?;

    let err = clone
        .compact_stale_head()
        .expect_err("compact_stale_head on closed Db must fail");
    assert!(
        matches!(err.kind(), ErrorKind::Closed),
        "expected ErrorKind::Closed, got {:?}",
        err.kind()
    );
    drop(clone);

    let reopened = Tsdb::open(&path)?;
    assert!(
        reopened.store().blocks().is_empty(),
        "closed Db must not write any stale block"
    );
    assert_eq!(reopened.head_reader().num_series(), 1);
    assert_eq!(reopened.head_reader().num_stale_series(), 1);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn apply_config_updates_stale_series_compaction_threshold_and_shutdown_snapshot() -> Result<()> {
    use std::time::{Duration, Instant};

    let path = dir("stale-apply-config-snapshot");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: true,
            head_chunks_mmap_interval: None,
            block_reload_interval: Some(Duration::from_secs(1)),
            min_block_duration_ms: 2 * HOUR,
            max_block_duration_ms: 2 * HOUR,
            stale_series_compaction_threshold: 0.0,
            enable_memory_snapshot_on_shutdown: true,
            ..DbOptions::default()
        },
    )?;
    // Invalid thresholds must be rejected before mutating any config.
    for bad in [-0.1, 1.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let err = db
            .apply_config(DbConfig {
                stale_series_compaction_threshold: Some(bad),
                ..DbConfig::default()
            })
            .expect_err("invalid threshold in apply_config must fail");
        assert!(
            matches!(err.kind(), ErrorKind::InvalidData(_)),
            "expected InvalidData for {bad}, got {:?}",
            err.kind()
        );
    }
    // Create 2 stale series, 1 ordinary series that will later churn out via
    // regular head GC, and 1 live series (stale ratio = 2/4 = 0.5). Keep the
    // highest series reference live so shutdown can write a chunk snapshot.
    {
        let mut app = db.appender();
        for name in ["s0", "s1"] {
            let r = app.append(None, &[("__name__", name)], 100, 1.0)?;
            app.append(Some(r), &[("__name__", name)], 200, stale_f)?;
        }
        app.append(None, &[("__name__", "churned")], 100, 7.0)?;
        app.append(None, &[("__name__", "live")], 100, 42.0)?;
        app.commit()?;
    }
    let expected = dump(&db.view()?)?;

    // Enable stale-series compaction at runtime via apply_config.
    db.apply_config(DbConfig {
        stale_series_compaction_threshold: Some(0.5),
        ..DbConfig::default()
    })?;

    let deadline = Instant::now() + Duration::from_secs(15);
    while db.store()?.blocks().is_empty() || db.view()?.head_reader().num_stale_series() > 0 {
        assert!(
            Instant::now() < deadline,
            "apply_config did not enable background stale-series compaction"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(db.store()?.blocks().len(), 1);
    assert!(
        db.store()?.blocks()[0]
            .meta()
            .compaction
            .from_stale_series()
    );
    assert_eq!(db.view()?.head_reader().num_series(), 2);
    assert_eq!(db.view()?.head_reader().num_stale_series(), 0);
    assert_eq!(dump(&db.view()?)?, expected);

    // Clean close while evicted stale series still have active `wal_expiries`
    // skips writing a new chunk snapshot so reopening replays the WAL and
    // rebuilds `wal_expiries`; all samples (stale from block, live from WAL)
    // survive.
    db.close()?;
    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..ReplayOptions::default()
        },
    )?;
    assert!(
        reopened.replay_stats().chunk_snapshot.is_none(),
        "shutdown must not publish a chunk snapshot while stale wal_expiries is active"
    );
    assert_eq!(reopened.head_reader().num_series(), 2);
    assert_eq!(reopened.head_reader().num_stale_series(), 0);
    assert_eq!(reopened.store().blocks().len(), 1);
    assert_eq!(dump(&reopened)?, expected);
    drop(reopened);

    // Once regular head compaction advances mint past the stale eviction's
    // `keep_until`, clean close resumes publishing a shutdown chunk snapshot
    // even when that compaction itself GCs an ordinary churned series.
    let expected_after_compact = {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                min_block_duration_ms: 2 * HOUR,
                max_block_duration_ms: 2 * HOUR,
                enable_memory_snapshot_on_shutdown: true,
                ..DbOptions::default()
            },
        )?;
        {
            let mut app = db.appender();
            app.append(None, &[("__name__", "live")], 4 * HOUR, 84.0)?;
            app.commit()?;
        }
        db.compact()?;
        assert_eq!(db.store()?.blocks().len(), 2);
        assert_eq!(db.view()?.head_reader().num_series(), 1);
        let expected = dump(&db.view()?)?;
        db.close()?;
        expected
    };
    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..ReplayOptions::default()
        },
    )?;
    assert_eq!(
        reopened
            .replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|snap| snap.status),
        Some(prometheus_tsdb::ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(reopened.head_reader().num_series(), 1);
    assert_eq!(dump(&reopened)?, expected_after_compact);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn ordinary_head_gc_churn_still_writes_shutdown_chunk_snapshot() -> Result<()> {
    let path = dir("ordinary-churn-shutdown-snapshot");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            min_block_duration_ms: 2 * HOUR,
            max_block_duration_ms: 2 * HOUR,
            stale_series_compaction_threshold: 0.0,
            enable_memory_snapshot_on_shutdown: true,
            ..DbOptions::default()
        },
    )?;
    // Lower-ref series `churned` only has samples in [0, 1h); higher-ref series
    // `live` spans [0, 4h] so `last_series_id == max_live_ref` after GC.
    {
        let mut app = db.appender();
        let r_churn = app.append(None, &[("__name__", "churned")], 0, 1.0)?;
        app.append(Some(r_churn), &[("__name__", "churned")], HOUR - 1, 2.0)?;
        let r_live = app.append(None, &[("__name__", "live")], 0, 10.0)?;
        app.append(Some(r_live), &[("__name__", "live")], 4 * HOUR, 20.0)?;
        app.commit()?;
    }
    db.compact()?;
    assert_eq!(db.view()?.head_reader().num_series(), 1);
    let expected = dump(&db.view()?)?;
    db.close()?;

    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..ReplayOptions::default()
        },
    )?;
    assert_eq!(
        reopened
            .replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|snap| snap.status),
        Some(prometheus_tsdb::ChunkSnapshotStatus::Loaded),
        "ordinary head GC churn must not suppress shutdown chunk snapshots"
    );
    assert_eq!(dump(&reopened)?, expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn compact_stale_head_evicts_series_with_mmapped_disk_backed_chunks() -> Result<()> {
    let path = dir("stale-mmapped-disk-chunks");
    let stale_f = f64::from_bits(STALE_NAN_BITS);
    let db_opts = DbOptions {
        min_block_duration_ms: 2 * HOUR,
        max_block_duration_ms: 2 * HOUR,
        head_chunks_mmap_interval: None,
        ..options()
    };
    let db = Db::open_with_options(&path, db_opts.clone())?;
    // Append > 120 samples per series so completed in-order chunks are cut and
    // m-mapped to disk-backed `chunks_head` files, then mark both stale.
    {
        let mut app = db.appender();
        let mut r_float = None;
        let mut r_hist = None;
        for i in 0..250i64 {
            let t = i * 1_000;
            r_float = Some(app.append(r_float, &[("__name__", "stale_float")], t, i as f64)?);
            r_hist = Some(app.append_histogram(
                r_hist,
                &[("__name__", "stale_hist")],
                t,
                prometheus_tsdb::Histogram {
                    count: (i + 1) as u64,
                    zero_count: (i + 1) as u64,
                    sum: (i + 1) as f64,
                    ..prometheus_tsdb::Histogram::default()
                },
            )?);
        }
        let stale_t = 250 * 1_000;
        app.append(r_float, &[("__name__", "stale_float")], stale_t, stale_f)?;
        app.append_histogram(
            r_hist,
            &[("__name__", "stale_hist")],
            stale_t,
            prometheus_tsdb::Histogram {
                sum: stale_f,
                ..prometheus_tsdb::Histogram::default()
            },
        )?;
        app.commit()?;
    }

    let mmapped = db.mmap_head_chunks()?;
    assert!(
        mmapped >= 2,
        "expected disk-backed head chunks to be m-mapped, got {mmapped}"
    );
    let view_before = db.view()?;
    assert_eq!(view_before.head_reader().num_series(), 2);
    assert_eq!(view_before.head_reader().num_stale_series(), 2);
    let expected = dump_all_kinds(&view_before)?;
    drop(view_before);

    db.compact_stale_head()?;
    let view_after = db.view()?;
    assert_eq!(view_after.head_reader().num_series(), 0);
    assert_eq!(view_after.head_reader().num_stale_series(), 0);
    assert_eq!(db.store()?.blocks().len(), 1);
    assert!(
        db.store()?.blocks()[0]
            .meta()
            .compaction
            .from_stale_series()
    );
    assert_eq!(dump_all_kinds(&view_after)?, expected);
    drop(view_after);
    db.close()?;

    let reopened = Tsdb::open(&path)?;
    assert_eq!(reopened.head_reader().num_series(), 0);
    assert_eq!(reopened.head_reader().num_stale_series(), 0);
    assert_eq!(reopened.store().blocks().len(), 1);
    assert_eq!(dump_all_kinds(&reopened)?, expected);
    drop(reopened);

    let rw = Db::open_with_options(&path, db_opts)?;
    assert_eq!(rw.view()?.head_reader().num_series(), 0);
    assert_eq!(dump_all_kinds(&rw.view()?)?, expected);
    rw.close()?;
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
