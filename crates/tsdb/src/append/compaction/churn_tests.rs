//! Series churn: series removed by head GC stop costing view time and memory.

use crate::{Db, DbOptions, Exemplar, Histogram, ReplayOptions, Result, SampleValue, Tsdb};

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

type Dump = Vec<(String, Vec<(i64, String)>)>;

// Every series and sample a view reads, histograms included.
fn dump(db: &Tsdb) -> Result<Dump> {
    let mut out = Vec::new();
    for series in db.querier(i64::MIN..i64::MAX)?.select(&[])? {
        let series = series?;
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let value = match sample.value {
                SampleValue::Float(value) => format!("float {:#x}", value.to_bits()),
                other => format!("{other:?}"),
            };
            samples.push((sample.timestamp, value));
        }
        let labels: Vec<String> = series
            .labels()
            .iter()
            .map(|label| format!("{}={}", label.name, label.value))
            .collect();
        out.push((labels.join(","), samples));
    }
    Ok(out)
}

// The eager snapshot of the head, as a read-only view.
fn eager(db: &Db) -> Result<Tsdb> {
    let _gate = db.inner.epoch_gate_write()?;
    let head = db.inner.head.snapshot()?;
    let (store, float_encoding) = db.inner.store_and_encoding();
    Ok(Tsdb {
        store,
        head,
        float_encoding,
        head_sharding: false,
        _graveyard: None,
        _lock: None,
    })
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..Default::default()
    }
}

fn temp_dir(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("tsdb-rs-churn-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    path
}

// Scrape `kept` throughout and `count` series of generation `churn` from
// `from` to `until`, every `step`.
fn scrape(db: &Db, churn: &str, count: usize, from: i64, until: i64, step: i64) -> Result<()> {
    let mut t = from;
    while t < until {
        let mut app = db.appender();
        app.append(None, &[("__name__", "kept")], t, 1.0)?;
        for i in 0..count {
            let pod = format!("pod-{i}");
            app.append(
                None,
                &[("__name__", "churn"), ("generation", churn), ("pod", &pod)],
                t,
                1.0,
            )?;
        }
        app.commit()?;
        t += step;
    }
    Ok(())
}

fn series_count(db: &Tsdb) -> Result<usize> {
    Ok(db.querier(i64::MIN..i64::MAX)?.select(&[])?.count())
}

#[test]
fn garbage_collected_series_are_no_longer_listed() -> Result<()> {
    let path = temp_dir("listed");
    let db = Db::open_with_options(&path, options())?;
    // 200 short-lived series in the first hour, one series throughout.
    let mut t = 0;
    while t < 5 * HOUR {
        let mut app = db.appender();
        app.append(None, &[("__name__", "kept")], t, 1.0)?;
        if t < HOUR {
            for i in 0..200 {
                let pod = format!("pod-{i}");
                app.append(
                    None,
                    &[("__name__", "churn"), ("pod", pod.as_str())],
                    t,
                    1.0,
                )?;
            }
        }
        app.commit()?;
        t += 60_000;
    }
    assert_eq!(db.inner.head.listed_series(), 201);
    let before = series_count(&db.view()?)?;
    db.compact()?;
    // Head compaction moved the first two hours to a block and collected the
    // churned series; views still find them in the block.
    assert_eq!(db.inner.head.listed_series(), 1);
    assert_eq!(series_count(&db.view()?)?, before);
    drop(db);
    assert_eq!(series_count(&Tsdb::open(&path)?)?, before);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn dirty_queue_stays_bounded_across_commit_and_view_cycles() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-dirty-queue-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;
    for i in 0..50_i64 {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m"), ("s", "a")], i * 1_000, i as f64)?;
        app.commit()?;
        assert_eq!(series_count(&db.view()?)?, 1);
    }
    let dirty = db.inner.head.dirty_queue_len();
    assert!(dirty <= 1, "dirty queue grew to {dirty}");
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn garbage_collected_series_free_their_slots() -> Result<()> {
    let path = temp_dir("slots");
    let db = Db::open_with_options(&path, options())?;
    // Each two-hour round replaces 100 series with 100 new ones.
    let mut most = 0;
    for round in 0..10 {
        let generation = round.to_string();
        scrape(
            &db,
            &generation,
            100,
            round * 2 * HOUR,
            (round + 1) * 2 * HOUR,
            10 * MINUTE,
        )?;
        db.compact()?;
        assert_eq!(db.inner.head.live_slots(), db.inner.head.listed_series());
        most = most.max(db.inner.head.slots());
        // The reference index follows the live series too (see the unit test
        // in head.rs for histories past its fixed dense allowance).
        assert!(db.inner.head.reference_footprint() <= 4 * db.inner.head.slots() + (1 << 16));
    }
    // The head holds at most two generations and `kept`; without reclaiming,
    // slots grow by 100 every round.
    assert!(most <= 201, "{most} slots");
    let view = db.view()?;
    let listed = dump(&view)?;
    assert_eq!(listed.len(), 1 + 10 * 100);
    drop((view, db));
    assert_eq!(dump(&Tsdb::open(&path)?)?, listed);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn appenders_and_views_survive_renumbering() -> Result<()> {
    let path = temp_dir("renumber");
    let db = Db::open_with_options(&path, options())?;
    // `kept` is at position 0, churned series at 1..=200.
    scrape(&db, "0", 200, 0, HOUR, MINUTE)?;
    scrape(&db, "0", 0, HOUR, 5 * HOUR + 2 * MINUTE, MINUTE)?;
    // Late enough that the appender does not hold back two head compactions.
    let t = 5 * HOUR + 2 * MINUTE;
    // An open appender caches the histogram type of `hist`, at 201.
    let mut open = db.appender();
    let histogram = Histogram {
        sum: 1.0,
        ..Default::default()
    };
    open.append_histogram(None, &[("__name__", "hist")], t, histogram)?;
    // Series created after it; compaction moves `late/pod-199` to 201.
    let mut late = db.appender();
    for i in 0..200 {
        let pod = format!("pod-{i}");
        late.append(None, &[("__name__", "late"), ("pod", &pod)], t, 1.0)?;
    }
    late.commit()?;
    // A view that has read nothing yet, and what it must read. Another view
    // now would be the same one, so the expectation reads an eager snapshot.
    let before = db.view()?;
    let expected = dump(&eager(&db)?)?;
    let slots = db.inner.head.slots();
    db.compact()?;
    assert_eq!(db.inner.head.live_slots(), slots - 200);
    // Force a dense slot renumbering while `before` and `open` are still live
    // so both views and open appenders' `kinds` are exercised across `reclaim`.
    {
        let _gate = db.inner.epoch_gate_write()?;
        let (moved, garbage) = db.inner.head.force_reclaim()?;
        assert!(moved);
        assert_eq!(db.inner.head.slots(), slots - 200);
        drop(_gate);
        drop(garbage);
    }
    assert_eq!(dump(&before)?, expected);
    drop(before);
    // A second head GC, the appender still open: `hist` has no committed
    // data, only its pending sample, so the GC must still see its appender.
    scrape(&db, "1", 0, t + 2 * MINUTE, 7 * HOUR + MINUTE, MINUTE)?;
    db.compact()?;
    assert_eq!(
        db.inner.head.time_range().map(|range| range.0),
        Some(4 * HOUR)
    );
    assert_eq!(db.inner.head.live_slots(), slots - 200);
    // A float stale marker after a histogram in the same batch is a
    // histogram stale marker, like Go; for `late/pod-199` it stays a float.
    let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
    open.append(None, &[("__name__", "hist")], t + MINUTE, stale)?;
    open.append(
        None,
        &[("__name__", "late"), ("pod", "pod-199")],
        t + MINUTE,
        stale,
    )?;
    open.commit()?;
    let after = dump(&db.view()?)?;
    let samples = |name: &str| {
        after
            .iter()
            .find(|(labels, _)| labels == name)
            .map(|(_, samples)| samples.clone())
            .expect("series")
    };
    let hist = samples("__name__=hist");
    assert_eq!(hist.len(), 2);
    assert!(hist[1].1.starts_with("Histogram"), "{hist:?}");
    let pod = samples("__name__=late,pod=pod-199");
    assert_eq!(
        pod[1].1,
        format!("float {:#x}", crate::histogram_common::STALE_NAN)
    );
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, after);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn checkpoints_keep_collected_series_until_they_expire() -> Result<()> {
    let path = temp_dir("expiry");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, "0", 10, 0, HOUR, MINUTE)?;
    scrape(&db, "0", 0, HOUR, 5 * HOUR, MINUTE)?;
    let churned: Vec<u64> = (0..10)
        .map(|i| {
            let labels = [
                ("__name__".to_owned(), "churn".to_owned()),
                ("generation".to_owned(), "0".to_owned()),
                ("pod".to_owned(), format!("pod-{i}")),
            ];
            db.inner.head.lookup(&labels)
        })
        .collect::<Option<_>>()
        .expect("churned series");
    db.compact()?;
    assert_eq!(db.inner.head.live_slots(), 1);
    // Collected at head minimum 2h: Go's walExpiries keep their records in
    // checkpoints up to that time.
    let keep = db.inner.head.checkpoint_keep(2 * HOUR);
    assert!(churned.iter().all(|reference| keep.contains(reference)));
    let keep = db.inner.head.checkpoint_keep(2 * HOUR + 1);
    assert!(churned.iter().all(|reference| !keep.contains(reference)));
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_gc_actual_min_updates_wal_expiries_and_empty_survivors() -> Result<()> {
    let path = temp_dir("gc-actual-min-expiry");
    let db = Db::open_with_options(&path, options())?;
    let mut app = db.appender();
    let old_ref = app.append(None, &[("__name__", "old")], 0, 1.0)?.get();
    app.append(None, &[("__name__", "old")], HOUR, 2.0)?;
    let new_ref = app
        .append(None, &[("__name__", "new")], 5 * HOUR, 3.0)?
        .get();
    app.append(None, &[("__name__", "new")], 5 * HOUR + 30 * MINUTE, 4.0)?;
    app.commit()?;

    db.compact()?;
    let _gate = db.inner.epoch_gate_write()?;
    assert_eq!(db.inner.head.live_slots(), 1);
    // Head min is clamped to appendableMinValidTime = 5.5h - 1h = 4.5h.
    assert_eq!(
        db.inner.head.time_range(),
        Some((16_200_000, 5 * HOUR + 30 * MINUTE))
    );
    // Go's walExpiries keeps deleted series through actualInOrderMint (5h).
    assert!(db.inner.head.checkpoint_keep(16_200_000).contains(&old_ref));
    assert!(db.inner.head.checkpoint_keep(5 * HOUR).contains(&old_ref));
    assert!(
        !db.inner
            .head
            .checkpoint_keep(5 * HOUR + 1)
            .contains(&old_ref)
    );

    // When no series survive GC, head min stays at the truncation mint.
    assert!(db.inner.head.truncate_memory(6 * HOUR)?.0);
    assert_eq!(db.inner.head.slots(), 0);
    assert_eq!(db.inner.head.time_range(), Some((6 * HOUR, 6 * HOUR)));
    assert!(db.inner.head.checkpoint_keep(6 * HOUR).contains(&new_ref));
    assert!(
        !db.inner
            .head
            .checkpoint_keep(6 * HOUR + 1)
            .contains(&new_ref)
    );

    drop(_gate);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Go's lastExemplarTs of an appended, uncommitted exemplar keeps a series
// through head GC; it must follow the series when GC renumbers positions.
#[test]
fn appended_exemplar_times_follow_renumbered_series() -> Result<()> {
    let path = temp_dir("exemplar");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            replay: ReplayOptions {
                max_exemplars: 100,
                ..Default::default()
            },
            ..options()
        },
    )?;
    // `kept` at 0, churned series at 1..=200, then `quiet` at 201, whose only
    // sample is old.
    scrape(&db, "0", 200, 0, HOUR, MINUTE)?;
    let quiet = [("__name__", "quiet")];
    let mut app = db.appender();
    app.append(None, &quiet, HOUR, 1.0)?;
    app.commit()?;
    scrape(&db, "0", 0, HOUR, 7 * HOUR + MINUTE, MINUTE)?;
    // An exemplar appended, then rolled back, at 6h.
    let mut app = db.appender();
    app.append_exemplar(
        None,
        &quiet,
        Exemplar {
            labels: vec![],
            timestamp: 6 * HOUR,
            value: 1.0,
            has_timestamp: true,
        },
    )?;
    app.rollback()?;
    let labels = [("__name__".to_owned(), "quiet".to_owned())];
    // Two head compactions: the first collects the churned series and moves
    // `quiet` to position 1; the second drops its last sample.
    db.compact()?;
    assert_eq!(db.inner.head.slots(), 2);
    assert!(
        db.inner
            .head
            .time_range()
            .is_some_and(|(min, _)| min >= 4 * HOUR)
    );
    assert!(db.inner.head.lookup(&labels).is_some());
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Issue #51: the pending definition of a series created by a dropped
// appender and deleted by head GC was logged after the samples of the
// series recreated with the same labels, and replay reset it.
#[test]
fn dropped_appender_series_do_not_reset_recreated_series() -> Result<()> {
    let path = temp_dir("dropped");
    let options = DbOptions {
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let mut t = 0;
    while t < 5 * HOUR {
        let mut app = db.appender();
        app.append(None, &[("__name__", "kept")], t, 1.0)?;
        app.commit()?;
        t += 60_000;
    }
    let labels = [("__name__", "recreated")];
    let mut dropped = db.appender();
    let old = dropped.append(None, &labels, 5 * HOUR, 1.0)?;
    drop(dropped);
    // Head GC deletes the empty series; the WAL truncation flushes later.
    let maxt = db
        .compact_head(&mut super::super::CompactionState::default())?
        .expect("a head block");
    let mut app = db.appender();
    let new = app.append(None, &labels, 5 * HOUR, 2.0)?;
    app.commit()?;
    assert_ne!(old.get(), new.get(), "the series was not recreated");
    db.truncate_wal(maxt)?;
    drop(db);
    let reopened = Tsdb::open(&path)?;
    let mut samples = Vec::new();
    for series in reopened.querier(i64::MIN..i64::MAX)?.select(&[])? {
        let series = series?;
        if format!("{:?}", series.labels()).contains("recreated") {
            for sample in series.samples()? {
                samples.push(sample?.timestamp);
            }
        }
    }
    assert_eq!(samples, [5 * HOUR]);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// An open appender's exemplar keeps a series created by a dropped appender
// from head GC, so its commit still logs the series before the exemplar.
#[test]
fn queued_exemplar_keeps_series_of_dropped_appender() -> Result<()> {
    let path = temp_dir("queued-exemplar");
    let replay = crate::ReplayOptions {
        max_exemplars: 10,
        ..Default::default()
    };
    let options = DbOptions {
        auto_compaction: false,
        replay: replay.clone(),
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let mut t = 0;
    while t < 5 * HOUR {
        let mut app = db.appender();
        app.append(None, &[("__name__", "kept")], t, 1.0)?;
        app.commit()?;
        t += 60_000;
    }
    let labels = [("__name__", "borrowed")];
    let mut dropped = db.appender();
    dropped.append(None, &labels, 5 * HOUR, 1.0)?;
    let mut app = db.appender();
    let exemplar = crate::Exemplar {
        labels: vec![("trace_id".to_string(), "1".to_string())],
        timestamp: 5 * HOUR,
        value: 1.0,
        has_timestamp: true,
    };
    app.append_exemplar(None, &labels, exemplar)?;
    drop(dropped);
    db.compact_head(&mut super::super::CompactionState::default())?
        .expect("a head block");
    app.commit()?;
    drop(db);
    let reopened = Tsdb::open_with_options(&path, replay)?;
    let query = reopened.exemplar_querier(i64::MIN..i64::MAX)?;
    let groups: [&[crate::Matcher]; 1] = [&[]];
    let mut timestamps = Vec::new();
    for result in query.select(&groups)? {
        let result = result?;
        if result.labels().any(|label| label.value == "borrowed") {
            timestamps.extend(result.exemplars().iter().map(|e| e.timestamp));
        }
    }
    assert_eq!(timestamps, [5 * HOUR]);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// #103 with renumbering: head GC collects churned series and the empty
// series of a dropped appender, so the series an open appender's exemplar
// keeps moves to a new position. Its queued exemplar and pending definition
// must still be logged, and the collected pending definition forgotten.
#[test]
fn queued_records_survive_renumbering_gc() -> Result<()> {
    let path = temp_dir("queued");
    let replay = ReplayOptions {
        max_exemplars: 10,
        ..Default::default()
    };
    let db = Db::open_with_options(
        &path,
        DbOptions {
            replay: replay.clone(),
            ..options()
        },
    )?;
    scrape(&db, "0", 80, 0, HOUR, MINUTE)?;
    scrape(&db, "0", 0, HOUR, 5 * HOUR, MINUTE)?;
    let gone = [("__name__", "gone")];
    let borrowed = [("__name__", "borrowed")];
    let mut dropped = db.appender();
    dropped.append(None, &gone, 5 * HOUR, 1.0)?;
    dropped.append(None, &borrowed, 5 * HOUR, 1.0)?;
    let mut app = db.appender();
    app.append_exemplar(
        None,
        &borrowed,
        Exemplar {
            labels: vec![("trace_id".to_owned(), "1".to_owned())],
            timestamp: 5 * HOUR,
            value: 1.0,
            has_timestamp: true,
        },
    )?;
    drop(dropped);
    let slots = db.inner.head.slots();
    let maxt = db
        .compact_head(&mut super::super::CompactionState::default())?
        .expect("a head block");
    // `kept` and `borrowed` stay; the churned series and `gone` leave.
    assert_eq!(db.inner.head.slots(), 2, "{slots} slots before");
    app.commit()?;
    // `gone` comes back with new data, after its forgotten definition.
    let mut again = db.appender();
    again.append(None, &gone, 5 * HOUR, 2.0)?;
    again.commit()?;
    db.truncate_wal(maxt)?;
    drop(db);
    let reopened = Tsdb::open_with_options(&path, replay)?;
    let query = reopened.exemplar_querier(i64::MIN..i64::MAX)?;
    let groups: [&[crate::Matcher]; 1] = [&[]];
    let mut exemplars = Vec::new();
    for result in query.select(&groups)? {
        let result = result?;
        if result.labels().any(|label| label.value == "borrowed") {
            exemplars.extend(result.exemplars().iter().map(|e| e.timestamp));
        }
    }
    assert_eq!(exemplars, [5 * HOUR]);
    let listed = dump(&reopened)?;
    let gone_samples = listed
        .iter()
        .find(|(labels, _)| labels == "__name__=gone")
        .map(|(_, samples)| samples.clone());
    assert_eq!(
        gone_samples,
        Some(vec![(5 * HOUR, format!("float {:#x}", 2.0f64.to_bits()))])
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// #93 runs head GC from out-of-order compaction too. When it collects the
// empty series of a dropped appender, positions move: an open appender must
// rebuild its histogram types (State::epoch), and the collected pending
// definition must be forgotten, or it resets the recreated series on replay.
#[test]
fn out_of_order_gc_renumbers_like_head_gc() -> Result<()> {
    let path = temp_dir("ooo-renumber");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 6 * HOUR,
            ..options()
        },
    )?;
    // Two hours of `kept`: the head is not compactable, so only out-of-order
    // compaction runs its GC.
    scrape(&db, "0", 0, 0, 2 * HOUR, MINUTE)?;
    let t = 2 * HOUR;
    let gone = [("__name__", "gone")];
    let hist = [("__name__", "hist")];
    let late = [("__name__", "late")];
    // `gone` at position 1, `hist` at 2 and `late` at 3.
    let mut dropped = db.appender();
    dropped.append(None, &gone, t, 1.0)?;
    // Add enough dropped-appender series that OOO GC triggers automatic
    // collapse-reclaim and renumbers `hist` and `late`.
    for i in 0..80 {
        let pod = format!("gone-{i}");
        dropped.append(None, &[("__name__", "gone_extra"), ("pod", &pod)], t, 1.0)?;
    }
    let mut open = db.appender();
    let histogram = Histogram {
        sum: 1.0,
        ..Default::default()
    };
    open.append_histogram(None, &hist, t, histogram)?;
    let mut app = db.appender();
    app.append(None, &late, t, 1.0)?;
    // An out-of-order sample for out-of-order compaction to compact.
    app.append(None, &[("__name__", "kept")], HOUR / 2 + 1, 2.0)?;
    app.commit()?;
    drop(dropped);
    let slots = db.inner.head.slots();
    db.compact_out_of_order()?;
    // `gone` and the 80 extra dropped series left; `hist` moved to 1 and `late`
    // to 2, triggering `slot_epoch` rebuild on `open`.
    assert_eq!(db.inner.head.slots(), slots - 81);
    let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
    open.append(None, &hist, t + MINUTE, stale)?;
    open.append(None, &late, t + MINUTE, stale)?;
    open.commit()?;
    let mut again = db.appender();
    again.append(None, &gone, t + MINUTE, 2.0)?;
    again.commit()?;
    let check = |listed: &Dump| {
        let samples = |name: &str| {
            listed
                .iter()
                .find(|(labels, _)| labels == name)
                .map(|(_, samples)| samples.clone())
                .unwrap_or_default()
        };
        let hist = samples("__name__=hist");
        assert_eq!(hist.len(), 2, "{hist:?}");
        assert!(hist[1].1.starts_with("Histogram"), "{hist:?}");
        let late = samples("__name__=late");
        assert_eq!(
            late[1].1,
            format!("float {:#x}", crate::histogram_common::STALE_NAN)
        );
        assert_eq!(
            samples("__name__=gone"),
            [(t + MINUTE, format!("float {:#x}", 2.0f64.to_bits()))]
        );
    };
    check(&dump(&db.view()?)?);
    drop(db);
    check(&dump(&Tsdb::open(&path)?)?);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn open_view_sparse_compaction_keeps_only_modified_series_and_reuses_slots() -> Result<()> {
    let path = temp_dir("open-view-sparse-db");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..options()
        },
    )?;

    // 20 short-lived series in [0, 1h), 150 untouched series in [3h, 4h),
    // plus 5 stale series we will later evict via `compact_stale_head`.
    let mut ephemeral_stripes = Vec::with_capacity(20);
    let mut app = db.appender();
    for i in 0..20 {
        let pod = format!("ephemeral-{i:02}");
        app.append(
            None,
            &[("__name__", "churn"), ("pod", &pod)],
            1000,
            i as f64,
        )?;
        ephemeral_stripes.push(
            db.inner
                .head
                .stripe_for_labels(&[("__name__", "churn"), ("pod", &pod)]),
        );
    }
    for i in 0..150 {
        let pod = format!("steady-{i:03}");
        app.append(
            None,
            &[("__name__", "steady"), ("pod", &pod)],
            3 * HOUR + 1000,
            i as f64,
        )?;
    }
    let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
    for i in 0..5 {
        let pod = format!("stale-{i:02}");
        app.append(
            None,
            &[("__name__", "stale_metric"), ("pod", &pod)],
            3 * HOUR + 1000,
            1.0,
        )?;
        app.append(
            None,
            &[("__name__", "stale_metric"), ("pod", &pod)],
            3 * HOUR + 2000,
            stale,
        )?;
    }
    app.commit()?;

    let view1 = db.view()?;
    let expected_v1 = dump(&eager(&db)?)?;

    db.compact()?;
    let stats = db.memory_stats()?;
    assert_eq!(stats.series, 155);
    // Only the 20 deleted series were preserved in `kept`, not the 155
    // untouched surviving series (#74 part 5).
    assert_eq!(stats.kept_series, 20);
    assert_eq!(db.inner.head.slots(), 175);
    assert_eq!(db.inner.head.live_slots(), 155);
    assert_eq!(db.inner.head.free_slot_count(), 20);

    // Create 20 new series hashing into the same stripes while `view1` is still
    // open: all 20 free slots are reused without growing `slots()`, and `view1`
    // stays isolated.
    let reused_pods: Vec<String> = {
        let mut next = 0usize;
        ephemeral_stripes
            .iter()
            .map(|&target| {
                loop {
                    let pod = format!("reused-{next}");
                    next += 1;
                    if db
                        .inner
                        .head
                        .stripe_for_labels(&[("__name__", "reused"), ("pod", &pod)])
                        == target
                    {
                        return pod;
                    }
                }
            })
            .collect()
    };
    let mut app = db.appender();
    for (i, pod) in reused_pods.iter().enumerate() {
        app.append(
            None,
            &[("__name__", "reused"), ("pod", pod)],
            3 * HOUR + 3000,
            i as f64,
        )?;
    }
    app.commit()?;
    assert_eq!(db.inner.head.slots(), 175);
    assert_eq!(db.inner.head.live_slots(), 175);
    assert_eq!(db.inner.head.free_slot_count(), 0);
    assert_eq!(dump(&view1)?, expected_v1);
    drop(view1);

    // Open a new view and run `compact_stale_head`: only the 5 evicted stale
    // series should be preserved in `kept`.
    let view2 = db.view()?;
    let expected_v2 = dump(&eager(&db)?)?;
    db.compact_stale_head()?;
    let stats2 = db.memory_stats()?;
    assert_eq!(stats2.series, 170);
    assert_eq!(stats2.kept_series, 5);
    assert_eq!(dump(&view2)?, expected_v2);
    drop(view2);

    // Exercise `Db::delete` across reused slots, then close with shutdown
    // snapshot and verify reopen parity.
    db.delete(
        3 * HOUR..=3 * HOUR + 4000,
        &[crate::Matcher::equal("__name__", "reused")],
    )?;
    let expected_final = dump(&db.view()?)?;
    db.close()?;
    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;
    assert_eq!(dump(&reopened)?, expected_final);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn concurrent_commits_and_views_during_compaction_with_slot_reuse() -> Result<()> {
    let path = temp_dir("concurrent-slot-reuse");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 4 * HOUR,
            ..options()
        },
    )?;

    // Seed initial steady + churned series across two block ranges.
    for round in 0..2i64 {
        let base_t = round * 2 * HOUR;
        let mut app = db.appender();
        for i in 0..80 {
            let pod = format!("steady-{i:03}");
            app.append(
                None,
                &[("__name__", "steady"), ("pod", &pod)],
                base_t + MINUTE,
                round as f64,
            )?;
        }
        for i in 0..25 {
            let pod = format!("seed-{round}-{i:02}");
            app.append(
                None,
                &[("__name__", "seed"), ("pod", &pod)],
                base_t + MINUTE,
                i as f64,
            )?;
        }
        app.commit()?;
    }

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let head_base = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(4 * HOUR));
    let db_writer = db.clone();
    let stop_writer = std::sync::Arc::clone(&stop);
    let base_writer = std::sync::Arc::clone(&head_base);
    let writer = std::thread::spawn(move || -> Result<usize> {
        let mut step = 0i64;
        let mut commits = 0usize;
        while !stop_writer.load(std::sync::atomic::Ordering::Acquire) {
            // Advance by 1 ms (not 1 s) so unlocked compaction's high write
            // throughput does not outrun `db.compact()` by pushing head max
            // hours ahead of the current round's `head_base`.
            let t = base_writer.load(std::sync::atomic::Ordering::Acquire) + step;
            let mut app = db_writer.appender();
            let pod = format!("steady-{:03}", step % 80);
            let _ = app.append(
                None,
                &[("__name__", "steady"), ("pod", &pod)],
                t,
                step as f64,
            );
            let churn = format!("live-{step}");
            if app
                .append(None, &[("__name__", "live_churn"), ("id", &churn)], t, 1.0)
                .is_ok()
            {
                app.commit()?;
                commits += 1;
            }
            step += 1;
        }
        Ok(commits)
    });

    let db_reader = db.clone();
    let stop_reader = std::sync::Arc::clone(&stop);
    let reader = std::thread::spawn(move || -> Result<usize> {
        let mut reads = 0usize;
        while !stop_reader.load(std::sync::atomic::Ordering::Acquire) {
            let view = db_reader.view()?;
            let count = view
                .querier(i64::MIN..i64::MAX)?
                .select(&[crate::Matcher::equal("__name__", "steady")])?
                .count();
            assert_eq!(count, 80);
            reads += 1;
        }
        Ok(reads)
    });

    // Advance head time across 4 compaction rounds while writer & reader run.
    for round in 2..6i64 {
        let t = (round + 1) * 2 * HOUR;
        head_base.store(t, std::sync::atomic::Ordering::Release);
        let mut app = db.appender();
        for i in 0..80 {
            let pod = format!("steady-{i:03}");
            app.append(
                None,
                &[("__name__", "steady"), ("pod", &pod)],
                t,
                round as f64,
            )?;
        }
        app.commit()?;
        db.compact()?;
    }

    stop.store(true, std::sync::atomic::Ordering::Release);
    let commits = writer.join().expect("writer thread")?;
    assert!(commits > 0);
    let reads = reader.join().expect("reader thread")?;
    assert!(reads > 0);

    let expected = dump(&db.view()?)?;
    db.close()?;
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn fast_path_appends_survive_slot_deletion_and_reuse() -> Result<()> {
    let path = temp_dir("fast-path-slot-reuse");
    let db = Db::open_with_options(&path, options())?;

    // Create 100 steady series (spanning 0..3h) and 15 ephemeral series (only in 0..1h).
    let mut steady_refs = Vec::new();
    let mut dead_refs = Vec::new();
    let mut dead_stripes = Vec::new();
    {
        let mut app = db.appender();
        for i in 0..100 {
            let pod = format!("steady-{i:03}");
            let r = app.append(None, &[("__name__", "steady"), ("pod", &pod)], 1000, 1.0)?;
            app.append(
                Some(r),
                &[("__name__", "steady"), ("pod", &pod)],
                3 * HOUR + 2000,
                2.0,
            )?;
            steady_refs.push(r);
        }
        for i in 0..15 {
            let pod = format!("dead-{i:02}");
            let r = app.append(None, &[("__name__", "dead"), ("pod", &pod)], 1000, 1.0)?;
            dead_refs.push(r);
            dead_stripes.push(
                db.inner
                    .head
                    .stripe_for_labels(&[("__name__", "dead"), ("pod", &pod)]),
            );
        }
        app.commit()?;
    }

    let epoch_before = db.inner.head.slot_epoch();
    let view_before = db.view()?;
    let expected_before = dump(&eager(&db)?)?;

    // Compact: 15 dead series go to per-stripe `free_slots` without shifting
    // survivors or bumping `slot_epoch`.
    db.compact()?;
    assert_eq!(
        db.inner.head.slot_epoch(),
        epoch_before,
        "steady-churn deletion without reclaim must not bump slot_epoch"
    );
    assert_eq!(db.inner.head.slots(), 115);
    assert_eq!(db.inner.head.live_slots(), 100);
    assert_eq!(db.inner.head.free_slot_count(), 15);

    // Reuse all 15 freed slots with new series hashing into the same stripes,
    // then exercise concurrent fast-path appends by ref hint and by label
    // lookup on both steady and reused series, plus a stale ref hint from a
    // deleted series (which must recreate cleanly).
    let reused_pods: Vec<String> = {
        let mut next = 0usize;
        dead_stripes
            .iter()
            .map(|&target| {
                loop {
                    let pod = format!("reused-{next}");
                    next += 1;
                    if db
                        .inner
                        .head
                        .stripe_for_labels(&[("__name__", "reused"), ("pod", &pod)])
                        == target
                    {
                        return pod;
                    }
                }
            })
            .collect()
    };
    let mut reused_refs = Vec::new();
    {
        let mut app = db.appender();
        for pod in &reused_pods {
            let r = app.append(
                None,
                &[("__name__", "reused"), ("pod", pod)],
                3 * HOUR + 3000,
                10.0,
            )?;
            reused_refs.push(r);
        }
        app.commit()?;
    }
    assert_eq!(db.inner.head.slots(), 115);
    assert_eq!(db.inner.head.free_slot_count(), 0);

    // Fast-path appends on steady (by ref + by labels), reused (by ref + by
    // labels), and deleted (stale ref hint must NOT hit the reused slot!).
    {
        let mut app = db.appender();
        for (i, &r) in steady_refs.iter().enumerate() {
            let pod = format!("steady-{i:03}");
            let hint = (i % 2 == 0).then_some(r);
            let out = app.append(
                hint,
                &[("__name__", "steady"), ("pod", &pod)],
                3 * HOUR + 4000,
                3.0,
            )?;
            assert_eq!(out, r);
        }
        for (i, (&r, pod)) in reused_refs.iter().zip(&reused_pods).enumerate() {
            let hint = (i % 2 == 0).then_some(r);
            let out = app.append(
                hint,
                &[("__name__", "reused"), ("pod", pod)],
                3 * HOUR + 4000,
                11.0,
            )?;
            assert_eq!(out, r);
        }
        // Passing a deleted ref hint with the old dead label set must recreate
        // a brand-new reference rather than appending to whichever reused series
        // took its slot.
        let recreated = app.append(
            Some(dead_refs[0]),
            &[("__name__", "dead"), ("pod", "dead-00")],
            3 * HOUR + 4000,
            99.0,
        )?;
        assert_ne!(recreated, dead_refs[0]);
        assert!(!reused_refs.contains(&recreated));
        app.commit()?;
    }

    // Pre-compaction view still sees exact pre-truncation state across reused slots.
    assert_eq!(dump(&view_before)?, expected_before);
    drop(view_before);

    let expected_after = dump(&db.view()?)?;
    db.close()?;
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected_after);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
