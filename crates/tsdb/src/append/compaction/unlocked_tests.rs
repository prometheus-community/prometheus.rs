//! Head compaction reads the head without holding the state lock, like Go's
//! `RangeHead`: commits complete while it reads, and the block holds the head
//! as it was when compaction chose its series.

use crate::compact::CRASH_POINT;
use crate::{Db, DbOptions, Result, SampleValue, Tsdb};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

type Dump = Vec<(String, Vec<(i64, u64)>)>;

// The labels, timestamp and value of a sample committed during compaction.
type LateSample = (Vec<(&'static str, String)>, i64, f64);

fn dump(db: &Tsdb, range: std::ops::Range<i64>) -> Result<Dump> {
    let query = db.querier(range)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float samples only");
            };
            samples.push((sample.timestamp, value.to_bits()));
        }
        out.push((format!("{:?}", series.labels()), samples));
    }
    Ok(out)
}

// What the compaction thread saw once it had chosen the head series.
struct Observed {
    lock_free: bool,
    commit: Option<Result<()>>,
    views: usize,
    kept_series: usize,
}

#[test]
fn commits_complete_while_head_compaction_reads_the_head() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-unlocked-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Arc::new(Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?);
    // Four hours: the first two-hour block is due.
    let names = ["a", "b", "c"];
    let mut app = db.appender();
    for t in (0..4 * HOUR).step_by(MINUTE as usize) {
        for name in names {
            app.append(None, &[("__name__", "m"), ("s", name)], t, t as f64)?;
        }
    }
    app.commit()?;
    let block_range = 0..2 * HOUR;
    let before = dump(&db.view()?, block_range.clone())?;

    let observed: Rc<RefCell<Option<Observed>>> = Rc::default();
    let hook = {
        let db = Arc::clone(&db);
        let observed = Rc::clone(&observed);
        move |name: &str| {
            if name != "head block series selected" || observed.borrow().is_some() {
                return;
            }
            // A commit from another thread while compaction holds the lock
            // would wait forever: check first, from the compaction thread.
            let lock_free = db.inner.epoch_gate.try_write().is_ok();
            let commit = lock_free.then(|| {
                let db = Arc::clone(&db);
                std::thread::spawn(move || {
                    let mut app = db.appender();
                    app.append(None, &[("__name__", "m"), ("s", "a")], 4 * HOUR, -1.0)?;
                    app.commit()
                })
                .join()
                .expect("commit thread")
            });
            let stats = db.memory_stats().expect("memory stats");
            *observed.borrow_mut() = Some(Observed {
                lock_free,
                commit,
                views: stats.views,
                kept_series: stats.kept_series,
            });
        }
    };
    CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;

    let observed = observed.borrow_mut().take().expect("head compaction ran");
    assert!(observed.lock_free, "compaction holds the state lock");
    observed.commit.expect("commit attempted")?;
    // Compaction reads a version of the head, which the head keeps for the
    // series the commit changed before compaction read it.
    assert_eq!(observed.views, 1, "head versions during compaction");
    assert_eq!(observed.kept_series, 1, "kept series during compaction");
    // Compaction released its version once the block was written.
    let stats = db.memory_stats()?;
    assert_eq!((stats.views, stats.kept_series), (0, 0));

    let view = db.view()?;
    assert_eq!(view.store.blocks().len(), 1, "head block");
    assert_eq!(dump(&view, block_range)?, before);
    let late: Dump = dump(&view, 4 * HOUR..4 * HOUR + 1)?
        .into_iter()
        .filter(|(_, samples)| !samples.is_empty())
        .collect();
    assert_eq!(late.len(), 1, "{late:?}");
    assert!(late[0].0.contains("\"a\""), "{late:?}");
    assert_eq!(late[0].1, [(4 * HOUR, (-1.0f64).to_bits())]);
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

fn open(name: &str, options: DbOptions) -> Result<(Arc<Db>, std::path::PathBuf)> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Arc::new(Db::open_with_options(&path, options)?);
    Ok((db, path))
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..Default::default()
    }
}

// Run `hook` once, at the first crash point called `point`, during `compact`.
fn compact_with(db: &Db, point: &'static str, hook: impl FnOnce() + 'static) -> Result<bool> {
    let hook = RefCell::new(Some(hook));
    let fired = Rc::new(RefCell::new(false));
    let seen = Rc::clone(&fired);
    let hook = move |name: &str| {
        if name == point
            && let Some(hook) = hook.borrow_mut().take()
        {
            hook();
            *seen.borrow_mut() = true;
        }
    };
    CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;
    Ok(*fired.borrow())
}

// Commit `samples` from another thread, as a writer would while compaction
// runs, after checking from the compaction thread that it would not wait.
// Fails at once if compaction holds the lock: the hook would deadlock on it.
fn commit_elsewhere(db: &Arc<Db>, samples: Vec<LateSample>) -> Result<bool> {
    assert!(
        db.inner.epoch_gate.try_write().is_ok(),
        "compaction holds the epoch gate"
    );
    let db = Arc::clone(db);
    std::thread::spawn(move || {
        let mut app = db.appender();
        for (labels, t, v) in &samples {
            app.append(None, labels, *t, *v)?;
        }
        app.commit()
    })
    .join()
    .expect("commit thread")?;
    Ok(true)
}

fn labels(name: &str) -> Vec<(&'static str, String)> {
    vec![("__name__", "m".to_owned()), ("s", name.to_owned())]
}

// Series created since the last view are sorted into the label order without
// the lock. A commit creating a series meanwhile, or a view merging the order
// first, leaves the head in label order.
fn new_series_sorted_without_the_lock(view_meanwhile: bool) -> Result<()> {
    let name = format!("sorted-{view_meanwhile}");
    let (db, path) = open(&name, options())?;
    let mut app = db.appender();
    for t in (0..4 * HOUR).step_by(30 * MINUTE as usize) {
        for name in ["b", "d", "f"] {
            app.append(None, &labels(name), t, t as f64)?;
        }
    }
    app.commit()?;
    let block_range = 0..2 * HOUR;
    let before = dump(&db.view()?, block_range.clone())?;
    // Created after the last view, in reverse label order.
    let mut app = db.appender();
    for name in ["e", "c"] {
        app.append(None, &labels(name), 3 * HOUR, 1.0)?;
    }
    app.commit()?;

    let committed = Rc::new(RefCell::new(None));
    let fired = compact_with(&db, "head series sorting", {
        let db = Arc::clone(&db);
        let committed = Rc::clone(&committed);
        move || {
            let late = vec![(labels("a"), 4 * HOUR, 2.0)];
            *committed.borrow_mut() = Some(commit_elsewhere(&db, late).expect("commit"));
            if view_meanwhile {
                drop(db.view().expect("view"));
            }
        }
    })?;
    assert!(fired, "no series sorted");
    assert_eq!(
        *committed.borrow(),
        Some(true),
        "sorting holds the state lock"
    );

    let view = db.view()?;
    assert_eq!(dump(&view, block_range)?, before);
    let head: Vec<String> = dump(&view, 3 * HOUR..5 * HOUR)?
        .into_iter()
        .map(|(labels, _)| labels)
        .collect();
    let names: Vec<&str> = ["a", "b", "c", "d", "e", "f"].to_vec();
    assert_eq!(head.len(), names.len(), "{head:?}");
    for (labels, name) in head.iter().zip(names) {
        assert!(labels.contains(&format!("\"{name}\"")), "{head:?}");
    }
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn commits_complete_while_head_compaction_sorts_new_series() -> Result<()> {
    new_series_sorted_without_the_lock(false)
}

#[test]
fn a_view_merging_new_series_first_keeps_the_label_order() -> Result<()> {
    new_series_sorted_without_the_lock(true)
}

#[test]
fn commits_complete_while_out_of_order_compaction_reads_the_head() -> Result<()> {
    let (db, path) = open(
        "ooo-unlocked",
        DbOptions {
            out_of_order_time_window_ms: 3 * HOUR,
            ..options()
        },
    )?;
    let mut app = db.appender();
    for t in (0..4 * HOUR).step_by(30 * MINUTE as usize) {
        for name in ["a", "b", "c"] {
            app.append(None, &labels(name), t, t as f64)?;
        }
    }
    app.commit()?;
    // Out of order, after the head block: out-of-order compaction writes it.
    let mut app = db.appender();
    app.append(None, &labels("b"), 2 * HOUR + 1, -1.0)?;
    app.commit()?;

    let observed = Rc::new(RefCell::new(None));
    let fired = compact_with(&db, "out-of-order series selected", {
        let db = Arc::clone(&db);
        let observed = Rc::clone(&observed);
        move || {
            let late = vec![(labels("a"), 4 * HOUR, -2.0)];
            let committed = commit_elsewhere(&db, late).expect("commit");
            let stats = db.memory_stats().expect("memory stats");
            *observed.borrow_mut() = Some((committed, stats.views, stats.kept_series));
        }
    })?;
    assert!(fired, "out-of-order compaction ran");
    let (committed, views, kept) = observed.borrow_mut().take().expect("observed");
    assert!(committed, "out-of-order compaction holds the state lock");
    // It reads a version of the head, kept for the series the commit changed.
    assert_eq!((views, kept), (1, 1), "head versions during compaction");
    let stats = db.memory_stats()?;
    assert_eq!((stats.views, stats.kept_series), (0, 0));

    let view = db.view()?;
    let blocks = view.store.blocks();
    assert_eq!(blocks.len(), 2, "head and out-of-order blocks");
    assert!(
        blocks
            .iter()
            .any(|block| block.meta().compaction.from_out_of_order()
                && block.meta().min_time == 2 * HOUR),
        "out-of-order block"
    );
    let b = dump(&view, 2 * HOUR..2 * HOUR + 2)?
        .into_iter()
        .find(|(labels, _)| labels.contains("\"b\""))
        .expect("b");
    let in_order = ((2 * HOUR) as f64).to_bits();
    assert_eq!(
        b.1,
        [(2 * HOUR, in_order), (2 * HOUR + 1, (-1.0f64).to_bits())]
    );
    let a = dump(&view, 4 * HOUR..4 * HOUR + 1)?
        .into_iter()
        .find(|(labels, _)| labels.contains("\"a\""))
        .expect("a");
    assert_eq!(a.1, [(4 * HOUR, (-2.0f64).to_bits())]);
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// The block directories under `root` the store does not hold yet: the block
// compaction just wrote.
fn new_block_dirs(db: &Db, root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let view = db.view().expect("view");
    let loaded: Vec<std::path::PathBuf> = view
        .store
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    let mut out = Vec::new();
    for entry in std::fs::read_dir(root).expect("read dir") {
        let path = entry.expect("dir entry").path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        let is_ulid = name.len() == 26 && name.bytes().all(|b| b.is_ascii_alphanumeric());
        if is_ulid && path.is_dir() && !loaded.contains(&path) {
            out.push(path);
        }
    }
    out
}

// At `point`, after compaction wrote a block and before it takes the lock to
// load it: a commit completes, and the block is already open, so removing
// its index from disk no longer matters. Opening it under the lock, after
// the point, would fail.
fn block_opened_without_the_lock(
    db: &Arc<Db>,
    root: &std::path::Path,
    point: &'static str,
    late: i64,
) {
    let observed = Rc::new(RefCell::new(None));
    let fired = compact_with(db, point, {
        let db = Arc::clone(db);
        let root = root.to_path_buf();
        let observed = Rc::clone(&observed);
        move || {
            let late = vec![(labels("a"), late, -3.0)];
            let committed = commit_elsewhere(&db, late).expect("commit");
            let new = new_block_dirs(&db, &root);
            assert_eq!(new.len(), 1, "{new:?}");
            std::fs::remove_file(new[0].join("index")).expect("remove index");
            *observed.borrow_mut() = Some(committed);
        }
    })
    .expect("compact");
    assert!(fired, "{point} not reached");
    assert_eq!(
        *observed.borrow(),
        Some(true),
        "opening the block holds the state lock"
    );
}

#[test]
fn commits_complete_while_head_compaction_opens_its_block() -> Result<()> {
    let (db, path) = open("head-opened", options())?;
    let mut app = db.appender();
    for t in (0..4 * HOUR).step_by(30 * MINUTE as usize) {
        for name in ["a", "b"] {
            app.append(None, &labels(name), t, t as f64)?;
        }
    }
    app.commit()?;
    let before = dump(&db.view()?, 0..2 * HOUR)?;
    // Not enough for another head block.
    block_opened_without_the_lock(&db, &path, "head block opened", 4 * HOUR);
    let view = db.view()?;
    assert_eq!(view.store.blocks().len(), 1, "head block");
    assert_eq!(dump(&view, 0..2 * HOUR)?, before);
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn commits_complete_while_leveled_compaction_opens_its_block() -> Result<()> {
    let (db, path) = open(
        "leveled-opened",
        DbOptions {
            max_block_duration_ms: 6 * HOUR,
            ..options()
        },
    )?;
    // Four head blocks: leveled compaction merges 0..6h and leaves the
    // newest, 6..8h, alone.
    let mut app = db.appender();
    for t in (0..11 * HOUR).step_by(30 * MINUTE as usize) {
        for name in ["a", "b"] {
            app.append(None, &labels(name), t, t as f64)?;
        }
    }
    app.commit()?;
    let before = dump(&db.view()?, 0..6 * HOUR)?;
    block_opened_without_the_lock(&db, &path, "leveled block opened", 11 * HOUR);
    let view = db.view()?;
    let mut ranges: Vec<(i64, i64)> = view
        .store
        .blocks()
        .iter()
        .map(|block| (block.meta().min_time, block.meta().max_time))
        .collect();
    ranges.sort_unstable();
    assert_eq!(ranges, [(0, 6 * HOUR), (6 * HOUR, 8 * HOUR)]);
    assert_eq!(dump(&view, 0..6 * HOUR)?, before);
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Without a view taken first, head compaction chooses the series itself, and
// with more series than one prefetch batch it builds them batch by batch.
#[test]
fn head_compaction_without_a_view_reads_every_batch() -> Result<()> {
    let (db, path) = open("no-view-batches", options())?;
    let count = 3 * crate::head::LAZY_BATCH + 1;
    // Created in reverse label order: the block must hold them sorted.
    let mut app = db.appender();
    for t in (0..4 * HOUR).step_by(30 * MINUTE as usize) {
        for i in (0..count).rev() {
            app.append(None, &labels(&kept_name(i)), t, (t + i as i64) as f64)?;
        }
    }
    app.commit()?;
    let committed = Rc::new(RefCell::new(false));
    let fired = compact_with(&db, "head block series selected", {
        let db = Arc::clone(&db);
        let committed = Rc::clone(&committed);
        move || {
            let late = vec![(labels(&kept_name(0)), 4 * HOUR, -1.0)];
            *committed.borrow_mut() = commit_elsewhere(&db, late).expect("commit");
        }
    })?;
    assert!(fired && *committed.borrow(), "head compaction ran");
    let view = db.view()?;
    assert_eq!(view.store.blocks().len(), 1, "head block");
    let block = dump(&view, 0..2 * HOUR)?;
    assert_eq!(block.len(), count);
    for (i, (labels, samples)) in block.iter().enumerate() {
        assert!(
            labels.contains(&format!("\"{}\"", kept_name(i))),
            "{labels}"
        );
        let expected: Vec<(i64, u64)> = (0..2 * HOUR)
            .step_by(30 * MINUTE as usize)
            .map(|t| (t, ((t + i as i64) as f64).to_bits()))
            .collect();
        assert_eq!(*samples, expected, "{labels}");
    }
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

fn kept_name(i: usize) -> String {
    format!("k{i:05}")
}

// Go runs `reloadBlocks` under `db.cmtx`: retention waits for a leveled
// compaction instead of expiring a parent the child is about to replace.
#[test]
fn reload_blocks_waits_for_a_running_compaction() -> Result<()> {
    let (db, path) = open(
        "reload-waits",
        DbOptions {
            max_block_duration_ms: 6 * HOUR,
            ..options()
        },
    )?;
    let mut app = db.appender();
    for t in (0..11 * HOUR).step_by(30 * MINUTE as usize) {
        app.append(None, &labels("a"), t, t as f64)?;
    }
    app.commit()?;
    let reloaded = Rc::new(RefCell::new(None));
    let fired = compact_with(&db, "leveled block written", {
        let db = Arc::clone(&db);
        let reloaded = Rc::clone(&reloaded);
        move || {
            let (done, wait) = std::sync::mpsc::channel();
            let db = Arc::clone(&db);
            let thread = std::thread::spawn(move || {
                let result = db.reload_blocks();
                let _ = done.send(());
                result
            });
            let early = wait.recv_timeout(std::time::Duration::from_millis(300));
            *reloaded.borrow_mut() = Some((early.is_ok(), thread));
        }
    })?;
    assert!(fired, "leveled compaction ran");
    let (early, thread) = reloaded.borrow_mut().take().expect("reload started");
    assert!(!early, "reload_blocks ran during compaction");
    thread.join().expect("reload thread")?;
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// The commit that makes the head compactable wakes the compactor: the check
// runs after the commit widened the head range, not before.
#[test]
fn the_commit_that_makes_the_head_compactable_wakes_the_compactor() -> Result<()> {
    let (db, path) = open(
        "wake-after-apply",
        DbOptions {
            auto_compaction: true,
            ..options()
        },
    )?;
    // One commit from an empty head: before it, nothing was compactable.
    let mut app = db.appender();
    for t in (0..4 * HOUR).step_by(30 * MINUTE as usize) {
        app.append(None, &labels("a"), t, t as f64)?;
    }
    app.commit()?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while db.store()?.blocks().is_empty() {
        assert!(std::time::Instant::now() < deadline, "compactor not woken");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Dropping the last `Db` stops and joins the compaction thread, so it no
// longer holds the database, and its directory lock, after the drop. With
// 10 ms blocks and a head ten million blocks wide, the compactor is still
// busy when the database is dropped: it stops after the step in progress.
#[test]
fn dropping_the_database_joins_the_compactor() -> Result<()> {
    let (db, path) = open(
        "drop-joins",
        DbOptions {
            auto_compaction: true,
            min_block_duration_ms: 10,
            max_block_duration_ms: 10,
            replay: crate::ReplayOptions {
                chunk_range_ms: 10,
                ..Default::default()
            },
            ..options()
        },
    )?;
    let inner = Arc::downgrade(&db.inner);
    let mut app = db.appender();
    app.append(None, &labels("a"), 0, 0.0)?;
    app.append(None, &labels("a"), 100_000_000, 1.0)?;
    app.commit()?;
    // The commit woke the compactor; its first block shows it is running.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while db.store()?.blocks().is_empty() {
        assert!(std::time::Instant::now() < deadline, "compactor not woken");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let db = Arc::into_inner(db).expect("one handle");
    let dropping = std::time::Instant::now();
    drop(db);
    assert!(
        dropping.elapsed() < std::time::Duration::from_secs(10),
        "the drop waited for the whole compaction"
    );
    assert!(
        inner.upgrade().is_none(),
        "the compactor holds the database"
    );
    let reopened = Db::open_with_options(&path, options())?;
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// The periodic m-mapping of head chunks reads the series it needs from the
// per-series cache: it no longer publishes a head snapshot, with its
// postings index, under the lock.
#[test]
fn mmap_head_chunks_publishes_no_snapshot() -> Result<()> {
    let (db, path) = open(
        "mmap-no-snapshot",
        DbOptions {
            head_chunks_mmap_interval: None,
            ..options()
        },
    )?;
    // 300 samples a series: several chunks, the newest open.
    let mut app = db.appender();
    for t in (0..300 * MINUTE).step_by(MINUTE as usize) {
        for name in ["a", "b"] {
            app.append(None, &labels(name), t, t as f64)?;
        }
    }
    app.commit()?;
    assert!(db.mmap_head_chunks()? > 0);
    assert!(
        !db.inner.head.published(),
        "m-mapping built a head snapshot"
    );
    // The m-mapped chunks read back the same.
    let all = dump(&db.view()?, 0..300 * MINUTE)?;
    assert_eq!(all.len(), 2);
    assert!(all.iter().all(|(_, samples)| samples.len() == 300));
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Block directories on disk, loaded or not.
fn block_dirs(path: &std::path::Path) -> Result<usize> {
    let mut count = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() && entry.file_name().len() == 26 {
            count += 1;
        }
    }
    Ok(count)
}

// The same during out-of-order compaction: the database stops right after
// the first of two out-of-order blocks is written. The pass deletes that
// block, which was not loaded, and truncates nothing: the samples are still
// in the head, and come back from the WBL after a reopen.
#[test]
fn dropping_the_database_stops_out_of_order_compaction() -> Result<()> {
    let ooo = || DbOptions {
        min_block_duration_ms: 10,
        max_block_duration_ms: 10,
        out_of_order_time_window_ms: 2_000_000_000,
        replay: crate::ReplayOptions {
            chunk_range_ms: 10,
            ..Default::default()
        },
        ..options()
    };
    let (db, path) = open("drop-stops-ooo", ooo())?;
    let mut app = db.appender();
    app.append(None, &labels("a"), 1_000, 0.0)?;
    app.commit()?;
    // Out of order, in the windows [0, 10) and [500, 510).
    let mut app = db.appender();
    app.append(None, &labels("a"), 0, 1.0)?;
    app.append(None, &labels("a"), 500, 2.0)?;
    app.commit()?;
    // Makes the head block [1000, 1010) compactable.
    let mut app = db.appender();
    app.append(None, &labels("a"), 1_016, 3.0)?;
    app.commit()?;
    fn all(db: &Db) -> Result<Dump> {
        dump(&db.view()?, 0..2_000)
    }
    let before = all(&db)?;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].1.len(), 4);

    // Stop as dropping the last handle does, once the first out-of-order
    // block is on disk next to the head block.
    let inner = Arc::clone(&db.inner);
    let hook_path = path.clone();
    let on_disk = Rc::new(RefCell::new(None));
    let seen = Rc::clone(&on_disk);
    let stopped = compact_with(&db, "out-of-order block written", move || {
        *seen.borrow_mut() = Some(block_dirs(&hook_path).expect("block directories"));
        inner
            .compactor
            .stop
            .store(true, std::sync::atomic::Ordering::Release);
    })?;
    assert!(stopped, "no out-of-order block was written");
    assert_eq!(
        *on_disk.borrow(),
        Some(2),
        "head and first out-of-order block"
    );
    // The partial out-of-order block is gone; the head block stays.
    assert_eq!(block_dirs(&path)?, 1);
    assert_eq!(db.store()?.blocks().len(), 1);
    assert_eq!(all(&db)?, before);
    drop(db);

    let db = Db::open_with_options(&path, ooo())?;
    assert_eq!(db.store()?.blocks().len(), 1);
    assert_eq!(all(&db)?, before);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// A head wider than `i64::MAX` milliseconds: the compactability check the
// commit runs for the compactor must not overflow.
#[test]
fn a_commit_spanning_more_than_i64_max_does_not_overflow() -> Result<()> {
    let (db, path) = open("wide-head", options())?;
    for (name, t) in [
        ("old", -5_000_000_000_000_000_000),
        ("new", 5_000_000_000_000_000_000),
    ] {
        let mut app = db.appender();
        app.append(None, &labels(name), t, 1.0)?;
        app.commit()?;
    }
    assert!(db.view().is_ok());
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Pick `count` distinct `__name__` values hashing to either low stripes
// (`s < 256`, already visited at `"head truncate_memory mid phase 2"`) or
// high stripes (`s >= 256`, still unvisited at mid Phase 2).
fn names_in_stripe_half(db: &Db, prefix: &str, high_half: bool, count: usize) -> Vec<String> {
    let mut found = Vec::with_capacity(count);
    let mut i = 0usize;
    while found.len() < count {
        let candidate = format!("{prefix}_{i}");
        let s = db
            .inner
            .head
            .stripe_for_labels(&[("__name__", "m"), ("s", &candidate)]);
        if (s >= 256) == high_half {
            found.push(candidate);
        }
        i += 1;
    }
    found
}

fn label_key(name: &str) -> Vec<(String, String)> {
    vec![
        ("__name__".to_owned(), "m".to_owned()),
        ("s".to_owned(), name.to_owned()),
    ]
}

#[derive(Debug, PartialEq)]
enum SampleKindVal {
    Float(u64),
    Histogram { sum_bits: u64, count: u64 },
    FloatHistogram { sum_bits: u64, count_bits: u64 },
}

type TypedDump = Vec<(Vec<(String, String)>, Vec<(i64, SampleKindVal)>)>;

fn dump_typed(tsdb: &Tsdb, range: std::ops::Range<i64>) -> Result<TypedDump> {
    let querier = tsdb.querier(range)?;
    let mut out = Vec::new();
    for series in querier.select(&[crate::Matcher::regex("__name__", ".+")?])? {
        let series = series?;
        let key: Vec<(String, String)> = series
            .labels()
            .iter()
            .map(|l| (l.name.to_owned(), l.value.to_owned()))
            .collect();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let val = match sample.value {
                crate::SampleValue::Float(v) => SampleKindVal::Float(v.to_bits()),
                crate::SampleValue::Histogram(h) => SampleKindVal::Histogram {
                    sum_bits: h.sum.to_bits(),
                    count: h.count,
                },
                crate::SampleValue::FloatHistogram(h) => SampleKindVal::FloatHistogram {
                    sum_bits: h.sum.to_bits(),
                    count_bits: h.count.to_bits(),
                },
            };
            samples.push((sample.timestamp, val));
        }
        out.push((key, samples));
    }
    Ok(out)
}

// Hazard 1: a `Db::view()` created while unlocked `truncate_memory` Phase 2 is
// paused mid-sweep (stripes 0..256 truncated, stripes 256..512 NOT yet visited)
// MUST complete without waiting for Phase 2 and MUST observe exact block+head
// continuity (no duplicates, no missing samples, no doomed series in head),
// while preserving pre-GC, mid-GC, and post-commit MVCC isolation simultaneously!
#[test]
fn mid_gc_view_observes_exact_block_plus_head_continuity_without_blocking() -> Result<()> {
    let (db, path) = open("hazard1-mid-gc-view", options())?;
    let low = names_in_stripe_half(&db, "low", false, 4);
    let high = names_in_stripe_half(&db, "high", true, 4);
    let low_surv = &low[0];
    let low_doom = &low[1];
    let high_surv = &high[0];
    let high_doom = &high[1];
    let high_hist = &high[2];

    {
        let mut app = db.appender();
        // Samples in [0, 2h) -> will land in the first compacted block.
        for name in [low_surv, low_doom, high_surv, high_doom] {
            app.append(None, &labels(name), 10 * MINUTE, 1.0)?;
            app.append(None, &labels(name), 90 * MINUTE, 2.0)?;
        }
        app.append_histogram(
            None,
            &labels(high_hist),
            30 * MINUTE,
            crate::Histogram {
                count: 5,
                zero_count: 5,
                sum: 10.0,
                ..Default::default()
            },
        )?;
        // Samples >= 2h (and >= 3.5h to trigger head compaction for [0, 2h)).
        for name in [low_surv, high_surv] {
            app.append(None, &labels(name), 2 * HOUR + 10 * MINUTE, 3.0)?;
            app.append(None, &labels(name), 3 * HOUR + 30 * MINUTE, 4.0)?;
        }
        app.append_histogram(
            None,
            &labels(high_hist),
            2 * HOUR + 30 * MINUTE,
            crate::Histogram {
                count: 8,
                zero_count: 8,
                sum: 25.0,
                ..Default::default()
            },
        )?;
        app.commit()?;
    }

    let v_pre = db.view()?;
    let expected_pre = dump_typed(&v_pre, 0..5 * HOUR)?;

    // Pause `compact()` right in the middle of `truncate_memory` Phase 2!
    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let compact_db = Arc::clone(&db);
    let compactor = std::thread::spawn(move || -> Result<()> {
        let paused = std::sync::atomic::AtomicBool::new(false);
        crate::compact::CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "head truncate_memory mid phase 2"
                    && !paused.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }
            }));
        });
        let res = compact_db.compact();
        crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        res
    });

    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("compaction paused mid phase 2");

    // 1. Mid-GC view MUST NOT block on Phase 2!
    let v_mid = db.view()?;
    assert_eq!(
        dump_typed(&v_mid, 0..5 * HOUR)?,
        expected_pre,
        "mid-GC view must match block+head continuity with zero duplicates or gaps"
    );
    // Doomed unvisited series MUST NOT leak into the mid-GC head snapshot.
    assert!(
        crate::HeadIndexReader::new(&v_mid.head)
            .label_values("s")
            .into_iter()
            .all(|name| name != high_doom),
        "doomed series on unvisited stripe leaked into mid-GC head view"
    );

    // 2. Concurrent commits on BOTH visited (<256) and unvisited (>=256) stripes
    //    succeed while Phase 2 is STILL paused!
    {
        let mut app = db.appender();
        app.append(None, &labels(low_surv), 3 * HOUR + 40 * MINUTE, 5.0)?;
        app.append(None, &labels(high_surv), 3 * HOUR + 40 * MINUTE, 6.0)?;
        app.commit()?;
    }
    let v_mid_after_commit = db.view()?;

    // 3. Resume Phase 2 and let compaction complete.
    let _ = resume_tx.send(());
    compactor.join().expect("compactor thread")?;

    let v_post = db.view()?;
    // Pre-GC view and mid-GC view MUST remain completely isolated from the later commit!
    assert_eq!(dump_typed(&v_pre, 0..5 * HOUR)?, expected_pre);
    assert_eq!(dump_typed(&v_mid, 0..5 * HOUR)?, expected_pre);
    let expected_post = dump_typed(&v_post, 0..5 * HOUR)?;
    assert_eq!(
        dump_typed(&v_mid_after_commit, 0..5 * HOUR)?,
        expected_post,
        "mid-GC view after concurrent commit must match post-GC view"
    );
    drop(v_pre);
    drop(v_mid);
    drop(v_mid_after_commit);
    drop(v_post);
    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(
        dump_typed(&reopened, 0..5 * HOUR)?,
        expected_post,
        "reopened DB must match live post-GC view"
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Hazards 3 & 4: concurrent appends to doomed and surviving series on UNVISITED
// stripes during unlocked `truncate_memory` Phase 2 MUST:
// - eagerly evict doomed slots and allocate fresh references (no zombie resurrection),
//   on BOTH the gate-free fast path (cached ref hint) and by-labels path;
// - reject `append_exemplar` and `update_metadata` on doomed slots with `SeriesNotFound`;
// - preserve exact stale-marker typing (float vs histogram) and histogram counter-reset
//   headers matching WAL replay byte-for-byte!
#[test]
fn mid_gc_doomed_and_surviving_unvisited_appends_match_wal_replay() -> Result<()> {
    let mut opts = options();
    opts.out_of_order_time_window_ms = 4 * HOUR;
    opts.replay.max_exemplars = 100;
    let (db, path) = open("hazard34-doomed-typing", opts.clone())?;
    let high = names_in_stripe_half(&db, "unvisited", true, 7);
    let low = names_in_stripe_half(&db, "visited", false, 1);

    let doomed_ref_hint = &high[0];
    let doomed_by_labels = &high[1];
    let doomed_hist_to_stale = &high[2];
    let surviving_hist_ooo = &high[3];
    let surviving_hist_reset = &high[4];
    let doomed_for_ex_meta = &high[5];
    let anchor = &low[0];

    let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
    let hist = |count: u64, sum: f64| crate::Histogram {
        count,
        zero_count: count,
        sum,
        ..Default::default()
    };

    let (old_ref_hint, old_by_labels, old_hist_stale, old_ex_meta, anchor_ref) = {
        let mut app = db.appender();
        let r1 = app.append(None, &labels(doomed_ref_hint), 10 * MINUTE, 1.0)?;
        let r2 = app.append(None, &labels(doomed_by_labels), 10 * MINUTE, 2.0)?;
        let r3 = app.append_histogram(
            None,
            &labels(doomed_hist_to_stale),
            10 * MINUTE,
            hist(3, 6.0),
        )?;
        let r4 =
            app.append_histogram(None, &labels(surviving_hist_ooo), 10 * MINUTE, hist(4, 8.0))?;
        let r5 = app.append_histogram(
            None,
            &labels(surviving_hist_reset),
            10 * MINUTE,
            hist(10, 50.0),
        )?;
        let r6 = app.append(None, &labels(doomed_for_ex_meta), 10 * MINUTE, 6.0)?;
        // Surviving histogram samples >= 2h and anchor advancing head to 3h30m.
        app.append_histogram(
            Some(r5),
            &labels(surviving_hist_reset),
            2 * HOUR + 10 * MINUTE,
            hist(12, 60.0),
        )?;
        let ra = app.append(None, &labels(anchor), 10 * MINUTE, 0.0)?;
        app.append(Some(ra), &labels(anchor), 3 * HOUR + 30 * MINUTE, 1.0)?;
        app.commit()?;
        // Add an OOO sample to `surviving_hist_ooo` so it survives GC even
        // though its in-order histogram at 10m is truncated by Hazard 3!
        let mut ooo_app = db.appender();
        ooo_app.append(Some(r4), &labels(surviving_hist_ooo), 5 * MINUTE, 99.0)?;
        ooo_app.commit()?;
        (r1, r2, r3, r6, ra)
    };

    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let compact_db = Arc::clone(&db);
    let compactor = std::thread::spawn(move || -> Result<()> {
        let paused = std::sync::atomic::AtomicBool::new(false);
        crate::compact::CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "head truncate_memory mid phase 2"
                    && !paused.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }
            }));
        });
        let res = compact_db.compact();
        crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        res
    });

    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("compaction paused mid phase 2");

    // While Phase 2 is paused at stripe 256, exercise all Hazard 3 & 4 races
    // on UNVISITED stripes (>= 256):
    let (new_ref_hint, new_by_labels, new_hist_stale) = {
        let mut app = db.appender();
        // Prime `touched_head = true` on anchor so the next append with `Some(old_ref_hint)`
        // enters the gate-free fast path first!
        app.append(
            Some(anchor_ref),
            &labels(anchor),
            3 * HOUR + 35 * MINUTE,
            2.0,
        )?;
        let nr1 = app.append(
            Some(old_ref_hint),
            &labels(doomed_ref_hint),
            3 * HOUR + 40 * MINUTE,
            11.0,
        )?;
        let nr2 = app.append(
            None,
            &labels(doomed_by_labels),
            3 * HOUR + 40 * MINUTE,
            22.0,
        )?;
        // Float stale marker on a doomed histogram series -> MUST allocate fresh
        // ref and stay a FLOAT stale marker!
        let nr3 = app.append(
            Some(old_hist_stale),
            &labels(doomed_hist_to_stale),
            3 * HOUR + 40 * MINUTE,
            stale,
        )?;
        // Float stale marker on a surviving series whose in-order histogram `< 2h`
        // is truncated by Hazard 3 -> MUST stay a FLOAT stale marker!
        app.append(
            None,
            &labels(surviving_hist_ooo),
            3 * HOUR + 40 * MINUTE,
            stale,
        )?;
        // Histogram counter-reset after surviving histogram >= 2h -> MUST match replay!
        app.append_histogram(
            None,
            &labels(surviving_hist_reset),
            3 * HOUR + 40 * MINUTE,
            hist(2, 5.0),
        )?;

        // Doomed slot MUST NOT be resurrected by exemplar or metadata updates!
        let ex_err = app
            .append_exemplar(
                Some(old_ex_meta),
                &labels(doomed_for_ex_meta),
                crate::Exemplar {
                    labels: vec![("trace_id".into(), "abc".into())],
                    timestamp: 3 * HOUR + 40 * MINUTE,
                    value: 1.0,
                    has_timestamp: true,
                },
            )
            .expect_err("exemplar on doomed unvisited slot must fail");
        assert!(matches!(ex_err.kind(), crate::ErrorKind::SeriesNotFound));
        let md_err = app
            .update_metadata(
                Some(old_ex_meta),
                &labels(doomed_for_ex_meta),
                crate::Metadata {
                    metric_type: 1,
                    unit: String::new(),
                    help: "doomed".into(),
                },
            )
            .expect_err("metadata on doomed unvisited slot must fail");
        assert!(matches!(md_err.kind(), crate::ErrorKind::SeriesNotFound));

        app.commit()?;
        (nr1, nr2, nr3)
    };

    assert_ne!(
        new_ref_hint, old_ref_hint,
        "doomed fast-path ref hint must allocate fresh ref"
    );
    assert_ne!(
        new_by_labels, old_by_labels,
        "doomed by-labels must allocate fresh ref"
    );
    assert_ne!(
        new_hist_stale, old_hist_stale,
        "doomed histogram must allocate fresh ref"
    );

    let _ = resume_tx.send(());
    compactor.join().expect("compactor thread")?;

    let live = dump_typed(&db.view()?, 0..5 * HOUR)?;
    // Verify both stale markers were stored as FLOAT stale NaNs (not histograms).
    for name in [doomed_hist_to_stale, surviving_hist_ooo] {
        let key = label_key(name);
        let (_, samples) = live
            .iter()
            .find(|(k, _)| k == &key)
            .expect("series present");
        let last = samples.last().expect("stale sample");
        assert_eq!(
            *last,
            (
                3 * HOUR + 40 * MINUTE,
                SampleKindVal::Float(stale.to_bits())
            ),
            "{name} stale marker must be Float(STALE_NAN)"
        );
    }

    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(
        dump_typed(&reopened, 0..5 * HOUR)?,
        live,
        "reopened DB must match live head sample-for-sample and type-for-type"
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Hazard 6: a concurrent OOO commit writing a new `chunks_head` file on an
// ALREADY-VISITED stripe (`s < 256`) during unlocked `truncate_memory` Phase 2
// MUST NOT have its live `chunks_head` file unlinked by `truncate_chunk_files`!
#[test]
fn mid_gc_concurrent_ooo_commit_on_visited_stripe_preserves_live_chunks_head_file() -> Result<()> {
    let mut opts = options();
    opts.out_of_order_time_window_ms = 2 * HOUR;
    opts.head_chunks_mmap_interval = None;
    let (db, path) = open("hazard6-ooo-chunks-head", opts.clone())?;
    let low = names_in_stripe_half(&db, "low_ooo", false, 2);
    let visited_ooo = &low[0];
    let old_only = &low[1];

    {
        let mut app = db.appender();
        // Write > 150 samples in [0, 2h) so `mmap_head_chunks()` writes chunks_head
        // file 000001 that will become eligible for deletion after compaction!
        for i in 0..160i64 {
            app.append(None, &labels(old_only), i * 10_000, i as f64)?;
        }
        // Surviving anchor on the visited stripe so it stays live, advancing head past 3.5h.
        app.append(None, &labels(visited_ooo), 3 * HOUR + 30 * MINUTE, 1.0)?;
        app.commit()?;
    }
    assert!(
        db.mmap_head_chunks()? > 0,
        "expected chunks_head file 000001"
    );

    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let compact_db = Arc::clone(&db);
    let compactor = std::thread::spawn(move || -> Result<()> {
        let paused = std::sync::atomic::AtomicBool::new(false);
        crate::compact::CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "head truncate_memory mid phase 2"
                    && !paused.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }
            }));
        });
        // Run `compact_head` directly (without `compact_out_of_order` afterwards)
        // so the concurrent OOO `chunks_head` file remains referenced by the live
        // head when `truncate_chunk_files` runs at the end of `compact_head`!
        let mut state = compact_db.inner.compacting.lock().expect("compacting lock");
        let res = compact_db.compact_head(&mut state).map(|_| ());
        crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        res
    });

    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("compaction paused mid phase 2");

    // Stripe of `visited_ooo` (< 256) has ALREADY been visited by Phase 2!
    // Commit > 40 OOO samples so the OOO chunk cap (32) seals and writes a
    // DiskChunk into `chunks_head` during Phase 2!
    {
        let mut app = db.appender();
        for i in 0..45i64 {
            app.append(
                None,
                &labels(visited_ooo),
                2 * HOUR + 10 * MINUTE + i * 1_000,
                100.0 + i as f64,
            )?;
        }
        app.commit()?;
    }

    let _ = resume_tx.send(());
    compactor.join().expect("compactor thread")?;

    let live = dump_typed(&db.view()?, 0..5 * HOUR)?;
    let key = label_key(visited_ooo);
    let (_, samples) = live.iter().find(|(k, _)| k == &key).expect("ooo series");
    assert_eq!(
        samples.len(),
        46,
        "all 45 OOO + 1 in-order samples must survive"
    );

    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(
        dump_typed(&reopened, 0..5 * HOUR)?,
        live,
        "live chunks_head OOO file must survive truncate_chunk_files and reopen"
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Hazard 5 (`#17` & `#59`): concurrent in-order commit on an ALREADY-VISITED
// stripe during Phase 2 must fold into `actual_min` (so `head.time_range().start`
// is never raised above the concurrent sample), keep `wal_expiries` accurate,
// and never raise `gc_cutoff` above `mint` (`#59`)!
#[test]
fn mid_gc_actual_min_wal_expiries_and_gc_cutoff_under_concurrent_commit() -> Result<()> {
    let mut opts = options();
    opts.replay.max_exemplars = 100;
    let (db, path) = open("hazard5-actual-min-cutoff", opts)?;
    let low = names_in_stripe_half(&db, "low_h5", false, 3);
    let old_del = &low[0];
    let late_surv = &low[1];
    let concurrent_visited = &low[2];

    let old_ref = {
        let mut app = db.appender();
        let r_old = app.append(None, &labels(old_del), 10 * MINUTE, 1.0)?;
        // Surviving series starts far ahead at 5h (`actual_min` would be 5h
        // without the concurrent commit at 2h30m!).
        app.append(None, &labels(late_surv), 5 * HOUR, 2.0)?;
        app.append(None, &labels(late_surv), 5 * HOUR + 30 * MINUTE, 3.0)?;
        app.commit()?;
        r_old.get()
    };

    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let compact_db = Arc::clone(&db);
    let compactor = std::thread::spawn(move || -> Result<()> {
        let paused = std::sync::atomic::AtomicBool::new(false);
        crate::compact::CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "head truncate_memory mid phase 2"
                    && !paused.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }
            }));
        });
        let mut state = compact_db.inner.compacting.lock().expect("compacting lock");
        // Compact just the first [0, 2h) head range.
        let res = compact_db.compact_head(&mut state).map(|_| ());
        crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        res
    });

    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("compaction paused mid phase 2");

    // Commit BOTH `concurrent_visited` at 4h40m on an ALREADY-VISITED stripe
    // (< 256) AND `late_surv` at 6h30m. At Phase 3a, `appendable_min` rises to
    // 5h30m and `late_surv`'s first sample is 5h, so without `gc_concurrent_min`,
    // Phase 3a would raise `min_valid_time` to 5h (> 4h40m) and set `wal_expiries`
    // to 5h instead of 4h40m!
    {
        let mut app = db.appender();
        app.append(
            None,
            &labels(concurrent_visited),
            4 * HOUR + 40 * MINUTE,
            42.0,
        )?;
        app.append(None, &labels(late_surv), 6 * HOUR + 30 * MINUTE, 4.0)?;
        app.commit()?;
    }

    let _ = resume_tx.send(());
    compactor.join().expect("compactor thread")?;

    let (head_min, _) = db.inner.head.time_range().expect("time range");
    assert!(
        head_min <= 4 * HOUR + 40 * MINUTE,
        "head min {head_min} must not rise above concurrent mid-GC commit at 4h40m"
    );
    // `#17`: deleted ref stays in `wal_expiries` through `actual_min` (4h40m).
    assert!(
        db.inner
            .head
            .checkpoint_keep(4 * HOUR + 40 * MINUTE)
            .contains(&old_ref),
        "deleted ref must stay in checkpoint_keep through actual_min"
    );
    assert!(
        !db.inner
            .head
            .checkpoint_keep(4 * HOUR + 40 * MINUTE + 1)
            .contains(&old_ref),
        "deleted ref expiry must reflect concurrent actual_min (4h40m), not 5h"
    );
    // `#59`: `gc_cutoff` must NOT be raised past `mint = 2h` to `actual_min`.
    assert!(
        db.inner
            .head
            .current_gc_cutoff()
            .is_none_or(|cutoff| cutoff <= 2 * HOUR),
        "gc_cutoff must not rise above mint=2h"
    );

    let live = dump_typed(&db.view()?, 0..7 * HOUR)?;
    let key = label_key(concurrent_visited);
    let (_, samples) = live
        .iter()
        .find(|(k, _)| k == &key)
        .expect("concurrent series");
    assert_eq!(
        samples,
        &[(
            4 * HOUR + 40 * MINUTE,
            SampleKindVal::Float(42.0_f64.to_bits())
        )]
    );
    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(dump_typed(&reopened, 0..7 * HOUR)?, live);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Hazard 7 (`#140`): unlocked per-stripe `compact_stale_head` racing with
// concurrent appends (fast-path cached ref hint, by-labels, and replacement
// series for evicted labels) + concurrent `Db::view()` readers across many
// stripes MUST preserve pre-eviction MVCC views and match WAL replay byte-for-byte!
#[test]
fn concurrent_stale_eviction_across_stripes_matches_wal_replay() -> Result<()> {
    let (db, path) = open("hazard7-stale-race", options())?;
    let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
    let series_count = 64usize;
    let mut refs = Vec::with_capacity(series_count);
    let anchor_ref = {
        let mut app = db.appender();
        let anchor = app.append(None, &labels("anchor"), 1_000, 1.0)?;
        for i in 0..series_count {
            let name = format!("stale_{i:03}");
            let r = app.append(None, &labels(&name), 100, i as f64)?;
            app.append(Some(r), &labels(&name), 200, stale)?;
            refs.push((name, r));
        }
        app.commit()?;
        anchor
    };

    let pre_view = db.view()?;
    let expected_pre = dump_typed(&pre_view, 0..10_000)?;

    // Pause on the first stripe's WAL tombstone log so writer threads race
    // across BOTH already-evicted and not-yet-evicted stripes simultaneously!
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let refs_writer1: Vec<_> = refs.iter().step_by(2).cloned().collect();
    let refs_writer2: Vec<_> = refs.iter().skip(1).step_by(2).cloned().collect();

    let db1 = Arc::clone(&db);
    let db2 = Arc::clone(&db);
    let db_reader = Arc::clone(&db);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_reader = Arc::clone(&done);

    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let w1 = std::thread::spawn(move || -> Result<()> {
        let _ = started_rx.recv();
        let _ = ready_tx.send(());
        // Pre-touched fast-path appends using cached ref hints on even series!
        let mut app = db1.appender();
        app.append(Some(anchor_ref), &labels("anchor"), 1_500, 2.0)?;
        for (idx, (name, old_ref)) in refs_writer1.iter().enumerate() {
            app.append(
                Some(*old_ref),
                &labels(name),
                300 + idx as i64,
                100.0 + idx as f64,
            )?;
        }
        app.commit()
    });
    let w2 = std::thread::spawn(move || -> Result<()> {
        let _ = ready_rx.recv();
        // By-labels appends racing to create replacement series for odd series!
        for (idx, (name, _)) in refs_writer2.iter().enumerate() {
            let mut app = db2.appender();
            app.append(None, &labels(name), 400 + idx as i64, 200.0 + idx as f64)?;
            app.commit()?;
        }
        Ok(())
    });
    let reader = std::thread::spawn(move || -> Result<usize> {
        let mut views = 0usize;
        while !done_reader.load(std::sync::atomic::Ordering::Acquire) || views == 0 {
            let v = db_reader.view()?;
            let d = dump_typed(&v, 0..10_000)?;
            let anchor_key = label_key("anchor");
            let (_, anchor_samples) = d
                .iter()
                .find(|(k, _)| k == &anchor_key)
                .expect("anchor series present in mid-eviction view");
            assert!(
                matches!(anchor_samples.len(), 1 | 2),
                "unexpected anchor samples: {anchor_samples:?}"
            );
            assert_eq!(
                anchor_samples[0],
                (1_000, SampleKindVal::Float(1.0_f64.to_bits()))
            );
            for i in 0..series_count {
                let name = format!("stale_{i:03}");
                let key = label_key(&name);
                let (_, samples) = d
                    .iter()
                    .find(|(k, _)| k == &key)
                    .expect("stale series present via block or head in mid-eviction view");
                assert!(
                    matches!(samples.len(), 2 | 3),
                    "mid-eviction view saw unexpected sample count for {name}: {samples:?}"
                );
                assert_eq!(
                    samples[0],
                    (100, SampleKindVal::Float((i as f64).to_bits()))
                );
                assert_eq!(samples[1], (200, SampleKindVal::Float(stale.to_bits())));
                assert!(
                    samples.windows(2).all(|w| w[0].0 < w[1].0),
                    "timestamps not strictly increasing for {name}: {samples:?}"
                );
            }
            views += 1;
        }
        Ok(views)
    });

    let fired = std::sync::atomic::AtomicBool::new(false);
    crate::compact::CRASH_POINT.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move |point| {
            if point == "stale head WAL tombstones logged"
                && !fired.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                let _ = started_tx.send(());
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }));
    });
    let res = db.compact_stale_head();
    crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
    res?;

    w1.join().expect("writer 1")?;
    w2.join().expect("writer 2")?;
    done.store(true, std::sync::atomic::Ordering::Release);
    let views = reader.join().expect("reader")?;
    assert!(views >= 1, "reader must inspect at least one view");

    // Pre-eviction view must remain untouched!
    assert_eq!(dump_typed(&pre_view, 0..10_000)?, expected_pre);
    drop(pre_view);

    let live = dump_typed(&db.view()?, 0..10_000)?;
    // Every single series must have its original 2 samples + its concurrent sample!
    for (name, _) in &refs {
        let key = label_key(name);
        let (_, samples) = live
            .iter()
            .find(|(k, _)| k == &key)
            .expect("series present");
        assert_eq!(
            samples.len(),
            3,
            "series {name} lost a sample during concurrent stale eviction: {samples:?}"
        );
    }

    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(
        dump_typed(&reopened, 0..10_000)?,
        live,
        "WAL replay after concurrent per-stripe stale eviction must match live head"
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Unlocked per-stripe `truncate_out_of_order` racing with concurrent OOO
// commits, OOO-only series deletion, and `Db::view()` readers preserves
// `ooo_time_range`, `chunks_head`, mid-GC view consistency, and live==reopen parity.
#[test]
fn concurrent_ooo_compaction_and_ooo_commits_preserve_range_and_reopen() -> Result<()> {
    let mut opts = options();
    opts.out_of_order_time_window_ms = 4 * HOUR;
    let (db, path) = open("hazard-ooo-gc-race", opts)?;

    {
        let mut app = db.appender();
        for i in 0..32usize {
            let name = format!("ooo_{i:02}");
            app.append(None, &labels(&name), 10 * MINUTE, 0.5)?;
            app.append(None, &labels(&name), 3 * HOUR + 30 * MINUTE, 1.0)?;
        }
        // These 16 series will have their [0, 2h) in-order chunk truncated by
        // `compact_head` and survive ONLY via their OOO sample at 5m, so
        // `compact_out_of_order` deletes them in Pass 2!
        for i in 0..16usize {
            let name = format!("ooo_only_{i:02}");
            app.append(None, &labels(&name), 10 * MINUTE, 3.0)?;
        }
        app.commit()?;
        let mut app = db.appender();
        for i in 0..32usize {
            let name = format!("ooo_{i:02}");
            app.append(None, &labels(&name), 2 * HOUR + 10 * MINUTE, 2.0)?;
        }
        for i in 0..16usize {
            let name = format!("ooo_only_{i:02}");
            app.append(None, &labels(&name), 5 * MINUTE, 4.0)?;
        }
        app.commit()?;
    }

    // Compact [0, 2h) in-order head first so `ooo_only_*` become OOO-only in head.
    {
        let mut state = db.inner.compacting.lock().expect("compacting lock");
        db.compact_head(&mut state)?;
    }
    // Populate `view.visible_positions` with `ooo_only_*` before OOO GC deletes them.
    drop(db.view()?);

    let db_writer = Arc::clone(&db);
    let db_reader = Arc::clone(&db);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_r = Arc::clone(&done);
    let writer = std::thread::spawn(move || -> Result<()> {
        for round in 0..10i64 {
            let mut app = db_writer.appender();
            for i in 0..16usize {
                let name = format!("ooo_{i:02}");
                app.append(
                    None,
                    &labels(&name),
                    2 * HOUR + 20 * MINUTE + round * 1_000,
                    10.0 + round as f64,
                )?;
            }
            app.commit()?;
        }
        Ok(())
    });
    let reader = std::thread::spawn(move || -> Result<usize> {
        let mut views = 0usize;
        while !done_r.load(std::sync::atomic::Ordering::Acquire) || views == 0 {
            let v = db_reader.view()?;
            let d = dump_typed(&v, 0..5 * HOUR)?;
            for i in 0..32usize {
                let name = format!("ooo_{i:02}");
                let key = label_key(&name);
                let (_, samples) = d
                    .iter()
                    .find(|(k, _)| k == &key)
                    .expect("ooo series present in mid-OOO-GC view");
                assert!(
                    samples.len() >= 3,
                    "missing baseline samples for {name}: {samples:?}"
                );
                assert!(
                    samples.windows(2).all(|w| w[0].0 < w[1].0),
                    "timestamps not strictly increasing for {name}: {samples:?}"
                );
            }
            for i in 0..16usize {
                let name = format!("ooo_only_{i:02}");
                let key = label_key(&name);
                let (_, samples) = d
                    .iter()
                    .find(|(k, _)| k == &key)
                    .expect("ooo_only series present in mid-OOO-GC view");
                assert_eq!(
                    samples,
                    &[
                        (5 * MINUTE, SampleKindVal::Float(4.0_f64.to_bits())),
                        (10 * MINUTE, SampleKindVal::Float(3.0_f64.to_bits())),
                    ],
                    "ooo_only series {name} corrupted in mid-OOO-GC view"
                );
            }
            views += 1;
        }
        Ok(views)
    });

    db.compact_out_of_order()?;
    writer.join().expect("ooo writer")?;
    done.store(true, std::sync::atomic::Ordering::Release);
    let views = reader.join().expect("ooo reader")?;
    assert!(views >= 1, "reader must inspect at least one view");

    let post_view = db.view()?;
    let head_values = crate::HeadIndexReader::new(&post_view.head).label_values("s");
    for i in 0..16usize {
        let deleted = format!("ooo_only_{i:02}");
        assert!(
            !head_values.iter().any(|v| v == &deleted),
            "deleted OOO-only series {deleted} still in head after OOO compaction"
        );
    }
    let live = dump_typed(&post_view, 0..5 * HOUR)?;
    drop(post_view);
    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(dump_typed(&reopened, 0..5 * HOUR)?, live);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Regression test (review P1): a `Db::view()` taken while unlocked
// `truncate_out_of_order` is paused right after Pass 2 deleted an OOO-only
// series (before Phase 3a runs) MUST NOT reuse stale `view.visible_positions`
// pointing at the deleted (or reused!) slot.
#[test]
fn mid_ooo_gc_view_after_pass_2_deletion_does_not_reuse_stale_visible_positions() -> Result<()> {
    let mut opts = options();
    opts.out_of_order_time_window_ms = 4 * HOUR;
    let (db, path) = open("p1-ooo-pass2-visible-positions", opts)?;

    let ooo_only = "ooo_deleted_slot";
    let ooo_stripe = db
        .inner
        .head
        .stripe_for_labels(&[("__name__", "m"), ("s", ooo_only)]);
    // Find a distinct series name hashing to the EXACT SAME stripe so creating
    // it while Pass 2 is paused reuses the freed slot!
    let mut slot_reuser = String::new();
    for i in 0..10_000usize {
        let candidate = format!("reuser_{i}");
        if db
            .inner
            .head
            .stripe_for_labels(&[("__name__", "m"), ("s", &candidate)])
            == ooo_stripe
        {
            slot_reuser = candidate;
            break;
        }
    }
    assert!(!slot_reuser.is_empty(), "found same-stripe reuser name");

    {
        let mut app = db.appender();
        app.append(None, &labels("anchor"), 10 * MINUTE, 1.0)?;
        app.append(None, &labels("anchor"), 3 * HOUR + 30 * MINUTE, 2.0)?;
        app.append(None, &labels(ooo_only), 10 * MINUTE, 10.0)?;
        app.commit()?;
        let mut app = db.appender();
        app.append(None, &labels(ooo_only), 5 * MINUTE, 20.0)?;
        app.commit()?;
    }

    // Compact in-order [0, 2h) first so `ooo_only` survives solely via its OOO
    // sample at 5m.
    {
        let mut state = db.inner.compacting.lock().expect("compacting lock");
        db.compact_head(&mut state)?;
    }

    // Take a view BEFORE OOO compaction so `view.visible_positions` caches
    // `ooo_only`'s `(ooo_stripe, local)`!
    let v_pre = db.view()?;
    assert!(
        crate::HeadIndexReader::new(&v_pre.head)
            .label_values("s")
            .contains(&ooo_only),
        "ooo_only must be in head before OOO compaction"
    );
    let expected_pre = dump_typed(&v_pre, 0..5 * HOUR)?;
    drop(v_pre);

    // Pause `compact_out_of_order` right after Pass 2 deleted `ooo_only`,
    // BEFORE Phase 3a runs.
    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let compact_db = Arc::clone(&db);
    let compactor = std::thread::spawn(move || -> Result<()> {
        let paused = std::sync::atomic::AtomicBool::new(false);
        crate::compact::CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "head truncate_out_of_order after pass 2"
                    && !paused.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }
            }));
        });
        let res = compact_db.compact_out_of_order().map(|_| ());
        crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        res
    });

    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("OOO compaction paused after pass 2");

    // 1. Mid-OOO-GC view right after Pass 2 deletion MUST NOT fail with
    //    `InvalidData("a view's series is not published")` and MUST read
    //    `ooo_only` cleanly from the published OOO block (not head).
    let v_mid_1 = db.view()?;
    assert!(
        !crate::HeadIndexReader::new(&v_mid_1.head)
            .label_values("s")
            .contains(&ooo_only),
        "deleted OOO-only series must not appear in mid-OOO-GC head view"
    );
    assert_eq!(
        dump_typed(&v_mid_1, 0..5 * HOUR)?,
        expected_pre,
        "mid-OOO-GC view after pass 2 must match block+head continuity"
    );

    // 2. Create `slot_reuser` on the SAME stripe (reusing `ooo_only`'s freed
    //    slot) while Phase 3a is STILL paused, then take another view!
    {
        let mut app = db.appender();
        app.append(None, &labels(&slot_reuser), 3 * HOUR + 40 * MINUTE, 99.0)?;
        app.commit()?;
    }
    let v_mid_2 = db.view()?;
    let mid_2_dump = dump_typed(&v_mid_2, 0..5 * HOUR)?;
    let reuser_key = label_key(&slot_reuser);
    let (_, reuser_samples) = mid_2_dump
        .iter()
        .find(|(k, _)| k == &reuser_key)
        .expect("slot_reuser present in second mid-OOO-GC view");
    assert_eq!(
        reuser_samples,
        &[(
            3 * HOUR + 40 * MINUTE,
            SampleKindVal::Float(99.0_f64.to_bits())
        )]
    );
    let ooo_key = label_key(ooo_only);
    let (_, ooo_samples) = mid_2_dump
        .iter()
        .find(|(k, _)| k == &ooo_key)
        .expect("ooo_only still readable from published block");
    assert_eq!(
        ooo_samples,
        &[
            (5 * MINUTE, SampleKindVal::Float(20.0_f64.to_bits())),
            (10 * MINUTE, SampleKindVal::Float(10.0_f64.to_bits())),
        ]
    );

    let _ = resume_tx.send(());
    compactor.join().expect("compactor thread")?;

    let post_dump = dump_typed(&db.view()?, 0..5 * HOUR)?;
    assert_eq!(mid_2_dump, post_dump);
    assert_eq!(dump_typed(&v_mid_1, 0..5 * HOUR)?, expected_pre);
    drop(v_mid_1);
    drop(v_mid_2);
    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(dump_typed(&reopened, 0..5 * HOUR)?, post_dump);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Regression test (review P2): when a mid-GC view `v1` scans an unvisited
// stripe where series `X` had only `< mint` samples (`v1` excludes `X` from
// `v1.head`), `v1` MUST NOT install `view.visible_positions` while GC is in
// progress. When an already-open appender then commits a `>= mint` sample to
// `X` (still before Phase 2 visits `X`'s stripe), a second mid-GC view `v2`
// MUST observe the newly committed sample instead of reusing `v1`'s cache!
#[test]
fn mid_gc_view_after_pending_appender_commit_on_unvisited_stripe_sees_new_sample() -> Result<()> {
    let (db, path) = open("p2-mid-gc-visible-cache", options())?;
    let low = names_in_stripe_half(&db, "p2_low", false, 1);
    let high = names_in_stripe_half(&db, "p2_high", true, 1);
    let anchor = &low[0];
    let target = &high[0];

    {
        let mut app = db.appender();
        app.append(None, &labels(anchor), 10 * MINUTE, 1.0)?;
        app.append(None, &labels(anchor), 3 * HOUR + 30 * MINUTE, 2.0)?;
        app.append(None, &labels(target), 10 * MINUTE, 5.0)?;
        app.commit()?;
    }

    // Take a pre-GC view so `stripe.visible[target]` is `true` before GC starts!
    drop(db.view()?);

    // Open an appender and resolve `target`'s existing slot BEFORE compaction
    // starts, without committing yet.
    let mut pending = db.appender();
    pending.append(None, &labels(target), 3 * HOUR + 35 * MINUTE, 7.0)?;

    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let compact_db = Arc::clone(&db);
    let compactor = std::thread::spawn(move || -> Result<()> {
        let paused = std::sync::atomic::AtomicBool::new(false);
        crate::compact::CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "head truncate_memory mid phase 2"
                    && !paused.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }
            }));
        });
        let res = compact_db.compact();
        crate::compact::CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        res
    });

    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("compaction paused mid phase 2");

    // 1. Mid-GC view `v1` BEFORE `pending.commit()` sees only `(10m, 5.0)` from
    //    the compacted block, and `target` is NOT in `v1.head`.
    let v1 = db.view()?;
    let target_key = label_key(target);
    assert!(
        !crate::HeadIndexReader::new(&v1.head)
            .label_values("s")
            .iter()
            .any(|v| v == target),
        "target should not appear in v1.head before pending commit"
    );
    let v1_dump = dump_typed(&v1, 0..5 * HOUR)?;
    let (_, v1_samples) = v1_dump
        .iter()
        .find(|(k, _)| k == &target_key)
        .expect("target in v1");
    assert_eq!(
        v1_samples,
        &[(10 * MINUTE, SampleKindVal::Float(5.0_f64.to_bits()))]
    );

    // 2. Commit `pending` on the UNVISITED stripe while Phase 2 is STILL paused!
    pending.commit()?;

    // 3. Second mid-GC view `v2` (Phase 2 STILL paused!) MUST see `(3h35m, 7.0)`!
    let v2 = db.view()?;
    let v2_dump = dump_typed(&v2, 0..5 * HOUR)?;
    let (_, v2_samples) = v2_dump
        .iter()
        .find(|(k, _)| k == &target_key)
        .expect("target in v2");
    assert_eq!(
        v2_samples,
        &[
            (10 * MINUTE, SampleKindVal::Float(5.0_f64.to_bits())),
            (
                3 * HOUR + 35 * MINUTE,
                SampleKindVal::Float(7.0_f64.to_bits())
            ),
        ],
        "v2 missed committed sample on unvisited stripe due to stale mid-GC visible_positions"
    );

    // 4. Resume Phase 2 and verify post-GC view, MVCC isolation of `v1`, and reopen.
    let _ = resume_tx.send(());
    compactor.join().expect("compactor thread")?;

    let post_dump = dump_typed(&db.view()?, 0..5 * HOUR)?;
    assert_eq!(v2_dump, post_dump);
    assert_eq!(dump_typed(&v1, 0..5 * HOUR)?, v1_dump);
    drop(v1);
    drop(v2);
    Arc::into_inner(db).expect("sole db handle").close()?;
    let reopened = Tsdb::open(&path)?;
    assert_eq!(dump_typed(&reopened, 0..5 * HOUR)?, post_dump);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
