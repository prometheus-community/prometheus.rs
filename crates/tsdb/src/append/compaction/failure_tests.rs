//! A compaction that fails after writing blocks deletes the blocks it did
//! not load, like Go's `compactHead`, `compactOOOHead` and `compactBlocks`.
//! Left on disk, the next open would load them next to the WAL or WBL
//! samples they hold, or let them replace their parents.

use crate::compact::FAIL_POINT;
use crate::{Db, DbOptions, Result, SampleValue, Tsdb};
use std::path::{Path, PathBuf};

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

fn temp(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "tsdb-rs-compaction-failure-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    path
}

type Dump = Vec<(String, Vec<(i64, u64)>)>;

fn dump(db: &Tsdb) -> Result<Dump> {
    let query = db.querier(i64::MIN..i64::MAX)?;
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

fn scrape(db: &Db, name: &str, from: i64, to: i64, step: i64) -> Result<()> {
    let mut app = db.appender();
    let mut t = from;
    while t < to {
        app.append(None, &[("__name__", name)], t, t as f64)?;
        t += step;
    }
    app.commit()
}

// Directories named like ULIDs.
fn block_dirs(root: &Path) -> usize {
    std::fs::read_dir(root)
        .unwrap()
        .filter(|entry| {
            let entry = entry.as_ref().unwrap();
            let name = entry.file_name();
            let name = name.to_str().unwrap_or("");
            name.len() == 26
                && name.bytes().all(|b| b.is_ascii_alphanumeric())
                && entry.file_type().unwrap().is_dir()
        })
        .count()
}

// Run `run` with the `count`th fail point named `step` failing.
fn failing<T>(step: &'static str, count: usize, run: impl FnOnce() -> T) -> T {
    let mut seen = 0;
    FAIL_POINT.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |name: &str| {
            if name != step {
                return false;
            }
            seen += 1;
            seen == count
        }))
    });
    let result = run();
    FAIL_POINT.with(|hook| *hook.borrow_mut() = None);
    result
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..Default::default()
    }
}

#[test]
fn a_head_block_that_fails_to_open_is_deleted() -> Result<()> {
    let path = temp("head");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, "m", 0, 4 * HOUR, MINUTE)?;
    let expected = dump(&db.view()?)?;
    failing("open head block", 1, || db.compact()).unwrap_err();
    assert_eq!(block_dirs(&path), 0);
    assert!(db.store()?.blocks().is_empty());
    assert_eq!(dump(&db.view()?)?, expected);
    // The head was not truncated: a retry writes the block again.
    db.compact()?;
    assert_eq!(block_dirs(&path), 1);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn out_of_order_blocks_are_deleted_when_a_later_one_fails() -> Result<()> {
    let path = temp("ooo");
    let options = DbOptions {
        out_of_order_time_window_ms: 6 * HOUR,
        ..options()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    scrape(&db, "m", 0, 7 * HOUR, MINUTE)?;
    // Out-of-order samples in two block ranges, 2h to 4h and 4h to 6h.
    scrape(&db, "late", 2 * HOUR + 30_000, 6 * HOUR, 10 * MINUTE)?;
    let expected = dump(&db.view()?)?;
    failing("write out-of-order block", 2, || db.compact()).unwrap_err();
    // The two head blocks, not the first out-of-order one.
    assert_eq!(db.store()?.blocks().len(), 2);
    assert_eq!(block_dirs(&path), 2);
    assert_eq!(dump(&db.view()?)?, expected);
    drop(db);
    // The WBL still holds the out-of-order samples; no block holds them.
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(block_dirs(&path), 2);
    assert!(
        db.store()?
            .blocks()
            .iter()
            .all(|block| !block.meta().compaction.from_out_of_order())
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn a_leveled_block_that_fails_to_open_is_deleted() -> Result<()> {
    let path = temp("leveled");
    let options = DbOptions {
        max_block_duration_ms: 6 * HOUR,
        ..options()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    // Three head blocks: the planner leaves the newest alone.
    scrape(&db, "m", 0, 9 * HOUR, 30 * MINUTE)?;
    db.compact()?;
    assert_eq!(block_dirs(&path), 3);
    // A fourth makes 0h to 6h due.
    scrape(&db, "m", 9 * HOUR, 11 * HOUR, 30 * MINUTE)?;
    let expected = dump(&db.view()?)?;
    failing("open leveled block", 1, || db.compact()).unwrap_err();
    assert_eq!(db.store()?.blocks().len(), 4);
    assert_eq!(block_dirs(&path), 4);
    assert_eq!(dump(&db.view()?)?, expected);
    drop(db);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(block_dirs(&path), 4);
    assert_eq!(dump(&db.view()?)?, expected);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Go's `compactOOOHead` advances `minOOOMmapRef` from `LastMmapRef` even when
// no active OOO chunk is cut during the compaction (`db.go:1712-1728`).
#[test]
fn out_of_order_compaction_advances_min_reference_from_last_mmapped_chunk() -> Result<()> {
    let path = temp("ooo-last-ref");
    let opts = DbOptions {
        out_of_order_time_window_ms: 4 * HOUR,
        head_chunks_mmap_interval: None,
        replay: crate::ReplayOptions {
            out_of_order_cap_max: 2,
            ..options().replay
        },
        ..options()
    };
    let db = Db::open_with_options(&path, opts)?;
    scrape(&db, "m", 0, 4 * HOUR, 10 * MINUTE)?;
    // Three OOO samples with cap 2: the first two m-map into chunks_head/000001
    // (setting `last_out_of_order_reference`), and the third stays active.
    let mut app = db.appender();
    for i in 1..=3 {
        app.append(
            None,
            &[("__name__", "m")],
            2 * HOUR + i * 10_000,
            -(i as f64),
        )?;
    }
    app.commit()?;
    assert!(path.join("chunks_head/000001").exists());
    // First compaction cuts the active OOO chunk into chunks_head/000002 (after
    // head compaction sets `cut_pending`), then fails before advancing
    // `min_out_of_order_reference`.
    failing("write out-of-order block", 1, || db.compact()).unwrap_err();
    assert!(path.join("chunks_head/000001").exists());
    assert!(path.join("chunks_head/000002").exists());
    {
        let wbl = db.inner.wbl_lock()?;
        assert_eq!(wbl.min_out_of_order_reference, 0);
        assert!(wbl.last_out_of_order_reference.is_some());
    }
    // Second compaction has no active OOO chunk to cut and no chunks loaded at
    // open, so `last_out_of_order_reference` is the only source advancing
    // `min_out_of_order_reference` and letting chunks_head/000001 be truncated.
    scrape(&db, "m", 4 * HOUR, 6 * HOUR, 10 * MINUTE)?;
    let expected = dump(&db.view()?)?;
    db.compact()?;
    assert!(db.inner.wbl_lock()?.min_out_of_order_reference > 0);
    assert!(
        !path.join("chunks_head/000001").exists(),
        "chunks_head/000001 stayed pinned"
    );
    assert_eq!(dump(&db.view()?)?, expected);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
