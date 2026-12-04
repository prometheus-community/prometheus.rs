//! Size retention in reloads over block directories whose names and metadata
//! ULIDs differ or repeat, as `Store` discovery allows.

use crate::{Db, DbOptions, Result};
use std::path::{Path, PathBuf};

const HOUR: i64 = 3_600_000;

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tsdb-rs-retention-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..Default::default()
    }
}

fn scrape(db: &Db, from: i64, to: i64) -> Result<()> {
    let mut t = from;
    while t < to {
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], t, t as f64)?;
        app.commit()?;
        t += 60_000;
    }
    Ok(())
}

fn head_size(root: &Path) -> u64 {
    ["wal", "wbl", "chunks_head"]
        .iter()
        .map(|name| crate::wal_dir::dir_size(&root.join(name)).unwrap_or(0))
        .sum()
}

// Block directories of a closed data directory, by name.
fn block_dirs(root: &Path) -> Vec<String> {
    let mut dirs: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().join("meta.json").exists())
        .map(|entry| entry.file_name().into_string().unwrap())
        .collect();
    dirs.sort();
    dirs
}

// Give the block in `dir` the metadata ULID `ulid`.
fn set_meta_ulid(dir: &Path, ulid: &str) {
    let path = dir.join("meta.json");
    let meta = std::fs::read_to_string(&path).unwrap();
    let (old, _) = crate::Block::read_meta(dir).unwrap();
    std::fs::write(&path, meta.replace(&old.ulid, ulid)).unwrap();
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

// Two 2h blocks, [0h, 2h) and [2h, 4h), with the head at 4h to 6h, renamed
// to fixed directory names so that their order does not depend on generated
// ULIDs. Returns the names, oldest first.
fn two_blocks(root: &Path) -> Result<Vec<String>> {
    let db = Db::open_with_options(root, options())?;
    scrape(&db, 0, 6 * HOUR)?;
    db.compact()?;
    let paths: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    drop(db);
    assert_eq!(paths.len(), 2);
    let mut names = Vec::new();
    for (i, path) in paths.iter().enumerate() {
        let name = format!("{:026}", i + 1);
        std::fs::rename(path, root.join(&name))?;
        names.push(name);
    }
    assert_eq!(block_dirs(root), names);
    Ok(names)
}

fn size(root: &Path, name: &str) -> u64 {
    crate::Block::open(root.join(name)).unwrap().size()
}

// Reopen with a limit the blocks fit at open, then grow the WAL by a few
// bytes and reload: the oldest position no longer fits.
fn reload_after_growth(root: &Path, max_bytes: u64, slack: u64) -> Result<()> {
    let before = head_size(root);
    let db = Db::open_with_options(
        root,
        DbOptions {
            max_bytes: i64::try_from(max_bytes).unwrap(),
            ..options()
        },
    )?;
    scrape(&db, 6 * HOUR, 6 * HOUR + 60_000)?;
    let grown = head_size(root);
    assert!(
        grown > before && grown - before <= slack,
        "WAL growth {} not in (0, {slack}]",
        grown.saturating_sub(before)
    );
    db.reload_blocks()?;
    Ok(())
}

// Rust deletes expired blocks by position in the retention order. Go's
// `BeyondSizeRetention` returns a map keyed by metadata ULID, so Go unloads
// both blocks; keeping a directory that shares the expired block's metadata
// ULID but holds another time range is Rust behavior.
#[test]
fn size_retention_keeps_a_directory_sharing_an_expired_ulid() -> Result<()> {
    let root = dir("shared-ulid");
    let dirs = two_blocks(&root)?;
    let (older, newer) = (&dirs[0], &dirs[1]);
    let (older_meta, _) = crate::Block::read_meta(&root.join(older))?;
    set_meta_ulid(&root.join(newer), &older_meta.ulid);
    let (older_size, newer_size) = (size(&root, older), size(&root, newer));
    // Both fit at open; after the growth only the newer block does.
    let max_bytes = head_size(&root) + older_size + newer_size;
    reload_after_growth(&root, max_bytes, older_size)?;
    assert_eq!(block_dirs(&root), std::slice::from_ref(newer));
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

// Go orders tied blocks by directory name, not metadata ULID: with equal
// maximum times and room for one, the first directory stays.
#[test]
fn size_retention_orders_ties_by_directory_name() -> Result<()> {
    let root = dir("tie-order");
    let dirs = two_blocks(&root)?;
    // Keep only [2h, 4h) and a copy of it, so both tie on maximum time. The
    // first directory gets the larger metadata ULID.
    std::fs::remove_dir_all(root.join(&dirs[0]))?;
    let first = dirs[0].clone();
    let second = dirs[1].clone();
    std::fs::rename(root.join(&second), root.join(&first))?;
    copy_dir(&root.join(&first), &root.join(&second));
    set_meta_ulid(&root.join(&first), "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");
    set_meta_ulid(&root.join(&second), "00000000000000000000000003");
    let block = size(&root, &first);
    // Both fit at open; after the growth only one does.
    let max_bytes = head_size(&root) + 2 * block;
    reload_after_growth(&root, max_bytes, block)?;
    assert_eq!(block_dirs(&root), [first]);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

fn dir_size(root: &Path, name: &str) -> u64 {
    crate::wal_dir::dir_size(&root.join(name)).unwrap_or(0)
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

// Go's Head.Size() includes the WBL (`head.go:3463-3473`, `db.go:2345-2347`).
#[test]
fn size_retention_counts_wbl_in_head_size() -> Result<()> {
    let root = dir("wbl-size");
    let opts = DbOptions {
        out_of_order_time_window_ms: 4 * HOUR,
        head_chunks_mmap_interval: None,
        ..options()
    };
    let (older, newer) = {
        let db = Db::open_with_options(&root, opts.clone())?;
        scrape(&db, 0, 6 * HOUR)?;
        db.compact()?;
        let dirs: Vec<String> = db
            .store()?
            .blocks()
            .iter()
            .map(|b| b.path().file_name().unwrap().to_str().unwrap().to_owned())
            .collect();
        assert_eq!(dirs.len(), 2);
        // Out-of-order samples below out_of_order_cap_max populate the WBL
        // without writing to chunks_head.
        let mut app = db.appender();
        for i in 1..=5 {
            app.append(None, &[("__name__", "m")], 4 * HOUR + i * 30_000, -1.0)?;
        }
        app.commit()?;
        drop(db);
        (dirs[0].clone(), dirs[1].clone())
    };
    let (older_size, newer_size) = (size(&root, &older), size(&root, &newer));
    assert!(dir_size(&root, "wbl") > 0);
    let max_bytes = head_size(&root) + older_size + newer_size;
    let db = Db::open_with_options(
        &root,
        DbOptions {
            max_bytes: i64::try_from(max_bytes).unwrap(),
            ..opts
        },
    )?;
    assert_eq!(db.store()?.blocks().len(), 2);
    scrape(&db, 6 * HOUR, 6 * HOUR + 60_000)?;
    let wal = dir_size(&root, "wal");
    let wbl = dir_size(&root, "wbl");
    let chunks_head = dir_size(&root, "chunks_head");
    assert!(older_size + newer_size + wal + chunks_head <= max_bytes);
    assert!(older_size + newer_size + wal + chunks_head + wbl > max_bytes);
    assert!(newer_size + wal + chunks_head + wbl <= max_bytes);
    db.reload_blocks()?;
    assert_eq!(db.store()?.blocks().len(), 1);
    drop(db);
    assert_eq!(block_dirs(&root), [newer]);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

// Go's Head.Size() includes chunks_head (`head.go:3463-3473`, `db.go:2345-2347`).
#[test]
fn size_retention_counts_chunks_head_in_head_size() -> Result<()> {
    let root = dir("chunks-head-size");
    let opts = DbOptions {
        head_chunks_mmap_interval: None,
        ..options()
    };
    let (older, newer) = {
        let db = Db::open_with_options(&root, opts.clone())?;
        scrape(&db, 0, 6 * HOUR)?;
        db.compact()?;
        let dirs: Vec<String> = db
            .store()?
            .blocks()
            .iter()
            .map(|b| b.path().file_name().unwrap().to_str().unwrap().to_owned())
            .collect();
        assert_eq!(dirs.len(), 2);
        // Push the head series past 120 samples so mmap_head_chunks writes a
        // completed chunk into chunks_head while keeping the head uncompactable.
        scrape(&db, 6 * HOUR, 6 * HOUR + 30 * 60_000)?;
        assert!(db.mmap_head_chunks()? > 0);
        drop(db);
        (dirs[0].clone(), dirs[1].clone())
    };
    let (older_size, newer_size) = (size(&root, &older), size(&root, &newer));
    assert!(dir_size(&root, "chunks_head") > 0);
    let max_bytes = head_size(&root) + older_size + newer_size;
    let db = Db::open_with_options(
        &root,
        DbOptions {
            max_bytes: i64::try_from(max_bytes).unwrap(),
            ..opts
        },
    )?;
    assert_eq!(db.store()?.blocks().len(), 2);
    scrape(&db, 6 * HOUR + 30 * 60_000, 6 * HOUR + 31 * 60_000)?;
    let wal = dir_size(&root, "wal");
    let wbl = dir_size(&root, "wbl");
    let chunks_head = dir_size(&root, "chunks_head");
    assert!(older_size + newer_size + wal + wbl <= max_bytes);
    assert!(older_size + newer_size + wal + wbl + chunks_head > max_bytes);
    assert!(newer_size + wal + wbl + chunks_head <= max_bytes);
    db.reload_blocks()?;
    assert_eq!(db.store()?.blocks().len(), 1);
    drop(db);
    assert_eq!(block_dirs(&root), [newer]);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

// Go's `compactBlocks` calls `reloadBlocks` after each leveled compaction,
// applying retention immediately (`db.go:2071`).
#[test]
fn leveled_compaction_applies_size_retention() -> Result<()> {
    let root = dir("leveled-retention");
    {
        // Build a large level-2 block [0, 6h) and a small level-1 block [6h, 8h).
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_block_duration_ms: 6 * HOUR,
                head_chunks_mmap_interval: None,
                ..options()
            },
        )?;
        let mut t = 0;
        while t < 6 * HOUR {
            let mut app = db.appender();
            for s in 0..30 {
                let name = format!("s{s}");
                app.append(
                    None,
                    &[("__name__", "m"), ("s", name.as_str())],
                    t,
                    t as f64,
                )?;
            }
            app.commit()?;
            t += 10 * 60_000;
        }
        scrape(&db, 6 * HOUR, 10 * HOUR)?;
        db.compact()?;
        assert_eq!(blocks(&db)?, [(0, 6 * HOUR, 2), (6 * HOUR, 8 * HOUR, 1)]);
    }
    {
        // Add three more small 2h blocks without running leveled compaction yet;
        // the head stays at [14h, 16h), not compactable.
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_block_duration_ms: 2 * HOUR,
                head_chunks_mmap_interval: None,
                ..options()
            },
        )?;
        scrape(&db, 10 * HOUR, 16 * HOUR)?;
        db.compact()?;
        assert_eq!(
            blocks(&db)?,
            [
                (0, 6 * HOUR, 2),
                (6 * HOUR, 8 * HOUR, 1),
                (8 * HOUR, 10 * HOUR, 1),
                (10 * HOUR, 12 * HOUR, 1),
                (12 * HOUR, 14 * HOUR, 1),
            ]
        );
    }
    let blocks_total: u64 = block_dirs(&root).iter().map(|d| size(&root, d)).sum();
    let max_bytes = head_size(&root) + blocks_total;
    let db = Db::open_with_options(
        &root,
        DbOptions {
            max_block_duration_ms: 6 * HOUR,
            max_bytes: i64::try_from(max_bytes).unwrap(),
            head_chunks_mmap_interval: None,
            ..options()
        },
    )?;
    // All five blocks fit at open.
    assert_eq!(db.store()?.blocks().len(), 5);
    // Head is not compactable; only leveled compaction runs ([6h, 12h)), and
    // its reload pass must delete [0, 6h) without a second compact() call.
    db.compact()?;
    assert_eq!(
        blocks(&db)?,
        [(6 * HOUR, 12 * HOUR, 2), (12 * HOUR, 14 * HOUR, 1)]
    );
    drop(db);
    assert_eq!(block_dirs(&root).len(), 2);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

// Go's `Head.truncateWAL` does not log pending series of open appenders
// (`head.go:1742`): they are written when the appender commits or rolls back.
#[test]
fn truncate_wal_leaves_open_appender_series_until_commit() -> Result<()> {
    let root = dir("truncate-wal-pending");
    let db = Db::open_with_options(
        &root,
        DbOptions {
            wal_segment_size: 32 * 1024,
            head_chunks_mmap_interval: None,
            ..options()
        },
    )?;
    let mut t = 0;
    while t < 6 * HOUR {
        let mut app = db.appender();
        for s in 0..50 {
            let name = format!("s{s}");
            app.append(
                None,
                &[("__name__", "m"), ("s", name.as_str())],
                t,
                t as f64,
            )?;
        }
        app.commit()?;
        t += 60_000;
    }
    // Non-overlapping appender (min_valid = 5h >= 4h) creates a new series
    // before compaction checkpoints and truncates the WAL.
    let mut pending = db.appender();
    pending.append(None, &[("__name__", "pending_series")], 6 * HOUR, 42.0)?;
    db.compact()?;
    assert!(crate::last_wal_checkpoint(root.join("wal"))?.is_some());
    // The uncommitted series stays pending rather than being flushed by truncate_wal.
    {
        let pending = db.inner.pending_series.lock().unwrap();
        assert!(
            pending
                .iter()
                .any(|(_, s)| s.labels.iter().any(|(_, v)| v == "pending_series")),
            "pending series should remain uncommitted across truncate_wal"
        );
    }
    pending.commit()?;
    let read_pending = |view: &crate::Tsdb| -> Result<Vec<(i64, f64)>> {
        let query = view.querier(i64::MIN..i64::MAX)?;
        let matcher = [crate::Matcher::equal("__name__", "pending_series")];
        let mut samples = Vec::new();
        for series in query.select(&matcher)? {
            for sample in series?.samples()? {
                let sample = sample?;
                if let crate::SampleValue::Float(value) = sample.value {
                    samples.push((sample.timestamp, value));
                }
            }
        }
        Ok(samples)
    };
    assert_eq!(read_pending(&db.view()?)?, [(6 * HOUR, 42.0)]);
    drop(db);
    assert_eq!(
        read_pending(&crate::Tsdb::open(&root)?)?,
        [(6 * HOUR, 42.0)]
    );
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

// Go `BeyondSizeRetention` (`db.go:2332-2340`): MaxPercentage prevails over
// MaxBytes when fs_size > 0, and falls back to MaxBytes when fs_size == 0.
#[test]
fn retention_max_percentage_prevails_and_falls_back_like_go() -> Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    // Case 1: max_percentage prevails over a tiny max_bytes when fs_size > 0.
    {
        let root = dir("pct-prevails-keep");
        let dirs = two_blocks(&root)?;
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: 1,
                retention_max_percentage: Some(50.0),
                fs_size: Some(Arc::new(|_| 100_000_000)),
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 2);
        drop(db);
        assert_eq!(block_dirs(&root), dirs);
        let _ = std::fs::remove_dir_all(&root);
    }

    // Case 2: max_percentage prevails over a huge max_bytes when fs_size > 0,
    // and dynamically re-reads fs_size on reload_blocks.
    {
        let root = dir("pct-prevails-delete");
        let dirs = two_blocks(&root)?;
        let (older, newer) = (&dirs[0], &dirs[1]);
        let (older_size, newer_size) = (size(&root, older), size(&root, newer));
        let head = head_size(&root);
        let reported = Arc::new(AtomicU64::new(100_000_000));
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: 100_000_000,
                retention_max_percentage: Some(50.0),
                fs_size: Some({
                    let reported = Arc::clone(&reported);
                    Arc::new(move |_| reported.load(Ordering::Acquire))
                }),
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 2);
        // Shrink reported filesystem size so 50% fits head + newer_size,
        // but NOT head + newer_size + older_size.
        let target_limit = head + newer_size + older_size / 2;
        reported.store(target_limit * 2, Ordering::Release);
        db.reload_blocks()?;
        assert_eq!(db.store()?.blocks().len(), 1);
        drop(db);
        assert_eq!(block_dirs(&root), std::slice::from_ref(newer));
        let _ = std::fs::remove_dir_all(&root);
    }

    // Case 3: fs_size returning 0 falls back to max_bytes.
    {
        let root = dir("pct-fallback-zero");
        let dirs = two_blocks(&root)?;
        let (older, newer) = (&dirs[0], &dirs[1]);
        let (older_size, newer_size) = (size(&root, older), size(&root, newer));
        let limit = head_size(&root) + newer_size + older_size / 2;
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: i64::try_from(limit).unwrap(),
                retention_max_percentage: Some(90.0),
                fs_size: Some(Arc::new(|_| 0)),
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 1);
        drop(db);
        assert_eq!(block_dirs(&root), std::slice::from_ref(newer));
        let _ = std::fs::remove_dir_all(&root);
    }

    // Case 4: fs_size == None also falls back to max_bytes.
    {
        let root = dir("pct-fallback-none");
        let dirs = two_blocks(&root)?;
        let (older, newer) = (&dirs[0], &dirs[1]);
        let (older_size, newer_size) = (size(&root, older), size(&root, newer));
        let limit = head_size(&root) + newer_size + older_size / 2;
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: i64::try_from(limit).unwrap(),
                retention_max_percentage: Some(90.0),
                fs_size: None,
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 1);
        drop(db);
        assert_eq!(block_dirs(&root), std::slice::from_ref(newer));
        let _ = std::fs::remove_dir_all(&root);
    }

    Ok(())
}

#[test]
fn custom_startup_retention_preserves_repeated_metadata_ulids() -> Result<()> {
    use std::sync::Arc;

    let root = dir("custom-startup-dup-ulid");
    let db = Db::open_with_options(&root, options())?;
    scrape(&db, 0, 8 * HOUR)?;
    db.compact()?;
    let paths: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    drop(db);
    assert_eq!(paths.len(), 3);
    // Give the two older blocks the same metadata ULID; keep the newest distinct.
    let (oldest_meta, _) = crate::Block::read_meta(&paths[0])?;
    let (newest_meta, _) = crate::Block::read_meta(&paths[2])?;
    set_meta_ulid(&paths[1], &oldest_meta.ulid);
    let newest_ulid = newest_meta.ulid.clone();

    // Selecting only the newest block must succeed and keep both older directories.
    let db = Db::open_with_options(
        &root,
        DbOptions {
            blocks_to_delete: Some(Arc::new(move |_| vec![newest_ulid.clone()])),
            ..options()
        },
    )?;
    assert_eq!(db.store()?.blocks().len(), 2);
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[test]
fn fs_size_probe_runs_outside_state_mutex() -> Result<()> {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    let root = dir("fs-size-outside-state-lock");
    two_blocks(&root)?;
    let handle: Arc<Mutex<Option<Db>>> = Arc::new(Mutex::new(None));
    let calls = Arc::new(AtomicUsize::new(0));
    let db = Db::open_with_options(
        &root,
        DbOptions {
            retention_max_percentage: Some(50.0),
            fs_size: Some({
                let handle = Arc::clone(&handle);
                let calls = Arc::clone(&calls);
                Arc::new(move |_| {
                    calls.fetch_add(1, Ordering::AcqRel);
                    let db = handle.lock().unwrap().clone();
                    if let Some(db) = db {
                        // Use try_lock so any regression fails immediately
                        // instead of deadlocking the test.
                        assert!(
                            db.inner.epoch_gate.try_write().is_ok(),
                            "fs_size probe must not run while Inner::epoch_gate is locked"
                        );
                    }
                    100_000_000
                })
            }),
            ..options()
        },
    )?;
    *handle.lock().unwrap() = Some(db.clone());
    db.reload_blocks()?;
    scrape(&db, 6 * HOUR, 8 * HOUR)?;
    db.compact()?;
    assert!(calls.load(Ordering::Acquire) >= 2);
    // Break the Db -> fs_size -> handle -> Db cycle before dropping.
    handle.lock().unwrap().take();
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[test]
fn fs_size_zero_fallback_uses_max_bytes_updated_during_probe() -> Result<()> {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    let root = dir("fs-size-zero-fallback-apply-config");
    let handle: Arc<Mutex<Option<Db>>> = Arc::new(Mutex::new(None));
    let disable_on_next_probe = Arc::new(AtomicBool::new(false));
    let db = Db::open_with_options(
        &root,
        DbOptions {
            max_bytes: 0,
            retention_max_percentage: Some(50.0),
            fs_size: Some({
                let handle = Arc::clone(&handle);
                let disable_on_next_probe = Arc::clone(&disable_on_next_probe);
                Arc::new(move |_| {
                    if disable_on_next_probe.swap(false, Ordering::AcqRel)
                        && let Some(db) = handle.lock().unwrap().clone()
                    {
                        db.apply_config(crate::DbConfig {
                            max_bytes: Some(0),
                            ..Default::default()
                        })
                        .expect("apply_config inside fs_size probe");
                        assert_eq!(db.store().unwrap().blocks().len(), 3);
                        return 0;
                    }
                    0
                })
            }),
            ..options()
        },
    )?;
    scrape(&db, 0, 8 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 3);

    // Enable an aggressive max_bytes fallback, then have the fs_size probe
    // disable it again via apply_config before returning 0: reload must see
    // the updated max_bytes = 0 under the state lock and keep all 3 blocks.
    db.apply_config(crate::DbConfig {
        max_bytes: Some(1),
        ..Default::default()
    })?;
    *handle.lock().unwrap() = Some(db.clone());
    disable_on_next_probe.store(true, Ordering::Release);
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 3);

    handle.lock().unwrap().take();
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[test]
fn apply_config_updates_enables_and_disables_retention_max_percentage() -> Result<()> {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    // Case 1: lower percentage at runtime -> older block deleted; then disable
    // with `Some(0.0)` -> `fs_size` is no longer probed and `max_bytes` takes effect.
    {
        let root = dir("apply-config-pct-lower-and-disable");
        let dirs = two_blocks(&root)?;
        let (older, newer) = (&dirs[0], &dirs[1]);
        let (older_size, newer_size) = (size(&root, older), size(&root, newer));
        let head = head_size(&root);
        // Set reported disk size so 50% fits both blocks + head, while 10% fits
        // only head + newer_size (not older_size).
        let target_limit = head + newer_size + older_size / 2;
        let reported_disk = target_limit * 10;
        let probe_calls = Arc::new(AtomicUsize::new(0));
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: 1,
                retention_max_percentage: Some(50.0),
                fs_size: Some({
                    let probe_calls = Arc::clone(&probe_calls);
                    Arc::new(move |_| {
                        probe_calls.fetch_add(1, Ordering::AcqRel);
                        reported_disk
                    })
                }),
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 2);

        // Invalid percentages must be rejected without mutating live retention.
        for invalid in [f64::NAN, -0.1, 100.1, f64::INFINITY, f64::NEG_INFINITY] {
            let err = db
                .apply_config(crate::DbConfig {
                    retention_max_percentage: Some(invalid),
                    max_bytes: Some(0),
                    ..Default::default()
                })
                .unwrap_err();
            assert!(
                matches!(err.kind(), crate::ErrorKind::InvalidData(_)),
                "pct={invalid}: {err:?}"
            );
        }
        // Live config is unchanged (50% still keeps both blocks).
        db.reload_blocks()?;
        assert_eq!(db.store()?.blocks().len(), 2);

        // Lowering percentage to 10% drops the older block on reload.
        db.apply_config(crate::DbConfig {
            retention_max_percentage: Some(10.0),
            ..Default::default()
        })?;
        db.reload_blocks()?;
        assert_eq!(db.store()?.blocks().len(), 1);
        assert_eq!(block_dirs(&root), std::slice::from_ref(newer));

        // Add another block so we have 2 again, then disable percentage retention
        // with `Some(0.0)` so the existing `max_bytes: 1` fallback takes effect
        // without calling `fs_size`.
        db.apply_config(crate::DbConfig {
            retention_max_percentage: Some(50.0),
            ..Default::default()
        })?;
        scrape(&db, 6 * HOUR, 8 * HOUR)?;
        db.compact()?;
        assert_eq!(db.store()?.blocks().len(), 2);

        let calls_before_disable = probe_calls.load(Ordering::Acquire);
        db.apply_config(crate::DbConfig {
            retention_max_percentage: Some(0.0),
            ..Default::default()
        })?;
        db.reload_blocks()?;
        assert_eq!(
            probe_calls.load(Ordering::Acquire),
            calls_before_disable,
            "fs_size must not be probed when retention_max_percentage is disabled"
        );
        assert_eq!(
            db.store()?.blocks().len(),
            0,
            "max_bytes=1 fallback must take effect once percentage retention is disabled"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&root);
    }

    // Case 2: enable percentage retention at runtime from `None`.
    {
        let root = dir("apply-config-pct-enable-from-none");
        let dirs = two_blocks(&root)?;
        let (older, newer) = (&dirs[0], &dirs[1]);
        let (older_size, newer_size) = (size(&root, older), size(&root, newer));
        let head = head_size(&root);
        let target_limit = head + newer_size + older_size / 2;
        let probe_calls = Arc::new(AtomicUsize::new(0));
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: 0,
                retention_max_percentage: None,
                fs_size: Some({
                    let probe_calls = Arc::clone(&probe_calls);
                    Arc::new(move |_| {
                        probe_calls.fetch_add(1, Ordering::AcqRel);
                        target_limit * 4
                    })
                }),
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 2);
        assert_eq!(probe_calls.load(Ordering::Acquire), 0);

        db.apply_config(crate::DbConfig {
            retention_max_percentage: Some(25.0),
            ..Default::default()
        })?;
        db.reload_blocks()?;
        assert_eq!(probe_calls.load(Ordering::Acquire), 1);
        assert_eq!(db.store()?.blocks().len(), 1);
        assert_eq!(block_dirs(&root), std::slice::from_ref(newer));
        drop(db);
        let _ = std::fs::remove_dir_all(&root);
    }

    // Case 3: re-entrant `apply_config` disabling `retention_max_percentage`
    // inside `fs_size` must take effect for that reload even when `fs_size`
    // returns a small non-zero disk size.
    {
        let root = dir("apply-config-pct-reentrant-disable");
        two_blocks(&root)?;
        let handle: Arc<Mutex<Option<Db>>> = Arc::new(Mutex::new(None));
        let disable_on_next = Arc::new(AtomicBool::new(false));
        let db = Db::open_with_options(
            &root,
            DbOptions {
                max_bytes: 0,
                retention_max_percentage: Some(50.0),
                fs_size: Some({
                    let handle = Arc::clone(&handle);
                    let disable_on_next = Arc::clone(&disable_on_next);
                    Arc::new(move |_| {
                        if disable_on_next.swap(false, Ordering::AcqRel)
                            && let Some(db) = handle.lock().unwrap().clone()
                        {
                            db.apply_config(crate::DbConfig {
                                retention_max_percentage: Some(0.0),
                                ..Default::default()
                            })
                            .expect("apply_config inside fs_size probe");
                            // Would delete everything if stale 50% were used.
                            return 2;
                        }
                        100_000_000
                    })
                }),
                ..options()
            },
        )?;
        assert_eq!(db.store()?.blocks().len(), 2);
        *handle.lock().unwrap() = Some(db.clone());
        disable_on_next.store(true, Ordering::Release);
        db.reload_blocks()?;
        assert_eq!(
            db.store()?.blocks().len(),
            2,
            "reload must observe retention_max_percentage disabled during fs_size probe"
        );
        handle.lock().unwrap().take();
        drop(db);
        let _ = std::fs::remove_dir_all(&root);
    }

    Ok(())
}
