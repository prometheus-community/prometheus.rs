//! Deletion and views: views keep what they saw, and a block directory that
//! deletion rewrote in place stays on disk while any view reads it.

use crate::{Db, DbOptions, ErrorKind, Matcher, Result, SampleValue, Tsdb};

const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;

fn timestamps(view: &Tsdb, name: &str) -> Result<Vec<i64>> {
    let query = view.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[Matcher::equal("__name__", name)])? {
        for sample in series?.samples()? {
            let sample = sample?;
            assert!(matches!(sample.value, SampleValue::Float(_)));
            out.push(sample.timestamp);
        }
    }
    Ok(out)
}

fn open(name: &str) -> Result<(Db, std::path::PathBuf)> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-delete-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;
    Ok((db, path))
}

// Samples of `m` every minute in [from, to).
fn scrape(db: &Db, from: i64, to: i64) -> Result<()> {
    let mut app = db.appender();
    for t in (from..to).step_by(MINUTE as usize) {
        app.append(None, &[("__name__", "m")], t, t as f64)?;
    }
    app.commit()
}

#[test]
fn views_keep_samples_deleted_after_they_were_created() -> Result<()> {
    let (db, path) = open("views")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 1);
    let before = db.view()?;
    let all = timestamps(&before, "m")?;
    // From the block and from the head.
    db.delete(HOUR..=4 * HOUR, &[Matcher::equal("__name__", "m")])?;
    let after = db.view()?;
    let expected: Vec<_> = all
        .iter()
        .copied()
        .filter(|t| !(HOUR..=4 * HOUR).contains(t))
        .collect();
    assert_eq!(timestamps(&after, "m")?, expected);
    assert_eq!(timestamps(&before, "m")?, all);
    drop((before, after, db));
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

#[test]
fn rewritten_block_directory_outlives_views_of_its_old_value() -> Result<()> {
    let (db, path) = open("graveyard")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let block = std::sync::Arc::clone(&db.store()?.blocks()[0]);
    let dir = block.path().to_path_buf();
    drop(block);
    // This view holds the block value from before the deletion.
    let old = db.view()?;
    let all = timestamps(&old, "m")?;
    db.delete(
        10 * MINUTE..=20 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    // Replaces the rewritten value; the old view still reads the directory.
    db.clean_tombstones()?;
    assert_ne!(db.store()?.blocks()[0].path(), dir);
    assert!(dir.exists());
    assert_eq!(timestamps(&old, "m")?, all);
    drop(old);
    // Nothing to clean, but the sweep deletes the directory now.
    db.clean_tombstones()?;
    assert!(!dir.exists());
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// A view holds block A while cleaning rewrites it to B and then to C. Only
// B's `meta.json` names A, so B must outlive A on disk: otherwise a reopen
// loads A next to C and the second deletion comes back.
#[test]
fn successive_cleanups_under_an_old_view_survive_reopen() -> Result<()> {
    let (db, path) = open("successive")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let first = db.store()?.blocks()[0].path().to_path_buf();
    let matchers = [Matcher::equal("__name__", "m")];
    let held = db.view()?;
    db.delete(10 * MINUTE..=10 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    let second = db.store()?.blocks()[0].path().to_path_buf();
    db.delete(20 * MINUTE..=20 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 298);
    assert!(first.exists() && second.exists());
    drop(held);
    drop(db);
    let reopen = || {
        Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                ..Default::default()
            },
        )
    };
    assert_eq!(timestamps(&Tsdb::open(&path)?, "m")?, live);
    let db = reopen()?;
    assert_eq!(timestamps(&db.view()?, "m")?, live);
    assert!(!first.exists() && !second.exists());
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Once the view is gone, a sweep deletes A and then B, in that order.
#[test]
fn sweep_deletes_a_parent_before_its_child() -> Result<()> {
    let (db, path) = open("sweep-order")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let first = db.store()?.blocks()[0].path().to_path_buf();
    let matchers = [Matcher::equal("__name__", "m")];
    let held = db.view()?;
    db.delete(10 * MINUTE..=10 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    let second = db.store()?.blocks()[0].path().to_path_buf();
    db.delete(20 * MINUTE..=20 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    drop(held);
    use std::{cell::RefCell, rc::Rc};
    let order: Rc<RefCell<Vec<(bool, bool)>>> = Rc::default();
    let hook = {
        let order = Rc::clone(&order);
        let (first, second) = (first.clone(), second.clone());
        move |name: &str| {
            if name == "block renamed for deletion" {
                order.borrow_mut().push((first.exists(), second.exists()));
            }
        }
    };
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.clean_tombstones();
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;
    // After the first rename only A is gone; after the second, both.
    assert_eq!(*order.borrow(), [(false, true), (false, false)]);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

fn reopen(path: &std::path::Path) -> Result<Db> {
    Db::open_with_options(
        path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )
}

// A to B to C under a held view, with all three directories left on disk.
fn chain_under_a_view(db: &Db) -> Result<(Tsdb, std::path::PathBuf, std::path::PathBuf)> {
    scrape(db, 0, 5 * HOUR)?;
    db.compact()?;
    let first = db.store()?.blocks()[0].path().to_path_buf();
    let matchers = [Matcher::equal("__name__", "m")];
    let held = db.view()?;
    db.delete(10 * MINUTE..=10 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    let second = db.store()?.blocks()[0].path().to_path_buf();
    db.delete(20 * MINUTE..=20 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 298);
    Ok((held, first, second))
}

// A regular file where the rename goes makes renaming `dir` fail.
fn block_rename(dir: &std::path::Path) -> std::path::PathBuf {
    let mut blocker = dir.as_os_str().to_owned();
    blocker.push(".tmp-for-deletion");
    std::fs::write(&blocker, b"").unwrap();
    blocker.into()
}

// When A cannot be renamed, the sweep keeps A, and so B, for a later sweep.
#[test]
fn failed_parent_rename_keeps_the_child_until_a_later_sweep() -> Result<()> {
    let (db, path) = open("sweep-failure")?;
    let (held, first, second) = chain_under_a_view(&db)?;
    drop(held);
    let blocker = block_rename(&first);
    db.clean_tombstones()?;
    assert!(first.exists() && second.exists());
    std::fs::remove_file(blocker)?;
    db.clean_tombstones()?;
    assert!(!first.exists() && !second.exists());
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?.len(), 298);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Startup failing to delete A must leave B, whatever the directory order.
#[test]
fn failed_parent_rename_at_startup_keeps_the_child() -> Result<()> {
    let (db, path) = open("startup-failure")?;
    let (held, first, second) = chain_under_a_view(&db)?;
    // Before the close, which deletes what no view holds any more.
    let blocker = block_rename(&first);
    drop(held);
    drop(db);
    assert!(reopen(&path).is_err());
    assert!(first.exists() && second.exists());
    std::fs::remove_file(blocker)?;
    let db = reopen(&path)?;
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 298);
    assert!(!first.exists() && !second.exists());
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// The order does not depend on the order blocks are listed in.
#[test]
fn startup_deletes_parents_before_children() {
    let retired = |ulid: &str, parents: &[&str]| crate::store::Unloaded {
        path: ulid.into(),
        ulid: ulid.to_owned(),
        parents: parents.iter().map(|&parent| parent.to_owned()).collect(),
    };
    let mut deleted = Vec::new();
    let result = super::super::delete_parents_first(
        vec![retired("B", &["A"]), retired("X", &[]), retired("A", &[])],
        |path| {
            deleted.push(path.to_path_buf());
            if path == std::path::Path::new("A") {
                return Err(ErrorKind::InvalidData("rename failed").into());
            }
            Ok(())
        },
    );
    assert!(result.is_err());
    assert_eq!(deleted, [std::path::PathBuf::from("X"), "A".into()]);
}

// Go and `Store` only load ULID-named directories; a `meta.json` elsewhere
// must not make startup delete the block it names as a parent.
#[test]
fn startup_ignores_parents_named_outside_block_directories() -> Result<()> {
    let (db, path) = open("backup-meta")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let block = std::sync::Arc::clone(&db.store()?.blocks()[0]);
    let mut meta = block.meta().clone();
    meta.compaction.parents = vec![crate::BlockDesc {
        ulid: meta.ulid.clone(),
        min_time: meta.min_time,
        max_time: meta.max_time,
    }];
    meta.ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned();
    std::fs::create_dir(path.join("backup"))?;
    std::fs::write(
        path.join("backup/meta.json"),
        crate::block_writer::meta_json(&meta),
    )?;
    let dir = block.path().to_path_buf();
    drop(block);
    drop(db);
    let db = reopen(&path)?;
    assert!(dir.exists());
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 300);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Discovery allows two directories with the same metadata ULID; deleting in
// both must publish them, not fail after writing their tombstones.
#[test]
fn delete_publishes_directories_sharing_a_metadata_ulid() -> Result<()> {
    let (db, path) = open("duplicate-ulid")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let dir = db.store()?.blocks()[0].path().to_path_buf();
    drop(db);
    copy_dir(&dir, &path.join("01ARZ3NDEKTSV4RRFFQ69G5FAV"));
    let db = reopen(&path)?;
    assert_eq!(db.store()?.blocks().len(), 2);
    db.delete(
        10 * MINUTE..=10 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    assert_eq!(db.store()?.blocks().len(), 2);
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 299);
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// With automatic compaction off, nothing sweeps between deletes; values no
// view holds must not pile up.
#[test]
fn repeated_deletes_without_views_keep_the_graveyard_empty() -> Result<()> {
    let (db, path) = open("prune")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let matchers = [Matcher::equal("__name__", "m")];
    for minute in 0..10 {
        db.delete(minute * MINUTE..=minute * MINUTE, &matchers)?;
    }
    assert_eq!(db.inner.graveyard.retired.lock().unwrap().len(), 0);
    let held = db.view()?;
    db.delete(30 * MINUTE..=30 * MINUTE, &matchers)?;
    assert_eq!(db.inner.graveyard.retired.lock().unwrap().len(), 1);
    drop(held);
    db.delete(31 * MINUTE..=31 * MINUTE, &matchers)?;
    assert_eq!(db.inner.graveyard.retired.lock().unwrap().len(), 0);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

#[test]
fn reversed_ranges_are_rejected_and_change_nothing() -> Result<()> {
    let (db, path) = open("reversed")?;
    scrape(&db, 0, HOUR)?;
    let wal = std::fs::read(path.join("wal/00000000"))?;
    let error = db
        .delete(
            std::ops::RangeInclusive::new(20 * MINUTE, 10 * MINUTE),
            &[Matcher::equal("__name__", "m")],
        )
        .unwrap_err();
    assert!(matches!(error.kind(), ErrorKind::InvalidData(_)));
    assert_eq!(std::fs::read(path.join("wal/00000000"))?, wal);
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 60);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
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

// Copy the directory at every crash point `run` reaches, then check that the
// reader and a writable reopen see `expected` in each copy.
fn check_crash_points(
    db: &Db,
    data: &std::path::Path,
    run: impl FnOnce(&Db) -> Result<()>,
    expected: &[i64],
    wanted: &[&str],
) -> Result<()> {
    use std::{cell::RefCell, rc::Rc};
    let points: Rc<RefCell<Vec<(String, std::path::PathBuf)>>> = Rc::default();
    let hook = {
        let points = Rc::clone(&points);
        let data = data.to_path_buf();
        move |name: &str| {
            let mut points = points.borrow_mut();
            let copy = data.with_extension(format!("crash-{:02}", points.len()));
            let _ = std::fs::remove_dir_all(&copy);
            copy_dir(&data, &copy);
            points.push((name.to_owned(), copy));
        }
    };
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = run(db);
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;
    assert_eq!(timestamps(&db.view()?, "m")?, expected);
    let points = points.borrow();
    for name in wanted {
        assert!(
            points.iter().any(|(point, _)| point == name),
            "crash point not reached: {name}"
        );
    }
    for (name, copy) in points.iter() {
        let read = copy.with_extension("read");
        let _ = std::fs::remove_dir_all(&read);
        copy_dir(copy, &read);
        assert_eq!(
            timestamps(&Tsdb::open(&read)?, "m")?,
            expected,
            "reader after crash at {name}"
        );
        let _ = std::fs::remove_dir_all(&read);
        let reopened = Db::open_with_options(
            copy,
            DbOptions {
                auto_compaction: false,
                ..Default::default()
            },
        )?;
        assert_eq!(
            timestamps(&reopened.view()?, "m")?,
            expected,
            "open after crash at {name}"
        );
        drop(reopened);
        let _ = std::fs::remove_dir_all(copy);
    }
    Ok(())
}

#[test]
fn every_deletion_crash_point_reopens_with_the_deleted_data() -> Result<()> {
    let (db, path) = open("crash")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    // Inside the block only: Go makes no atomicity promise across blocks and
    // the head, and neither does this crate.
    let deleted = 10 * MINUTE..=50 * MINUTE;
    let expected: Vec<_> = timestamps(&db.view()?, "m")?
        .into_iter()
        .filter(|t| !deleted.contains(t))
        .collect();
    let matchers = [Matcher::equal("__name__", "m")];
    check_crash_points(
        &db,
        &path,
        |db| db.delete(deleted.clone(), &matchers),
        &expected,
        &["block tombstones replaced"],
    )?;
    check_crash_points(
        &db,
        &path,
        Db::clean_tombstones,
        &expected,
        &[
            "block chunks written to its temporary directory",
            "clean tombstones block written",
            "block renamed for deletion",
        ],
    )?;
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

#[test]
fn in_order_deletions_survive_reopen() -> Result<()> {
    let (db, path) = open("reopen")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    // A block range and a head range.
    let matchers = [Matcher::equal("__name__", "m")];
    db.delete(10 * MINUTE..=20 * MINUTE, &matchers)?;
    db.delete(4 * HOUR..=4 * HOUR + 30 * MINUTE, &matchers)?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 300 - 11 - 31);
    drop(db);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    assert_eq!(timestamps(&db.view()?, "m")?, live);
    db.clean_tombstones()?;
    drop(db);
    assert_eq!(timestamps(&Tsdb::open(&path)?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Pins #111: replay reloads compacted out-of-order chunks from chunks_head,
// as Go does, so their deletion does not survive a reopen. Fixing #111 flips
// the last assertion.
#[test]
fn compacted_out_of_order_deletions_come_back_after_reopen() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-delete-ooo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let options = DbOptions {
        auto_compaction: false,
        head_chunks_mmap_interval: None,
        out_of_order_time_window_ms: 3 * HOUR,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    scrape(&db, 2 * HOUR, 3 * HOUR)?;
    let mut app = db.appender();
    for t in (30 * MINUTE..2 * HOUR).step_by(10 * MINUTE as usize) {
        app.append(None, &[("__name__", "m")], t, -1.0)?;
    }
    app.commit()?;
    scrape(&db, 3 * HOUR, 6 * HOUR)?;
    db.compact()?;
    db.delete(0..=HOUR, &[Matcher::equal("__name__", "m")])?;
    let early = |view: &Tsdb| -> Result<Vec<i64>> {
        Ok(timestamps(view, "m")?
            .into_iter()
            .filter(|t| *t <= HOUR)
            .collect())
    };
    assert!(early(&db.view()?)?.is_empty());
    drop(db);
    let db = Db::open_with_options(&path, options)?;
    assert_eq!(
        early(&db.view()?)?,
        [30 * MINUTE, 40 * MINUTE, 50 * MINUTE, HOUR]
    );
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

fn rewrite_meta(dir: &std::path::Path, change: impl FnOnce(&mut crate::BlockMeta)) -> Result<()> {
    let (mut meta, _) = crate::Block::read_meta(dir)?;
    change(&mut meta);
    std::fs::write(dir.join("meta.json"), crate::block_writer::meta_json(&meta))?;
    Ok(())
}

// Two disjoint blocks sharing a metadata ULID. Parents are named by ULID, so
// cleaning one would retire both; the clean leaves it and reports it.
#[test]
fn clean_tombstones_keeps_a_block_whose_ulid_another_shares() -> Result<()> {
    let (db, path) = open("clean-shared-ulid")?;
    scrape(&db, 0, 6 * HOUR)?;
    db.compact()?;
    let dirs: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    assert_eq!(dirs.len(), 2);
    drop(db);
    let (first, _) = crate::Block::read_meta(&dirs[0])?;
    rewrite_meta(&dirs[1], |meta| meta.ulid = first.ulid.clone())?;
    let db = reopen(&path)?;
    assert_eq!(db.store()?.blocks().len(), 2);
    db.delete(
        30 * MINUTE..=30 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 359);
    assert!(db.clean_tombstones().is_err());
    assert_eq!(timestamps(&db.view()?, "m")?, live);
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Go `reloadBlocks` deletes a corrupt block that a loadable child names as a
// parent. Leaving it fails a later open, once the child is replaced too.
#[test]
fn startup_deletes_a_corrupt_parent_that_a_child_replaces() -> Result<()> {
    let (db, path) = open("corrupt-parent")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let parent = db.store()?.blocks()[0].path().to_path_buf();
    let backup = path.with_extension("backup");
    let _ = std::fs::remove_dir_all(&backup);
    copy_dir(&parent, &backup);
    let matchers = [Matcher::equal("__name__", "m")];
    db.delete(10 * MINUTE..=10 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    assert!(!parent.exists());
    drop(db);
    // Two corrupt copies: the second shares the first one's metadata ULID.
    let copy = path.join("01ARZ3NDEKTSV4RRFFQ69G5FAV");
    for dir in [&parent, &copy] {
        copy_dir(&backup, dir);
        std::fs::write(dir.join("index"), b"corrupt")?;
    }
    let db = reopen(&path)?;
    assert!(!parent.exists());
    assert!(!copy.exists());
    db.delete(20 * MINUTE..=20 * MINUTE, &matchers)?;
    db.clean_tombstones()?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 298);
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    let _ = std::fs::remove_dir_all(backup);
    Ok(())
}

// Once `tombstones` is replaced, a failed `meta.json` write must still
// publish the new tombstones, or the next delete overwrites them.
#[test]
fn failed_meta_write_keeps_the_installed_tombstones() -> Result<()> {
    let (db, path) = open("meta-failure")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let dir = db.store()?.blocks()[0].path().to_path_buf();
    let matchers = [Matcher::equal("__name__", "m")];
    std::fs::create_dir(dir.join("meta.json.tmp"))?;
    assert!(db.delete(10 * MINUTE..=10 * MINUTE, &matchers).is_err());
    std::fs::remove_dir(dir.join("meta.json.tmp"))?;
    db.delete(20 * MINUTE..=20 * MINUTE, &matchers)?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 298);
    assert!(!live.contains(&(10 * MINUTE)));
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Go cleans blocks in `DB.Blocks` order. With equal minimum times, that is
// the store's order (descending maximum time first), not ULID order.
#[test]
fn clean_tombstones_follows_the_published_order() -> Result<()> {
    let (db, path) = open("clean-order")?;
    scrape(&db, 0, 6 * HOUR)?;
    db.compact()?;
    let dirs: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    assert_eq!(dirs.len(), 2);
    drop(db);
    // [0, 2h) keeps the smaller ULID; the other now starts at 0 too.
    rewrite_meta(&dirs[1], |meta| meta.min_time = 0)?;
    let db = reopen(&path)?;
    let order: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.meta().max_time)
        .collect();
    assert_eq!(order, [4 * HOUR, 2 * HOUR]);
    let matchers = [Matcher::equal("__name__", "m")];
    db.delete(30 * MINUTE..=30 * MINUTE, &matchers)?;
    db.delete(3 * HOUR..=3 * HOUR, &matchers)?;
    db.clean_tombstones()?;
    let store = db.store()?;
    let ulid = |max: i64| {
        store
            .blocks()
            .iter()
            .find(|block| block.meta().max_time == max)
            .map(|block| block.meta().ulid.clone())
            .unwrap()
    };
    // The block cleaned first gets the smaller ULID.
    assert!(ulid(4 * HOUR) < ulid(2 * HOUR));
    drop(store);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

#[cfg(unix)]
fn set_mode(path: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

// Mode 0300 makes the directory sync fail, unless the permission checks are
// overridden, as for root.
#[cfg(unix)]
fn sync_fails_with_mode_0300(dir: &std::path::Path) -> bool {
    set_mode(dir, 0o300);
    let fails = std::fs::File::open(dir).is_err();
    set_mode(dir, 0o755);
    if !fails {
        eprintln!("skipped: opening a 0300 directory succeeds here");
    }
    fails
}

// A directory that cannot be opened for reading fails the sync after the
// tombstones rename. The new tombstones are in place, so they are published
// and the next delete merges with them.
#[cfg(unix)]
#[test]
fn failed_sync_after_the_tombstones_rename_keeps_them() -> Result<()> {
    let (db, path) = open("tombstones-sync")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let dir = db.store()?.blocks()[0].path().to_path_buf();
    if !sync_fails_with_mode_0300(&dir) {
        return Ok(());
    }
    let matchers = [Matcher::equal("__name__", "m")];
    set_mode(&dir, 0o300);
    let result = db.delete(10 * MINUTE..=10 * MINUTE, &matchers);
    set_mode(&dir, 0o755);
    assert!(result.is_err());
    db.delete(20 * MINUTE..=20 * MINUTE, &matchers)?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 298);
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// After A to B to C, a sweep that renames A but cannot sync the data
// directory keeps B, also on the next sweep, until a sync succeeds.
#[cfg(unix)]
#[test]
fn failed_sync_after_a_parent_rename_keeps_the_child() -> Result<()> {
    let (db, path) = open("sweep-sync")?;
    let (held, first, second) = chain_under_a_view(&db)?;
    drop(held);
    if !sync_fails_with_mode_0300(&path) {
        return Ok(());
    }
    set_mode(&path, 0o300);
    let first_sweep = db.clean_tombstones();
    let first_gone = !first.exists();
    let second_sweep = db.clean_tombstones();
    let second_kept = second.exists();
    set_mode(&path, 0o755);
    first_sweep?;
    second_sweep?;
    assert!(first_gone);
    assert!(second_kept);
    db.clean_tombstones()?;
    assert!(!second.exists());
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?.len(), 298);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Compaction after a delete plans only the tombstoned block. Its child names
// the parent by ULID, which would retire an untouched directory sharing it.
#[test]
fn compaction_keeps_a_directory_sharing_a_planned_block_ulid() -> Result<()> {
    let (db, path) = open("compact-shared-ulid")?;
    scrape(&db, 0, 8 * HOUR)?;
    db.compact()?;
    let dirs: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    assert_eq!(dirs.len(), 3);
    drop(db);
    let (first, _) = crate::Block::read_meta(&dirs[0])?;
    rewrite_meta(&dirs[1], |meta| meta.ulid = first.ulid.clone())?;
    let db = reopen(&path)?;
    db.delete(
        30 * MINUTE..=30 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 479);
    db.compact()?;
    assert_eq!(timestamps(&db.view()?, "m")?, live);
    drop(db);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// A legacy metadata-v2 block whose v2 index header says v1 is read with the
// header corrected. Deleting in it must keep `meta.json` at version 2, or the
// next open reads the index as v1 and fails.
#[test]
fn delete_keeps_a_legacy_metadata_v2_block_readable() -> Result<()> {
    let (db, path) = open("legacy-v2")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let dir = db.store()?.blocks()[0].path().to_path_buf();
    drop(db);
    let mut index = std::fs::read(dir.join("index"))?;
    assert_eq!(index[4], 2);
    index[4] = 1;
    std::fs::write(dir.join("index"), index)?;
    rewrite_meta(&dir, |meta| meta.version = 2)?;
    let db = reopen(&path)?;
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 300);
    db.delete(
        10 * MINUTE..=10 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    let live = timestamps(&db.view()?, "m")?;
    assert_eq!(live.len(), 299);
    drop(db);
    assert_eq!(crate::Block::read_discovery_meta(&dir)?.0.version, 2);
    assert_eq!(timestamps(&reopen(&path)?.view()?, "m")?, live);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Reading the on-disk metadata version comes before any write: when it
// fails, `tombstones` is left as it was, not installed unpublished.
#[cfg(unix)]
#[test]
fn unreadable_meta_fails_delete_before_writing_tombstones() -> Result<()> {
    let (db, path) = open("unreadable-meta")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let dir = db.store()?.blocks()[0].path().to_path_buf();
    let meta = dir.join("meta.json");
    set_mode(&meta, 0o000);
    if std::fs::File::open(&meta).is_ok() {
        set_mode(&meta, 0o644);
        eprintln!("skipped: an unreadable file can still be opened here");
        return Ok(());
    }
    let before = std::fs::read(dir.join("tombstones"))?;
    let result = db.delete(
        10 * MINUTE..=10 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    );
    set_mode(&meta, 0o644);
    assert!(result.is_err());
    assert_eq!(std::fs::read(dir.join("tombstones"))?, before);
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 300);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// A delete that matches no head series builds none of them (#137): the
// published series stay as they were.
#[test]
fn delete_matching_nothing_builds_no_head_series() -> Result<()> {
    let (db, path) = open("no-match")?;
    let mut app = db.appender();
    for i in 0..256 {
        let value = i.to_string();
        app.append(None, &[("__name__", "m"), ("i", value.as_str())], 0, 0.0)?;
    }
    app.commit()?;
    let before = db.memory_stats()?.published_bytes;
    db.delete(i64::MIN..=i64::MAX, &[Matcher::equal("__name__", "other")])?;
    assert_eq!(db.memory_stats()?.published_bytes, before);
    // A matching delete still applies, to that series only.
    db.delete(i64::MIN..=i64::MAX, &[Matcher::equal("i", "7")])?;
    assert_eq!(timestamps(&db.view()?, "m")?.len(), 255);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// A directory discovery skipped is still on disk after a delete replaces
// the store, and is still reported (#137).
#[test]
fn delete_keeps_the_open_warnings() -> Result<()> {
    let (db, path) = open("open-warnings")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    drop(db);
    let name = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let broken = path.join(name);
    std::fs::create_dir(&broken)?;
    std::fs::write(broken.join("meta.json"), b"{")?;
    let db = reopen(&path)?;
    assert_eq!(db.store()?.open_warnings().len(), 1);
    db.delete(
        10 * MINUTE..=10 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    let store = db.store()?;
    assert_eq!(store.blocks()[0].tombstones().total(), 1);
    assert_eq!(store.open_warnings().len(), 1);
    assert!(store.open_warnings()[0].path.ends_with(name));
    drop((store, db));
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Like Go's `MemTombstones.AddInterval`, the head merges overlapping and
// adjacent deletions, live and on WAL replay: repeating one costs nothing.
#[test]
fn repeated_head_deletions_keep_the_distinct_intervals() -> Result<()> {
    let matchers = [Matcher::equal("__name__", "m")];
    let (once, once_path) = open("tombstones-once")?;
    scrape(&once, 0, 30 * MINUTE)?;
    once.delete(10 * MINUTE..=13 * MINUTE, &matchers)?;
    let (db, path) = open("tombstones-repeated")?;
    scrape(&db, 0, 30 * MINUTE)?;
    db.delete(10 * MINUTE..=13 * MINUTE, &matchers)?;
    let bytes = db.memory_stats()?.head_bytes;
    for _ in 0..200 {
        db.delete(10 * MINUTE..=12 * MINUTE, &matchers)?;
        db.delete(13 * MINUTE..=13 * MINUTE, &matchers)?;
        db.delete(11 * MINUTE..=11 * MINUTE, &matchers)?;
    }
    assert_eq!(db.memory_stats()?.head_bytes, bytes);
    let expected: Vec<i64> = (0..30 * MINUTE)
        .step_by(MINUTE as usize)
        .filter(|t| !(10 * MINUTE..=13 * MINUTE).contains(t))
        .collect();
    assert_eq!(timestamps(&db.view()?, "m")?, expected);
    drop((once, db));
    let reopen = |path: &std::path::Path| {
        Db::open_with_options(
            path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )
    };
    let once = reopen(&once_path)?;
    let db = reopen(&path)?;
    assert_eq!(timestamps(&db.view()?, "m")?, expected);
    assert_eq!(
        db.memory_stats()?.head_bytes,
        once.memory_stats()?.head_bytes
    );
    drop((once, db));
    let _ = std::fs::remove_dir_all(once_path);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

fn leveled(name: &str) -> Result<(Db, std::path::PathBuf)> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-delete-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            max_block_duration_ms: 6 * HOUR,
            ..Default::default()
        },
    )?;
    Ok((db, path))
}

// Three level-1 blocks 0..6h, then a fourth that makes their merge due at the
// next `compact`. Returns the three parents' directories.
fn due_parents(db: &Db) -> Result<Vec<std::path::PathBuf>> {
    scrape(db, 0, 9 * HOUR)?;
    db.compact()?;
    let parents: Vec<_> = db
        .store()?
        .blocks()
        .iter()
        .map(|block| block.path().to_path_buf())
        .collect();
    assert_eq!(parents.len(), 3);
    scrape(db, 9 * HOUR, 11 * HOUR)?;
    Ok(parents)
}

// Go marks the parents of an empty compaction deletable on disk: a view
// holding them, or a crash, cannot bring them back on the next open.
#[test]
fn parents_of_an_empty_compaction_are_marked_deletable() -> Result<()> {
    let (db, path) = leveled("empty-parents")?;
    let parents = due_parents(&db)?;
    db.delete(0..=6 * HOUR - 1, &[Matcher::equal("__name__", "m")])?;
    let held = db.view()?;
    db.compact()?;
    // Merged into nothing: only the 6..8h block is published.
    assert_eq!(db.store()?.blocks().len(), 1);
    for parent in &parents {
        assert!(parent.exists(), "held by the view");
        let (meta, _) = crate::Block::read_discovery_meta(parent)?;
        assert!(meta.compaction.deletable, "{}", parent.display());
    }
    drop(held);
    drop(db);
    let db = reopen(&path)?;
    assert_eq!(db.store()?.blocks().len(), 1);
    assert!(parents.iter().all(|parent| !parent.exists()));
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// A view holding retired blocks past the close: dropping it deletes them.
#[test]
fn the_last_view_deletes_the_blocks_it_held_after_the_close() -> Result<()> {
    let (db, path) = leveled("last-view")?;
    let parents = due_parents(&db)?;
    let held = db.view()?;
    db.compact()?;
    assert!(parents.iter().all(|parent| parent.exists()));
    drop(db);
    assert!(parents.iter().all(|parent| parent.exists()));
    drop(held);
    assert!(parents.iter().all(|parent| !parent.exists()));
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Like Go's `fileutil.Replace`, a directory left at `<ulid>.tmp-for-deletion`
// by an earlier deletion does not stop the next one.
#[test]
fn a_leftover_deletion_directory_does_not_keep_the_block() -> Result<()> {
    let (db, path) = leveled("leftover")?;
    let parents = due_parents(&db)?;
    let mut leftover = parents[0].as_os_str().to_owned();
    leftover.push(".tmp-for-deletion");
    let leftover = std::path::PathBuf::from(leftover);
    std::fs::create_dir_all(leftover.join("chunks"))?;
    std::fs::write(leftover.join("chunks").join("000001"), b"old")?;
    db.compact()?;
    assert!(parents.iter().all(|parent| !parent.exists()));
    assert!(!leftover.exists());
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// #131: a block whose samples are all deleted, cleaned while a view holds
// it, does not come back after the view, the close and a reopen.
#[test]
fn a_fully_deleted_block_held_by_a_view_does_not_survive_a_reopen() -> Result<()> {
    let (db, path) = open("fully-deleted")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    let block = std::sync::Arc::clone(&db.store()?.blocks()[0]);
    let dir = block.path().to_path_buf();
    let range = block.meta().min_time..=block.meta().max_time;
    drop(block);
    db.delete(range, &[Matcher::equal("__name__", "m")])?;
    let held = db.view()?;
    db.clean_tombstones()?;
    assert!(db.store()?.blocks().is_empty());
    assert!(dir.exists(), "held by the view");
    let (meta, _) = crate::Block::read_discovery_meta(&dir)?;
    assert!(meta.compaction.deletable);
    drop(held);
    drop(db);
    assert!(!dir.exists());
    let db = reopen(&path)?;
    assert!(db.store()?.blocks().is_empty());
    drop(db);
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// A malformed block directory, for `Store::open_warnings`.
fn add_broken_block(path: &std::path::Path) -> &'static str {
    let name = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let broken = path.join(name);
    std::fs::create_dir(&broken).expect("create");
    std::fs::write(broken.join("meta.json"), b"{").expect("write");
    name
}

// Compaction and tombstone cleaning replace the store through
// `Inner::reload`; the skipped directory is still reported after (#137).
#[test]
fn compaction_and_cleaning_keep_the_open_warnings() -> Result<()> {
    let (db, path) = open("open-warnings-compaction")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    drop(db);
    let name = add_broken_block(&path);
    let db = reopen(&path)?;
    assert_eq!(db.store()?.open_warnings().len(), 1);
    // A second head block.
    scrape(&db, 5 * HOUR, 7 * HOUR)?;
    db.compact()?;
    let store = db.store()?;
    assert_eq!(store.blocks().len(), 2);
    assert_eq!(store.open_warnings().len(), 1);
    assert!(store.open_warnings()[0].path.ends_with(name));
    drop(store);
    db.delete(
        10 * MINUTE..=10 * MINUTE,
        &[Matcher::equal("__name__", "m")],
    )?;
    db.clean_tombstones()?;
    let store = db.store()?;
    assert_eq!(store.blocks().len(), 2);
    assert!(store.blocks().iter().all(|b| b.tombstones().total() == 0));
    assert_eq!(store.open_warnings().len(), 1);
    drop((store, db));
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Time retention at open replaces the discovered store; the skipped
// directory is still reported (#137).
#[test]
fn retention_at_open_keeps_the_open_warnings() -> Result<()> {
    let (db, path) = open("open-warnings-retention")?;
    // Two head blocks, 0..2h and 2..4h.
    scrape(&db, 0, 7 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 2);
    drop(db);
    let name = add_broken_block(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            retention_duration_ms: 1,
            ..Default::default()
        },
    )?;
    let store = db.store()?;
    // The older block expired at open.
    assert_eq!(store.blocks().len(), 1);
    assert_eq!(store.open_warnings().len(), 1);
    assert!(store.open_warnings()[0].path.ends_with(name));
    drop((store, db));
    let _ = std::fs::remove_dir_all(path);
    Ok(())
}

// Replayed WAL where series `a` has a sample at 1000 and a tombstone [500, 900].
// At `v1`, `min_time == 1000` truncates [500, 900] away. Committing an in-order
// sample to another series `b` at 500 lowers the head minimum to 500; a cold
// `v1` must not pick up the tombstone when it later builds `a` (#59).
#[test]
fn cold_view_stays_isolated_when_a_commit_lowers_head_min_time() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-rs-view-min-time-decrease-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    let wal_dir = path.join("wal");
    std::fs::create_dir_all(&wal_dir)?;
    let mut wal = crate::wal_writer::WalWriter::create(
        &wal_dir,
        0,
        crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
        crate::WalCompression::None,
    )?;
    let series = crate::wal_encode::series(&[crate::WalSeries {
        reference: 1,
        labels: vec![("__name__".into(), "a".into())],
    }]);
    let samples = crate::wal_encode::floats(
        &[crate::WalSample {
            reference: 1,
            sample: crate::Sample {
                timestamp: 1000,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
        }],
        false,
    );
    let stones = crate::wal_encode::tombstones(&[crate::WalTombstone {
        reference: 1,
        min_time: 500,
        max_time: 900,
    }]);
    wal.log(&[series, samples, stones])?;
    wal.close()?;

    let db = reopen(&path)?;
    // Take `v1` without reading series `a` yet.
    let v1 = db.view()?;
    assert_eq!(v1.head_reader().min_time(), Some(1000));
    assert_eq!(v1.head_reader().max_time(), Some(1000));

    // Commit an older in-order sample to a different series `b`, lowering head min_time.
    let mut app = db.appender();
    app.append(None, &[("__name__", "b")], 500, 2.0)?;
    app.commit()?;

    // Reading `a` from `v1` now must still reflect `min_time == 1000` (no tombstones).
    let a_stones = |view: &Tsdb| -> Vec<std::ops::RangeInclusive<i64>> {
        view.head_reader()
            .series()
            .find(|s| {
                s.labels()
                    .any(|label| label.name == "__name__" && label.value == "a")
            })
            .expect("series a")
            .tombstones()
            .to_vec()
    };
    assert_eq!(a_stones(&v1), Vec::<std::ops::RangeInclusive<i64>>::new());
    assert_eq!(v1.head_reader().tombstones_total(), 0);

    // A new view sees the lowered head minimum and therefore retains [500, 900].
    let v2 = db.view()?;
    assert_eq!(v2.head_reader().min_time(), Some(500));
    assert_eq!(v2.head_reader().max_time(), Some(1000));
    assert_eq!(a_stones(&v2), vec![500..=900]);
    assert_eq!(v2.head_reader().tombstones_total(), 1);

    drop((v1, v2, db));
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Replayed WAL/WBL where series `a` has only an out-of-order sample at 600 and
// a tombstone [500, 900], leaving `time_range == None` (`min_time == i64::MAX`).
// Calling `init_time(500)` on a new appender lowers the head minimum to 500;
// a cold earlier view `v1` must stay isolated from [500, 900] (#59).
#[test]
fn cold_view_stays_isolated_when_init_time_lowers_head_min_time() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-rs-view-init-time-isolation-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    let wal_dir = path.join("wal");
    let wbl_dir = path.join("wbl");
    std::fs::create_dir_all(&wal_dir)?;
    std::fs::create_dir_all(&wbl_dir)?;
    let mut wal = crate::wal_writer::WalWriter::create(
        &wal_dir,
        0,
        crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
        crate::WalCompression::None,
    )?;
    let series = crate::wal_encode::series(&[crate::WalSeries {
        reference: 1,
        labels: vec![("__name__".into(), "a".into())],
    }]);
    let stones = crate::wal_encode::tombstones(&[crate::WalTombstone {
        reference: 1,
        min_time: 500,
        max_time: 900,
    }]);
    wal.log(&[series, stones])?;
    wal.close()?;

    let mut wbl = crate::wal_writer::WalWriter::create(
        &wbl_dir,
        0,
        crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
        crate::WalCompression::None,
    )?;
    let ooo = crate::wal_encode::floats(
        &[crate::WalSample {
            reference: 1,
            sample: crate::Sample {
                timestamp: 600,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
        }],
        false,
    );
    wbl.log(&[ooo])?;
    wbl.close()?;

    let db = Db::open_with_options(
        &path,
        DbOptions {
            out_of_order_time_window_ms: 10_000,
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;
    // Cold view before `init_time`: `time_range` is None, so [500, 900] is dropped.
    let v1 = db.view()?;
    assert_eq!(v1.head_reader().min_time(), None);

    // Trigger `init_time(500)` without committing.
    let mut app = db.appender();
    app.append(None, &[("__name__", "b")], 500, 2.0)?;

    // `v1` must still see no tombstone and keep the OOO sample at 600.
    let a_stones = |view: &Tsdb| -> Vec<std::ops::RangeInclusive<i64>> {
        view.head_reader()
            .series()
            .find(|s| {
                s.labels()
                    .any(|label| label.name == "__name__" && label.value == "a")
            })
            .expect("series a")
            .tombstones()
            .to_vec()
    };
    assert_eq!(a_stones(&v1), Vec::<std::ops::RangeInclusive<i64>>::new());
    assert_eq!(timestamps(&v1, "a")?, vec![600]);

    // A new view taken while `v1` lives sees `time_range == Some(500..=500)`
    // and therefore retains [500, 900] on `a`.
    let v2 = db.view()?;
    assert_eq!(v2.head_reader().min_time(), Some(500));
    assert_eq!(v2.head_reader().max_time(), Some(500));
    assert_eq!(a_stones(&v2), vec![500..=900]);
    assert_eq!(timestamps(&v2, "a")?, Vec::<i64>::new());

    drop((app, v1, v2, db));
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn descending_commits_preserve_minimum_once_per_view_epoch() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-rs-descending-min-epoch-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    let wal_dir = path.join("wal");
    std::fs::create_dir_all(&wal_dir)?;
    let mut wal = crate::wal_writer::WalWriter::create(
        &wal_dir,
        0,
        crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
        crate::WalCompression::None,
    )?;
    let series = crate::wal_encode::series(&[crate::WalSeries {
        reference: 1,
        labels: vec![("__name__".into(), "a".into())],
    }]);
    let samples = crate::wal_encode::floats(
        &[crate::WalSample {
            reference: 1,
            sample: crate::Sample {
                timestamp: 10_000,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
        }],
        false,
    );
    let stones = crate::wal_encode::tombstones(&[
        crate::WalTombstone {
            reference: 1,
            min_time: 1_000,
            max_time: 3_000,
        },
        crate::WalTombstone {
            reference: 1,
            min_time: 5_000,
            max_time: 7_000,
        },
    ]);
    wal.log(&[series, samples, stones])?;
    wal.close()?;

    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )?;

    let a_stones = |view: &Tsdb| -> Vec<std::ops::RangeInclusive<i64>> {
        view.head_reader()
            .series()
            .find(|s| {
                s.labels()
                    .any(|label| label.name == "__name__" && label.value == "a")
            })
            .expect("series a")
            .tombstones()
            .to_vec()
    };

    // Cold view at min_time = 10_000 sees neither tombstone.
    let v1 = db.view()?;

    // Descending commit lowers min_time repeatedly within one epoch, but scans
    // minimum-sensitive series only once.
    let _ = crate::head::live::take_minimum_preservation_scans();
    let mut app = db.appender();
    app.append(None, &[("__name__", "b1")], 8_000, 1.0)?;
    app.append(None, &[("__name__", "b2")], 6_000, 1.0)?;
    app.append(None, &[("__name__", "b3")], 5_000, 1.0)?;
    app.commit()?;
    assert_eq!(crate::head::live::take_minimum_preservation_scans(), 1);

    // Second cold view at min_time = 5_000 sees only [5_000, 7_000].
    let v2 = db.view()?;

    // Next descending commit must advance the preserved epoch for v2, again
    // scanning only once across multiple decreases.
    let mut app = db.appender();
    app.append(None, &[("__name__", "c1")], 4_000, 1.0)?;
    app.append(None, &[("__name__", "c2")], 2_000, 1.0)?;
    app.append(None, &[("__name__", "c3")], 1_000, 1.0)?;
    app.commit()?;
    assert_eq!(crate::head::live::take_minimum_preservation_scans(), 1);

    let v3 = db.view()?;
    assert_eq!(a_stones(&v1), Vec::<std::ops::RangeInclusive<i64>>::new());
    assert_eq!(a_stones(&v2), vec![5_000..=7_000]);
    assert_eq!(a_stones(&v3), vec![1_000..=3_000, 5_000..=7_000]);

    drop((v1, v2, v3, db));
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Reopening a head with `min_time == 1000`, committing an older in-order sample
// at `500` to lower `min_time`, and then calling `db.delete` on `[500, 600]`
// must delete the sample in live views as well as after reopen: `gc_cutoff`
// must lower with the head minimum rather than staying stuck at `startup_min`.
#[test]
fn live_delete_applies_after_commit_lowers_head_min_time() -> Result<()> {
    let (db, path) = open("delete-after-min-decrease")?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 1000, 1.0)?;
    app.commit()?;
    drop(db);

    let db = reopen(&path)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "b")], 500, 2.0)?;
    app.commit()?;

    db.delete(500..=600, &[Matcher::equal("__name__", "b")])?;
    assert_eq!(timestamps(&db.view()?, "b")?, Vec::<i64>::new());
    assert_eq!(timestamps(&db.view()?, "a")?, vec![1000]);

    drop(db);
    let reopened = Tsdb::open(&path)?;
    assert_eq!(timestamps(&reopened, "b")?, Vec::<i64>::new());
    assert_eq!(timestamps(&reopened, "a")?, vec![1000]);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

fn wal_snapshot(root: &std::path::Path) -> Result<Vec<(std::ffi::OsString, Vec<u8>)>> {
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(root.join("wal"))? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            entries.push((entry.file_name(), std::fs::read(entry.path())?));
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(entries)
}

// If writes fail while `Db::delete` has released `inner.state` to rewrite
// blocks on disk, `Db::delete` must still publish the rewritten blocks and then
// refuse head deletion with `state.disabled()` without logging to the WAL (#141).
#[test]
fn delete_stops_before_head_when_writes_fail_during_block_rewrite() -> Result<()> {
    let (db, path) = open("failed-during-block-rewrite")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 1);
    // Replace `chunks_head` with a file so `mmap_in_background` fails with an
    // I/O error, setting `state.failed = true` and `state.background_error`
    // while leaving the WAL writer healthy.
    let _ = std::fs::remove_dir_all(path.join("chunks_head"));
    std::fs::write(path.join("chunks_head"), b"x")?;
    let wal_before = wal_snapshot(&path)?;

    let hook_db = db.clone();
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let hook = {
        let fired = std::rc::Rc::clone(&fired);
        move |name: &str| {
            if name == "block tombstones replaced" && !fired.replace(true) {
                hook_db.mmap_in_background();
            }
        }
    };
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let error = db
        .delete(0..=4 * HOUR, &[Matcher::equal("__name__", "m")])
        .expect_err("delete must fail once writes were disabled during block rewrite");
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = None);

    assert!(fired.get(), "crash point did not run");
    assert!(matches!(error.kind(), ErrorKind::Io(_)), "{error:?}");
    assert_eq!(
        wal_snapshot(&path)?,
        wal_before,
        "head tombstones must not be logged to the WAL after state.failed is set"
    );
    // Rewritten block tombstones are already on disk and must be published,
    // while head samples remain untouched.
    let remaining = timestamps(&db.view()?, "m")?;
    assert!(
        remaining.iter().all(|&t| t >= 2 * HOUR),
        "block samples should be deleted in published store"
    );
    assert_eq!(
        remaining.len(),
        180,
        "head samples must remain untouched when head deletion is skipped"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// When a block rewrite already failed (`first_error` is `Some`) and a
// background error also disabled writes mid-delete, `Db::delete` must return
// the earlier block error without consuming `state.background_error` (#141).
#[test]
fn delete_preserves_background_error_when_block_delete_also_fails() -> Result<()> {
    let (db, path) = open("preserve-bg-error")?;
    scrape(&db, 0, 7 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 2);
    // Make the first block fail `read_discovery_meta` with NotFound before any
    // write, and make `chunks_head` fail background m-mapping on the second.
    let first_block = db.store()?.blocks()[0].path().to_path_buf();
    std::fs::remove_file(first_block.join("meta.json"))?;
    let _ = std::fs::remove_dir_all(path.join("chunks_head"));
    std::fs::write(path.join("chunks_head"), b"x")?;
    let wal_before = wal_snapshot(&path)?;

    let hook_db = db.clone();
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let hook = {
        let fired = std::rc::Rc::clone(&fired);
        move |name: &str| {
            if name == "block tombstones replaced" && !fired.replace(true) {
                hook_db.mmap_in_background();
            }
        }
    };
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let error = db
        .delete(0..=6 * HOUR, &[Matcher::equal("__name__", "m")])
        .expect_err("delete must report the first block error");
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = None);

    assert!(fired.get(), "crash point did not run");
    assert!(
        matches!(error.kind(), ErrorKind::Io(io) if io.kind() == std::io::ErrorKind::NotFound),
        "expected first block NotFound error, got {error:?}"
    );
    assert_eq!(
        wal_snapshot(&path)?,
        wal_before,
        "head tombstones must not be logged to the WAL after state.failed is set"
    );
    // The second block's on-disk tombstones were published.
    let remaining = timestamps(&db.view()?, "m")?;
    assert!(
        !remaining.iter().any(|&t| (2 * HOUR..4 * HOUR).contains(&t)),
        "second block samples should be deleted in published store"
    );
    // The unreported background error must still be delivered to the next caller.
    let mut app = db.appender();
    let next = app
        .append(None, &[("__name__", "m")], 8 * HOUR, 1.0)
        .and_then(|_| app.commit())
        .expect_err("next write must receive preserved background error");
    assert!(
        matches!(next.kind(), ErrorKind::Io(io) if io.kind() != std::io::ErrorKind::NotFound),
        "expected preserved background I/O error rather than WritesDisabled, got {next:?}"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Defensive guard: if `state.closed` is observed after reacquiring `state`,
// rewritten blocks are still published and `ErrorKind::Closed` is returned
// without touching the WAL or head (#141).
#[test]
fn delete_stops_before_head_if_closed_during_block_rewrite() -> Result<()> {
    let (db, path) = open("closed-during-block-rewrite")?;
    scrape(&db, 0, 5 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 1);
    let wal_before = wal_snapshot(&path)?;

    let hook_db = db.clone();
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let hook = {
        let fired = std::rc::Rc::clone(&fired);
        move |name: &str| {
            if name == "block tombstones replaced" && !fired.replace(true) {
                hook_db
                    .inner
                    .closed
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
    };
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let error = db
        .delete(0..=4 * HOUR, &[Matcher::equal("__name__", "m")])
        .expect_err("delete must return Closed");
    crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = None);

    assert!(fired.get(), "crash point did not run");
    assert!(matches!(error.kind(), ErrorKind::Closed), "{error:?}");
    assert_eq!(wal_snapshot(&path)?, wal_before);
    // Rewritten block tombstones were still swapped into `db_bounds.store`.
    let block = std::sync::Arc::clone(&db.inner.db_bounds_read()?.store.blocks()[0]);
    assert!(block.tombstones().total() > 0);
    // Clear `closed` before drop so `Inner::drop` closes WAL/chunks cleanly.
    db.inner
        .closed
        .store(false, std::sync::atomic::Ordering::Release);
    drop(block);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
