//! Crash atomicity: copy the directory at every point between two on-disk
//! compaction steps, which is what a process crash there leaves, and check
//! that each copy opens with exactly the committed data, like Go.
//!
//! With `TSDB_CRASH_KEEP=DIR`, the untouched copies are kept in `DIR` so Go
//! can read them with `tools/generate-write-api-fixtures.go read`.

use crate::compact::CRASH_POINT;
use crate::{Db, DbOptions, Result, SampleValue, Tsdb};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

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

// Every directory named like a ULID, with the parents its meta lists, or
// `None` when the meta cannot be read: a partially deleted block still counts
// as a directory on disk.
fn block_dirs(dir: &Path) -> BTreeMap<String, Option<Vec<String>>> {
    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        let is_ulid = name.len() == 26 && name.bytes().all(|b| b.is_ascii_alphanumeric());
        if !is_ulid || !entry.file_type().unwrap().is_dir() {
            continue;
        }
        let parents = crate::Block::read_meta(&entry.path())
            .ok()
            .map(|(meta, _)| {
                assert_eq!(meta.ulid, name, "meta ULID of {name}");
                meta.compaction
                    .parents
                    .into_iter()
                    .map(|p| p.ulid)
                    .collect()
            });
        out.insert(name, parents);
    }
    out
}

// `<ulid>.tmp-for-deletion` directories, by the ULID their meta holds.
fn deletion_dirs(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if let Some(ulid) = name.strip_suffix(".tmp-for-deletion") {
            let (meta, _) = crate::Block::read_meta(&dir.join(&name)).unwrap();
            assert_eq!(meta.ulid, ulid, "{name}");
            out.push(meta.ulid);
        }
    }
    out
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        out_of_order_time_window_ms: 3 * HOUR,
        wal_segment_size: 32 * 1024,
        max_block_duration_ms: 6 * HOUR,
        ..Default::default()
    }
}

fn fill(db: &Db) -> Result<()> {
    let names: Vec<String> = (0..20).map(|i| i.to_string()).collect();
    let mut t = 0;
    while t < 9 * HOUR {
        let mut app = db.appender();
        for _ in 0..10 {
            for name in &names {
                app.append(None, &[("__name__", "m"), ("s", name)], t, t as f64)?;
            }
            t += MINUTE;
        }
        app.commit()?;
    }
    // Out-of-order samples inside the window, for OOO compaction.
    let mut app = db.appender();
    let mut t = 6 * HOUR + 30_000;
    while t < 8 * HOUR {
        app.append(None, &[("__name__", "m"), ("s", "late")], t, -1.0)?;
        t += 5 * MINUTE;
    }
    app.commit()?;
    Ok(())
}

#[test]
fn every_compaction_crash_point_reopens_with_the_committed_data() -> Result<()> {
    let root = std::env::temp_dir().join(format!("tsdb-rs-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data = root.join("data");
    let db = Db::open_with_options(&data, options())?;
    fill(&db)?;
    // Head compaction leaves 6h..9h in the head; a second round of samples
    // makes it compactable again and gives OOO data a block below the head.
    let expected_first = dump(&db.view()?)?;

    let points: Rc<RefCell<Vec<(String, PathBuf)>>> = Rc::default();
    let hook = {
        let points = Rc::clone(&points);
        let data = data.clone();
        let root = root.clone();
        move |name: &str| {
            let mut points = points.borrow_mut();
            let copy = root.join(format!("crash-{:02}", points.len()));
            copy_dir(&data, &copy);
            points.push((name.to_owned(), copy));
        }
    };
    CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;
    assert_eq!(dump(&db.view()?)?, expected_first);
    drop(db);

    let points = points.borrow();
    // Every step in order: a step that disappears is a crash state no longer
    // checked, and a new one must be added here on purpose.
    let names: Vec<&str> = points.iter().map(|(name, _)| name.as_str()).collect();
    let head_block = [
        "head block series selected",
        "block chunks written to its temporary directory",
        "head block written",
        "head block opened",
        "head truncate_memory mid phase 2",
        "head chunk files truncated",
    ];
    let mut wanted: Vec<&str> = head_block.repeat(3);
    wanted.extend([
        "next WAL segment created",
        "checkpoint written to its temporary directory",
        "checkpoint renamed",
        "checkpointed WAL segments deleted",
        "WBL m-map markers logged",
        "next WBL segment created",
        "out-of-order series selected",
        "block chunks written to its temporary directory",
        "out-of-order block written",
        "out-of-order blocks written",
        "head truncate_out_of_order after pass 2",
        "out-of-order head chunk files truncated",
        "block chunks written to its temporary directory",
        "leveled block written",
        "leveled block opened",
        // One per parent of the leveled block.
        "block renamed for deletion",
        "block renamed for deletion",
        "block renamed for deletion",
    ]);
    assert_eq!(names, wanted, "crash points");
    // Like Go's NewOOOCompactionHead, the m-mapped active OOO chunks are logged
    // as WBL markers before anything else happens; replay skips their samples.
    let (_, logged) = points
        .iter()
        .find(|(name, _)| name == "WBL m-map markers logged")
        .unwrap();
    let segments = crate::WalSegmentsReader::open(logged.join("wbl"))?;
    let last = crate::WalReader::new(segments)
        .map(|record| crate::decode_record(&record?))
        .last()
        .expect("WBL records")?;
    let crate::WalRecord::MmapMarkers(markers) = last else {
        panic!("last WBL record is not m-map markers: {last:?}");
    };
    assert!(
        !markers.is_empty() && markers.iter().all(|m| m.chunk_reference != 0),
        "markers: {markers:?}"
    );
    let keep = std::env::var_os("TSDB_CRASH_KEEP").map(PathBuf::from);
    for (i, (name, copy)) in points.iter().enumerate() {
        if let Some(keep) = &keep {
            copy_dir(copy, &keep.join(format!("{i:02}")));
            std::fs::write(keep.join(format!("{i:02}.point")), name).unwrap();
        }
        // The reader opens the crash state as is, without cleaning up.
        let read = root.join("read");
        let _ = std::fs::remove_dir_all(&read);
        copy_dir(copy, &read);
        assert_eq!(
            dump(&Tsdb::open(&read)?)?,
            expected_first,
            "reader after crash at {name}"
        );
        let before = block_dirs(copy);
        // Blocks are written in temporary directories and renamed, so no
        // crash leaves a ULID directory without a readable meta.
        assert!(
            before.values().all(Option::is_some),
            "partial block directory at {name}: {before:?}"
        );
        let parents: BTreeSet<&String> = before.values().flatten().flatten().collect();
        if name == "leveled block written" {
            assert!(
                before.keys().any(|ulid| parents.contains(ulid)),
                "no compacted parent left on disk at {name}: {before:?}"
            );
        }
        if name == "block renamed for deletion" {
            // Go `deleteBlocks`: a block leaves its ULID directory by a rename
            // before anything is removed, so no crash leaves a partial block.
            let deleting = deletion_dirs(copy);
            assert_eq!(deleting.len(), 1, "deletion directories: {deleting:?}");
            assert!(!before.contains_key(&deleting[0]), "{deleting:?}");
            assert!(
                !copy.join(&deleting[0]).exists(),
                "{} still on disk",
                deleting[0]
            );
        }
        // Opening for writes cleans up like Go and keeps the same data, and
        // so does the next compaction and reopen.
        let db = Db::open_with_options(copy, options())?;
        // Go `reloadBlocks` deletes every parent of a loaded block, so a crash
        // between writing a child and deleting its parents leaves no
        // overlapping blocks after the next open.
        let expected: BTreeSet<&String> = before
            .keys()
            .filter(|ulid| !parents.contains(ulid))
            .collect();
        let after = block_dirs(copy);
        assert_eq!(
            after.keys().collect::<BTreeSet<_>>(),
            expected,
            "block directories after open after crash at {name}"
        );
        let store = db.store()?;
        let loaded: BTreeSet<&String> = store
            .blocks()
            .iter()
            .map(|block| &block.meta().ulid)
            .collect();
        assert_eq!(
            loaded, expected,
            "loaded blocks after open after crash at {name}"
        );
        drop(store);
        assert_eq!(
            dump(&db.view()?)?,
            expected_first,
            "open after crash at {name}"
        );
        db.compact()?;
        assert_eq!(
            dump(&db.view()?)?,
            expected_first,
            "compact after crash at {name}"
        );
        drop(db);
        assert_eq!(
            dump(&Tsdb::open(copy)?)?,
            expected_first,
            "reopen after crash at {name}"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

// Go's truncateOOO drops only chunks m-mapped before the compaction cut.
#[test]
fn out_of_order_chunks_sealed_during_compaction_survive_truncation() -> Result<()> {
    let root = std::env::temp_dir().join(format!("tsdb-rs-ooo-seal-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let db = Db::open_with_options(&root, options())?;
    fill(&db)?;
    // One more than Go's default OutOfOrderCapMax: the first 32 are sealed.
    let late: Vec<i64> = (0..33).map(|i| 7 * HOUR + i * 1000 + 1).collect();
    let committed = Rc::new(RefCell::new(false));
    let hook = {
        let db = db.clone();
        let late = late.clone();
        let committed = Rc::clone(&committed);
        move |name: &str| {
            if name != "out-of-order blocks written" || *committed.borrow() {
                return;
            }
            *committed.borrow_mut() = true;
            let mut app = db.appender();
            for &t in &late {
                app.append(None, &[("__name__", "m"), ("s", "0")], t, -2.0)
                    .unwrap();
            }
            app.commit().unwrap();
        }
    };
    CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;
    assert!(*committed.borrow(), "out-of-order compaction did not run");
    let marker = (-2.0f64).to_bits();
    let found: Vec<i64> = dump(&db.view()?)?
        .into_iter()
        .flat_map(|(_, samples)| samples)
        .filter(|&(_, value)| value == marker)
        .map(|(t, _)| t)
        .collect();
    assert_eq!(found, late);
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[test]
fn head_compaction_keeps_a_sample_committed_below_the_head_minimum_while_waiting() -> Result<()> {
    let path =
        std::env::temp_dir().join(format!("tsdb-rs-below-head-minimum-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let options = DbOptions {
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options)?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 10_000_000, 1.0)?;
    app.commit()?;
    // Its minimum valid time is 10_000_000 - HOUR, below the head minimum.
    let mut pending = db.appender();
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 22_000_000, 2.0)?;
    app.commit()?;
    // The first head block range is [10_000_000, 14_400_000) when compaction
    // starts. The hook runs under the state lock, right before compaction
    // waits for `pending`, so the commit below lands while it waits.
    let (waiting, wait) = std::sync::mpsc::channel();
    let compaction = std::thread::spawn({
        let db = db.clone();
        move || {
            let hook = move |name: &str| {
                if name == "waiting for overlapping appenders" {
                    let _ = waiting.send(());
                }
            };
            CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
            db.compact()
        }
    });
    wait.recv_timeout(std::time::Duration::from_secs(30))
        .expect("compaction waits for the pending appender");
    // Below the first range: the block must end at range_end(6_500_000), so
    // a stale `maxt` is caught as well as a stale minimum.
    pending.append(None, &[("__name__", "b")], 6_500_000, 3.0)?;
    pending.commit()?;
    compaction.join().unwrap()?;
    let live = dump(&db.view()?)?;
    let late = live
        .iter()
        .find(|(name, _)| name.contains("\"b\""))
        .expect("series b");
    assert_eq!(late.1, vec![(6_500_000, 3.0f64.to_bits())]);
    let store = db.store()?;
    let first = store
        .blocks()
        .iter()
        .map(|block| (block.meta().min_time, block.meta().max_time))
        .min()
        .expect("head blocks");
    assert_eq!(first, (6_500_000, 7_200_000));
    drop(store);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, live);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Samples with at least one sample: a failed commit may leave its new series
// in the head, without samples.
fn samples_only(dump: Dump) -> Dump {
    dump.into_iter()
        .filter(|(_, samples)| !samples.is_empty())
        .collect()
}

// Make the next WAL segment impossible to create, so the next WAL write that
// needs a new segment fails and disables writes.
fn block_next_wal_segment(path: &Path) -> PathBuf {
    let wal = path.join("wal");
    let last = std::fs::read_dir(&wal)
        .unwrap()
        .filter_map(|entry| entry.unwrap().file_name().into_string().ok())
        .filter(|name| name.len() == 8 && name.bytes().all(|b| b.is_ascii_digit()))
        .map(|name| name.parse::<i64>().unwrap())
        .max()
        .expect("WAL segment");
    let next = wal.join(format!("{:08}", last + 1));
    std::fs::create_dir(&next).unwrap();
    next
}

// A float record larger than a 32KiB segment, so committing it rotates.
fn append_oversized(app: &mut crate::Appender, start: i64) -> Result<()> {
    for i in 0..5_000 {
        app.append(None, &[("__name__", "big")], start + i, i as f64)?;
    }
    Ok(())
}

fn failure_options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        wal_segment_size: 32 * 1024,
        ..Default::default()
    }
}

// Two samples that make the head compactable, first range [10_000_000,
// 14_400_000), and an appender opened between them, whose minimum valid time
// 10_000_000 - HOUR makes compaction wait for it.
fn compactable_head(db: &Db) -> Result<crate::Appender> {
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 10_000_000, 1.0)?;
    app.commit()?;
    let pending = db.appender();
    let mut app = db.appender();
    app.append(None, &[("__name__", "a")], 22_000_000, 2.0)?;
    app.commit()?;
    Ok(pending)
}

// Compaction left the head, the block store and the directory untouched, and
// a reopen recovers the committed samples.
fn assert_untouched(db: Db, path: &Path, obstruction: &Path, expected: &Dump) -> Result<()> {
    assert_eq!(&samples_only(dump(&db.view()?)?), expected, "head");
    assert!(db.store()?.blocks().is_empty(), "block store");
    assert!(block_dirs(path).is_empty(), "{:?}", block_dirs(path));
    assert!(deletion_dirs(path).is_empty(), "{:?}", deletion_dirs(path));
    drop(db);
    std::fs::remove_dir(obstruction).unwrap();
    let db = Db::open_with_options(path, failure_options())?;
    assert_eq!(&samples_only(dump(&db.view()?)?), expected, "reopen");
    Ok(())
}

#[test]
fn head_compaction_stops_when_an_appender_fails_the_database_while_waiting() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-fail-waiting-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(&path, failure_options())?;
    let mut pending = compactable_head(&db)?;
    let expected = samples_only(dump(&db.view()?)?);
    let (points, point) = std::sync::mpsc::channel();
    let compaction = std::thread::spawn({
        let db = db.clone();
        move || {
            let hook = move |name: &str| {
                let _ = points.send(name.to_owned());
            };
            CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
            db.compact()
        }
    });
    assert_eq!(
        point
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("compaction waits for the pending appender"),
        "waiting for overlapping appenders"
    );
    let obstruction = block_next_wal_segment(&path);
    append_oversized(&mut pending, 7_000_000)?;
    assert!(pending.commit().is_err(), "WAL rotation must fail");
    let result = compaction.join().unwrap();
    assert!(
        matches!(&result, Err(e) if matches!(e.kind(), crate::ErrorKind::WritesDisabled)),
        "{result:?}"
    );
    let later: Vec<String> = point.try_iter().collect();
    assert!(
        !later.iter().any(|name| name == "head block written"),
        "{later:?}"
    );
    assert_untouched(db, &path, &obstruction, &expected)?;
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn head_compaction_discards_its_block_when_an_appender_fails_the_database_meanwhile() -> Result<()>
{
    let path = std::env::temp_dir().join(format!("tsdb-rs-fail-written-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(&path, failure_options())?;
    drop(compactable_head(&db)?);
    let expected = samples_only(dump(&db.view()?)?);
    let obstruction: Rc<RefCell<Option<PathBuf>>> = Rc::default();
    let hook = {
        let db = db.clone();
        let path = path.clone();
        let obstruction = Rc::clone(&obstruction);
        move |name: &str| {
            if name != "head block written" || obstruction.borrow().is_some() {
                return;
            }
            assert_eq!(block_dirs(&path).len(), 1, "written head block");
            *obstruction.borrow_mut() = Some(block_next_wal_segment(&path));
            let mut app = db.appender();
            append_oversized(&mut app, 21_000_000).unwrap();
            assert!(app.commit().is_err(), "WAL rotation must fail");
        }
    };
    CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    assert!(
        matches!(&result, Err(e) if matches!(e.kind(), crate::ErrorKind::WritesDisabled)),
        "{result:?}"
    );
    let obstruction = obstruction.borrow_mut().take().expect("head block written");
    assert_untouched(db, &path, &obstruction, &expected)?;
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

// Go's `compactBlocks` stops when the head becomes compactable (`db.go:2047-2049`).
#[test]
fn leveled_compaction_stops_when_head_becomes_compactable() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-rs-leveled-abort-compactable-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    {
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                max_block_duration_ms: 2 * HOUR,
                ..Default::default()
            },
        )?;
        let mut t = 0;
        while t < 17 * HOUR {
            let mut app = db.appender();
            app.append(None, &[("__name__", "m")], t, t as f64)?;
            app.commit()?;
            t += 30 * MINUTE;
        }
        // Seven 2h blocks [0, 14h); head [14h, 17h) has span 3h (not compactable).
        db.compact()?;
        assert_eq!(db.store()?.blocks().len(), 7);
    }
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            max_block_duration_ms: 6 * HOUR,
            ..Default::default()
        },
    )?;
    // Two leveled steps are due: [0, 6h) and [6h, 12h). Make the head compactable
    // right as the first finishes so the second must abort.
    let triggered = Rc::new(RefCell::new(false));
    let hook = {
        let db = db.clone();
        let triggered = Rc::clone(&triggered);
        move |name: &str| {
            if name != "leveled block opened" || *triggered.borrow() {
                return;
            }
            *triggered.borrow_mut() = true;
            let mut app = db.appender();
            app.append(None, &[("__name__", "m")], 18 * HOUR, 18.0)
                .unwrap();
            app.commit().unwrap();
        }
    };
    CRASH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    result?;
    assert!(*triggered.borrow(), "first leveled block did not run");
    let ranges: Vec<(i64, i64, i64)> = db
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
        .collect();
    assert_eq!(
        ranges,
        [
            (0, 6 * HOUR, 2),
            (6 * HOUR, 8 * HOUR, 1),
            (8 * HOUR, 10 * HOUR, 1),
            (10 * HOUR, 12 * HOUR, 1),
            (12 * HOUR, 14 * HOUR, 1),
        ]
    );
    let expected = dump(&db.view()?)?;
    // The next compaction compacts the head and finishes the deferred leveled step.
    db.compact()?;
    let ranges: Vec<(i64, i64, i64)> = db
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
        .collect();
    assert_eq!(
        ranges,
        [
            (0, 6 * HOUR, 2),
            (6 * HOUR, 12 * HOUR, 2),
            (12 * HOUR, 14 * HOUR, 1),
            (14 * HOUR, 16 * HOUR, 1),
        ]
    );
    assert_eq!(dump(&db.view()?)?, expected);
    drop(db);
    assert_eq!(dump(&Tsdb::open(&path)?)?, expected);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
