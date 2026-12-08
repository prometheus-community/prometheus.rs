//! A leveled compaction that fails marks its parents like Go's
//! `setCompactionFailed`, so the planner stops retrying them.

use crate::compact::CRASH_POINT;
use crate::{Block, Db, DbOptions, Result};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

fn scrape(db: &Db, from: i64, to: i64) -> Result<()> {
    let mut app = db.appender();
    for t in (from..to).step_by(30 * MINUTE as usize) {
        app.append(None, &[("__name__", "m")], t, t as f64)?;
    }
    app.commit()
}

fn set_writable(path: &Path, writable: bool) {
    let mode = if writable { 0o755 } else { 0o555 };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
}

// The published blocks by range, with the `failed` flag of their meta.json.
fn failed_flags(db: &Db) -> Result<Vec<((i64, i64), bool)>> {
    let mut out = Vec::new();
    for block in db.store()?.blocks() {
        let (meta, _) = Block::read_discovery_meta(block.path())?;
        assert_eq!(
            meta.compaction.failed,
            block.meta().compaction.failed,
            "published and on disk"
        );
        out.push(((meta.min_time, meta.max_time), meta.compaction.failed));
    }
    out.sort_unstable();
    Ok(out)
}

#[test]
fn a_failed_leveled_compaction_marks_its_parents() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-failed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            max_block_duration_ms: 6 * HOUR,
            ..Default::default()
        },
    )?;
    // Three head blocks: the planner leaves the newest alone.
    scrape(&db, 0, 9 * HOUR)?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 3);
    // A fourth makes 0..6h due. Once the head block is done, new block
    // directories can no longer be created, so the leveled one fails.
    scrape(&db, 9 * HOUR, 11 * HOUR)?;
    let root = path.clone();
    CRASH_POINT.with(|point| {
        *point.borrow_mut() = Some(Box::new(move |name: &str| {
            if name == "head chunk files truncated" {
                set_writable(&root, false);
            }
        }))
    });
    let result = db.compact();
    CRASH_POINT.with(|point| *point.borrow_mut() = None);
    set_writable(&path, true);
    if result.is_ok() {
        // Permissions do not apply, as for root: nothing to check.
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        return Ok(());
    }
    let marked = vec![
        ((0, 2 * HOUR), true),
        ((2 * HOUR, 4 * HOUR), true),
        ((4 * HOUR, 6 * HOUR), true),
        ((6 * HOUR, 8 * HOUR), false),
    ];
    assert_eq!(failed_flags(&db)?, marked);
    // The planner skips them now, and after a reopen.
    db.compact()?;
    assert_eq!(failed_flags(&db)?, marked);
    drop(db);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            max_block_duration_ms: 6 * HOUR,
            ..Default::default()
        },
    )?;
    db.compact()?;
    assert_eq!(failed_flags(&db)?, marked);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
