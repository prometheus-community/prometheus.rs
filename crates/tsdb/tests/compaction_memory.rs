//! Peak heap use of leveled compaction, measured with a counting allocator.
//!
//! This binary holds a single test: the counters are process-wide, so a
//! second test running in parallel would distort them.

use prometheus_tsdb::{Block, Db, DbOptions, Result};
use std::alloc::{GlobalAlloc, Layout, System};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

const HOUR: i64 = 3_600_000;
const MIB: usize = 1 << 20;

static CURRENT: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct Counting;

fn grow(size: usize) {
    let now = CURRENT.fetch_add(size, Ordering::Relaxed) + size;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

// SAFETY: every call forwards to `System` with the same arguments and only
// updates counters around it.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged; the caller upholds `alloc`'s contract.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            grow(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged; the caller upholds `dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) };
        CURRENT.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: forwarded unchanged; the caller upholds `realloc`'s contract.
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            CURRENT.fetch_sub(layout.size(), Ordering::Relaxed);
            grow(new_size);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn dir_bytes(path: &Path) -> Result<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(path)? {
        total += entry?.metadata()?.len();
    }
    Ok(total)
}

// Series reach the block writer one at a time, like Go's ChunkSeriesSet,
// instead of being copied into one vector first (#18). Before that change
// the merge held every chunk of the 6h block at once, so the heap grew by
// more than the block's chunk bytes plus the writer's 12 MiB of buffers.
#[test]
fn leveled_compaction_streams_series_instead_of_buffering_the_block() -> Result<()> {
    let path: PathBuf =
        std::env::temp_dir().join(format!("tsdb-rs-compaction-memory-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);

    // Four 2h blocks of noisy floats, about 9 bytes per sample, so chunks
    // dominate: the head must pass 9h for [6h, 8h) to be cut, and the
    // planner leaves the newest block alone. The default maximum block
    // duration is 2h: no leveled compaction yet.
    let options = DbOptions {
        auto_compaction: false,
        ..Default::default()
    };
    let db = Db::open_with_options(&path, options.clone())?;
    let names: Vec<String> = (0..4000).map(|i| i.to_string()).collect();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut t = 0;
    while t <= 9 * HOUR + 30_000 {
        let mut app = db.appender();
        for name in &names {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // The two top bits are clear: never NaN or infinite.
            let value = f64::from_bits(state >> 2);
            app.append(None, &[("__name__", "m"), ("s", name)], t, value)?;
        }
        app.commit()?;
        t += 30_000;
    }
    db.compact()?;
    drop(db);

    // Reopen with a 6h range: the only work left is merging [0, 6h).
    let db = Db::open_with_options(
        &path,
        DbOptions {
            max_block_duration_ms: 6 * HOUR,
            ..options
        },
    )?;
    let before = CURRENT.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    db.compact()?;
    let growth = PEAK.load(Ordering::Relaxed).saturating_sub(before);
    drop(db);

    let mut merged = None;
    for entry in std::fs::read_dir(&path)? {
        let entry = entry?;
        if !entry.path().join("meta.json").is_file() {
            continue;
        }
        let block = Block::open(entry.path())?;
        let meta = block.meta();
        if (meta.min_time, meta.max_time) == (0, 6 * HOUR) {
            merged = Some(dir_bytes(&entry.path().join("chunks"))? as usize);
        }
    }
    let chunk_bytes = merged.expect("the 6h block was written");
    assert!(chunk_bytes > 20 * MIB, "chunks {chunk_bytes}");
    // Writer buffers (8 MiB segment, 4 MiB index) plus half the chunks.
    let limit = 12 * MIB + chunk_bytes / 2;
    assert!(
        growth < limit,
        "heap grew by {growth} bytes compacting {chunk_bytes} bytes of chunks"
    );
    std::fs::remove_dir_all(&path)?;
    Ok(())
}
