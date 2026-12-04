//! Optional scratch and cache allocations degrade cleanly under heap pressure.

#![allow(unsafe_code)]

#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use prometheus_tsdb::{
    Block, Db, DbOptions, ErrorKind, LabelHints, Matcher, QueryOptions, Result, Tsdb,
};
use serde::Deserialize;

struct GuardedAlloc;

// Live-byte cap active when `LIVE_CAP != usize::MAX`.
static LIVE_CAP: AtomicUsize = AtomicUsize::new(usize::MAX);
static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
// Exact-size rejection active when `REJECT_SIZE != 0` or `REJECT_SIZE_ALT != 0`.
static REJECT_SIZE: AtomicUsize = AtomicUsize::new(0);
static REJECT_SIZE_ALT: AtomicUsize = AtomicUsize::new(0);
static REJECT_HITS: AtomicUsize = AtomicUsize::new(0);
// Serialize tests that install a process-wide allocation cap or rejection.
static TEST_LOCK: Mutex<()> = Mutex::new(());

fn is_rejected_size(size: usize) -> bool {
    let reject = REJECT_SIZE.load(Relaxed);
    let reject_alt = REJECT_SIZE_ALT.load(Relaxed);
    (reject != 0 && size == reject) || (reject_alt != 0 && size == reject_alt)
}

fn can_allocate(size: usize) -> bool {
    if is_rejected_size(size) {
        REJECT_HITS.fetch_add(1, Relaxed);
        return false;
    }
    let cap = LIVE_CAP.load(Relaxed);
    if cap == usize::MAX {
        return true;
    }
    let mut current = LIVE_BYTES.load(Relaxed);
    loop {
        let Some(next) = current.checked_add(size) else {
            return false;
        };
        if next > cap {
            return false;
        }
        match LIVE_BYTES.compare_exchange_weak(current, next, Relaxed, Relaxed) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
}

unsafe impl GlobalAlloc for GuardedAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !can_allocate(layout.size()) {
            return std::ptr::null_mut();
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !can_allocate(layout.size()) {
            return std::ptr::null_mut();
        }
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if is_rejected_size(new_size) {
            REJECT_HITS.fetch_add(1, Relaxed);
            return std::ptr::null_mut();
        }
        let cap = LIVE_CAP.load(Relaxed);
        if cap != usize::MAX && new_size > layout.size() {
            let delta = new_size - layout.size();
            let mut current = LIVE_BYTES.load(Relaxed);
            loop {
                let Some(next) = current.checked_add(delta) else {
                    return std::ptr::null_mut();
                };
                if next > cap {
                    return std::ptr::null_mut();
                }
                match LIVE_BYTES.compare_exchange_weak(current, next, Relaxed, Relaxed) {
                    Ok(_) => break,
                    Err(observed) => current = observed,
                }
            }
        }
        let out = unsafe { System.realloc(ptr, layout, new_size) };
        if !out.is_null() && cap != usize::MAX && new_size < layout.size() {
            LIVE_BYTES.fetch_sub(layout.size() - new_size, Relaxed);
        }
        out
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if LIVE_CAP.load(Relaxed) != usize::MAX {
            let mut current = LIVE_BYTES.load(Relaxed);
            loop {
                let next = current.saturating_sub(layout.size());
                match LIVE_BYTES.compare_exchange_weak(current, next, Relaxed, Relaxed) {
                    Ok(_) => break,
                    Err(observed) => current = observed,
                }
            }
        }
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: GuardedAlloc = GuardedAlloc;

fn with_live_cap<T>(cap: usize, f: impl FnOnce() -> T) -> T {
    LIVE_BYTES.store(0, Relaxed);
    LIVE_CAP.store(cap, Relaxed);
    let out = f();
    LIVE_CAP.store(usize::MAX, Relaxed);
    LIVE_BYTES.store(0, Relaxed);
    out
}

fn with_rejected_size<T>(size: usize, f: impl FnOnce() -> T) -> (T, usize) {
    REJECT_HITS.store(0, Relaxed);
    REJECT_SIZE.store(size, Relaxed);
    let out = f();
    REJECT_SIZE.store(0, Relaxed);
    (out, REJECT_HITS.load(Relaxed))
}

fn with_live_cap_and_rejected_sizes<T>(
    cap: usize,
    size_a: usize,
    size_b: usize,
    f: impl FnOnce() -> T,
) -> T {
    REJECT_HITS.store(0, Relaxed);
    REJECT_SIZE.store(size_a, Relaxed);
    REJECT_SIZE_ALT.store(size_b, Relaxed);
    let out = with_live_cap(cap, f);
    REJECT_SIZE.store(0, Relaxed);
    REJECT_SIZE_ALT.store(0, Relaxed);
    out
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-alloc-pressure-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Deserialize)]
struct TombstoneCase {
    name: String,
    stones: TombstoneBytes,
}

#[derive(Deserialize)]
struct TombstoneBytes {
    hex: String,
}

fn put_uvarint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push(value as u8 | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

fn encode_tombstones(reference: u64, intervals: &[(i64, i64)]) -> Vec<u8> {
    let mut entries = Vec::new();
    for &(start, end) in intervals {
        put_uvarint(&mut entries, reference);
        put_uvarint(&mut entries, ((start as u64) << 1) ^ ((start >> 63) as u64));
        put_uvarint(&mut entries, ((end as u64) << 1) ^ ((end >> 63) as u64));
    }
    let mut file = Vec::with_capacity(entries.len() + 9);
    file.extend_from_slice(&0x0130_ba30u32.to_be_bytes());
    file.push(1);
    file.extend_from_slice(&entries);
    file.extend_from_slice(&crc32c::crc32c(&entries).to_be_bytes());
    file
}

#[test]
fn tombstone_cache_does_not_starve_required_cursor_under_live_cap() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("tombstone-cap");
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tombstone-order/input");
    fs::create_dir(dir.0.join("chunks"))?;
    for name in ["index", "meta.json", "chunks/000001"] {
        fs::copy(fixture.join(name), dir.0.join(name))?;
    }
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/tombstone-order/queries.jsonl.zst")[..],
    )
    .unwrap();
    let mut stones_hex = None;
    for line in BufReader::new(decoder).lines() {
        let case: TombstoneCase = serde_json::from_str(&line?)?;
        if case.name == "case-6" {
            stones_hex = Some(case.stones.hex);
            break;
        }
    }
    let stones = support::unhex(&stones_hex.expect("case-6 present in tombstone fixture"));
    fs::write(dir.0.join("tombstones"), &stones)?;

    let block = Block::open(&dir.0)?;
    let series = block
        .index()
        .series()
        .map(|row| row.unwrap().reference)
        .find(|&reference| !block.tombstones().get(reference).is_empty())
        .expect("case-6 has tombstoned series");
    let expected: Vec<i64> = block
        .samples(series, i64::MIN..i64::MAX)?
        .map(|sample| Ok(sample?.timestamp))
        .collect::<Result<_>>()?;
    assert_eq!(expected.len(), 5);

    // Under a 430-byte live allocation cap during `Block::samples`
    // construction, and under a 1,200-byte live cap held through the first
    // `next()` (buffered chunk read + decoder), `QueryIntervals` must add zero
    // heap scratch so neither `Box::new` nor the chunk read can be starved.
    let samples = with_live_cap(430, || block.samples(series, i64::MIN..i64::MAX))?;
    let actual: Vec<i64> = samples
        .map(|sample| Ok(sample?.timestamp))
        .collect::<Result<_>>()?;
    assert_eq!(actual, expected);

    let first = with_live_cap(1_200, || -> Result<i64> {
        let mut samples = block.samples(series, i64::MIN..i64::MAX)?;
        Ok(samples.next().expect("surviving sample")?.timestamp)
    })?;
    assert_eq!(first, expected[0]);

    // Also test a larger buffered chunk (~800 bytes) with reversed tombstones
    // attached to the generated series reference under a 1,200-byte live cap
    // held through the first `next()`.
    let dense_dir = TempDir::new("tombstone-dense");
    let db = Db::open_with_options(
        &dense_dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    for i in 0..100i64 {
        let mut app = db.appender();
        app.append(
            None,
            &[("__name__", "dense")],
            i * 70_000,
            (i as f64) * 1.123_456_789 + ((i * 7) % 13) as f64,
        )?;
        app.commit()?;
    }
    let mut app = db.appender();
    app.append(None, &[("__name__", "dense")], 4 * 3_600_000, 1.0)?;
    app.commit()?;
    db.compact()?;
    drop(db);
    let tsdb = Tsdb::open(&dense_dir.0)?;
    let block_dir = tsdb.store().blocks()[0].path().to_path_buf();
    let target_ref = tsdb.store().blocks()[0]
        .index()
        .series()
        .next()
        .unwrap()?
        .reference;
    drop(tsdb);
    // Reversed interval [21, 6] plus [13, 23] forces noncanonical QueryIntervals.
    let dense_stones = encode_tombstones(target_ref.get(), &[(21, 6), (13, 23)]);
    fs::write(block_dir.join("tombstones"), &dense_stones)?;
    let dense_block = Block::open(&block_dir)?;
    let dense_series = dense_block.index().series().next().unwrap()?.reference;
    assert_eq!(dense_series, target_ref);
    assert_eq!(dense_block.tombstones().get(dense_series).len(), 2);
    let payload_len = dense_block
        .chunks(dense_series, i64::MIN..i64::MAX)?
        .next()
        .expect("dense chunk")?
        .chunk
        .bytes()
        .len();
    assert!(
        payload_len >= 800,
        "expected buffered chunk payload >= 800 bytes, got {payload_len}"
    );
    let dense_expected = dense_block
        .samples(dense_series, i64::MIN..i64::MAX)?
        .next()
        .expect("dense surviving sample")?
        .timestamp;
    let dense_first = with_live_cap(1_200, || -> Result<i64> {
        let mut samples = dense_block.samples(dense_series, i64::MIN..i64::MAX)?;
        Ok(samples.next().expect("dense surviving sample")?.timestamp)
    })?;
    assert_eq!(dense_first, dense_expected);
    Ok(())
}

#[test]
fn head_small_candidate_set_skips_broad_postings_heap_for_both_limit_modes() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("broad-head");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    for i in 0..512usize {
        let id = format!("{i:04}");
        let group = if i % 2 == 0 { "match" } else { "other" };
        app.append(
            None,
            &[("__name__", "m"), ("group", group), ("id", &id)],
            10,
            1.0,
        )?;
    }
    app.commit()?;
    drop(db);

    let tsdb = Tsdb::open(&dir.0)?;
    let index = tsdb.head_reader().index();
    let matchers = [Matcher::regex("id", ".+")?];
    // Building the union heap for 512 distinct `id` postings requests a 12 KiB
    // Vec<Reverse<(u64, usize, usize)>> (512 * 24 bytes). Neither limit mode
    // should even attempt that allocation for a 2-value candidate set.
    let heap_bytes = 512 * 24;
    for limit_smallest in [true, false] {
        let hints = LabelHints {
            limit: 1,
            limit_smallest,
        };
        let (result, hits) = with_rejected_size(heap_bytes, || {
            index.label_values_with_matchers("group", &matchers, hints)
        });
        assert_eq!(result?, ["match"]);
        assert_eq!(
            hits, 0,
            "limit_smallest={limit_smallest} should not allocate the broad postings heap"
        );
    }
    Ok(())
}

#[test]
fn index_label_names_for_nine_labels_fits_within_result_budget() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("nine-labels");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let labels = [
        ("__name__", "m"),
        ("a", "v"),
        ("b", "v"),
        ("c", "v"),
        ("d", "v"),
        ("e", "v"),
        ("f", "v"),
        ("g", "v"),
        ("h", "v"),
    ];
    for t in (5i64..=4 * 3_600_000).step_by(60_000) {
        let mut app = db.appender();
        app.append(None, &labels, t, 1.0)?;
        app.commit()?;
    }
    db.compact()?;
    drop(db);

    let tsdb = Tsdb::open(&dir.0)?;
    let block = &tsdb.store().blocks()[0];
    let series = block.index().series().next().unwrap()?.reference;
    // Under a 280-byte live cap (enough for the 144-byte output Vec<&str> but
    // not a simultaneous 160-byte HashSet + 144-byte result), `label_names_for`
    // must still return all 9 sorted label names without scratch allocations.
    let names = with_live_cap(280, || block.index().label_names_for([series]))?;
    assert_eq!(names, ["__name__", "a", "b", "c", "d", "e", "f", "g", "h"]);

    // Matched `Querier::label_names` must also fit inside a 384-byte live cap
    // without holding a HashSet + sorted position Vec alongside the output.
    let querier = block.querier(i64::MIN..i64::MAX)?;
    let matchers = [Matcher::equal("__name__", "m")];
    let matched_names = with_live_cap(384, || querier.label_names(&matchers))?;
    assert_eq!(
        matched_names,
        ["__name__", "a", "b", "c", "d", "e", "f", "g", "h"]
    );
    Ok(())
}

#[test]
fn index_label_names_for_thirty_four_labels_fits_in_1024_bytes() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("thirty-four-labels");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let owned: Vec<(String, String)> = std::iter::once(("__name__".to_owned(), "m".to_owned()))
        .chain((0..33).map(|i| (format!("l{i:02}"), "v".to_owned())))
        .collect();
    let labels: Vec<(&str, &str)> = owned
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    for t in (5i64..=4 * 3_600_000).step_by(60_000) {
        let mut app = db.appender();
        app.append(None, &labels, t, 1.0)?;
        app.commit()?;
    }
    db.compact()?;
    drop(db);

    let tsdb = Tsdb::open(&dir.0)?;
    let block = &tsdb.store().blocks()[0];
    let series = block.index().series().next().unwrap()?.reference;
    let names = with_live_cap(1_024, || block.index().label_names_for([series]))?;
    assert_eq!(names.len(), 34);
    assert_eq!(names[0], "__name__");
    assert_eq!(names[33], "l32");
    Ok(())
}

#[test]
fn head_unlimited_label_values_streams_without_buffering_refs() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("unlimited-head-values");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    for i in 0..40usize {
        let id = format!("id{i:02}");
        app.append(
            None,
            &[("__name__", "m"), ("id", &id), ("job", "common")],
            10,
            1.0,
        )?;
    }
    app.commit()?;
    drop(db);

    let tsdb = Tsdb::open(&dir.0)?;
    let querier = tsdb.querier(0..100)?;
    let matchers = [Matcher::equal("job", "common")];
    let values = with_live_cap(1_400, || querier.label_values("id", &matchers))?;
    assert_eq!(values.len(), 40);
    assert_eq!(values[0], "id00");
    assert_eq!(values[39], "id39");

    // Limited ordered head values (limit: 40) must also stream so no reference
    // buffer starves growing output under a 1,040-byte live cap.
    let hints = LabelHints {
        limit: 40,
        limit_smallest: true,
    };
    let limited = with_live_cap(1_040, || {
        querier.label_values_with_hints("id", &matchers, hints)
    })?;
    assert_eq!(limited.len(), 40);
    assert_eq!(limited[0], "id00");
    assert_eq!(limited[39], "id39");
    Ok(())
}

#[test]
fn head_label_names_for_single_series_fits_in_90_bytes() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("head-single-label-name");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 10, 1.0)?;
    app.commit()?;
    drop(db);

    let tsdb = Tsdb::open(&dir.0)?;
    let index = tsdb.head_reader().index();
    let reference = index.all_postings().next().expect("head series");
    let names = with_live_cap(90, || index.label_names_for([reference]))?;
    assert_eq!(names, ["__name__"]);
    let matched_names = with_live_cap(90, || {
        index.label_names_with_matchers(&[Matcher::equal("__name__", "m")])
    })?;
    assert_eq!(matched_names, ["__name__"]);
    Ok(())
}

#[test]
fn head_union_matchers_stay_within_2400_bytes() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("head-union-matchers");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    for i in 0..40usize {
        let id = format!("id{i:02}");
        let label = format!("l{i:02}");
        app.append(
            None,
            &[
                ("__name__", "m"),
                ("id", &id),
                ("job", "common"),
                ("shard", &id),
                (&label, "x"),
            ],
            10,
            1.0,
        )?;
    }
    app.commit()?;
    drop(db);

    let tsdb = Tsdb::open(&dir.0)?;
    let index = tsdb.head_reader().index();
    let id_nonempty = [Matcher::regex("id", ".+")?];
    let shard_nonempty = [Matcher::regex("shard", ".+")?];
    let job_common = [Matcher::equal("job", "common")];

    let names = with_live_cap(2_400, || index.label_names_with_matchers(&id_nonempty))?;
    assert_eq!(names.len(), 44);
    for (limit, limit_smallest) in [(40, false), (40, true), (0, true)] {
        let hints = LabelHints {
            limit,
            limit_smallest,
        };
        let values = with_live_cap(2_400, || {
            index.label_values_with_matchers("id", &shard_nonempty, hints)
        })?;
        assert_eq!(values.len(), 40);
    }
    // Exact equality matcher with arbitrary limit=40 must fit inside 800/1040 bytes.
    let arbitrary = LabelHints {
        limit: 40,
        limit_smallest: false,
    };
    let exact_values = with_live_cap(1_040, || {
        index.label_values_with_matchers("id", &job_common, arbitrary)
    })?;
    assert_eq!(exact_values.len(), 40);
    Ok(())
}

#[test]
fn cold_view_label_names_and_sorted_postings_stay_within_heap_caps() -> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("cold-view-discovery-and-sort");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let count = 128usize;
    let mut app = db.appender();
    for i in 0..count {
        let id = format!("{i:04}");
        app.append(
            None,
            &[("__name__", "m"), ("id", &id), ("job", "common")],
            10,
            1.0,
        )?;
    }
    app.commit()?;
    // Warm the writer's per-series cache, then drop the warm view so the next
    // view has cold LazyCells while the writer builds nothing new.
    {
        let warm = db.view()?;
        assert_eq!(warm.head_reader().series().count(), count);
    }

    let cold = db.view()?;
    // Prefetching uses stack scratch, never allocating a 32-element Vec<BuiltSeries>
    // (32 * 3 words = 768 bytes on 64-bit) on the heap.
    let batch_scratch = 32 * 3 * std::mem::size_of::<usize>();
    let (stale, hits) = with_rejected_size(batch_scratch, || cold.head_reader().num_stale_series());
    assert_eq!(stale, 0);
    assert_eq!(hits, 0);

    // sorted_postings keeps one word per candidate and reuses its sort buffer
    // in place on 64-bit targets (1 KiB live cap for 128 references), building
    // no lazy series on a cold view.
    let cold_sort = db.view()?;
    let sort_index = cold_sort.head_reader().index();
    let in_place = std::mem::size_of::<usize>() == std::mem::size_of::<u64>();
    let sort_cap = if in_place {
        count * std::mem::size_of::<u64>()
    } else {
        count * (std::mem::size_of::<usize>() + std::mem::size_of::<u64>())
    };
    let sorted = with_live_cap(sort_cap, || {
        sort_index.sorted_postings(sort_index.all_postings())
    })?;
    assert_eq!(sorted.len(), count);
    if in_place {
        let (sorted_no_double, double_hits) =
            with_rejected_size(count * 2 * std::mem::size_of::<usize>(), || {
                sort_index.sorted_postings(sort_index.all_postings())
            });
        assert_eq!(sorted_no_double?.len(), count);
        assert_eq!(double_hits, 0);
    }

    // On a cold 96-series view under tight live caps, step-by-step iterator
    // reads, smallest-value HeadAnchor::None discovery, matched querier
    // discovery with max_memory_bytes, and label_names_for/with_matchers with
    // rejected result allocations all stay incremental instead of materializing
    // a 32-series batch before returning or failing.
    let dir_short = TempDir::new("cold-view-short-circuit");
    let db_short = Db::open_with_options(
        &dir_short.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app_short = db_short.appender();
    for i in (0..96usize).rev() {
        let id = format!("{i:05}");
        let job = if i == 95 || i == 0 { "bad" } else { "common" };
        app_short.append(
            None,
            &[("__name__", "m"), ("id", &id), ("job", job)],
            10,
            1.0,
        )?;
    }
    app_short.commit()?;

    let cold_iter = db_short.view()?;
    let (first_ref, second_ref) = with_live_cap(8 * 1024, || {
        let mut iter = cold_iter.head_reader().series();
        let first = iter.next().expect("first series").reference().get();
        let second = iter.next().expect("second series").reference().get();
        (first, second)
    });
    assert_ne!(first_ref, second_ref);

    let cold_values = db_short.view()?;
    let smallest = with_live_cap(8 * 1024, || {
        cold_values
            .head_reader()
            .index()
            .label_values_with_matchers(
                "__name__",
                &[Matcher::not_equal("job", "bad")],
                LabelHints {
                    limit: 1,
                    limit_smallest: true,
                },
            )
    })?;
    assert_eq!(smallest, ["m"]);

    let limit_opts = QueryOptions {
        max_memory_bytes: Some(1),
        ..Default::default()
    };
    let matcher = [Matcher::equal("__name__", "m")];

    let cold_q_names = db_short.view()?;
    let q_names = cold_q_names
        .querier(0..20)?
        .with_options(limit_opts.clone());
    let err = with_live_cap(8 * 1024, || q_names.label_names(&matcher)).unwrap_err();
    assert!(matches!(
        err.kind(),
        ErrorKind::LimitExceeded {
            resource: "memory bytes",
            limit: 1,
        }
    ));

    let cold_q_values = db_short.view()?;
    let q_values = cold_q_values.querier(0..20)?.with_options(limit_opts);
    let err = with_live_cap(10 * 1024, || q_values.label_values("id", &matcher)).unwrap_err();
    assert!(matches!(
        err.kind(),
        ErrorKind::LimitExceeded {
            resource: "memory bytes",
            limit: 1,
        }
    ));

    let name_slot = std::mem::size_of::<&str>();
    let cold_names_for = db_short.view()?;
    let idx_names_for = cold_names_for.head_reader().index();
    let first_posting = idx_names_for.all_postings().next().expect("first posting");
    assert!(idx_names_for.series(first_posting).is_some());
    let err = with_live_cap_and_rejected_sizes(8 * 1024, name_slot, 4 * name_slot, || {
        idx_names_for.label_names_for(idx_names_for.all_postings())
    })
    .unwrap_err();
    assert!(matches!(err.kind(), ErrorKind::AllocationFailed));

    let cold_names_matchers = db_short.view()?;
    let idx_names_matchers = cold_names_matchers.head_reader().index();
    let err = with_live_cap_and_rejected_sizes(8 * 1024, name_slot, 4 * name_slot, || {
        idx_names_matchers.label_names_with_matchers(&[Matcher::not_equal("job", "bad")])
    })
    .unwrap_err();
    assert!(matches!(err.kind(), ErrorKind::AllocationFailed));
    Ok(())
}

// If `LiveHead::add_tombstones` fails after `Db::delete` has already logged the
// tombstone record to the WAL, writes must be disabled (`state.failed = true`)
// so later writes fail and shutdown skips writing a stale chunk snapshot (#141).
#[test]
fn delete_add_tombstones_allocation_failure_disables_writes_and_skips_shutdown_snapshot()
-> Result<()> {
    let _guard = TEST_LOCK.lock().unwrap();
    let dir = TempDir::new("delete-add-tombstones-oom");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;

    let mut app = db.appender();
    for i in 0..=512i64 {
        app.append(None, &[("__name__", "m")], i * 2, i as f64)?;
    }
    app.commit()?;

    // Add 256 non-adjacent tombstones so `series.tombstones` reaches capacity
    // 256 (grown via `workspace.slot`: 4 -> 8 -> ... -> 256).
    let matcher = [Matcher::equal("__name__", "m")];
    for i in 0..256i64 {
        let t = i * 2;
        db.delete(t..=t, &matcher)?;
    }

    let wal_before = fs::metadata(dir.0.join("wal/00000000"))?.len();
    // Next tombstone triggers `try_reserve_exact(256)` on `Vec<RangeInclusive<i64>>`,
    // reallocating to 512 entries.
    let target_alloc = 512 * std::mem::size_of::<std::ops::RangeInclusive<i64>>();
    let (result, hits) = with_rejected_size(target_alloc, || db.delete(512..=512, &matcher));
    let err = result.expect_err("add_tombstones growth must fail with AllocationFailed");
    assert!(hits >= 1, "expected rejected tombstone growth allocation");
    assert!(matches!(err.kind(), ErrorKind::AllocationFailed), "{err:?}");

    // Confirm the WAL record was logged before `add_tombstones` failed.
    let wal_after = fs::metadata(dir.0.join("wal/00000000"))?.len();
    assert!(
        wal_after > wal_before,
        "WAL must have grown before add_tombstones failed (before={wal_before}, after={wal_after})"
    );

    // Writes must now be disabled because WAL and in-memory head diverged.
    let mut app = db.appender();
    let write_err = app
        .append(None, &[("__name__", "m")], 2000, 1.0)
        .and_then(|_| app.commit())
        .expect_err("writes must be disabled after post-WAL add_tombstones failure");
    assert!(
        matches!(write_err.kind(), ErrorKind::WritesDisabled),
        "{write_err:?}"
    );

    // Clean shutdown must skip writing a chunk snapshot when `state.failed` is set.
    db.close()?;
    let snapshots: Vec<_> = fs::read_dir(&dir.0)?
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("chunk_snapshot."))
        })
        .collect();
    assert!(
        snapshots.is_empty(),
        "shutdown must not write a chunk snapshot after post-WAL add_tombstones failure"
    );

    // Reopening replays the WAL, so the WAL-logged tombstone at 512 takes effect.
    let reopened = Tsdb::open(&dir.0)?;
    let query = reopened.querier(i64::MIN..i64::MAX)?;
    let mut kept = Vec::new();
    for series in query.select(&matcher)? {
        for sample in series?.samples()? {
            kept.push(sample?.timestamp);
        }
    }
    assert!(
        !kept.contains(&512),
        "reopened DB must observe WAL-logged tombstone at 512"
    );
    assert!(kept.contains(&514));
    Ok(())
}
