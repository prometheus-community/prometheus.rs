//! Allocations and open files driven by untrusted input stay bounded.

use std::{
    fs,
    io::{self, Read},
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use benchfmt::CountingAlloc;
use prometheus_tsdb::{
    Db, DbOptions, ErrorKind, Index, LabelHints, MergeQuerier, ReplayOptions, Result, Tsdb,
    WalSample, WalSegmentsReader,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

/// Held by tests that open files, so open file counts are not disturbed.
static FILES: Mutex<()> = Mutex::new(());

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-bounded-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn wal_frame(record: &[u8]) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&(record.len() as u16).to_be_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(record).to_be_bytes());
    bytes.extend_from_slice(record);
    bytes
}

fn section(payload: &[u8], bytes: &mut Vec<u8>) -> usize {
    let offset = bytes.len();
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(&crc32c::crc32c(payload).to_be_bytes());
    offset
}

/// An index whose symbol table claims one symbol per remaining byte.
fn index_with_claimed_symbols(count: usize) -> Vec<u8> {
    let mut bytes = 0xbaaa_d700u32.to_be_bytes().to_vec();
    bytes.push(2);
    let mut payload = (count as u32).to_be_bytes().to_vec();
    // Each zero byte is a valid empty symbol; the second one is a duplicate.
    payload.resize(4 + count, 0);
    let symbols = section(&payload, &mut bytes);
    let mut toc = Vec::new();
    for offset in [symbols, 0, 0, 0, 0, 0] {
        toc.extend_from_slice(&(offset as u64).to_be_bytes());
    }
    bytes.extend_from_slice(&toc);
    bytes.extend_from_slice(&crc32c::crc32c(&toc).to_be_bytes());
    bytes
}

#[test]
fn index_symbol_count_does_not_drive_allocation() {
    let count = 1 << 20;
    let bytes = index_with_claimed_symbols(count);
    let before = ALLOC.snapshot();
    let result = Index::from_bytes(bytes);
    let allocated = before.delta_to(ALLOC.snapshot()).bytes;
    assert!(matches!(
        result.as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::InvalidData("index symbols are not sorted"))
    ));
    // One `Range<usize>` per claimed symbol would be 16 bytes per input byte.
    assert!(
        allocated < count as u64,
        "allocated {allocated} bytes for a {count} byte symbol table"
    );
}

#[cfg(target_os = "linux")]
fn open_files() -> usize {
    // The directory handle itself is counted every time.
    fs::read_dir("/proc/self/fd").unwrap().count()
}

#[cfg(target_os = "linux")]
#[test]
fn segment_readers_keep_one_segment_open() {
    use prometheus_tsdb::WalReader;
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let segments = 64;
    for index in 0..segments {
        let record = [200, index as u8];
        fs::write(dir.0.join(format!("{index:08}")), wal_frame(&record)).unwrap();
    }
    let base = open_files();
    let reader = WalSegmentsReader::open(&dir.0).unwrap();
    let opened = open_files();
    assert!(
        opened <= base + 1,
        "{} files open after building the reader",
        opened - base
    );
    let mut records = 0;
    let mut peak = opened;
    for record in WalReader::new(reader) {
        assert_eq!(record.unwrap(), [200, records as u8]);
        records += 1;
        peak = peak.max(open_files());
    }
    assert_eq!(records, segments);
    assert!(peak <= base + 1, "{} files open while reading", peak - base);
    assert_eq!(open_files(), base);
}

/// One samples record for an unknown series, decoded into `count` samples.
fn unknown_samples_record(count: usize) -> Vec<u8> {
    let mut record = vec![2];
    record.extend_from_slice(&7u64.to_be_bytes());
    record.extend_from_slice(&0u64.to_be_bytes());
    for _ in 0..count {
        // Zero reference and timestamp deltas, then the float bits.
        record.extend_from_slice(&[0, 0]);
        record.extend_from_slice(&1f64.to_bits().to_be_bytes());
    }
    record
}

#[test]
fn decoded_replay_records_are_charged_to_head_bytes() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    fs::create_dir(dir.0.join("wal")).unwrap();
    // 3,000 samples fit one 32 KiB page but decode to well over 64 KiB.
    fs::write(
        dir.0.join("wal/00000000"),
        wal_frame(&unknown_samples_record(3000)),
    )
    .unwrap();
    let open = |limit| {
        Tsdb::open_with_options(
            &dir.0,
            ReplayOptions {
                max_head_bytes: limit,
                ..ReplayOptions::default()
            },
        )
    };
    for limit in [None, Some(1 << 20)] {
        let db = open(limit).unwrap();
        assert_eq!(db.replay_stats().wal_records, 1);
    }
    let limit = 64 * 1024;
    let error = match open(Some(limit)) {
        Ok(_) => panic!("a decoded record above max_head_bytes was accepted"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.kind(),
            ErrorKind::LimitExceeded {
                resource: "head bytes",
                limit: l,
            } if *l == limit
        ),
        "{error:?}"
    );
}

/// Reads `reader` with small buffers until it ends or fails.
fn read_until_error(reader: &mut WalSegmentsReader) -> (Vec<u8>, Option<io::Error>) {
    let mut bytes = Vec::new();
    let mut buf = [0; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return (bytes, None),
            Ok(count) => bytes.extend_from_slice(&buf[..count]),
            Err(error) => return (bytes, Some(error)),
        }
    }
}

/// `frame` padded with zeros to the end of its 32 KiB page.
fn padded(frame: &[u8]) -> Vec<u8> {
    let mut bytes = frame.to_vec();
    bytes.resize(32 * 1024, 0);
    bytes
}

#[test]
fn segment_open_errors_can_be_retried() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let first = wal_frame(&[200, 0]);
    let second = wal_frame(&[200, 1]);
    fs::write(dir.0.join("00000000"), &first).unwrap();
    fs::write(dir.0.join("00000001"), &second).unwrap();
    let mut reader = WalSegmentsReader::open(&dir.0).unwrap();
    fs::remove_file(dir.0.join("00000001")).unwrap();
    let (bytes, error) = read_until_error(&mut reader);
    assert_eq!(bytes, padded(&first));
    assert_eq!(error.unwrap().kind(), io::ErrorKind::NotFound);
    // A retry fails the same way instead of losing the segment.
    let (bytes, error) = read_until_error(&mut reader);
    assert!(bytes.is_empty());
    assert_eq!(error.unwrap().kind(), io::ErrorKind::NotFound);
    // Once the segment is back, reading resumes with it.
    fs::write(dir.0.join("00000001"), &second).unwrap();
    let (bytes, error) = read_until_error(&mut reader);
    assert!(error.is_none(), "{error:?}");
    assert_eq!(bytes, padded(&second));
    assert_eq!(reader.segment(), Some(1));
}

/// One series record declaring `count` series with `width` byte label values.
fn series_record(count: u64, width: usize) -> Vec<u8> {
    let mut record = vec![1];
    for reference in 1..=count {
        record.extend_from_slice(&reference.to_be_bytes());
        record.push(2);
        let value = format!("{reference:0width$}");
        for (name, value) in [("__name__", "m"), ("i", value.as_str())] {
            record.push(name.len() as u8);
            record.extend_from_slice(name.as_bytes());
            record.push(value.len() as u8);
            record.extend_from_slice(value.as_bytes());
        }
    }
    record
}

/// Opens `dir` with a WAL made of `records` in one segment.
fn open_wal(dir: &Directory, records: &[Vec<u8>], limit: Option<usize>) -> Result<Tsdb> {
    let wal = dir.0.join("wal");
    let _ = fs::remove_dir_all(&wal);
    fs::create_dir(&wal).unwrap();
    let bytes: Vec<u8> = records
        .iter()
        .flat_map(|record| wal_frame(record))
        .collect();
    fs::write(wal.join("00000000"), bytes).unwrap();
    Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            max_head_bytes: limit,
            ..ReplayOptions::default()
        },
    )
}

/// The smallest head budget that replays `records`.
fn smallest_budget(dir: &Directory, records: &[Vec<u8>]) -> usize {
    let (mut low, mut high) = (0, 64 << 20);
    assert!(open_wal(dir, records, Some(high)).is_ok());
    while low < high {
        let middle = low + (high - low) / 2;
        match open_wal(dir, records, Some(middle)) {
            Ok(_) => high = middle,
            Err(_) => low = middle + 1,
        }
    }
    low
}

#[test]
fn retained_workspace_and_decoded_records_share_the_head_budget() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let series = series_record(20, 64);
    let samples = unknown_samples_record(3000);
    let alone = smallest_budget(&dir, std::slice::from_ref(&series))
        .max(smallest_budget(&dir, std::slice::from_ref(&samples)));
    let records = [series, samples];
    // Each record fits on its own, but not next to the other one's workspace.
    let error = match open_wal(&dir, &records, Some(alone)) {
        Ok(_) => panic!("replay exceeded max_head_bytes"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.kind(),
            ErrorKind::LimitExceeded {
                resource: "head bytes",
                limit,
            } if *limit == alone
        ),
        "{error:?}"
    );
    let both = smallest_budget(&dir, &records);
    assert!(both > alone, "{both} <= {alone}");
}

#[test]
fn budgeted_replay_decodes_on_the_replaying_thread() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let records = [unknown_samples_record(3000)];
    let allocated = |limit| {
        let before = ALLOC.snapshot();
        open_wal(&dir, &records, limit).unwrap();
        before.delta_to(ALLOC.snapshot()).bytes
    };
    let threaded = allocated(None);
    let budgeted = allocated(Some(1 << 20));
    // `CountingAlloc` counts this thread only. Decoding here charges each
    // record before the next one is decoded; a helper thread could decode
    // ahead of the budget.
    let decoded = (3000 * size_of::<WalSample>()) as u64;
    assert!(
        budgeted >= threaded + decoded,
        "budgeted replay allocated {budgeted} bytes on this thread, unbudgeted {threaded}"
    );
}

#[test]
fn label_values_compact_sorts_in_place() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir1 = Directory::new();
    let dir2 = Directory::new();
    let opts = DbOptions {
        auto_compaction: false,
        ..Default::default()
    };
    let db1 = Db::open_with_options(&dir1.0, opts.clone()).unwrap();
    let db2 = Db::open_with_options(&dir2.0, opts).unwrap();
    let mut app1 = db1.appender();
    let mut app2 = db2.appender();
    // Two disjoint sorted runs of 2048 distinct values (4096 total).
    for i in 0..2048 {
        let low = format!("{i:04}");
        let high = format!("{:04}", 2048 + i);
        app1.append(None, &[("__name__", "m"), ("v", &low)], 10, 1.0)
            .unwrap();
        app2.append(None, &[("__name__", "m"), ("v", &high)], 10, 1.0)
            .unwrap();
    }
    app1.commit().unwrap();
    app2.commit().unwrap();
    let view1 = db1.view().unwrap();
    let view2 = db2.view().unwrap();
    // Warm lazy head indexes before measuring discovery allocations.
    assert_eq!(
        view1
            .querier(0..100)
            .unwrap()
            .label_values("v", &[])
            .unwrap()
            .len(),
        2048
    );
    assert_eq!(
        view2
            .querier(0..100)
            .unwrap()
            .label_values("v", &[])
            .unwrap()
            .len(),
        2048
    );
    let measure = |reverse: bool| {
        let q1 = view1.querier(0..100).unwrap();
        let q2 = view2.querier(0..100).unwrap();
        let merged = if reverse {
            MergeQuerier::new([q2.into(), q1.into()])
        } else {
            MergeQuerier::new([q1.into(), q2.into()])
        };
        let before = ALLOC.snapshot();
        let values = merged.label_values("v", &[]).unwrap();
        let allocated = before.delta_to(ALLOC.snapshot()).bytes;
        assert_eq!(values.len(), 4096);
        assert!(values.windows(2).all(|w| w[0] < w[1]));
        allocated
    };
    let ordered = measure(false);
    let reversed = measure(true);
    // Stable Vec::sort() merges two 2048-element runs with a >= 32 KiB scratch buffer;
    // sort_unstable() sorts in place with no extra allocation.
    assert!(
        reversed <= ordered + 4096,
        "merging reversed runs allocated {reversed} bytes vs {ordered} ordered"
    );
}

#[test]
fn limited_block_label_names_does_not_allocate_all_names() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )
    .unwrap();
    let mut app = db.appender();
    for i in 0..2048 {
        let label = format!("label_{i:04}");
        app.append(None, &[("__name__", "m"), (&label, "1")], 0, 1.0)
            .unwrap();
    }
    // Advance head past 3 hours so compact() writes a block for [0, 2h).
    app.append(None, &[("__name__", "m")], 4 * 3_600_000, 1.0)
        .unwrap();
    app.commit().unwrap();
    db.compact().unwrap();
    let store = db.store().unwrap();
    let block = &store.blocks()[0];
    let querier = block.querier(0..3_600_000).unwrap();
    let hints = LabelHints {
        limit: 1,
        ..Default::default()
    };
    let before = ALLOC.snapshot();
    let names = querier.label_names_with_hints(&[], hints).unwrap();
    let allocated = before.delta_to(ALLOC.snapshot()).bytes;
    assert_eq!(names.len(), 1);
    // An eager Vec<&str> over all 2049 names would allocate >= 32 KiB.
    assert!(
        allocated < 4096,
        "limit-1 label_names allocated {allocated} bytes"
    );
}

#[test]
fn checkpoint_min_valid_time_obeys_max_record_bytes() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let checkpoint = dir.0.join("wal/checkpoint.00000000");
    fs::create_dir_all(&checkpoint).unwrap();
    // Write a 2 MiB multi-fragment record as the first checkpoint record.
    let payload = vec![200u8; 2 * 1024 * 1024];
    let mut segment = Vec::new();
    let mut offset = 0usize;
    let mut first = true;
    while offset < payload.len() {
        let take = (payload.len() - offset).min(30 * 1024);
        let last = offset + take == payload.len();
        let kind = match (first, last) {
            (true, true) => 1u8,
            (true, false) => 2u8,
            (false, false) => 3u8,
            (false, true) => 4u8,
        };
        let slice = &payload[offset..offset + take];
        segment.push(kind);
        segment.extend_from_slice(&(slice.len() as u16).to_be_bytes());
        segment.extend_from_slice(&crc32c::crc32c(slice).to_be_bytes());
        segment.extend_from_slice(slice);
        // Pad to 32 KiB page boundary so each fragment starts a fresh page.
        let rem = segment.len() % (32 * 1024);
        if rem != 0 {
            segment.resize(segment.len() + (32 * 1024 - rem), 0);
        }
        offset += take;
        first = false;
    }
    fs::write(checkpoint.join("00000000"), segment).unwrap();

    let before = ALLOC.snapshot();
    let result = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            max_record_bytes: 64,
            ..Default::default()
        },
    );
    let allocated = before.delta_to(ALLOC.snapshot()).bytes;
    assert!(matches!(
        result.as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "WAL encoded record bytes",
            limit: 64,
        })
    ));
    // Reading checkpoint_min_valid_time with DEFAULT_MAX_RECORD_BYTES would
    // buffer the full 2 MiB record (> 8 MiB allocated) before replay rejected
    // it; capping the probe keeps total allocations under 2 MiB (two 512 KiB
    // segment read buffers).
    assert!(
        allocated < 2 * 1024 * 1024,
        "checkpoint_min_valid_time allocated {allocated} bytes with max_record_bytes=64"
    );
}

#[test]
fn oversized_checkpoint_record_does_not_block_newer_chunk_snapshot() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let checkpoint = dir.0.join("wal/checkpoint.00000000");
    fs::create_dir_all(&checkpoint).unwrap();
    // Legacy checkpoint 0 with a 2 KiB first record (> max_record_bytes = 64).
    let legacy = vec![200u8; 2048];
    fs::write(checkpoint.join("00000000"), wal_frame(&legacy)).unwrap();
    // WAL segment 1 exists (empty), and a valid chunk snapshot at segment 1
    // supersedes checkpoint 0.
    fs::write(dir.0.join("wal/00000001"), []).unwrap();
    let snapshot = dir.0.join("chunk_snapshot.000001.0000000000");
    fs::create_dir_all(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    let db = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            max_record_bytes: 64,
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(db.replay_stats().checkpoint_records, 0);
}

fn push_uvarint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

#[test]
fn large_index_uses_sparse_symbol_and_postings_tables() {
    // Build a valid V2 index with 50,000 symbols and 50,000 postings entries.
    // Eager tables (`Vec<Range<usize>>` + `Vec<PostingsEntry>` + `Box<[AtomicBool]>`)
    // allocated > 3.5 MiB for this block; sparse 1-in-32 tables keep live heap
    // well under 256 KiB.
    let count = 50_000usize;
    let mut bytes = 0xbaaa_d700u32.to_be_bytes().to_vec();
    bytes.push(2);

    // Symbol table: 50,000 sorted symbols ("s_00000".."s_49999").
    let mut sym_payload = (count as u32).to_be_bytes().to_vec();
    for i in 0..count {
        let s = format!("s_{i:05}");
        push_uvarint(s.len() as u64, &mut sym_payload);
        sym_payload.extend_from_slice(s.as_bytes());
    }
    let symbols_offset = section(&sym_payload, &mut bytes);

    // One empty-postings list reused by all 50,000 postings offset entries.
    let empty_postings = 0u32.to_be_bytes();
    let postings_offset = section(&empty_postings, &mut bytes);

    // Postings offset table: ("", "") + 49,999 ("k", "s_NNNNN") entries.
    let mut table_payload = (count as u32).to_be_bytes().to_vec();
    // ("", "")
    table_payload.extend_from_slice(&[2, 0, 0]);
    push_uvarint(postings_offset as u64, &mut table_payload);
    for i in 1..count {
        let v = format!("s_{i:05}");
        table_payload.push(2);
        table_payload.push(1);
        table_payload.push(b'k');
        push_uvarint(v.len() as u64, &mut table_payload);
        table_payload.extend_from_slice(v.as_bytes());
        push_uvarint(postings_offset as u64, &mut table_payload);
    }
    let table_offset = section(&table_payload, &mut bytes);

    let mut toc = Vec::new();
    for offset in [symbols_offset, 0, 0, 0, postings_offset, table_offset] {
        toc.extend_from_slice(&(offset as u64).to_be_bytes());
    }
    bytes.extend_from_slice(&toc);
    bytes.extend_from_slice(&crc32c::crc32c(&toc).to_be_bytes());

    let before = ALLOC.snapshot();
    let index = Index::from_bytes(bytes).unwrap();
    let allocated = before.delta_to(ALLOC.snapshot()).bytes;
    assert_eq!(index.symbols().len(), count);
    assert_eq!(index.label_values("k").len(), count - 1);
    assert_eq!(index.postings("k", "s_49999").unwrap().len(), 0);
    // Old eager layout allocated > 3.5 MiB; sparse 1-in-32 tables allocate < 128 KiB total
    // (including Vec growth + shrink_to_fit).
    assert!(
        allocated < 256 * 1024,
        "opening 50,000-entry index allocated {allocated} bytes (expected < 256 KiB)"
    );
}

#[test]
fn startup_replay_of_chunks_head_does_not_copy_payloads_to_heap() {
    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let series_count = 20usize;
    let samples_per_series = 4500i64;
    {
        let db = Db::open_with_options(
            &dir.0,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )
        .unwrap();
        let mut app = db.appender();
        let mut refs = vec![None; series_count];
        for i in 0..samples_per_series {
            for (s, reference) in refs.iter_mut().enumerate() {
                let label = format!("{s:03}");
                let value = ((i * 17 + s as i64) as f64 + 0.5).sqrt() * 1e3;
                *reference = Some(
                    app.append(
                        *reference,
                        &[("__name__", "m"), ("s", &label)],
                        i * 1000,
                        value,
                    )
                    .unwrap(),
                );
            }
        }
        app.commit().unwrap();
        // Drop m-maps all completed chunks into chunks_head/000001.
    }

    // Replace the WAL with a minimal series-definition-only segment so replay
    // allocations measure chunks_head loading rather than WAL sample decoding.
    let wal_dir = dir.0.join("wal");
    fs::remove_dir_all(&wal_dir).unwrap();
    fs::create_dir(&wal_dir).unwrap();
    let mut record = vec![1u8];
    for s in 0..series_count {
        let reference = (s + 1) as u64;
        let label = format!("{s:03}");
        record.extend_from_slice(&reference.to_be_bytes());
        record.push(2);
        for (k, v) in [("__name__", "m"), ("s", label.as_str())] {
            record.push(k.len() as u8);
            record.extend_from_slice(k.as_bytes());
            record.push(v.len() as u8);
            record.extend_from_slice(v.as_bytes());
        }
    }
    fs::write(wal_dir.join("00000000"), wal_frame(&record)).unwrap();

    // Measure the raw persisted chunk payload bytes in chunks_head.
    let persisted_bytes: usize = {
        let probe = Tsdb::open(&dir.0).unwrap();
        probe
            .head_reader()
            .series()
            .flat_map(|s| s.chunks().filter(|c| c.is_persisted()).collect::<Vec<_>>())
            .map(|c| c.encoded().unwrap().bytes().len())
            .sum()
    };
    assert!(
        persisted_bytes >= 500 * 1024,
        "expected >= 500 KiB persisted chunks_head payloads, got {persisted_bytes}"
    );

    // Measure baseline Tsdb::open allocations for the WAL alone (which includes
    // the fixed WAL segment reader buffers), then compare with chunks_head.
    let wal_only = Directory::new();
    fs::create_dir(wal_only.0.join("wal")).unwrap();
    fs::write(wal_only.0.join("wal/00000000"), wal_frame(&record)).unwrap();
    let before_wal = ALLOC.snapshot();
    let empty_tsdb = Tsdb::open(&wal_only.0).unwrap();
    let wal_only_allocated = before_wal.delta_to(ALLOC.snapshot()).bytes as usize;
    drop(empty_tsdb);

    // Reopening Tsdb with chunks_head must not copy chunk payloads onto the heap.
    let before = ALLOC.snapshot();
    let tsdb = Tsdb::open(&dir.0).unwrap();
    let allocated = before.delta_to(ALLOC.snapshot()).bytes as usize;
    let chunks_head_delta = allocated.saturating_sub(wal_only_allocated);
    assert!(
        chunks_head_delta < persisted_bytes / 2,
        "Tsdb::open allocated {chunks_head_delta} extra bytes (total {allocated}, wal-only {wal_only_allocated}) for {persisted_bytes} bytes of chunks_head payloads"
    );
    let total_samples: usize = tsdb
        .querier(i64::MIN..i64::MAX)
        .unwrap()
        .select(&[])
        .unwrap()
        .map(|s| s.unwrap().samples().unwrap().count())
        .sum();
    assert!(total_samples >= series_count * (samples_per_series as usize - 240));
    drop(tsdb);

    // Reopening writable Db must also keep head_bytes well below persisted payloads.
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let head_bytes = db.memory_stats().unwrap().head_bytes;
    assert!(
        head_bytes < persisted_bytes / 4,
        "Db::open head_bytes={head_bytes} for {persisted_bytes} bytes of chunks_head payloads"
    );
}

#[test]
fn existing_series_append_and_ancillary_lookup_avoid_label_allocations() {
    use prometheus_tsdb::{Exemplar, HeadSeriesRef, Metadata};

    let _files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    let dir = Directory::new();
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            replay: ReplayOptions {
                max_exemplars: 100,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();

    let sorted_a: Vec<(&str, &str)> = vec![
        ("__name__", "http_requests_total"),
        ("cluster", "prod-eu-west-1"),
        ("env", "production"),
        ("handler", "/api/v1/query_range"),
        ("instance", "10.0.12.34:9090"),
        ("job", "prometheus-server"),
        ("method", "POST"),
        ("namespace", "monitoring"),
        ("pod", "prometheus-k8s-0"),
        ("status", "200"),
    ];
    let unsorted_b: Vec<(&str, &str)> = vec![
        ("status", "201"),
        ("pod", "prometheus-k8s-1"),
        ("dropped_empty", ""),
        ("namespace", "monitoring"),
        ("method", "GET"),
        ("job", "prometheus-server"),
        ("instance", "10.0.12.35:9090"),
        ("handler", "/api/v1/query"),
        ("env", "production"),
        ("cluster", "prod-eu-west-1"),
        ("__name__", "http_requests_total"),
    ];
    let owned_c: Vec<(String, String)> = (0..40)
        .rev()
        .map(|i| (format!("label_{i:02}"), format!("value_{i:02}")))
        .collect();
    let unsorted_c: Vec<(&str, &str)> = owned_c
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    // Create the series and warm the pooled batch/kinds buffers.
    {
        let mut app = db.appender();
        app.append(None, &sorted_a, 1_000, 1.0).unwrap();
        app.append(None, &unsorted_b, 1_000, 1.0).unwrap();
        app.append(None, &unsorted_c, 1_000, 1.0).unwrap();
        app.update_metadata(
            None,
            &sorted_a,
            Metadata {
                metric_type: 1,
                unit: String::new(),
                help: String::new(),
            },
        )
        .unwrap();
        app.commit().unwrap();
    }
    {
        let mut app = db.appender();
        for i in 0..600i64 {
            app.append(None, &sorted_a, 2_000 + i, i as f64).unwrap();
        }
        for i in 0..128i64 {
            app.append_exemplar(
                None,
                &sorted_a,
                Exemplar {
                    labels: Vec::new(),
                    timestamp: 2_000 + i,
                    value: 1.0,
                    has_timestamp: true,
                },
            )
            .unwrap();
        }
        app.commit().unwrap();
    }

    let stale = Some(HeadSeriesRef::from_raw(999_999));
    let mut app = db.appender();
    // Warm the >32-label scratch buffer once on this appender.
    app.append(None, &unsorted_c, 10_000, 1.0).unwrap();

    // Sorted existing-series lookup without a reference.
    let before = ALLOC.snapshot();
    for i in 0..100i64 {
        app.append(None, &sorted_a, 20_000 + i, i as f64).unwrap();
    }
    let delta = before.delta_to(ALLOC.snapshot());
    assert_eq!(
        delta.allocs, 0,
        "sorted existing-series append allocated {} times ({} bytes)",
        delta.allocs, delta.bytes
    );

    // Unsorted + empty-value existing-series lookup (inline <= 32 labels).
    let before = ALLOC.snapshot();
    for i in 0..100i64 {
        app.append(None, &unsorted_b, 20_000 + i, i as f64).unwrap();
    }
    let delta = before.delta_to(ALLOC.snapshot());
    assert_eq!(
        delta.allocs, 0,
        "unsorted existing-series append allocated {} times ({} bytes)",
        delta.allocs, delta.bytes
    );

    // Stale reference falling back to label lookup.
    let before = ALLOC.snapshot();
    for i in 0..100i64 {
        app.append(stale, &sorted_a, 30_000 + i, i as f64).unwrap();
    }
    let delta = before.delta_to(ALLOC.snapshot());
    assert_eq!(
        delta.allocs, 0,
        "stale-ref existing-series append allocated {} times ({} bytes)",
        delta.allocs, delta.bytes
    );

    // Unsorted > 32 labels reusing the appender's scratch buffer.
    let before = ALLOC.snapshot();
    for i in 0..100i64 {
        app.append(None, &unsorted_c, 20_000 + i, i as f64).unwrap();
    }
    let delta = before.delta_to(ALLOC.snapshot());
    assert_eq!(
        delta.allocs, 0,
        "wide unsorted existing-series append allocated {} times ({} bytes)",
        delta.allocs, delta.bytes
    );

    // Existing-series exemplar lookup (within warmed batch capacity).
    let before = ALLOC.snapshot();
    for i in 0..100i64 {
        app.append_exemplar(
            None,
            &sorted_a,
            Exemplar {
                labels: Vec::new(),
                timestamp: 3_000 + i,
                value: 1.0,
                has_timestamp: true,
            },
        )
        .unwrap();
    }
    let delta = before.delta_to(ALLOC.snapshot());
    assert_eq!(
        delta.allocs, 0,
        "existing-series append_exemplar allocated {} times ({} bytes)",
        delta.allocs, delta.bytes
    );

    // Existing-series metadata lookup (unchanged metadata is a no-op after lookup).
    let before = ALLOC.snapshot();
    for _ in 0..100 {
        app.update_metadata(
            None,
            &sorted_a,
            Metadata {
                metric_type: 1,
                unit: String::new(),
                help: String::new(),
            },
        )
        .unwrap();
    }
    let delta = before.delta_to(ALLOC.snapshot());
    assert_eq!(
        delta.allocs, 0,
        "existing-series update_metadata allocated {} times ({} bytes)",
        delta.allocs, delta.bytes
    );

    app.commit().unwrap();
}
