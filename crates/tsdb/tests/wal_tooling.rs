//! WAL directory discovery, checkpoints, range readers and replay status against Go `wlog`.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use prometheus_tsdb::{
    ReadOnlyDb, Tsdb, WalReader, WalReplayStatus, WalSegment, WalSegmentRange, WalSegmentsReader,
    last_wal_checkpoint, read_min_valid_time, wal_segment_refs, wal_segments,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    blobs: BTreeMap<String, String>,
    layouts: Vec<Layout>,
    results: Vec<Expected>,
}

#[derive(Deserialize)]
struct Layout {
    name: String,
    entries: Option<Vec<Entry>>,
}

#[derive(Deserialize)]
struct Entry {
    path: String,
    #[serde(rename = "type")]
    kind: String,
    blob: Option<String>,
    target: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Range {
    dir: String,
    first: i64,
    last: i64,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Record {
    segment: i64,
    offset: u64,
    length: usize,
    hash: u64,
}

#[derive(Debug, Deserialize)]
struct RangeResult {
    ranges: Vec<Range>,
    open_error: String,
    records: Vec<Record>,
    read_error: String,
    error_segment: i64,
    raw_length: usize,
    raw_hash: u64,
    raw_error: String,
}

#[derive(Debug, Deserialize)]
struct Status {
    min: i64,
    max: i64,
    current: i64,
}

#[derive(Debug, Deserialize)]
struct Checkpoint {
    name: String,
    index: i64,
}

#[derive(Debug, Deserialize)]
struct OpenSegment {
    path: String,
    index: Option<i64>,
    error: String,
}

#[derive(Debug, Deserialize)]
struct Expected {
    layout: String,
    segments: Option<(i64, i64)>,
    segments_error: String,
    checkpoint: Option<Checkpoint>,
    checkpoint_error: String,
    min_valid_time: Option<i64>,
    min_valid_error: String,
    ranges: Vec<RangeResult>,
    open_segments: Vec<OpenSegment>,
    status: Option<Status>,
    status_error: String,
    read_only_error: String,
    wbl_segments: Option<(i64, i64)>,
    wbl_segments_error: String,
}

fn fixture() -> Fixture {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/wal-tooling/expected.json.zst")[..],
    )
    .unwrap();
    serde_json::from_reader(decoder).unwrap()
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn materialize(name: &str, layout: &Layout, blobs: &BTreeMap<String, Vec<u8>>) -> TempDir {
    let root = std::env::temp_dir().join(format!(
        "wal-tooling-{}-{name}-{}",
        std::process::id(),
        layout.name
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    for entry in layout.entries.iter().flatten() {
        let path = root.join(&entry.path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        match entry.kind.as_str() {
            "file" => std::fs::write(&path, &blobs[entry.blob.as_ref().unwrap()]).unwrap(),
            "dir" => std::fs::create_dir_all(&path).unwrap(),
            "symlink" => std::os::unix::fs::symlink(entry.target.as_ref().unwrap(), &path).unwrap(),
            other => panic!("unknown entry {other}"),
        }
    }
    TempDir(root)
}

fn bound(value: i64) -> Option<u64> {
    u64::try_from(value).ok()
}

fn check_range(root: &Path, expected: &RangeResult, label: &str) {
    let ranges: Vec<_> = expected
        .ranges
        .iter()
        .map(|range| WalSegmentRange {
            dir: root.join(&range.dir),
            first: bound(range.first),
            last: bound(range.last),
        })
        .collect();
    let reader = match WalSegmentsReader::open_ranges(&ranges) {
        Ok(reader) => {
            assert!(expected.open_error.is_empty(), "{label}");
            reader
        }
        Err(error) => {
            assert!(!expected.open_error.is_empty(), "{label}: {error}");
            return;
        }
    };
    let mut records = Vec::new();
    let mut reader = WalReader::new(reader);
    let mut failed = None;
    while let Some(record) = reader.next() {
        match record {
            Ok(record) => records.push(Record {
                segment: reader.get_ref().segment().unwrap(),
                offset: reader.get_ref().offset(),
                length: record.len(),
                hash: fnv(&record),
            }),
            Err(error) => failed = Some(error),
        }
    }
    assert_eq!(records, expected.records, "{label}");
    match failed {
        Some(error) => {
            assert!(!expected.read_error.is_empty(), "{label}: {error}");
            assert_eq!(
                reader.get_ref().segment().unwrap_or(-1),
                expected.error_segment,
                "{label}"
            );
        }
        None => assert!(expected.read_error.is_empty(), "{label}"),
    }
    let mut raw = Vec::new();
    let result = WalSegmentsReader::open_ranges(&ranges)
        .unwrap()
        .read_to_end(&mut raw);
    assert_eq!(result.is_err(), !expected.raw_error.is_empty(), "{label}");
    assert_eq!(raw.len(), expected.raw_length, "{label}");
    assert_eq!(fnv(&raw), expected.raw_hash, "{label}");
}

fn check_layout(layout: &Layout, expected: &Expected, blobs: &BTreeMap<String, Vec<u8>>) {
    let label = &layout.name;
    let root = materialize("probe", layout, blobs);
    let wal = root.0.join("wal");
    match wal_segments(&wal) {
        Ok(segments) => {
            assert!(expected.segments_error.is_empty(), "{label}");
            assert_eq!(
                segments.unwrap_or((-1, -1)),
                expected.segments.unwrap(),
                "{label}"
            );
            let refs = wal_segment_refs(&wal).unwrap();
            assert!(
                refs.windows(2)
                    .all(|pair| pair[0].index + 1 == pair[1].index)
            );
        }
        Err(error) => assert!(!expected.segments_error.is_empty(), "{label}: {error}"),
    }
    match wal_segments(root.0.join("wbl")) {
        Ok(segments) => {
            assert!(expected.wbl_segments_error.is_empty(), "{label}");
            assert_eq!(segments.unwrap_or((-1, -1)), expected.wbl_segments.unwrap());
        }
        Err(_) => assert!(!expected.wbl_segments_error.is_empty(), "{label}"),
    }
    match last_wal_checkpoint(&wal) {
        Ok(Some(checkpoint)) => {
            let want = expected.checkpoint.as_ref().unwrap();
            assert_eq!(checkpoint.index, want.index, "{label}");
            assert_eq!(checkpoint.path, wal.join(&want.name), "{label}");
        }
        Ok(None) => assert!(
            expected.checkpoint.is_none() && expected.checkpoint_error.is_empty(),
            "{label}"
        ),
        Err(error) => assert!(!expected.checkpoint_error.is_empty(), "{label}: {error}"),
    }
    match read_min_valid_time(&wal) {
        Ok(time) => {
            assert!(expected.min_valid_error.is_empty(), "{label}");
            assert_eq!(time, expected.min_valid_time, "{label}");
        }
        Err(error) => assert!(!expected.min_valid_error.is_empty(), "{label}: {error}"),
    }
    for (i, range) in expected.ranges.iter().enumerate() {
        check_range(&root.0, range, &format!("{label} range {i}"));
    }
    for open in &expected.open_segments {
        match WalSegment::open(root.0.join(&open.path)) {
            Ok(segment) => {
                assert_eq!(Some(segment.index()), open.index, "{label} {open:?}");
                assert_eq!(segment.dir(), wal, "{label}");
            }
            Err(error) => assert!(!open.error.is_empty(), "{label} {open:?}: {error}"),
        }
    }
}

fn check_status(layout: &Layout, expected: &Expected, blobs: &BTreeMap<String, Vec<u8>>) -> usize {
    let label = &layout.name;
    let root = materialize("open", layout, blobs);
    let opened = Tsdb::open(&root.0).map(|db| db.replay_stats().wal_replay_status);
    #[cfg(feature = "mmap")]
    {
        // SAFETY: The private fixture copy is not modified while mapped.
        #[allow(unsafe_code)]
        let mapped = unsafe { Tsdb::open_mmap(&root.0) };
        assert_eq!(
            mapped.map(|db| db.replay_stats().wal_replay_status).ok(),
            opened.as_ref().ok().copied(),
            "{label}"
        );
    }
    match (opened, &expected.status) {
        // Go repairs `crc`, `torn-last` and `dir-segment`; Rust replays the same prefix.
        (Ok(actual), Some(status)) => assert_eq!(
            actual,
            Some(WalReplayStatus {
                min: status.min,
                max: status.max,
                current: status.current,
            }),
            "{label}"
        ),
        (Err(_), None) => assert!(!expected.status_error.is_empty()),
        (Ok(_), None) => panic!("{label}: Go failed with {}", expected.status_error),
        (Err(error), Some(_)) => panic!("{label}: Rust failed with {error}"),
    }
    1
}

#[test]
fn wal_directory_tooling_matches_go_wlog() {
    let fixture = fixture();
    let blobs: BTreeMap<_, _> = fixture
        .blobs
        .iter()
        .map(|(name, text)| (name.clone(), unhex(text)))
        .collect();
    assert_eq!(fixture.layouts.len(), 42);
    let mut ranges = 0;
    for (layout, expected) in fixture.layouts.iter().zip(&fixture.results) {
        assert_eq!(layout.name, expected.layout);
        check_layout(layout, expected, &blobs);
        ranges += expected.ranges.len();
    }
    assert_eq!(ranges, 490);
}

fn check_read_only(layout: &Layout, expected: &Expected, blobs: &BTreeMap<String, Vec<u8>>) {
    let label = &layout.name;
    let root = materialize("read-only", layout, blobs);
    let rust = ReadOnlyDb::open(&root.0).and_then(|db| {
        db.querier(i64::MIN..i64::MAX)?;
        Ok(db.replay_stats().map(|stats| stats.wbl_records))
    });
    // Deliberate divergence (#101): with a `wbl/` directory that holds no
    // segments, Go opens segment -1 (`wbl/-0000001`) and fails; Rust replays
    // nothing from the WBL.
    if ["wbl-dir-only", "wbl-noise"].contains(&label.as_str()) {
        assert!(
            expected.read_only_error.contains("wbl/-0000001"),
            "{label}: {}",
            expected.read_only_error
        );
        assert_eq!(rust.ok(), Some(Some(0)), "{label}");
        return;
    }
    assert_eq!(
        rust.is_ok(),
        expected.read_only_error.is_empty(),
        "{label}: {rust:?} {}",
        expected.read_only_error
    );
}

#[test]
fn read_only_db_replay_errors_match_go() {
    let fixture = fixture();
    let blobs: BTreeMap<_, _> = fixture
        .blobs
        .iter()
        .map(|(name, text)| (name.clone(), unhex(text)))
        .collect();
    for (layout, expected) in fixture.layouts.iter().zip(&fixture.results) {
        check_read_only(layout, expected, &blobs);
    }
}

#[test]
fn tsdb_open_reports_go_wal_replay_status() {
    let fixture = fixture();
    let blobs: BTreeMap<_, _> = fixture
        .blobs
        .iter()
        .map(|(name, text)| (name.clone(), unhex(text)))
        .collect();
    let checked: usize = fixture
        .layouts
        .iter()
        .zip(&fixture.results)
        .map(|(layout, expected)| check_status(layout, expected, &blobs))
        .sum();
    assert_eq!(checked, 42);
}
