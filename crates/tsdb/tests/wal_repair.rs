//! Go `DB.Open` WAL/WBL repair and `DBReadOnly` replay of damaged logs.
//!
//! Every expectation comes from actual Go opens of private copies. `Tsdb` and
//! `ReadOnlyDb` must reproduce Go's post-repair head without changing any
//! input file; `Db` must also leave the same files as Go's repair.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use prometheus_tsdb::{
    Db, DbOptions, FloatChunkEncoding, Matcher, ReadOnlyDb, ReplayOptions, Result, SampleValue,
    Tsdb, TsdbQuerier, WalRepair, WalReplayStatus,
};
use serde::Deserialize;

type Labels = Vec<[String; 2]>;

#[derive(Deserialize)]
struct Fixture {
    blobs: BTreeMap<String, String>,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Entry {
    path: String,
    #[serde(rename = "type")]
    kind: String,
    blob: Option<String>,
    target: Option<String>,
    hex: Option<String>,
}

#[derive(Deserialize)]
struct Status {
    min: i64,
    max: i64,
    current: i64,
}

#[derive(Deserialize)]
struct Repair {
    wbl: bool,
    segment: i64,
    offset: u64,
}

#[derive(Debug, Deserialize, PartialEq)]
struct HeadSeries {
    #[serde(rename = "ref")]
    reference: u64,
    labels: Labels,
}

#[derive(Deserialize)]
struct Head {
    series: Vec<HeadSeries>,
    num_series: u64,
    min_time: i64,
    max_time: i64,
    min_ooo_time: i64,
    max_ooo_time: i64,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Series {
    labels: Labels,
    #[serde(default)]
    points: Vec<(i64, String)>,
    #[serde(default)]
    chunks: Vec<Chunk>,
}

#[derive(Deserialize)]
struct Query {
    start: i64,
    end: i64,
    error: String,
    series: Vec<Series>,
    chunk_error: String,
    chunks: Vec<Series>,
}

#[derive(Deserialize)]
struct Policy {
    error: String,
    status: Option<Status>,
    repair: Option<Repair>,
    head: Option<Head>,
    queries: Vec<Query>,
    /// Go's directory after `DB.Open`, without `chunks_head`.
    #[serde(default)]
    after: Vec<Entry>,
    /// Queries after appending `{job="after-repair"}` at 10000, closing and
    /// opening again, and that series' timestamps then.
    #[serde(default)]
    reopened_queries: Vec<Query>,
    #[serde(default)]
    reopened: Vec<i64>,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    entries: Vec<Entry>,
    db: Policy,
    read_only: Policy,
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    opens: usize,
    failures: usize,
    repairs: usize,
    wbl_repairs: usize,
    queries: usize,
    series: usize,
    samples: usize,
    chunks: usize,
    reopened: usize,
}

fn fixture() -> Fixture {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/wal-repair/cases.json.zst")[..],
    )
    .unwrap();
    serde_json::from_reader(decoder).unwrap()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn materialize(
    case: &Case,
    blobs: &BTreeMap<String, Vec<u8>>,
    mapped: impl std::fmt::Display,
) -> TempDir {
    let root = std::env::temp_dir().join(format!(
        "wal-repair-{}-{}-{}",
        std::process::id(),
        mapped,
        case.name
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    for entry in &case.entries {
        let path = root.join(&entry.path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        match entry.kind.as_str() {
            "file" => fs::write(&path, &blobs[entry.blob.as_ref().unwrap()]).unwrap(),
            "dir" => fs::create_dir_all(&path).unwrap(),
            "symlink" => std::os::unix::fs::symlink(entry.target.as_ref().unwrap(), &path).unwrap(),
            other => panic!("unknown entry {other}"),
        }
    }
    TempDir(root)
}

/// Every entry below `root` with its kind and contents, excluding the lock file.
fn listing(root: &Path) -> BTreeMap<PathBuf, (String, Vec<u8>)> {
    fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, (String, Vec<u8>)>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if relative == Path::new("lock") {
                continue;
            }
            let kind = fs::symlink_metadata(&path).unwrap().file_type();
            if kind.is_symlink() {
                let target = fs::read_link(&path).unwrap();
                out.insert(
                    relative,
                    ("symlink".into(), target.into_os_string().into_vec()),
                );
            } else if kind.is_dir() {
                out.insert(relative, ("dir".into(), Vec::new()));
                visit(root, &path, out);
            } else {
                out.insert(relative, ("file".into(), fs::read(&path).unwrap()));
            }
        }
    }
    use std::os::unix::ffi::OsStringExt;
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

fn labels<'a>(labels: impl IntoIterator<Item = &'a prometheus_tsdb::Label<'a>>) -> Labels {
    labels
        .into_iter()
        .map(|l| [l.name.to_owned(), l.value.to_owned()])
        .collect()
}

fn compare_query(
    label: &str,
    query: &Query,
    querier: Result<TsdbQuerier<'_>>,
    counts: &mut Counts,
) {
    let matchers = [Matcher::regex("__name__", ".+").unwrap()];
    {
        let label = format!("{label} [{}, {})", query.start, query.end);
        assert!(
            query.error.is_empty() && query.chunk_error.is_empty(),
            "{label}"
        );
        let querier = querier.unwrap();
        let mut series = Vec::new();
        let mut chunks = Vec::new();
        for selected in querier.select(&matchers).unwrap() {
            let selected = selected.unwrap();
            let points = selected
                .samples()
                .unwrap()
                .map(|sample| {
                    let sample = sample.unwrap();
                    let value = sample.value.as_float().expect("scalar sample");
                    (sample.timestamp, format!("{:016x}", value.to_bits()))
                })
                .collect();
            let encoded = selected
                .chunks()
                .unwrap()
                .map(|chunk| {
                    let chunk = chunk.unwrap();
                    Chunk {
                        min: chunk.min_time,
                        max: chunk.max_time,
                        encoding: chunk.chunk.encoding(),
                        hex: hex(chunk.chunk.bytes()),
                    }
                })
                .collect();
            series.push(Series {
                labels: labels(selected.labels()),
                points,
                chunks: Vec::new(),
            });
            chunks.push(Series {
                labels: labels(selected.labels()),
                points: Vec::new(),
                chunks: encoded,
            });
        }
        assert_eq!(series, query.series, "{label} samples");
        assert_eq!(chunks, query.chunks, "{label} chunks");
        counts.queries += 1;
        counts.series += series.len();
        counts.samples += series.iter().map(|s| s.points.len()).sum::<usize>();
        counts.chunks += chunks.iter().map(|s| s.chunks.len()).sum::<usize>();
    }
}

fn db_options() -> ReplayOptions {
    // Go DefaultOptions encode scalars with classic XOR.
    ReplayOptions {
        float_chunk_encoding: FloatChunkEncoding::Xor,
        store_histogram_start_timestamps: false,
        ..ReplayOptions::default()
    }
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn open_tsdb(root: &Path, mapped: bool) -> Result<Tsdb> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: The private fixture copy is not modified while mapped.
        return unsafe { Tsdb::open_mmap_with_options(root, db_options()) };
    }
    let _ = mapped;
    Tsdb::open_with_options(root, db_options())
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn open_read_only(root: &Path, mapped: bool) -> Result<ReadOnlyDb> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: The private fixture copy is not modified while mapped.
        return unsafe { ReadOnlyDb::open_mmap(root) };
    }
    let _ = mapped;
    ReadOnlyDb::open(root)
}

fn check_db(case: &Case, root: &Path, mapped: bool, counts: &mut Counts) {
    let label = format!("{} db mapped={mapped}", case.name);
    let expected = &case.db;
    let db = match open_tsdb(root, mapped) {
        Err(error) => {
            assert!(!expected.error.is_empty(), "{label}: Rust failed: {error}");
            counts.failures += 1;
            return;
        }
        Ok(db) => db,
    };
    assert!(
        expected.error.is_empty(),
        "{label}: Go failed ({}) but Rust opened",
        expected.error
    );
    counts.opens += 1;
    let stats = db.replay_stats();
    let status = expected.status.as_ref().unwrap();
    assert_eq!(
        stats.wal_replay_status,
        Some(WalReplayStatus {
            min: status.min,
            max: status.max,
            current: status.current,
        }),
        "{label} status"
    );
    let repair = expected.repair.as_ref().map(|repair| WalRepair {
        wbl: repair.wbl,
        segment: repair.segment,
        offset: repair.offset,
    });
    assert_eq!(stats.wal_repair, repair, "{label} repair");
    counts.repairs += usize::from(repair.is_some());
    counts.wbl_repairs += usize::from(repair.is_some_and(|repair| repair.wbl));
    let head = expected.head.as_ref().unwrap();
    let reader = db.head_reader();
    let mut series: Vec<_> = reader
        .series()
        .map(|view| HeadSeries {
            reference: view.reference().get(),
            labels: view
                .labels()
                .map(|l| [l.name.to_owned(), l.value.to_owned()])
                .collect(),
        })
        .collect();
    series.sort_by_key(|s| s.reference);
    assert_eq!(series, head.series, "{label} head series");
    let actual = (
        reader.num_series(),
        reader.min_time().unwrap_or(i64::MAX),
        reader.max_time().unwrap_or(i64::MIN),
        reader.min_ooo_time().unwrap_or(i64::MAX),
        reader.max_ooo_time().unwrap_or(i64::MIN),
    );
    let go = (
        head.num_series,
        head.min_time,
        head.max_time,
        head.min_ooo_time,
        head.max_ooo_time,
    );
    assert_eq!(actual, go, "{label} head statistics");
    for query in &expected.queries {
        compare_query(&label, query, db.querier(query.start..query.end), counts);
    }
}

fn check_read_only(case: &Case, root: &Path, mapped: bool, counts: &mut Counts) {
    let label = format!("{} read-only mapped={mapped}", case.name);
    let expected = &case.read_only;
    let db = open_read_only(root, mapped).unwrap();
    if let Err(error) = db.querier(i64::MIN..i64::MAX) {
        assert!(!expected.error.is_empty(), "{label}: Rust failed: {error}");
        assert!(db.replay_stats().is_none(), "{label}");
        counts.failures += 1;
        return;
    }
    assert!(
        expected.error.is_empty(),
        "{label}: Go failed ({}) but Rust opened",
        expected.error
    );
    counts.opens += 1;
    // DBReadOnly never repairs.
    assert_eq!(db.replay_stats().unwrap().wal_repair, None, "{label}");
    assert_eq!(
        db.replay_stats().unwrap().wal_replay_status,
        None,
        "{label}"
    );
    for query in &expected.queries {
        compare_query(&label, query, db.querier(query.start..query.end), counts);
    }
}

fn compare(mapped: bool) -> Counts {
    let fixture = fixture();
    let blobs: BTreeMap<_, _> = fixture
        .blobs
        .iter()
        .map(|(name, text)| (name.clone(), unhex(text)))
        .collect();
    let mut counts = Counts::default();
    for case in &fixture.cases {
        let root = materialize(case, &blobs, mapped);
        let before = listing(&root.0);
        check_db(case, &root.0, mapped, &mut counts);
        assert_eq!(listing(&root.0), before, "{} changed after Tsdb", case.name);
        check_read_only(case, &root.0, mapped, &mut counts);
        assert_eq!(
            listing(&root.0),
            before,
            "{} changed after ReadOnlyDb",
            case.name
        );
    }
    assert_eq!(fixture.cases.len(), 41);
    counts
}

/// Go opens 36 layouts and fails 5 with `DB.Open` (21 repairs, 4 in the
/// WBL); `DBReadOnly` opens 15 and fails 26.
const EXPECTED: Counts = Counts {
    opens: 51,
    failures: 31,
    repairs: 21,
    wbl_repairs: 4,
    queries: 204,
    series: 582,
    samples: 1_340,
    chunks: 467,
    reopened: 0,
};

#[test]
fn buffered_wal_repair_matches_go() {
    assert_eq!(compare(false), EXPECTED);
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_wal_repair_matches_go() {
    assert_eq!(compare(true), EXPECTED);
}

/// Go's directory after `DB.Open`, in the form of [`listing`].
fn go_after(policy: &Policy) -> BTreeMap<PathBuf, (String, Vec<u8>)> {
    policy
        .after
        .iter()
        .map(|entry| {
            let contents = match entry.kind.as_str() {
                "file" => unhex(entry.hex.as_deref().unwrap_or("")),
                "symlink" => entry.target.clone().unwrap().into_bytes(),
                _ => Vec::new(),
            };
            (PathBuf::from(&entry.path), (entry.kind.clone(), contents))
        })
        .collect()
}

fn without_chunks_head(
    mut listing: BTreeMap<PathBuf, (String, Vec<u8>)>,
) -> BTreeMap<PathBuf, (String, Vec<u8>)> {
    listing.retain(|path, _| !path.starts_with("chunks_head"));
    listing
}

fn db_open_options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..DbOptions::default()
    }
}

/// Layouts whose checkpoint Go "repairs" in the WAL directory. The checkpoint
/// stays corrupt, so Go repairs again on every opening and deletes the
/// segments written since. A writable `Db` refuses to open them instead.
const CHECKPOINT_REPAIRS: [&str; 3] = [
    "checkpoint-crc-stale-wal",
    "checkpoint-only-crc",
    "checkpoint-second-segment-crc",
];

/// Layouts with a WAL repair and WBL data, which Go skips at that opening.
const WAL_REPAIRS_WITH_WBL: [&str; 1] = ["crc-with-wbl"];

fn fixture_blobs(fixture: &Fixture) -> BTreeMap<String, Vec<u8>> {
    fixture
        .blobs
        .iter()
        .map(|(name, text)| (name.clone(), unhex(text)))
        .collect()
}

fn after_repair_timestamps(db: &Db) -> Vec<i64> {
    let view = db.view().unwrap();
    let querier = view.querier(i64::MIN..i64::MAX).unwrap();
    querier
        .select(&[Matcher::equal("job", "after-repair")])
        .unwrap()
        .flat_map(|series| {
            let series = series.unwrap();
            series
                .samples()
                .unwrap()
                .map(|s| s.unwrap().timestamp)
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A successful writable opening never loses a committed write on the next
/// clean opening, and checkpoint corruption fails without touching files.
#[test]
fn appended_samples_survive_reopen() {
    let fixture = fixture();
    let blobs = fixture_blobs(&fixture);
    let (mut kept, mut refused) = (0, 0);
    for case in &fixture.cases {
        let label = format!("{} durable", case.name);
        let root = materialize(case, &blobs, "durable");
        let before = listing(&root.0);
        let checkpoint = CHECKPOINT_REPAIRS.contains(&case.name.as_str());
        let db = match Db::open_with_options(&root.0, db_open_options()) {
            Err(error) => {
                assert_eq!(listing(&root.0), before, "{label} changed after failing");
                if checkpoint {
                    use prometheus_tsdb::ErrorKind;
                    // `checkpoint-only-crc` has no WAL segment: that refusal
                    // comes first.
                    let kind = error.kind();
                    let expected = matches!(kind, ErrorKind::UnsupportedFeature(_))
                        || matches!(kind, ErrorKind::CheckpointWithoutWalSegments { .. });
                    assert!(expected, "{label}: {error}");
                    refused += 1;
                }
                continue;
            }
            Ok(db) => db,
        };
        assert!(!checkpoint, "{label}: opened despite checkpoint corruption");
        let mut appender = db.appender();
        appender
            .append(None, &[("job", "after-repair")], 10_000, 1.0)
            .unwrap();
        appender.commit().unwrap();
        drop(db);
        let db = Db::open_with_options(&root.0, db_open_options()).unwrap();
        assert_eq!(after_repair_timestamps(&db), [10_000], "{label}");
        kept += 1;
    }
    assert_eq!((kept, refused), (33, 3));
}

/// `Db::open` repairs WAL and WBL segments exactly like Go `DB.Open`: the
/// same head, the same files afterwards, and a directory that keeps working.
#[test]
fn writable_db_repairs_like_go() {
    let fixture = fixture();
    let blobs = fixture_blobs(&fixture);
    let mut counts = Counts::default();
    for case in &fixture.cases {
        let label = format!("{} writable", case.name);
        let root = materialize(case, &blobs, "writable");
        let before = listing(&root.0);
        let checkpoint = CHECKPOINT_REPAIRS.contains(&case.name.as_str());
        if checkpoint {
            // Go opened these after repairing in the WAL directory.
            assert!(
                case.db.error.is_empty() && case.db.repair.is_some(),
                "{label}"
            );
        }
        let db = match Db::open_with_options(&root.0, db_open_options()) {
            Err(error) => {
                assert!(
                    !case.db.error.is_empty() || checkpoint,
                    "{label}: Rust failed: {error}"
                );
                // Go deletes later segments before its repair fails; Rust
                // checks first and changes nothing.
                assert_eq!(listing(&root.0), before, "{label} changed after failing");
                counts.failures += 1;
                continue;
            }
            Ok(db) => db,
        };
        assert!(
            case.db.error.is_empty() && !checkpoint,
            "{label}: Go failed ({}) or checkpoint is corrupt, but Rust opened",
            case.db.error
        );
        counts.opens += 1;
        counts.repairs += usize::from(case.db.repair.is_some());
        assert_eq!(
            without_chunks_head(listing(&root.0)),
            go_after(&case.db),
            "{label} files after opening"
        );
        // After a WAL repair Go skips the WBL until the next opening; `Db`
        // replays it at once, so its head is Go's reopened one. The
        // `after-repair` series has no `__name__` and is not selected.
        let wal_repair_with_wbl = case.db.repair.as_ref().is_some_and(|r| !r.wbl)
            && case
                .entries
                .iter()
                .any(|entry| entry.path.starts_with("wbl/") && entry.kind == "file");
        assert_eq!(
            wal_repair_with_wbl,
            WAL_REPAIRS_WITH_WBL.contains(&case.name.as_str()),
            "{label}"
        );
        let queries = match wal_repair_with_wbl {
            true => &case.db.reopened_queries,
            false => &case.db.queries,
        };
        let view = db.view().unwrap();
        for query in queries {
            compare_query(
                &label,
                query,
                view.querier(query.start..query.end),
                &mut counts,
            );
        }
        drop(view);
        // Write after the repair, close and reopen, as Go did. A WAL repair
        // skipped the WBL, which this clean opening replays.
        let mut appender = db.appender();
        appender
            .append(None, &[("job", "after-repair")], 10_000, 1.0)
            .unwrap();
        appender.commit().unwrap();
        drop(db);
        let db = Db::open_with_options(&root.0, db_open_options()).unwrap();
        let view = db.view().unwrap();
        for query in &case.db.reopened_queries {
            compare_query(
                &label,
                query,
                view.querier(query.start..query.end),
                &mut counts,
            );
        }
        drop(view);
        let added = after_repair_timestamps(&db);
        assert_eq!(added, case.db.reopened, "{label} appended sample");
        counts.reopened += usize::from(!added.is_empty());
        assert!(
            !listing(&root.0)
                .keys()
                .any(|path| path.extension().is_some_and(|ext| ext == "repair")),
            "{label} leftover repair file"
        );
    }
    // Go's 5 failures plus the 3 refused checkpoint layouts.
    assert_eq!(
        (
            counts.opens,
            counts.failures,
            counts.repairs,
            counts.reopened
        ),
        (33, 8, 18, 33)
    );
    assert_eq!(counts.queries, 2 * 33 * 4);
}

// Scenario tests beyond the Go layouts. Expected heads come from `Tsdb`,
// whose simulated repair `buffered_wal_repair_matches_go` checks against Go.

fn scratch(name: &str) -> TempDir {
    let root = std::env::temp_dir().join(format!("wal-repair-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    TempDir(root)
}

type Dump = Vec<(Labels, Vec<(i64, u64)>)>;

fn dump(db: &Tsdb) -> Dump {
    let querier = db.querier(i64::MIN..i64::MAX).unwrap();
    querier
        .select(&[])
        .unwrap()
        .map(|series| {
            let series = series.unwrap();
            let points = series
                .samples()
                .unwrap()
                .map(|sample| {
                    let sample = sample.unwrap();
                    let SampleValue::Float(value) = sample.value else {
                        panic!("float sample");
                    };
                    (sample.timestamp, value.to_bits())
                })
                .collect();
            (labels(series.labels()), points)
        })
        .collect()
}

/// Reader offsets after each record of a segment, like Go `Reader.Offset`.
fn record_ends(path: &Path) -> Vec<u64> {
    let mut reader = prometheus_tsdb::WalReader::new(fs::File::open(path).unwrap());
    let mut ends = Vec::new();
    while let Some(record) = reader.next() {
        record.unwrap();
        ends.push(reader.offset());
    }
    ends
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else if entry.file_name() != "lock" {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Opens `root` with `Db`, checks its head equals `Tsdb`'s simulated Go
/// repair of the same files, and returns it with that head.
fn open_repaired(root: &Path, options: &DbOptions, wbl: bool) -> (Db, Dump) {
    let copy = scratch(&format!(
        "{}-expected",
        root.file_name().unwrap().to_string_lossy()
    ));
    copy_dir(root, &copy.0);
    let expected_db = Tsdb::open_with_options(&copy.0, options.replay.clone()).unwrap();
    let repair = expected_db.replay_stats().wal_repair.expect("needs repair");
    assert_eq!(repair.wbl, wbl);
    let expected = dump(&expected_db);
    drop(expected_db);
    let db = Db::open_with_options(root, options.clone()).unwrap();
    assert_eq!(dump(&db.view().unwrap()), expected);
    // Reopening needs no further repair and keeps the same head.
    drop(db);
    let reopened = Tsdb::open_with_options(root, options.replay.clone()).unwrap();
    assert_eq!(reopened.replay_stats().wal_repair, None);
    assert_eq!(dump(&reopened), expected);
    drop(reopened);
    (
        Db::open_with_options(root, options.clone()).unwrap(),
        expected,
    )
}

fn append_one(db: &Db, timestamp: i64) {
    let mut appender = db.appender();
    appender
        .append(None, &[("__name__", "a")], timestamp, timestamp as f64)
        .unwrap();
    appender.commit().unwrap();
}

fn timestamps(dump: &Dump) -> Vec<i64> {
    dump.iter()
        .flat_map(|(_, points)| points.iter().map(|p| p.0))
        .collect()
}

/// The audit reproduction of issue #29: a torn WAL tail must not make the
/// directory unopenable.
#[test]
fn db_open_repairs_torn_wal_tail() {
    let root = scratch("torn-tail");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    for i in 0..100 {
        append_one(&db, i * 1000);
    }
    drop(db);
    let segment = root.0.join("wal/00000000");
    // A series record, then one samples record per commit.
    let ends = record_ends(&segment);
    assert_eq!(ends.len(), 101);
    let file = fs::OpenOptions::new().write(true).open(&segment).unwrap();
    file.set_len(ends[50] + 10).unwrap();
    drop(file);
    for reference in prometheus_tsdb::wal_segment_refs(root.0.join("wal")).unwrap() {
        if reference.index > 0 {
            assert_eq!(fs::metadata(&reference.path).unwrap().len(), 0);
            fs::remove_file(&reference.path).unwrap();
        }
    }
    let (db, expected) = open_repaired(&root.0, &options, false);
    assert_eq!(
        timestamps(&expected),
        (0..50).map(|i| i * 1000).collect::<Vec<_>>()
    );
    // Go rewrites the kept records and pads the last page.
    assert_eq!(fs::metadata(&segment).unwrap().len() % (32 * 1024), 0);
    assert_eq!(record_ends(&segment).len(), 51);
    append_one(&db, 200_000);
    drop(db);
    let db = Db::open_with_options(&root.0, options).unwrap();
    let mut want: Vec<_> = (0..50).map(|i| i * 1000).collect();
    want.push(200_000);
    assert_eq!(timestamps(&dump(&db.view().unwrap())), want);
}

/// Corruption in an earlier segment discards the rest of it and every later
/// segment, as Go does.
#[test]
fn db_open_repairs_mid_wal_corruption() {
    let root = scratch("mid-wal");
    let options = db_open_options();
    for session in 0..2 {
        let db = Db::open_with_options(&root.0, options.clone()).unwrap();
        for i in 0..10 {
            append_one(&db, (session * 10 + i) * 1000);
        }
    }
    let wal = root.0.join("wal");
    let first = wal.join("00000000");
    let ends = record_ends(&first);
    assert_eq!(ends.len(), 11);
    assert!(fs::metadata(wal.join("00000001")).unwrap().len() > 0);
    // Flip a payload byte of the sixth samples record.
    let mut bytes = fs::read(&first).unwrap();
    bytes[ends[5] as usize + 9] ^= 0x40;
    fs::write(&first, bytes).unwrap();
    let (db, expected) = open_repaired(&root.0, &options, false);
    assert_eq!(
        timestamps(&expected),
        (0..5).map(|i| i * 1000).collect::<Vec<_>>()
    );
    let indexes: Vec<_> = prometheus_tsdb::wal_segment_refs(&wal)
        .unwrap()
        .into_iter()
        .map(|reference| reference.index)
        .collect();
    // The data in 00000001 is gone; the two reopenings created 00000001 and 00000002.
    assert_eq!(indexes, [0, 1, 2]);
    append_one(&db, 100_000);
    drop(db);
    let db = Db::open_with_options(&root.0, options).unwrap();
    let mut want: Vec<_> = (0..5).map(|i| i * 1000).collect();
    want.push(100_000);
    assert_eq!(timestamps(&dump(&db.view().unwrap())), want);
}

/// A torn WBL tail is repaired in the WBL, keeping the whole WAL.
#[test]
fn db_open_repairs_torn_wbl_tail() {
    let root = scratch("torn-wbl");
    let options = DbOptions {
        out_of_order_time_window_ms: 1_000_000,
        head_chunks_mmap_interval: None,
        ..db_open_options()
    };
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_one(&db, 500_000);
    for i in 1..=20 {
        append_one(&db, i * 1000);
    }
    drop(db);
    let segment = root.0.join("wbl/00000000");
    let ends = record_ends(&segment);
    let file = fs::OpenOptions::new().write(true).open(&segment).unwrap();
    file.set_len(ends[ends.len() / 2] + 5).unwrap();
    drop(file);
    let (db, expected) = open_repaired(&root.0, &options, true);
    let kept = timestamps(&expected);
    assert!(kept.contains(&500_000), "{kept:?}");
    assert!(kept.len() > 1 && kept.len() < 21, "{kept:?}");
    append_one(&db, 400_000);
    drop(db);
    let db = Db::open_with_options(&root.0, options).unwrap();
    let mut want = kept.clone();
    want.push(400_000);
    want.sort();
    assert_eq!(timestamps(&dump(&db.view().unwrap())), want);
}

fn flip_payload_byte(segment: &Path, record_start: u64) {
    let mut bytes = fs::read(segment).unwrap();
    bytes[record_start as usize + 9] ^= 0x40;
    fs::write(segment, bytes).unwrap();
}

/// With a chunk snapshot (#66), replay starts at the snapshot offset and
/// reports the corruption at its absolute byte offset in the segment. The
/// repair must keep the records replay kept, at the same snapshot position.
#[test]
fn db_open_repairs_wal_after_chunk_snapshot_position() {
    let root = scratch("snapshot-offset");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    for timestamp in [1000, 2000, 3000] {
        append_one(&db, timestamp);
    }
    drop(db);
    let segment = root.0.join("wal/00000000");
    let ends = record_ends(&segment);
    assert_eq!(ends.len(), 4);
    // The snapshot position is one page into the segment.
    let mut bytes = vec![0; 32 * 1024];
    bytes.extend(fs::read(&segment).unwrap());
    fs::write(&segment, bytes).unwrap();
    // Corrupt the samples record of 3000.
    flip_payload_byte(&segment, 32 * 1024 + ends[2]);
    let snapshot = root.0.join("chunk_snapshot.000000.0000032768");
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();
    let options = DbOptions {
        replay: ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..options.replay
        },
        ..options
    };
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    assert_eq!(timestamps(&dump(&db.view().unwrap())), [1000, 2000]);
    append_one(&db, 4000);
    drop(db);
    let db = Db::open_with_options(&root.0, options).unwrap();
    assert_eq!(timestamps(&dump(&db.view().unwrap())), [1000, 2000, 4000]);
}

fn out_of_order_options() -> DbOptions {
    DbOptions {
        out_of_order_time_window_ms: 1_000_000,
        head_chunks_mmap_interval: None,
        ..db_open_options()
    }
}

/// Go skips the WBL after repairing the WAL, and repairs the WBL on the next
/// opening, deleting the WBL segments written in between. `Db` repairs both
/// before accepting writes.
#[test]
fn db_open_repairs_wal_and_wbl_before_writing() {
    let root = scratch("wal-and-wbl");
    let options = out_of_order_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    for timestamp in [500_000, 100_000, 200_000] {
        append_one(&db, timestamp);
    }
    drop(db);
    for log in ["wal", "wbl"] {
        let segment = root.0.join(log).join("00000000");
        let ends = record_ends(&segment);
        assert!(ends.len() >= 2, "{log}: {ends:?}");
        flip_payload_byte(&segment, ends[ends.len() - 2]);
    }
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_one(&db, 400_000);
    drop(db);
    let db = Db::open_with_options(&root.0, options).unwrap();
    let kept = timestamps(&dump(&db.view().unwrap()));
    assert!(kept.contains(&500_000), "{kept:?}");
    assert!(kept.contains(&400_000), "{kept:?}");
}

fn append_named(db: &Db, name: &str, timestamp: i64) {
    let mut appender = db.appender();
    appender
        .append(None, &[("__name__", name)], timestamp, timestamp as f64)
        .unwrap();
    appender.commit().unwrap();
}

/// A WAL repair that loses a series definition must not hand its reference
/// to a new series: the intact WBL still holds samples for it.
#[test]
fn db_open_after_wal_repair_does_not_reuse_wbl_references() {
    let root = scratch("wbl-reference");
    let options = out_of_order_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "old", 600_000);
    append_named(&db, "old", 100_000);
    drop(db);
    // Corrupt the series record, the first of the WAL.
    flip_payload_byte(&root.0.join("wal/00000000"), 0);
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "new", 700_000);
    drop(db);
    let db = Db::open_with_options(&root.0, options).unwrap();
    let want: Dump = vec![(
        vec![["__name__".to_string(), "new".to_string()]],
        vec![(700_000, 700_000f64.to_bits())],
    )];
    assert_eq!(dump(&db.view().unwrap()), want);
}

/// Issue #66 item 1: resuming from a non-page-aligned chunk snapshot offset
/// must validate 32 KiB page boundaries and padding against absolute segment
/// offsets rather than resetting `offset` to 0.
#[test]
fn unaligned_chunk_snapshot_resume_handles_page_boundaries_and_padding() {
    let root = scratch("unaligned-snapshot-resume");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    // Write a short series+sample before the snapshot so the resume offset is
    // non-zero and not 32 KiB aligned.
    append_named(&db, "pre", 1000);
    let segment = root.0.join("wal/00000000");
    let snap_offset = *record_ends(&segment).last().unwrap();
    assert!(snap_offset > 0 && !snap_offset.is_multiple_of(32 * 1024));

    // Append a large series record crossing the real 32 KiB page boundary and
    // `snap_offset + 32768`, then a trailing sample.
    let big_label = "x".repeat(35 * 1024);
    let mut app = db.appender();
    let big_ref = app
        .append(
            None,
            &[("__name__", "big"), ("pad", big_label.as_str())],
            2000,
            2000.0,
        )
        .unwrap();
    app.commit().unwrap();
    let mut app = db.appender();
    app.append(
        Some(big_ref),
        &[("__name__", "big"), ("pad", big_label.as_str())],
        3000,
        3000.0,
    )
    .unwrap();
    app.commit().unwrap();
    let last_end = *record_ends(&segment).last().unwrap();
    assert!(last_end > snap_offset + 32 * 1024);
    drop(db);

    // Create an empty chunk snapshot pointing at the unaligned offset.
    let snapshot = root
        .0
        .join(format!("chunk_snapshot.000000.{snap_offset:010}"));
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    // Both the default helper-thread stream and the budgeted stream must
    // replay all post-snapshot records cleanly across the real page boundary
    // and the final zero-padded page.
    for max_head_bytes in [None, Some(128 << 20)] {
        let replay_opts = ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            max_head_bytes,
            ..options.replay.clone()
        };
        let tsdb = Tsdb::open_with_options(&root.0, replay_opts).unwrap();
        assert_eq!(tsdb.replay_stats().wal_repair, None);
        let replayed = dump(&tsdb);
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].0[0], ["__name__", "big"]);
        assert_eq!(
            replayed[0].1,
            [(2000, 2000f64.to_bits()), (3000, 3000f64.to_bits()),]
        );
    }

    // Truncating the segment right after the last record (mid-page, unpadded,
    // as after a crash without Close) must also replay cleanly via synthetic
    // page padding aligned to the real segment offset.
    let unpadded = fs::read(&segment).unwrap();
    assert!(!last_end.is_multiple_of(32 * 1024));
    fs::write(&segment, &unpadded[..last_end as usize]).unwrap();
    let tsdb = Tsdb::open_with_options(
        &root.0,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..options.replay
        },
    )
    .unwrap();
    assert_eq!(tsdb.replay_stats().wal_repair, None);
    assert_eq!(timestamps(&dump(&tsdb)), [2000, 3000]);
}

/// Issue #66 item 1: corruption after an unaligned chunk snapshot offset must
/// report the exact absolute byte offset in `WalRepair::offset`, and `Db::open`
/// must repair the segment while preserving real 32 KiB page alignment.
#[test]
fn unaligned_chunk_snapshot_corruption_reports_absolute_offset_and_repairs() {
    let root = scratch("unaligned-snapshot-repair");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "pre", 1000);
    let segment = root.0.join("wal/00000000");
    let snap_offset = *record_ends(&segment).last().unwrap();
    assert!(snap_offset > 0 && !snap_offset.is_multiple_of(32 * 1024));

    // Write a large post-snapshot record crossing real page 0->1 and
    // `snap_offset + 32768`, then a valid sample, then a sample we corrupt.
    let big_label = "y".repeat(35 * 1024);
    let mut app = db.appender();
    let big_ref = app
        .append(
            None,
            &[("__name__", "big"), ("pad", big_label.as_str())],
            2000,
            2000.0,
        )
        .unwrap();
    app.commit().unwrap();
    for ts in [3000, 4000] {
        let mut app = db.appender();
        app.append(
            Some(big_ref),
            &[("__name__", "big"), ("pad", big_label.as_str())],
            ts,
            ts as f64,
        )
        .unwrap();
        app.commit().unwrap();
    }
    drop(db);

    let ends = record_ends(&segment);
    // Records: pre-series, pre-sample (snap_offset), big-series, big-2000, big-3000, big-4000.
    assert_eq!(ends.len(), 6);
    let corrupt_start = ends[4];
    let corrupt_end = ends[5];
    assert!(corrupt_start > snap_offset + 32 * 1024);
    flip_payload_byte(&segment, corrupt_start);

    let snapshot = root
        .0
        .join(format!("chunk_snapshot.000000.{snap_offset:010}"));
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    let replay_opts = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        ..options.replay.clone()
    };
    let tsdb = Tsdb::open_with_options(&root.0, replay_opts.clone()).unwrap();
    assert_eq!(
        tsdb.replay_stats().wal_repair,
        Some(WalRepair {
            wbl: false,
            segment: 0,
            offset: corrupt_end,
        })
    );
    assert_eq!(timestamps(&dump(&tsdb)), [2000, 3000]);
    drop(tsdb);

    // Db::open repairs segment 0, preserving [0..snap_offset] and rewriting
    // the kept records aligned to real 32 KiB pages.
    let db_opts = DbOptions {
        replay: replay_opts.clone(),
        ..options
    };
    let db = Db::open_with_options(&root.0, db_opts.clone()).unwrap();
    assert_eq!(timestamps(&dump(&db.view().unwrap())), [2000, 3000]);
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "big"), ("pad", big_label.as_str())],
        5000,
        5000.0,
    )
    .unwrap();
    app.commit().unwrap();
    drop(db);

    let reopened = Tsdb::open_with_options(&root.0, replay_opts).unwrap();
    assert_eq!(reopened.replay_stats().wal_repair, None);
    assert_eq!(timestamps(&dump(&reopened)), [2000, 3000, 5000]);
}

/// Issue #66 item 1: a chunk snapshot whose offset exceeds the WAL segment
/// length still skips that segment cleanly without error.
#[test]
fn chunk_snapshot_offset_past_segment_end_skips_cleanly() {
    let root = scratch("snapshot-short-segment");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "seg0", 1000);
    drop(db);
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "seg1", 2000);
    drop(db);

    // Truncate segment 0 to be strictly shorter than the snapshot offset.
    let seg0 = root.0.join("wal/00000000");
    let short_len = 128usize;
    let bytes = fs::read(&seg0).unwrap();
    fs::write(&seg0, &bytes[..short_len]).unwrap();

    let snapshot = root.0.join("chunk_snapshot.000000.0000010000");
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    let tsdb = Tsdb::open_with_options(
        &root.0,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..options.replay
        },
    )
    .unwrap();
    assert_eq!(tsdb.replay_stats().wal_repair, None);
    let replayed = dump(&tsdb);
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].0, [["__name__", "seg1"]]);
    assert_eq!(replayed[0].1, [(2000, 2000f64.to_bits())]);
}

/// Upgrade compatibility (#66): a WAL segment rewritten by an older version
/// with snapshot-relative 32 KiB page framing after an unaligned chunk
/// snapshot offset must replay cleanly, migrate in place on `Db::open`, and
/// never trigger destructive repair that deletes later WAL segments.
#[test]
fn legacy_snapshot_relative_repaired_wal_migrates_without_losing_later_segments() {
    let root = scratch("legacy-snapshot-relative-upgrade");
    let options = db_open_options();
    // Create segment 0 with `pre` at 1000 (giving an unaligned snapshot offset)
    // followed by a >32 KiB series record (`big`) and sample 2000.
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "pre", 1000);
    let seg0 = root.0.join("wal/00000000");
    let snap_offset = *record_ends(&seg0).last().unwrap();
    assert!(snap_offset > 0 && !snap_offset.is_multiple_of(32 * 1024));

    let big_label = "z".repeat(35 * 1024);
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "big"), ("pad", big_label.as_str())],
        2000,
        2000.0,
    )
    .unwrap();
    app.commit().unwrap();
    drop(db);

    // Create segment 1 with a later acknowledged write at 4000.
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "later", 4000);
    drop(db);
    assert!(root.0.join("wal/00000001").exists());

    // Rewrite segment 0 in the legacy snapshot-relative layout: keep
    // [0..snap_offset], then frame post-snapshot records starting at page
    // offset 0 (so the first fragment of `big` crosses real page 0->1 and the
    // file ends at `snap_offset + k * 32768`).
    let mut seg0_records: Vec<Vec<u8>> =
        prometheus_tsdb::WalReader::new(fs::File::open(&seg0).unwrap())
            .map(Result::unwrap)
            .collect();
    // Skip pre-series and pre-sample records (before snap_offset).
    let post_records = seg0_records.split_off(2);
    let prefix = fs::read(&seg0).unwrap()[..snap_offset as usize].to_vec();
    // Encode post_records starting at byte 0 of a fresh segment, then append
    // those snapshot-relative pages directly after `prefix`.
    let rel_bytes = {
        const PAGE: usize = 32 * 1024;
        const HEADER: usize = 7;
        let mut out = Vec::new();
        let mut page = vec![0u8; PAGE];
        let mut alloc = 0usize;
        for record in &post_records {
            if PAGE - alloc < HEADER {
                out.extend_from_slice(&page);
                page.fill(0);
                alloc = 0;
            }
            let mut rest = record.as_slice();
            let mut first = true;
            while first || !rest.is_empty() {
                let len = rest.len().min(PAGE - alloc - HEADER);
                let (part, tail) = rest.split_at(len);
                let kind = match (first, tail.is_empty()) {
                    (true, true) => 1u8,
                    (false, true) => 4,
                    (true, false) => 2,
                    (false, false) => 3,
                };
                page[alloc] = kind;
                page[alloc + 1..alloc + 3].copy_from_slice(&(len as u16).to_be_bytes());
                page[alloc + 3..alloc + 7].copy_from_slice(&crc32c::crc32c(part).to_be_bytes());
                page[alloc + HEADER..alloc + HEADER + len].copy_from_slice(part);
                alloc += HEADER + len;
                if PAGE - alloc < HEADER {
                    out.extend_from_slice(&page);
                    page.fill(0);
                    alloc = 0;
                }
                rest = tail;
                first = false;
            }
        }
        out.extend_from_slice(&page);
        out
    };
    let mut legacy_seg0 = prefix;
    legacy_seg0.extend_from_slice(&rel_bytes);
    assert!(
        (legacy_seg0.len() as u64 - snap_offset).is_multiple_of(32 * 1024)
            && !(legacy_seg0.len() as u64).is_multiple_of(32 * 1024)
    );
    // Also verify trimming one trailing padding byte (so length after
    // snap_offset is no longer a 32 KiB multiple) still detects and migrates
    // the legacy segment without triggering destructive repair.
    let mut trimmed_seg0 = legacy_seg0.clone();
    trimmed_seg0.pop();
    assert!(!(trimmed_seg0.len() as u64 - snap_offset).is_multiple_of(32 * 1024));
    fs::write(&seg0, &trimmed_seg0).unwrap();

    let snapshot = root
        .0
        .join(format!("chunk_snapshot.000000.{snap_offset:010}"));
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    let replay_opts = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        ..options.replay.clone()
    };

    // Read-only Tsdb replays both segment 0 (2000) and segment 1 (4000) cleanly
    // without reporting a repair or modifying disk.
    let tsdb = Tsdb::open_with_options(&root.0, replay_opts.clone()).unwrap();
    assert_eq!(tsdb.replay_stats().wal_repair, None);
    assert_eq!(timestamps(&dump(&tsdb)), [2000, 4000]);
    drop(tsdb);

    // Writable Db migrates segment 0 in place to real 32 KiB alignment while
    // preserving segment 1 and accepting new writes.
    let db_opts = DbOptions {
        replay: replay_opts.clone(),
        ..options
    };
    let db = Db::open_with_options(&root.0, db_opts).unwrap();
    assert!(root.0.join("wal/00000001").exists());
    assert!(fs::metadata(&seg0).unwrap().len().is_multiple_of(32 * 1024));
    assert_eq!(timestamps(&dump(&db.view().unwrap())), [2000, 4000]);
    append_named(&db, "zz-after-upgrade", 5000);
    drop(db);

    let reopened = Tsdb::open_with_options(&root.0, replay_opts).unwrap();
    assert_eq!(reopened.replay_stats().wal_repair, None);
    assert_eq!(timestamps(&dump(&reopened)), [2000, 4000, 5000]);
}

/// Upgrade compatibility (#66): a legacy snapshot-relative segment that ALSO
/// has a damaged later record must still keep its earlier valid records on
/// replay and repair into real 32 KiB page alignment.
#[test]
fn damaged_legacy_snapshot_relative_wal_repairs_and_keeps_prior_records() {
    let root = scratch("damaged-legacy-snapshot-relative");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "pre", 1000);
    let seg0 = root.0.join("wal/00000000");
    let snap_offset = *record_ends(&seg0).last().unwrap();
    assert!(snap_offset > 0 && !snap_offset.is_multiple_of(32 * 1024));

    let big_label = "q".repeat(35 * 1024);
    let mut app = db.appender();
    let big_ref = app
        .append(
            None,
            &[("__name__", "big"), ("pad", big_label.as_str())],
            2000,
            2000.0,
        )
        .unwrap();
    app.commit().unwrap();
    let mut app = db.appender();
    app.append(
        Some(big_ref),
        &[("__name__", "big"), ("pad", big_label.as_str())],
        3000,
        3000.0,
    )
    .unwrap();
    app.commit().unwrap();
    drop(db);

    let mut seg0_records: Vec<Vec<u8>> =
        prometheus_tsdb::WalReader::new(fs::File::open(&seg0).unwrap())
            .map(Result::unwrap)
            .collect();
    let post_records = seg0_records.split_off(2);
    assert_eq!(post_records.len(), 3); // big-series, big-2000, big-3000
    let prefix = fs::read(&seg0).unwrap()[..snap_offset as usize].to_vec();

    // Encode post_records with legacy snapshot-relative page framing starting at 0.
    let (mut rel_bytes, rel_ends) = {
        const PAGE: usize = 32 * 1024;
        const HEADER: usize = 7;
        let mut out = Vec::new();
        let mut page = vec![0u8; PAGE];
        let mut alloc = 0usize;
        let mut ends = Vec::new();
        for record in &post_records {
            if PAGE - alloc < HEADER {
                out.extend_from_slice(&page);
                page.fill(0);
                alloc = 0;
            }
            let mut rest = record.as_slice();
            let mut first = true;
            while first || !rest.is_empty() {
                let len = rest.len().min(PAGE - alloc - HEADER);
                let (part, tail) = rest.split_at(len);
                let kind = match (first, tail.is_empty()) {
                    (true, true) => 1u8,
                    (false, true) => 4,
                    (true, false) => 2,
                    (false, false) => 3,
                };
                page[alloc] = kind;
                page[alloc + 1..alloc + 3].copy_from_slice(&(len as u16).to_be_bytes());
                page[alloc + 3..alloc + 7].copy_from_slice(&crc32c::crc32c(part).to_be_bytes());
                page[alloc + HEADER..alloc + HEADER + len].copy_from_slice(part);
                alloc += HEADER + len;
                if PAGE - alloc < HEADER {
                    out.extend_from_slice(&page);
                    page.fill(0);
                    alloc = 0;
                }
                rest = tail;
                first = false;
            }
            ends.push((out.len() + alloc) as u64);
        }
        out.extend_from_slice(&page);
        (out, ends)
    };
    // Damage the final record (3000) after `big` (2000).
    let bad_start = rel_ends[1] as usize;
    let bad_end = rel_ends[2];
    rel_bytes[bad_start + 7] ^= 1;

    let mut legacy_seg0 = prefix;
    legacy_seg0.extend_from_slice(&rel_bytes);
    fs::write(&seg0, &legacy_seg0).unwrap();

    let snapshot = root
        .0
        .join(format!("chunk_snapshot.000000.{snap_offset:010}"));
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    let replay_opts = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        ..options.replay.clone()
    };
    let tsdb = Tsdb::open_with_options(&root.0, replay_opts.clone()).unwrap();
    assert_eq!(
        tsdb.replay_stats().wal_repair,
        Some(WalRepair {
            wbl: false,
            segment: 0,
            offset: snap_offset + bad_end,
        })
    );
    assert_eq!(timestamps(&dump(&tsdb)), [2000]);
    drop(tsdb);

    let db_opts = DbOptions {
        replay: replay_opts.clone(),
        ..options
    };
    let db = Db::open_with_options(&root.0, db_opts).unwrap();
    assert!(fs::metadata(&seg0).unwrap().len().is_multiple_of(32 * 1024));
    assert_eq!(timestamps(&dump(&db.view().unwrap())), [2000]);
    drop(db);

    let reopened = Tsdb::open_with_options(&root.0, replay_opts).unwrap();
    assert_eq!(reopened.replay_stats().wal_repair, None);
    assert_eq!(timestamps(&dump(&reopened)), [2000]);
}

/// Regression test (#66): legacy snapshot-relative detection must not turn a
/// repairable corruption into a fatal `LimitExceeded` error when an oversized
/// record sits after the corruption.
#[test]
fn unaligned_chunk_snapshot_repair_ignores_oversized_record_past_corruption() {
    let root = scratch("unaligned-snapshot-limit-past-corrupt");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "pre", 1000);
    let seg0 = root.0.join("wal/00000000");
    let snap_offset = *record_ends(&seg0).last().unwrap();
    assert!(snap_offset > 0 && !snap_offset.is_multiple_of(32 * 1024));

    append_named(&db, "keep", 2000);
    append_named(&db, "bad", 3000);
    let big_label = "m".repeat(4096);
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "oversized"), ("pad", big_label.as_str())],
        4000,
        4000.0,
    )
    .unwrap();
    app.commit().unwrap();
    drop(db);

    let ends = record_ends(&seg0);
    // Records: pre-s, pre-1000, keep-s, keep-2000, bad-s, bad-3000, big-s, big-4000.
    assert_eq!(ends.len(), 8);
    let bad_start = ends[4];
    let bad_end = ends[5];
    flip_payload_byte(&seg0, bad_start);

    let snapshot = root
        .0
        .join(format!("chunk_snapshot.000000.{snap_offset:010}"));
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    // Limit `max_record_bytes` below the oversized record (4096 bytes) that
    // sits past the corrupted `bad` record: replay must repair at `bad_end`
    // rather than failing with `LimitExceeded`.
    let replay_opts = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        max_record_bytes: 1024,
        ..options.replay
    };
    let tsdb = Tsdb::open_with_options(&root.0, replay_opts).unwrap();
    assert_eq!(
        tsdb.replay_stats().wal_repair,
        Some(WalRepair {
            wbl: false,
            segment: 0,
            offset: bad_end,
        })
    );
    assert_eq!(timestamps(&dump(&tsdb)), [2000]);
}

/// Regression test (#66): a record-size limit hit while probing a legacy
/// snapshot-relative WAL segment must fail with `LimitExceeded` and preserve
/// all WAL segments rather than falling through to destructive repair.
#[test]
fn legacy_snapshot_relative_wal_with_record_limit_fails_without_erasing_data() {
    let root = scratch("legacy-snapshot-limit-preserves-data");
    let options = db_open_options();
    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "pre", 1000);
    let seg0 = root.0.join("wal/00000000");
    let snap_offset = *record_ends(&seg0).last().unwrap();
    assert!(snap_offset > 0 && !snap_offset.is_multiple_of(32 * 1024));

    let big_label = "w".repeat(35 * 1024);
    let mut app = db.appender();
    app.append(
        None,
        &[("__name__", "big"), ("pad", big_label.as_str())],
        2000,
        2000.0,
    )
    .unwrap();
    app.commit().unwrap();
    drop(db);

    let db = Db::open_with_options(&root.0, options.clone()).unwrap();
    append_named(&db, "later", 4000);
    drop(db);
    let seg1 = root.0.join("wal/00000001");
    let seg1_before = fs::read(&seg1).unwrap();

    // Rewrite segment 0 in legacy snapshot-relative layout starting at `snap_offset`.
    let mut seg0_records: Vec<Vec<u8>> =
        prometheus_tsdb::WalReader::new(fs::File::open(&seg0).unwrap())
            .map(Result::unwrap)
            .collect();
    let post_records = seg0_records.split_off(2);
    let prefix = fs::read(&seg0).unwrap()[..snap_offset as usize].to_vec();
    let rel_bytes = {
        const PAGE: usize = 32 * 1024;
        const HEADER: usize = 7;
        let mut out = Vec::new();
        let mut page = vec![0u8; PAGE];
        let mut alloc = 0usize;
        for record in &post_records {
            if PAGE - alloc < HEADER {
                out.extend_from_slice(&page);
                page.fill(0);
                alloc = 0;
            }
            let mut rest = record.as_slice();
            let mut first = true;
            while first || !rest.is_empty() {
                let len = rest.len().min(PAGE - alloc - HEADER);
                let (part, tail) = rest.split_at(len);
                let kind = match (first, tail.is_empty()) {
                    (true, true) => 1u8,
                    (false, true) => 4,
                    (true, false) => 2,
                    (false, false) => 3,
                };
                page[alloc] = kind;
                page[alloc + 1..alloc + 3].copy_from_slice(&(len as u16).to_be_bytes());
                page[alloc + 3..alloc + 7].copy_from_slice(&crc32c::crc32c(part).to_be_bytes());
                page[alloc + HEADER..alloc + HEADER + len].copy_from_slice(part);
                alloc += HEADER + len;
                if PAGE - alloc < HEADER {
                    out.extend_from_slice(&page);
                    page.fill(0);
                    alloc = 0;
                }
                rest = tail;
                first = false;
            }
        }
        out.extend_from_slice(&page);
        out
    };
    let mut legacy_seg0 = prefix;
    legacy_seg0.extend_from_slice(&rel_bytes);
    fs::write(&seg0, &legacy_seg0).unwrap();

    let snapshot = root
        .0
        .join(format!("chunk_snapshot.000000.{snap_offset:010}"));
    fs::create_dir(&snapshot).unwrap();
    fs::write(snapshot.join("00000000"), []).unwrap();

    // Opening with a 4 KiB record cap must fail with LimitExceeded instead of
    // treating the legacy segment as corrupt and wiping segment 0 / segment 1.
    let capped_replay = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        max_record_bytes: 4096,
        ..options.replay.clone()
    };
    let err = Tsdb::open_with_options(&root.0, capped_replay.clone()).unwrap_err();
    assert!(
        matches!(err.kind(), prometheus_tsdb::ErrorKind::LimitExceeded { .. }),
        "unexpected error: {err:?}"
    );
    let capped_db = DbOptions {
        replay: capped_replay,
        ..options.clone()
    };
    let err = Db::open_with_options(&root.0, capped_db).unwrap_err();
    assert!(
        matches!(err.kind(), prometheus_tsdb::ErrorKind::LimitExceeded { .. }),
        "unexpected error: {err:?}"
    );
    assert_eq!(fs::read(&seg0).unwrap(), legacy_seg0);
    assert_eq!(fs::read(&seg1).unwrap(), seg1_before);

    // Reopening with the default record limit preserves and recovers all data.
    let full_replay = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        ..options.replay
    };
    let tsdb = Tsdb::open_with_options(&root.0, full_replay).unwrap();
    assert_eq!(tsdb.replay_stats().wal_repair, None);
    assert_eq!(timestamps(&dump(&tsdb)), [2000, 4000]);
}
