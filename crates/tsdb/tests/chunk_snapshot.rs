//! Go chunk-snapshot startup: series, tombstones, exemplars, samples and chunks.
//!
//! Every expectation comes from actual Go `tsdb.Open` and `OpenDBReadOnly`
//! over directories written by real Go DBs closed with
//! `EnableMemorySnapshotOnShutdown`, then extended or damaged.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::{
    ChunkSnapshotStatus, FloatChunkEncoding, Matcher, ReadOnlyDb, ReplayOptions, Result,
    SelectHints, Shard, Tsdb, TsdbQuerier,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

type Labels = Vec<[String; 2]>;

#[derive(Deserialize)]
struct File {
    path: String,
    hex: String,
    size: usize,
}
#[derive(Debug, Deserialize, PartialEq)]
struct HeadSeries {
    #[serde(rename = "ref")]
    reference: u64,
    labels: Option<Labels>,
    #[serde(default)]
    intervals: Vec<[i64; 2]>,
}
#[derive(Deserialize)]
struct SampleSeries {
    labels: Labels,
    points: Vec<usize>,
    seek: Vec<Vec<Option<usize>>>,
    #[serde(default)]
    error: String,
}
#[derive(Deserialize)]
struct ChunkSeries {
    labels: Labels,
    chunks: Vec<usize>,
    #[serde(default)]
    error: String,
}
#[derive(Deserialize)]
struct Query {
    start: i64,
    end: i64,
    untrimmed: bool,
    #[serde(default)]
    error: String,
    series: Vec<SampleSeries>,
    #[serde(default)]
    chunk_error: String,
    chunk_series: Vec<ChunkSeries>,
}
#[derive(Debug, Deserialize, PartialEq, PartialOrd, Eq, Ord)]
struct ExemplarPoint {
    labels: Labels,
    time: i64,
    bits: String,
}
#[derive(Debug, Deserialize, PartialEq, PartialOrd, Eq, Ord)]
struct ExemplarSeries {
    labels: Labels,
    exemplars: Vec<ExemplarPoint>,
}
#[derive(Deserialize)]
struct Probe {
    end: i64,
    sharding_error: bool,
}
#[derive(Deserialize)]
struct Spec {
    name: String,
    snapshot: bool,
    modern: bool,
    max_exemplars: usize,
    read_only: bool,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Stats {
    num_series: u64,
    num_stale_series: u64,
    num_native_histogram_series: u64,
    tombstones_total: u64,
    min_ooo_time: i64,
    max_ooo_time: i64,
}
#[derive(Deserialize)]
struct Policy {
    policy: Spec,
    #[serde(default)]
    error: String,
    snapshot_replay_errors: f64,
    wal_corruptions: f64,
    snapshot_deleted: bool,
    head_series: Option<Vec<HeadSeries>>,
    tombstones: Option<Vec<HeadSeries>>,
    exemplars: Option<Vec<ExemplarSeries>>,
    head_min_time: Option<i64>,
    head_max_time: Option<i64>,
    head_stats: Option<Stats>,
    probes: Vec<Probe>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}
#[derive(Deserialize)]
struct Input {
    name: String,
    modern_writer: bool,
}
#[derive(Deserialize)]
struct Case {
    input: Input,
    files: Vec<File>,
    dirs: Vec<String>,
    targets: Vec<Vec<i64>>,
    points: Vec<Value>,
    chunks: Vec<Chunk>,
    policies: Vec<Policy>,
}

struct Directory(PathBuf);
impl Directory {
    fn new(case: &Case) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-chunk-snapshot-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for dir in &case.dirs {
            fs::create_dir_all(result.0.join(dir))?;
        }
        for file in &case.files {
            fs::write(result.0.join(&file.path), contents(file))?;
        }
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn contents(file: &File) -> Vec<u8> {
    let mut bytes = support::unhex(&file.hex);
    bytes.resize(file.size, 0);
    bytes
}
fn listing(root: &Path) -> BTreeSet<String> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeSet<String>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if path.is_dir() {
                out.insert(format!("{rel}/"));
                walk(root, &path, out);
            } else {
                out.insert(rel);
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(root, root, &mut out);
    out
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    cases: usize,
    policies: usize,
    queries: usize,
    series: usize,
    samples: usize,
    seeks: usize,
    chunks: usize,
    head_series: usize,
    tombstone_groups: usize,
    exemplars: usize,
    probes: usize,
    snapshot_failures: usize,
    wal_repairs: usize,
}
impl Counts {
    fn add(&mut self, case: &Case) {
        self.cases += 1;
        for p in &case.policies {
            self.policies += 1;
            self.head_series += p.head_series.as_ref().map_or(0, Vec::len);
            self.tombstone_groups += p.tombstones.as_ref().map_or(0, Vec::len);
            self.exemplars += p
                .exemplars
                .iter()
                .flatten()
                .map(|s| s.exemplars.len())
                .sum::<usize>();
            self.probes += p.probes.len();
            self.snapshot_failures += p.snapshot_replay_errors as usize;
            self.wal_repairs += p.wal_corruptions as usize;
            for q in &p.queries {
                self.queries += 1;
                for s in &q.series {
                    self.series += 1;
                    self.samples += s.points.len();
                    self.seeks += s.seek.iter().map(Vec::len).sum::<usize>();
                }
                self.chunks += q.chunk_series.iter().map(|s| s.chunks.len()).sum::<usize>();
            }
        }
    }
}

macro_rules! ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !$cond {
            return Err(format!($($arg)+));
        }
    };
}

fn labels<'a>(labels: impl IntoIterator<Item = prometheus_tsdb::Label<'a>>) -> Labels {
    labels
        .into_iter()
        .map(|l| [l.name.to_owned(), l.value.to_owned()])
        .collect()
}

fn compare_head(db: &Tsdb, policy: &Policy) -> std::result::Result<(), String> {
    let mut series = Vec::new();
    let mut stones = Vec::new();
    for view in db.head_reader().series() {
        let reference = view.reference().get();
        let labels = labels(view.labels());
        if !view.tombstones().is_empty() {
            stones.push(HeadSeries {
                reference,
                labels: Some(labels.clone()),
                intervals: view
                    .tombstones()
                    .iter()
                    .map(|r| [*r.start(), *r.end()])
                    .collect(),
            });
        }
        series.push(HeadSeries {
            reference,
            labels: Some(labels),
            intervals: Vec::new(),
        });
    }
    series.sort_by_key(|s| s.reference);
    stones.sort_by_key(|s| s.reference);
    let expected = policy.head_series.as_deref().unwrap_or_default();
    ensure!(
        series == expected,
        "head series differ: rust {series:?} go {expected:?}"
    );
    // Go keeps snapshot tombstones of references without a series; they are
    // not observable through a series.
    let expected: Vec<_> = policy
        .tombstones
        .iter()
        .flatten()
        .filter(|s| s.labels.is_some())
        .collect();
    ensure!(
        stones.iter().collect::<Vec<_>>() == expected,
        "retained tombstones differ: rust {stones:?} go {expected:?}"
    );
    let groups: &[&[Matcher]] = &[&[Matcher::regex("__name__", ".+").unwrap()]];
    let mut exemplars = db
        .exemplar_querier(i64::MIN..i64::MAX)
        .map_err(|e| e.to_string())?
        .select(groups)
        .map_err(|e| e.to_string())?
        .map(|r| {
            r.map(|r| ExemplarSeries {
                labels: labels(r.labels()),
                exemplars: r
                    .exemplars()
                    .iter()
                    .map(|e| ExemplarPoint {
                        labels: e
                            .labels
                            .iter()
                            .map(|(n, v)| [n.clone(), v.clone()])
                            .collect(),
                        time: e.timestamp,
                        bits: format!("{:016x}", e.value.to_bits()),
                    })
                    .collect(),
            })
        })
        .collect::<Result<Vec<_>>>()
        .map_err(|e| e.to_string())?;
    exemplars.sort();
    let mut expected: Vec<_> = policy.exemplars.iter().flatten().collect();
    expected.sort();
    ensure!(
        exemplars.iter().collect::<Vec<_>>() == expected,
        "exemplars differ: rust {exemplars:?} go {expected:?}"
    );
    let head = db.head_reader();
    let bounds = (
        head.min_time().unwrap_or(i64::MAX),
        head.max_time().unwrap_or(i64::MIN),
    );
    let expected = (
        policy.head_min_time.expect("Go head minimum"),
        policy.head_max_time.expect("Go head maximum"),
    );
    ensure!(
        bounds == expected,
        "head bounds differ: rust {bounds:?} go {expected:?}"
    );
    let counters = Stats {
        num_series: head.num_series(),
        num_stale_series: head.num_stale_series(),
        num_native_histogram_series: head.num_native_histogram_series(),
        tombstones_total: head.tombstones_total(),
        min_ooo_time: head.min_ooo_time().unwrap_or(i64::MAX),
        max_ooo_time: head.max_ooo_time().unwrap_or(i64::MIN),
    };
    let expected = policy.head_stats.as_ref().expect("Go head stats");
    ensure!(
        &counters == expected,
        "head stats differ: rust {counters:?} go {expected:?}"
    );
    let stats = db.replay_stats().chunk_snapshot.as_ref();
    let status = stats.map(|s| s.status);
    ensure!(
        (status == Some(ChunkSnapshotStatus::Invalid)) == (policy.snapshot_replay_errors > 0.0),
        "snapshot status {status:?}, Go replay errors {}",
        policy.snapshot_replay_errors
    );
    ensure!(
        (status == Some(ChunkSnapshotStatus::Outdated)) == policy.snapshot_deleted,
        "snapshot status {status:?}, Go deleted snapshots: {}",
        policy.snapshot_deleted
    );
    ensure!(
        policy.policy.snapshot || stats.is_none(),
        "snapshot stats without the option"
    );
    Ok(())
}

fn compare_probes(
    policy: &Policy,
    mut querier: impl FnMut(std::ops::Range<i64>) -> Result<bool>,
) -> std::result::Result<(), String> {
    for probe in &policy.probes {
        let error =
            querier(i64::MIN..probe.end).map_err(|e| format!("probe {}: {e}", probe.end))?;
        ensure!(
            error == probe.sharding_error,
            "probe ..{}: rust sharding error {error}, go {}",
            probe.end,
            probe.sharding_error
        );
    }
    Ok(())
}

fn sharding_error(query: &TsdbQuerier<'_>) -> bool {
    let matchers = [Matcher::regex("__name__", ".+").unwrap()];
    let hints = SelectHints {
        shard: Some(Shard::new(0, 2).unwrap()),
        ..Default::default()
    };
    match query.select_with_hints(&matchers, hints) {
        Err(e) if matches!(e.kind(), prometheus_tsdb::ErrorKind::UnsupportedFeature(_)) => true,
        Err(e) => panic!("unexpected probe error {e}"),
        Ok(selected) => {
            for series in selected {
                series.unwrap();
            }
            false
        }
    }
}

fn compare_query(
    case: &Case,
    query: &TsdbQuerier<'_>,
    q: &Query,
    label: &str,
) -> std::result::Result<(), String> {
    let matchers = [Matcher::regex("__name__", ".+").unwrap()];
    let hints = || SelectHints {
        disable_trimming: q.untrimmed,
        ..Default::default()
    };
    let error = |e: prometheus_tsdb::Error| format!("{label}: rust error {e}");
    let mut selected = query.select_with_hints(&matchers, hints()).map_err(error)?;
    for expected in &q.series {
        let series = selected
            .next()
            .ok_or_else(|| format!("{label}: missing series {:?}", expected.labels))?
            .map_err(error)?;
        let name = &expected.labels;
        ensure!(
            &labels(series.labels().iter().copied()) == name,
            "{label}: series labels rust {:?} go {name:?}",
            labels(series.labels().iter().copied())
        );
        let actual = series
            .samples()
            .map_err(error)?
            .map(|p| p.map(support::point))
            .collect::<Result<Vec<_>>>();
        if !expected.error.is_empty() {
            ensure!(
                actual.is_err(),
                "{label} {name:?}: Go iteration failed ({}) but Rust succeeded",
                expected.error
            );
            continue;
        }
        let actual = actual.map_err(error)?;
        let points: Vec<_> = expected
            .points
            .iter()
            .map(|&i| case.points[i].clone())
            .collect();
        ensure!(
            actual == points,
            "{label} {name:?}: samples rust {} go {}",
            times(&actual),
            times(&points)
        );
        for (targets, seeks) in case.targets.iter().zip(&expected.seek) {
            let mut samples = series.samples().map_err(error)?;
            for (step, (target, expected)) in targets.iter().zip(seeks).enumerate() {
                let actual = samples
                    .seek(*target)
                    .transpose()
                    .map_err(error)?
                    .map(support::point);
                let expected = expected.map(|i| case.points[i].clone());
                ensure!(
                    actual == expected,
                    "{label} {name:?}: seek {targets:?} step {step} target {target}: rust {} go {}",
                    times(actual.as_slice()),
                    times(expected.as_slice())
                );
            }
        }
    }
    if let Some(extra) = selected.next() {
        let extra = extra.map(|s| labels(s.labels().iter().copied()));
        return Err(format!("{label}: extra series {extra:?}"));
    }
    let mut selected = query.select_with_hints(&matchers, hints()).map_err(error)?;
    for expected in &q.chunk_series {
        let series = selected
            .next()
            .ok_or_else(|| format!("{label}: missing chunk series {:?}", expected.labels))?
            .map_err(error)?;
        let name = &expected.labels;
        ensure!(
            &labels(series.labels().iter().copied()) == name,
            "{label}: chunk series labels rust {:?} go {name:?}",
            labels(series.labels().iter().copied())
        );
        let actual = series.chunks().map_err(error)?.collect::<Result<Vec<_>>>();
        if !expected.error.is_empty() {
            ensure!(
                actual.is_err(),
                "{label} {name:?}: Go chunk iteration failed ({}) but Rust succeeded",
                expected.error
            );
            continue;
        }
        let actual: Vec<_> = actual
            .map_err(error)?
            .iter()
            .map(|c| {
                (
                    c.min_time,
                    c.max_time,
                    c.chunk.encoding(),
                    c.chunk.bytes().to_vec(),
                )
            })
            .collect();
        let chunks: Vec<_> = expected
            .chunks
            .iter()
            .map(|&i| {
                let c = &case.chunks[i];
                (c.min, c.max, c.encoding, support::unhex(&c.hex))
            })
            .collect();
        let bounds = |v: &[(i64, i64, u8, Vec<u8>)]| {
            v.iter()
                .map(|c| (c.0, c.1, c.2, c.3.len()))
                .collect::<Vec<_>>()
        };
        ensure!(
            actual == chunks,
            "{label} {name:?}: chunks (min, max, encoding, bytes) rust {:?} go {:?}{}",
            bounds(&actual),
            bounds(&chunks),
            if bounds(&actual) == bounds(&chunks) {
                " (payloads differ)"
            } else {
                ""
            }
        );
    }
    if let Some(extra) = selected.next() {
        let extra = extra.map(|s| labels(s.labels().iter().copied()));
        return Err(format!("{label}: extra chunk series {extra:?}"));
    }
    Ok(())
}

fn times(points: &[Value]) -> String {
    let t: Vec<_> = points.iter().map(|p| p["time"].clone()).collect();
    if points.iter().all(|p| p["kind"] == "scalar") {
        let v: Vec<_> = points.iter().map(|p| p["bits"].clone()).collect();
        return format!("times {t:?} bits {v:?}");
    }
    format!("times {t:?} (full points differ)")
}

fn queries<'a>(
    case: &Case,
    policy: &Policy,
    querier: impl Fn(std::ops::Range<i64>) -> Result<TsdbQuerier<'a>>,
) -> std::result::Result<(), String> {
    compare_probes(policy, |range| querier(range).map(|q| sharding_error(&q)))?;
    for q in &policy.queries {
        let label = format!(
            "{} {}..{} untrimmed={}",
            policy.policy.name, q.start, q.end, q.untrimmed
        );
        match querier(q.start..q.end) {
            Err(e) => ensure!(
                !q.error.is_empty() && !q.chunk_error.is_empty(),
                "{label}: rust querier error {e}"
            ),
            Ok(query) => {
                ensure!(
                    q.error.is_empty() && q.chunk_error.is_empty(),
                    "{label}: Go querier failed ({} / {}) but Rust succeeded",
                    q.error,
                    q.chunk_error
                );
                compare_query(case, &query, q, &label)?;
            }
        }
    }
    Ok(())
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn check_default(
    case: &Case,
    policy: &Policy,
    dir: &Path,
    mapped: bool,
) -> std::result::Result<(), String> {
    let spec = &policy.policy;
    let mut options = ReplayOptions {
        // The Go oracle reopens modern cases with EncXOR2.
        float_chunk_encoding: FloatChunkEncoding::Xor2,
        enable_memory_snapshot_on_shutdown: spec.snapshot,
        max_exemplars: spec.max_exemplars,
        exemplar_out_of_order_window_ms: 100_000,
        ..Default::default()
    };
    if !spec.modern {
        options.float_chunk_encoding = FloatChunkEncoding::Xor;
        options.store_histogram_start_timestamps = false;
    }
    #[cfg(feature = "mmap")]
    let db = if mapped {
        // SAFETY: Fixture files remain unchanged until this database drops.
        unsafe { Tsdb::open_mmap_with_options(dir, options) }
    } else {
        Tsdb::open_with_options(dir, options)
    };
    #[cfg(not(feature = "mmap"))]
    let db = {
        let _ = mapped;
        Tsdb::open_with_options(dir, options)
    };
    if !policy.error.is_empty() {
        ensure!(
            db.is_err(),
            "Go open failed ({}) but Rust succeeded",
            policy.error
        );
        return Ok(());
    }
    let db = db.map_err(|e| format!("open failed: {e}"))?;
    // Go truncates a corrupt WAL and keeps the partial head; Rust replays the
    // same prefix without repairing files.
    ensure!(
        db.replay_stats().wal_repair.is_some() == (policy.wal_corruptions > 0.0),
        "Go WAL corruptions {} but Rust repair {:?}",
        policy.wal_corruptions,
        db.replay_stats().wal_repair
    );
    compare_head(&db, policy)?;
    queries(case, policy, |range| db.querier(range))
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn check_read_only(
    case: &Case,
    policy: &Policy,
    dir: &Path,
    mapped: bool,
) -> std::result::Result<(), String> {
    // Go DBReadOnly never loads snapshots; the Rust option must not change that.
    let options = ReplayOptions {
        enable_memory_snapshot_on_shutdown: true,
        ..ReplayOptions::read_only()
    };
    #[cfg(feature = "mmap")]
    let db = if mapped {
        // SAFETY: Fixture files remain unchanged until this database drops.
        unsafe { ReadOnlyDb::open_mmap_with_options(dir, options) }
    } else {
        ReadOnlyDb::open_with_options(dir, options)
    };
    #[cfg(not(feature = "mmap"))]
    let db = {
        let _ = mapped;
        ReadOnlyDb::open_with_options(dir, options)
    };
    let db = db.map_err(|e| format!("open failed: {e}"))?;
    compare_probes(policy, |range| {
        db.querier(range).map(|q| sharding_error(&q))
    })?;
    for q in &policy.queries {
        let label = format!("read-only {}..{} untrimmed={}", q.start, q.end, q.untrimmed);
        let query = db
            .querier(q.start..q.end)
            .map_err(|e| format!("{label}: {e}"))?;
        compare_query(case, &query, q, &label)?;
    }
    Ok(())
}

fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/chunk-snapshot/cases.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = Counts::default();
    let mut failures = Vec::new();
    let mut statuses = Vec::new();
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        counts.add(&case);
        for point in &mut case.points {
            support::normalize(point);
        }
        let dir = Directory::new(&case)?;
        let before = listing(&dir.0);
        let id = format!(
            "{}/{}",
            case.input.name,
            if case.input.modern_writer {
                "modern"
            } else {
                "classic"
            }
        );
        for policy in &case.policies {
            let result = if policy.policy.read_only {
                check_read_only(&case, policy, &dir.0, mapped)
            } else {
                check_default(&case, policy, &dir.0, mapped)
            };
            if let Err(message) = result {
                failures.push(format!("case {id} {}: {message}", policy.policy.name));
            }
        }
        // Record the Rust status of the default snapshot policy for the summary.
        let options = ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            max_exemplars: 8,
            exemplar_out_of_order_window_ms: 100_000,
            ..Default::default()
        };
        if let Ok(db) = Tsdb::open_with_options(&dir.0, options) {
            statuses.push((id.clone(), db.replay_stats().chunk_snapshot.clone()));
        }
        assert_eq!(listing(&dir.0), before, "case {id} changed the directory");
        for file in &case.files {
            assert_eq!(
                fs::read(dir.0.join(&file.path))?,
                contents(file),
                "case {id} modified {}",
                file.path
            );
        }
    }
    if !failures.is_empty() {
        let shown: Vec<_> = failures.iter().take(60).cloned().collect();
        panic!(
            "{} of {} policy checks differ from Go (mapped={mapped}); first {}:\n{}",
            failures.len(),
            counts.policies,
            shown.len(),
            shown.join("\n")
        );
    }
    let status = |id: &str| {
        statuses
            .iter()
            .find(|(case, _)| case == id)
            .and_then(|(_, stats)| stats.as_ref().map(|s| s.status))
    };
    assert_eq!(status("plain/modern"), Some(ChunkSnapshotStatus::Loaded));
    assert_eq!(
        status("outdated/modern"),
        Some(ChunkSnapshotStatus::Outdated)
    );
    assert_eq!(status("crc/modern"), Some(ChunkSnapshotStatus::Invalid));
    assert_eq!(
        status("non-directory/modern"),
        Some(ChunkSnapshotStatus::Invalid)
    );
    assert_eq!(
        status("head-corrupt/modern"),
        Some(ChunkSnapshotStatus::Discarded)
    );
    assert_eq!(status("tmp-suffix/modern"), None);
    assert_eq!(
        counts,
        Counts {
            cases: 39,
            policies: 273,
            queries: 3_276,
            series: 20_382,
            samples: 1_582_622,
            seeks: 244_584,
            chunks: 28_908,
            head_series: 2_580,
            tombstone_groups: 644,
            exemplars: 1_292,
            probes: 1_638,
            snapshot_failures: 35,
            wal_repairs: 4,
        }
    );
    Ok(())
}

#[test]
fn buffered_chunk_snapshots_match_go() -> Result<()> {
    compare(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_chunk_snapshots_match_go() -> Result<()> {
    compare(true)
}

/// Runs `f` on a stack too small for nesting proportional to the input, so
/// unbounded recursion aborts the test binary.
fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

#[test]
fn many_snapshot_segments_load_without_nesting() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-segments-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let snapshot = path.join("chunk_snapshot.000000.0000000000");
    fs::create_dir_all(&snapshot)?;
    for segment in 0..20_000 {
        fs::write(snapshot.join(format!("{segment:08}")), [])?;
    }
    let root = path.clone();
    let status = on_small_stack(move || {
        let options = ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        };
        let db = Tsdb::open_with_options(&root, options).unwrap();
        db.replay_stats().chunk_snapshot.as_ref().map(|s| s.status)
    });
    let _ = fs::remove_dir_all(&path);
    // Empty segments hold no records: an empty snapshot that loads.
    assert_eq!(status, Some(ChunkSnapshotStatus::Loaded));
    Ok(())
}

fn snapshot_dirs(root: &Path) -> Vec<String> {
    let mut dirs: Vec<String> = fs::read_dir(root)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            name.starts_with("chunk_snapshot.").then_some(name)
        })
        .collect();
    dirs.sort();
    dirs
}

type SampleDump = Vec<(Vec<(String, String)>, Vec<(i64, Option<i64>, String)>)>;

fn dump_samples(tsdb: &Tsdb) -> Result<SampleDump> {
    let mut out = Vec::new();
    for series in tsdb.querier(i64::MIN..i64::MAX)?.select(&[])? {
        let series = series?;
        let labels = series
            .labels()
            .iter()
            .map(|l| (l.name.to_owned(), l.value.to_owned()))
            .collect();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let value = match sample.value {
                prometheus_tsdb::SampleValue::Float(v) => format!("f:{:#x}", v.to_bits()),
                prometheus_tsdb::SampleValue::Histogram(h) => {
                    format!("h:{}:{}:{:#x}", h.schema, h.count, h.sum.to_bits())
                }
                prometheus_tsdb::SampleValue::FloatHistogram(h) => {
                    format!(
                        "fh:{}:{:#x}:{:#x}",
                        h.schema,
                        h.count.to_bits(),
                        h.sum.to_bits()
                    )
                }
            };
            samples.push((sample.timestamp, sample.start_timestamp, value));
        }
        out.push((labels, samples));
    }
    Ok(out)
}

#[test]
fn close_writes_chunk_snapshot_covering_all_encodings_tombstones_exemplars_and_empty_series()
-> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-roundtrip-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);

    let options = prometheus_tsdb::DbOptions {
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        store_start_timestamps: true,
        replay: ReplayOptions {
            float_chunk_encoding: FloatChunkEncoding::Xor2,
            store_histogram_start_timestamps: true,
            max_exemplars: 16,
            ..Default::default()
        },
        ..Default::default()
    };

    let expected_samples;
    let expected_exemplars;
    let expected_stale;
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, options.clone())?;
        // 1. Float XOR2 series with > 120 samples (older chunk -> chunks_head, newest -> snapshot)
        let mut app = db.appender();
        let mut float_ref = None;
        for i in 0..160i64 {
            float_ref = Some(app.append_sample(
                float_ref,
                &[("__name__", "xor2_multi")],
                prometheus_tsdb::Sample {
                    timestamp: 10_000 + i * 1_000,
                    start_timestamp: Some(5_000),
                    value: prometheus_tsdb::SampleValue::Float(i as f64),
                },
            )?);
        }
        // 2. Float series ending in STALE_NAN
        app.append(None, &[("__name__", "stale_float")], 10_000, 1.5)?;
        app.append(None, &[("__name__", "stale_float")], 20_000, stale)?;
        // 3. Integer exponential histogram
        let int_hist = prometheus_tsdb::Histogram {
            schema: 0,
            count: 3,
            sum: 4.5,
            zero_threshold: 0.001,
            zero_count: 1,
            positive_spans: vec![prometheus_tsdb::Span {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![1, 0],
            ..Default::default()
        };
        app.append_histogram(None, &[("__name__", "int_hist")], 10_000, int_hist.clone())?;
        app.append_histogram(None, &[("__name__", "int_hist")], 20_000, int_hist)?;
        // 4. Integer custom-bucket histogram
        let custom_hist = prometheus_tsdb::Histogram {
            schema: -53,
            count: 2,
            sum: 3.0,
            positive_spans: vec![prometheus_tsdb::Span {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![1, 0],
            custom_values: vec![1.0],
            ..Default::default()
        };
        app.append_histogram(
            None,
            &[("__name__", "custom_int_hist")],
            10_000,
            custom_hist,
        )?;
        // 5. Float histogram
        let float_hist = prometheus_tsdb::FloatHistogram {
            schema: 0,
            count: 2.5,
            sum: 5.5,
            zero_threshold: 0.001,
            zero_count: 0.5,
            positive_spans: vec![prometheus_tsdb::Span {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![2.0],
            ..Default::default()
        };
        app.append_float_histogram(None, &[("__name__", "float_hist")], 10_000, float_hist)?;
        // 6. Series targeted by deletion (tombstone)
        app.append(None, &[("__name__", "deleted_part")], 10_000, 10.0)?;
        app.append(None, &[("__name__", "deleted_part")], 20_000, 20.0)?;
        app.append(None, &[("__name__", "deleted_part")], 30_000, 30.0)?;
        app.commit()?;

        // Exemplar on xor2_multi
        let mut app = db.appender();
        app.append_exemplar(
            float_ref,
            &[("__name__", "xor2_multi")],
            prometheus_tsdb::Exemplar {
                labels: vec![("trace_id".into(), "abc123".into())],
                timestamp: 15_000,
                value: 1.0,
                has_timestamp: true,
            },
        )?;
        app.commit()?;

        // Series without samples (rollback keeps definition in WAL and head)
        let mut app = db.appender();
        app.append(None, &[("__name__", "empty_series")], 10_000, 9.0)?;
        app.rollback()?;

        // Tombstone deleting the middle sample of deleted_part
        db.delete(
            15_000..=25_000,
            &[Matcher::equal("__name__", "deleted_part")],
        )?;

        let view = db.view()?;
        expected_samples = dump_samples(&view)?;
        expected_exemplars = view
            .exemplar_querier(0..100_000)?
            .select(&[&[]])?
            .map(|r| {
                let r = r.unwrap();
                (
                    r.labels()
                        .map(|l| (l.name.to_owned(), l.value.to_owned()))
                        .collect::<Vec<_>>(),
                    r.exemplars()
                        .iter()
                        .map(|e| (e.timestamp, e.value.to_bits(), e.labels.clone()))
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>();
        expected_stale = view.head_reader().num_stale_series();
        assert_eq!(expected_stale, 1);
        drop(view);
        db.close()?;
    }

    // Verify snapshot directory name and absence of .tmp
    let dirs = snapshot_dirs(&path);
    assert_eq!(dirs.len(), 1, "{dirs:?}");
    assert!(!dirs[0].ends_with(".tmp"));
    assert!(dirs[0].starts_with("chunk_snapshot.000000."), "{dirs:?}");

    // Open read-only Tsdb with snapshot enabled: must load snapshot and skip WAL segment 0!
    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            float_chunk_encoding: FloatChunkEncoding::Xor2,
            store_histogram_start_timestamps: true,
            max_exemplars: 16,
            ..Default::default()
        },
    )?;
    let snap = reopened
        .replay_stats()
        .chunk_snapshot
        .as_ref()
        .expect("chunk snapshot stats");
    assert_eq!(snap.status, ChunkSnapshotStatus::Loaded);
    assert_eq!(reopened.replay_stats().wal_records, 0);
    assert_eq!(snap.series, 7); // 6 with chunks + 1 empty_series
    assert_eq!(snap.head_chunks, 6);
    assert_eq!(snap.exemplars, 1);
    assert_eq!(dump_samples(&reopened)?, expected_samples);
    assert_eq!(reopened.head_reader().num_stale_series(), expected_stale);
    let reopened_exemplars: Vec<_> = reopened
        .exemplar_querier(0..100_000)?
        .select(&[&[]])?
        .map(|r| {
            let r = r.unwrap();
            (
                r.labels()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect::<Vec<_>>(),
                r.exemplars()
                    .iter()
                    .map(|e| (e.timestamp, e.value.to_bits(), e.labels.clone()))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(reopened_exemplars, expected_exemplars);
    drop(reopened);

    // Also test classic XOR with Snappy WAL compression and multi-session reopen + append!
    let _ = fs::remove_dir_all(&path);
    let xor_opts = prometheus_tsdb::DbOptions {
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        wal_compression: prometheus_tsdb::WalCompression::Snappy,
        ..Default::default()
    };
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, xor_opts.clone())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "updated")], 1_000, 1.0)?;
        app.append(None, &[("__name__", "untouched")], 1_000, 10.0)?;
        app.commit()?;
        db.close()?;
    }
    let first_snapshots = snapshot_dirs(&path);
    assert_eq!(first_snapshots.len(), 1);
    assert!(first_snapshots[0].starts_with("chunk_snapshot.000000."));

    // Session 2: reopen from snapshot, append new samples to `updated` and a brand-new series,
    // leave `untouched` alone, then close -> replaces old snapshot with segment 1 snapshot!
    let expected_session2;
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, xor_opts.clone())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "updated")], 2_000, 2.0)?;
        app.append(None, &[("__name__", "added")], 2_000, 20.0)?;
        app.commit()?;
        expected_session2 = dump_samples(&db.view()?)?;
        db.close()?;
    }
    let second_snapshots = snapshot_dirs(&path);
    assert_eq!(
        second_snapshots.len(),
        1,
        "older snapshot should be deleted: {second_snapshots:?}"
    );
    assert!(
        second_snapshots[0].starts_with("chunk_snapshot.000001."),
        "{second_snapshots:?}"
    );
    assert_ne!(second_snapshots, first_snapshots);

    // Session 3: reopen from the second snapshot and verify ALL samples from sessions 1 & 2!
    let final_view = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;
    assert_eq!(
        final_view
            .replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|s| s.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(final_view.replay_stats().wal_records, 0);
    assert_eq!(dump_samples(&final_view)?, expected_session2);
    drop(final_view);
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn failed_close_writes_no_chunk_snapshot() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-failed-close-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let db = prometheus_tsdb::Db::open_with_options(
        &path,
        prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    // Block chunks_head creation with a regular file so mmap_head_chunks fails during close.
    let _ = fs::remove_dir_all(path.join("chunks_head"));
    fs::write(path.join("chunks_head"), b"not a directory")?;

    let mut app = db.appender();
    for i in 0..400i64 {
        app.append(None, &[("__name__", "m")], i * 15_000, i as f64)?;
    }
    app.commit()?;
    assert!(db.close().is_err());
    assert!(
        snapshot_dirs(&path).is_empty(),
        "no chunk snapshot should be written after a close error"
    );
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn negative_timestamps_survive_snapshot_wal_replay_and_live_append() -> Result<()> {
    // Part A: snapshot at -200, reopen without snapshots, commit -50, reopen with snapshots.
    let path_a = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-neg-replay-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path_a);
    let snap_opts = prometheus_tsdb::DbOptions {
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        ..Default::default()
    };
    let no_snap_opts = prometheus_tsdb::DbOptions {
        enable_memory_snapshot_on_shutdown: false,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        ..Default::default()
    };
    {
        let db = prometheus_tsdb::Db::open_with_options(&path_a, snap_opts.clone())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "neg")], -200, 1.0)?;
        app.commit()?;
        db.close()?;
    }
    {
        let db = prometheus_tsdb::Db::open_with_options(&path_a, no_snap_opts)?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "neg")], -50, 2.0)?;
        app.commit()?;
        db.close()?;
    }
    let view = Tsdb::open_with_options(
        &path_a,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;
    assert_eq!(
        view.replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|s| s.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(
        dump_samples(&view)?,
        vec![(
            vec![("__name__".into(), "neg".into())],
            vec![
                (-200, None, format!("f:{:#x}", 1.0f64.to_bits())),
                (-50, None, format!("f:{:#x}", 2.0f64.to_bits())),
            ],
        )]
    );
    drop(view);
    fs::remove_dir_all(&path_a)?;

    // Part B: snapshot at -200, reopen with snapshots enabled, live append -100.
    let path_b = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-neg-append-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path_b);
    {
        let db = prometheus_tsdb::Db::open_with_options(&path_b, snap_opts.clone())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "neg")], -200, 1.0)?;
        app.commit()?;
        db.close()?;
    }
    {
        let db = prometheus_tsdb::Db::open_with_options(&path_b, snap_opts)?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "neg")], -100, 2.0)?;
        app.commit()?;
        db.close()?;
    }
    let view = Tsdb::open_with_options(
        &path_b,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;
    assert_eq!(
        dump_samples(&view)?,
        vec![(
            vec![("__name__".into(), "neg".into())],
            vec![
                (-200, None, format!("f:{:#x}", 1.0f64.to_bits())),
                (-100, None, format!("f:{:#x}", 2.0f64.to_bits())),
            ],
        )]
    );
    drop(view);
    fs::remove_dir_all(&path_b)?;
    Ok(())
}

#[test]
fn wal_aliases_skip_shutdown_snapshot_and_preserve_ooo_samples() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-wal-aliases-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let wal = path.join("wal");
    fs::create_dir_all(&wal)?;

    // Build a single-page WAL segment containing two series records defining
    // `{__name__="m"}` under refs 1 and 2.
    let series_record = |reference: u64| {
        let mut record = vec![1];
        record.extend_from_slice(&reference.to_be_bytes());
        record.extend_from_slice(&[1, 8]);
        record.extend_from_slice(b"__name__");
        record.push(1);
        record.extend_from_slice(b"m");
        record
    };
    let mut page = Vec::new();
    for rec in [series_record(1), series_record(2)] {
        page.push(1); // FULL fragment
        page.extend_from_slice(&(rec.len() as u16).to_be_bytes());
        page.extend_from_slice(&crc32c::crc32c(&rec).to_be_bytes());
        page.extend_from_slice(&rec);
    }
    page.resize(32 * 1024, 0);
    fs::write(wal.join("00000000"), &page)?;

    let opts = prometheus_tsdb::DbOptions {
        out_of_order_time_window_ms: 60_000,
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        ..Default::default()
    };
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, opts)?;
        let mut app = db.appender();
        app.append(
            Some(prometheus_tsdb::HeadSeriesRef::from_raw(1)),
            &[("__name__", "m")],
            1_000,
            1.0,
        )?;
        app.commit()?;
        let mut app = db.appender();
        app.append(
            Some(prometheus_tsdb::HeadSeriesRef::from_raw(2)),
            &[("__name__", "m")],
            900,
            2.0,
        )?;
        app.commit()?;
        db.close()?;
    }

    // Because live WAL aliases exist, shutdown skips writing a snapshot so
    // reopening replays the WAL and preserves the OOO sample under alias ref 2.
    assert!(snapshot_dirs(&path).is_empty());
    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;
    assert_eq!(reopened.replay_stats().unknown_series_samples, 0);
    assert_eq!(
        dump_samples(&reopened)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![
                (900, None, format!("f:{:#x}", 2.0f64.to_bits())),
                (1_000, None, format!("f:{:#x}", 1.0f64.to_bits())),
            ],
        )]
    );
    drop(reopened);
    fs::remove_dir_all(&path)?;

    // Case 2: a valid snapshot was loaded at startup, earlier WAL data before
    // its cutoff is corrupt, and a later WAL segment introduces an alias used
    // by an OOO commit. Shutdown must keep the startup snapshot rather than
    // deleting it so writable reopening does not repair away earlier data.
    let path2 = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-wal-aliases-keep-startup-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path2);
    let make_opts = || prometheus_tsdb::DbOptions {
        out_of_order_time_window_ms: 60_000,
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        ..Default::default()
    };
    let ref_m = {
        let db = prometheus_tsdb::Db::open_with_options(&path2, make_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "before")], 1_000, 1.0)?;
        let ref_m = app.append(None, &[("__name__", "m")], 1_500, 1.5)?;
        app.commit()?;
        db.close()?;
        ref_m
    };
    let initial_snaps = snapshot_dirs(&path2);
    assert_eq!(initial_snaps.len(), 1);
    let initial_snap_name = initial_snaps[0].clone();

    // Corrupt WAL segment 00000000 before the snapshot cutoff and append a
    // later segment 00000001 defining alias ref 10 for `{__name__="m"}`.
    let seg0 = path2.join("wal").join("00000000");
    let mut seg0_bytes = fs::read(&seg0)?;
    seg0_bytes[4] ^= 0xff; // flip CRC byte of the first record
    fs::write(&seg0, &seg0_bytes)?;
    let mut alias_page = Vec::new();
    let rec_alias = series_record(10);
    alias_page.push(1); // FULL fragment
    alias_page.extend_from_slice(&(rec_alias.len() as u16).to_be_bytes());
    alias_page.extend_from_slice(&crc32c::crc32c(&rec_alias).to_be_bytes());
    alias_page.extend_from_slice(&rec_alias);
    alias_page.resize(32 * 1024, 0);
    fs::write(path2.join("wal").join("00000001"), &alias_page)?;

    let expected_before_close = {
        let db = prometheus_tsdb::Db::open_with_options(&path2, make_opts())?;
        let mut app = db.appender();
        app.append(Some(ref_m), &[("__name__", "m")], 2_000, 2.0)?;
        app.commit()?;
        let mut app = db.appender();
        app.append(
            Some(prometheus_tsdb::HeadSeriesRef::from_raw(10)),
            &[("__name__", "m")],
            900,
            3.0,
        )?;
        app.commit()?;
        let view = db.view()?;
        let samples = dump_samples(&view)?;
        drop(view);
        db.close()?;
        samples
    };
    assert_eq!(
        expected_before_close,
        vec![
            (
                vec![("__name__".into(), "before".into())],
                vec![(1_000, None, format!("f:{:#x}", 1.0f64.to_bits()))],
            ),
            (
                vec![("__name__".into(), "m".into())],
                vec![
                    (900, None, format!("f:{:#x}", 3.0f64.to_bits())),
                    (2_000, None, format!("f:{:#x}", 2.0f64.to_bits())),
                ],
            ),
        ]
    );

    // The startup snapshot must still exist (no replacement written, and not deleted).
    assert_eq!(snapshot_dirs(&path2), vec![initial_snap_name]);

    // A writable reopen must load the preserved startup snapshot (skipping
    // corrupt segment 00000000), replay alias ref 10 + WAL + WBL, and recover
    // all three committed samples.
    let db = prometheus_tsdb::Db::open_with_options(&path2, make_opts())?;
    let view = db.view()?;
    assert_eq!(
        view.replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(view.replay_stats().unknown_series_samples, 0);
    assert_eq!(dump_samples(&view)?, expected_before_close);
    drop(view);
    db.close()?;
    fs::remove_dir_all(&path2)?;
    Ok(())
}

#[test]
fn outdated_snapshot_is_removed_on_writable_startup() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-outdated-cleanup-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let make_opts = || prometheus_tsdb::DbOptions {
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        ..Default::default()
    };
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        db.close()?;
    }

    // Plant a stale snapshot whose segment index is beyond the WAL.
    let stale = path.join("chunk_snapshot.000005.0000000000");
    fs::create_dir_all(&stale)?;
    assert!(stale.is_dir());

    // Writable startup detects it as Outdated and removes snapshots (matching
    // Go), so the snapshot written on shutdown is not masked by segment 5.
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        assert!(
            !stale.exists(),
            "outdated snapshot should be deleted on open"
        );
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 2_000, 2.0)?;
        app.commit()?;
        db.close()?;
    }

    let snaps = snapshot_dirs(&path);
    assert_eq!(snaps.len(), 1, "{snaps:?}");
    assert_ne!(snaps[0], "chunk_snapshot.000005.0000000000");

    let reopened = Tsdb::open_with_options(
        &path,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            ..Default::default()
        },
    )?;
    assert_eq!(
        reopened
            .replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(
        dump_samples(&reopened)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![
                (1_000, None, format!("f:{:#x}", 1.0f64.to_bits())),
                (2_000, None, format!("f:{:#x}", 2.0f64.to_bits())),
            ],
        )]
    );
    drop(reopened);
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_respects_max_record_bytes() -> Result<()> {
    // 1. Aggregate tombstones split across multiple snapshot records to fit max_record_bytes.
    let path_tombstones = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-limit-tombstones-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path_tombstones);
    {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_record_bytes = 4_096;
        let db = prometheus_tsdb::Db::open_with_options(&path_tombstones, opts)?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 10_000, 2.0)?;
        app.commit()?;
        let matchers = [prometheus_tsdb::Matcher::equal("__name__", "m")];
        for i in 0..1_000 {
            let ts = 1_000 + 2 * i;
            db.delete(ts..=ts, &matchers)?;
        }
        db.close()?;
    }
    assert_eq!(snapshot_dirs(&path_tombstones).len(), 1);
    let reopened = Tsdb::open_with_options(
        &path_tombstones,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            max_record_bytes: 4_096,
            ..Default::default()
        },
    )?;
    assert_eq!(
        reopened
            .replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(
        dump_samples(&reopened)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![(10_000, None, format!("f:{:#x}", 2.0f64.to_bits()))],
        )]
    );
    drop(reopened);
    fs::remove_dir_all(&path_tombstones)?;

    // 2. Aggregate exemplars split across multiple snapshot records to fit max_record_bytes.
    let path_exemplars = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-limit-exemplars-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path_exemplars);
    {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_record_bytes = 256;
        opts.replay.max_exemplars = 64;
        let db = prometheus_tsdb::Db::open_with_options(&path_exemplars, opts)?;
        let mut app = db.appender();
        let reference = app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        for i in 0..30i64 {
            let mut app = db.appender();
            app.append_exemplar(
                Some(reference),
                &[("__name__", "m")],
                prometheus_tsdb::Exemplar {
                    labels: vec![("trace_id".into(), format!("trace-{i:04}"))],
                    timestamp: 1_000 + i,
                    value: i as f64,
                    has_timestamp: true,
                },
            )?;
            app.commit()?;
        }
        db.close()?;
    }
    assert_eq!(snapshot_dirs(&path_exemplars).len(), 1);
    let reopened = Tsdb::open_with_options(
        &path_exemplars,
        ReplayOptions {
            enable_memory_snapshot_on_shutdown: true,
            max_record_bytes: 256,
            max_exemplars: 64,
            ..Default::default()
        },
    )?;
    assert_eq!(
        reopened
            .replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    let exemplar_count: usize = reopened
        .exemplar_querier(0..10_000)?
        .select(&[&[]])?
        .map(|series| series.unwrap().exemplars().len())
        .sum();
    assert_eq!(exemplar_count, 30);
    drop(reopened);
    fs::remove_dir_all(&path_exemplars)?;

    // 3. When an indivisible snapshot record exceeds max_record_bytes, skip
    // publishing a replacement so reopening with the same limit succeeds via WAL.
    let path_indivisible = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-limit-indivisible-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path_indivisible);
    let make_small_opts = || {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_record_bytes = 64;
        opts
    };
    {
        let db = prometheus_tsdb::Db::open_with_options(&path_indivisible, make_small_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        db.close()?;
    }
    assert!(snapshot_dirs(&path_indivisible).is_empty());
    assert!(
        !fs::read_dir(&path_indivisible)?
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
    );
    let db = prometheus_tsdb::Db::open_with_options(&path_indivisible, make_small_opts())?;
    let view = db.view()?;
    assert_eq!(
        dump_samples(&view)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![(1_000, None, format!("f:{:#x}", 1.0f64.to_bits()))],
        )]
    );
    drop(view);
    db.close()?;
    fs::remove_dir_all(&path_indivisible)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_respects_max_head_bytes() -> Result<()> {
    let make_opts = || {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_head_bytes = Some(100_000);
        opts
    };

    // 1. Fresh DB: commit 1 series, roll back 99 separate new-series appends.
    // Replaying the WAL fits in 100_000 bytes, while loading a snapshot of all
    // 100 series exceeds it, so shutdown must skip publishing a snapshot.
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-max-head-bytes-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        for i in 0..99 {
            let label = format!("rolled_back_{i:03}");
            let mut app = db.appender();
            app.append(None, &[("__name__", label.as_str())], 1_000, 1.0)?;
            app.rollback()?;
        }
        db.close()?;
    }
    assert!(snapshot_dirs(&path).is_empty());
    assert!(
        !fs::read_dir(&path)?
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
    );
    let expected = vec![(
        vec![("__name__".into(), "m".into())],
        vec![(1_000, None, format!("f:{:#x}", 1.0f64.to_bits()))],
    )];
    let ro = Tsdb::open_with_options(&path, make_opts().replay)?;
    assert_eq!(dump_samples(&ro)?, expected);
    drop(ro);
    let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
    let view = db.view()?;
    assert_eq!(dump_samples(&view)?, expected);
    drop(view);
    db.close()?;
    fs::remove_dir_all(&path)?;

    // 2. Existing loaded startup snapshot is preserved when a replacement
    // snapshot would exceed max_head_bytes.
    let path2 = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-max-head-bytes-keep-startup-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path2);
    {
        let db = prometheus_tsdb::Db::open_with_options(&path2, make_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        db.close()?;
    }
    let initial_snaps = snapshot_dirs(&path2);
    assert_eq!(initial_snaps.len(), 1);
    let initial_snap = initial_snaps[0].clone();

    {
        let db = prometheus_tsdb::Db::open_with_options(&path2, make_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 2_000, 2.0)?;
        app.commit()?;
        for i in 0..99 {
            let label = format!("rolled_back_{i:03}");
            let mut app = db.appender();
            app.append(None, &[("__name__", label.as_str())], 2_000, 2.0)?;
            app.rollback()?;
        }
        db.close()?;
    }
    assert_eq!(snapshot_dirs(&path2), vec![initial_snap]);
    assert!(
        !fs::read_dir(&path2)?
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
    );

    let db = prometheus_tsdb::Db::open_with_options(&path2, make_opts())?;
    let view = db.view()?;
    assert_eq!(
        view.replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(
        dump_samples(&view)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![
                (1_000, None, format!("f:{:#x}", 1.0f64.to_bits())),
                (2_000, None, format!("f:{:#x}", 2.0f64.to_bits())),
            ],
        )]
    );
    drop(view);
    db.close()?;
    fs::remove_dir_all(&path2)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_preserves_startup_snapshot_after_runtime_ooo_exemplars() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-runtime-ooo-exemplars-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let make_opts = || {
        let mut opts = prometheus_tsdb::DbOptions {
            out_of_order_time_window_ms: 0,
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_exemplars = 16;
        opts
    };

    // Session 1: write initial sample and snapshot under zero OOO window.
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        db.close()?;
    }
    let initial_snaps = snapshot_dirs(&path);
    assert_eq!(initial_snaps.len(), 1);
    let initial_snap = initial_snaps[0].clone();

    // Damage WAL segment 00000000 before the snapshot cutoff.
    let seg0 = path.join("wal").join("00000000");
    let mut seg0_bytes = fs::read(&seg0)?;
    seg0_bytes[4] ^= 0xff;
    fs::write(&seg0, &seg0_bytes)?;

    // Session 2: open through the valid startup snapshot (without a head-byte
    // cap), widen the OOO window at runtime, commit another sample and two
    // out-of-order exemplars, then close.
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        db.apply_config(prometheus_tsdb::DbConfig {
            out_of_order_time_window_ms: Some(60_000),
            ..Default::default()
        })?;
        let mut app = db.appender();
        let reference = app.append(None, &[("__name__", "m")], 2_000, 2.0)?;
        app.append_exemplar(
            Some(reference),
            &[("__name__", "m")],
            prometheus_tsdb::Exemplar {
                labels: vec![("trace_id".into(), "t1".into())],
                timestamp: 2_000,
                value: 2.0,
                has_timestamp: true,
            },
        )?;
        app.commit()?;
        let mut app = db.appender();
        app.append_exemplar(
            Some(reference),
            &[("__name__", "m")],
            prometheus_tsdb::Exemplar {
                labels: vec![("trace_id".into(), "t2".into())],
                timestamp: 1_500,
                value: 1.5,
                has_timestamp: true,
            },
        )?;
        app.commit()?;
        db.close()?;
    }

    // Because the OOO exemplar would be rejected under the startup zero window,
    // shutdown must preserve the valid startup snapshot instead of replacing it.
    assert_eq!(snapshot_dirs(&path), vec![initial_snap]);

    // Session 3: reopening with the original zero window loads the preserved
    // startup snapshot (skipping damaged WAL 00000000) and recovers both samples.
    let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
    let view = db.view()?;
    assert_eq!(
        view.replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status),
        Some(ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(
        dump_samples(&view)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![
                (1_000, None, format!("f:{:#x}", 1.0f64.to_bits())),
                (2_000, None, format!("f:{:#x}", 2.0f64.to_bits())),
            ],
        )]
    );
    drop(view);
    db.close()?;
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_verifies_max_head_bytes_with_startup_max_exemplars() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-startup-exemplar-cap-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let make_opts = || {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_head_bytes = Some(100_000);
        opts.replay.max_exemplars = 735;
        opts
    };

    // Resize exemplar ring to 0 at runtime, commit 1 series, and roll back 50
    // new series. Shutdown must verify against the startup max_exemplars (735),
    // not the shrunken runtime value (0), so it does not publish a snapshot
    // that fails to reopen under the original startup options.
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        db.apply_config(prometheus_tsdb::DbConfig {
            max_exemplars: Some(0),
            ..Default::default()
        })?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 1_000, 1.0)?;
        app.commit()?;
        for i in 0..50 {
            let label = format!("rolled_back_{i:03}");
            let mut app = db.appender();
            app.append(None, &[("__name__", label.as_str())], 1_000, 1.0)?;
            app.rollback()?;
        }
        db.close()?;
    }

    assert!(snapshot_dirs(&path).is_empty());

    let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
    let view = db.view()?;
    assert_eq!(
        dump_samples(&view)?,
        vec![(
            vec![("__name__".into(), "m".into())],
            vec![(1_000, None, format!("f:{:#x}", 1.0f64.to_bits()))],
        )]
    );
    drop(view);
    db.close()?;
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_preserves_last_series_id_across_compaction_and_checkpoint() -> Result<()> {
    fn copy_tree(src: &Path, dst: &Path) -> Result<()> {
        fs::create_dir_all(dst)?;
        for entry in fs::read_dir(src)? {
            let entry = entry?;
            let target = dst.join(entry.file_name());
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                copy_tree(&entry.path(), &target)?;
            } else if entry.file_name() != "lock" {
                fs::copy(entry.path(), &target)?;
            }
        }
        Ok(())
    }

    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-last-series-id-{}",
        std::process::id()
    ));
    let crash_copy = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-last-series-id-crash-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let _ = fs::remove_dir_all(&crash_copy);
    let make_opts = || prometheus_tsdb::DbOptions {
        auto_compaction: false,
        head_chunks_mmap_interval: None,
        enable_memory_snapshot_on_shutdown: true,
        wal_segment_size: 32_768,
        min_block_duration_ms: 1_000,
        max_block_duration_ms: 1_000,
        ..Default::default()
    };

    // Session 1: create `keep` (ref 1) and `old` (ref 2), compact `[0, 1000)`
    // so head GC removes `old` while its definition stays in WAL segment 0.
    let removed = {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut batch = db.appender();
        batch.append(None, &[("__name__", "keep")], 0, 0.0)?;
        let removed = batch.append(None, &[("__name__", "old")], 0, 1.0)?;
        batch.commit()?;
        let mut batch = db.appender();
        batch.append(None, &[("__name__", "keep")], 1_800, 2.0)?;
        batch.commit()?;
        db.compact()?;
        db.close()?;
        removed
    };
    assert!(snapshot_dirs(&path).is_empty());

    // Session 2: reopen, create `new` (must NOT reuse `removed`'s ref!), roll
    // enough WAL segments to trigger WAL checkpointing on the next compaction,
    // then simulate a crash before close and verify reopening succeeds.
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut batch = db.appender();
        let new = batch.append(None, &[("__name__", "new")], 1_900, 3.0)?;
        batch.commit()?;
        assert_ne!(
            removed, new,
            "reopening must not reuse a compacted series's reference"
        );
        for i in 0..10 {
            let label = format!("{i}{}", "x".repeat(22_000));
            let mut batch = db.appender();
            batch.append(None, &[("__name__", label.as_str())], 1_900, 0.0)?;
            batch.rollback()?;
        }
        let mut batch = db.appender();
        batch.append(Some(new), &[("__name__", "new")], 3_950, 4.0)?;
        batch.commit()?;
        db.compact()?;
        assert!(
            fs::read_dir(path.join("wal"))?.flatten().any(|entry| entry
                .file_name()
                .to_string_lossy()
                .starts_with("checkpoint.")),
            "expected WAL checkpoint to be created"
        );

        // Snapshot on-disk state without closing (simulated crash).
        copy_tree(&path, &crash_copy)?;
        db.close()?;
    }

    let recovered = prometheus_tsdb::Db::open_with_options(&crash_copy, make_opts())?;
    let view = recovered.view()?;
    assert_eq!(
        dump_samples(&view)?,
        vec![
            (
                vec![("__name__".into(), "keep".into())],
                vec![
                    (0, None, format!("f:{:#x}", 0.0f64.to_bits())),
                    (1_800, None, format!("f:{:#x}", 2.0f64.to_bits())),
                ],
            ),
            (
                vec![("__name__".into(), "new".into())],
                vec![
                    (1_900, None, format!("f:{:#x}", 3.0f64.to_bits())),
                    (3_950, None, format!("f:{:#x}", 4.0f64.to_bits())),
                ],
            ),
            (
                vec![("__name__".into(), "old".into())],
                vec![(0, None, format!("f:{:#x}", 1.0f64.to_bits()))],
            ),
        ]
    );
    drop(view);
    recovered.close()?;
    fs::remove_dir_all(&path)?;
    fs::remove_dir_all(&crash_copy)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_skips_when_exemplar_replay_would_collapse_distinct_exemplars() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-exemplar-collapse-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let make_opts = || {
        let mut opts = prometheus_tsdb::DbOptions {
            out_of_order_time_window_ms: 100,
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            ..Default::default()
        };
        opts.replay.max_exemplars = 2;
        opts
    };

    let exemplar_timestamps = |view: &Tsdb| -> Result<Vec<i64>> {
        let mut ts = Vec::new();
        for res in view.exemplar_querier(0..1_000)?.select(&[&[]])? {
            ts.extend(res?.exemplars().iter().map(|e| e.timestamp));
        }
        Ok(ts)
    };

    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut app = db.appender();
        let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
        app.commit()?;
        for (tag, ts) in [("y", 100), ("x", 50), ("x", 75)] {
            let mut app = db.appender();
            app.append_exemplar(
                Some(r),
                &[("__name__", "s")],
                prometheus_tsdb::Exemplar {
                    labels: vec![("k".into(), tag.into())],
                    timestamp: ts,
                    value: 1.0,
                    has_timestamp: true,
                },
            )?;
            app.commit()?;
        }
        assert_eq!(exemplar_timestamps(&db.view()?)?, vec![50, 75]);
        db.close()?;
    }

    // Snapshot publication must be skipped so WAL replay preserves both [50, 75].
    assert!(snapshot_dirs(&path).is_empty());

    let reopened = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
    assert_eq!(exemplar_timestamps(&reopened.view()?)?, vec![50, 75]);
    reopened.close()?;
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_verifies_startup_cutoff_after_size_retention_removes_all_blocks() -> Result<()>
{
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-startup-cutoff-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    const HOUR: i64 = 3_600_000;
    let make_opts = || {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            min_block_duration_ms: 2 * HOUR,
            max_block_duration_ms: 2 * HOUR,
            retention_duration_ms: 0,
            max_bytes: 1,
            ..Default::default()
        };
        opts.replay.max_head_bytes = Some(440_000);
        opts
    };

    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        // Write old samples across [0, 3.5h) on several series (in small
        // time-ordered commits so each WAL record stays small) so head chunks
        // are m-mapped and compacted into a block, which size retention
        // (max_bytes = 1) immediately deletes while old chunks_head chunks
        // remain on disk (charging DiskChunk metadata when loaded at cutoff
        // i64::MIN, even though payloads stay disk-backed).
        for batch in 0..6i64 {
            let mut app = db.appender();
            let mut refs = [None; 8];
            for i in (batch * 500)..((batch + 1) * 500) {
                for (s, reference) in refs.iter_mut().enumerate() {
                    let name = format!("old_{s}");
                    *reference = Some(app.append(
                        *reference,
                        &[("__name__", name.as_str())],
                        i * 4_200,
                        i as f64,
                    )?);
                }
            }
            app.commit()?;
        }
        db.mmap_head_chunks()?;
        db.compact()?;
        assert!(db.store()?.blocks().is_empty());

        // Roll back 300 series so startup loading the un-truncated head chunks
        // plus a chunk snapshot exceeds max_head_bytes = 440_000 while WAL
        // replay stays under the budget.
        for i in 0..300 {
            let name = format!("rolled_back_{i:03}");
            let mut app = db.appender();
            app.append(None, &[("__name__", name.as_str())], 4 * HOUR, 1.0)?;
            app.rollback()?;
        }
        db.close()?;
    }

    assert!(snapshot_dirs(&path).is_empty());

    // Reopening under the exact same startup options must succeed (not fail
    // with LimitExceeded from an over-budget snapshot).
    let reopened = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
    assert!(reopened.view()?.head_reader().min_time().is_some());
    reopened.close()?;
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn shutdown_snapshot_verifies_cutoff_when_startup_retention_removes_surviving_block() -> Result<()>
{
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-startup-retention-cutoff-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    const HOUR: i64 = 3_600_000;
    let make_opts = |max_bytes: i64| {
        let mut opts = prometheus_tsdb::DbOptions {
            enable_memory_snapshot_on_shutdown: true,
            head_chunks_mmap_interval: None,
            auto_compaction: false,
            min_block_duration_ms: 2 * HOUR,
            max_block_duration_ms: 2 * HOUR,
            retention_duration_ms: 0,
            max_bytes,
            ..Default::default()
        };
        opts.replay.max_head_bytes = Some(440_000);
        opts
    };

    let dir_bytes = |dir: &Path| -> Result<u64> {
        let mut total = 0;
        for entry in fs::read_dir(dir)? {
            let meta = entry?.metadata()?;
            if meta.is_file() {
                total += meta.len();
            }
        }
        Ok(total)
    };

    let max_bytes;
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts(0))?;
        for batch in 0..6i64 {
            let mut app = db.appender();
            let mut refs = [None; 8];
            for i in (batch * 500)..((batch + 1) * 500) {
                for (s, reference) in refs.iter_mut().enumerate() {
                    let name = format!("old_{s}");
                    *reference = Some(app.append(
                        *reference,
                        &[("__name__", name.as_str())],
                        i * 4_200,
                        i as f64,
                    )?);
                }
            }
            app.commit()?;
        }
        db.mmap_head_chunks()?;
        db.compact()?;
        let store = db.store()?;
        assert_eq!(store.blocks().len(), 1);
        let block_bytes: u64 = store.blocks().iter().map(|block| block.size()).sum();
        drop(store);
        // Pick a size limit that lets the compacted block survive right after
        // compaction, so the block is still live at shutdown, while subsequent
        // WAL growth pushes total size over the limit so startup retention
        // deletes the block before head replay.
        let after_compact =
            dir_bytes(&path.join("chunks_head"))? + dir_bytes(&path.join("wal"))? + block_bytes;
        max_bytes = (after_compact + 4_096) as i64;
        db.apply_config(prometheus_tsdb::DbConfig {
            max_bytes: Some(max_bytes),
            ..Default::default()
        })?;
        assert_eq!(db.store()?.blocks().len(), 1);

        for i in 0..300 {
            let name = format!("rolled_back_{i:03}");
            let mut app = db.appender();
            app.append(None, &[("__name__", name.as_str())], 4 * HOUR, 1.0)?;
            app.rollback()?;
        }
        db.close()?;
    }

    assert!(snapshot_dirs(&path).is_empty());

    let reopened = prometheus_tsdb::Db::open_with_options(&path, make_opts(max_bytes))?;
    assert!(reopened.store()?.blocks().is_empty());
    assert!(reopened.view()?.head_reader().min_time().is_some());
    reopened.close()?;
    fs::remove_dir_all(&path)?;
    Ok(())
}

#[test]
fn mmap_head_chunks_and_snapshot_head_survive_shutdown_snapshots() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-chunk-snapshot-disk-backed-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let make_opts = || prometheus_tsdb::DbOptions {
        enable_memory_snapshot_on_shutdown: true,
        head_chunks_mmap_interval: None,
        auto_compaction: false,
        out_of_order_time_window_ms: 10_000_000,
        ..Default::default()
    };

    let make_hist = |i: i64| {
        let cycle = i % 150;
        prometheus_tsdb::Histogram {
            count: (2 * cycle + 4) as u64,
            zero_count: 1,
            sum: (cycle as f64 + 0.5).sqrt() * 100.0,
            positive_spans: vec![prometheus_tsdb::Span {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![cycle + 1, 1],
            ..Default::default()
        }
    };
    let make_fhist = |i: i64| {
        let cycle = i % 150;
        prometheus_tsdb::FloatHistogram {
            count: (2 * cycle + 4) as f64,
            zero_count: 1.0,
            sum: (cycle as f64 + 0.5).sqrt() * 100.0,
            positive_spans: vec![prometheus_tsdb::Span {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![(cycle + 1) as f64, (cycle + 2) as f64],
            ..Default::default()
        }
    };

    // 1. Append floats (multiple chunks), integer and float histograms (multiple
    // chunks with resets), call `mmap_head_chunks()` so completed chunks become
    // disk-backed `DiskChunk`s, then `close()` with shutdown snapshot enabled.
    let expected_first;
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let mut app = db.appender();
        let (mut rf, mut rh, mut rfh) = (None, None, None);
        for i in 0..350i64 {
            let ts = i * 60_000;
            rf = Some(app.append(rf, &[("__name__", "f")], ts, (i as f64 + 0.5).sqrt())?);
            rh = Some(app.append_histogram(rh, &[("__name__", "h")], ts, make_hist(i))?);
            rfh =
                Some(app.append_float_histogram(rfh, &[("__name__", "fh")], ts, make_fhist(i))?);
        }
        app.commit()?;
        assert!(db.mmap_head_chunks()? >= 6);
        expected_first = dump_samples(&db.view()?)?;
        db.close()?;
    }
    assert_eq!(snapshot_dirs(&path).len(), 1);

    // 2. Reopen from the snapshot, verify samples match identically, then
    // append enough new samples to cut new chunks after the restored
    // `snapshot_head` for both pure-scalar and histogram series, call
    // `mmap_head_chunks()` (which must m-map and free `snapshot_head`), and
    // close with a second shutdown snapshot.
    let expected_second;
    {
        let db = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
        let view = db.view()?;
        assert_eq!(
            view.replay_stats()
                .chunk_snapshot
                .as_ref()
                .map(|s| s.status),
            Some(prometheus_tsdb::ChunkSnapshotStatus::Loaded)
        );
        assert_eq!(dump_samples(&view)?, expected_first);
        drop(view);

        let mut app = db.appender();
        let (mut rf, mut rh, mut rfh) = (None, None, None);
        for i in 350..600i64 {
            let ts = i * 60_000;
            rf = Some(app.append(rf, &[("__name__", "f")], ts, (i as f64 + 0.5).sqrt())?);
            rh = Some(app.append_histogram(rh, &[("__name__", "h")], ts, make_hist(i))?);
            rfh =
                Some(app.append_float_histogram(rfh, &[("__name__", "fh")], ts, make_fhist(i))?);
        }
        app.commit()?;
        // Must m-map each restored `snapshot_head` plus newly completed chunks.
        assert!(db.mmap_head_chunks()? >= 6);
        expected_second = dump_samples(&db.view()?)?;
        db.close()?;
    }
    assert_eq!(snapshot_dirs(&path).len(), 1);

    // 3. Reopen again from the second snapshot and confirm every sample from
    // both sessions (original chunks_head, m-mapped snapshot_head, and new
    // active chunks) survives identically.
    let reopened = prometheus_tsdb::Db::open_with_options(&path, make_opts())?;
    let view = reopened.view()?;
    assert_eq!(
        view.replay_stats()
            .chunk_snapshot
            .as_ref()
            .map(|s| s.status),
        Some(prometheus_tsdb::ChunkSnapshotStatus::Loaded)
    );
    assert_eq!(dump_samples(&view)?, expected_second);
    drop(view);
    reopened.close()?;
    fs::remove_dir_all(&path)?;
    Ok(())
}
