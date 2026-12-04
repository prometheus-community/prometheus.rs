//! Go chain-merge iteration over several sources with malformed tombstones.
//!
//! Every expectation comes from actual Go `OpenDBReadOnly` and `tsdb.Open`
//! queries over Go-written overlapping blocks and WAL. Mixed `Next` and
//! consuming-seek sequences position individual sources before each seek.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::{
    FloatChunkEncoding, Matcher, ReadOnlyDb, ReplayOptions, Result, SelectHints, Store, Tsdb,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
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
#[derive(Deserialize)]
struct Series {
    labels: Labels,
    points: Vec<usize>,
    ops: Vec<Vec<Option<usize>>>,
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
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct Policy {
    policy: String,
    #[serde(default)]
    error: String,
    queries: Vec<Query>,
}
#[derive(Debug, Deserialize)]
struct Source {
    name: String,
    intervals: Vec<[i64; 2]>,
}
#[derive(Deserialize)]
struct Case {
    id: String,
    head: bool,
    sources: Vec<Source>,
    files: Vec<File>,
    ops: Vec<Vec<String>>,
    points: Vec<Value>,
    policies: Vec<Policy>,
}

/// One merged-iterator operation: `Next`, or a consuming seek (Go `Next` then `Seek`).
#[derive(Clone, Copy)]
enum Op {
    Next,
    Seek(i64),
}
fn parse(op: &str) -> Op {
    match op {
        "n" => Op::Next,
        _ => Op::Seek(op[1..].parse().unwrap()),
    }
}

struct Directory(PathBuf);
impl Directory {
    fn new(files: &[File]) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-merge-seek-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for file in files {
            let target = result.0.join(&file.path);
            fs::create_dir_all(target.parent().unwrap())?;
            fs::write(target, contents(file))?;
        }
        // Go stores block-only inputs with an empty WAL directory.
        fs::create_dir_all(result.0.join("wal"))?;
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

#[derive(Default, Debug, PartialEq)]
struct Counts {
    cases: usize,
    policies: usize,
    queries: usize,
    series: usize,
    samples: usize,
    ops: usize,
    op_samples: usize,
}
impl Counts {
    fn add(&mut self, case: &Case) {
        self.cases += 1;
        for p in &case.policies {
            self.policies += 1;
            for q in &p.queries {
                self.queries += 1;
                for s in &q.series {
                    self.series += 1;
                    self.samples += s.points.len();
                    for ops in &s.ops {
                        self.ops += ops.len();
                        self.op_samples += ops.iter().flatten().count();
                    }
                }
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

fn labels<'a>(labels: impl IntoIterator<Item = &'a prometheus_tsdb::Label<'a>>) -> Labels {
    labels
        .into_iter()
        .map(|l| [l.name.to_owned(), l.value.to_owned()])
        .collect()
}

fn times(points: &[Value]) -> String {
    let t: Vec<_> = points.iter().map(|p| p["time"].clone()).collect();
    if points.iter().all(|p| p["kind"] == "scalar") {
        let v: Vec<_> = points.iter().map(|p| p["bits"].clone()).collect();
        return format!("times {t:?} bits {v:?}");
    }
    format!("times {t:?} (full points differ)")
}

/// Compare one Go query with a Rust querier exposing `select_with_hints`.
macro_rules! compare_query {
    ($case:expr, $ops:expr, $querier:expr, $q:expr, $label:expr) => {{
        let (case, ops, q, label): (&Case, &[Vec<Op>], &Query, &str) = ($case, $ops, $q, $label);
        let error = |e: prometheus_tsdb::Error| format!("{label}: rust error {e}");
        let matchers = [Matcher::regex("__name__", ".+").unwrap()];
        let hints = SelectHints {
            disable_trimming: q.untrimmed,
            ..Default::default()
        };
        let mut selected = $querier
            .select_with_hints(&matchers, hints)
            .map_err(error)?;
        for expected in &q.series {
            let series = selected
                .next()
                .ok_or_else(|| format!("{label}: missing series {:?}", expected.labels))?
                .map_err(error)?;
            let name = &expected.labels;
            let actual_labels = labels(series.labels());
            ensure!(
                &actual_labels == name,
                "{label}: series labels rust {actual_labels:?} go {name:?}"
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
            for (sequence, results) in ops.iter().zip(&expected.ops) {
                let mut samples = series.samples().map_err(error)?;
                for (step, (op, expected)) in sequence.iter().zip(results).enumerate() {
                    let actual = match op {
                        Op::Next => samples.next(),
                        Op::Seek(target) => samples.seek(*target),
                    };
                    let actual = actual.transpose().map_err(error)?.map(support::point);
                    let expected = expected.map(|i| case.points[i].clone());
                    if actual != expected {
                        let shown: Vec<_> = sequence
                            .iter()
                            .map(|op| match op {
                                Op::Next => "n".to_owned(),
                                Op::Seek(t) => format!("s{t}"),
                            })
                            .collect();
                        return Err(format!(
                            "{label} {name:?}: ops {shown:?} step {step}: rust {} go {}",
                            times(actual.as_slice()),
                            times(expected.as_slice())
                        ));
                    }
                }
            }
        }
        if let Some(extra) = selected.next() {
            let extra = extra.map(|s| labels(s.labels()));
            return Err(format!("{label}: extra series {extra:?}"));
        }
        Ok::<(), String>(())
    }};
}

fn query_label(opener: &str, q: &Query) -> String {
    format!("{opener} {}..{} untrimmed={}", q.start, q.end, q.untrimmed)
}

fn expect_open<T>(
    policy: &Policy,
    opened: Result<T>,
    opener: &str,
) -> std::result::Result<Option<T>, String> {
    if !policy.error.is_empty() {
        ensure!(
            opened.is_err(),
            "{opener}: Go open failed ({}) but Rust succeeded",
            policy.error
        );
        return Ok(None);
    }
    opened
        .map(Some)
        .map_err(|e| format!("{opener}: open failed: {e}"))
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn check_store(
    case: &Case,
    ops: &[Vec<Op>],
    policy: &Policy,
    dir: &Path,
    mapped: bool,
) -> std::result::Result<(), String> {
    #[cfg(feature = "mmap")]
    let store = if mapped {
        // SAFETY: Fixture files remain unchanged until this store drops.
        unsafe { Store::open_mmap(dir) }
    } else {
        Store::open(dir)
    };
    #[cfg(not(feature = "mmap"))]
    let store = {
        let _ = mapped;
        Store::open(dir)
    };
    let Some(store) = expect_open(policy, store, "store")? else {
        return Ok(());
    };
    for q in &policy.queries {
        let label = query_label("store", q);
        match store.querier(q.start..q.end) {
            Err(e) => ensure!(!q.error.is_empty(), "{label}: rust querier error {e}"),
            Ok(querier) => {
                ensure!(
                    q.error.is_empty(),
                    "{label}: Go querier failed ({}) but Rust succeeded",
                    q.error
                );
                compare_query!(case, ops, querier, q, &label)?;
            }
        }
    }
    Ok(())
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn check_read_only(
    case: &Case,
    ops: &[Vec<Op>],
    policy: &Policy,
    dir: &Path,
    mapped: bool,
) -> std::result::Result<(), String> {
    #[cfg(feature = "mmap")]
    let db = if mapped {
        // SAFETY: Fixture files remain unchanged until this database drops.
        unsafe { ReadOnlyDb::open_mmap(dir) }
    } else {
        ReadOnlyDb::open(dir)
    };
    #[cfg(not(feature = "mmap"))]
    let db = {
        let _ = mapped;
        ReadOnlyDb::open(dir)
    };
    let Some(db) = expect_open(policy, db, "read-only-db")? else {
        return Ok(());
    };
    for q in &policy.queries {
        let label = query_label("read-only-db", q);
        match db.querier(q.start..q.end) {
            Err(e) => ensure!(!q.error.is_empty(), "{label}: rust querier error {e}"),
            Ok(querier) => {
                ensure!(
                    q.error.is_empty(),
                    "{label}: Go querier failed ({}) but Rust succeeded",
                    q.error
                );
                compare_query!(case, ops, querier, q, &label)?;
            }
        }
    }
    Ok(())
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn check_default(
    case: &Case,
    ops: &[Vec<Op>],
    policy: &Policy,
    dir: &Path,
    mapped: bool,
) -> std::result::Result<(), String> {
    let options = ReplayOptions {
        chunk_range_ms: 30,
        float_chunk_encoding: FloatChunkEncoding::Xor,
        store_histogram_start_timestamps: false,
        ..Default::default()
    };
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
    let Some(db) = expect_open(policy, db, "tsdb")? else {
        return Ok(());
    };
    for q in &policy.queries {
        let label = query_label("tsdb", q);
        match db.querier(q.start..q.end) {
            Err(e) => ensure!(!q.error.is_empty(), "{label}: rust querier error {e}"),
            Ok(querier) => {
                ensure!(
                    q.error.is_empty(),
                    "{label}: Go querier failed ({}) but Rust succeeded",
                    q.error
                );
                compare_query!(case, ops, querier, q, &label)?;
            }
        }
    }
    Ok(())
}

fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/merge-seek/cases.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = Counts::default();
    let mut checks = 0;
    let mut failures = Vec::new();
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        counts.add(&case);
        for point in &mut case.points {
            support::normalize(point);
        }
        let ops: Vec<Vec<Op>> = case
            .ops
            .iter()
            .map(|s| s.iter().map(|op| parse(op)).collect())
            .collect();
        let dir = Directory::new(&case.files)?;
        for policy in &case.policies {
            let mut results = Vec::new();
            if policy.policy == "read-only" {
                if !case.head {
                    results.push(check_store(&case, &ops, policy, &dir.0, mapped));
                }
                results.push(check_read_only(&case, &ops, policy, &dir.0, mapped));
            } else {
                assert_eq!(policy.policy, "db");
                results.push(check_default(&case, &ops, policy, &dir.0, mapped));
            }
            for result in results {
                checks += 1;
                if let Err(message) = result {
                    let sources: Vec<_> = case
                        .sources
                        .iter()
                        .map(|s| {
                            format!(
                                "{}={:?}",
                                &s.name[s.name.len().saturating_sub(4)..],
                                s.intervals
                            )
                        })
                        .collect();
                    failures.push(format!(
                        "case {} sources [{}] {}: {message}",
                        case.id,
                        sources.join(" "),
                        policy.policy
                    ));
                }
            }
        }
        for file in &case.files {
            assert_eq!(
                fs::read(dir.0.join(&file.path))?,
                contents(file),
                "case {} modified {}",
                case.id,
                file.path
            );
        }
    }
    if !failures.is_empty() {
        let shown: Vec<_> = failures.iter().take(80).cloned().collect();
        panic!(
            "{} of {checks} opener checks differ from Go (mapped={mapped}); first {}:\n{}",
            failures.len(),
            shown.len(),
            shown.join("\n")
        );
    }
    assert_eq!(checks, 4_183);
    assert_eq!(
        counts,
        Counts {
            cases: 1_474,
            policies: 2_948,
            queries: 47_168,
            series: 127_944,
            samples: 1_032_410,
            ops: 13_690_008,
            op_samples: 7_008_861,
        }
    );
    Ok(())
}

#[test]
fn buffered_merge_seek_matches_go() -> Result<()> {
    compare(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_merge_seek_matches_go() -> Result<()> {
    compare(true)
}
