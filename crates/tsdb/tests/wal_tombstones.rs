//! Go WAL tombstone replay: retained head tombstones, samples, seeks and chunks.
//!
//! Every expectation comes from actual Go `tsdb.Open` and `OpenDBReadOnly`
//! over Go-written WAL, checkpoint, WBL, head chunk and block files.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::{
    FloatChunkEncoding, Matcher, ReadOnlyDb, ReplayOptions, Result, SelectHints, Tsdb, TsdbQuerier,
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
#[derive(Deserialize)]
struct Policy {
    policy: String,
    #[serde(default)]
    error: String,
    head_series: Option<Vec<HeadSeries>>,
    tombstones: Option<Vec<HeadSeries>>,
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
struct Case {
    id: String,
    intervals: Vec<[i64; 2]>,
    files: Vec<File>,
    targets: Vec<Vec<i64>>,
    points: Vec<Value>,
    chunks: Vec<Chunk>,
    policies: Vec<Policy>,
}

struct Directory(PathBuf);
impl Directory {
    fn new(files: &[File]) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-wal-tombstones-{}-{}",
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
    seeks: usize,
    chunks: usize,
    tombstone_groups: usize,
}
impl Counts {
    fn add(&mut self, case: &Case) {
        self.cases += 1;
        for p in &case.policies {
            self.policies += 1;
            self.tombstone_groups += p.tombstones.as_ref().map_or(0, Vec::len);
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
    let expected = policy.tombstones.as_deref().unwrap_or_default();
    ensure!(
        stones == expected,
        "retained tombstones differ: rust {stones:?} go {expected:?}"
    );
    Ok(())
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
                    "{label} {name:?}: seek sequence {targets:?} step {step} target {target}: rust {} go {}",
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

fn query_label(policy: &Policy, q: &Query) -> String {
    format!(
        "{} {}..{} untrimmed={}",
        policy.policy, q.start, q.end, q.untrimmed
    )
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn check_default(
    case: &Case,
    policy: &Policy,
    dir: &Path,
    mapped: bool,
) -> std::result::Result<(), String> {
    let mut options = ReplayOptions {
        chunk_range_ms: 30,
        out_of_order_cap_max: 2,
        // The db-modern Go oracle reopens with EncXOR2.
        float_chunk_encoding: FloatChunkEncoding::Xor2,
        ..Default::default()
    };
    if policy.policy == "db-classic" {
        options.float_chunk_encoding = FloatChunkEncoding::Xor;
        options.store_histogram_start_timestamps = false;
    } else {
        assert_eq!(policy.policy, "db-modern");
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
    compare_head(&db, policy)?;
    for q in &policy.queries {
        let label = query_label(policy, q);
        match db.querier(q.start..q.end) {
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
fn check_read_only(
    case: &Case,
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
    if !policy.error.is_empty() {
        ensure!(
            db.is_err(),
            "Go open failed ({}) but Rust succeeded",
            policy.error
        );
        return Ok(());
    }
    let db = db.map_err(|e| format!("open failed: {e}"))?;
    for q in &policy.queries {
        let label = query_label(policy, q);
        match db.querier(q.start..q.end) {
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

fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/wal-tombstones/cases.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = Counts::default();
    let mut failures = Vec::new();
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        counts.add(&case);
        for point in &mut case.points {
            support::normalize(point);
        }
        let dir = Directory::new(&case.files)?;
        for policy in &case.policies {
            let result = if policy.policy == "read-only" {
                check_read_only(&case, policy, &dir.0, mapped)
            } else {
                check_default(&case, policy, &dir.0, mapped)
            };
            if let Err(message) = result {
                failures.push(format!(
                    "case {} intervals {:?} {}: {message}",
                    case.id, case.intervals, policy.policy
                ));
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
            "{} of {} policy checks differ from Go (mapped={mapped}); first {}:\n{}",
            failures.len(),
            counts.policies,
            shown.len(),
            shown.join("\n")
        );
    }
    assert_eq!(
        counts,
        Counts {
            cases: 1_584,
            policies: 4_752,
            queries: 47_520,
            series: 322_554,
            samples: 1_217_061,
            seeks: 5_805_972,
            chunks: 376_242,
            tombstone_groups: 16_426,
        }
    );
    Ok(())
}

#[test]
fn buffered_wal_tombstones_match_go() -> Result<()> {
    compare(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_wal_tombstones_match_go() -> Result<()> {
    compare(true)
}
