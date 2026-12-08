//! Real Go head-only sample, label and search queries.
//!
//! Expectations come from Go `DB.Querier` over directories without blocks, which
//! is exactly the database's head querier. Rust uses `HeadReader::querier`.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::{
    FloatChunkEncoding, LabelHints, Matcher, MergeQuerier, ReadOnlyDb, ReplayOptions, Result,
    SearchHints, SearchOrder, SelectHints, Shard, Tsdb,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Deserialize)]
struct File {
    path: String,
    hex: String,
    size: usize,
}
#[derive(Deserialize)]
struct Series {
    labels: Vec<[String; 2]>,
    points: Vec<usize>,
    ops: Vec<Vec<Option<usize>>>,
    #[serde(default)]
    error: String,
}
#[derive(Deserialize)]
struct Query {
    range: [i64; 2],
    mode: u8,
    #[serde(default)]
    error: String,
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct LabelQuery {
    range: [i64; 2],
    name: Option<String>,
    matchers: usize,
    limit: usize,
    values: Vec<String>,
    #[serde(default)]
    error: String,
}
#[derive(Deserialize, PartialEq, Debug)]
struct Found {
    value: String,
    score: f64,
}
#[derive(Deserialize)]
struct SearchQuery {
    range: [i64; 2],
    name: Option<String>,
    filter: String,
    order: u8,
    limit: usize,
    results: Vec<Found>,
    #[serde(default)]
    error: String,
}
#[derive(Deserialize)]
struct Case {
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    #[serde(default)]
    files: Option<Vec<File>>,
    ops: Vec<Vec<String>>,
    points: Vec<Value>,
    queries: Vec<Query>,
    labels: Vec<LabelQuery>,
    searches: Vec<SearchQuery>,
}

struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-querier-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
    fn fill(&self, case: &Case) -> Result<()> {
        if let Some(files) = &case.files {
            for file in files {
                let mut bytes = support::unhex(&file.hex);
                bytes.resize(file.size, 0);
                let target = self.0.join(&file.path);
                fs::create_dir_all(target.parent().unwrap())?;
                fs::write(target, bytes)?;
            }
            return Ok(());
        }
        fn copy(a: &Path, b: &Path) -> Result<()> {
            for e in fs::read_dir(a)? {
                let e = e?;
                let dst = b.join(e.file_name());
                if e.file_type()?.is_dir() {
                    fs::create_dir(&dst)?;
                    copy(&e.path(), &dst)?;
                } else {
                    fs::copy(e.path(), dst)?;
                }
            }
            Ok(())
        }
        copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(&case.input),
            &self.0,
        )
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn matcher_set(index: usize) -> Vec<Matcher> {
    match index {
        0 => vec![],
        1 => vec![Matcher::regex("__name__", ".+").unwrap()],
        2 => vec![Matcher::regex("__name__", ".*hist.*").unwrap()],
        3 => vec![Matcher::equal("absent", "")],
        _ => vec![Matcher::not_equal("__name__", "")],
    }
}

fn select_args(q: &Query) -> (Vec<Matcher>, SelectHints) {
    let mut hints = SelectHints {
        range: Some(q.range[0]..q.range[1]),
        ..Default::default()
    };
    let mut matchers = vec![];
    match q.mode {
        1 => hints.range = Some(25..176),
        2 => hints.disable_trimming = true,
        3 => {
            matchers = vec![Matcher::regex("__name__", "scalar.*|.*hist.*|f|g").unwrap()];
            hints.series_only = true;
            hints.limit = 1;
        }
        4 | 5 => hints.shard = Some(Shard::new(u64::from(q.mode - 4) * 2, 3).unwrap()),
        6 => {
            matchers = vec![Matcher::not_equal("__name__", "")];
            hints.limit = 2;
        }
        _ => {}
    }
    (matchers, hints)
}

fn weighted(value: &str) -> Option<f64> {
    let sum = value.bytes().fold(0u32, |sum, b| (sum + u32::from(b)) % 17);
    (value.len() % 3 != 2).then_some(f64::from(sum) / 16.0)
}

#[derive(Clone, Copy)]
enum Op {
    Next,
    Seek(i64),
}

macro_rules! ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !$cond {
            return Err(format!($($arg)+));
        }
    };
}

/// Compare one selection from any querier returning series with `samples()`.
macro_rules! compare_select {
    ($case:expr, $ops:expr, $selected:expr, $q:expr, $label:expr) => {{
        let (case, ops, q, label): (&Case, &[Vec<Op>], &Query, &str) = ($case, $ops, $q, $label);
        let error = |e: prometheus_tsdb::Error| format!("{label}: rust error {e}");
        let mut selected = $selected.map_err(error)?;
        for expected in &q.series {
            let series = selected
                .next()
                .ok_or_else(|| format!("{label}: missing series {:?}", expected.labels))?
                .map_err(error)?;
            let actual_labels: Vec<[String; 2]> = series
                .labels()
                .iter()
                .map(|l| [l.name.to_owned(), l.value.to_owned()])
                .collect();
            ensure!(
                actual_labels == expected.labels,
                "{label}: labels rust {actual_labels:?} go {:?}",
                expected.labels
            );
            let name = &expected.labels;
            let actual = series
                .samples()
                .map_err(error)?
                .map(|p| p.map(support::point))
                .collect::<Result<Vec<_>>>();
            if !expected.error.is_empty() {
                ensure!(
                    actual.is_err(),
                    "{label} {name:?}: Go failed, Rust succeeded"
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
                "{label} {name:?}: {} rust samples, {} go samples",
                actual.len(),
                points.len()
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
                    ensure!(
                        actual == expected,
                        "{label} {name:?}: step {step}: rust {:?} go {:?}",
                        actual.map(|p| p["time"].clone()),
                        expected.map(|p| p["time"].clone())
                    );
                }
            }
        }
        if let Some(extra) = selected.next() {
            let extra = extra.map(|s| format!("{:?}", s.labels()));
            return Err(format!("{label}: extra series {extra:?}"));
        }
        Ok::<(), String>(())
    }};
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    cases: usize,
    queries: usize,
    series: usize,
    samples: usize,
    ops: usize,
    labels: usize,
    searches: usize,
}

fn check(db: &Tsdb, case: &Case, ops: &[Vec<Op>]) -> std::result::Result<(), String> {
    let head = db.head_reader();
    for q in &case.queries {
        let label = format!("{} {:?} mode {}", case.input, q.range, q.mode);
        let querier = head
            .querier(q.range[0]..q.range[1])
            .map_err(|e| format!("{label}: {e}"))?;
        let (matchers, hints) = select_args(q);
        if !q.error.is_empty() {
            let failed = querier
                .select_with_hints(&matchers, hints)
                .and_then(|s| s.collect::<Result<Vec<_>>>());
            ensure!(
                failed.is_err(),
                "{label}: Go failed ({}), Rust succeeded",
                q.error
            );
            continue;
        }
        compare_select!(
            case,
            ops,
            querier.select_with_hints(&matchers, hints.clone()),
            q,
            &label
        )?;
        if matches!(q.mode, 0 | 6) {
            // One member passes through a merge unchanged, ignoring its limit.
            let merged = MergeQuerier::new([querier.clone().into()]);
            compare_select!(
                case,
                ops,
                merged.select_with_hints(&matchers, hints),
                q,
                &format!("merged {label}")
            )?;
        }
    }
    for l in &case.labels {
        let label = format!(
            "{} {:?} labels {:?} {}",
            case.input, l.range, l.name, l.matchers
        );
        let querier = head
            .querier(l.range[0]..l.range[1])
            .map_err(|e| format!("{label}: {e}"))?;
        let hints = LabelHints {
            limit: l.limit,
            limit_smallest: true,
        };
        let matchers = matcher_set(l.matchers);
        let actual = match &l.name {
            None => querier.label_names_with_hints(&matchers, hints),
            Some(name) => querier.label_values_with_hints(name, &matchers, hints),
        };
        if !l.error.is_empty() {
            ensure!(
                actual.is_err(),
                "{label}: Go failed ({}), Rust succeeded",
                l.error
            );
            continue;
        }
        let actual = actual.map_err(|e| format!("{label}: {e}"))?;
        ensure!(
            actual == l.values,
            "{label} limit {}: rust {actual:?} go {:?}",
            l.limit,
            l.values
        );
    }
    for s in &case.searches {
        let label = format!(
            "{} {:?} search {:?} {} order {} limit {}",
            case.input, s.range, s.name, s.filter, s.order, s.limit
        );
        let querier = head
            .querier(s.range[0]..s.range[1])
            .map_err(|e| format!("{label}: {e}"))?;
        let filter = weighted;
        let hints = SearchHints {
            filter: (s.filter == "weighted").then_some(&filter as _),
            limit: s.limit,
            order: match s.order {
                0 => SearchOrder::ValueAsc,
                1 => SearchOrder::ValueDesc,
                _ => SearchOrder::ScoreDesc,
            },
        };
        let actual = match &s.name {
            None => querier.search_label_names(&[], hints),
            Some(name) => querier.search_label_values(name, &[], hints),
        }
        .and_then(|r| {
            r.map(|r| {
                r.map(|r| Found {
                    value: r.value.to_owned(),
                    score: r.score,
                })
            })
            .collect::<Result<Vec<_>>>()
        });
        if !s.error.is_empty() {
            ensure!(
                actual.is_err(),
                "{label}: Go failed ({}), Rust succeeded",
                s.error
            );
            continue;
        }
        let actual = actual.map_err(|e| format!("{label}: {e}"))?;
        ensure!(
            actual == s.results,
            "{label}: rust {actual:?} go {:?}",
            s.results
        );
    }
    Ok(())
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-querier/cases.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = Counts::default();
    let mut failures = Vec::new();
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        counts.cases += 1;
        counts.queries += case.queries.len();
        counts.labels += case.labels.len();
        counts.searches += case.searches.len();
        for q in &case.queries {
            counts.series += q.series.len();
            for s in &q.series {
                counts.samples += s.points.len();
                counts.ops += s.ops.iter().map(Vec::len).sum::<usize>();
            }
        }
        for point in &mut case.points {
            support::normalize(point);
        }
        let ops: Vec<Vec<Op>> = case
            .ops
            .iter()
            .map(|s| {
                s.iter()
                    .map(|op| match op.as_str() {
                        "n" => Op::Next,
                        _ => Op::Seek(op[1..].parse().unwrap()),
                    })
                    .collect()
            })
            .collect();
        let directory = Directory::new()?;
        directory.fill(&case)?;
        let options = ReplayOptions {
            // The Go oracle sets EnableSharding = true.
            enable_head_sharding: true,
            store_histogram_start_timestamps: case.st,
            chunk_range_ms: case.range,
            samples_per_chunk: case.target,
            float_chunk_encoding: if case.encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            },
            out_of_order_cap_max: case.cap,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // SAFETY: The private directory copy stays unchanged until the database drops.
            unsafe { Tsdb::open_mmap_with_options(&directory.0, options)? }
        } else {
            Tsdb::open_with_options(&directory.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            Tsdb::open_with_options(&directory.0, options)?
        };
        assert!(db.store().blocks().is_empty(), "{}", case.input);
        if let Err(message) = check(&db, &case, &ops) {
            failures.push(message);
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases differ from Go (mapped={mapped}):\n{}",
        failures.len(),
        counts.cases,
        failures.join("\n")
    );
    assert_eq!(
        counts,
        Counts {
            cases: 49,
            queries: 2_744,
            series: 13_256,
            samples: 1_290_382,
            ops: 336_640,
            labels: 12_272,
            searches: 9_408,
        }
    );
    Ok(())
}

#[test]
fn buffered_head_querier_matches_go() -> Result<()> {
    compare(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_head_querier_matches_go() -> Result<()> {
    compare(true)
}

#[test]
fn disabled_head_sharding_rejects_shard_hints_like_go() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tsdb/checkpoint");
    let directory = Directory::new()?;
    let case = Case {
        input: "tsdb/checkpoint".into(),
        st: false,
        range: 0,
        target: 0,
        encoding: 0,
        cap: 0,
        files: None,
        ops: vec![],
        points: vec![],
        queries: vec![],
        labels: vec![],
        searches: vec![],
    };
    assert!(root.exists());
    directory.fill(&case)?;
    let hints = SelectHints {
        shard: Some(Shard::new(0, 2)?),
        ..Default::default()
    };
    let enabled = Tsdb::open_with_options(
        &directory.0,
        ReplayOptions {
            enable_head_sharding: true,
            ..Default::default()
        },
    )?;
    let head = enabled.head_reader();
    assert!(
        head.querier(0..1000)?
            .select_with_hints(&[], hints.clone())
            .is_ok()
    );
    assert!(
        head.chunk_querier(0..1000)?
            .select_with_hints(&[], hints.clone())
            .is_ok()
    );
    drop(enabled);
    // Sharding is disabled by default, as in Go.
    let db = Tsdb::open(&directory.0)?;
    let head = db.head_reader();
    assert!(
        head.querier(0..1000)?
            .select_with_hints(&[], hints.clone())
            .is_err()
    );
    // The chunk querier is a RangeHead querier: Go always rejects shard hints.
    for range in [0..1000, 0..1] {
        assert!(matches!(
            (head
                .chunk_querier(range)?
                .select_with_hints(&[], hints.clone()))
            .as_ref()
            .map_err(|e| e.kind()),
            Err(prometheus_tsdb::ErrorKind::UnsupportedFeature(_))
        ));
    }
    // A head outside the range does not participate, so nothing is rejected.
    assert_eq!(
        head.querier(0..1)?
            .select_with_hints(&[], hints.clone())?
            .count(),
        0
    );
    // Go DBReadOnly heads never enable sharding.
    let read_only = ReadOnlyDb::open_with_options(
        &directory.0,
        ReplayOptions {
            enable_head_sharding: true,
            ..Default::default()
        },
    )?;
    let head = read_only.head_reader()?;
    assert!(
        head.querier(0..1000)?
            .select_with_hints(&[], hints.clone())
            .is_err()
    );
    assert!(
        head.chunk_querier(0..1000)?
            .select_with_hints(&[], hints)
            .is_err()
    );
    Ok(())
}
