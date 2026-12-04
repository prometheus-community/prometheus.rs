//! Real Go caller-composed merges of block, store, head and database queriers.
//!
//! Expectations come from Go `storage.NewMergeQuerier` and
//! `NewMergeChunkQuerier` over the same members, in several orders and
//! nestings. Rust composes the corresponding queriers with `MergeQuerier`.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::{
    CancellationToken, FloatChunkEncoding, LabelHints, Matcher, MergeMember, MergeQuerier,
    QueryOptions, ReplayOptions, Result, SearchHints, SearchOrder, SelectHints, Shard, Tsdb,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader},
    ops::Range,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

const ULIDS: [&str; 3] = [
    "01JA0000000000000000000001",
    "01JA0000000000000000000002",
    "01JA0000000000000000000003",
];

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
struct ChunkSeries {
    labels: Vec<[String; 2]>,
    chunks: Vec<usize>,
    #[serde(default)]
    error: String,
}
#[derive(Deserialize)]
struct Query {
    tree: usize,
    range: [i64; 2],
    mode: u8,
    #[serde(default)]
    error: String,
    series: Vec<Series>,
    #[serde(default)]
    chunks: Option<Vec<ChunkSeries>>,
}
#[derive(Deserialize)]
struct LabelQuery {
    tree: usize,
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
    tree: usize,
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
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}
#[derive(Deserialize)]
struct Case {
    id: String,
    chunk_range: i64,
    files: Vec<File>,
    trees: Vec<String>,
    ops: Vec<Vec<String>>,
    points: Vec<Value>,
    pool: Vec<Chunk>,
    queries: Vec<Query>,
    labels: Vec<LabelQuery>,
    searches: Vec<SearchQuery>,
}

struct Directory(PathBuf);
impl Directory {
    fn new(files: &[File]) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-merge-querier-{}-{}",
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

/// Members for one tree node: `H` head, `A`-`C` blocks, `S` store, `O` the
/// store's overlapping blocks inlined, `D` the database, arrays nested merges.
fn members<'a>(db: &'a Tsdb, node: &Value, range: &Range<i64>) -> Result<Vec<MergeMember<'a>>> {
    let block = |ulid: &str| {
        db.store()
            .blocks()
            .iter()
            .find(|b| b.meta().ulid == ulid)
            .expect("fixture block")
    };
    Ok(match node {
        Value::String(name) => match name.as_str() {
            "H" => vec![db.head_reader().querier(range.clone())?.into()],
            "D" => vec![db.querier(range.clone())?.into()],
            "S" => vec![db.store().querier(range.clone())?.into()],
            "O" => db
                .store()
                .blocks()
                .iter()
                .filter(|b| b.meta().min_time < range.end && range.start < b.meta().max_time)
                .map(|b| b.querier(range.clone()).map(Into::into))
                .collect::<Result<_>>()?,
            other => {
                let index = "ABC".find(other).expect("block name");
                vec![block(ULIDS[index]).querier(range.clone())?.into()]
            }
        },
        Value::Array(children) => vec![merged(db, children, range)?.into()],
        _ => unreachable!("tree node"),
    })
}

fn merged<'a>(db: &'a Tsdb, children: &[Value], range: &Range<i64>) -> Result<MergeQuerier<'a>> {
    let mut all = Vec::new();
    for child in children {
        all.extend(members(db, child, range)?);
    }
    Ok(MergeQuerier::new(all))
}

fn hints(q: &Query) -> SelectHints {
    let mut hints = SelectHints {
        range: Some(q.range[0]..q.range[1]),
        ..Default::default()
    };
    match q.mode {
        1 => hints.disable_trimming = true,
        2 => hints.limit = 1,
        3 => hints.limit = 2,
        4 => hints.series_only = true,
        5 => hints.shard = Some(Shard::new(1, 2).unwrap()),
        6 => hints.range = Some(20..160),
        _ => {}
    }
    hints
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

fn labels(series: &prometheus_tsdb::MergeSeries<'_>) -> Vec<[String; 2]> {
    series
        .labels()
        .iter()
        .map(|l| [l.name.to_owned(), l.value.to_owned()])
        .collect()
}

fn check_query(
    case: &Case,
    ops: &[Vec<Op>],
    querier: &MergeQuerier<'_>,
    q: &Query,
    label: &str,
) -> std::result::Result<(), String> {
    let error = |e: prometheus_tsdb::Error| format!("{label}: rust error {e}");
    let matchers = [Matcher::regex("__name__", ".+").unwrap()];
    if !q.error.is_empty() {
        let failed = querier
            .select_with_hints(&matchers, hints(q))
            .and_then(|s| s.collect::<Result<Vec<_>>>());
        ensure!(
            failed.is_err(),
            "{label}: Go failed ({}), Rust succeeded",
            q.error
        );
        return Ok(());
    }
    let mut selected = querier
        .select_with_hints(&matchers, hints(q))
        .map_err(error)?;
    for expected in &q.series {
        let series = selected
            .next()
            .ok_or_else(|| format!("{label}: missing series {:?}", expected.labels))?
            .map_err(error)?;
        let name = &expected.labels;
        ensure!(
            &labels(&series) == name,
            "{label}: labels rust {:?} go {name:?}",
            labels(&series)
        );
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
        let times = |p: &[Value]| -> Vec<String> {
            p.iter()
                .map(|p| {
                    format!(
                        "{}:{}",
                        p["time"],
                        p["sum"].as_str().or(p["bits"].as_str()).unwrap_or("")
                    )
                })
                .collect()
        };
        ensure!(
            actual == points,
            "{label} {name:?}: samples rust {:?} go {:?}",
            times(&actual),
            times(&points)
        );
        for (index, (sequence, results)) in ops.iter().zip(&expected.ops).enumerate() {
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
                    "{label} {name:?}: ops {:?} step {step}: rust {:?} go {:?}",
                    case.ops[index],
                    actual.map(|p| p["time"].clone()),
                    expected.map(|p| p["time"].clone())
                );
            }
        }
    }
    if let Some(extra) = selected.next() {
        return Err(format!(
            "{label}: extra series {:?}",
            extra.map(|s| labels(&s))
        ));
    }
    let Some(expected_chunks) = &q.chunks else {
        return Ok(());
    };
    let mut selected = querier
        .select_with_hints(&matchers, hints(q))
        .map_err(error)?;
    for expected in expected_chunks {
        let series = selected
            .next()
            .ok_or_else(|| format!("{label}: missing chunk series {:?}", expected.labels))?
            .map_err(error)?;
        ensure!(
            labels(&series) == expected.labels,
            "{label}: chunk labels rust {:?} go {:?}",
            labels(&series),
            expected.labels
        );
        let actual = series.chunks().map_err(error)?.collect::<Result<Vec<_>>>();
        if !expected.error.is_empty() {
            ensure!(actual.is_err(), "{label}: Go chunks failed, Rust succeeded");
            continue;
        }
        let actual = actual.map_err(error)?;
        ensure!(
            actual.len() == expected.chunks.len(),
            "{label} {:?}: {} rust chunks, {} go chunks",
            expected.labels,
            actual.len(),
            expected.chunks.len()
        );
        for (i, (chunk, &id)) in actual.iter().zip(&expected.chunks).enumerate() {
            let want = &case.pool[id];
            ensure!(
                (chunk.min_time, chunk.max_time, chunk.chunk.encoding())
                    == (want.min, want.max, want.encoding)
                    && chunk.chunk.bytes() == support::unhex(&want.hex).as_slice(),
                "{label} {:?}: chunk {i} rust {}..={} enc {} go {}..={} enc {}",
                expected.labels,
                chunk.min_time,
                chunk.max_time,
                chunk.chunk.encoding(),
                want.min,
                want.max,
                want.encoding
            );
        }
    }
    ensure!(selected.next().is_none(), "{label}: extra chunk series");
    Ok(())
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    cases: usize,
    queries: usize,
    series: usize,
    samples: usize,
    ops: usize,
    chunk_series: usize,
    chunks: usize,
    labels: usize,
    searches: usize,
}

fn check(db: &Tsdb, case: &Case, ops: &[Vec<Op>]) -> Vec<String> {
    let trees: Vec<Value> = case
        .trees
        .iter()
        .map(|t| serde_json::from_str(t).unwrap())
        .collect();
    let querier = |tree: usize, range: [i64; 2]| {
        merged(db, trees[tree].as_array().unwrap(), &(range[0]..range[1]))
            .map_err(|e| format!("tree {} {range:?}: {e}", case.trees[tree]))
    };
    let mut failures = Vec::new();
    for q in &case.queries {
        let label = format!(
            "{} tree {} {:?} mode {}",
            case.id, case.trees[q.tree], q.range, q.mode
        );
        if let Err(message) =
            querier(q.tree, q.range).and_then(|m| check_query(case, ops, &m, q, &label))
        {
            failures.push(message);
        }
    }
    for l in &case.labels {
        let label = format!(
            "{} tree {} {:?} labels {:?} matchers {} limit {}",
            case.id, case.trees[l.tree], l.range, l.name, l.matchers, l.limit
        );
        let result = querier(l.tree, l.range).and_then(|m| {
            let matchers = if l.matchers == 0 {
                vec![]
            } else {
                vec![Matcher::equal("__name__", "only")]
            };
            let hints = LabelHints {
                limit: l.limit,
                limit_smallest: true,
            };
            let actual = match &l.name {
                None => m.label_names_with_hints(&matchers, hints),
                Some(name) => m.label_values_with_hints(name, &matchers, hints),
            };
            if !l.error.is_empty() {
                ensure!(actual.is_err(), "{label}: Go failed, Rust succeeded");
                return Ok(());
            }
            let actual = actual.map_err(|e| format!("{label}: {e}"))?;
            ensure!(
                actual == l.values,
                "{label}: rust {actual:?} go {:?}",
                l.values
            );
            Ok(())
        });
        if let Err(message) = result {
            failures.push(message);
        }
    }
    for s in &case.searches {
        let label = format!(
            "{} tree {} {:?} search {:?} {} order {} limit {}",
            case.id, case.trees[s.tree], s.range, s.name, s.filter, s.order, s.limit
        );
        let result = querier(s.tree, s.range).and_then(|m| {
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
                None => m.search_label_names(&[], hints),
                Some(name) => m.search_label_values(name, &[], hints),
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
                ensure!(actual.is_err(), "{label}: Go failed, Rust succeeded");
                return Ok(());
            }
            let actual = actual.map_err(|e| format!("{label}: {e}"))?;
            ensure!(
                actual == s.results,
                "{label}: rust {actual:?} go {:?}",
                s.results
            );
            Ok(())
        });
        if let Err(message) = result {
            failures.push(message);
        }
    }
    failures
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/merge-querier/cases.jsonl.zst")[..],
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
            for s in q.chunks.iter().flatten() {
                counts.chunk_series += 1;
                counts.chunks += s.chunks.len();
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
        let dir = Directory::new(&case.files)?;
        let options = ReplayOptions {
            chunk_range_ms: case.chunk_range,
            float_chunk_encoding: FloatChunkEncoding::Xor,
            store_histogram_start_timestamps: false,
            // The Go oracle sets EnableSharding = true.
            enable_head_sharding: true,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // SAFETY: Fixture files remain unchanged until this database drops.
            unsafe { Tsdb::open_mmap_with_options(&dir.0, options)? }
        } else {
            Tsdb::open_with_options(&dir.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            Tsdb::open_with_options(&dir.0, options)?
        };
        failures.extend(check(&db, &case, &ops));
        drop(db);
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
        let shown: Vec<_> = failures.iter().take(60).cloned().collect();
        panic!(
            "{} checks differ from Go (mapped={mapped}); first {}:\n{}",
            failures.len(),
            shown.len(),
            shown.join("\n")
        );
    }
    assert_eq!(
        counts,
        Counts {
            cases: 24,
            queries: 20_160,
            series: 69_864,
            samples: 481_730,
            ops: 2_909_544,
            chunk_series: 31_188,
            chunks: 98_386,
            labels: 51_840,
            searches: 103_680,
        }
    );
    Ok(())
}

#[test]
fn buffered_merge_querier_matches_go() -> Result<()> {
    compare(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_merge_querier_matches_go() -> Result<()> {
    compare(true)
}

fn first_case() -> Result<(Directory, Tsdb)> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/merge-querier/cases.jsonl.zst")[..],
    )
    .unwrap();
    let line = BufReader::new(decoder).lines().next().unwrap()?;
    let case: Case = serde_json::from_str(&line)?;
    let dir = Directory::new(&case.files)?;
    let db = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            chunk_range_ms: case.chunk_range,
            enable_head_sharding: true,
            ..Default::default()
        },
    )?;
    Ok((dir, db))
}

fn composed(db: &Tsdb, range: Range<i64>) -> Result<MergeQuerier<'_>> {
    let nested = MergeQuerier::new([
        db.head_reader().querier(range.clone())?.into(),
        db.store().blocks()[0].querier(range.clone())?.into(),
    ]);
    Ok(MergeQuerier::new([
        nested.into(),
        db.store().querier(range.clone())?.into(),
        db.querier(range)?.into(),
    ]))
}

#[test]
fn merged_handles_outlive_queriers_and_release_workspace() -> Result<()> {
    let (_dir, db) = first_case()?;
    let querier = composed(&db, 0..200)?.with_options(QueryOptions {
        max_memory_bytes: Some(1 << 20),
        ..Default::default()
    });
    let series: Vec<_> = querier.select(&[])?.collect::<Result<_>>()?;
    drop(querier);
    assert_eq!(series.len(), 7);
    // Every series repeatedly drains its samples and chunks within the budget.
    for _ in 0..3 {
        for s in &series {
            assert!(s.samples()?.count() > 0);
            assert!(s.chunks()?.count() > 0);
        }
    }
    let empty = MergeQuerier::new([]);
    assert!(empty.select(&[])?.next().is_none());
    assert!(empty.label_names(&[])?.is_empty());
    Ok(())
}

#[test]
fn merged_quotas_and_cancellation_use_the_merge_options() -> Result<()> {
    let (_dir, db) = first_case()?;
    let limited = composed(&db, 0..200)?.with_options(QueryOptions {
        max_series: Some(1),
        ..Default::default()
    });
    let mut selected = limited.select(&[])?;
    assert!(selected.next().unwrap().is_ok());
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(prometheus_tsdb::ErrorKind::LimitExceeded {
            resource: "series",
            ..
        }))
    ));
    assert!(selected.next().is_none());
    let sampled = composed(&db, 0..200)?.with_options(QueryOptions {
        max_samples: Some(3),
        ..Default::default()
    });
    let series = sampled.select(&[])?.next().unwrap()?;
    let samples: Vec<_> = series.samples()?.collect();
    assert_eq!(samples.iter().filter(|s| s.is_ok()).count(), 3);
    assert!(samples.last().unwrap().is_err());
    let token = CancellationToken::new();
    let cancelled = composed(&db, 0..200)?.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut selected = cancelled.select(&[])?;
    let series = selected.next().unwrap()?;
    let mut samples = series.samples()?;
    assert!(samples.next().unwrap().is_ok());
    token.cancel();
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(prometheus_tsdb::ErrorKind::Cancelled))
    ));
    assert!(samples.next().is_none());
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(prometheus_tsdb::ErrorKind::Cancelled))
    ));
    assert!(cancelled.label_names(&[]).is_err());
    Ok(())
}
