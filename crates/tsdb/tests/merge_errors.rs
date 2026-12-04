//! Go merges over positioned head sources and over failing sources.
//!
//! Expectations come from Go `OpenDBReadOnly`, `tsdb.Open` and caller-composed
//! `storage.NewMergeQuerier` trees. The seek group positions head sources
//! before reversed-interval gaps; the errors group corrupts block and persisted
//! head chunks and compares samples, seeks and chunks before each error, and
//! the class and order of every joined error.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, Error, FloatChunkEncoding, HeadReader, Matcher, MergeMember, MergeQuerier, ReadOnlyDb,
    ReplayOptions, Result, SelectHints, Tsdb, TsdbQuerier,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader},
    ops::Range,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

const DB_BLOCKS: [&str; 3] = [
    "01JA0000000000000000000001",
    "01JA0000000000000000000002",
    "01JA0000000000000000000003",
];
const EXTERNAL: [(&str, &str); 2] = [
    ("X", "01JB0000000000000000000001"),
    ("Y", "01JB0000000000000000000002"),
];

type Labels = Vec<[String; 2]>;

#[derive(Deserialize)]
struct File {
    path: String,
    hex: String,
    size: usize,
}
#[derive(Deserialize)]
struct Ops {
    results: Vec<Option<usize>>,
    error_step: i64,
    errors: Vec<String>,
}
#[derive(Deserialize)]
struct SampleSeries {
    labels: Labels,
    points: Vec<usize>,
    errors: Vec<String>,
    ops: Vec<Ops>,
}
#[derive(Deserialize)]
struct ChunkSeries {
    labels: Labels,
    chunks: Vec<usize>,
    errors: Vec<String>,
}
#[derive(Deserialize)]
struct Query {
    tree: usize,
    start: i64,
    end: i64,
    untrimmed: bool,
    #[serde(default)]
    error: String,
    series: Vec<SampleSeries>,
    #[serde(default)]
    chunks: Option<Vec<ChunkSeries>>,
}
#[derive(Deserialize)]
struct Policy {
    policy: String,
    #[serde(default)]
    error: String,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Pooled {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}
#[derive(Deserialize)]
struct Patch {
    kind: String,
}
#[derive(Deserialize)]
struct Case {
    id: String,
    patches: Vec<Patch>,
    group: String,
    files: Vec<File>,
    trees: Vec<String>,
    ops: Vec<Vec<String>>,
    points: Vec<Value>,
    pool: Vec<Pooled>,
    policies: Vec<Policy>,
}

#[derive(Clone, Copy)]
enum Op {
    Next,
    Seek(i64),
}

struct Directory(PathBuf);
impl Directory {
    fn new(files: &[File]) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-merge-errors-{}-{}",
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

/// Sample timestamps and value bits of an encoded chunk, for failure messages.
fn decoded(encoding: u8, bytes: Vec<u8>) -> Vec<String> {
    match prometheus_tsdb::EncodedChunk::from_bytes(encoding, bytes).and_then(|c| c.into_samples())
    {
        Ok(samples) => samples
            .map(|s| match s {
                Ok(s) => times(&[support::point(s)]).remove(0),
                Err(e) => format!("error {e}"),
            })
            .collect(),
        Err(e) => vec![format!("error {e}")],
    }
}

/// Go error classes, flattening Go's `errors.Join` and Rust's grouped errors.
fn classes(error: &Error, out: &mut Vec<String>) {
    match error.kind() {
        ErrorKind::ChunkSources(errors) => {
            assert!(errors.len() > 1);
            errors.iter().for_each(|e| classes(e, out));
        }
        ErrorKind::ChecksumMismatch => out.push("checksum".into()),
        ErrorKind::UnsupportedEncoding(_) => out.push("encoding".into()),
        ErrorKind::UnexpectedEof => out.push("eof".into()),
        other => out.push(format!("unexpected {other:?}")),
    }
}
fn classified(error: &Error) -> Vec<String> {
    let mut out = Vec::new();
    classes(error, &mut out);
    out
}

macro_rules! ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !$cond {
            return Err(format!($($arg)+));
        }
    };
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    checks: usize,
    queries: usize,
    series: usize,
    samples: usize,
    ops: usize,
    op_samples: usize,
    sample_errors: usize,
    op_errors: usize,
    chunk_series: usize,
    chunks: usize,
    chunk_errors: usize,
    joined_chunk_errors: usize,
    strict_samples: usize,
    strict_ops: usize,
}

/// Go's `populateWithDelSeriesIterator.Next` moves to the next chunk without
/// checking the finished chunk's error, so an inflated sample count in any but
/// the last selected chunk yields garbage samples and no error. Rust reports
/// the truncated chunk instead; the samples before it must be a Go prefix.
fn strict_eof(case: &Case, failure: &[String]) -> bool {
    failure == ["eof"] && case.patches.iter().any(|p| p.kind == "count")
}

fn times(points: &[Value]) -> Vec<String> {
    points
        .iter()
        .map(|p| {
            format!(
                "{}:{}",
                p["time"],
                p["bits"].as_str().or(p["sum"].as_str()).unwrap_or("")
            )
        })
        .collect()
}

/// Compare one Go query with a Rust querier exposing `select_with_hints`.
macro_rules! compare_query {
    ($case:expr, $ops:expr, $querier:expr, $q:expr, $label:expr, $counts:expr) => {{
        let (case, ops, q, label, counts): (&Case, &[Vec<Op>], &Query, &str, &mut Counts) =
            ($case, $ops, $q, $label, $counts);
        let error = |e: Error| format!("{label}: rust error {e}");
        let matchers = [Matcher::regex("__name__", ".+").unwrap()];
        let hints = SelectHints {
            disable_trimming: q.untrimmed,
            ..Default::default()
        };
        counts.queries += 1;
        let mut selected = $querier
            .select_with_hints(&matchers, hints.clone())
            .map_err(error)?;
        for expected in &q.series {
            counts.series += 1;
            let series = selected
                .next()
                .ok_or_else(|| format!("{label}: missing series {:?}", expected.labels))?
                .map_err(error)?;
            let name = &expected.labels;
            let actual_labels: Labels = series
                .labels()
                .iter()
                .map(|l| [l.name.to_owned(), l.value.to_owned()])
                .collect();
            ensure!(
                &actual_labels == name,
                "{label}: series labels rust {actual_labels:?} go {name:?}"
            );
            let points: Vec<_> = expected
                .points
                .iter()
                .map(|&i| case.points[i].clone())
                .collect();
            counts.samples += points.len();
            let mut samples = series.samples().map_err(error)?;
            let mut actual = Vec::new();
            let mut failure = Vec::new();
            for item in samples.by_ref() {
                match item {
                    Ok(sample) => actual.push(support::point(sample)),
                    Err(e) => {
                        failure = classified(&e);
                        break;
                    }
                }
            }
            let exact = actual == points && failure == expected.errors;
            ensure!(
                exact || (strict_eof(case, &failure) && points.starts_with(&actual)),
                "{label} {name:?}: samples rust {:?} errors {failure:?}, go {:?} errors {:?}",
                times(&actual),
                times(&points),
                expected.errors
            );
            ensure!(samples.next().is_none(), "{label} {name:?}: not fused");
            if !exact {
                counts.strict_samples += 1;
            } else if !failure.is_empty() {
                counts.sample_errors += 1;
            }
            for (sequence, expected) in ops.iter().zip(&expected.ops) {
                let mut samples = series.samples().map_err(error)?;
                let shown = || {
                    sequence
                        .iter()
                        .map(|op| match op {
                            Op::Next => "n".to_owned(),
                            Op::Seek(t) => format!("s{t}"),
                        })
                        .collect::<Vec<_>>()
                };
                for (step, op) in sequence.iter().enumerate() {
                    counts.ops += 1;
                    let actual = match op {
                        Op::Next => samples.next(),
                        Op::Seek(target) => samples.seek(*target),
                    };
                    if step as i64 == expected.error_step {
                        let failure = match actual {
                            Some(Err(e)) => classified(&e),
                            other => {
                                return Err(format!(
                                    "{label} {name:?}: ops {:?} step {step}: rust {:?}, go errors {:?}",
                                    shown(),
                                    other.map(|r| r.map(|s| s.timestamp)),
                                    expected.errors
                                ))
                            }
                        };
                        ensure!(
                            failure == expected.errors || strict_eof(case, &failure),
                            "{label} {name:?}: ops {:?} step {step}: rust errors {failure:?} go {:?}",
                            shown(),
                            expected.errors
                        );
                        ensure!(
                            samples.next().is_none() && samples.seek(i64::MAX).is_none(),
                            "{label} {name:?}: ops not fused"
                        );
                        counts.op_errors += 1;
                        break;
                    }
                    let actual = match actual.transpose() {
                        Ok(sample) => sample.map(support::point),
                        Err(e) if strict_eof(case, &classified(&e)) => {
                            counts.strict_ops += 1;
                            break;
                        }
                        Err(e) => {
                            return Err(format!(
                                "{label} {name:?}: ops {:?} step {step}: rust errors {:?}, go {:?}",
                                shown(),
                                classified(&e),
                                expected.results[step].map(|i| case.points[i]["time"].clone())
                            ))
                        }
                    };
                    let want = expected.results[step].map(|i| case.points[i].clone());
                    if want.is_some() {
                        counts.op_samples += 1;
                    }
                    ensure!(
                        actual == want,
                        "{label} {name:?}: ops {:?} step {step}: rust {:?} go {:?}",
                        shown(),
                        times(actual.as_slice()),
                        times(want.as_slice())
                    );
                }
            }
        }
        if let Some(extra) = selected.next() {
            return Err(format!("{label}: extra series {:?}", extra.is_ok()));
        }
        if let Some(expected_chunks) = &q.chunks {
            let mut selected = $querier
                .select_with_hints(&matchers, hints)
                .map_err(error)?;
            for expected in expected_chunks {
                counts.chunk_series += 1;
                let series = selected
                    .next()
                    .ok_or_else(|| format!("{label}: missing chunk series {:?}", expected.labels))?
                    .map_err(error)?;
                let mut chunks = series.chunks().map_err(error)?;
                let mut actual = Vec::new();
                let mut failure = Vec::new();
                for item in chunks.by_ref() {
                    match item {
                        Ok(c) => actual.push(c),
                        Err(e) => {
                            failure = classified(&e);
                            break;
                        }
                    }
                }
                let same = actual.len() == expected.chunks.len()
                    && actual.iter().zip(&expected.chunks).all(|(c, &id)| {
                        let want = &case.pool[id];
                        (c.min_time, c.max_time, c.chunk.encoding())
                            == (want.min, want.max, want.encoding)
                            && c.chunk.bytes() == support::unhex(&want.hex).as_slice()
                    });
                let bounds = |c: &[(u8, Vec<u8>)]| {
                    c.iter()
                        .map(|(e, b)| decoded(*e, b.clone()))
                        .collect::<Vec<_>>()
                };
                ensure!(
                    same && failure == expected.errors,
                    "{label} {:?}: chunks rust {:?} errors {failure:?}, go {:?} errors {:?}",
                    expected.labels,
                    bounds(
                        &actual
                            .iter()
                            .map(|c| (c.chunk.encoding(), c.chunk.bytes().to_vec()))
                            .collect::<Vec<_>>()
                    ),
                    bounds(
                        &expected
                            .chunks
                            .iter()
                            .map(|&i| (case.pool[i].encoding, support::unhex(&case.pool[i].hex)))
                            .collect::<Vec<_>>()
                    ),
                    expected.errors
                );
                ensure!(chunks.next().is_none(), "{label}: chunks not fused");
                counts.chunks += actual.len();
                if !failure.is_empty() {
                    counts.chunk_errors += 1;
                }
                if failure.len() > 1 {
                    counts.joined_chunk_errors += 1;
                }
            }
            ensure!(selected.next().is_none(), "{label}: extra chunk series");
        }
        Ok::<(), String>(())
    }};
}

/// The DB handle under one Go policy.
enum Handle {
    ReadOnly(Box<ReadOnlyDb>),
    Tsdb(Box<Tsdb>),
}

/// The DB querier: `ReadOnlyDb` needs a mutable borrow, `Tsdb` a shared one.
fn database<'a>(
    read_only: &'a mut Option<ReadOnlyDb>,
    tsdb: &'a Option<Tsdb>,
    range: Range<i64>,
) -> Result<TsdbQuerier<'a>> {
    match (read_only, tsdb) {
        (Some(db), _) => db.querier(range),
        (None, Some(db)) => db.querier(range),
        _ => unreachable!("one handle"),
    }
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn open_block(path: &Path, mapped: bool) -> Result<Block> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: Fixture files remain unchanged until the block drops.
        return unsafe { Block::open_mmap(path) };
    }
    let _ = mapped;
    Block::open(path)
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn open(policy: &str, path: &Path, mapped: bool) -> Result<Handle> {
    if policy == "read-only" {
        #[cfg(feature = "mmap")]
        if mapped {
            // SAFETY: Fixture files remain unchanged until the database drops.
            return unsafe { ReadOnlyDb::open_mmap(path) }.map(|db| Handle::ReadOnly(Box::new(db)));
        }
        return ReadOnlyDb::open(path).map(|db| Handle::ReadOnly(Box::new(db)));
    }
    let options = ReplayOptions {
        chunk_range_ms: if policy == "db" { 30 } else { 7_200_000 },
        float_chunk_encoding: FloatChunkEncoding::Xor,
        store_histogram_start_timestamps: false,
        ..Default::default()
    };
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: Fixture files remain unchanged until the database drops.
        return unsafe { Tsdb::open_mmap_with_options(path, options) }
            .map(|db| Handle::Tsdb(Box::new(db)));
    }
    let _ = mapped;
    Tsdb::open_with_options(path, options).map(|db| Handle::Tsdb(Box::new(db)))
}

/// Shared tree members: the head part, the DB's blocks and external blocks.
struct Parts<'a> {
    head: HeadReader<'a>,
    blocks: &'a [Block],
    external: &'a [Block],
}
impl<'a> Parts<'a> {
    /// Go DB.Querier composed from parts: the head first, then blocks.
    fn database(&self, range: &Range<i64>) -> Result<MergeQuerier<'a>> {
        let mut members: Vec<MergeMember<'a>> = vec![self.head.querier(range.clone())?.into()];
        for block in self.blocks {
            members.push(block.querier(range.clone())?.into());
        }
        Ok(MergeQuerier::new(members))
    }

    fn members(
        &self,
        node: &Value,
        d: &mut Option<MergeMember<'a>>,
        range: &Range<i64>,
    ) -> Result<MergeMember<'a>> {
        Ok(match node {
            Value::String(name) => match name.as_str() {
                "D" => d.take().expect("one D member"),
                "H" => self.head.querier(range.clone())?.into(),
                other => {
                    let index = EXTERNAL.iter().position(|(n, _)| *n == other).unwrap();
                    self.external[index].querier(range.clone())?.into()
                }
            },
            Value::Array(children) => self.merged(children, d, range)?.into(),
            _ => unreachable!("tree node"),
        })
    }

    fn merged(
        &self,
        children: &[Value],
        d: &mut Option<MergeMember<'a>>,
        range: &Range<i64>,
    ) -> Result<MergeQuerier<'a>> {
        let mut all = Vec::new();
        for child in children {
            all.push(self.members(child, d, range)?);
        }
        Ok(MergeQuerier::new(all))
    }
}

fn check_policy(
    case: &Case,
    ops: &[Vec<Op>],
    policy: &Policy,
    root: &Path,
    mapped: bool,
    counts: &mut Counts,
    failures: &mut Vec<String>,
) -> std::result::Result<(), String> {
    let label = |s: &str| format!("{} {} mapped={mapped}: {s}", case.id, policy.policy);
    let db_path = root.join("db");
    let opened = open(&policy.policy, &db_path, mapped);
    if !policy.error.is_empty() {
        ensure!(
            opened.is_err(),
            "{}",
            label("Go open failed, Rust succeeded")
        );
        return Ok(());
    }
    let (mut read_only, tsdb) = match opened.map_err(|e| label(&format!("open: {e}")))? {
        Handle::ReadOnly(db) => (Some(*db), None),
        Handle::Tsdb(db) => (None, Some(*db)),
    };
    // A second read-only handle supplies the head part without borrowing the first.
    let mut head_handle = match policy.policy.as_str() {
        "read-only" => {
            Some(open(&policy.policy, &db_path, mapped).map_err(|e| label(&e.to_string()))?)
        }
        _ => None,
    };
    let blocks = DB_BLOCKS
        .iter()
        .map(|u| db_path.join(u))
        .filter(|p| p.exists())
        .map(|p| open_block(&p, mapped))
        .collect::<Result<Vec<_>>>()
        .map_err(|e| label(&e.to_string()))?;
    let external = EXTERNAL
        .iter()
        .map(|(n, u)| root.join("ext").join(n).join(u))
        .filter(|p| p.exists())
        .map(|p| open_block(&p, mapped))
        .collect::<Result<Vec<_>>>()
        .map_err(|e| label(&e.to_string()))?;
    let head = match (&mut head_handle, &tsdb) {
        (Some(Handle::ReadOnly(db)), _) => db.head_reader(),
        (None, Some(db)) => Ok(db.head_reader()),
        _ => unreachable!(),
    }
    .map_err(|e| label(&format!("head: {e}")))?;
    let parts = Parts {
        head,
        blocks: &blocks,
        external: &external,
    };
    let trees: Vec<Value> = case
        .trees
        .iter()
        .map(|t| serde_json::from_str(t).unwrap())
        .collect();
    for q in &policy.queries {
        ensure!(q.error.is_empty(), "{}", label("Go query failed"));
        for composed in [false, true] {
            counts.checks += 1;
            let text = label(&format!(
                "tree {} composed={composed} {}..{} untrimmed={}",
                case.trees[q.tree], q.start, q.end, q.untrimmed
            ));
            let tree = &trees[q.tree];
            let checked = check_one(
                case,
                ops,
                q,
                tree,
                composed,
                &parts,
                (&mut read_only, &tsdb),
                &text,
                counts,
            );
            if let Err(message) = checked {
                failures.push(message);
            }
        }
    }
    Ok(())
}

/// Compare one query with the DB querier, or with it composed from parts.
#[allow(clippy::too_many_arguments)]
fn check_one(
    case: &Case,
    ops: &[Vec<Op>],
    q: &Query,
    tree: &Value,
    composed: bool,
    parts: &Parts<'_>,
    (read_only, tsdb): (&mut Option<ReadOnlyDb>, &Option<Tsdb>),
    text: &str,
    counts: &mut Counts,
) -> std::result::Result<(), String> {
    let range = q.start..q.end;
    let rust = |e: Error| format!("{text}: {e}");
    if tree == "D" {
        if composed {
            let querier = parts.database(&range).map_err(rust)?;
            compare_query!(case, ops, querier, q, text, counts)?;
        } else {
            let querier = database(read_only, tsdb, range.clone()).map_err(rust)?;
            compare_query!(case, ops, querier, q, text, counts)?;
        }
        return Ok(());
    }
    let mut d = Some(if composed {
        parts.database(&range).map_err(rust)?.into()
    } else {
        database(read_only, tsdb, range.clone())
            .map_err(rust)?
            .into()
    });
    let children = tree.as_array().expect("tree array");
    let querier = parts.merged(children, &mut d, &range).map_err(rust)?;
    compare_query!(case, ops, querier, q, text, counts)
}

fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/merge-errors/cases.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = Counts::default();
    let mut groups = [0usize; 2];
    let mut failures = Vec::new();
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        groups[usize::from(case.group == "errors")] += 1;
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
        for policy in &case.policies {
            let checked = check_policy(
                &case,
                &ops,
                policy,
                &dir.0,
                mapped,
                &mut counts,
                &mut failures,
            );
            if let Err(message) = checked {
                failures.push(message);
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
        let shown: Vec<_> = failures.iter().take(60).cloned().collect();
        // Group and policy of each failure, e.g. "seek db".
        let mut breakdown = std::collections::BTreeMap::<String, usize>::new();
        for failure in &failures {
            let mut words = failure.split(' ');
            let group = words.next().unwrap_or("").split('/').next().unwrap_or("");
            let policy = words.next().unwrap_or("");
            *breakdown.entry(format!("{group} {policy}")).or_default() += 1;
        }
        panic!(
            "{} checks differ from Go ({breakdown:?}, mapped={mapped}); first {}:\n{}",
            failures.len(),
            shown.len(),
            shown.join("\n")
        );
    }
    assert_eq!(groups, [39, 52]);
    // Both Rust variants of every Go query; strict results are Rust prefixes.
    assert_eq!(
        counts,
        Counts {
            checks: 24_024,
            queries: 24_024,
            series: 72_072,
            samples: 1_955_292,
            ops: 8_631_224,
            op_samples: 7_767_772,
            sample_errors: 1_032,
            op_errors: 9_008,
            chunk_series: 7_488,
            chunks: 42_576,
            chunk_errors: 1_128,
            joined_chunk_errors: 240,
            strict_samples: 296,
            strict_ops: 1_936,
        }
    );
    Ok(())
}

#[test]
fn buffered_merge_errors_match_go() -> Result<()> {
    compare(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_merge_errors_match_go() -> Result<()> {
    compare(true)
}
