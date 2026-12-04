//! Metadata search with failing sources compared with official Prometheus queriers.

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, CancellationToken, Error, Matcher, MergeMember, MergeQuerier, QueryOptions, ReadOnlyDb,
    Result, SearchHints, SearchOrder, SearchResults, Store, Tsdb,
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize)]
struct Patch {
    block: String,
    offset: usize,
    bytes: String,
}
#[derive(Debug, Deserialize)]
struct Predicate {
    kind: String,
    name: String,
    value: String,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Ranked {
    value: String,
    score: f64,
}
#[derive(Debug, Deserialize)]
struct Outcome {
    results: Vec<Ranked>,
    errors: Vec<String>,
    // Raw Go text is documentation only; error classes are compared.
    #[allow(dead_code)]
    go_errors: Vec<String>,
    // Deliberate difference: Rust reports postings errors that Go's
    // LabelNamesFor ignores after `.+` matcher postings fail lazily.
    strict_errors: Option<Vec<String>>,
}
#[derive(Debug, Deserialize)]
struct Case {
    probe: Option<String>,
    dir: String,
    corruption: String,
    start: i64,
    end: i64,
    limit: usize,
    order: u8,
    filter: String,
    matchers: Vec<Predicate>,
    names: Outcome,
    values: BTreeMap<String, Outcome>,
}

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../testdata/tsdb/search-errors"
);

fn cases() -> Result<Vec<Case>> {
    let data = &include_bytes!("../../../testdata/tsdb/search-errors/cases.jsonl.zst")[..];
    let decoder = ruzstd::decoding::StreamingDecoder::new(data).unwrap();
    let mut cases = Vec::new();
    for line in BufReader::new(decoder).lines() {
        cases.push(serde_json::from_str(&line?)?);
    }
    Ok(cases)
}

struct Directory(PathBuf);
impl Directory {
    fn new(case: &Case, patches: &BTreeMap<String, Vec<Patch>>) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-search-errors-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fn copy(source: &Path, target: &Path, wal: bool) {
            fs::create_dir(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                if !wal && entry.file_name() == "wal" {
                    continue;
                }
                let target = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target, true);
                } else {
                    fs::copy(entry.path(), target).unwrap();
                }
            }
        }
        copy(&Path::new(ROOT).join("input"), &path, case.dir == "head");
        if case.dir == "blocks" {
            // Go's DB.Open, which runs first, leaves an empty WAL directory.
            fs::create_dir(path.join("wal")).unwrap();
        }
        for patch in &patches[&case.corruption] {
            let index = path.join(&patch.block).join("index");
            let mut data = fs::read(&index).unwrap();
            for (i, byte) in patch.bytes.as_bytes().chunks(2).enumerate() {
                let byte = std::str::from_utf8(byte).unwrap();
                data[patch.offset + i] = u8::from_str_radix(byte, 16).unwrap();
            }
            fs::write(&index, data).unwrap();
        }
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn classes(error: &Error, out: &mut Vec<String>) {
    match error.kind() {
        ErrorKind::SearchSources(errors) => {
            assert!(errors.len() > 1);
            for error in errors {
                // Joined errors are flat, also through nested merges.
                assert!(!matches!(error.kind(), ErrorKind::SearchSources(_)));
                classes(error, out);
            }
        }
        ErrorKind::ChecksumMismatch => out.push("checksum".into()),
        ErrorKind::InvalidData("symbol reference out of bounds") => out.push("symbol".into()),
        ErrorKind::Cancelled => out.push("cancelled".into()),
        other => panic!("unexpected error {other:?}"),
    }
}

// Drain results; `cancel` runs after the first result, as in the Go probe.
fn drain(mut results: SearchResults<'_>, cancel: Option<&CancellationToken>) -> Outcome {
    let (low, high) = results.size_hint();
    let mut out = Outcome {
        results: Vec::new(),
        errors: Vec::new(),
        go_errors: Vec::new(),
        strict_errors: None,
    };
    let mut items = 0;
    for item in results.by_ref() {
        items += 1;
        assert!(out.errors.is_empty(), "error must be the last item");
        match item {
            Ok(r) => out.results.push(Ranked {
                value: r.value.to_owned(),
                score: r.score,
            }),
            Err(error) => classes(&error, &mut out.errors),
        }
        if let Some(token) = cancel {
            token.cancel();
        }
    }
    assert!(results.next().is_none());
    assert_eq!((low, high), (items, Some(items)));
    out
}

fn compare(actual: &Outcome, expected: &Outcome, context: &str) {
    assert_eq!(actual.results, expected.results, "{context}");
    let errors = expected.strict_errors.as_ref().unwrap_or(&expected.errors);
    assert_eq!(&actual.errors, errors, "{context}");
}

macro_rules! check {
    ($cases:expr, $mode:expr, |$range:ident, $options:ident| $querier:expr) => {{
        let mut count = 0;
        for case in $cases {
            let matchers = case
                .matchers
                .iter()
                .map(|p| match p.kind.as_str() {
                    "=" => Ok(Matcher::equal(&p.name, &p.value)),
                    "!=" => Ok(Matcher::not_equal(&p.name, &p.value)),
                    "=~" => Matcher::regex(&p.name, &p.value),
                    other => panic!("unknown matcher {other}"),
                })
                .collect::<Result<Vec<_>>>()?;
            let filter = |value: &str| -> Option<f64> {
                if case.filter == "weighted" {
                    let sum = value.bytes().fold(0u32, |sum, b| (sum + u32::from(b)) % 17);
                    (value.len() % 3 != 2).then_some(f64::from(sum) / 16.0)
                } else {
                    Some(1.0)
                }
            };
            let hints = SearchHints {
                filter: (case.filter != "all").then_some(&filter as _),
                limit: case.limit,
                order: match case.order {
                    0 => SearchOrder::ValueAsc,
                    1 => SearchOrder::ValueDesc,
                    2 => SearchOrder::ScoreDesc,
                    _ => panic!("bad order"),
                },
            };
            let calls = std::iter::once((None, &case.names))
                .chain(case.values.iter().map(|(n, o)| (Some(n.as_str()), o)));
            for (name, expected) in calls {
                let token = CancellationToken::new();
                let $range = case.start..case.end;
                let $options = QueryOptions {
                    cancellation: token.clone(),
                    max_series: Some(0),
                    max_samples: Some(0),
                    max_chunk_bytes: Some(0),
                    ..Default::default()
                };
                let querier = $querier;
                let probe = case.probe.as_deref();
                if probe == Some("cancel-before") {
                    token.cancel();
                }
                let results = match name {
                    None => querier.search_label_names(&matchers, hints),
                    Some(name) => querier.search_label_values(name, &matchers, hints),
                };
                let context = format!("{} {case:?} label {name:?}", $mode);
                if probe == Some("cancel-before") {
                    // Deliberate difference: Go defers one cancellation per source
                    // that checks its context and yields the head's values.
                    assert!(
                        matches!(
                            results.as_ref().map_err(|e| e.kind()),
                            Err(ErrorKind::Cancelled)
                        ),
                        "{context}"
                    );
                    assert!(expected.errors.iter().all(|e| e == "cancelled"));
                } else {
                    let cancel = (probe == Some("cancel-after-first")).then_some(&token);
                    compare(&drain(results?, cancel), expected, &context);
                }
                count += 1;
            }
        }
        count
    }};
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let cases = cases()?;
    assert_eq!(cases.len(), 7568);
    assert_eq!(cases.iter().filter(|c| c.probe.is_some()).count(), 8);
    let patches: BTreeMap<String, Vec<Patch>> = serde_json::from_str(&fs::read_to_string(
        Path::new(ROOT).join("corruptions.json"),
    )?)?;
    assert_eq!(patches.len(), 14);
    let mut groups = BTreeMap::<_, Vec<&Case>>::new();
    for case in &cases {
        groups
            .entry((case.corruption.as_str(), case.dir.as_str()))
            .or_default()
            .push(case);
    }
    let mut calls = [0usize; 4];
    for group in groups.values() {
        let dir = Directory::new(group[0], &patches);
        // SAFETY: Private input copies remain immutable while mapped.
        let open = |path: &Path| -> Result<Tsdb> {
            #[cfg(feature = "mmap")]
            if mapped {
                return unsafe { Tsdb::open_mmap(path) };
            }
            let _ = mapped;
            Tsdb::open(path)
        };
        let db = open(&dir.0)?;
        calls[0] += check!(group.iter(), "tsdb", |range, options| db
            .querier(range)?
            .with_options(options));
        drop(db);
        #[cfg(feature = "mmap")]
        let read_only = if mapped {
            unsafe { ReadOnlyDb::open_mmap(&dir.0)? }
        } else {
            ReadOnlyDb::open(&dir.0)?
        };
        #[cfg(not(feature = "mmap"))]
        let read_only = ReadOnlyDb::open(&dir.0)?;
        calls[1] += check!(group.iter(), "read-only", |range, options| read_only
            .querier(range)?
            .with_options(options));
        if group[0].dir != "blocks" {
            continue;
        }
        #[cfg(feature = "mmap")]
        let store = if mapped {
            unsafe { Store::open_mmap(&dir.0)? }
        } else {
            Store::open(&dir.0)?
        };
        #[cfg(not(feature = "mmap"))]
        let store = Store::open(&dir.0)?;
        let plain = group.iter().filter(|c| c.probe.is_none());
        calls[2] += check!(plain, "store", |range, options| store
            .querier(range)?
            .with_options(options));
        // The only block in [0, 100) is a direct single-source querier.
        let path = dir.0.join("00000000000000000000000002");
        #[cfg(feature = "mmap")]
        let block = if mapped {
            unsafe { Block::open_mmap(&path)? }
        } else {
            Block::open(&path)?
        };
        #[cfg(not(feature = "mmap"))]
        let block = Block::open(&path)?;
        let single = group
            .iter()
            .filter(|c| c.probe.is_none() && c.start == 0 && c.end == 100);
        calls[3] += check!(single, "block", |range, options| block
            .querier(range)?
            .with_options(options));
    }
    assert_eq!(calls, [37840, 37840, 18900, 6300]);
    Ok(())
}

fn members<'a>(blocks: &'a [Block], range: &std::ops::Range<i64>) -> Result<Vec<MergeMember<'a>>> {
    blocks
        .iter()
        .map(|block| block.querier(range.clone()).map(MergeMember::from))
        .collect()
}

fn flat(
    blocks: &[Block],
    range: std::ops::Range<i64>,
    options: QueryOptions,
) -> Result<MergeQuerier<'_>> {
    let merge = MergeQuerier::new(members(blocks, &range)?);
    Ok(merge.with_options(options))
}

fn nested(
    blocks: &[Block],
    range: std::ops::Range<i64>,
    options: QueryOptions,
) -> Result<MergeQuerier<'_>> {
    let inner = MergeQuerier::new(members(&blocks[..2], &range)?);
    let last = MergeMember::from(blocks[2].querier(range)?);
    let merge = MergeQuerier::new([MergeMember::from(inner), last]);
    Ok(merge.with_options(options))
}

// Go's merged search keeps draining healthy inputs and joins the errors at the
// end (storage/generic.go:571-640). A caller-composed merge of the blocks, in
// Go's MinTime order, must match the full-range blocks-only oracle, flat and
// nested.
#[test]
fn merge_querier_search_keeps_healthy_members() -> Result<()> {
    let cases = cases()?;
    let patches: BTreeMap<String, Vec<Patch>> = serde_json::from_str(&fs::read_to_string(
        Path::new(ROOT).join("corruptions.json"),
    )?)?;
    let mut groups = BTreeMap::<_, Vec<&Case>>::new();
    for case in &cases {
        let full = case.start == i64::MIN && case.end == i64::MAX;
        if case.probe.is_none() && case.dir == "blocks" && full {
            groups
                .entry(case.corruption.as_str())
                .or_default()
                .push(case);
        }
    }
    assert_eq!(groups.len(), 14);
    let mut calls = [0usize; 2];
    for group in groups.values() {
        let dir = Directory::new(group[0], &patches);
        // Go's source order: blocks by MinTime.
        let blocks = ["02", "03", "01"]
            .iter()
            .map(|id| Block::open(dir.0.join(format!("000000000000000000000000{id}"))))
            .collect::<Result<Vec<_>>>()?;
        calls[0] += check!(group.iter(), "merge", |range, opts| flat(
            &blocks, range, opts
        )?);
        calls[1] += check!(group.iter(), "nested", |range, opts| nested(
            &blocks, range, opts
        )?);
    }
    assert_eq!(calls, [6300, 6300]);
    Ok(())
}

#[test]
fn search_errors_match_go() -> Result<()> {
    run(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_search_errors_match_go() -> Result<()> {
    run(true)
}

#[test]
fn oracle_covers_partial_results_limits_and_joined_errors() -> Result<()> {
    let cases = cases()?;
    let outcomes = || {
        cases
            .iter()
            .flat_map(|c| std::iter::once(&c.names).chain(c.values.values()))
    };
    let partial = outcomes()
        .filter(|o| !o.results.is_empty() && !o.errors.is_empty())
        .count();
    let joined = outcomes()
        .filter(|o| o.errors.len() > 1 && o.errors.iter().any(|e| e != "cancelled"))
        .count();
    let limited = cases
        .iter()
        .filter(|c| c.limit > 0 && c.names.results.len() == c.limit && !c.names.errors.is_empty())
        .count();
    assert!(partial > 0 && joined > 0 && limited > 0);
    // Error order follows source (block MinTime) order, not corruption kind.
    for (first, second) in [
        ("series-then-symbol", ["checksum", "symbol"]),
        ("symbol-then-series", ["symbol", "checksum"]),
    ] {
        assert!(
            cases
                .iter()
                .any(|c| c.corruption == first && c.names.errors == second)
        );
    }
    Ok(())
}
