//! Metadata-only label discovery compared with official Prometheus queriers.
#[path = "support/zst.rs"]
mod zst;

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, LabelHints, Matcher, QueryOptions, Result, Store, Tsdb};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize)]
struct Predicate {
    kind: String,
    name: String,
    value: String,
}
#[derive(Debug, Deserialize)]
struct Case {
    source: String,
    start: i64,
    end: i64,
    limit: usize,
    matchers: Vec<Predicate>,
    names: Vec<String>,
    values: BTreeMap<String, Vec<String>>,
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(name)
}

struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-discovery-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fn copy(source: &Path, target: &Path) {
            fs::create_dir(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                let target = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target);
                } else {
                    fs::copy(entry.path(), target).unwrap();
                }
            }
        }
        copy(source, &path);
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

macro_rules! check {
    ($reader:expr, $cases:expr) => {{
        for case in $cases {
            let query = $reader
                .querier(case.start..case.end)?
                .with_options(QueryOptions {
                    max_series: Some(0),
                    max_samples: Some(0),
                    max_chunk_bytes: Some(0),
                    ..Default::default()
                });
            let matchers = case
                .matchers
                .iter()
                .map(|p| match p.kind.as_str() {
                    "=" => Ok(Matcher::equal(&p.name, &p.value)),
                    "!=" => Ok(Matcher::not_equal(&p.name, &p.value)),
                    "=~" => Matcher::regex(&p.name, &p.value),
                    "!~" => Matcher::not_regex(&p.name, &p.value),
                    other => panic!("unknown matcher {other}"),
                })
                .collect::<Result<Vec<_>>>()?;
            let hints = LabelHints {
                limit: case.limit,
                ..Default::default()
            };
            assert_eq!(
                query.label_names_with_hints(&matchers, hints)?,
                case.names,
                "{case:?}"
            );
            for (name, expected) in &case.values {
                assert_eq!(
                    query.label_values_with_hints(name, &matchers, hints)?,
                    *expected,
                    "{case:?}, label {name}"
                );
            }
        }
    }};
}

#[test]
fn discovery_matches_go_without_sample_reads() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/discovery.json.zst"
    )))?;
    let sources = cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for source in sources {
        let cases = cases.iter().filter(|c| c.source == source);
        if source == "block/query" {
            let block = Block::open(fixture("query"))?;
            check!(block, cases);
        } else if source == "store/query" {
            let store = Store::from_blocks(vec![Block::open(fixture("query"))?])?;
            check!(store, cases);
        } else {
            let dir = Directory::copy(&fixture(source));
            let db = Tsdb::open(&dir.0)?;
            check!(db, cases);
        }
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_discovery_matches_go() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/discovery.json.zst"
    )))?;
    let sources = cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for source in sources {
        let cases = cases.iter().filter(|c| c.source == source);
        // Fixtures and private copies remain immutable for each mapping lifetime.
        if source == "block/query" {
            let block = unsafe { Block::open_mmap(fixture("query"))? };
            check!(block, cases);
        } else if source == "store/query" {
            let store = Store::from_blocks(vec![unsafe { Block::open_mmap(fixture("query"))? }])?;
            check!(store, cases);
        } else {
            let dir = Directory::copy(&fixture(source));
            let db = unsafe { Tsdb::open_mmap(&dir.0)? };
            check!(db, cases);
        }
    }
    Ok(())
}

#[test]
fn bounded_discovery_skips_chunks_and_reuses_memory_after_errors() -> Result<()> {
    let dir = Directory::copy(&fixture("query"));
    // Keep only the 8-byte segment header so opening succeeds while any chunk
    // payload read fails with UnexpectedEof.
    let segment = dir.0.join("chunks/000001");
    let mut bytes = fs::read(&segment)?;
    bytes.truncate(8);
    fs::write(&segment, bytes)?;
    let block = Block::open(&dir.0)?;
    let budget = size_of::<&str>();
    let query = block.querier(10..11)?.with_options(QueryOptions {
        max_memory_bytes: Some(budget),
        ..Default::default()
    });
    assert_eq!(
        query.label_values_with_hints(
            "id",
            &[],
            LabelHints {
                limit: 1,
                ..Default::default()
            }
        )?,
        ["deleted"]
    );
    assert!(matches!(
        (query.label_values("id", &[]))
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "memory bytes",
            ..
        })
    ));
    assert_eq!(
        query.label_names_with_hints(
            &[],
            LabelHints {
                limit: 1,
                ..Default::default()
            }
        )?,
        ["__name__"]
    );
    let query = block.querier(10..11)?;
    assert_eq!(
        query.label_values("opt", &[Matcher::equal("id", "deleted")])?,
        ["gone"]
    );
    let selected = query
        .select(&[Matcher::equal("id", "value")])?
        .next()
        .unwrap()?;
    assert!(query.samples(selected.reference)?.next().unwrap().is_err());
    Ok(())
}

#[test]
fn cross_label_values_need_no_buffer_of_matched_values() -> Result<()> {
    // Values are collected in order, so a limited lookup keeps only the
    // matched references; it used to buffer every matched value as well.
    let dir = Directory::copy(&fixture("query"));
    let block = Block::open(&dir.0)?;
    let query = block.querier(0..100)?.with_options(QueryOptions {
        max_memory_bytes: Some(size_of::<prometheus_tsdb::SeriesRef>() + size_of::<&str>()),
        ..Default::default()
    });
    assert_eq!(
        query.label_values_with_hints(
            "id",
            &[Matcher::equal("opt", "gone")],
            LabelHints {
                limit: 1,
                ..Default::default()
            }
        )?,
        ["deleted"]
    );
    Ok(())
}

#[test]
fn empty_label_name_values_follow_go_all_postings_key() -> prometheus_tsdb::Result<()> {
    // Go v2 IndexReader.LabelValues(""), SortedLabelValues("") and block
    // Querier.LabelValues("") return [""], also with {__name__=~".+"}
    // (probe at bd517f6636ce1b6263dada9dfecb3fe92c84d96f, 2026-11-16).
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
    let block = prometheus_tsdb::Block::open(&dir)?;
    assert_eq!(block.index().label_values(""), [""]);
    let querier = block.querier(i64::MIN..i64::MAX)?;
    assert_eq!(querier.label_values("", &[])?, [""]);
    let any = prometheus_tsdb::Matcher::regex("__name__", ".+")?;
    assert_eq!(querier.label_values("", &[any])?, [""]);
    let none = prometheus_tsdb::Matcher::equal("__name__", "missing");
    assert!(querier.label_values("", &[none])?.is_empty());
    let not_empty = prometheus_tsdb::Matcher::not_equal("", "");
    assert!(querier.label_values("", &[not_empty])?.is_empty());
    Ok(())
}
