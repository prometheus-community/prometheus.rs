//! Direct Go postings and query matcher conformance.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::{Block, Matcher, Result, Store, Tsdb};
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
struct Point {
    timestamp: i64,
    bits: String,
}
#[derive(Debug, Deserialize)]
struct Series {
    labels: BTreeMap<String, String>,
    samples: Vec<Point>,
}
#[derive(Debug, Deserialize)]
struct Case {
    source: String,
    start: i64,
    end: i64,
    matchers: Vec<Predicate>,
    series: Vec<Series>,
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
            "tsdb-matcher-{}-{}",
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
    ($reader:expr,$cases:expr) => {{
        for case in $cases {
            let matchers = case
                .matchers
                .iter()
                .map(|p| match p.kind.as_str() {
                    "=" => Ok(Matcher::equal(&p.name, &p.value)),
                    "!=" => Ok(Matcher::not_equal(&p.name, &p.value)),
                    "=~" => Matcher::regex(&p.name, &p.value),
                    "!~" => Matcher::not_regex(&p.name, &p.value),
                    _ => panic!("unknown matcher"),
                })
                .collect::<Result<Vec<_>>>()?;
            let query = $reader.querier(case.start..case.end)?;
            let selected = query.select(&matchers)?.collect::<Result<Vec<_>>>()?;
            assert_eq!(selected.len(), case.series.len(), "{case:?}");
            for (actual, expected) in selected.iter().zip(&case.series) {
                let labels: BTreeMap<_, _> = actual
                    .labels()
                    .iter()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect();
                assert_eq!(labels, expected.labels, "{case:?}");
                let samples = actual.samples()?.collect::<Result<Vec<_>>>()?;
                assert_eq!(samples.len(), expected.samples.len(), "{case:?}");
                for (actual, expected) in samples.iter().zip(&expected.samples) {
                    assert_eq!(actual.timestamp, expected.timestamp, "{case:?}");
                    assert_eq!(
                        format!("{:016x}", actual.value.as_float().unwrap().to_bits()),
                        expected.bits,
                        "{case:?}"
                    );
                }
            }
        }
    }};
}
#[test]
fn store_and_head_match_go_select() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/matchers.json.zst"
    )))?;
    let store = Store::from_blocks(vec![Block::open(fixture("query"))?])?;
    check!(store, cases.iter().filter(|c| c.source == "store/query"));
    let dir = Directory::copy(&fixture("tsdb/discovery"));
    let db = Tsdb::open(&dir.0)?;
    check!(db, cases.iter().filter(|c| c.source == "tsdb/discovery"));
    Ok(())
}

#[test]
fn head_chunk_querier_matches_go_select() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/matchers.json.zst"
    )))?;
    let dir = Directory::copy(&fixture("tsdb/discovery"));
    let db = Tsdb::open(&dir.0)?;
    assert!(db.store().blocks().is_empty());
    let mut checked = 0usize;
    for case in cases.iter().filter(|c| c.source == "tsdb/discovery") {
        let matchers = case
            .matchers
            .iter()
            .map(|p| match p.kind.as_str() {
                "=" => Ok(Matcher::equal(&p.name, &p.value)),
                "!=" => Ok(Matcher::not_equal(&p.name, &p.value)),
                "=~" => Matcher::regex(&p.name, &p.value),
                "!~" => Matcher::not_regex(&p.name, &p.value),
                _ => panic!("unknown matcher"),
            })
            .collect::<Result<Vec<_>>>()?;
        let chunk_query = db.head_reader().chunk_querier(case.start..case.end)?;
        let selected = chunk_query.select(&matchers)?.collect::<Result<Vec<_>>>()?;
        assert_eq!(selected.len(), case.series.len(), "{case:?}");
        for (actual, expected) in selected.iter().zip(&case.series) {
            let labels: BTreeMap<_, _> = actual
                .labels()
                .map(|l| (l.name.to_owned(), l.value.to_owned()))
                .collect();
            assert_eq!(labels, expected.labels, "{case:?}");
            let mut samples = Vec::new();
            for chunk in actual.chunks()? {
                for sample in chunk?.chunk.samples()? {
                    samples.push(sample?);
                }
            }
            assert_eq!(samples.len(), expected.samples.len(), "{case:?}");
            for (actual, expected) in samples.iter().zip(&expected.samples) {
                assert_eq!(actual.timestamp, expected.timestamp, "{case:?}");
                assert_eq!(
                    format!("{:016x}", actual.value.as_float().unwrap().to_bits()),
                    expected.bits,
                    "{case:?}"
                );
            }
        }
        checked += 1;
    }
    assert_eq!(checked, 1351);
    Ok(())
}
#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_store_and_head_match_go_select() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/matchers.json.zst"
    )))?;
    // Fixtures and private copies remain immutable while mapped.
    let store = Store::from_blocks(vec![unsafe { Block::open_mmap(fixture("query"))? }])?;
    check!(store, cases.iter().filter(|c| c.source == "store/query"));
    let dir = Directory::copy(&fixture("tsdb/discovery"));
    let db = unsafe { Tsdb::open_mmap(&dir.0)? };
    check!(db, cases.iter().filter(|c| c.source == "tsdb/discovery"));
    Ok(())
}
