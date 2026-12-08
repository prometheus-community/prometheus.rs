//! Scored metadata search compared with official Prometheus queriers.
#[path = "support/zst.rs"]
mod zst;

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, Matcher, QueryOptions, Result, SearchHints, SearchOrder, SearchResult, Store, Tsdb,
};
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
#[derive(Debug, Deserialize, PartialEq)]
struct Ranked {
    value: String,
    score: f64,
}
#[derive(Debug, Deserialize)]
struct Case {
    source: String,
    start: i64,
    end: i64,
    limit: usize,
    matchers: Vec<Predicate>,
    order: u8,
    filter: String,
    names: Vec<Ranked>,
    values: BTreeMap<String, Vec<Ranked>>,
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
            "tsdb-search-{}-{}",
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
            let filter = |value: &str| -> Option<f64> {
                match case.filter.as_str() {
                    "reject" => None,
                    "prefix" => (value.starts_with('s') || value.is_empty()).then_some(0.5),
                    "weighted" => {
                        let sum = value.bytes().fold(0u32, |sum, b| (sum + u32::from(b)) % 17);
                        (value.len() % 3 != 2).then_some(f64::from(sum) / 16.0)
                    }
                    _ => Some(1.0),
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
            let collect = |results: prometheus_tsdb::SearchResults<'_>| -> Result<Vec<Ranked>> {
                results
                    .map(|r| {
                        r.map(|r| Ranked {
                            value: r.value.to_owned(),
                            score: r.score,
                        })
                    })
                    .collect()
            };
            assert_eq!(
                collect(query.search_label_names(&matchers, hints)?)?,
                case.names,
                "{case:?}"
            );
            for (name, expected) in &case.values {
                assert_eq!(
                    collect(query.search_label_values(name, &matchers, hints)?)?,
                    *expected,
                    "{case:?}, label {name}"
                );
            }
        }
    }};
}

#[test]
fn search_matches_go_without_sample_reads() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/search.json.zst"
    )))?;
    assert_eq!(cases.len(), 4032);
    let sources = cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for source in sources {
        let cases = cases.iter().filter(|c| c.source == source);
        if let Some(block) = source.strip_prefix("block/") {
            let path = if block == "query" {
                "query".to_owned()
            } else {
                format!("index-versions/{block}")
            };
            let block = Block::open(fixture(&path))?;
            check!(block, cases);
        } else if source == "store/merge" {
            let store = Store::open(fixture("store-merge"))?;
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
fn mapped_search_matches_go() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/search.json.zst"
    )))?;
    assert_eq!(cases.len(), 4032);
    let sources = cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for source in sources {
        let cases = cases.iter().filter(|c| c.source == source);
        // Fixtures and private copies remain immutable for each mapping lifetime.
        if let Some(block) = source.strip_prefix("block/") {
            let path = if block == "query" {
                "query".to_owned()
            } else {
                format!("index-versions/{block}")
            };
            let block = unsafe { Block::open_mmap(fixture(&path))? };
            check!(block, cases);
        } else if source == "store/merge" {
            let store = unsafe { Store::open_mmap(fixture("store-merge"))? };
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
fn search_skips_payloads_and_releases_iterator_workspace() -> Result<()> {
    let dir = Directory::copy(&fixture("query"));
    // Keep only the 8-byte segment header so opening succeeds while any chunk
    // payload read fails with UnexpectedEof.
    let segment = dir.0.join("chunks/000001");
    let mut bytes = fs::read(&segment)?;
    bytes.truncate(8);
    fs::write(&segment, bytes)?;
    let block = Block::open(&dir.0)?;
    let budget = size_of::<SearchResult<'_>>();
    let query = block.querier(10..11)?.with_options(QueryOptions {
        max_memory_bytes: Some(budget),
        max_series: Some(0),
        max_samples: Some(0),
        max_chunk_bytes: Some(0),
        ..Default::default()
    });
    let hints = SearchHints {
        limit: 1,
        ..Default::default()
    };
    let mut first = query.search_label_values("id", &[], hints)?;
    assert!(matches!(
        (query.search_label_values("id", &[], hints))
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "memory bytes",
            ..
        })
    ));
    assert_eq!(first.next().unwrap()?.value, "deleted");
    assert!(first.next().is_none());
    let second = query.search_label_names(&[], hints)?;
    drop(second);
    let third = query
        .search_label_names(&[], hints)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(third[0].value, "__name__");
    Ok(())
}

#[test]
fn results_outlive_query_and_filter_and_ignore_later_cancellation() -> Result<()> {
    let block = Block::open(fixture("query"))?;
    let token = prometheus_tsdb::CancellationToken::new();
    let mut results = {
        let query = block.querier(0..100)?.with_options(QueryOptions {
            cancellation: token.clone(),
            ..Default::default()
        });
        let score = |_: &str| Some(0.5);
        query.search_label_names(
            &[],
            SearchHints {
                filter: Some(&score),
                ..Default::default()
            },
        )?
    };
    assert_eq!(results.next().unwrap()?.score, 0.5);
    // Like Go's materialized sets, collected results ignore later cancellation.
    token.cancel();
    let rest = results.by_ref().collect::<Result<Vec<_>>>()?;
    assert!(!rest.is_empty());
    assert!(results.next().is_none());
    Ok(())
}

#[test]
fn unlimited_search_scores_each_distinct_value_once() -> prometheus_tsdb::Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-search-once-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = prometheus_tsdb::Db::open_with_options(
        &path,
        prometheus_tsdb::DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    for i in 0..500 {
        let instance = format!("host-{i}");
        app.append(
            None,
            &[
                ("__name__", "up"),
                ("instance", instance.as_str()),
                ("job", "a"),
            ],
            1,
            1.0,
        )?;
    }
    app.commit()?;
    let view = db.view()?;
    let query = view.querier(0..10)?;
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let filter = |_: &str| {
        calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(1.0)
    };
    let hints = SearchHints {
        filter: Some(&filter),
        ..Default::default()
    };
    let names: Vec<_> = query
        .search_label_names(&[prometheus_tsdb::Matcher::equal("job", "a")], hints)?
        .map(|result| result.map(|result| result.value.to_owned()))
        .collect::<prometheus_tsdb::Result<_>>()?;
    assert_eq!(names, ["__name__", "instance", "job"]);
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 3);
    Ok(())
}

#[test]
fn head_values_with_matchers_follow_the_requested_order() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-search-head-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    let db = prometheus_tsdb::Db::open_with_options(
        &path,
        prometheus_tsdb::DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    let mut common = Vec::new();
    for i in 0..300 {
        let instance = format!("i{i:03}");
        let job = if i == 7 { "rare" } else { "common" };
        app.append(
            None,
            &[
                ("__name__", "m"),
                ("instance", instance.as_str()),
                ("job", job),
            ],
            1,
            1.0,
        )?;
        if i != 7 {
            common.push(instance);
        }
    }
    app.commit()?;
    let view = db.view()?;
    let query = view.querier(0..10)?;
    let values = |matchers: &[Matcher], limit: usize, order: SearchOrder| -> Result<Vec<String>> {
        query
            .search_label_values(
                "instance",
                matchers,
                SearchHints {
                    filter: None,
                    limit,
                    order,
                },
            )?
            .map(|result| result.map(|result| result.value.to_owned()))
            .collect()
    };
    let rare = [Matcher::equal("job", "rare")];
    let all = [Matcher::equal("job", "common")];
    assert_eq!(values(&rare, 0, SearchOrder::ValueAsc)?, ["i007"]);
    assert_eq!(values(&rare, 2, SearchOrder::ValueDesc)?, ["i007"]);
    assert_eq!(values(&all, 0, SearchOrder::ValueAsc)?, common);
    assert_eq!(values(&all, 3, SearchOrder::ValueAsc)?, common[..3]);
    let mut descending = common.clone();
    descending.reverse();
    assert_eq!(values(&all, 3, SearchOrder::ValueDesc)?, descending[..3]);
    // Without matchers, names come from the head index in either order.
    let names = |limit: usize, order: SearchOrder| -> Result<Vec<String>> {
        query
            .search_label_names(
                &[],
                SearchHints {
                    filter: None,
                    limit,
                    order,
                },
            )?
            .map(|result| result.map(|result| result.value.to_owned()))
            .collect()
    };
    assert_eq!(names(2, SearchOrder::ValueAsc)?, ["__name__", "instance"]);
    assert_eq!(names(2, SearchOrder::ValueDesc)?, ["job", "instance"]);
    assert_eq!(
        query.label_values_with_hints("instance", &rare, prometheus_tsdb::LabelHints::default())?,
        ["i007"]
    );
    drop(query);
    drop(view);
    drop(db);
    let _ = fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn merged_search_scores_each_value_once() -> Result<()> {
    let path = std::env::temp_dir().join(format!("tsdb-rs-search-merged-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    let db = prometheus_tsdb::Db::open_with_options(
        &path,
        prometheus_tsdb::DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    for i in 0..50 {
        let instance = format!("host-{i}");
        app.append(
            None,
            &[("__name__", "up"), ("instance", instance.as_str())],
            1,
            1.0,
        )?;
    }
    app.commit()?;
    let view = db.view()?;
    let calls = AtomicUsize::new(0);
    let filter = |value: &str| {
        calls.fetch_add(1, Ordering::Relaxed);
        Some(value.len() as f64 / 16.0)
    };
    for limit in [0, 3] {
        calls.store(0, Ordering::Relaxed);
        let nested = prometheus_tsdb::MergeQuerier::new([view.querier(0..10)?.into()]);
        let merged = prometheus_tsdb::MergeQuerier::new([nested.into()]);
        let hints = SearchHints {
            filter: Some(&filter),
            limit,
            order: SearchOrder::ScoreDesc,
        };
        let names: Vec<_> = merged
            .search_label_names(&[], hints)?
            .map(|result| result.map(|result| result.value.to_owned()))
            .collect::<Result<_>>()?;
        // Equal scores rank by value.
        assert_eq!(names, ["__name__", "instance"]);
        // The head scores each name once; the merges reuse its scores.
        assert_eq!(calls.load(Ordering::Relaxed), 2, "limit {limit}");
    }
    drop(view);
    drop(db);
    let _ = fs::remove_dir_all(&path);
    Ok(())
}
