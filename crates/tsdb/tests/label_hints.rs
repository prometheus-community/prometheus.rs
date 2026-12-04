//! Both label-limit modes compared with direct Go reader calls.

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
    smallest: bool,
    matchers: Vec<Predicate>,
    names: Vec<String>,
    values: BTreeMap<String, Expected>,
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
            "tsdb-label-hints-{}-{}",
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

#[derive(Debug, Deserialize)]
struct Expected {
    exact: bool,
    count: usize,
    values: Vec<String>,
}
fn check<'a>(
    c: &Case,
    mut names: impl FnMut(&[Matcher], LabelHints) -> Result<Vec<&'a str>>,
    mut values: impl FnMut(&str, &[Matcher], LabelHints) -> Result<Vec<&'a str>>,
    counts: &mut [usize; 3],
) -> Result<()> {
    let matchers = c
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
    let hints = LabelHints {
        limit: c.limit,
        limit_smallest: c.smallest,
    };
    assert_eq!(names(&matchers, hints)?, c.names, "{c:?}");
    counts[0] += 1;
    for (name, expected) in &c.values {
        let got = values(name, &matchers, hints)?;
        assert_eq!(got.len(), expected.count, "{c:?}, {name}");
        assert!(got.windows(2).all(|p| p[0] < p[1]), "{c:?}, {name}");
        if expected.exact {
            assert_eq!(got, expected.values, "{c:?}, {name}");
            counts[1] += 1;
        } else {
            assert!(
                got.iter().all(|v| expected.values.iter().any(|e| e == v)),
                "{c:?}, {name}"
            );
            counts[2] += 1;
        }
    }
    Ok(())
}
macro_rules! check_reader {
    ($reader:expr, $cases:expr, $counts:expr) => {
        for c in $cases {
            let q = $reader.querier(c.start..c.end)?.with_options(QueryOptions {
                max_series: Some(0),
                max_samples: Some(0),
                max_chunk_bytes: Some(0),
                ..Default::default()
            });
            check(
                c,
                |ms, h| q.label_names_with_hints(ms, h),
                |n, ms, h| q.label_values_with_hints(n, ms, h),
                $counts,
            )?;
        }
    };
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/label-hints.json.zst")[..],
    )
    .unwrap();
    let cases: Vec<Case> = serde_json::from_reader(decoder)?;
    assert_eq!(cases.len(), 14300);
    let sources = cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let mut counts = [0; 3];
    for source in sources {
        let cases = cases.iter().filter(|c| c.source == source);
        if let Some(block) = source.strip_prefix("block/") {
            let path = if block == "query" {
                fixture("query")
            } else {
                fixture(&format!("index-versions/{block}"))
            };
            #[cfg(feature = "mmap")]
            // SAFETY: Fixture files remain immutable while the mapping exists.
            let block = if mapped {
                unsafe { Block::open_mmap(path)? }
            } else {
                Block::open(path)?
            };
            #[cfg(not(feature = "mmap"))]
            let block = {
                let _ = mapped;
                Block::open(path)?
            };
            check_reader!(block, cases, &mut counts);
        } else if source == "store/merge" {
            #[cfg(feature = "mmap")]
            // SAFETY: Fixture files remain immutable while the mappings exist.
            let store = if mapped {
                unsafe { Store::open_mmap(fixture("store-merge"))? }
            } else {
                Store::open(fixture("store-merge"))?
            };
            #[cfg(not(feature = "mmap"))]
            let store = Store::open(fixture("store-merge"))?;
            check_reader!(store, cases, &mut counts);
        } else {
            let dir = Directory::copy(&fixture(&format!(
                "tsdb/{}",
                source.split_once('/').unwrap().1
            )));
            #[cfg(feature = "mmap")]
            // SAFETY: Private fixture files remain immutable until the database is dropped.
            let db = if mapped {
                unsafe { Tsdb::open_mmap(&dir.0)? }
            } else {
                Tsdb::open(&dir.0)?
            };
            #[cfg(not(feature = "mmap"))]
            let db = Tsdb::open(&dir.0)?;
            if source.starts_with("tsdb/") {
                check_reader!(db, cases, &mut counts);
            } else {
                for c in cases {
                    let r = db.head_reader().index().with_range(c.start..c.end)?;
                    check(
                        c,
                        |ms, h| {
                            let mut names = r.label_names_with_matchers(ms)?;
                            if h.limit > 0 {
                                names.truncate(h.limit);
                            }
                            Ok(names)
                        },
                        |n, ms, h| {
                            if source.starts_with("combined/") {
                                r.combined_label_values_with_matchers(n, ms, h)
                            } else {
                                r.label_values_with_matchers(n, ms, h)
                            }
                        },
                        &mut counts,
                    )?;
                }
            }
        }
    }
    assert_eq!(counts[0], 14300);
    assert_eq!(counts, [14300, 99818, 282]);
    Ok(())
}
#[test]
fn buffered_label_hints_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_label_hints_match_go() -> Result<()> {
    run(true)
}
