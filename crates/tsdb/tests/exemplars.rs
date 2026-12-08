//! Exemplar retention and selection compared with direct Go WAL replay.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    CancellationToken, Error, ExemplarQueryResult, Matcher, QueryOptions, ReplayOptions, Result,
    Tsdb,
};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

#[derive(Deserialize)]
struct Predicate {
    kind: u8,
    name: String,
    value: String,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Point {
    labels: Vec<(String, String)>,
    time: i64,
    bits: String,
    has_ts: bool,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Series {
    labels: Vec<(String, String)>,
    exemplars: Vec<Point>,
}
#[derive(Debug, Deserialize)]
struct Query {
    start: i64,
    end: i64,
    group: usize,
    results: Vec<Series>,
}
#[derive(Deserialize)]
struct Case {
    source: String,
    capacity: usize,
    window: i64,
    series: usize,
    label_values: Vec<String>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Oracle {
    groups: Vec<Vec<Vec<Predicate>>>,
    cases: Vec<Case>,
}

struct Directory(PathBuf);
impl Directory {
    fn new(source: &str) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-exemplars-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let dir = Self(path);
        fn copy(from: &Path, to: &Path) -> Result<()> {
            for entry in fs::read_dir(from)? {
                let entry = entry?;
                let dest = to.join(entry.file_name());
                if entry.file_type()?.is_dir() {
                    fs::create_dir(&dest)?;
                    copy(&entry.path(), &dest)?;
                } else {
                    fs::copy(entry.path(), dest)?;
                }
            }
            Ok(())
        }
        copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/exemplars")
                .join(source),
            &dir.0,
        )?;
        Ok(dir)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn owned(result: ExemplarQueryResult<'_>) -> Series {
    Series {
        labels: result
            .labels()
            .map(|l| (l.name.into(), l.value.into()))
            .collect(),
        exemplars: result
            .exemplars()
            .iter()
            .map(|e| Point {
                labels: e.labels.clone(),
                time: e.timestamp,
                bits: format!("{:016x}", e.value.to_bits()),
                has_ts: e.has_timestamp,
            })
            .collect(),
    }
}

#[allow(unsafe_code)]
fn oracle(mapped: bool) -> Result<()> {
    let oracle: Oracle = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/exemplars/expected.json.zst"
    )))?;
    let groups = oracle
        .groups
        .into_iter()
        .map(|groups| {
            groups
                .into_iter()
                .map(|group| {
                    group
                        .into_iter()
                        .map(|m| {
                            Ok(match m.kind {
                                0 => Matcher::equal(m.name, m.value),
                                1 => Matcher::not_equal(m.name, m.value),
                                2 => Matcher::regex(m.name, &m.value)?,
                                3 => Matcher::not_regex(m.name, &m.value)?,
                                _ => panic!("invalid matcher"),
                            })
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;
    let mut queries = 0;
    for case in oracle.cases {
        let dir = Directory::new(&case.source)?;
        let options = ReplayOptions {
            max_exemplars: case.capacity,
            exemplar_out_of_order_window_ms: case.window,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // The private fixture directory remains unchanged while the reader lives.
            unsafe { Tsdb::open_mmap_with_options(&dir.0, options)? }
        } else {
            Tsdb::open_with_options(&dir.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            Tsdb::open_with_options(&dir.0, options)?
        };
        let context = format!(
            "{} capacity={} window={}",
            case.source, case.capacity, case.window
        );
        assert_eq!(db.replay_stats().series, case.series, "series {context}");
        assert_eq!(
            db.querier(i64::MIN..i64::MAX)?
                .label_values("__name__", &[])?,
            case.label_values,
            "labels {context}"
        );
        for query in case.queries {
            queries += 1;
            let groups: Vec<&[Matcher]> = groups[query.group].iter().map(Vec::as_slice).collect();
            let querier = db
                .exemplar_querier(query.start..query.end)?
                .with_options(QueryOptions {
                    max_memory_bytes: Some(0),
                    ..Default::default()
                });
            let actual = querier
                .select(&groups)?
                .map(|r| r.map(owned))
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(
                actual, query.results,
                "{context} range={}..{} group={}",
                query.start, query.end, query.group
            );
        }
    }
    assert_eq!(queries, 4050);
    Ok(())
}

#[test]
fn go_exemplars_buffered() -> Result<()> {
    oracle(false)
}
#[cfg(feature = "mmap")]
#[test]
fn go_exemplars_mapped() -> Result<()> {
    oracle(true)
}

#[test]
fn exemplar_limits_cancellation_and_borrowed_lifetimes() -> Result<()> {
    let dir = Directory::new("mixed")?;
    let db = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            max_exemplars: 512,
            exemplar_out_of_order_window_ms: 100,
            ..Default::default()
        },
    )?;
    let groups: &[&[Matcher]] = &[&[]];
    // Go's Select(start, end) with start > end returns no results, not an error.
    assert!(
        db.exemplar_querier(std::ops::Range { start: 2, end: 1 })?
            .select(groups)?
            .next()
            .is_none()
    );
    let count = db
        .exemplar_querier(-1000..1001)?
        .select(groups)?
        .try_fold(0, |n, r| Ok::<_, Error>(n + r?.exemplars().len()))?;
    assert!(count > 50);
    for options in [
        QueryOptions {
            max_series: Some(0),
            ..Default::default()
        },
        QueryOptions {
            max_samples: Some(0),
            ..Default::default()
        },
    ] {
        let mut selected = db
            .exemplar_querier(-1000..1001)?
            .with_options(options)
            .select(groups)?;
        assert!(matches!(
            selected
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded { .. }))
        ));
        assert!(selected.next().is_none());
        assert!(selected.next().is_none());
    }
    let querier = db
        .exemplar_querier(-1000..1001)?
        .with_options(QueryOptions {
            max_samples: Some(count),
            ..Default::default()
        });
    let cloned = querier.clone();
    assert!(querier.select(groups)?.collect::<Result<Vec<_>>>().is_ok());
    assert!(matches!(
        (cloned.select(groups)?.next())
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            ..
        }))
    ));
    let token = CancellationToken::new();
    let mut selected = db
        .exemplar_querier(-1000..1001)?
        .with_options(QueryOptions {
            cancellation: token.clone(),
            ..Default::default()
        })
        .select(groups)?;
    let first = selected.next().unwrap()?;
    token.cancel();
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(selected.next().is_none());
    drop(selected);
    assert!(!first.exemplars().is_empty());
    assert!(
        db.exemplar_querier(-1000..1001)?
            .with_options(QueryOptions {
                deadline: Some(Instant::now() - Duration::from_secs(1)),
                ..Default::default()
            })
            .select(groups)
            .is_err()
    );
    Ok(())
}

#[test]
fn replay_exemplar_capacity_is_accounted_and_checked() -> Result<()> {
    let dir = Directory::new("mixed")?;
    for options in [
        ReplayOptions {
            max_exemplars: usize::MAX,
            ..Default::default()
        },
        ReplayOptions {
            max_exemplars: 100,
            max_head_bytes: Some(1),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            (Tsdb::open_with_options(&dir.0, options))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::AllocationFailed
                | ErrorKind::LimitExceeded {
                    resource: "head bytes",
                    ..
                })
        ));
    }
    let db = Tsdb::open(&dir.0)?;
    assert!(
        db.exemplar_querier(-1000..1001)?
            .select(&[&[]])?
            .next()
            .is_none()
    );
    Ok(())
}
