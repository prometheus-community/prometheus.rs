//! Optional sample trimming compared with direct Go selection and consuming seeks.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, Label, Matcher, QueryOptions, ReplayOptions, Result, Sample, SampleValue, SelectHints,
    Shard, Store, Tsdb,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize, PartialEq)]
struct Point {
    time: i64,
    start: i64,
    kind: String,
    bits: String,
}
#[derive(Debug, Deserialize)]
struct Expected {
    labels: BTreeMap<String, String>,
    points: Vec<Point>,
    seek: Vec<Option<Point>>,
}
#[derive(Debug, Deserialize)]
struct Case {
    source: String,
    start: i64,
    end: i64,
    untrimmed: bool,
    shard_count: u64,
    limit: usize,
    targets: Vec<i64>,
    series: Vec<Expected>,
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(name)
}
fn point(sample: Sample<SampleValue>) -> Point {
    let (kind, value) = match sample.value {
        SampleValue::Float(value) => ("float", value),
        SampleValue::Histogram(h) => ("histogram", h.sum),
        SampleValue::FloatHistogram(h) => ("float_histogram", h.sum),
    };
    Point {
        time: sample.timestamp,
        start: sample.start_timestamp.unwrap_or(0),
        kind: kind.into(),
        bits: format!("{:016x}", value.to_bits()),
    }
}
fn labels(values: &[Label<'_>]) -> BTreeMap<String, String> {
    values
        .iter()
        .map(|l| (l.name.into(), l.value.into()))
        .collect()
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-untrimmed-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fn copy(source: &Path, target: &Path) {
            fs::create_dir(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                let target = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target)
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
    ($reader:expr,$method:ident,$cases:expr) => {{
        for case in $cases {
            let hints = SelectHints {
                disable_trimming: case.untrimmed,
                limit: case.limit,
                shard: if case.shard_count == 0 {
                    None
                } else {
                    Some(Shard::new(0, case.shard_count)?)
                },
                ..Default::default()
            };
            let query = $reader.querier(case.start..case.end)?;
            let series = query
                .$method(&[], hints.clone())?
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(series.len(), case.series.len(), "{case:?}");
            for (series, expected) in series.iter().zip(&case.series) {
                assert_eq!(labels(series.labels()), expected.labels, "{case:?}");
                let actual = series
                    .samples()?
                    .map(|s| s.map(point))
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(actual.len(), expected.points.len(), "{case:?}");
                for (actual, expected) in actual.iter().zip(&expected.points) {
                    assert_eq!(actual, expected, "{case:?}");
                }
                let mut samples = series.samples()?;
                for (&target, expected) in case.targets.iter().zip(&expected.seek) {
                    let actual = samples.seek(target).transpose()?.map(point);
                    assert_eq!(
                        actual.is_some(),
                        expected.is_some(),
                        "{case:?} target={target}"
                    );
                    if let (Some(actual), Some(expected)) = (&actual, expected) {
                        assert_eq!(actual, expected, "{case:?}");
                    }
                }
                assert!(samples.next().is_none());
                assert!(samples.seek(i64::MIN).is_none());
            }
        }
    }};
}

#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/untrimmed/expected.json.zst"
    )))?;
    assert_eq!(cases.len(), 1008);
    let open = |path: &Path| -> Result<Block> {
        #[cfg(feature = "mmap")]
        if mapped {
            return unsafe { Block::open_mmap(path) };
        }
        let _ = mapped;
        Block::open(path)
    };
    let mut sources = cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    sources.sort_by_key(|source| (*source != "tsdb/head", *source));
    for source in sources {
        let cases = cases.iter().filter(|c| c.source == source);
        if let Some(name) = source.strip_prefix("block/") {
            let path = if name == "v1" || name == "v3" {
                fixture(&format!("index-versions/{name}"))
            } else {
                fixture(name)
            };
            let block = open(&path)?;
            check!(block, select_series_with_hints, cases);
        } else if source == "store/merge" {
            let store = Store::from_blocks(
                [
                    "00000000000000000000000001",
                    "00000000000000000000000002",
                    "00000000000000000000000003",
                ]
                .iter()
                .map(|id| open(&fixture("store-merge").join(id)))
                .collect::<Result<_>>()?,
            )?;
            check!(store, select_with_hints, cases);
        } else {
            let dir = Directory::copy(&fixture(if source.starts_with("tsdb/head") {
                "untrimmed/head"
            } else {
                "store-merge"
            }));
            if source == "tsdb/head-cutoff" {
                let target = dir.0.join("00000000000000000000000003");
                fs::create_dir_all(target.join("chunks"))?;
                for name in ["meta.json", "index", "tombstones", "chunks/000001"] {
                    fs::copy(fixture("query").join(name), target.join(name))?;
                }
            }
            let options = ReplayOptions {
                // The Go oracle reopens with EncXOR2.
                float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
                // Go oracle generators set EnableSharding = true.
                enable_head_sharding: true,
                out_of_order_cap_max: 2,
                ..Default::default()
            };
            #[cfg(feature = "mmap")]
            let db = if mapped {
                unsafe { Tsdb::open_mmap_with_options(&dir.0, options)? }
            } else {
                Tsdb::open_with_options(&dir.0, options)?
            };
            #[cfg(not(feature = "mmap"))]
            let db = Tsdb::open_with_options(&dir.0, options)?;
            check!(db, select_with_hints, cases);
        }
    }
    Ok(())
}
#[test]
fn buffered_untrimmed_queries_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_untrimmed_queries_match_go() -> Result<()> {
    run(true)
}

#[test]
fn untrimmed_handles_keep_tombstones_limits_and_original_chunk_selection() -> Result<()> {
    let block = Block::open(fixture("query"))?;
    let hints = SelectHints {
        disable_trimming: true,
        ..Default::default()
    };
    let query = block.querier(10..11)?.with_options(QueryOptions {
        max_samples: Some(1),
        ..Default::default()
    });
    let series = query
        .select_series_with_hints(&[Matcher::equal("id", "value")], hints.clone())?
        .next()
        .unwrap()?;
    let mut samples = series.samples()?;
    assert_eq!(samples.next().unwrap()?.timestamp, 0);
    assert!(matches!(
        (samples.next().unwrap()).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "samples",
            ..
        })
    ));
    assert!(samples.next().is_none());
    let query = block.querier(10..11)?;
    let series = query
        .select_series_with_hints(&[Matcher::equal("id", "value")], hints.clone())?
        .next()
        .unwrap()?;
    assert_eq!(
        series
            .samples()?
            .map(|s| s.map(|s| s.timestamp))
            .collect::<Result<Vec<_>>>()?,
        [0, 20]
    );
    let mut samples = series.samples()?;
    assert_eq!(samples.seek(11).unwrap()?.timestamp, 20);
    assert!(samples.seek(i64::MIN).is_none());
    // Go's reversed [10, 9] still selects chunks straddling 10; untrimmed,
    // they return every surviving sample (empty-range oracle).
    let straddling = block
        .querier(10..10)?
        .select_series_with_hints(&[Matcher::equal("id", "value")], hints.clone())?
        .next()
        .unwrap()?;
    assert_eq!(
        straddling
            .samples()?
            .map(|s| s.map(|s| s.timestamp))
            .collect::<Result<Vec<_>>>()?,
        [0, 20]
    );
    Ok(())
}
