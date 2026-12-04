//! Equal-minimum block permutations and duplicate values from direct Go queries.
use prometheus_tsdb::{Matcher, Result, Sample, SampleValue, SelectHints, Store, Tsdb};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Deserialize)]
struct Case {
    maxima: Vec<i64>,
    max_pattern: usize,
    pattern: usize,
    minima: Vec<i64>,
    order: Vec<usize>,
    queries: Vec<Query>,
}
#[derive(Debug, Deserialize)]
struct Query {
    range: [i64; 2],
    selection: Option<[i64; 2]>,
    matcher: String,
    targets: Vec<i64>,
    series: Vec<Series>,
}
#[derive(Debug, Deserialize)]
struct Series {
    name: String,
    points: Vec<[i64; 3]>,
    seek: Vec<Option<[i64; 3]>>,
}
struct Directory(PathBuf);
impl Directory {
    fn new(minima: &[i64], maxima: &[i64]) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-block-order-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for (i, mint) in minima.iter().enumerate() {
            let id = format!("{:026}", i + 1);
            let source = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/block-order/blocks")
                .join(&id);
            let dest = result.0.join(&id);
            fs::create_dir_all(dest.join("chunks"))?;
            for file in ["index", "chunks/000001"] {
                fs::copy(source.join(file), dest.join(file))?;
            }
            let mut meta: serde_json::Value =
                serde_json::from_slice(&fs::read(source.join("meta.json"))?)?;
            meta["minTime"] = serde_json::json!(mint);
            meta["maxTime"] = serde_json::json!(maxima[i]);
            fs::write(dest.join("meta.json"), serde_json::to_vec(&meta)?)?;
        }
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn point(sample: Sample<SampleValue>) -> [i64; 3] {
    let value = sample.value.as_float().expect("scalar fixture");
    let integer = value as i64;
    // Fixture values are exact integers. Reject any fractional or bit-level
    // difference before using the compact integer representation from Go.
    assert_eq!(value.to_bits(), (integer as f64).to_bits());
    [
        sample.timestamp,
        sample.start_timestamp.unwrap_or(0),
        integer,
    ]
}

#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/block-order/expected.json.zst")[..],
    )
    .unwrap();
    let cases: Vec<Case> = serde_json::from_reader(std::io::BufReader::new(decoder))?;
    assert_eq!(cases.len(), 210);
    let mut query_count = 0;
    for case in cases {
        let dir = Directory::new(&case.minima, &case.maxima)?;
        #[cfg(feature = "mmap")]
        let (store, db) = if mapped {
            unsafe { (Store::open_mmap(&dir.0)?, Tsdb::open_mmap(&dir.0)?) }
        } else {
            (Store::open(&dir.0)?, Tsdb::open(&dir.0)?)
        };
        #[cfg(not(feature = "mmap"))]
        let (store, db) = {
            let _ = mapped;
            (Store::open(&dir.0)?, Tsdb::open(&dir.0)?)
        };
        for q in &case.queries {
            let context = format!(
                "blocks={} pattern={} max_pattern={} range={:?} selection={:?} matcher={}",
                case.minima.len(),
                case.pattern,
                case.max_pattern,
                q.range,
                q.selection,
                q.matcher
            );
            macro_rules! check {
                ($reader:expr) => {{
                    let query = $reader.querier(q.range[0]..q.range[1])?;
                    let series = query
                        .select_with_hints(
                            &[Matcher::regex("__name__", &q.matcher)?],
                            SelectHints {
                                range: q.selection.map(|[a, b]| a..b),
                                ..Default::default()
                            },
                        )?
                        .collect::<Result<Vec<_>>>()?;
                    assert_eq!(series.len(), q.series.len(), "{context}");
                    for (s, want) in series.iter().zip(&q.series) {
                        assert_eq!(s.labels()[0].value, want.name, "{context}");
                        assert_eq!(
                            s.samples()?
                                .map(|s| s.map(point))
                                .collect::<Result<Vec<_>>>()?,
                            want.points,
                            "{context} series={}",
                            want.name
                        );
                        let mut samples = s.samples()?;
                        for (target, want) in q.targets.iter().zip(&want.seek) {
                            assert_eq!(
                                samples.seek(*target).transpose()?.map(point),
                                *want,
                                "{context} seek={target}"
                            );
                        }
                    }
                }};
            }
            check!(store);
            check!(db);
            query_count += 1;
        }
        assert_eq!(
            store
                .blocks()
                .iter()
                .map(|b| b.meta().ulid.parse::<usize>().unwrap() - 1)
                .collect::<Vec<_>>(),
            case.order,
            "blocks={} pattern={}",
            case.minima.len(),
            case.pattern
        );
    }
    assert_eq!(query_count, 5040);
    Ok(())
}
#[test]
fn buffered_block_order_and_samples_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_block_order_and_samples_match_go() -> Result<()> {
    run(true)
}
