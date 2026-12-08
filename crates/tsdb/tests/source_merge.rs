//! Full-field block and head source merging compared with direct Go queries.
use prometheus_tsdb::{
    CounterResetHint, Matcher, ReplayOptions, Result, Sample, SampleValue, SelectHints, Span,
    Store, Tsdb,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Case {
    layer: String,
    st: bool,
    cap: u8,
    points: Vec<Value>,
    queries: Vec<Query>,
}
#[derive(Debug, Deserialize)]
struct Query {
    selection: Option<[i64; 2]>,
    projected: bool,
    matcher: String,
    start: i64,
    end: i64,
    untrimmed: bool,
    series: Vec<Series>,
    targets: Vec<i64>,
}
#[derive(Debug, Deserialize)]
struct Series {
    name: String,
    points: Vec<usize>,
    seek: Vec<Option<usize>>,
}
struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-source-merge-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        fn copy(from: &Path, to: &Path) -> Result<()> {
            for entry in fs::read_dir(from)? {
                let entry = entry?;
                let target = to.join(entry.file_name());
                if entry.file_type()?.is_dir() {
                    fs::create_dir(&target)?;
                    copy(&entry.path(), &target)?;
                } else {
                    fs::copy(entry.path(), target)?;
                }
            }
            Ok(())
        }
        copy(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/source-merge/input"),
            &result.0,
        )?;
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}
fn floats(v: &[f64]) -> Vec<String> {
    v.iter().copied().map(bits).collect()
}
fn spans(v: &[Span]) -> Vec<Value> {
    v.iter()
        .map(|s| json!({"Offset":s.offset,"Length":s.length}))
        .collect()
}
fn hint(h: CounterResetHint) -> u8 {
    match h {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}
fn point(sample: Sample<SampleValue>) -> Value {
    let mut p = json!({"time":sample.timestamp,"start":sample.start_timestamp.unwrap_or(0)});
    macro_rules! common {
        ($h:ident) => {{
            p["hint"] = json!(hint($h.counter_reset_hint));
            p["schema"] = json!($h.schema);
            p["threshold"] = json!(bits($h.zero_threshold));
            p["sum"] = json!(bits($h.sum));
            p["positive"] = json!(spans(&$h.positive_spans));
            p["negative"] = json!(spans(&$h.negative_spans));
            p["custom"] = json!(floats(&$h.custom_values));
        }};
    }
    match sample.value {
        SampleValue::Histogram(h) => {
            common!(h);
            p["kind"] = json!("integer");
            p["count"] = json!(h.count);
            p["zero"] = json!(h.zero_count);
            p["pb"] = json!(h.positive_buckets);
            p["nb"] = json!(h.negative_buckets);
        }
        SampleValue::FloatHistogram(h) => {
            common!(h);
            p["kind"] = json!("float");
            p["count"] = json!(bits(h.count));
            p["zero"] = json!(bits(h.zero_count));
            p["pb"] = json!(floats(&h.positive_buckets));
            p["nb"] = json!(floats(&h.negative_buckets));
        }
        SampleValue::Float(value) => {
            p = json!({"time":sample.timestamp,"start":sample.start_timestamp.unwrap_or(0),
            "kind":"scalar","hint":0,"schema":0,"threshold":"","sum":"","count":null,
            "zero":null,"positive":[],"negative":[],"pb":[],"nb":[],"custom":[],"value":bits(value)});
        }
    }
    p
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/source-merge/expected.json.zst")[..],
    )
    .unwrap();
    let cases: Vec<Case> = serde_json::from_reader(std::io::BufReader::new(decoder))?;
    let mut count = 0;
    let mut sample_count = 0;
    let mut seek_count = 0;
    for mut case in cases {
        let dir = Directory::new()?;
        let options = ReplayOptions {
            // The Go oracle reopens with EncXOR2.
            float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
            store_histogram_start_timestamps: case.st,
            out_of_order_cap_max: case.cap,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            unsafe { Tsdb::open_mmap_with_options(&dir.0, options)? }
        } else {
            Tsdb::open_with_options(&dir.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            Tsdb::open_with_options(&dir.0, options)?
        };
        #[cfg(feature = "mmap")]
        let store = if mapped {
            unsafe { Store::open_mmap(&dir.0)? }
        } else {
            Store::open(&dir.0)?
        };
        #[cfg(not(feature = "mmap"))]
        let store = Store::open(&dir.0)?;
        for point in &mut case.points {
            for field in ["positive", "negative", "pb", "nb", "custom"] {
                if point[field].is_null() {
                    point[field] = json!([]);
                }
            }
        }
        for q in case.queries {
            count += 1;
            let context = format!(
                "{} st={} cap={} matcher={} range={}..{} selection={:?} untrimmed={} projected={}",
                case.layer,
                case.st,
                case.cap,
                q.matcher,
                q.start,
                q.end,
                q.selection,
                q.untrimmed,
                q.projected
            );
            macro_rules! check {
                ($db:expr) => {{
                    let query = $db.querier(q.start..q.end)?;
                    let selected = query
                        .select_with_hints(
                            &[Matcher::regex("__name__", &q.matcher)?],
                            SelectHints {
                                disable_trimming: q.untrimmed,
                                range: q.selection.map(|[start, end]| start..end),
                                ..Default::default()
                            },
                        )?
                        .collect::<Result<Vec<_>>>()?;
                    assert_eq!(selected.len(), q.series.len(), "{context}");
                    for (series, expected) in selected.iter().zip(&q.series) {
                        assert_eq!(series.labels()[0].value, expected.name, "{context}");
                        sample_count += expected.points.len();
                        seek_count += expected.seek.len();
                        let samples = if q.projected {
                            series.float_histogram_samples()?
                        } else {
                            series.samples()?
                        };
                        let actual = samples.collect::<Result<Vec<_>>>()?;
                        assert_eq!(
                            actual.len(),
                            expected.points.len(),
                            "{context} series={}",
                            expected.name
                        );
                        for (sample, index) in actual.into_iter().zip(&expected.points) {
                            assert_eq!(
                                point(sample),
                                case.points[*index],
                                "{context} series={}",
                                expected.name
                            );
                        }
                        let mut samples = if q.projected {
                            series.float_histogram_samples()?
                        } else {
                            series.samples()?
                        };
                        for (target, index) in q.targets.iter().zip(&expected.seek) {
                            assert_eq!(
                                samples.seek(*target).transpose()?.map(point),
                                index.map(|i| case.points[i].clone()),
                                "{context} series={} seek={target}",
                                expected.name
                            );
                        }
                    }
                }};
            }
            if case.layer == "store" {
                check!(store);
            } else {
                check!(db);
            }
        }
    }
    assert_eq!(count, 4608);
    assert_eq!((sample_count, seek_count), (337_708, 233_728));
    Ok(())
}
#[test]
fn buffered_source_merge_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_source_merge_matches_go() -> Result<()> {
    run(true)
}
