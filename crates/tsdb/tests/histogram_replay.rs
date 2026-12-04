//! Histogram WAL normalization and untrimmed queries compared with Go.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::{
    CounterResetHint, Matcher, ReplayOptions, Result, Sample, SampleValue, SelectHints, Span, Tsdb,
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
    st: bool,
    range: i64,
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    name: String,
    points: Vec<Value>,
    queries: Vec<Query>,
}
#[derive(Debug, Deserialize)]
struct Query {
    start: i64,
    end: i64,
    untrimmed: bool,
    present: bool,
    points: Vec<PointRef>,
    targets: Vec<i64>,
    seek: Vec<Option<PointRef>>,
}
#[derive(Debug, Deserialize)]
struct PointRef {
    index: usize,
    hint: u8,
}
struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-histogram-replay-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        fs::create_dir(result.0.join("wal"))?;
        for entry in fs::read_dir(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/histogram-replay/input/wal"),
        )? {
            let entry = entry?;
            fs::copy(entry.path(), result.0.join("wal").join(entry.file_name()))?;
        }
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
        _ => panic!("histogram expected"),
    }
    p
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/histogram-replay/expected.json.zst"
    )))?;
    let mut count = 0;
    for case in cases {
        let dir = Directory::new()?;
        let options = ReplayOptions {
            // The Go oracle reopens with EncXOR2.
            float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
            store_histogram_start_timestamps: case.st,
            chunk_range_ms: case.range,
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
        for mut series in case.series {
            for p in &mut series.points {
                for field in ["positive", "negative", "pb", "nb", "custom"] {
                    if p[field].is_null() {
                        p[field] = json!([]);
                    }
                }
            }
            let matcher = [Matcher::equal("__name__", &series.name)];
            for q in series.queries {
                count += 1;
                let query = db.querier(q.start..q.end)?;
                let selected = query
                    .select_with_hints(
                        &matcher,
                        SelectHints {
                            disable_trimming: q.untrimmed,
                            ..Default::default()
                        },
                    )?
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    selected.len(),
                    usize::from(q.present),
                    "{} st={} range={} {q:?}",
                    series.name,
                    case.st,
                    case.range
                );
                let Some(selected) = selected.first() else {
                    continue;
                };
                let actual = selected.samples()?.collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    actual.len(),
                    q.points.len(),
                    "{} st={} range={} {q:?}",
                    series.name,
                    case.st,
                    case.range
                );
                for (sample, p) in actual.into_iter().zip(&q.points) {
                    let mut expected = series.points[p.index].clone();
                    expected["hint"] = json!(p.hint);
                    assert_eq!(
                        point(sample),
                        expected,
                        "{} st={} range={} query={}..{} untrimmed={}",
                        series.name,
                        case.st,
                        case.range,
                        q.start,
                        q.end,
                        q.untrimmed
                    );
                }
                let mut samples = selected.samples()?;
                for (target, expected) in q.targets.iter().zip(&q.seek) {
                    let actual = samples.seek(*target).transpose()?.map(point);
                    let expected = expected.as_ref().map(|p| {
                        let mut point = series.points[p.index].clone();
                        point["hint"] = json!(p.hint);
                        point
                    });
                    assert_eq!(
                        actual, expected,
                        "{} st={} range={} query={}..{} untrimmed={} seek={target}",
                        series.name, case.st, case.range, q.start, q.end, q.untrimmed
                    );
                }
            }
        }
    }
    assert_eq!(count, 1248);
    Ok(())
}
#[test]
fn buffered_histogram_replay_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_histogram_replay_matches_go() -> Result<()> {
    run(true)
}
