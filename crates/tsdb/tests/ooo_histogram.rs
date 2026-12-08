//! Histogram WBL normalization and composite queries compared with Go.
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
    cap: u8,
    points: Vec<Value>,
    queries: Vec<Query>,
}
#[derive(Debug, Deserialize)]
struct Query {
    name: String,
    start: i64,
    end: i64,
    untrimmed: bool,
    present: bool,
    points: Vec<usize>,
    targets: Vec<i64>,
    seek: Vec<Option<usize>>,
}
struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-ooo-histogram-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for dir in ["wal", "wbl"] {
            fs::create_dir(result.0.join(dir))?;
            for entry in fs::read_dir(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../testdata/tsdb/ooo-histogram/input")
                    .join(dir),
            )? {
                let entry = entry?;
                fs::copy(entry.path(), result.0.join(dir).join(entry.file_name()))?;
            }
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
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/ooo-histogram/expected.json.zst"
    )))?;
    let mut count = 0;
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
        for point in &mut case.points {
            for field in ["positive", "negative", "pb", "nb", "custom"] {
                if point[field].is_null() {
                    point[field] = json!([]);
                }
            }
        }
        for q in case.queries {
            count += 1;
            let query = db.querier(q.start..q.end)?;
            let selected = query
                .select_with_hints(
                    &[Matcher::equal("__name__", &q.name)],
                    SelectHints {
                        disable_trimming: q.untrimmed,
                        ..Default::default()
                    },
                )?
                .collect::<Result<Vec<_>>>()?;
            let context = format!(
                "{} st={} cap={} query={}..{} untrimmed={}",
                q.name, case.st, case.cap, q.start, q.end, q.untrimmed
            );
            assert_eq!(selected.len(), usize::from(q.present), "{context}");
            let Some(selected) = selected.first() else {
                continue;
            };
            let actual = selected.samples()?.collect::<Result<Vec<_>>>()?;
            assert_eq!(actual.len(), q.points.len(), "{context}");
            for (sample, index) in actual.into_iter().zip(&q.points) {
                assert_eq!(point(sample), case.points[*index], "{context}");
            }
            let mut samples = selected.samples()?;
            for (target, expected) in q.targets.iter().zip(&q.seek) {
                let actual = samples.seek(*target).transpose()?.map(point);
                let expected = expected.map(|i| case.points[i].clone());
                assert_eq!(actual, expected, "{context} seek={target}");
            }
        }
    }
    assert_eq!(count, 3136);
    Ok(())
}
#[test]
fn buffered_ooo_histogram_replay_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_ooo_histogram_replay_matches_go() -> Result<()> {
    run(true)
}
