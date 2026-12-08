//! Reserved-schema projection of histogram chunks compared with Go, natively
//! and with integer histograms read as floats.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::{
    ChunkEncoding, ChunkSamples, CounterResetHint, EncodedChunk, Result, Sample, SampleValue, Span,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::num::NonZeroI64;

// The fixtures also hold WAL record and query oracles, for later PRs.
#[derive(Deserialize)]
struct Fixture {
    chunks: Vec<Encoded>,
}
#[derive(Deserialize)]
struct Encoded {
    name: String,
    encoding: u8,
    hex: String,
    points: Vec<Value>,
    error: bool,
}

fn bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}
fn floats(v: &[f64]) -> Vec<String> {
    v.iter().copied().map(bits).collect()
}
fn spans(v: &[Span]) -> Vec<Value> {
    v.iter()
        .map(|s| json!({"Offset": s.offset, "Length": s.length}))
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
    let mut p = json!({
        "time": sample.timestamp,
        "start": sample.start_timestamp.map_or(0, NonZeroI64::get),
    });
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
        other => panic!("histogram expected, got {other:?}"),
    }
    p
}
fn normalize(point: &mut Value) {
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if point[field].is_null() {
            point[field] = json!([]);
        }
    }
}
fn fixture(compressed: &[u8]) -> Fixture {
    let mut f: Fixture = serde_json::from_str(&zst::text(compressed)).unwrap();
    for c in &mut f.chunks {
        c.points.iter_mut().for_each(normalize);
    }
    f
}
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn native_chunk_projection_matches_go() -> Result<()> {
    let f = fixture(include_bytes!(
        "../../../testdata/tsdb/histogram-projection/expected.json.zst"
    ));
    assert_eq!(f.chunks.len(), 308);
    for c in f.chunks {
        let bytes = unhex(&c.hex);
        let encoding = ChunkEncoding::try_from(c.encoding)?;
        let actual = ChunkSamples::new(encoding, &bytes)?
            .map(|s| s.map(point))
            .collect::<Result<Vec<_>>>();
        assert_eq!(actual.is_err(), c.error, "{}", c.name);
        if !c.error {
            assert_eq!(actual?, c.points, "{}", c.name);
        }
    }
    Ok(())
}

#[test]
fn floating_chunk_projection_matches_go() -> Result<()> {
    let f = fixture(include_bytes!(
        "../../../testdata/tsdb/histogram-projection/expected-float.json.zst"
    ));
    assert_eq!(f.chunks.len(), 308);
    for c in f.chunks {
        let bytes = unhex(&c.hex);
        let encoding = ChunkEncoding::try_from(c.encoding)?;
        let actual = ChunkSamples::with_float_histograms(encoding, &bytes)?
            .map(|s| s.map(point))
            .collect::<Result<Vec<_>>>();
        assert_eq!(actual.is_err(), c.error, "{}", c.name);
        if !c.error {
            assert_eq!(actual?, c.points, "{}", c.name);
            let owned = EncodedChunk::from_bytes(encoding, bytes)?
                .into_float_histogram_samples()?
                .map(|s| s.map(point))
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(owned, c.points, "{} owned", c.name);
        }
    }
    Ok(())
}
