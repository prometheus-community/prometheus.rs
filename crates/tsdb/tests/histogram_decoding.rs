//! Histogram decoding compared with Go chunk payloads and Go's iterator
//! output for the same chunks.
use prometheus_tsdb::{
    ChunkEncoding, CounterResetHint, EncodedChunk, Result, Sample, SampleValue, Span,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Cursor},
    num::NonZeroI64,
};

#[derive(Deserialize)]
struct Snapshot {
    count: usize,
    hex: String,
}
#[derive(Deserialize)]
struct Case {
    name: String,
    encoding: u8,
    points: Vec<Value>,
    snapshots: Vec<Snapshot>,
    decoded: Vec<Value>,
    #[serde(default)]
    error_index: usize,
}
#[derive(Deserialize)]
struct Capacity {
    encoding: u8,
    count: usize,
    hex: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Record {
    Case(Case),
    Capacity(Capacity),
}

fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
        .collect()
}
fn bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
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
fn floats(v: &[f64]) -> Vec<String> {
    v.iter().copied().map(bits).collect()
}
// Formats a decoded sample like the generator formats Go's iterator output.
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
fn normalize(v: &mut Value) {
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if v[field].is_null() {
            v[field] = json!([])
        }
    }
}

#[test]
fn histograms_decode_go_payloads_like_go() -> Result<()> {
    let bytes = include_bytes!("../../../testdata/tsdb/histogram-encoding.jsonl.zst");
    let decoder = ruzstd::decoding::StreamingDecoder::new(Cursor::new(bytes)).unwrap();
    let mut cases = 0;
    let mut capacities = 0;
    for line in BufReader::new(decoder).lines() {
        let record: Record = serde_json::from_str(&line.unwrap()).unwrap();
        match record {
            Record::Case(case) if case.error_index == 0 => {
                cases += 1;
                let full = case
                    .snapshots
                    .iter()
                    .find(|s| s.count == case.points.len())
                    .unwrap_or_else(|| panic!("{}: no full snapshot", case.name));
                let payload = unhex(&full.hex);
                let encoding = ChunkEncoding::try_from(case.encoding)?;
                let chunk = EncodedChunk::new(encoding, &payload)?;
                assert_eq!(chunk.num_samples(), full.count, "{}", case.name);
                let mut expected = case.decoded;
                expected.iter_mut().for_each(normalize);
                let actual = chunk
                    .samples()?
                    .map(|s| s.map(point))
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(actual, expected, "{} encoding={}", case.name, case.encoding);
            }
            Record::Capacity(case) => {
                capacities += 1;
                let payload = unhex(&case.hex);
                let encoding = ChunkEncoding::try_from(case.encoding)?;
                let chunk = EncodedChunk::new(encoding, &payload)?;
                assert_eq!(chunk.num_samples(), case.count);
                let mut decoded = 0;
                for (index, sample) in chunk.samples()?.enumerate() {
                    let sample = sample?;
                    assert_eq!(sample.timestamp, index as i64);
                    assert_eq!(sample.start_timestamp, None);
                    assert!(matches!(
                        (case.encoding, sample.value),
                        (2 | 5, SampleValue::Histogram(_))
                            | (3 | 6, SampleValue::FloatHistogram(_))
                    ));
                    decoded += 1;
                }
                assert_eq!(decoded, case.count);
            }
            _ => {}
        }
    }
    assert_eq!((cases, capacities), (3285, 4));
    Ok(())
}

#[test]
fn histogram_headers_are_validated_up_front() {
    for encoding in [
        ChunkEncoding::Histogram,
        ChunkEncoding::FloatHistogram,
        ChunkEncoding::HistogramSt,
        ChunkEncoding::FloatHistogramSt,
    ] {
        assert!(EncodedChunk::new(encoding, &[0, 0]).is_err());
        let empty = EncodedChunk::new(encoding, &[0, 0, 0]).unwrap();
        assert_eq!(empty.num_samples(), 0);
        assert_eq!(empty.samples().unwrap().count(), 0);
    }
    // Encodings 5 and 6 keep the counter-reset hint in the top two bits of
    // the count.
    for (encoding, header) in [
        (ChunkEncoding::HistogramSt, [0xc0, 0x05, 0x00]),
        (ChunkEncoding::FloatHistogramSt, [0xc0, 0x05, 0x00]),
        (ChunkEncoding::Histogram, [0x00, 0x05, 0xc0]),
        (ChunkEncoding::FloatHistogram, [0x00, 0x05, 0xc0]),
    ] {
        let chunk = EncodedChunk::new(encoding, &header).unwrap();
        assert_eq!(chunk.num_samples(), 5, "encoding {encoding}");
    }
}
