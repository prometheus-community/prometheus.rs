//! Integer histogram decoding compared with Go chunk payloads and Go's
//! iterator output for the same chunks.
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
// Formats a decoded sample like the generator formats Go's iterator output.
fn point(sample: Sample<SampleValue>) -> Value {
    let SampleValue::Histogram(h) = sample.value else {
        panic!("integer histogram expected, got {:?}", sample.value);
    };
    json!({
        "time": sample.timestamp,
        "start": sample.start_timestamp.map_or(0, NonZeroI64::get),
        "kind": "integer",
        "hint": hint(h.counter_reset_hint),
        "schema": h.schema,
        "threshold": bits(h.zero_threshold),
        "sum": bits(h.sum),
        "count": h.count,
        "zero": h.zero_count,
        "positive": spans(&h.positive_spans),
        "negative": spans(&h.negative_spans),
        "pb": h.positive_buckets,
        "nb": h.negative_buckets,
        "custom": h.custom_values.iter().copied().map(bits).collect::<Vec<_>>(),
    })
}
fn normalize(v: &mut Value) {
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if v[field].is_null() {
            v[field] = json!([])
        }
    }
}

#[test]
fn integer_histograms_decode_go_payloads_like_go() -> Result<()> {
    let bytes = include_bytes!("../../../testdata/tsdb/histogram-encoding.jsonl.zst");
    let decoder = ruzstd::decoding::StreamingDecoder::new(Cursor::new(bytes)).unwrap();
    let mut cases = 0;
    let mut capacities = 0;
    for line in BufReader::new(decoder).lines() {
        let record: Record = serde_json::from_str(&line.unwrap()).unwrap();
        match record {
            // Encodings 3 and 6 are float histograms.
            Record::Case(case) if matches!(case.encoding, 2 | 5) && case.error_index == 0 => {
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
            Record::Capacity(case) if matches!(case.encoding, 2 | 5) => {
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
                    assert!(matches!(sample.value, SampleValue::Histogram(_)));
                    decoded += 1;
                }
                assert_eq!(decoded, case.count);
            }
            _ => {}
        }
    }
    assert_eq!((cases, capacities), (1527, 2));
    Ok(())
}

#[test]
fn histogram_headers_are_validated_up_front() {
    for encoding in [ChunkEncoding::Histogram, ChunkEncoding::HistogramSt] {
        assert!(EncodedChunk::new(encoding, &[0, 0]).is_err());
        let empty = EncodedChunk::new(encoding, &[0, 0, 0]).unwrap();
        assert_eq!(empty.num_samples(), 0);
        assert_eq!(empty.samples().unwrap().count(), 0);
    }
    // Encoding 5 keeps the counter-reset hint in the top two bits of the count.
    let chunk = EncodedChunk::new(ChunkEncoding::HistogramSt, &[0xc0, 0x05, 0x00]).unwrap();
    assert_eq!(chunk.num_samples(), 5);
    let chunk = EncodedChunk::new(ChunkEncoding::Histogram, &[0x00, 0x05, 0xc0]).unwrap();
    assert_eq!(chunk.num_samples(), 5);
}
