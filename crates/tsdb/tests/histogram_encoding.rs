//! Histogram recoding compared with independent Go append-only chunk encoders.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    ChunkEncoding, CounterResetHint, EncodedChunk, FloatHistogram, Histogram, Result, Sample,
    SampleValue, Span,
};
use serde::{Deserialize, de::DeserializeOwned};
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
fn float(v: &Value) -> f64 {
    f64::from_bits(u64::from_str_radix(v.as_str().unwrap(), 16).unwrap())
}
fn typed<T: DeserializeOwned>(v: &Value) -> T {
    serde_json::from_value(v.clone()).unwrap()
}
fn decode_spans(v: &Value) -> Vec<Span> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|s| Span {
            offset: s["Offset"].as_i64().unwrap() as i32,
            length: s["Length"].as_u64().unwrap() as u32,
        })
        .collect()
}
fn decode_floats(v: &Value) -> Vec<f64> {
    v.as_array().unwrap().iter().map(float).collect()
}
fn input(v: &Value) -> Sample<SampleValue> {
    let hint = match v["hint"].as_u64().unwrap() {
        0 => CounterResetHint::Unknown,
        1 => CounterResetHint::Reset,
        2 => CounterResetHint::NotReset,
        _ => CounterResetHint::Gauge,
    };
    let value = if v["kind"] == "integer" {
        SampleValue::Histogram(Box::new(Histogram {
            counter_reset_hint: hint,
            schema: typed(&v["schema"]),
            zero_threshold: float(&v["threshold"]),
            sum: float(&v["sum"]),
            count: typed(&v["count"]),
            zero_count: typed(&v["zero"]),
            positive_spans: decode_spans(&v["positive"]),
            negative_spans: decode_spans(&v["negative"]),
            positive_buckets: typed(&v["pb"]),
            negative_buckets: typed(&v["nb"]),
            custom_values: decode_floats(&v["custom"]),
        }))
    } else {
        SampleValue::FloatHistogram(Box::new(FloatHistogram {
            counter_reset_hint: hint,
            schema: typed(&v["schema"]),
            zero_threshold: float(&v["threshold"]),
            sum: float(&v["sum"]),
            count: float(&v["count"]),
            zero_count: float(&v["zero"]),
            positive_spans: decode_spans(&v["positive"]),
            negative_spans: decode_spans(&v["negative"]),
            positive_buckets: decode_floats(&v["pb"]),
            negative_buckets: decode_floats(&v["nb"]),
            custom_values: decode_floats(&v["custom"]),
        }))
    };
    let start = v["start"].as_i64().unwrap();
    Sample {
        timestamp: v["time"].as_i64().unwrap(),
        start_timestamp: NonZeroI64::new(start),
        value,
    }
}
fn encode(encoding: u8, samples: &[Sample<SampleValue>]) -> Result<EncodedChunk<'static>> {
    if matches!(encoding, 2 | 5) {
        let samples: Vec<_> = samples
            .iter()
            .map(|s| {
                s.clone().map(|v| {
                    if let SampleValue::Histogram(h) = v {
                        *h
                    } else {
                        panic!("wrong type")
                    }
                })
            })
            .collect();
        EncodedChunk::from_histogram_samples(&samples, encoding == 5)
    } else {
        let samples: Vec<_> = samples
            .iter()
            .map(|s| {
                s.clone().map(|v| {
                    if let SampleValue::FloatHistogram(h) = v {
                        *h
                    } else {
                        panic!("wrong type")
                    }
                })
            })
            .collect();
        EncodedChunk::from_float_histogram_samples(&samples, encoding == 6)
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
        _ => panic!("histogram expected"),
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
fn append_only_histograms_match_go_bytes_and_decoded_fields() -> Result<()> {
    let bytes = include_bytes!("../../../testdata/tsdb/histogram-encoding.jsonl.zst");
    let decoder = ruzstd::decoding::StreamingDecoder::new(Cursor::new(bytes)).unwrap();
    let mut cases = 0;
    let mut snapshots = 0;
    let mut errors = 0;
    let mut capacities = 0;
    for line in BufReader::new(decoder).lines() {
        let record: Record = serde_json::from_str(&line.unwrap()).unwrap();
        match record {
            Record::Case(mut case) => {
                cases += 1;
                for p in case.points.iter_mut().chain(&mut case.decoded) {
                    normalize(p)
                }
                let samples: Vec<_> = case.points.iter().map(input).collect();
                for snapshot in case.snapshots {
                    snapshots += 1;
                    let chunk = encode(case.encoding, &samples[..snapshot.count])?;
                    assert_eq!(chunk.encoding(), ChunkEncoding::try_from(case.encoding)?);
                    assert_eq!(chunk.encoding().as_u8(), case.encoding);
                    assert_eq!(chunk.num_samples(), snapshot.count);
                    assert_eq!(
                        chunk.bytes(),
                        unhex(&snapshot.hex),
                        "{} encoding={} prefix={}",
                        case.name,
                        case.encoding,
                        snapshot.count
                    );
                }
                if case.error_index > 0 {
                    errors += 1;
                    assert!(
                        encode(case.encoding, &samples[..case.error_index - 1]).is_ok(),
                        "{}",
                        case.name
                    );
                    assert!(
                        encode(case.encoding, &samples[..case.error_index]).is_err(),
                        "{}",
                        case.name
                    );
                    assert!(encode(case.encoding, &samples).is_err(), "{}", case.name);
                } else {
                    let actual = encode(case.encoding, &samples)?
                        .into_samples()?
                        .map(|s| s.map(point))
                        .collect::<Result<Vec<_>>>()?;
                    assert_eq!(
                        actual, case.decoded,
                        "{} encoding={}",
                        case.name, case.encoding
                    );
                }
            }
            Record::Capacity(case) => {
                capacities += 1;
                let value = if matches!(case.encoding, 2 | 5) {
                    SampleValue::Histogram(Box::default())
                } else {
                    SampleValue::FloatHistogram(Box::default())
                };
                let mut samples: Vec<_> = (0..case.count)
                    .map(|i| Sample {
                        timestamp: i as i64,
                        start_timestamp: None,
                        value: value.clone(),
                    })
                    .collect();
                let chunk = encode(case.encoding, &samples)?;
                assert_eq!(chunk.num_samples(), case.count);
                assert_eq!(chunk.bytes(), unhex(&case.hex));
                samples.push(Sample {
                    timestamp: case.count as i64,
                    start_timestamp: None,
                    value,
                });
                assert!(matches!(
                    (encode(case.encoding, &samples))
                        .as_ref()
                        .map_err(|e| e.kind()),
                    Err(ErrorKind::ChunkCapacityExceeded)
                ));
            }
        }
    }
    assert_eq!(
        (cases, snapshots, errors, capacities),
        (3517, 15861, 232, 4)
    );
    Ok(())
}
#[test]
fn invalid_histogram_layouts_and_reversed_times_fail() {
    for st in [false, true] {
        let mut samples = vec![
            Sample {
                timestamp: 10,
                start_timestamp: None,
                value: Histogram::default()
            };
            2
        ];
        samples[1].timestamp = 9;
        assert!(matches!(
            EncodedChunk::from_histogram_samples(&samples, st)
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::OutOfOrderTimestamp)
        ));
        samples.truncate(1);
        samples[0].value.positive_spans = vec![Span {
            offset: 0,
            length: u32::MAX,
        }];
        assert!(EncodedChunk::from_histogram_samples(&samples, st).is_err());
        samples[0].value.positive_spans.clear();
        samples[0].value.schema = 100;
        assert!(EncodedChunk::from_histogram_samples(&samples, st).is_err());
        let mut floats = vec![
            Sample {
                timestamp: 10,
                start_timestamp: None,
                value: FloatHistogram::default()
            };
            2
        ];
        floats[1].timestamp = 9;
        assert!(EncodedChunk::from_float_histogram_samples(&floats, st).is_err());
        floats.truncate(1);
        floats[0].value.negative_buckets = vec![1.0];
        assert!(EncodedChunk::from_float_histogram_samples(&floats, st).is_err());
    }
}
