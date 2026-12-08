use prometheus_tsdb::{CounterResetHint, FloatHistogram, Histogram, Sample, SampleValue, Span};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
pub fn unhex(s: &str) -> Vec<u8> {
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
pub fn input(v: &Value) -> Sample<SampleValue> {
    let hint = match v["hint"].as_u64().unwrap() {
        0 => CounterResetHint::Unknown,
        1 => CounterResetHint::Reset,
        2 => CounterResetHint::NotReset,
        _ => CounterResetHint::Gauge,
    };
    let value = if v["kind"] == "scalar" {
        SampleValue::Float(float(&v["bits"]))
    } else if v["kind"] == "integer" {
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
        start_timestamp: (start != 0).then_some(start),
        value,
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
pub fn point(sample: Sample<SampleValue>) -> Value {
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
        SampleValue::Float(v) => {
            p["kind"] = json!("scalar");
            p["bits"] = json!(bits(v));
            p["hint"] = json!(0);
        }
    }
    p
}
pub fn normalize(v: &mut Value) {
    if v["kind"] == "scalar" {
        *v = json!({"time":v["time"],"start":v["start"],"kind":"scalar","bits":v["bits"],"hint":0});
        return;
    }
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if v[field].is_null() {
            v[field] = json!([])
        }
    }
}
