//! Replays Go appender sessions against `Db` and compares every result.
//!
//! The oracle is ../../testdata/tsdb/write-api (see its README). Deliberate
//! differences from Go are listed in `EXPECTED_DIFFERENCES` with reasons.
#[path = "support/zst.rs"]
mod zst;

use prometheus_tsdb::{
    Appender, CounterResetHint, Db, DbOptions, ErrorKind, Exemplar, FloatChunkEncoding,
    FloatHistogram, Histogram, Matcher, Metadata, ReplayOptions, Result, Sample, SampleValue, Span,
    Tombstones, Tsdb, WalCompression,
};
use serde_json::{Value, json};
use std::collections::HashMap;

/// Go readers see out-of-order commits made after they opened, list series
/// created later and report the live head range. Rust views are isolated; the
/// test separately checks that each read equals the view's creation dump.
const ISOLATION: &str = "Go querier isolation is weaker";
/// Go drops a float stale marker converted to a histogram when a histogram
/// follows in the same appender, but recovers it on WAL replay. Rust keeps it,
/// matching Go's replay of the same records.
const STALE: &str = "Go drops batched histogram stale markers live";
/// Go logs a series record only when its creating appender commits, so another
/// appender's earlier commit for that series is lost on replay
/// (prometheus/prometheus#20553). Rust logs pending series first.
const RACE: &str = "Go WAL series ordering race";
/// (scenario, op index, reason): results where this crate deliberately differs.
const EXPECTED_DIFFERENCES: &[(&str, usize, &str)] = &[
    ("isolation_inorder", 10, ISOLATION),
    ("isolation_inorder", 11, ISOLATION),
    ("isolation_ooo", 10, ISOLATION),
    ("isolation_ooo", 11, ISOLATION),
    ("random_seed_1_window_0_cap_32", 137, ISOLATION),
    ("random_seed_1_window_0_cap_32", 176, ISOLATION),
    ("random_seed_1_window_0_cap_32", 209, ISOLATION),
    ("random_seed_1_window_0_cap_32", 432, ISOLATION),
    ("random_seed_1_window_0_cap_32", 450, ISOLATION),
    ("random_seed_2_window_1800000_cap_32", 320, ISOLATION),
    ("random_seed_3_window_3600000_cap_3", 102, ISOLATION),
    ("random_seed_3_window_3600000_cap_3", 273, ISOLATION),
    ("random_seed_3_window_3600000_cap_3", 516, ISOLATION),
    ("random_seed_4_window_7200000_cap_1", 548, ISOLATION),
    ("random_seed_4_window_7200000_cap_1", 629, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 29, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 145, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 410, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 432, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 440, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 503, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 623, ISOLATION),
    ("random_seed_5_window_1800000_cap_8", 730, ISOLATION),
    ("stale_marker_then_histograms_same_appender", 15, STALE),
    ("random_seed_1_window_0_cap_32", 298, STALE),
    ("random_seed_1_window_0_cap_32", 308, STALE),
    ("random_seed_1_window_0_cap_32", 352, STALE),
    ("random_seed_1_window_0_cap_32", 591, STALE),
    ("random_seed_1_window_0_cap_32", 635, STALE),
    ("interleaved_appenders_new_series", 8, RACE),
    ("random_seed_1_window_0_cap_32", 637, RACE),
];

/// (scenario, file, reason): files whose bytes deliberately differ from Go's.
/// Every WAL sample record matches; the race fix regroups series records, and
/// the stale-marker difference changes which samples reach the WBL and OOO chunks.
const EXPECTED_FILE_DIFFERENCES: &[(&str, &str, &str)] = &[
    ("interleaved_appenders_new_series", "wal/00000000", RACE),
    ("random_seed_1_window_0_cap_32", "wal/00000000", RACE),
    ("random_seed_1_window_0_cap_32", "chunks_head/000001", STALE),
    ("random_seed_1_window_0_cap_32", "chunks_head/000002", STALE),
    ("random_seed_2_window_1800000_cap_32", "wal/00000000", RACE),
    ("random_seed_2_window_1800000_cap_32", "wal/00000001", RACE),
    ("random_seed_2_window_1800000_cap_32", "wal/00000002", RACE),
    ("random_seed_2_window_1800000_cap_32", "wbl/00000001", STALE),
    ("random_seed_2_window_1800000_cap_32", "wbl/00000002", STALE),
    (
        "random_seed_2_window_1800000_cap_32",
        "chunks_head/000002",
        STALE,
    ),
    ("random_seed_3_window_3600000_cap_3", "wal/00000000", RACE),
    ("random_seed_3_window_3600000_cap_3", "wbl/00000000", STALE),
    (
        "random_seed_3_window_3600000_cap_3",
        "chunks_head/000001",
        STALE,
    ),
    ("random_seed_4_window_7200000_cap_1", "wal/00000000", RACE),
    ("random_seed_4_window_7200000_cap_1", "wal/00000001", RACE),
    ("random_seed_5_window_1800000_cap_8", "wal/00000000", RACE),
    ("random_seed_5_window_1800000_cap_8", "wbl/00000000", STALE),
    (
        "random_seed_5_window_1800000_cap_8",
        "chunks_head/000001",
        STALE,
    ),
];

// Go's dirState: blocks without their ULIDs, and log file names.
fn dir_state(root: &std::path::Path) -> Value {
    fn names(dir: &std::path::Path, prefix: &str, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let entry = entry.unwrap();
            let name = format!("{prefix}{}", entry.file_name().to_str().unwrap());
            if entry.file_type().unwrap().is_dir() {
                names(&entry.path(), &format!("{name}/"), out);
            } else {
                out.push(name);
            }
        }
    }
    let listed = |sub: &str| {
        let mut out = Vec::new();
        names(&root.join(sub), "", &mut out);
        out.sort();
        out
    };
    let mut blocks = Vec::new();
    for entry in std::fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let Ok(meta) = std::fs::read(entry.path().join("meta.json")) else {
            continue;
        };
        let meta: Value = serde_json::from_slice(&meta).unwrap();
        let mut files = Vec::new();
        names(&entry.path(), "", &mut files);
        // Go writes tombstones in map order: with several series only the
        // decoded intervals are comparable.
        let stones = std::fs::read(entry.path().join("tombstones"))
            .map(|bytes| Tombstones::from_bytes(&bytes).unwrap())
            .unwrap_or_default();
        let digests: serde_json::Map<String, Value> = files
            .into_iter()
            .filter(|name| {
                name != "meta.json" && (name != "tombstones" || stones.iter().len() <= 1)
            })
            .map(|name| {
                let digest = sha256(&std::fs::read(entry.path().join(&name)).unwrap());
                let digest: String = digest.iter().map(|b| format!("{b:02x}")).collect();
                (name, json!(digest))
            })
            .collect();
        let compaction = &meta["compaction"];
        let count = |key: &str| compaction[key].as_array().map_or(0, Vec::len);
        blocks.push(json!({
            "min_time": meta["minTime"], "max_time": meta["maxTime"],
            "level": compaction["level"], "sources": count("sources"), "parents": count("parents"),
            "hints": compaction["hints"].as_array().cloned().unwrap_or_default(),
            "num_samples": meta["stats"]["numSamples"].as_u64().unwrap_or(0),
            "num_series": meta["stats"]["numSeries"].as_u64().unwrap_or(0),
            "num_chunks": meta["stats"]["numChunks"].as_u64().unwrap_or(0),
            "digests": digests,
        }));
        let block = blocks.last_mut().unwrap();
        if let Some(count) = meta["stats"]["numTombstones"].as_u64() {
            block["num_tombstones"] = json!(count);
        }
        let intervals: Vec<Value> = stones
            .iter()
            .flat_map(|(reference, intervals)| {
                intervals
                    .iter()
                    .map(move |i| json!([reference.get(), i.start(), i.end()]))
            })
            .collect();
        if !intervals.is_empty() {
            block["tombstones"] = json!(intervals);
        }
    }
    let key = |b: &Value| {
        (
            b["min_time"].as_i64(),
            b["max_time"].as_i64(),
            b["level"].as_i64(),
        )
    };
    blocks.sort_by_key(key);
    json!({
        "blocks": blocks,
        "wal": listed("wal"),
        "wbl": listed("wbl"),
        "chunks_head": listed("chunks_head"),
    })
}

fn file_digests(root: &std::path::Path) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    for sub in ["wal", "wbl", "chunks_head"] {
        let Ok(entries) = std::fs::read_dir(root.join(sub)) else {
            continue;
        };
        for entry in entries {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                // Checkpoints: hash their segments too.
                for file in std::fs::read_dir(entry.path()).unwrap() {
                    let file = file.unwrap();
                    let digest = sha256(&std::fs::read(file.path()).unwrap());
                    let name = format!(
                        "{sub}/{}/{}",
                        entry.file_name().to_str().unwrap(),
                        file.file_name().to_str().unwrap()
                    );
                    out.insert(name, digest.iter().map(|b| format!("{b:02x}")).collect());
                }
                continue;
            }
            let digest = sha256(&std::fs::read(entry.path()).unwrap());
            let name = format!("{sub}/{}", entry.file_name().to_str().unwrap());
            out.insert(name, digest.iter().map(|b| format!("{b:02x}")).collect());
        }
    }
    out
}

// FIPS 180-4 SHA-256, enough for comparing fixture digests without a dependency.
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&((data.len() as u64) * 8).to_be_bytes());
    for block in message.chunks(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(block[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut v = h;
        for i in 0..64 {
            let s1 = v[4].rotate_right(6) ^ v[4].rotate_right(11) ^ v[4].rotate_right(25);
            let ch = (v[4] & v[5]) ^ (!v[4] & v[6]);
            let t1 = v[7]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = v[0].rotate_right(2) ^ v[0].rotate_right(13) ^ v[0].rotate_right(22);
            let maj = (v[0] & v[1]) ^ (v[0] & v[2]) ^ (v[1] & v[2]);
            let t2 = s0.wrapping_add(maj);
            v = [
                t1.wrapping_add(t2),
                v[0],
                v[1],
                v[2],
                v[3].wrapping_add(t1),
                v[4],
                v[5],
                v[6],
            ];
        }
        for (state, value) in h.iter_mut().zip(v) {
            *state = state.wrapping_add(value);
        }
    }
    let mut out = [0; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[test]
fn sha256_matches_known_digests() {
    let hex = |d: [u8; 32]| d.iter().map(|b| format!("{b:02x}")).collect::<String>();
    assert_eq!(
        hex(sha256(b"")),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        hex(sha256(&[b'a'; 1000])),
        "41edece42d63e8d9bf515a9ba6932e1c20cbc9f5a5d134645adb5db1b9737ea3"
    );
}

fn hex(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

fn float(value: &Value) -> f64 {
    f64::from_bits(u64::from_str_radix(value.as_str().unwrap(), 16).unwrap())
}

fn labels(value: &Value) -> Vec<(String, String)> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| {
            (
                pair[0].as_str().unwrap().to_owned(),
                pair[1].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn spans(value: &Value) -> Vec<Span> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|span| Span {
            offset: span["offset"].as_i64().unwrap() as i32,
            length: span["length"].as_u64().unwrap() as u32,
        })
        .collect()
}

fn hint(value: &Value) -> CounterResetHint {
    match value.as_u64().unwrap() {
        0 => CounterResetHint::Unknown,
        1 => CounterResetHint::Reset,
        2 => CounterResetHint::NotReset,
        _ => CounterResetHint::Gauge,
    }
}

fn hint_code(hint: CounterResetHint) -> u8 {
    match hint {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}

fn floats(value: &Value) -> Vec<f64> {
    value.as_array().unwrap().iter().map(float).collect()
}

fn value(kind: &str, value: &Value) -> SampleValue {
    match kind {
        "float" => SampleValue::Float(float(value)),
        "histogram" => SampleValue::Histogram(Box::new(Histogram {
            counter_reset_hint: hint(&value["hint"]),
            schema: value["schema"].as_i64().unwrap() as i32,
            zero_threshold: float(&value["zero_threshold"]),
            zero_count: value["zero_count"].as_u64().unwrap(),
            count: value["count"].as_u64().unwrap(),
            sum: float(&value["sum"]),
            positive_spans: spans(&value["positive_spans"]),
            negative_spans: spans(&value["negative_spans"]),
            positive_buckets: ints(&value["positive_buckets"]),
            negative_buckets: ints(&value["negative_buckets"]),
            custom_values: floats(&value["custom_values"]),
        })),
        _ => SampleValue::FloatHistogram(Box::new(FloatHistogram {
            counter_reset_hint: hint(&value["hint"]),
            schema: value["schema"].as_i64().unwrap() as i32,
            zero_threshold: float(&value["zero_threshold"]),
            zero_count: float(&value["zero_count"]),
            count: float(&value["count"]),
            sum: float(&value["sum"]),
            positive_spans: spans(&value["positive_spans"]),
            negative_spans: spans(&value["negative_spans"]),
            positive_buckets: floats(&value["positive_buckets"]),
            negative_buckets: floats(&value["negative_buckets"]),
            custom_values: floats(&value["custom_values"]),
        })),
    }
}

fn ints(value: &Value) -> Vec<i64> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect()
}

fn spans_json(spans: &[Span]) -> Value {
    spans
        .iter()
        .map(|span| json!({"offset": span.offset, "length": span.length}))
        .collect()
}

fn value_json(value: &SampleValue) -> (&'static str, Value) {
    match value {
        SampleValue::Float(v) => ("float", json!(hex(*v))),
        SampleValue::Histogram(h) => (
            "histogram",
            json!({
                "hint": hint_code(h.counter_reset_hint), "schema": h.schema,
                "zero_threshold": hex(h.zero_threshold), "zero_count": h.zero_count,
                "count": h.count, "sum": hex(h.sum),
                "positive_spans": spans_json(&h.positive_spans),
                "negative_spans": spans_json(&h.negative_spans),
                "positive_buckets": h.positive_buckets, "negative_buckets": h.negative_buckets,
                "custom_values": h.custom_values.iter().map(|v| hex(*v)).collect::<Vec<_>>(),
            }),
        ),
        SampleValue::FloatHistogram(h) => (
            "float_histogram",
            json!({
                "hint": hint_code(h.counter_reset_hint), "schema": h.schema,
                "zero_threshold": hex(h.zero_threshold), "zero_count": hex(h.zero_count),
                "count": hex(h.count), "sum": hex(h.sum),
                "positive_spans": spans_json(&h.positive_spans),
                "negative_spans": spans_json(&h.negative_spans),
                "positive_buckets": h.positive_buckets.iter().map(|v| hex(*v)).collect::<Vec<_>>(),
                "negative_buckets": h.negative_buckets.iter().map(|v| hex(*v)).collect::<Vec<_>>(),
                "custom_values": h.custom_values.iter().map(|v| hex(*v)).collect::<Vec<_>>(),
            }),
        ),
    }
}

fn dump(view: &Tsdb, exemplars: bool) -> Result<Value> {
    let query = view.querier(i64::MIN..i64::MAX)?;
    let mut series_out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let labels: Vec<Value> = series
            .labels()
            .iter()
            .map(|l| json!([l.name, l.value]))
            .collect();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let (kind, value) = value_json(&sample.value);
            samples.push(json!({
                "t": sample.timestamp,
                "st": sample.start_timestamp.unwrap_or(0),
                "type": kind,
                "value": value,
            }));
        }
        series_out.push(json!({"labels": labels, "samples": samples}));
    }
    // Postings-backed selection and discovery must agree with the full scan.
    let names: Vec<String> = series_out
        .iter()
        .flat_map(|series| series["labels"].as_array().unwrap().clone())
        .filter(|pair| pair[0] == "__name__")
        .map(|pair| pair[1].as_str().unwrap().to_owned())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let indexed: Vec<String> = query
        .label_values("__name__", &[])?
        .into_iter()
        .map(str::to_owned)
        .collect();
    let matched = query
        .select(&[prometheus_tsdb::Matcher::regex("__name__", ".+")?])?
        .count();
    let named = series_out
        .iter()
        .filter(|series| {
            series["labels"]
                .as_array()
                .unwrap()
                .iter()
                .any(|pair| pair[0] == "__name__")
        })
        .count();
    assert_eq!(
        (indexed, matched),
        (names, named),
        "head index disagrees with series"
    );
    let mut out = json!({"series": series_out});
    let head = view.head_reader();
    if let (Some(min), Some(max)) = (head.min_time(), head.max_time())
        && min <= max
    {
        out["head"] = json!({"min_time": min, "max_time": max});
    }
    if exemplars {
        let query = view.exemplar_querier(i64::MIN..i64::MAX)?;
        let groups: [&[prometheus_tsdb::Matcher]; 1] = [&[]];
        let mut series = Vec::new();
        for result in query.select(&groups)? {
            let result = result?;
            let labels: Vec<Value> = result.labels().map(|l| json!([l.name, l.value])).collect();
            let exemplars: Vec<Value> = result
                .exemplars()
                .iter()
                .map(|e| {
                    json!({
                        "labels": e.labels.iter().map(|(n, v)| json!([n, v])).collect::<Vec<_>>(),
                        "value": hex(e.value), "t": e.timestamp,
                    })
                })
                .collect();
            series.push(json!({"labels": labels, "exemplars": exemplars}));
        }
        out["exemplars"] = json!(series);
    }
    Ok(out)
}

fn class(result: &Result<impl Sized>) -> String {
    let Err(error) = result else {
        return String::new();
    };
    match error.kind() {
        ErrorKind::OutOfOrderSample => "out_of_order",
        ErrorKind::OutOfBounds => "out_of_bounds",
        ErrorKind::TooOldSample => "too_old",
        ErrorKind::DuplicateSampleForTimestamp => "duplicate",
        ErrorKind::OutOfOrderExemplar => "out_of_order_exemplar",
        ErrorKind::DuplicateExemplar => "duplicate_exemplar",
        ErrorKind::ExemplarLabelsTooLong => "exemplar_labels_too_long",
        ErrorKind::EmptyLabels => "empty_labels",
        ErrorKind::DuplicateLabelName(_) => "duplicate_label_names",
        ErrorKind::InvalidHistogram(_) => "invalid_histogram",
        ErrorKind::SeriesNotFound => "series_not_found",
        other => return format!("other:{other}"),
    }
    .to_owned()
}

fn metric_type(name: &str) -> u8 {
    match name {
        "counter" => 1,
        "gauge" => 2,
        "histogram" => 3,
        "gaugehistogram" => 4,
        "summary" => 5,
        "info" => 6,
        "stateset" => 7,
        _ => 0,
    }
}

fn options(value: &Value) -> DbOptions {
    let store_st = value["store_st"].as_bool().unwrap();
    // Go's head chunk range is the minimum block duration.
    let min_block = value["min_block_duration_ms"].as_i64().unwrap_or(2 * HOUR);
    DbOptions {
        replay: ReplayOptions {
            chunk_range_ms: min_block,
            out_of_order_cap_max: value["out_of_order_cap_max"].as_u64().unwrap() as u8,
            samples_per_chunk: value["samples_per_chunk"].as_u64().unwrap() as u16,
            max_exemplars: value["max_exemplars"].as_u64().unwrap() as usize,
            float_chunk_encoding: match store_st {
                true => FloatChunkEncoding::Xor2,
                false => FloatChunkEncoding::Xor,
            },
            store_histogram_start_timestamps: store_st,
            ..ReplayOptions::default()
        },
        out_of_order_time_window_ms: value["out_of_order_time_window_ms"].as_i64().unwrap(),
        store_start_timestamps: store_st,
        min_block_duration_ms: min_block,
        max_block_duration_ms: value["max_block_duration_ms"].as_i64().unwrap_or(2 * HOUR),
        retention_duration_ms: value["retention_duration_ms"]
            .as_i64()
            .unwrap_or(15 * 24 * HOUR),
        max_bytes: value["max_bytes"].as_i64().unwrap_or(0),
        wal_segment_size: value["wal_segment_size"]
            .as_u64()
            .map_or(DbOptions::default().wal_segment_size, |size| size as usize),
        wal_compression: match value["wal_compression"].as_str() {
            None => WalCompression::None,
            Some("snappy") => WalCompression::Snappy,
            Some("zstd") => WalCompression::Zstd,
            Some(other) => panic!("unknown wal_compression {other}"),
        },
        // Go's oracle disables background compaction after each open.
        auto_compaction: false,
        // Go m-maps only on `mmap` ops, after commits with `mmap_on_commit`
        // (see `Run::mmap_on_commit`) and on close: its minute loop never
        // fires in a run of a few seconds, and a slow Rust run must not either.
        head_chunks_mmap_interval: None,
        ..DbOptions::default()
    }
}

const HOUR: i64 = 3_600_000;

struct Run {
    // Dumps also describe blocks and log files, as Go's compaction dumps do.
    files: bool,
    path: std::path::PathBuf,
    options: DbOptions,
    db: Option<Db>,
    appenders: HashMap<u64, Appender>,
    queriers: HashMap<u64, (Tsdb, Value)>,
    // A compaction running concurrently, from `compact_start`.
    compacting: Option<std::thread::JoinHandle<Result<()>>>,
    // Violations of isolation or durability, independent of Go.
    failures: Vec<String>,
    // Reopening may change the data, as it does in Go; see `REOPEN_CHANGES`.
    reopen_changes: bool,
    // Like Go's oracle, call `mmap_head_chunks` after every successful
    // commit, whatever it carried.
    mmap_on_commit: bool,
}

/// (scenario, reason): scenarios whose data changes on reopen, in Go as in
/// Rust. Every dump still matches Go's.
const REOPEN_CHANGES: &[(&str, &str)] = &[(
    "clean_tombstones_keeps_hints",
    "deleted out-of-order samples already compacted into a block come back \
     on reopen: replay reloads their out-of-order chunks from chunks_head, \
     as Go's loadMmappedChunks does (#111)",
)];

impl Run {
    fn db(&self) -> &Db {
        self.db.as_ref().unwrap()
    }

    fn op(&mut self, op: &Value, exemplars: bool) -> Result<Value> {
        let app = op["app"].as_u64().unwrap_or(0);
        let error = match op["op"].as_str().unwrap() {
            "appender" => {
                let appender = self.db().appender();
                self.appenders.insert(app, appender);
                String::new()
            }
            "append" => {
                let appender = self.appenders.get_mut(&app).unwrap();
                let discard = op["discard_ooo"].as_bool().unwrap_or(false);
                appender.set_discard_out_of_order(discard);
                let st = op["st"].as_i64().unwrap();
                let result = appender.append_sample(
                    None,
                    &labels(&op["labels"]),
                    Sample {
                        timestamp: op["t"].as_i64().unwrap(),
                        start_timestamp: (st != 0).then_some(st),
                        value: value(op["kind"].as_str().unwrap(), &op["value"]),
                    },
                );
                appender.set_discard_out_of_order(false);
                class(&result)
            }
            "bulk" => {
                let appender = self.appenders.get_mut(&app).unwrap();
                let base = labels(&op["labels"]);
                let mut result = Ok(());
                for i in op["from"].as_u64().unwrap_or(0)..op["count"].as_u64().unwrap() {
                    let mut series = base.clone();
                    series.push(("i".to_owned(), i.to_string()));
                    series.sort();
                    result = appender
                        .append_sample(
                            None,
                            &series,
                            Sample {
                                timestamp: op["t"].as_i64().unwrap(),
                                start_timestamp: None,
                                value: value("float", &op["value"]),
                            },
                        )
                        .map(drop);
                    if result.is_err() {
                        break;
                    }
                }
                class(&result)
            }
            "exemplar" => {
                let appender = self.appenders.get_mut(&app).unwrap();
                let exemplar = &op["exemplar"];
                class(&appender.append_exemplar(
                    None,
                    &labels(&op["labels"]),
                    Exemplar {
                        labels: labels(&exemplar["labels"]),
                        timestamp: exemplar["t"].as_i64().unwrap(),
                        value: float(&exemplar["value"]),
                        has_timestamp: true,
                    },
                ))
            }
            "metadata" => {
                let appender = self.appenders.get_mut(&app).unwrap();
                let metadata = &op["metadata"];
                class(&appender.update_metadata(
                    None,
                    &labels(&op["labels"]),
                    Metadata {
                        metric_type: metric_type(metadata["type"].as_str().unwrap()),
                        unit: metadata["unit"].as_str().unwrap().to_owned(),
                        help: metadata["help"].as_str().unwrap().to_owned(),
                    },
                ))
            }
            "commit" => {
                let result = self.appenders.remove(&app).unwrap().commit();
                if result.is_ok() && self.mmap_on_commit {
                    self.db().mmap_head_chunks()?;
                }
                class(&result)
            }
            "rollback" => class(&self.appenders.remove(&app).unwrap().rollback()),
            "querier" => {
                let view = self.db().view()?;
                let created = dump(&view, exemplars)?;
                self.queriers
                    .insert(op["q"].as_u64().unwrap(), (view, created));
                String::new()
            }
            "read" => {
                let (view, created) = self.queriers.remove(&op["q"].as_u64().unwrap()).unwrap();
                let read = dump(&view, exemplars)?;
                if read != created {
                    self.failures
                        .push(format!("view changed after creation: {op}"));
                }
                let mut read = read;
                if self.files {
                    read["files"] = dir_state(&self.path);
                }
                return Ok(json!({"error": "", "dump": read}));
            }
            "dump" => {
                let view = self.db().view()?;
                let mut out = dump(&view, exemplars)?;
                if self.files {
                    out["files"] = dir_state(&self.path);
                }
                return Ok(json!({"error": "", "dump": out}));
            }
            "compact" => class(&self.db().compact()),
            "mmap" => class(&self.db().mmap_head_chunks()),
            "delete" => {
                let matchers: Vec<Matcher> = op["matchers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|m| {
                        let (kind, name, value) = (
                            m[0].as_str().unwrap(),
                            m[1].as_str().unwrap(),
                            m[2].as_str().unwrap(),
                        );
                        match kind {
                            "=" => Ok(Matcher::equal(name, value)),
                            "!=" => Ok(Matcher::not_equal(name, value)),
                            "=~" => Matcher::regex(name, value),
                            "!~" => Matcher::not_regex(name, value),
                            other => panic!("matcher type {other}"),
                        }
                    })
                    .collect::<Result<_>>()?;
                let range = op["mint"].as_i64().unwrap()..=op["maxt"].as_i64().unwrap();
                class(&self.db().delete(range, &matchers))
            }
            "clean_tombstones" => class(&self.db().clean_tombstones()),
            "compact_start" => {
                let db = self.db().clone();
                self.compacting = Some(std::thread::spawn(move || db.compact()));
                // Go sleeps a second; the compaction reaches its wait first.
                std::thread::sleep(std::time::Duration::from_millis(300));
                String::new()
            }
            "compact_wait" => class(&self.compacting.take().unwrap().join().unwrap()),
            "reopen" => {
                assert!(self.appenders.is_empty() && self.queriers.is_empty());
                let mut before = dump(&self.db().view()?, exemplars)?;
                if std::env::var_os("TSDB_WRITE_API_TRACE").is_some() {
                    eprintln!("before reopen: {before}");
                }
                self.db = None;
                self.db = Some(Db::open_with_options(&self.path, self.options.clone())?);
                // Data must survive reopening; replay may lower the head minimum.
                let view = self.db().view()?;
                let mut after = dump(&view, exemplars)?;
                before["head"].take();
                after["head"].take();
                // Exemplars are not in blocks: like Go, replay drops those
                // before its minimum valid time. Everything else must stay.
                let min_valid = view.replay_stats().min_valid_time;
                if let Some(groups) = before.get_mut("exemplars").and_then(Value::as_array_mut) {
                    for group in groups.iter_mut() {
                        let kept = group["exemplars"].as_array_mut().unwrap();
                        kept.retain(|e| e["t"].as_i64().unwrap() >= min_valid);
                    }
                    groups.retain(|group| !group["exemplars"].as_array().unwrap().is_empty());
                }
                // Size retention may delete blocks while opening, as Go does.
                if before != after && self.options.max_bytes == 0 && !self.reopen_changes {
                    self.failures
                        .push(format!("reopen changed data before {op}"));
                }
                String::new()
            }
            other => panic!("unknown op {other}"),
        };
        Ok(json!({ "error": error }))
    }
}

#[test]
fn rust_appenders_match_go_scenarios() -> Result<()> {
    let scenarios: Vec<Value> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/write-api/scenarios.json.zst"
    )))
    .unwrap();
    assert_eq!(scenarios.len(), 51);
    run_scenarios(&scenarios, EXPECTED_DIFFERENCES, EXPECTED_FILE_DIFFERENCES)
}

#[test]
fn rust_compaction_matches_go_scenarios() -> Result<()> {
    let scenarios: Vec<Value> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/write-api/compaction.json.zst"
    )))
    .unwrap();
    assert_eq!(scenarios.len(), 18);
    run_scenarios(
        &scenarios,
        EXPECTED_COMPACTION_DIFFERENCES,
        EXPECTED_COMPACTION_FILE_DIFFERENCES,
    )
}

#[test]
fn rust_deletion_matches_go_scenarios() -> Result<()> {
    let scenarios: Vec<Value> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/write-api/deletion.json.zst"
    )))
    .unwrap();
    assert_eq!(scenarios.len(), 7);
    run_scenarios(
        &scenarios,
        EXPECTED_DELETION_DIFFERENCES,
        EXPECTED_COMPACTION_FILE_DIFFERENCES,
    )
}

/// Go head queriers read the live head tombstones, so a querier opened
/// before `DB.Delete` loses the deleted samples. Rust views keep them.
const DELETE_ISOLATION: &str = "Go open queriers see later head deletions";

/// Go's `OOOCompactionHead.Tombstones` is empty, so out-of-order compaction
/// writes deleted out-of-order samples into blocks and they reappear. Rust
/// applies head tombstones to out-of-order compaction, as to head compaction.
const OOO_TOMBSTONES: &str = "Go out-of-order compaction ignores head tombstones";

/// (scenario, op index, reason): deletion results that deliberately differ.
const EXPECTED_DELETION_DIFFERENCES: &[(&str, usize, &str)] = &[
    ("delete_head", 166, DELETE_ISOLATION),
    ("delete_out_of_order", 241, OOO_TOMBSTONES),
    ("delete_out_of_order", 243, OOO_TOMBSTONES),
];

/// Go's `OOOCompactionHeadIndexReader.Symbols` delegates to `headIndexReader`,
/// writing every head symbol (including unrelated in-order series) into OOO
/// block indexes. Rust writes only the symbols of the OOO block's series so
/// OOO compaction does not scan all head series under the state lock.
const OOO_SYMBOLS: &str = "Go OOO compaction writes unrelated in-order head symbols";

/// (scenario, op index, reason): compaction results that deliberately differ.
const EXPECTED_COMPACTION_DIFFERENCES: &[(&str, usize, &str)] = &[
    ("out_of_order_compaction", 712, OOO_SYMBOLS),
    ("out_of_order_compaction", 714, OOO_SYMBOLS),
];

/// (scenario, file, reason): closed compaction directories that differ.
const EXPECTED_COMPACTION_FILE_DIFFERENCES: &[(&str, &str, &str)] = &[];

fn run_scenarios(
    scenarios: &[Value],
    expected_differences: &[(&str, usize, &str)],
    expected_file_differences: &[(&str, &str, &str)],
) -> Result<()> {
    let mut differences = Vec::new();
    let mut failures = Vec::new();
    let mut checked = 0;
    let only = std::env::var("TSDB_WRITE_API_ONLY").ok();
    for scenario in scenarios {
        let name = scenario["name"].as_str().unwrap();
        if only.as_ref().is_some_and(|only| only != name) {
            continue;
        }
        let path =
            std::env::temp_dir().join(format!("tsdb-rs-write-api-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let options = options(&scenario["options"]);
        let exemplars = scenario["options"]["max_exemplars"].as_u64().unwrap() > 0;
        let files = scenario["options"]["compaction"].as_bool().unwrap_or(false);
        let mut run = Run {
            files,
            db: Some(Db::open_with_options(&path, options.clone())?),
            path: path.clone(),
            options,
            appenders: HashMap::new(),
            queriers: HashMap::new(),
            compacting: None,
            failures: Vec::new(),
            reopen_changes: REOPEN_CHANGES.iter().any(|(n, _)| *n == name),
            mmap_on_commit: scenario["options"]["mmap_on_commit"]
                .as_bool()
                .unwrap_or(false),
        };
        let ops = scenario["ops"].as_array().unwrap();
        let results = scenario["results"].as_array().unwrap();
        for (index, (op, expected)) in ops.iter().zip(results).enumerate() {
            let actual = run.op(op, exemplars)?;
            checked += 1;
            if actual != *expected {
                differences.push((name.to_owned(), index, op.clone(), expected.clone(), actual));
            }
        }
        for failure in run.failures.drain(..) {
            failures.push(format!("{name}: {failure}"));
        }
        let last = dump(&run.db().view()?, exemplars)?;
        drop(run);
        // Go's closed directory and this one must hold the same file bytes.
        let expected: std::collections::BTreeMap<String, String> =
            serde_json::from_value(scenario["files"].clone()).unwrap();
        let actual = file_digests(&path);
        let paths: std::collections::BTreeSet<_> = expected.keys().chain(actual.keys()).collect();
        for file in paths {
            if expected.get(file) != actual.get(file)
                && !expected_file_differences
                    .iter()
                    .any(|(n, f, _)| *n == name && f == file)
            {
                failures.push(format!("{name}: {file} differs from Go"));
            }
        }
        for (n, file, _) in expected_file_differences {
            if *n == name && expected.get(*file) == actual.get(*file) {
                failures.push(format!(
                    "{name}: listed file difference {file} no longer occurs"
                ));
            }
        }
        // Keep the final Rust dump and directory for checking with Go `read`.
        if let Ok(keep) = std::env::var("TSDB_WRITE_API_KEEP") {
            let keep = std::path::Path::new(&keep).join(name);
            std::fs::create_dir_all(&keep).unwrap();
            std::fs::write(keep.join("rust-dump.json"), last.to_string()).unwrap();
            std::fs::write(keep.join("options.json"), scenario["options"].to_string()).unwrap();
            let _ = std::fs::remove_dir_all(keep.join("data"));
            std::fs::rename(&path, keep.join("data")).unwrap();
        } else {
            let _ = std::fs::remove_dir_all(&path);
        }
    }
    let strip_ooo_index_digest = |value: &Value| {
        let mut copy = value.clone();
        if let Some(blocks) = copy
            .pointer_mut("/dump/files/blocks")
            .and_then(Value::as_array_mut)
        {
            for block in blocks {
                let is_ooo = block
                    .get("hints")
                    .and_then(Value::as_array)
                    .is_some_and(|hints| hints.iter().any(|h| h == "from-out-of-order"));
                if is_ooo
                    && let Some(digests) = block.get_mut("digests").and_then(Value::as_object_mut)
                {
                    digests.remove("index");
                }
            }
        }
        copy
    };
    let unexpected: Vec<_> = differences
        .iter()
        .filter(|(name, index, _, expected, actual)| {
            let Some((_, _, reason)) = expected_differences
                .iter()
                .find(|(n, i, _)| n == name && i == index)
            else {
                return true;
            };
            if *reason == OOO_SYMBOLS {
                // Every field except the OOO block's `index` digest must still
                // match Go byte for byte.
                strip_ooo_index_digest(actual) != strip_ooo_index_digest(expected)
            } else {
                false
            }
        })
        .collect();
    for (name, index, op, expected, actual) in unexpected.iter().take(40) {
        eprintln!("== {name} #{index} {op}\n   go:   {expected}\n   rust: {actual}");
    }
    eprintln!("{} of {checked} op results differ", unexpected.len());
    let stale: Vec<_> = expected_differences
        .iter()
        .filter(|(n, i, _)| {
            !differences
                .iter()
                .any(|(name, index, ..)| name == n && index == i)
        })
        .collect();
    assert!(failures.is_empty(), "{failures:#?}");
    if only.is_none() {
        assert!(
            stale.is_empty(),
            "listed differences no longer occur: {stale:?}"
        );
    }
    assert!(unexpected.is_empty());
    Ok(())
}
