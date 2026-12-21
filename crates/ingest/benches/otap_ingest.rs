// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Benchmarks comparing zero-protobuf OTAP Arrow normalization against Remote Write 2.0 decoding.
//!
//! `protocol=otap`, `protocol=otap_delta`, and `protocol=otap_quasidelta` measure in-memory
//! Arrow normalization (matching in-process `prometheus/scrape.rs` or post-IPC pipelines).
//! When compiled with `--all-features`, `protocol=otap_ipc` additionally includes Arrow Flight
//! `FlightData` IPC frame decoding for an end-to-end wire-to-Arrow comparison alongside
//! `rw2_protobuf`, `rw2_snappy`, and `rw2_zstd`. Every benchmark uses the uncompressed RW 2.0
//! payload byte length for `b.set_bytes` so `MB/s` throughput is directly comparable across
//! protocols for the same metric dataset.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingest --bench otap_ingest -- -- \
//!   -bench '^IngestNormalize' -benchtime 500ms -count 6 -benchmem | tee otap_ingest.txt
//! ```

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

use arrow_array::types::{UInt8Type, UInt16Type};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Float64Array, RecordBatch, StringArray, StructArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::{
    Compression, IngestConfig, OtapConfig, OtapMetricBatch, OtapNormalizer, OtapPayloadType,
    Rw2Config, Rw2Decoder,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const METRICS: [&str; 4] = [
    "http_requests_total",
    "http_request_duration_seconds_sum",
    "process_cpu_seconds_total",
    "go_memstats_alloc_bytes",
];
const JOBS: [&str; 3] = ["api", "checkout", "billing"];
const NAMESPACES: [&str; 2] = ["prod-us", "prod-eu"];
const METHODS: [&str; 3] = ["GET", "POST", "PUT"];
const STATUSES: [&str; 3] = ["200", "201", "500"];
const REPLICAS: [&str; 2] = ["ha-0", "ha-1"];

#[derive(Clone, Copy)]
enum OtapLayout {
    Plain,
    Delta,
    QuasiDelta,
}

fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        buf.push((val as u8 & 0x7f) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

fn push_len_delimited(buf: &mut Vec<u8>, tag: u32, payload: &[u8]) {
    push_varint(buf, u64::from((tag << 3) | 2));
    push_varint(buf, payload.len() as u64);
    buf.extend_from_slice(payload);
}

fn build_rw2_payload(num_series: usize, samples_per_series: usize) -> Vec<u8> {
    let mut symbols = vec![String::new()];
    let mut sym_map: HashMap<String, u32> = HashMap::new();
    sym_map.insert(String::new(), 0);
    let mut intern = |s: &str| -> u32 {
        if let Some(&id) = sym_map.get(s) {
            return id;
        }
        let id = symbols.len() as u32;
        symbols.push(s.to_owned());
        sym_map.insert(s.to_owned(), id);
        id
    };

    let k_name = intern("__name__");
    let k_job = intern("job");
    let k_method = intern("method");
    let k_ns = intern("namespace");
    let k_pod = intern("pod");
    let k_replica = intern("replica");
    let k_status = intern("status");

    let metrics: Vec<u32> = METRICS.iter().map(|s| intern(s)).collect();
    let jobs: Vec<u32> = JOBS.iter().map(|s| intern(s)).collect();
    let namespaces: Vec<u32> = NAMESPACES.iter().map(|s| intern(s)).collect();
    let methods: Vec<u32> = METHODS.iter().map(|s| intern(s)).collect();
    let statuses: Vec<u32> = STATUSES.iter().map(|s| intern(s)).collect();
    let replicas: Vec<u32> = REPLICAS.iter().map(|s| intern(s)).collect();

    let mut series_bytes = Vec::new();
    let mut ts_buf = Vec::new();
    let mut packed_refs = Vec::new();
    let mut sample_buf = Vec::new();

    for i in 0..num_series {
        let pod_val = intern(&format!("pod-{i:05}"));
        let labels_refs = [
            k_name,
            metrics[i % metrics.len()],
            k_job,
            jobs[i % jobs.len()],
            k_method,
            methods[i % methods.len()],
            k_ns,
            namespaces[i % namespaces.len()],
            k_pod,
            pod_val,
            k_replica,
            replicas[i % replicas.len()],
            k_status,
            statuses[i % statuses.len()],
        ];
        ts_buf.clear();
        packed_refs.clear();
        for sym in labels_refs {
            push_varint(&mut packed_refs, u64::from(sym));
        }
        push_len_delimited(&mut ts_buf, 1, &packed_refs);

        for s in 0..samples_per_series {
            let value = (i as f64) * 1.25 + (s as f64);
            let timestamp = 1_700_000_000_000i64 + (s as i64) * 15_000;
            let start_timestamp = 1_699_999_000_000i64;
            sample_buf.clear();
            if value.to_bits() != 0 {
                sample_buf.push(0x09);
                sample_buf.extend_from_slice(&value.to_le_bytes());
            }
            if timestamp != 0 {
                sample_buf.push(0x10);
                push_varint(&mut sample_buf, timestamp as u64);
            }
            if start_timestamp != 0 {
                sample_buf.push(0x18);
                push_varint(&mut sample_buf, start_timestamp as u64);
            }
            push_len_delimited(&mut ts_buf, 2, &sample_buf);
        }
        push_len_delimited(&mut series_bytes, 5, &ts_buf);
    }

    let mut out = Vec::with_capacity(series_bytes.len() + symbols.len() * 12);
    for sym in &symbols {
        push_len_delimited(&mut out, 4, sym.as_bytes());
    }
    out.extend_from_slice(&series_bytes);
    out
}

fn delta_encode_u16(values: &[u16]) -> Vec<u16> {
    let mut out = Vec::with_capacity(values.len());
    let mut prev = 0u16;
    for &v in values {
        out.push(v.wrapping_sub(prev));
        prev = v;
    }
    out
}

fn delta_encode_u32(values: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(values.len());
    let mut prev = 0u32;
    for &v in values {
        out.push(v.wrapping_sub(prev));
        prev = v;
    }
    out
}

fn build_otap_batch(
    num_series: usize,
    samples_per_series: usize,
    layout: OtapLayout,
) -> OtapMetricBatch {
    let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
    let delta = HashMap::from([("encoding".to_owned(), "delta".to_owned())]);
    let quasidelta = HashMap::from([("encoding".to_owned(), "quasidelta".to_owned())]);

    let use_delta_ids = !matches!(layout, OtapLayout::Plain);
    let id_meta = if use_delta_ids {
        delta.clone()
    } else {
        plain.clone()
    };

    let raw_metric_ids: Vec<u16> = (0..METRICS.len() as u16).collect();
    let metric_ids = if use_delta_ids {
        delta_encode_u16(&raw_metric_ids)
    } else {
        raw_metric_ids
    };

    let res_fields = Fields::from(vec![
        Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
    ]);
    let res_struct = StructArray::new(
        res_fields.clone(),
        vec![Arc::new(UInt16Array::from(vec![0u16; METRICS.len()])) as ArrayRef],
        None,
    );
    let metrics = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
            Field::new("resource", DataType::Struct(res_fields), false),
            Field::new("metric_type", DataType::UInt8, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(UInt16Array::from(metric_ids)),
            Arc::new(res_struct),
            Arc::new(UInt8Array::from(vec![2u8; METRICS.len()])),
            Arc::new(StringArray::from(METRICS.to_vec())),
        ],
    )
    .unwrap();

    let total_points = num_series * samples_per_series;
    let mut dp_ids = Vec::with_capacity(total_points);
    let mut dp_pids = Vec::with_capacity(total_points);
    let mut dp_ts = Vec::with_capacity(total_points);
    let mut dp_vals = Vec::with_capacity(total_points);

    let key_dict_vals = vec!["job", "method", "namespace", "pod", "replica", "status"];
    let mut val_dict_vals: Vec<String> = Vec::new();
    let mut val_lookup: HashMap<String, u16> = HashMap::new();
    let mut intern_val = |s: &str| -> u16 {
        if let Some(&id) = val_lookup.get(s) {
            return id;
        }
        let id = val_dict_vals.len() as u16;
        val_dict_vals.push(s.to_owned());
        val_lookup.insert(s.to_owned(), id);
        id
    };

    let job_ids: Vec<u16> = JOBS.iter().map(|s| intern_val(s)).collect();
    let method_ids: Vec<u16> = METHODS.iter().map(|s| intern_val(s)).collect();
    let ns_ids: Vec<u16> = NAMESPACES.iter().map(|s| intern_val(s)).collect();
    let replica_ids: Vec<u16> = REPLICAS.iter().map(|s| intern_val(s)).collect();
    let status_ids: Vec<u16> = STATUSES.iter().map(|s| intern_val(s)).collect();

    let mut attr_rows: Vec<(u32, u8, u16)> = Vec::with_capacity(total_points * 6);

    let mut next_dp_id = 0u32;
    for i in 0..num_series {
        let pod_id = intern_val(&format!("pod-{i:05}"));
        let metric_id = (i % METRICS.len()) as u16;
        let attrs = [
            (0u8, job_ids[i % job_ids.len()]),
            (1, method_ids[i % method_ids.len()]),
            (2, ns_ids[i % ns_ids.len()]),
            (3, pod_id),
            (4, replica_ids[i % replica_ids.len()]),
            (5, status_ids[i % status_ids.len()]),
        ];
        for s in 0..samples_per_series {
            let dp_id = next_dp_id;
            next_dp_id += 1;
            dp_ids.push(dp_id);
            dp_pids.push(metric_id);
            dp_ts.push((1_700_000_000_000i64 + (s as i64) * 15_000) * 1_000_000);
            dp_vals.push((i as f64) * 1.25 + (s as f64));
            for (k, v) in attrs {
                attr_rows.push((dp_id, k, v));
            }
        }
    }

    let dp_id_arr = if use_delta_ids {
        delta_encode_u32(&dp_ids)
    } else {
        dp_ids
    };
    let dp_pid_arr = if use_delta_ids {
        delta_encode_u16(&dp_pids)
    } else {
        dp_pids
    };

    let dp = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false).with_metadata(id_meta.clone()),
            Field::new("parent_id", DataType::UInt16, false).with_metadata(id_meta),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("double_value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(UInt32Array::from(dp_id_arr)),
            Arc::new(UInt16Array::from(dp_pid_arr)),
            Arc::new(TimestampNanosecondArray::from(dp_ts).with_timezone("UTC")),
            Arc::new(Float64Array::from(dp_vals)),
        ],
    )
    .unwrap();

    let (attr_pid_arr, attr_keys, attr_vals, attr_pid_meta) = match layout {
        OtapLayout::Plain => {
            let pids: Vec<u32> = attr_rows.iter().map(|r| r.0).collect();
            let ks: Vec<u8> = attr_rows.iter().map(|r| r.1).collect();
            let vs: Vec<u16> = attr_rows.iter().map(|r| r.2).collect();
            (pids, ks, vs, plain)
        }
        OtapLayout::Delta => {
            let pids = delta_encode_u32(&attr_rows.iter().map(|r| r.0).collect::<Vec<_>>());
            let ks: Vec<u8> = attr_rows.iter().map(|r| r.1).collect();
            let vs: Vec<u16> = attr_rows.iter().map(|r| r.2).collect();
            (pids, ks, vs, delta)
        }
        OtapLayout::QuasiDelta => {
            // Sort by (key, value, parent_id) and quasi-delta encode parent_id matching otel-arrow.
            attr_rows.sort_by_key(|&(pid, k, v)| (k, v, pid));
            let mut pids = Vec::with_capacity(attr_rows.len());
            let mut ks = Vec::with_capacity(attr_rows.len());
            let mut vs = Vec::with_capacity(attr_rows.len());
            for (idx, &(pid, k, v)) in attr_rows.iter().enumerate() {
                let encoded_pid =
                    if idx > 0 && attr_rows[idx - 1].1 == k && attr_rows[idx - 1].2 == v {
                        pid.wrapping_sub(attr_rows[idx - 1].0)
                    } else {
                        pid
                    };
                pids.push(encoded_pid);
                ks.push(k);
                vs.push(v);
            }
            (pids, ks, vs, quasidelta)
        }
    };

    let key_dict = DictionaryArray::<UInt8Type>::try_new(
        UInt8Array::from(attr_keys),
        Arc::new(StringArray::from(key_dict_vals)),
    )
    .unwrap();
    let val_dict = DictionaryArray::<UInt16Type>::try_new(
        UInt16Array::from(attr_vals),
        Arc::new(StringArray::from(val_dict_vals)),
    )
    .unwrap();
    let attr_len = attr_pid_arr.len();
    let dp_attrs = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt32, false).with_metadata(attr_pid_meta),
            Field::new("key", key_dict.data_type().clone(), false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", val_dict.data_type().clone(), true),
        ])),
        vec![
            Arc::new(UInt32Array::from(attr_pid_arr)),
            Arc::new(key_dict),
            Arc::new(UInt8Array::from(vec![1u8; attr_len])),
            Arc::new(val_dict),
        ],
    )
    .unwrap();

    OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics)
        .with_table(OtapPayloadType::NumberDataPoints, dp)
        .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
}

fn main() {
    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    for &(num_series, samples_per_series) in &[(100usize, 1usize), (1_000, 1), (1_000, 4)] {
        let total_samples = (num_series * samples_per_series) as u64;
        let otap_plain = build_otap_batch(num_series, samples_per_series, OtapLayout::Plain);
        let otap_delta = build_otap_batch(num_series, samples_per_series, OtapLayout::Delta);
        let otap_quasidelta =
            build_otap_batch(num_series, samples_per_series, OtapLayout::QuasiDelta);
        let raw_rw2 = build_rw2_payload(num_series, samples_per_series);
        let raw_rw2_len = raw_rw2.len() as u64;
        let rw2_snappy = snap::raw::Encoder::new().compress_vec(&raw_rw2).unwrap();
        let rw2_zstd = ruzstd::encoding::compress_to_vec(
            raw_rw2.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );

        #[cfg(feature = "flight")]
        let otap_ipc_frames = prometheus_ingest::encode_otap_flight_data(&otap_plain).unwrap();

        for (proto, otap) in [
            ("otap", otap_plain),
            ("otap_delta", otap_delta),
            ("otap_quasidelta", otap_quasidelta),
        ] {
            let bench_name = format!(
                "IngestNormalize/protocol={proto}/series={num_series}/samples_per_series={samples_per_series}"
            );
            suite = suite.bench(&bench_name, move |b| {
                let cfg = OtapConfig::default()
                    .with_ingest(
                        IngestConfig::default()
                            .with_replica_labels(["replica"])
                            .unwrap(),
                    )
                    .unwrap();
                let mut normalizer = OtapNormalizer::new(cfg);
                // Warm reusable buffers once and verify sample counts match across protocols.
                let warm = normalizer.normalize(black_box(&otap)).unwrap();
                assert_eq!(warm.stats.written_samples, total_samples);
                black_box(warm);
                b.set_bytes(raw_rw2_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = normalizer.normalize(black_box(&otap)).unwrap();
                    black_box(out);
                }
            });
        }

        #[cfg(feature = "flight")]
        {
            let ipc_name = format!(
                "IngestNormalize/protocol=otap_ipc/series={num_series}/samples_per_series={samples_per_series}"
            );
            suite = suite.bench(&ipc_name, move |b| {
                let cfg = OtapConfig::default()
                    .with_ingest(
                        IngestConfig::default()
                            .with_replica_labels(["replica"])
                            .unwrap(),
                    )
                    .unwrap();
                let max_bytes = cfg.max_batch_bytes();
                let mut normalizer = OtapNormalizer::new(cfg);
                let decoded = prometheus_ingest::decode_otap_flight_data(
                    black_box(&otap_ipc_frames),
                    max_bytes,
                )
                .unwrap();
                let warm = normalizer.normalize(&decoded).unwrap();
                assert_eq!(warm.stats.written_samples, total_samples);
                black_box(warm);
                b.set_bytes(raw_rw2_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let decoded = prometheus_ingest::decode_otap_flight_data(
                        black_box(&otap_ipc_frames),
                        max_bytes,
                    )
                    .unwrap();
                    let out = normalizer.normalize(&decoded).unwrap();
                    black_box(out);
                }
            });
        }

        let pb_name = format!(
            "IngestNormalize/protocol=rw2_protobuf/series={num_series}/samples_per_series={samples_per_series}"
        );
        suite = suite.bench(&pb_name, move |b| {
            let cfg = Rw2Config::default().with_ingest(
                IngestConfig::default()
                    .with_replica_labels(["replica"])
                    .unwrap(),
            );
            let mut decoder = Rw2Decoder::new(cfg);
            let warm = decoder.decode_protobuf(black_box(&raw_rw2)).unwrap();
            assert_eq!(warm.stats.written_samples, total_samples);
            black_box(warm);
            b.set_bytes(raw_rw2_len);
            b.report_allocs();
            b.reset_timer();
            while b.keep_running() {
                let out = decoder.decode_protobuf(black_box(&raw_rw2)).unwrap();
                black_box(out);
            }
        });

        for (proto, enc, payload) in [
            ("rw2_snappy", Compression::Snappy, rw2_snappy),
            ("rw2_zstd", Compression::Zstd, rw2_zstd),
        ] {
            let bench_name = format!(
                "IngestNormalize/protocol={proto}/series={num_series}/samples_per_series={samples_per_series}"
            );
            suite = suite.bench(&bench_name, move |b| {
                let cfg = Rw2Config::default().with_ingest(
                    IngestConfig::default()
                        .with_replica_labels(["replica"])
                        .unwrap(),
                );
                let mut decoder = Rw2Decoder::new(cfg);
                let warm = decoder.decode_compressed(enc, black_box(&payload)).unwrap();
                assert_eq!(warm.stats.written_samples, total_samples);
                black_box(warm);
                b.set_bytes(raw_rw2_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = decoder.decode_compressed(enc, black_box(&payload)).unwrap();
                    black_box(out);
                }
            });
        }
    }

    suite.run();
}
