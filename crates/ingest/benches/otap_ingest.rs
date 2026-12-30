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

//! Benchmarks comparing compression (wire size and Zstd encode) and full decode (Zstd decompress,
//! framing decode, and normalization to canonical `chunk_hot_variant_v1` Arrow `RecordBatch`) for:
//! - `rw2_zstd`: Remote Write 2.0 protobuf + Zstd (stateless).
//! - `otap_zstd`: OTAP quasi-delta Arrow Flight IPC + Zstd (stateless, requires `--all-features`).
//! - `otap_stateful_zstd`: OTAP quasi-delta Arrow Flight IPC + Zstd with schemas and dictionaries
//!   cached on the stream via `OtapFlightStreamEncoder` / `OtapFlightStreamDecoder` (steady state,
//!   0% dictionary churn, requires `--all-features`).
//!
//! All three protocols use `ruzstd` (`CompressionLevel::Fastest`) on identical metric datasets,
//! verified for exact `RecordBatch` equality during warmup, and report throughput against the
//! uncompressed RW 2.0 payload size (`b.set_bytes`). Set `OTAP_BENCH_PRINT_SIZES=1` to print exact
//! raw and compressed wire sizes to stderr.
//!
//! Recommended CLI invocation:
//! ```sh
//! OTAP_BENCH_PRINT_SIZES=1 mise run bench -p prometheus-ingest --bench otap_ingest -- -- \
//!   -bench '^Ingest' -benchtime 500ms -count 6 -benchmem > otap_ingest.txt
//! benchstat -col '/protocol@(rw2_zstd otap_zstd otap_stateful_zstd)' otap_ingest.txt
//! ```

use std::collections::{BTreeMap, HashMap};
use std::hint::black_box;

use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::{Compression, IngestConfig, Rw2Config, Rw2Decoder};
#[cfg(feature = "flight")]
use prometheus_ingest::{OtapConfig, OtapMetricBatch, OtapNormalizer};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const METRICS: [&str; 4] = [
    "http_requests_total",
    "http_request_duration_seconds_sum",
    "process_cpu_seconds_total",
    "go_memstats_alloc_bytes",
];
const K8S_METRICS: [&str; 5] = [
    "http_server_request_duration_seconds_count",
    "http_server_request_duration_seconds_sum",
    "http_server_active_requests",
    "rpc_server_duration_milliseconds_count",
    "rpc_server_duration_milliseconds_sum",
];
const JOBS: [&str; 3] = ["api", "checkout", "billing"];
const NAMESPACES: [&str; 2] = ["prod-us", "prod-eu"];
const METHODS: [&str; 3] = ["GET", "POST", "PUT"];
const STATUSES: [&str; 3] = ["200", "201", "500"];
const REPLICAS: [&str; 2] = ["ha-0", "ha-1"];

const BASE_TS_MS: i64 = 1_700_000_000_000;
const START_TS_MS: i64 = 1_699_999_000_000;
const STEP_MS: i64 = 15_000;

#[derive(Clone, Copy)]
enum Scenario {
    /// 6 labels per series with no shared resource attributes (typical Prometheus scrape).
    Flat,
    /// 16 shared `ResourceAttrs` per pod plus 4 datapoint labels and `__name__` (21 total).
    K8s,
}

impl Scenario {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Flat => "flat",
            Self::K8s => "k8s",
        }
    }
}

struct MetricDef {
    resource_id: u16,
    name: String,
}

struct SeriesDef {
    metric_id: u16,
    dp_labels: Vec<(&'static str, String)>,
}

struct Dataset {
    rw2_cfg: Rw2Config,
    raw_rw2: Vec<u8>,
    total_samples: u64,
    #[cfg(feature = "flight")]
    otap_cfg: OtapConfig,
    #[cfg(feature = "flight")]
    otap_qd: OtapMetricBatch,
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

fn compress_zstd(raw: &[u8]) -> Vec<u8> {
    ruzstd::encoding::compress_to_vec(raw, ruzstd::encoding::CompressionLevel::Fastest)
}

fn build_rw2_from_defs(
    resources: &[Vec<(&'static str, String)>],
    metrics: &[MetricDef],
    series: &[SeriesDef],
    samples_per_series: usize,
) -> Vec<u8> {
    let mut symbols = vec![String::new()];
    let mut sym_map: HashMap<String, u32> = HashMap::from([(String::new(), 0)]);
    let mut intern = |s: &str| -> u32 {
        if let Some(&id) = sym_map.get(s) {
            return id;
        }
        let id = symbols.len() as u32;
        symbols.push(s.to_owned());
        sym_map.insert(s.to_owned(), id);
        id
    };

    let mut series_bytes = Vec::new();
    let mut ts_buf = Vec::new();
    let mut packed_refs = Vec::new();
    let mut sample_buf = Vec::new();
    let mut merged: BTreeMap<&str, &str> = BTreeMap::new();

    for (i, sdef) in series.iter().enumerate() {
        let metric = &metrics[sdef.metric_id as usize];
        merged.clear();
        merged.insert("__name__", metric.name.as_str());
        for (k, v) in &resources[metric.resource_id as usize] {
            merged.insert(*k, v.as_str());
        }
        for (k, v) in &sdef.dp_labels {
            merged.insert(*k, v.as_str());
        }

        ts_buf.clear();
        packed_refs.clear();
        for (k, v) in &merged {
            push_varint(&mut packed_refs, u64::from(intern(k)));
            push_varint(&mut packed_refs, u64::from(intern(v)));
        }
        push_len_delimited(&mut ts_buf, 1, &packed_refs);

        for s in 0..samples_per_series {
            let value = (i as f64) * 1.25 + (s as f64);
            let timestamp = BASE_TS_MS + (s as i64) * STEP_MS;
            sample_buf.clear();
            if value.to_bits() != 0 {
                sample_buf.push(0x09);
                sample_buf.extend_from_slice(&value.to_le_bytes());
            }
            if timestamp != 0 {
                sample_buf.push(0x10);
                push_varint(&mut sample_buf, timestamp as u64);
            }
            if START_TS_MS != 0 {
                sample_buf.push(0x18);
                push_varint(&mut sample_buf, START_TS_MS as u64);
            }
            push_len_delimited(&mut ts_buf, 2, &sample_buf);
        }
        push_len_delimited(&mut series_bytes, 5, &ts_buf);
    }

    let mut out = Vec::with_capacity(series_bytes.len() + symbols.len() * 16);
    for sym in &symbols {
        push_len_delimited(&mut out, 4, sym.as_bytes());
    }
    out.extend_from_slice(&series_bytes);
    out
}

fn build_dataset(scenario: Scenario, num_series: usize, samples_per_series: usize) -> Dataset {
    let (resources, metrics, series, promote_all) = match scenario {
        Scenario::Flat => {
            let resources = vec![Vec::new()];
            let metrics: Vec<MetricDef> = METRICS
                .iter()
                .map(|m| MetricDef {
                    resource_id: 0,
                    name: (*m).to_owned(),
                })
                .collect();
            let series: Vec<SeriesDef> = (0..num_series)
                .map(|i| SeriesDef {
                    metric_id: (i % METRICS.len()) as u16,
                    dp_labels: vec![
                        ("job", JOBS[i % JOBS.len()].to_owned()),
                        ("method", METHODS[i % METHODS.len()].to_owned()),
                        ("namespace", NAMESPACES[i % NAMESPACES.len()].to_owned()),
                        ("pod", format!("pod-{i:05}")),
                        ("replica", REPLICAS[i % REPLICAS.len()].to_owned()),
                        ("status", STATUSES[i % STATUSES.len()].to_owned()),
                    ],
                })
                .collect();
            (resources, metrics, series, false)
        }
        Scenario::K8s => {
            // 4 pods for 100 series, 20 pods for 1,000 series; 16 shared attributes per pod live
            // once per pod in OTAP `ResourceAttrs` and on every RW 2.0 `TimeSeries` via symbols.
            let num_pods = (num_series / 50).max(4);
            let series_per_pod = num_series / num_pods;
            assert_eq!(series_per_pod * num_pods, num_series);
            let resources: Vec<Vec<(&'static str, String)>> = (0..num_pods)
                .map(|p| {
                    let svc = JOBS[p % JOBS.len()];
                    let ns = NAMESPACES[p % NAMESPACES.len()];
                    let zone = if p % 2 == 0 {
                        "europe-west1-b"
                    } else {
                        "europe-west1-c"
                    };
                    vec![
                        (
                            "cloud_account_id",
                            "gcp-proj-observability-prod-01".to_owned(),
                        ),
                        ("cloud_availability_zone", zone.to_owned()),
                        ("cloud_provider", "gcp".to_owned()),
                        ("cloud_region", "europe-west1".to_owned()),
                        ("host_arch", "amd64".to_owned()),
                        ("k8s_cluster_name", "prod-eu-west1-gke-core-03".to_owned()),
                        ("k8s_container_name", format!("{svc}-server")),
                        ("k8s_deployment_name", format!("{svc}-gateway-deployment")),
                        ("k8s_namespace_name", ns.to_owned()),
                        (
                            "k8s_node_name",
                            format!("gke-core-03-pool-2-9f4a-{:04}", p / 4),
                        ),
                        ("k8s_pod_name", format!("{svc}-gateway-7d9f8b6c5-pod{p:02}")),
                        (
                            "k8s_pod_uid",
                            format!("550e8400-e29b-41d4-a716-4466554400{p:02}"),
                        ),
                        ("k8s_replicaset_name", format!("{svc}-gateway-7d9f8b6c5")),
                        ("service_name", format!("{svc}-gateway")),
                        ("service_version", "2.18.4+git.a9c31f0".to_owned()),
                        ("telemetry_sdk_version", "1.28.0".to_owned()),
                    ]
                })
                .collect();
            let mut metrics = Vec::with_capacity(num_pods * K8S_METRICS.len());
            for p in 0..num_pods {
                for m in K8S_METRICS {
                    metrics.push(MetricDef {
                        resource_id: p as u16,
                        name: m.to_owned(),
                    });
                }
            }
            let series: Vec<SeriesDef> = (0..num_series)
                .map(|i| {
                    let pod = i / series_per_pod;
                    let within = i % series_per_pod;
                    let m_idx = within % K8S_METRICS.len();
                    let combo = within / K8S_METRICS.len();
                    SeriesDef {
                        metric_id: (pod * K8S_METRICS.len() + m_idx) as u16,
                        dp_labels: vec![
                            ("handler", format!("/api/v1/orders/item/{combo}")),
                            ("method", METHODS[combo % METHODS.len()].to_owned()),
                            ("replica", REPLICAS[pod % REPLICAS.len()].to_owned()),
                            ("status", STATUSES[combo % STATUSES.len()].to_owned()),
                        ],
                    }
                })
                .collect();
            (resources, metrics, series, true)
        }
    };

    let ingest_cfg = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();
    let rw2_cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
    let raw_rw2 = build_rw2_from_defs(&resources, &metrics, &series, samples_per_series);
    #[cfg(not(feature = "flight"))]
    let _ = promote_all;

    #[cfg(feature = "flight")]
    let (otap_cfg, otap_qd) = {
        let cfg = OtapConfig::default()
            .with_ingest(ingest_cfg)
            .unwrap()
            .with_promote_all_resource_attributes(promote_all)
            .unwrap()
            .with_translate_service_to_job_instance(false);
        let batch = otap_bench::build_otap_qd(&resources, &metrics, &series, samples_per_series);
        (cfg, batch)
    };

    Dataset {
        rw2_cfg,
        raw_rw2,
        total_samples: (num_series * samples_per_series) as u64,
        #[cfg(feature = "flight")]
        otap_cfg,
        #[cfg(feature = "flight")]
        otap_qd,
    }
}

#[cfg(feature = "flight")]
mod otap_bench {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::types::{UInt8Type, UInt16Type};
    use arrow_array::{
        Array, ArrayRef, DictionaryArray, Float64Array, Int32Array, RecordBatch, StringArray,
        StructArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    };
    use arrow_flight::{FlightData, FlightDescriptor, flight_descriptor::DescriptorType};
    use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
    use prometheus_ingest::{OtapMetricBatch, OtapPayloadType};
    use ruzstd::decoding::{BlockDecodingStrategy, FrameDecoder};

    use super::{BASE_TS_MS, MetricDef, STEP_MS, SeriesDef};

    struct DictInterner {
        values: Vec<String>,
        lookup: HashMap<String, u16>,
    }

    impl DictInterner {
        fn new() -> Self {
            Self {
                values: Vec::new(),
                lookup: HashMap::new(),
            }
        }

        fn intern(&mut self, s: &str) -> u16 {
            if let Some(&id) = self.lookup.get(s) {
                return id;
            }
            let id = u16::try_from(self.values.len()).expect("dictionary fits in u16");
            self.values.push(s.to_owned());
            self.lookup.insert(s.to_owned(), id);
            id
        }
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

    fn build_attr_batch_qd(
        mut rows: Vec<(u32, u8, u16)>,
        key_dict_vals: Vec<String>,
        val_dict_vals: Vec<String>,
        parent_u16: bool,
    ) -> RecordBatch {
        // Sort by (key, value, parent_id) and quasi-delta encode parent_id matching otel-arrow.
        rows.sort_by_key(|&(pid, k, v)| (k, v, pid));
        let mut pids = Vec::with_capacity(rows.len());
        let mut keys = Vec::with_capacity(rows.len());
        let mut vals = Vec::with_capacity(rows.len());
        for (idx, &(pid, k, v)) in rows.iter().enumerate() {
            let encoded = if idx > 0 && rows[idx - 1].1 == k && rows[idx - 1].2 == v {
                pid.wrapping_sub(rows[idx - 1].0)
            } else {
                pid
            };
            pids.push(encoded);
            keys.push(k);
            vals.push(v);
        }

        let len = pids.len();
        let pid_meta = HashMap::from([("encoding".to_owned(), "quasidelta".to_owned())]);
        let (pid_field, pid_arr): (Field, ArrayRef) = if parent_u16 {
            let u16s: Vec<u16> = pids.into_iter().map(|v| v as u16).collect();
            (
                Field::new("parent_id", DataType::UInt16, false).with_metadata(pid_meta),
                Arc::new(UInt16Array::from(u16s)),
            )
        } else {
            (
                Field::new("parent_id", DataType::UInt32, false).with_metadata(pid_meta),
                Arc::new(UInt32Array::from(pids)),
            )
        };
        let key_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(keys),
            Arc::new(StringArray::from(key_dict_vals)),
        )
        .unwrap();
        let val_dict = DictionaryArray::<UInt16Type>::try_new(
            UInt16Array::from(vals),
            Arc::new(StringArray::from(val_dict_vals)),
        )
        .unwrap();

        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                pid_field,
                Field::new("key", key_dict.data_type().clone(), false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", val_dict.data_type().clone(), true),
            ])),
            vec![
                pid_arr,
                Arc::new(key_dict),
                Arc::new(UInt8Array::from(vec![1u8; len])),
                Arc::new(val_dict),
            ],
        )
        .unwrap()
    }

    pub fn build_otap_qd(
        resources: &[Vec<(&'static str, String)>],
        metrics: &[MetricDef],
        series: &[SeriesDef],
        samples_per_series: usize,
    ) -> OtapMetricBatch {
        let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
        let delta = HashMap::from([("encoding".to_owned(), "delta".to_owned())]);

        let raw_metric_ids: Vec<u16> = (0..metrics.len() as u16).collect();
        let metric_ids = delta_encode_u16(&raw_metric_ids);
        let res_ids: Vec<u16> = metrics.iter().map(|m| m.resource_id).collect();
        let mut name_intern = DictInterner::new();
        let name_keys: Vec<u8> = metrics
            .iter()
            .map(|m| u8::try_from(name_intern.intern(&m.name)).expect("metric names fit in u8"))
            .collect();
        let name_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(name_keys),
            Arc::new(StringArray::from(name_intern.values)),
        )
        .unwrap();

        let res_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain),
        ]);
        let res_struct = StructArray::new(
            res_fields.clone(),
            vec![Arc::new(UInt16Array::from(res_ids)) as ArrayRef],
            None,
        );
        let metrics_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(delta.clone()),
                Field::new("resource", DataType::Struct(res_fields), false),
                Field::new("metric_type", DataType::UInt8, false),
                Field::new("name", name_dict.data_type().clone(), false),
                Field::new("aggregation_temporality", DataType::Int32, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(metric_ids)),
                Arc::new(res_struct),
                Arc::new(UInt8Array::from(vec![2u8; metrics.len()])),
                Arc::new(name_dict),
                Arc::new(Int32Array::from(vec![2; metrics.len()])), // CUMULATIVE
            ],
        )
        .unwrap();

        let total_points = series.len() * samples_per_series;
        let mut dp_ids = Vec::with_capacity(total_points);
        let mut dp_pids = Vec::with_capacity(total_points);
        let mut dp_ts = Vec::with_capacity(total_points);
        let mut dp_vals = Vec::with_capacity(total_points);
        let mut dp_key_intern = DictInterner::new();
        let mut dp_val_intern = DictInterner::new();
        let approx_attrs = series.first().map_or(0, |s| s.dp_labels.len()) * total_points;
        let mut dp_attr_rows: Vec<(u32, u8, u16)> = Vec::with_capacity(approx_attrs);

        let mut next_dp_id = 0u32;
        for (i, sdef) in series.iter().enumerate() {
            let interned: Vec<(u8, u16)> = sdef
                .dp_labels
                .iter()
                .map(|(k, v)| (dp_key_intern.intern(k) as u8, dp_val_intern.intern(v)))
                .collect();
            for s in 0..samples_per_series {
                let dp_id = next_dp_id;
                next_dp_id += 1;
                dp_ids.push(dp_id);
                dp_pids.push(sdef.metric_id);
                dp_ts.push((BASE_TS_MS + (s as i64) * STEP_MS) * 1_000_000);
                dp_vals.push((i as f64) * 1.25 + (s as f64));
                for &(k, v) in &interned {
                    dp_attr_rows.push((dp_id, k, v));
                }
            }
        }

        let dp_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(delta.clone()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(delta),
                Field::new(
                    "time_unix_nano",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    false,
                ),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(delta_encode_u32(&dp_ids))),
                Arc::new(UInt16Array::from(delta_encode_u16(&dp_pids))),
                Arc::new(TimestampNanosecondArray::from(dp_ts).with_timezone("UTC")),
                Arc::new(Float64Array::from(dp_vals)),
            ],
        )
        .unwrap();

        let dp_attrs = build_attr_batch_qd(
            dp_attr_rows,
            dp_key_intern.values,
            dp_val_intern.values,
            false,
        );

        let mut batch = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics_batch)
            .with_table(OtapPayloadType::NumberDataPoints, dp_batch)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs);

        if resources.iter().any(|r| !r.is_empty()) {
            let mut rkey = DictInterner::new();
            let mut rval = DictInterner::new();
            let mut rrows = Vec::new();
            for (rid, attrs) in resources.iter().enumerate() {
                for (k, v) in attrs {
                    rrows.push((rid as u32, rkey.intern(k) as u8, rval.intern(v)));
                }
            }
            let res_attrs = build_attr_batch_qd(rrows, rkey.values, rval.values, true);
            batch = batch.with_table(OtapPayloadType::ResourceAttrs, res_attrs);
        }

        batch
    }

    /// Packs `FlightData` frames (`[kind: i32][hdr_len: u32][hdr][body_len: u32][body]`) so per-batch
    /// transport Zstd compression can be applied directly, matching gRPC message compression.
    pub fn pack_flight_frames(frames: &[FlightData]) -> Vec<u8> {
        let mut out = Vec::new();
        for f in frames {
            let kind = f
                .flight_descriptor
                .as_ref()
                .and_then(|d| std::str::from_utf8(&d.cmd).ok())
                .and_then(|s| s.parse::<i32>().ok())
                .unwrap_or(0);
            out.extend_from_slice(&kind.to_le_bytes());
            out.extend_from_slice(&(f.data_header.len() as u32).to_le_bytes());
            out.extend_from_slice(&f.data_header);
            out.extend_from_slice(&(f.data_body.len() as u32).to_le_bytes());
            out.extend_from_slice(&f.data_body);
        }
        out
    }

    /// Unpacks `raw` into zero-copy `FlightData` slices backed by the single decompressed buffer.
    pub fn unpack_flight_frames(raw: Vec<u8>, out: &mut Vec<FlightData>) {
        out.clear();
        let buf = FlightData {
            data_body: raw.into(),
            ..FlightData::default()
        }
        .data_body;
        let bytes = buf.as_ref();
        let mut pos = 0usize;
        while pos < bytes.len() {
            let kind = i32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
            pos += 4;
            let hlen = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let data_header = buf.slice(pos..pos + hlen);
            pos += hlen;
            let blen = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let data_body = buf.slice(pos..pos + blen);
            pos += blen;
            let flight_descriptor = (kind != 0).then(|| FlightDescriptor {
                r#type: DescriptorType::Cmd as i32,
                cmd: kind.to_string().into_bytes().into(),
                path: Vec::new(),
            });
            out.push(FlightData {
                flight_descriptor,
                data_header,
                app_metadata: Default::default(),
                data_body,
            });
        }
    }

    pub fn decompress_zstd_vec(decoder: &mut FrameDecoder, src: &[u8], cap: usize) -> Vec<u8> {
        let mut dst = Vec::with_capacity(cap);
        let mut cursor = src;
        decoder.init(&mut cursor).unwrap();
        loop {
            if decoder.can_collect() > 0 {
                decoder.collect_to_writer(&mut dst).unwrap();
            }
            if decoder.is_finished() {
                break;
            }
            decoder
                .decode_blocks(&mut cursor, BlockDecodingStrategy::All)
                .unwrap();
        }
        dst
    }
}

fn main() {
    let print_sizes = std::env::var_os("OTAP_BENCH_PRINT_SIZES").is_some();
    if print_sizes {
        eprintln!(
            "WIRE_SIZES scenario,size,rw2_raw,rw2_zstd,otap_raw,otap_zstd,otap_stateful_raw,otap_stateful_zstd"
        );
    }

    let cases = [
        (Scenario::Flat, "small_100x1", 100usize, 1usize),
        (Scenario::Flat, "large_1000x1", 1_000, 1),
        (Scenario::Flat, "large_1000x16", 1_000, 16),
        (Scenario::K8s, "small_100x1", 100, 1),
        (Scenario::K8s, "large_1000x1", 1_000, 1),
        (Scenario::K8s, "large_1000x16", 1_000, 16),
    ];

    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    for (scenario, size_label, num_series, samples_per_series) in cases {
        let sname = scenario.as_str();
        let ds = build_dataset(scenario, num_series, samples_per_series);
        let raw_rw2_len = ds.raw_rw2.len() as u64;
        let rw2_zstd = compress_zstd(&ds.raw_rw2);
        let suffix = format!("scenario={sname}/size={size_label}");

        // Verify baseline RW 2.0 decode during setup.
        let expected_batch = {
            let mut dec = Rw2Decoder::new(ds.rw2_cfg.clone());
            let (out, stats) = dec.decode_compressed(Compression::Zstd, &rw2_zstd).unwrap();
            assert_eq!(stats.written_samples, ds.total_samples);
            out.batch
        };
        #[cfg(not(feature = "flight"))]
        let _ = expected_batch;

        #[cfg(feature = "flight")]
        {
            let stateless_frames = prometheus_ingest::encode_otap_flight_data(&ds.otap_qd).unwrap();
            let otap_raw = otap_bench::pack_flight_frames(&stateless_frames);
            let otap_zstd = compress_zstd(&otap_raw);

            // Batch 1 primes stream schemas and dictionaries; batch 2 carries RecordBatch frames only.
            let mut encoder = prometheus_ingest::OtapFlightStreamEncoder::new();
            let init_frames = encoder.encode(&ds.otap_qd).unwrap();
            let steady_frames = encoder.encode(&ds.otap_qd).unwrap();
            let num_tables = ds
                .otap_qd
                .iter_tables()
                .filter(|(_, b)| b.num_rows() > 0)
                .count();
            assert_eq!(
                steady_frames.len(),
                num_tables,
                "expected zero dictionary resends on steady-state batch for {suffix}"
            );
            let stateful_raw = otap_bench::pack_flight_frames(&steady_frames);
            let stateful_zstd = compress_zstd(&stateful_raw);

            if print_sizes {
                eprintln!(
                    "WIRE_SIZES {sname},{size_label},{},{},{},{},{},{}",
                    ds.raw_rw2.len(),
                    rw2_zstd.len(),
                    otap_raw.len(),
                    otap_zstd.len(),
                    stateful_raw.len(),
                    stateful_zstd.len(),
                );
            }

            // `op=compress`: Zstd compression of the framed wire bytes for each OTAP mode.
            for (proto, raw) in [
                ("otap_zstd", otap_raw.clone()),
                ("otap_stateful_zstd", stateful_raw.clone()),
            ] {
                suite = suite.bench(
                    format!("Ingest/op=compress/{suffix}/protocol={proto}"),
                    move |b| {
                        black_box(compress_zstd(black_box(&raw)));
                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            black_box(compress_zstd(black_box(&raw)));
                        }
                    },
                );
            }

            // `op=decode` for stateless OTAP + Zstd.
            {
                let cfg = ds.otap_cfg.clone();
                let exp = expected_batch.clone();
                let uncomp_len = otap_raw.len();
                suite = suite.bench(
                    format!("Ingest/op=decode/{suffix}/protocol=otap_zstd"),
                    move |b| {
                        let max_bytes = cfg.max_batch_bytes();
                        let mut normalizer = OtapNormalizer::new(cfg.clone());
                        let mut zstd = ruzstd::decoding::FrameDecoder::new();
                        let mut frames = Vec::new();

                        let raw = otap_bench::decompress_zstd_vec(
                            &mut zstd,
                            black_box(&otap_zstd),
                            uncomp_len,
                        );
                        otap_bench::unpack_flight_frames(raw, &mut frames);
                        let decoded =
                            prometheus_ingest::decode_otap_flight_data(&frames, max_bytes).unwrap();
                        assert_eq!(normalizer.normalize(&decoded).unwrap().0.batch, exp);

                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            let raw = otap_bench::decompress_zstd_vec(
                                &mut zstd,
                                black_box(&otap_zstd),
                                uncomp_len,
                            );
                            otap_bench::unpack_flight_frames(raw, &mut frames);
                            let decoded =
                                prometheus_ingest::decode_otap_flight_data(&frames, max_bytes)
                                    .unwrap();
                            black_box(normalizer.normalize(&decoded).unwrap());
                        }
                    },
                );
            }

            // `op=decode` for stateful OTAP + Zstd (using production OtapFlightStreamDecoder).
            {
                let cfg = ds.otap_cfg.clone();
                let exp = expected_batch;
                let uncomp_len = stateful_raw.len();
                suite = suite.bench(
                    format!("Ingest/op=decode/{suffix}/protocol=otap_stateful_zstd"),
                    move |b| {
                        let max_bytes = cfg.max_batch_bytes();
                        let mut stream =
                            prometheus_ingest::OtapFlightStreamDecoder::new(max_bytes).unwrap();
                        let mut normalizer = OtapNormalizer::new(cfg.clone());
                        let mut zstd = ruzstd::decoding::FrameDecoder::new();
                        let mut frames = Vec::new();

                        // Prime stream with init batch once outside the timed loop.
                        let _ = stream.decode_batch(&init_frames).unwrap();
                        let raw = otap_bench::decompress_zstd_vec(
                            &mut zstd,
                            black_box(&stateful_zstd),
                            uncomp_len,
                        );
                        otap_bench::unpack_flight_frames(raw, &mut frames);
                        let decoded = stream.decode_batch(&frames).unwrap();
                        assert_eq!(normalizer.normalize(&decoded).unwrap().0.batch, exp);

                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            let raw = otap_bench::decompress_zstd_vec(
                                &mut zstd,
                                black_box(&stateful_zstd),
                                uncomp_len,
                            );
                            otap_bench::unpack_flight_frames(raw, &mut frames);
                            let decoded = stream.decode_batch(&frames).unwrap();
                            black_box(normalizer.normalize(&decoded).unwrap());
                        }
                    },
                );
            }
        }

        #[cfg(not(feature = "flight"))]
        if print_sizes {
            eprintln!(
                "WIRE_SIZES {sname},{size_label},{},{},n/a,n/a,n/a,n/a",
                ds.raw_rw2.len(),
                rw2_zstd.len(),
            );
        }

        // `op=compress` for RW 2.0 + Zstd.
        {
            let raw = ds.raw_rw2;
            suite = suite.bench(
                format!("Ingest/op=compress/{suffix}/protocol=rw2_zstd"),
                move |b| {
                    black_box(compress_zstd(black_box(&raw)));
                    b.set_bytes(raw_rw2_len);
                    b.report_allocs();
                    b.reset_timer();
                    while b.keep_running() {
                        black_box(compress_zstd(black_box(&raw)));
                    }
                },
            );
        }

        // `op=decode` for RW 2.0 + Zstd.
        {
            let cfg = ds.rw2_cfg;
            let total = ds.total_samples;
            suite = suite.bench(
                format!("Ingest/op=decode/{suffix}/protocol=rw2_zstd"),
                move |b| {
                    let mut decoder = Rw2Decoder::new(cfg.clone());
                    let (warm, warm_stats) = decoder
                        .decode_compressed(Compression::Zstd, black_box(&rw2_zstd))
                        .unwrap();
                    assert_eq!(warm_stats.written_samples, total);
                    black_box(warm);

                    b.set_bytes(raw_rw2_len);
                    b.report_allocs();
                    b.reset_timer();
                    while b.keep_running() {
                        black_box(
                            decoder
                                .decode_compressed(Compression::Zstd, black_box(&rw2_zstd))
                                .unwrap(),
                        );
                    }
                },
            );
        }
    }

    suite.run();
}
