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

//! Benchmarks comparing OTAP Arrow normalization against Remote Write 2.0 decoding across
//! flat, shared-resource Kubernetes, and high-cardinality label scenarios.
//!
//! Protocols measured on identical metric datasets (verified for exact `RecordBatch` equality
//! during warmup):
//! - `rw2_protobuf`, `rw2_snappy`, `rw2_zstd`: stateless Remote Write 2.0 wire decode (PR #30).
//! - `otap`, `otap_delta`, `otap_quasidelta`: in-memory OTAP Arrow normalization (plain, delta,
//!   and quasi-delta IDs).
//! - With `--all-features` (`flight`):
//!   - `otap_ipc`: stateless Flight IPC (plain, uncompressed) via `decode_otap_flight_data`.
//!   - `otap_ipc_zstd`: stateless Flight IPC (quasi-delta) wrapped in per-batch `ruzstd` (`Fastest`).
//!   - `otap_stateful`: stateful Arrow IPC stream (schema + dictionaries cached once per stream;
//!     steady-state sends only `RecordBatch` frames, plain, uncompressed).
//!   - `otap_stateful_zstd`: stateful Arrow IPC (plain) + per-batch `ruzstd` (`Fastest`).
//!   - `otap_qd_stateful_zstd`: stateful Arrow IPC (quasi-delta) + per-batch `ruzstd` (`Fastest`),
//!     modeling the production `otel-arrow` transport setup (matching `OtapFlightService`'s stateful
//!     stream caching and gRPC Zstd, using `ruzstd` directly for parity with `rw2_zstd`).
//!
//! Every benchmark uses the uncompressed RW 2.0 payload byte length for `b.set_bytes` so `MB/s`
//! throughput is directly comparable across protocols. Set `OTAP_BENCH_PRINT_SIZES=1` to print a
//! one-time wire-size summary to stderr before running benchmarks.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingest --bench otap_ingest -- -- \
//!   -bench '^IngestNormalize' -benchtime 500ms -count 6 -benchmem > otap_ingest.txt
//! benchstat -col '/protocol@(rw2_protobuf rw2_snappy rw2_zstd otap otap_ipc otap_ipc_zstd otap_stateful otap_stateful_zstd otap_qd_stateful_zstd)' otap_ingest.txt
//! ```

use std::collections::{BTreeMap, HashMap};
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
    Flat,
    K8sResource,
    HighCard,
}

impl Scenario {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Flat => "flat",
            Self::K8sResource => "k8s_resource",
            Self::HighCard => "high_card",
        }
    }
}

#[derive(Clone, Copy)]
enum OtapLayout {
    Plain,
    Delta,
    QuasiDelta,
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
    otap_cfg: OtapConfig,
    rw2_cfg: Rw2Config,
    total_samples: u64,
    otap_plain: OtapMetricBatch,
    otap_delta: OtapMetricBatch,
    otap_quasidelta: OtapMetricBatch,
    raw_rw2: Vec<u8>,
}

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

fn build_attr_batch(
    mut rows: Vec<(u32, u8, u16)>,
    key_dict_vals: Vec<String>,
    val_dict_vals: Vec<String>,
    parent_u16: bool,
    layout: OtapLayout,
) -> RecordBatch {
    let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
    let delta = HashMap::from([("encoding".to_owned(), "delta".to_owned())]);
    let quasidelta = HashMap::from([("encoding".to_owned(), "quasidelta".to_owned())]);

    let (encoded_pids, keys, vals, pid_meta) = match layout {
        OtapLayout::Plain => {
            let pids: Vec<u32> = rows.iter().map(|r| r.0).collect();
            let ks: Vec<u8> = rows.iter().map(|r| r.1).collect();
            let vs: Vec<u16> = rows.iter().map(|r| r.2).collect();
            (pids, ks, vs, plain)
        }
        OtapLayout::Delta => {
            let pids = delta_encode_u32(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
            let ks: Vec<u8> = rows.iter().map(|r| r.1).collect();
            let vs: Vec<u16> = rows.iter().map(|r| r.2).collect();
            (pids, ks, vs, delta)
        }
        OtapLayout::QuasiDelta => {
            // Sort by (key, value, parent_id) and quasi-delta encode parent_id matching otel-arrow.
            rows.sort_by_key(|&(pid, k, v)| (k, v, pid));
            let mut pids = Vec::with_capacity(rows.len());
            let mut ks = Vec::with_capacity(rows.len());
            let mut vs = Vec::with_capacity(rows.len());
            for (idx, &(pid, k, v)) in rows.iter().enumerate() {
                let encoded = if idx > 0 && rows[idx - 1].1 == k && rows[idx - 1].2 == v {
                    pid.wrapping_sub(rows[idx - 1].0)
                } else {
                    pid
                };
                pids.push(encoded);
                ks.push(k);
                vs.push(v);
            }
            (pids, ks, vs, quasidelta)
        }
    };

    let len = encoded_pids.len();
    let (pid_field, pid_arr): (Field, ArrayRef) = if parent_u16 {
        let u16s: Vec<u16> = encoded_pids.into_iter().map(|v| v as u16).collect();
        (
            Field::new("parent_id", DataType::UInt16, false).with_metadata(pid_meta),
            Arc::new(UInt16Array::from(u16s)),
        )
    } else {
        (
            Field::new("parent_id", DataType::UInt32, false).with_metadata(pid_meta),
            Arc::new(UInt32Array::from(encoded_pids)),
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

fn build_otap_from_defs(
    resources: &[Vec<(&'static str, String)>],
    metrics: &[MetricDef],
    series: &[SeriesDef],
    samples_per_series: usize,
    layout: OtapLayout,
) -> OtapMetricBatch {
    let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
    let delta = HashMap::from([("encoding".to_owned(), "delta".to_owned())]);
    let use_delta_ids = !matches!(layout, OtapLayout::Plain);
    let id_meta = if use_delta_ids { delta } else { plain.clone() };

    let raw_metric_ids: Vec<u16> = (0..metrics.len() as u16).collect();
    let metric_ids = if use_delta_ids {
        delta_encode_u16(&raw_metric_ids)
    } else {
        raw_metric_ids
    };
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
            Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
            Field::new("resource", DataType::Struct(res_fields), false),
            Field::new("metric_type", DataType::UInt8, false),
            Field::new("name", name_dict.data_type().clone(), false),
        ])),
        vec![
            Arc::new(UInt16Array::from(metric_ids)),
            Arc::new(res_struct),
            Arc::new(UInt8Array::from(vec![2u8; metrics.len()])),
            Arc::new(name_dict),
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
    let dp_batch = RecordBatch::try_new(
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

    let dp_attrs = build_attr_batch(
        dp_attr_rows,
        dp_key_intern.values,
        dp_val_intern.values,
        false,
        layout,
    );

    let mut batch = OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics_batch)
        .with_table(OtapPayloadType::NumberDataPoints, dp_batch)
        .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs);

    let has_res_attrs = resources.iter().any(|r| !r.is_empty());
    if has_res_attrs {
        let mut rkey = DictInterner::new();
        let mut rval = DictInterner::new();
        let mut rrows = Vec::new();
        for (rid, attrs) in resources.iter().enumerate() {
            for (k, v) in attrs {
                rrows.push((rid as u32, rkey.intern(k) as u8, rval.intern(v)));
            }
        }
        let res_attrs = build_attr_batch(rrows, rkey.values, rval.values, true, layout);
        batch = batch.with_table(OtapPayloadType::ResourceAttrs, res_attrs);
    }

    batch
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
        Scenario::K8sResource => {
            // 20 pods x 5 metrics x 10 datapoint label tuples = 1,000 series; 16 shared
            // resource attributes live once per pod in ResourceAttrs for OTAP and on every
            // TimeSeries (via the symbol table) for RW 2.0.
            let num_pods = 20usize;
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
        Scenario::HighCard => {
            // Every series carries 3 unique long strings (~115 B/series). Stateless RW 2.0 resends
            // the full symbols table every request; stateful OTAP caches the dictionary once.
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
                        (
                            "container_id",
                            format!("containerd://a1b2c3d4e5f60718293a4b5c6d7e8f90{i:08x}"),
                        ),
                        ("instance", format!("10.42.{}.{}:9090", i / 256, i % 256)),
                        ("job", JOBS[i % JOBS.len()].to_owned()),
                        ("method", METHODS[i % METHODS.len()].to_owned()),
                        (
                            "pod",
                            format!("checkout-api-deployment-7d9f8b6c5-x9k2m-{i:05}"),
                        ),
                        ("replica", REPLICAS[i % REPLICAS.len()].to_owned()),
                    ],
                })
                .collect();
            (resources, metrics, series, false)
        }
    };

    let ingest_cfg = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();
    let otap_cfg = OtapConfig::default()
        .with_ingest(ingest_cfg.clone())
        .unwrap()
        .with_promote_all_resource_attributes(promote_all)
        .unwrap()
        .with_translate_service_to_job_instance(false);
    let rw2_cfg = Rw2Config::default().with_ingest(ingest_cfg);

    let otap_plain = build_otap_from_defs(
        &resources,
        &metrics,
        &series,
        samples_per_series,
        OtapLayout::Plain,
    );
    let otap_delta = build_otap_from_defs(
        &resources,
        &metrics,
        &series,
        samples_per_series,
        OtapLayout::Delta,
    );
    let otap_quasidelta = build_otap_from_defs(
        &resources,
        &metrics,
        &series,
        samples_per_series,
        OtapLayout::QuasiDelta,
    );
    let raw_rw2 = build_rw2_from_defs(&resources, &metrics, &series, samples_per_series);

    Dataset {
        otap_cfg,
        rw2_cfg,
        total_samples: (num_series * samples_per_series) as u64,
        otap_plain,
        otap_delta,
        otap_quasidelta,
        raw_rw2,
    }
}

#[cfg(feature = "flight")]
mod ipc_bench {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_buffer::Buffer;
    use arrow_flight::FlightData;
    use arrow_ipc::writer::{
        DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions,
    };
    use arrow_schema::Schema;
    use prometheus_ingest::{OtapMetricBatch, OtapPayloadType};
    use ruzstd::decoding::{BlockDecodingStrategy, FrameDecoder};

    /// Compact framing (`[kind: i32][hdr_len: u32][hdr][body_len: u32][body]`) modeling
    /// per-message transport framing (for example gRPC `BatchArrowRecords` / `FlightData`)
    /// so we can apply per-batch `ruzstd` compression matching `rw2_zstd`.
    fn append_frame(out: &mut Vec<u8>, kind: i32, header: &[u8], body: &[u8]) {
        out.extend_from_slice(&kind.to_le_bytes());
        out.extend_from_slice(&(header.len() as u32).to_le_bytes());
        out.extend_from_slice(header);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(body);
    }

    pub fn pack_flight_frames(frames: &[FlightData]) -> Vec<u8> {
        let mut out = Vec::new();
        for f in frames {
            let kind = f
                .flight_descriptor
                .as_ref()
                .and_then(|d| std::str::from_utf8(&d.cmd).ok())
                .and_then(|s| s.parse::<i32>().ok())
                .unwrap_or(0);
            append_frame(&mut out, kind, &f.data_header, &f.data_body);
        }
        out
    }

    pub fn unpack_flight_frames(raw: &[u8], out: &mut Vec<FlightData>) {
        out.clear();
        let mut pos = 0usize;
        while pos < raw.len() {
            let kind = i32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
            pos += 4;
            let hlen = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let header = raw[pos..pos + hlen].to_vec().into();
            pos += hlen;
            let blen = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let body = raw[pos..pos + blen].to_vec().into();
            pos += blen;
            let flight_descriptor = if kind != 0 {
                Some(arrow_flight::FlightDescriptor {
                    r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
                    cmd: kind.to_string().into_bytes().into(),
                    path: Vec::new(),
                })
            } else {
                None
            };
            out.push(FlightData {
                flight_descriptor,
                data_header: header,
                app_metadata: Default::default(),
                data_body: body,
            });
        }
    }

    pub struct StatefulEncoded {
        /// One-time `Schema` + `DictionaryBatch` frames sent when opening the stream.
        pub init_wire: Vec<u8>,
        /// Steady-state `RecordBatch`-only frames sent on subsequent batches (0% dict churn).
        pub steady_wire: Vec<u8>,
    }

    pub fn encode_stateful_stream(otap: &OtapMetricBatch) -> StatefulEncoded {
        let write_options = IpcWriteOptions::default();
        let generator = IpcDataGenerator::default();
        let mut init_wire = Vec::new();
        let mut steady_wire = Vec::new();

        for (kind, batch) in otap.iter_tables() {
            if batch.num_rows() == 0 {
                continue;
            }
            let code = kind.as_i32();
            let mut tracker = DictionaryTracker::new(false);
            let schema_ipc = generator.schema_to_bytes_with_dictionary_tracker(
                batch.schema().as_ref(),
                &mut tracker,
                &write_options,
            );
            append_frame(
                &mut init_wire,
                code,
                &schema_ipc.ipc_message,
                &schema_ipc.arrow_data,
            );

            // First batch primes stream dictionaries.
            let mut ctx = IpcWriteContext::default();
            let (dicts, _) = generator
                .encode(batch, &mut tracker, &write_options, &mut ctx)
                .unwrap();
            for d in dicts {
                append_frame(&mut init_wire, code, &d.ipc_message, &d.arrow_data);
            }

            // Second batch represents steady-state streaming with cached dictionaries.
            let (dicts2, rb2) = generator
                .encode(batch, &mut tracker, &write_options, &mut ctx)
                .unwrap();
            assert!(
                dicts2.is_empty(),
                "expected zero dictionary resends on steady-state batch for {kind:?}"
            );
            append_frame(&mut steady_wire, code, &rb2.ipc_message, &rb2.arrow_data);
        }

        StatefulEncoded {
            init_wire,
            steady_wire,
        }
    }

    struct CachedTable {
        schema: Arc<Schema>,
        dicts: HashMap<i64, ArrayRef>,
    }

    /// Persistent per-stream decoder caching each OTAP table's Arrow schema and dictionaries.
    pub struct StatefulStreamDecoder {
        tables: HashMap<i32, CachedTable>,
    }

    impl StatefulStreamDecoder {
        pub fn from_init(init_wire: &[u8]) -> Self {
            let mut tables: HashMap<i32, CachedTable> = HashMap::new();
            let mut pos = 0usize;
            while pos < init_wire.len() {
                let kind = i32::from_le_bytes(init_wire[pos..pos + 4].try_into().unwrap());
                pos += 4;
                let hlen = u32::from_le_bytes(init_wire[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let header = &init_wire[pos..pos + hlen];
                pos += hlen;
                let blen = u32::from_le_bytes(init_wire[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let body = Buffer::from_slice_ref(&init_wire[pos..pos + blen]);
                pos += blen;

                let msg = arrow_ipc::root_as_message(header).unwrap();
                match msg.header_type() {
                    arrow_ipc::MessageHeader::Schema => {
                        let ipc_schema = msg.header_as_schema().unwrap();
                        let schema =
                            Arc::new(arrow_ipc::convert::try_fb_to_schema(ipc_schema).unwrap());
                        tables.insert(
                            kind,
                            CachedTable {
                                schema,
                                dicts: HashMap::new(),
                            },
                        );
                    }
                    arrow_ipc::MessageHeader::DictionaryBatch => {
                        let db = msg.header_as_dictionary_batch().unwrap();
                        let entry = tables.get_mut(&kind).unwrap();
                        arrow_ipc::reader::read_dictionary(
                            &body,
                            db,
                            &entry.schema,
                            &mut entry.dicts,
                            &msg.version(),
                        )
                        .unwrap();
                    }
                    other => panic!("unexpected init frame header: {other:?}"),
                }
            }
            Self { tables }
        }

        pub fn decode_steady(&self, buf: &Buffer) -> OtapMetricBatch {
            let raw = buf.as_slice();
            let mut pos = 0usize;
            let mut out = OtapMetricBatch::default();
            while pos < raw.len() {
                let kind = i32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
                pos += 4;
                let hlen = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let header = &raw[pos..pos + hlen];
                pos += hlen;
                let blen = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let body = buf.slice_with_length(pos, blen);
                pos += blen;

                let msg = arrow_ipc::root_as_message(header).unwrap();
                let rb = msg.header_as_record_batch().unwrap();
                let entry = &self.tables[&kind];
                let batch = arrow_ipc::reader::read_record_batch(
                    &body,
                    rb,
                    Arc::clone(&entry.schema),
                    &entry.dicts,
                    None,
                    &msg.version(),
                )
                .unwrap();
                out.set_table(OtapPayloadType::from_i32(kind).unwrap(), batch);
            }
            out
        }
    }

    pub fn compress_zstd(raw: &[u8]) -> Vec<u8> {
        ruzstd::encoding::compress_to_vec(raw, ruzstd::encoding::CompressionLevel::Fastest)
    }

    pub fn decompress_zstd_into(decoder: &mut FrameDecoder, src: &[u8], dst: &mut Vec<u8>) {
        dst.clear();
        let mut cursor = src;
        decoder.init(&mut cursor).unwrap();
        loop {
            let avail = decoder.can_collect();
            if avail > 0 {
                decoder.collect_to_writer(&mut *dst).unwrap();
            }
            if decoder.is_finished() {
                break;
            }
            decoder
                .decode_blocks(&mut cursor, BlockDecodingStrategy::All)
                .unwrap();
        }
    }
}

fn main() {
    let print_sizes = std::env::var_os("OTAP_BENCH_PRINT_SIZES").is_some();
    if print_sizes {
        eprintln!(
            "WIRE_SIZES scenario,series,samples,rw2_pb,rw2_snappy,rw2_zstd,otap_ipc,otap_ipc_zstd,otap_stateful_init,otap_stateful_init_zstd,otap_stateful,otap_stateful_zstd,otap_qd_stateful,otap_qd_stateful_zstd"
        );
    }

    let cases = [
        (Scenario::Flat, 100usize, 1usize),
        (Scenario::Flat, 1_000, 1),
        (Scenario::Flat, 1_000, 4),
        (Scenario::Flat, 1_000, 16),
        (Scenario::K8sResource, 1_000, 1),
        (Scenario::K8sResource, 1_000, 4),
        (Scenario::HighCard, 1_000, 1),
        (Scenario::HighCard, 1_000, 4),
    ];

    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    for (scenario, num_series, samples_per_series) in cases {
        let sname = scenario.as_str();
        let ds = build_dataset(scenario, num_series, samples_per_series);
        let raw_rw2_len = ds.raw_rw2.len() as u64;
        let rw2_snappy = snap::raw::Encoder::new().compress_vec(&ds.raw_rw2).unwrap();
        let rw2_zstd = ruzstd::encoding::compress_to_vec(
            ds.raw_rw2.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );

        // Verify exact RecordBatch parity between RW 2.0 and all OTAP encodings up front.
        let expected_batch = {
            let mut dec = Rw2Decoder::new(ds.rw2_cfg.clone());
            let out = dec.decode_protobuf(&ds.raw_rw2).unwrap();
            assert_eq!(out.stats.written_samples, ds.total_samples);
            out.batch
        };
        {
            let mut norm = OtapNormalizer::new(ds.otap_cfg.clone());
            for (tag, otap) in [
                ("otap", &ds.otap_plain),
                ("otap_delta", &ds.otap_delta),
                ("otap_quasidelta", &ds.otap_quasidelta),
            ] {
                let out = norm.normalize(otap).unwrap();
                assert_eq!(
                    out.batch, expected_batch,
                    "parity mismatch for {sname}/{num_series}x{samples_per_series} ({tag})"
                );
            }
        }

        #[cfg(feature = "flight")]
        {
            let otap_ipc_frames =
                prometheus_ingest::encode_otap_flight_data(&ds.otap_plain).unwrap();
            let otap_qd_ipc_frames =
                prometheus_ingest::encode_otap_flight_data(&ds.otap_quasidelta).unwrap();
            let otap_qd_packed = ipc_bench::pack_flight_frames(&otap_qd_ipc_frames);
            let otap_ipc_zstd = ipc_bench::compress_zstd(&otap_qd_packed);
            let otap_qd_uncomp_len = otap_qd_packed.len();

            let stateful_plain = ipc_bench::encode_stateful_stream(&ds.otap_plain);
            let stateful_plain_init_zstd = ipc_bench::compress_zstd(&stateful_plain.init_wire);
            let stateful_plain_zstd = ipc_bench::compress_zstd(&stateful_plain.steady_wire);
            let stateful_qd = ipc_bench::encode_stateful_stream(&ds.otap_quasidelta);
            let stateful_qd_zstd = ipc_bench::compress_zstd(&stateful_qd.steady_wire);

            let plain_ipc_wire_bytes: usize = otap_ipc_frames
                .iter()
                .map(|f| f.data_header.len() + f.data_body.len())
                .sum();
            if print_sizes {
                eprintln!(
                    "WIRE_SIZES {sname},{num_series},{samples_per_series},{},{},{},{},{},{},{},{},{},{},{}",
                    ds.raw_rw2.len(),
                    rw2_snappy.len(),
                    rw2_zstd.len(),
                    plain_ipc_wire_bytes,
                    otap_ipc_zstd.len(),
                    stateful_plain.init_wire.len(),
                    stateful_plain_init_zstd.len(),
                    stateful_plain.steady_wire.len(),
                    stateful_plain_zstd.len(),
                    stateful_qd.steady_wire.len(),
                    stateful_qd_zstd.len(),
                );
            }

            let suffix = format!(
                "scenario={sname}/series={num_series}/samples_per_series={samples_per_series}"
            );

            // Stateless Flight IPC (plain, uncompressed) via production decode_otap_flight_data.
            {
                let cfg = ds.otap_cfg.clone();
                let exp = expected_batch.clone();
                suite = suite.bench(
                    format!("IngestNormalize/protocol=otap_ipc/{suffix}"),
                    move |b| {
                        let max_bytes = cfg.max_batch_bytes();
                        let mut normalizer = OtapNormalizer::new(cfg.clone());
                        let decoded = prometheus_ingest::decode_otap_flight_data(
                            black_box(&otap_ipc_frames),
                            max_bytes,
                        )
                        .unwrap();
                        assert_eq!(normalizer.normalize(&decoded).unwrap().batch, exp);
                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            let decoded = prometheus_ingest::decode_otap_flight_data(
                                black_box(&otap_ipc_frames),
                                max_bytes,
                            )
                            .unwrap();
                            black_box(normalizer.normalize(&decoded).unwrap());
                        }
                    },
                );
            }

            // Stateless Flight IPC (quasi-delta) + per-batch transport Zstd.
            {
                let cfg = ds.otap_cfg.clone();
                let exp = expected_batch.clone();
                suite = suite.bench(
                    format!("IngestNormalize/protocol=otap_ipc_zstd/{suffix}"),
                    move |b| {
                        let max_bytes = cfg.max_batch_bytes();
                        let mut normalizer = OtapNormalizer::new(cfg.clone());
                        let mut zstd = ruzstd::decoding::FrameDecoder::new();
                        let mut raw_buf = Vec::with_capacity(otap_qd_uncomp_len);
                        let mut frames = Vec::new();
                        ipc_bench::decompress_zstd_into(
                            &mut zstd,
                            black_box(&otap_ipc_zstd),
                            &mut raw_buf,
                        );
                        ipc_bench::unpack_flight_frames(&raw_buf, &mut frames);
                        let decoded =
                            prometheus_ingest::decode_otap_flight_data(&frames, max_bytes).unwrap();
                        assert_eq!(normalizer.normalize(&decoded).unwrap().batch, exp);
                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            ipc_bench::decompress_zstd_into(
                                &mut zstd,
                                black_box(&otap_ipc_zstd),
                                &mut raw_buf,
                            );
                            ipc_bench::unpack_flight_frames(&raw_buf, &mut frames);
                            let decoded =
                                prometheus_ingest::decode_otap_flight_data(&frames, max_bytes)
                                    .unwrap();
                            black_box(normalizer.normalize(&decoded).unwrap());
                        }
                    },
                );
            }

            // Stateful Arrow IPC (plain, uncompressed): schema + dicts cached, RecordBatch only.
            {
                let cfg = ds.otap_cfg.clone();
                let exp = expected_batch.clone();
                let init = stateful_plain.init_wire.clone();
                let steady_buf = arrow_buffer::Buffer::from_vec(stateful_plain.steady_wire.clone());
                suite = suite.bench(
                    format!("IngestNormalize/protocol=otap_stateful/{suffix}"),
                    move |b| {
                        let stream = ipc_bench::StatefulStreamDecoder::from_init(&init);
                        let mut normalizer = OtapNormalizer::new(cfg.clone());
                        let decoded = stream.decode_steady(black_box(&steady_buf));
                        assert_eq!(normalizer.normalize(&decoded).unwrap().batch, exp);
                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            let decoded = stream.decode_steady(black_box(&steady_buf));
                            black_box(normalizer.normalize(&decoded).unwrap());
                        }
                    },
                );
            }

            // Stateful Arrow IPC (plain and quasi-delta) + per-batch transport Zstd.
            for (proto, init, compressed, uncomp_len) in [
                (
                    "otap_stateful_zstd",
                    stateful_plain.init_wire,
                    stateful_plain_zstd,
                    stateful_plain.steady_wire.len(),
                ),
                (
                    "otap_qd_stateful_zstd",
                    stateful_qd.init_wire,
                    stateful_qd_zstd,
                    stateful_qd.steady_wire.len(),
                ),
            ] {
                let cfg = ds.otap_cfg.clone();
                let exp = expected_batch.clone();
                suite = suite.bench(
                    format!("IngestNormalize/protocol={proto}/{suffix}"),
                    move |b| {
                        let stream = ipc_bench::StatefulStreamDecoder::from_init(&init);
                        let mut normalizer = OtapNormalizer::new(cfg.clone());
                        let mut zstd = ruzstd::decoding::FrameDecoder::new();
                        let mut warm_buf = Vec::with_capacity(uncomp_len);
                        ipc_bench::decompress_zstd_into(
                            &mut zstd,
                            black_box(&compressed),
                            &mut warm_buf,
                        );
                        let decoded =
                            stream.decode_steady(&arrow_buffer::Buffer::from_vec(warm_buf));
                        assert_eq!(normalizer.normalize(&decoded).unwrap().batch, exp);
                        b.set_bytes(raw_rw2_len);
                        b.report_allocs();
                        b.reset_timer();
                        while b.keep_running() {
                            let mut raw_buf = Vec::with_capacity(uncomp_len);
                            ipc_bench::decompress_zstd_into(
                                &mut zstd,
                                black_box(&compressed),
                                &mut raw_buf,
                            );
                            let owned = arrow_buffer::Buffer::from_vec(raw_buf);
                            let decoded = stream.decode_steady(&owned);
                            black_box(normalizer.normalize(&decoded).unwrap());
                        }
                    },
                );
            }
        }

        let suffix =
            format!("scenario={sname}/series={num_series}/samples_per_series={samples_per_series}");

        for (proto, otap) in [
            ("otap", ds.otap_plain),
            ("otap_delta", ds.otap_delta),
            ("otap_quasidelta", ds.otap_quasidelta),
        ] {
            let cfg = ds.otap_cfg.clone();
            let total = ds.total_samples;
            suite = suite.bench(
                format!("IngestNormalize/protocol={proto}/{suffix}"),
                move |b| {
                    let mut normalizer = OtapNormalizer::new(cfg.clone());
                    let warm = normalizer.normalize(black_box(&otap)).unwrap();
                    assert_eq!(warm.stats.written_samples, total);
                    black_box(warm);
                    b.set_bytes(raw_rw2_len);
                    b.report_allocs();
                    b.reset_timer();
                    while b.keep_running() {
                        black_box(normalizer.normalize(black_box(&otap)).unwrap());
                    }
                },
            );
        }

        {
            let cfg = ds.rw2_cfg.clone();
            let raw_rw2 = ds.raw_rw2;
            let total = ds.total_samples;
            suite = suite.bench(
                format!("IngestNormalize/protocol=rw2_protobuf/{suffix}"),
                move |b| {
                    let mut decoder = Rw2Decoder::new(cfg.clone());
                    let warm = decoder.decode_protobuf(black_box(&raw_rw2)).unwrap();
                    assert_eq!(warm.stats.written_samples, total);
                    black_box(warm);
                    b.set_bytes(raw_rw2_len);
                    b.report_allocs();
                    b.reset_timer();
                    while b.keep_running() {
                        black_box(decoder.decode_protobuf(black_box(&raw_rw2)).unwrap());
                    }
                },
            );
        }

        for (proto, enc, payload) in [
            ("rw2_snappy", Compression::Snappy, rw2_snappy),
            ("rw2_zstd", Compression::Zstd, rw2_zstd),
        ] {
            let cfg = ds.rw2_cfg.clone();
            let total = ds.total_samples;
            suite = suite.bench(
                format!("IngestNormalize/protocol={proto}/{suffix}"),
                move |b| {
                    let mut decoder = Rw2Decoder::new(cfg.clone());
                    let warm = decoder.decode_compressed(enc, black_box(&payload)).unwrap();
                    assert_eq!(warm.stats.written_samples, total);
                    black_box(warm);
                    b.set_bytes(raw_rw2_len);
                    b.report_allocs();
                    b.reset_timer();
                    while b.keep_running() {
                        black_box(decoder.decode_compressed(enc, black_box(&payload)).unwrap());
                    }
                },
            );
        }
    }

    suite.run();
}
