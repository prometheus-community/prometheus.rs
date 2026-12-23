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

//! Benchmarks comparing hand-written zero-alloc Remote Write 2.0 wire parsing (`src/wire.rs`)
//! against compiled `prost` (`#[derive(prost::Message)]`) decoding for CPU (`sec/op`, `B/s`) and
//! memory (`B/op`, `allocs/op`).
//!
//! Covers both `op=wire_only` (isolating protobuf decoding, symbol lookup, and validation from
//! `ChunkBatchBuilder`) and `op=end_to_end` (full decode into canonical `chunk_hot_variant_v1`
//! Arrow `RecordBatch`es).
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingest --bench rw2_wire_vs_prost -- -- \
//!   -bench '^Rw2Parser' -benchtime 300ms -count 6 -benchmem | tee rw2_wire_vs_prost.txt
//! benchstat -col '/parser@(prost_reused prost_fresh wire)' rw2_wire_vs_prost.txt
//! ```

use std::collections::HashMap;
use std::hint::black_box;
use std::path::PathBuf;

use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::{
    IngestBatch, IngestConfig, IngestError, IngestStats, Rw2Config, Rw2Decoder, WireDecodeSummary,
};
use prometheus_schema::{COL_NAME, ChunkBatchBuilder, Sample};
use prost::Message;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const MAX_RETAINED_SYMBOLS: usize = 4096;
const MAX_RETAINED_SERIES: usize = 4096;
const MAX_RETAINED_LABELS: usize = 128;

const SYM_UNCLASSIFIED: u8 = 0;
const SYM_NORMAL: u8 = 1;
const SYM_NAME: u8 = 2;
const SYM_REPLICA: u8 = 3;
const SYM_EMPTY: u8 = 4;

/// Compiled `prost` representation of `io.prometheus.write.v2` (`Version: v2.0-rc.5`, unchanged
/// in `rc.6` and `rc.7`, verified against `testdata/ingest/rw2/basic.pb` during warmup).
#[allow(dead_code)]
mod prost_rw2 {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Request {
        #[prost(string, repeated, tag = "4")]
        pub symbols: Vec<String>,
        #[prost(message, repeated, tag = "5")]
        pub timeseries: Vec<TimeSeries>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct TimeSeries {
        #[prost(uint32, repeated, tag = "1")]
        pub labels_refs: Vec<u32>,
        #[prost(message, repeated, tag = "2")]
        pub samples: Vec<Sample>,
        #[prost(message, repeated, tag = "3")]
        pub histograms: Vec<Histogram>,
        #[prost(message, repeated, tag = "4")]
        pub exemplars: Vec<Exemplar>,
        #[prost(message, optional, tag = "5")]
        pub metadata: Option<Metadata>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Exemplar {
        #[prost(uint32, repeated, tag = "1")]
        pub labels_refs: Vec<u32>,
        #[prost(double, tag = "2")]
        pub value: f64,
        #[prost(int64, tag = "3")]
        pub timestamp: i64,
    }

    #[derive(Clone, Copy, PartialEq, ::prost::Message)]
    pub struct Sample {
        #[prost(double, tag = "1")]
        pub value: f64,
        #[prost(int64, tag = "2")]
        pub timestamp: i64,
        #[prost(int64, tag = "3")]
        pub start_timestamp: i64,
    }

    #[derive(Clone, Copy, PartialEq, Eq, ::prost::Message)]
    pub struct Metadata {
        #[prost(enumeration = "metadata::MetricType", tag = "1")]
        pub r#type: i32,
        #[prost(uint32, tag = "3")]
        pub help_ref: u32,
        #[prost(uint32, tag = "4")]
        pub unit_ref: u32,
    }

    pub mod metadata {
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration,
        )]
        #[repr(i32)]
        pub enum MetricType {
            Unspecified = 0,
            Counter = 1,
            Gauge = 2,
            Histogram = 3,
            Gaugehistogram = 4,
            Summary = 5,
            Info = 6,
            Stateset = 7,
        }
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Histogram {
        #[prost(double, tag = "3")]
        pub sum: f64,
        #[prost(sint32, tag = "4")]
        pub schema: i32,
        #[prost(double, tag = "5")]
        pub zero_threshold: f64,
        #[prost(message, repeated, tag = "8")]
        pub negative_spans: Vec<BucketSpan>,
        #[prost(sint64, repeated, tag = "9")]
        pub negative_deltas: Vec<i64>,
        #[prost(double, repeated, tag = "10")]
        pub negative_counts: Vec<f64>,
        #[prost(message, repeated, tag = "11")]
        pub positive_spans: Vec<BucketSpan>,
        #[prost(sint64, repeated, tag = "12")]
        pub positive_deltas: Vec<i64>,
        #[prost(double, repeated, tag = "13")]
        pub positive_counts: Vec<f64>,
        #[prost(enumeration = "histogram::ResetHint", tag = "14")]
        pub reset_hint: i32,
        #[prost(int64, tag = "15")]
        pub timestamp: i64,
        #[prost(double, repeated, tag = "16")]
        pub custom_values: Vec<f64>,
        #[prost(int64, tag = "17")]
        pub start_timestamp: i64,
        #[prost(oneof = "histogram::Count", tags = "1, 2")]
        pub count: Option<histogram::Count>,
        #[prost(oneof = "histogram::ZeroCount", tags = "6, 7")]
        pub zero_count: Option<histogram::ZeroCount>,
    }

    pub mod histogram {
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration,
        )]
        #[repr(i32)]
        pub enum ResetHint {
            Unspecified = 0,
            Yes = 1,
            No = 2,
            Gauge = 3,
        }

        #[derive(Clone, Copy, PartialEq, ::prost::Oneof)]
        pub enum Count {
            #[prost(uint64, tag = "1")]
            CountInt(u64),
            #[prost(double, tag = "2")]
            CountFloat(f64),
        }

        #[derive(Clone, Copy, PartialEq, ::prost::Oneof)]
        pub enum ZeroCount {
            #[prost(uint64, tag = "6")]
            ZeroCountInt(u64),
            #[prost(double, tag = "7")]
            ZeroCountFloat(f64),
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq, ::prost::Message)]
    pub struct BucketSpan {
        #[prost(sint32, tag = "1")]
        pub offset: i32,
        #[prost(uint32, tag = "2")]
        pub length: u32,
    }
}

/// Reference `prost`-based RW 2.0 decoder reusing the same validation, symbol classification
/// cache, and label scratch buffers as [`Rw2Decoder`] so benchmarks isolate only the protobuf
/// decoding layer (`prost::Message::decode`/`merge` vs `wire.rs`).
struct ProstRw2Decoder {
    config: Rw2Config,
    proto_req: prost_rw2::Request,
    label_pairs: Vec<(u32, u32)>,
    unsorted_keys: Vec<u32>,
    sym_class: Vec<u8>,
}

impl ProstRw2Decoder {
    fn new(config: Rw2Config) -> Self {
        Self {
            config,
            proto_req: prost_rw2::Request::default(),
            label_pairs: Vec::new(),
            unsorted_keys: Vec::new(),
            sym_class: Vec::new(),
        }
    }

    fn reset_scratch(&mut self, clear_proto: bool) {
        if clear_proto {
            self.proto_req.clear();
            if self.proto_req.symbols.capacity() > MAX_RETAINED_SYMBOLS {
                self.proto_req.symbols.shrink_to(MAX_RETAINED_SYMBOLS);
            }
            if self.proto_req.timeseries.capacity() > MAX_RETAINED_SERIES {
                self.proto_req.timeseries.shrink_to(MAX_RETAINED_SERIES);
            }
        }
        self.label_pairs.clear();
        if self.label_pairs.capacity() > MAX_RETAINED_LABELS {
            self.label_pairs.shrink_to(MAX_RETAINED_LABELS);
        }
        self.unsorted_keys.clear();
        if self.unsorted_keys.capacity() > MAX_RETAINED_LABELS {
            self.unsorted_keys.shrink_to(MAX_RETAINED_LABELS);
        }
        self.sym_class.clear();
        if self.sym_class.capacity() > MAX_RETAINED_SYMBOLS {
            self.sym_class.shrink_to(MAX_RETAINED_SYMBOLS);
        }
    }

    fn decode_fresh_end_to_end(&mut self, raw: &[u8]) -> Result<IngestBatch, IngestError> {
        if raw.len() > self.config.max_decoded_bytes() {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes(),
            });
        }
        let req =
            prost_rw2::Request::decode(raw).map_err(|e| IngestError::ProtoDecode(e.to_string()))?;
        let res = self.request_to_batch(&req);
        self.reset_scratch(false);
        res
    }

    fn decode_reused_end_to_end(&mut self, raw: &[u8]) -> Result<IngestBatch, IngestError> {
        if raw.len() > self.config.max_decoded_bytes() {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes(),
            });
        }
        self.proto_req.clear();
        if let Err(e) = self.proto_req.merge(raw) {
            self.reset_scratch(true);
            return Err(IngestError::ProtoDecode(e.to_string()));
        }
        let req = std::mem::take(&mut self.proto_req);
        let res = self.request_to_batch(&req);
        self.proto_req = req;
        self.reset_scratch(true);
        res
    }

    fn decode_fresh_wire_only(&mut self, raw: &[u8]) -> Result<WireDecodeSummary, IngestError> {
        if raw.len() > self.config.max_decoded_bytes() {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes(),
            });
        }
        let req =
            prost_rw2::Request::decode(raw).map_err(|e| IngestError::ProtoDecode(e.to_string()))?;
        let res = self.request_wire_only(&req);
        self.reset_scratch(false);
        res
    }

    fn decode_reused_wire_only(&mut self, raw: &[u8]) -> Result<WireDecodeSummary, IngestError> {
        if raw.len() > self.config.max_decoded_bytes() {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes(),
            });
        }
        self.proto_req.clear();
        if let Err(e) = self.proto_req.merge(raw) {
            self.reset_scratch(true);
            return Err(IngestError::ProtoDecode(e.to_string()));
        }
        let req = std::mem::take(&mut self.proto_req);
        let res = self.request_wire_only(&req);
        self.proto_req = req;
        self.reset_scratch(true);
        res
    }

    fn walk_request<F>(
        &mut self,
        req: &prost_rw2::Request,
        mut on_series: F,
    ) -> Result<IngestStats, IngestError>
    where
        F: FnMut(&str, &[String], &[(u32, u32)], &[prost_rw2::Sample]) -> Result<(), IngestError>,
    {
        let symbols = &req.symbols;
        if !symbols.is_empty() && !symbols[0].is_empty() {
            return Err(IngestError::InvalidRequest(
                "symbols[0] must be the empty string per RW 2.0 specification".to_owned(),
            ));
        }

        let sym_len = symbols.len();
        self.sym_class.clear();
        self.sym_class.resize(sym_len, SYM_UNCLASSIFIED);

        let ingest = self.config.ingest();
        let chunk_cap = ingest.schema().max_samples_per_chunk();
        let max_expanded = self.config.max_expanded_label_bytes();
        let mut expanded_label_bytes = 0usize;
        let mut stats = IngestStats {
            series: req.timeseries.len() as u64,
            ..IngestStats::default()
        };

        for (ts_idx, ts) in req.timeseries.iter().enumerate() {
            if ts.samples.is_empty() && ts.histograms.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] must contain at least one sample or histogram"
                )));
            }
            stats.skipped_histograms += ts.histograms.len() as u64;
            stats.skipped_exemplars += ts.exemplars.len() as u64;

            let (name_sym, series_label_bytes) = validate_prost_labels(
                ts_idx,
                ingest,
                &ts.labels_refs,
                symbols,
                &mut self.sym_class,
                &mut self.label_pairs,
                &mut self.unsorted_keys,
            )?;

            if let Some(meta) = &ts.metadata
                && ((meta.help_ref as usize) >= sym_len || (meta.unit_ref as usize) >= sym_len)
            {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] metadata symbol ref out of bounds"
                )));
            }
            for (ex_idx, ex) in ts.exemplars.iter().enumerate() {
                if !ex.labels_refs.len().is_multiple_of(2) {
                    return Err(IngestError::InvalidRequest(format!(
                        "timeseries[{ts_idx}] exemplar[{ex_idx}] has odd labels_refs length"
                    )));
                }
                if ex.labels_refs.iter().any(|&sym| (sym as usize) >= sym_len) {
                    return Err(IngestError::InvalidRequest(format!(
                        "timeseries[{ts_idx}] exemplar[{ex_idx}] symbol ref out of bounds"
                    )));
                }
            }

            if ts.samples.is_empty() {
                continue;
            }

            let chunks = chunk_cap.map_or(1, |cap| ts.samples.len().div_ceil(cap));
            expanded_label_bytes =
                expanded_label_bytes.saturating_add(series_label_bytes.saturating_mul(chunks));
            if expanded_label_bytes > max_expanded {
                return Err(IngestError::PayloadTooLarge {
                    limit: max_expanded,
                });
            }

            let name = symbols[name_sym as usize].as_str();
            on_series(name, symbols, &self.label_pairs, &ts.samples)?;
        }

        Ok(stats)
    }

    fn request_to_batch(&mut self, req: &prost_rw2::Request) -> Result<IngestBatch, IngestError> {
        let mut builder = ChunkBatchBuilder::new(self.config.ingest().schema().clone());
        let mut stats = self.walk_request(req, |name, symbols, label_pairs, samples| {
            builder.push_series(
                name,
                label_pairs.iter().map(|&(k_sym, v_sym)| {
                    (
                        symbols[k_sym as usize].as_str(),
                        symbols[v_sym as usize].as_str(),
                    )
                }),
                samples.iter().map(|s| Sample::new(s.timestamp, s.value)),
            )?;
            Ok(())
        })?;
        let built = builder.finish()?;
        stats.written_samples = built.meta.sample_count;
        Ok(IngestBatch {
            batch: built.batch,
            meta: built.meta,
            stats,
        })
    }

    fn request_wire_only(
        &mut self,
        req: &prost_rw2::Request,
    ) -> Result<WireDecodeSummary, IngestError> {
        let mut summary = WireDecodeSummary::default();
        let stats = self.walk_request(req, |name, symbols, label_pairs, samples| {
            summary.label_bytes += name.len() as u64;
            summary.checksum = fold_str(summary.checksum, name);
            for &(k_sym, v_sym) in label_pairs {
                let k = symbols[k_sym as usize].as_str();
                let v = symbols[v_sym as usize].as_str();
                summary.label_bytes += (k.len() + v.len()) as u64;
                summary.checksum = fold_str(summary.checksum, k);
                summary.checksum = fold_str(summary.checksum, v);
            }
            for s in samples {
                summary.samples += 1;
                summary.checksum ^=
                    (s.timestamp as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ s.value.to_bits();
            }
            Ok(())
        })?;
        summary.series = stats.series;
        summary.skipped_histograms = stats.skipped_histograms;
        summary.skipped_exemplars = stats.skipped_exemplars;
        Ok(summary)
    }
}

#[inline]
fn fold_str(acc: u64, s: &str) -> u64 {
    let bytes = s.as_bytes();
    let first = u64::from(bytes.first().copied().unwrap_or(0));
    let last = u64::from(bytes.last().copied().unwrap_or(0));
    acc.rotate_left(5) ^ ((bytes.len() as u64) << 16) ^ (first << 8) ^ last
}

fn validate_prost_labels(
    ts_idx: usize,
    ingest: &IngestConfig,
    labels_refs: &[u32],
    symbols: &[String],
    sym_class: &mut [u8],
    label_pairs: &mut Vec<(u32, u32)>,
    unsorted_keys: &mut Vec<u32>,
) -> Result<(u32, usize), IngestError> {
    let (pairs, rem) = labels_refs.as_chunks::<2>();
    if !rem.is_empty() {
        return Err(IngestError::InvalidRequest(format!(
            "timeseries[{ts_idx}] has odd labels_refs length {}",
            labels_refs.len()
        )));
    }
    let sym_len = symbols.len();
    let has_replica_labels = !ingest.replica_labels().is_empty();

    label_pairs.clear();
    let mut prev_raw_key: Option<(u32, &str)> = None;
    let mut name_sym: Option<u32> = None;
    let mut expanded_bytes = 0usize;
    let mut seen_all_sorted = true;

    for &[k_sym, v_sym] in pairs {
        let k_idx = k_sym as usize;
        let v_idx = v_sym as usize;
        if k_idx >= sym_len || v_idx >= sym_len {
            return Err(IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] label symbol ref ({k_sym}, {v_sym}) out of bounds"
            )));
        }
        let key = symbols[k_idx].as_str();
        let mut cls = sym_class[k_idx];
        if cls == SYM_UNCLASSIFIED {
            cls = if key.is_empty() {
                SYM_EMPTY
            } else if key == COL_NAME {
                SYM_NAME
            } else if has_replica_labels && ingest.is_replica_label(key) {
                SYM_REPLICA
            } else {
                SYM_NORMAL
            };
            sym_class[k_idx] = cls;
        }
        if cls == SYM_EMPTY {
            return Err(IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] contains an empty label name"
            )));
        }
        if let Some((prev_sym, prev_key)) = prev_raw_key {
            if k_sym == prev_sym {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] contains duplicate label name {key:?}"
                )));
            }
            match key.cmp(prev_key) {
                std::cmp::Ordering::Equal => {
                    return Err(IngestError::InvalidRequest(format!(
                        "timeseries[{ts_idx}] contains duplicate label name {key:?}"
                    )));
                }
                std::cmp::Ordering::Less => seen_all_sorted = false,
                std::cmp::Ordering::Greater => {}
            }
        }
        prev_raw_key = Some((k_sym, key));

        if cls == SYM_NAME {
            let val = symbols[v_idx].as_str();
            if v_sym == 0 || val.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] has empty {COL_NAME} value"
                )));
            }
            expanded_bytes = expanded_bytes.saturating_add(val.len());
            name_sym = Some(v_sym);
            continue;
        }

        if cls == SYM_NORMAL && v_sym != 0 {
            let val = symbols[v_idx].as_str();
            if !val.is_empty() {
                expanded_bytes = expanded_bytes
                    .saturating_add(key.len())
                    .saturating_add(val.len());
                label_pairs.push((k_sym, v_sym));
            }
        }
    }

    if !seen_all_sorted {
        unsorted_keys.clear();
        unsorted_keys.extend(pairs.iter().map(|&[k_sym, _]| k_sym));
        unsorted_keys.sort_unstable_by(|&a, &b| symbols[a as usize].cmp(&symbols[b as usize]));
        for win in unsorted_keys.windows(2) {
            if win[0] == win[1] || symbols[win[0] as usize] == symbols[win[1] as usize] {
                let dup = &symbols[win[0] as usize];
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] contains duplicate label name {dup:?}"
                )));
            }
        }
    }

    let name_sym = name_sym.ok_or_else(|| {
        IngestError::InvalidRequest(format!(
            "timeseries[{ts_idx}] is missing required {COL_NAME} label"
        ))
    })?;
    Ok((name_sym, expanded_bytes))
}

struct SymbolInterner {
    symbols: Vec<String>,
    map: HashMap<String, u32>,
}

impl SymbolInterner {
    fn new() -> Self {
        let mut map = HashMap::new();
        map.insert(String::new(), 0);
        Self {
            symbols: vec![String::new()],
            map,
        }
    }

    fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.map.get(s) {
            return id;
        }
        let id = self.symbols.len() as u32;
        self.symbols.push(s.to_owned());
        self.map.insert(s.to_owned(), id);
        id
    }
}

fn build_flat_payload(num_series: usize, samples_per_series: usize) -> Vec<u8> {
    let mut intern = SymbolInterner::new();
    let k_name = intern.intern("__name__");
    let k_job = intern.intern("job");
    let k_method = intern.intern("method");
    let k_ns = intern.intern("namespace");
    let k_pod = intern.intern("pod");
    let k_replica = intern.intern("replica");
    let k_status = intern.intern("status");

    let metrics = [
        intern.intern("http_requests_total"),
        intern.intern("http_request_duration_seconds_sum"),
        intern.intern("process_cpu_seconds_total"),
        intern.intern("go_memstats_alloc_bytes"),
    ];
    let jobs = [
        intern.intern("api"),
        intern.intern("checkout"),
        intern.intern("billing"),
    ];
    let namespaces = [intern.intern("prod-us"), intern.intern("prod-eu")];
    let methods = [
        intern.intern("GET"),
        intern.intern("POST"),
        intern.intern("PUT"),
    ];
    let statuses = [
        intern.intern("200"),
        intern.intern("201"),
        intern.intern("500"),
    ];
    let replicas = [intern.intern("ha-0"), intern.intern("ha-1")];

    let mut timeseries = Vec::with_capacity(num_series);
    for i in 0..num_series {
        let pod_val = intern.intern(&format!("pod-{i:05}"));
        let samples = (0..samples_per_series)
            .map(|s| prost_rw2::Sample {
                value: (i as f64) * 1.25 + (s as f64),
                timestamp: 1_700_000_000_000 + (s as i64) * 15_000,
                start_timestamp: 1_699_999_000_000,
            })
            .collect();
        timeseries.push(prost_rw2::TimeSeries {
            labels_refs: vec![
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
            ],
            samples,
            histograms: Vec::new(),
            exemplars: Vec::new(),
            metadata: None,
        });
    }

    prost_rw2::Request {
        symbols: intern.symbols,
        timeseries,
    }
    .encode_to_vec()
}

/// Builds a Kubernetes-like 21-label payload (shared pod/node/cluster metadata plus per-series
/// metric labels) matching realistic Prometheus scrape cardinality.
fn build_k8s_payload(num_series: usize) -> Vec<u8> {
    let mut intern = SymbolInterner::new();
    let keys = [
        "__name__",
        "app",
        "cluster",
        "container",
        "deployment",
        "endpoint",
        "env",
        "handler",
        "instance",
        "job",
        "method",
        "namespace",
        "node",
        "owner_kind",
        "pod",
        "pod_ip",
        "region",
        "replica",
        "service",
        "status",
        "zone",
    ]
    .map(|k| intern.intern(k));

    let metrics = [
        intern.intern("http_requests_total"),
        intern.intern("http_request_duration_seconds_sum"),
        intern.intern("grpc_server_handled_total"),
        intern.intern("process_resident_memory_bytes"),
    ];
    let apps = [intern.intern("frontend"), intern.intern("payments")];
    let clusters = [intern.intern("gke-prod-us"), intern.intern("gke-prod-eu")];
    let containers = [intern.intern("server"), intern.intern("envoy")];
    let deployments = [intern.intern("api-v2"), intern.intern("checkout-v3")];
    let endpoints = [intern.intern("http-metrics"), intern.intern("grpc-metrics")];
    let envs = [intern.intern("prod"), intern.intern("staging")];
    let handlers = [
        intern.intern("/api/v1/query"),
        intern.intern("/api/v1/write"),
        intern.intern("/healthz"),
    ];
    let jobs = [
        intern.intern("api"),
        intern.intern("checkout"),
        intern.intern("billing"),
    ];
    let methods = [intern.intern("GET"), intern.intern("POST")];
    let namespaces = [intern.intern("prod-us"), intern.intern("prod-eu")];
    let owner_kind = intern.intern("ReplicaSet");
    let regions = [intern.intern("us-central1"), intern.intern("europe-west1")];
    let replicas = [intern.intern("ha-0"), intern.intern("ha-1")];
    let services = [intern.intern("api-svc"), intern.intern("checkout-svc")];
    let statuses = [
        intern.intern("200"),
        intern.intern("201"),
        intern.intern("500"),
    ];
    let zones = [
        intern.intern("us-central1-a"),
        intern.intern("europe-west1-b"),
    ];

    let num_pods = 20usize;
    let nodes: Vec<u32> = (0..8)
        .map(|n| intern.intern(&format!("gke-node-pool-{n:02}")))
        .collect();
    let pods: Vec<(u32, u32, u32)> = (0..num_pods)
        .map(|p| {
            (
                intern.intern(&format!("10.24.{}.{}:8080", p / 8, 10 + (p % 8))),
                intern.intern(&format!("api-v2-7c9d8f-{p:04x}")),
                intern.intern(&format!("10.24.{}.{}", p / 8, 10 + (p % 8))),
            )
        })
        .collect();

    let mut timeseries = Vec::with_capacity(num_series);
    for i in 0..num_series {
        let pod_idx = i % num_pods;
        let (instance, pod, pod_ip) = pods[pod_idx];
        let vals = [
            metrics[i % metrics.len()],
            apps[pod_idx % apps.len()],
            clusters[pod_idx % clusters.len()],
            containers[pod_idx % containers.len()],
            deployments[pod_idx % deployments.len()],
            endpoints[pod_idx % endpoints.len()],
            envs[pod_idx % envs.len()],
            handlers[i % handlers.len()],
            instance,
            jobs[pod_idx % jobs.len()],
            methods[i % methods.len()],
            namespaces[pod_idx % namespaces.len()],
            nodes[pod_idx % nodes.len()],
            owner_kind,
            pod,
            pod_ip,
            regions[pod_idx % regions.len()],
            replicas[i % replicas.len()],
            services[pod_idx % services.len()],
            statuses[i % statuses.len()],
            zones[pod_idx % zones.len()],
        ];
        let mut labels_refs = Vec::with_capacity(keys.len() * 2);
        for (k, v) in keys.into_iter().zip(vals) {
            labels_refs.push(k);
            labels_refs.push(v);
        }
        timeseries.push(prost_rw2::TimeSeries {
            labels_refs,
            samples: vec![prost_rw2::Sample {
                value: (i as f64) * 0.5 + 1.0,
                timestamp: 1_700_000_000_000 + (i as i64 % 4) * 15_000,
                start_timestamp: 1_699_999_000_000,
            }],
            histograms: Vec::new(),
            exemplars: Vec::new(),
            metadata: None,
        });
    }

    prost_rw2::Request {
        symbols: intern.symbols,
        timeseries,
    }
    .encode_to_vec()
}

/// Builds a mixed payload where every series carries a float sample, a populated native histogram,
/// an exemplar with trace labels, and metadata. Highlights `prost`'s per-submessage heap cost when
/// histograms and exemplars are wire-validated in place by `wire.rs`.
fn build_mixed_hist_exemplar_payload(num_series: usize) -> Vec<u8> {
    let mut intern = SymbolInterner::new();
    let k_name = intern.intern("__name__");
    let k_job = intern.intern("job");
    let k_method = intern.intern("method");
    let k_ns = intern.intern("namespace");
    let k_pod = intern.intern("pod");
    let k_replica = intern.intern("replica");
    let k_status = intern.intern("status");
    let k_trace = intern.intern("trace_id");
    let k_span = intern.intern("span_id");
    let help_ref = intern.intern("Request latency and count.");
    let unit_ref = intern.intern("seconds");

    let metrics = [
        intern.intern("http_request_duration_seconds"),
        intern.intern("rpc_server_duration_seconds"),
    ];
    let jobs = [intern.intern("api"), intern.intern("checkout")];
    let namespaces = [intern.intern("prod-us"), intern.intern("prod-eu")];
    let methods = [intern.intern("GET"), intern.intern("POST")];
    let statuses = [intern.intern("200"), intern.intern("500")];
    let replicas = [intern.intern("ha-0"), intern.intern("ha-1")];

    let mut timeseries = Vec::with_capacity(num_series);
    for i in 0..num_series {
        let pod_val = intern.intern(&format!("pod-{i:05}"));
        let trace_val = intern.intern(&format!("{i:016x}deadbeefcafebabe"));
        let span_val = intern.intern(&format!("{i:016x}"));
        timeseries.push(prost_rw2::TimeSeries {
            labels_refs: vec![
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
            ],
            samples: vec![prost_rw2::Sample {
                value: (i as f64) * 0.25 + 1.0,
                timestamp: 1_700_000_000_000,
                start_timestamp: 1_699_999_000_000,
            }],
            histograms: vec![prost_rw2::Histogram {
                count: Some(prost_rw2::histogram::Count::CountInt(42 + i as u64)),
                sum: 12.5 + (i as f64) * 0.01,
                schema: 3,
                zero_threshold: 0.001,
                zero_count: Some(prost_rw2::histogram::ZeroCount::ZeroCountInt(3)),
                negative_spans: vec![prost_rw2::BucketSpan {
                    offset: -2,
                    length: 4,
                }],
                negative_deltas: vec![1, 0, -1, 2],
                negative_counts: Vec::new(),
                positive_spans: vec![
                    prost_rw2::BucketSpan {
                        offset: 0,
                        length: 4,
                    },
                    prost_rw2::BucketSpan {
                        offset: 2,
                        length: 4,
                    },
                ],
                positive_deltas: vec![4, 2, -1, 3, -2, 1, 0, -1],
                positive_counts: Vec::new(),
                reset_hint: prost_rw2::histogram::ResetHint::No as i32,
                timestamp: 1_700_000_000_000,
                custom_values: Vec::new(),
                start_timestamp: 1_699_999_000_000,
            }],
            exemplars: vec![prost_rw2::Exemplar {
                labels_refs: vec![k_span, span_val, k_trace, trace_val],
                value: 0.042,
                timestamp: 1_700_000_000_000,
            }],
            metadata: Some(prost_rw2::Metadata {
                r#type: prost_rw2::metadata::MetricType::Histogram as i32,
                help_ref,
                unit_ref,
            }),
        });
    }

    prost_rw2::Request {
        symbols: intern.symbols,
        timeseries,
    }
    .encode_to_vec()
}

fn bench_config() -> Rw2Config {
    Rw2Config::default().with_ingest(
        IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap(),
    )
}

fn assert_parser_parity(label: &str, raw: &[u8]) {
    let cfg = bench_config();
    let mut wire_dec = Rw2Decoder::new(cfg.clone());
    let mut prost_dec = ProstRw2Decoder::new(cfg);

    let wire_summary = wire_dec.decode_protobuf_wire_only(raw).unwrap();
    let fresh_summary = prost_dec.decode_fresh_wire_only(raw).unwrap();
    let reused_summary = prost_dec.decode_reused_wire_only(raw).unwrap();
    assert_eq!(
        wire_summary, fresh_summary,
        "{label}: wire vs prost_fresh wire_only mismatch"
    );
    assert_eq!(
        wire_summary, reused_summary,
        "{label}: wire vs prost_reused wire_only mismatch"
    );

    let wire_batch = wire_dec.decode_protobuf(raw).unwrap();
    let fresh_batch = prost_dec.decode_fresh_end_to_end(raw).unwrap();
    let reused_batch = prost_dec.decode_reused_end_to_end(raw).unwrap();
    assert_eq!(
        wire_batch.stats, fresh_batch.stats,
        "{label}: stats mismatch"
    );
    assert_eq!(
        wire_batch.stats, reused_batch.stats,
        "{label}: reused stats mismatch"
    );
    assert_eq!(wire_batch.meta, fresh_batch.meta, "{label}: meta mismatch");
    assert_eq!(
        wire_batch.meta, reused_batch.meta,
        "{label}: reused meta mismatch"
    );
    assert_eq!(
        wire_batch.batch, fresh_batch.batch,
        "{label}: RecordBatch mismatch"
    );
    assert_eq!(
        wire_batch.batch, reused_batch.batch,
        "{label}: reused RecordBatch mismatch"
    );
}

fn main() {
    // Verify `prost_rw2` matches `Rw2Decoder` on the real Go-generated RW 2.0 wire fixture.
    let fixture_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/ingest/rw2/basic.pb");
    let go_fixture = std::fs::read(&fixture_path).expect("read Go RW 2.0 basic.pb fixture");
    assert_parser_parity("go_fixture_basic_pb", &go_fixture);

    let cases: [(&str, Vec<u8>); 5] = [
        ("flat_100x1", build_flat_payload(100, 1)),
        ("flat_1000x1", build_flat_payload(1_000, 1)),
        ("flat_1000x4", build_flat_payload(1_000, 4)),
        ("k8s_1000x1", build_k8s_payload(1_000)),
        (
            "mixed_hist_ex_1000x1",
            build_mixed_hist_exemplar_payload(1_000),
        ),
    ];

    for (name, raw) in &cases {
        assert_parser_parity(name, raw);
    }

    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    for (case_name, raw) in cases {
        let raw_len = raw.len() as u64;

        // Wire-only: isolates protobuf decoding, symbol lookup, and validation from Arrow building.
        {
            let raw = raw.clone();
            let name = format!("Rw2Parser/op=wire_only/case={case_name}/parser=prost_fresh");
            suite = suite.bench(&name, move |b| {
                let mut dec = ProstRw2Decoder::new(bench_config());
                black_box(dec.decode_fresh_wire_only(black_box(&raw)).unwrap());
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    black_box(dec.decode_fresh_wire_only(black_box(&raw)).unwrap());
                }
            });
        }
        {
            let raw = raw.clone();
            let name = format!("Rw2Parser/op=wire_only/case={case_name}/parser=prost_reused");
            suite = suite.bench(&name, move |b| {
                let mut dec = ProstRw2Decoder::new(bench_config());
                black_box(dec.decode_reused_wire_only(black_box(&raw)).unwrap());
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    black_box(dec.decode_reused_wire_only(black_box(&raw)).unwrap());
                }
            });
        }
        {
            let raw = raw.clone();
            let name = format!("Rw2Parser/op=wire_only/case={case_name}/parser=wire");
            suite = suite.bench(&name, move |b| {
                let mut dec = Rw2Decoder::new(bench_config());
                black_box(dec.decode_protobuf_wire_only(black_box(&raw)).unwrap());
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    black_box(dec.decode_protobuf_wire_only(black_box(&raw)).unwrap());
                }
            });
        }

        // End-to-end: full protobuf decode into canonical `chunk_hot_variant_v1` Arrow RecordBatch.
        {
            let raw = raw.clone();
            let name = format!("Rw2Parser/op=end_to_end/case={case_name}/parser=prost_fresh");
            suite = suite.bench(&name, move |b| {
                let mut dec = ProstRw2Decoder::new(bench_config());
                black_box(dec.decode_fresh_end_to_end(black_box(&raw)).unwrap());
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    black_box(dec.decode_fresh_end_to_end(black_box(&raw)).unwrap());
                }
            });
        }
        {
            let raw = raw.clone();
            let name = format!("Rw2Parser/op=end_to_end/case={case_name}/parser=prost_reused");
            suite = suite.bench(&name, move |b| {
                let mut dec = ProstRw2Decoder::new(bench_config());
                black_box(dec.decode_reused_end_to_end(black_box(&raw)).unwrap());
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    black_box(dec.decode_reused_end_to_end(black_box(&raw)).unwrap());
                }
            });
        }
        {
            let name = format!("Rw2Parser/op=end_to_end/case={case_name}/parser=wire");
            suite = suite.bench(&name, move |b| {
                let mut dec = Rw2Decoder::new(bench_config());
                black_box(dec.decode_protobuf(black_box(&raw)).unwrap());
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    black_box(dec.decode_protobuf(black_box(&raw)).unwrap());
                }
            });
        }
    }

    suite.run();
}
