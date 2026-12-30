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

//! Benchmarks for the `prom-ingester` write path: decoding a Remote Write 2.0 request, committing
//! it to memory, and cutting memory into a local part.
//!
//! `op=decode` decodes only, so `op=push` minus `op=decode` is the cost of committing to memory.
//! `MB/s` counts uncompressed protobuf bytes, as in `prometheus-ingest`'s `rw2_decode`.
//!
//! `FlightPush` takes the same series as `prom-router` forwards them, as Arrow Flight `IngestAPI`
//! frames of a `chunk_hot_variant_v1` batch, so it compares with `Rw2Push` op for op.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingester --bench push -- -- -benchtime 500ms -count 6 | tee push.txt
//! ```

use std::hint::black_box;

use benchfmt::{ProcessAlloc, Suite};
use prometheus_ingest::{
    DEFAULT_MAX_INGEST_BATCH_BYTES, RW2_CONTENT_TYPE, Rw2Config, Rw2Decoder,
    decode_ingest_flight_data, encode_ingest_flight_data,
};
use prometheus_ingester::{Ingester, IngesterConfig};
use prometheus_storage::{Limits, TenantLimits};

// Counts all threads, because cutting builds batches on Tokio's blocking pool.
#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

/// Series per request, matching Prometheus' default `max_samples_per_send`.
const SERIES: usize = 2_000;
/// Requests per cut: 10s of one sender scraping every 15s with 3 shards is far less; this is a
/// busy tenant.
const REQUESTS_PER_CUT: usize = 30;

fn varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn len_field(buf: &mut Vec<u8>, field: u64, bytes: &[u8]) {
    varint(buf, (field << 3) | 2);
    varint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

/// A request with one sample for each of [`SERIES`] Kubernetes-like series: the Snappy-compressed
/// body, and the length of the uncompressed protobuf.
fn request(ts: i64) -> (Vec<u8>, u64) {
    let mut symbols: Vec<String> = vec![String::new()];
    let mut symbol = |s: String| -> u64 {
        if let Some(i) = symbols.iter().position(|x| *x == s) {
            return i as u64;
        }
        symbols.push(s);
        (symbols.len() - 1) as u64
    };
    let mut timeseries = Vec::with_capacity(SERIES);
    for s in 0..SERIES {
        let labels = [
            ("__name__", format!("app_metric_{:02}_total", s % 20)),
            ("cluster", "prod-eu-west-1".to_owned()),
            (
                "instance",
                format!("10.0.{}.{}:8080", s / 256 % 256, s % 256),
            ),
            ("job", format!("app-{}", s % 10)),
            ("namespace", format!("ns-{}", s % 5)),
            ("pod", format!("app-{}-{s}", s % 10)),
        ];
        let mut refs = Vec::new();
        for (name, value) in labels {
            let name = symbol(name.to_owned());
            let value = symbol(value);
            varint(&mut refs, name);
            varint(&mut refs, value);
        }
        let mut sample = Vec::new();
        varint(&mut sample, (1 << 3) | 1);
        sample.extend_from_slice(&(s as f64).to_bits().to_le_bytes());
        varint(&mut sample, 2 << 3);
        varint(&mut sample, ts as u64);
        let mut series = Vec::new();
        len_field(&mut series, 1, &refs);
        len_field(&mut series, 2, &sample);
        timeseries.push(series);
    }
    let mut raw = Vec::new();
    for s in &symbols {
        len_field(&mut raw, 4, s.as_bytes());
    }
    for s in &timeseries {
        len_field(&mut raw, 5, s);
    }
    let body = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
    (body, raw.len() as u64)
}

fn ingester(dir: &std::path::Path) -> Ingester {
    let _ = std::fs::remove_dir_all(dir);
    let mut config = IngesterConfig::new(dir);
    let per_tenant = Limits::new(4 << 30, 4 << 20, 1 << 30);
    config.limits = TenantLimits::new(8 << 30, 10, per_tenant);
    config.max_local_bytes = u64::MAX;
    Ingester::open(config).unwrap()
}

fn main() {
    let dir = std::env::temp_dir().join(format!("prom-ingester-bench-{}", std::process::id()));
    let (body, raw_len) = request(1_700_000_000_000);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut suite = Suite::from_env("prometheus-ingester").with_alloc(&ALLOC);

    let decode_body = body.clone();
    suite = suite.bench("Rw2Push/series=2k/op=decode", move |b| {
        let mut decoder = Rw2Decoder::new(Rw2Config::default());
        b.report_allocs();
        b.set_bytes(raw_len);
        b.reset_timer();
        while b.keep_running() {
            black_box(
                decoder
                    .decode_http(RW2_CONTENT_TYPE, ["snappy"], &decode_body)
                    .unwrap(),
            );
        }
    });

    let push_dir = dir.join("push");
    let push_body = body.clone();
    suite = suite.bench("Rw2Push/series=2k/op=push", move |b| {
        let ingester = ingester(&push_dir);
        // Registers the series and fills the decoder pool, so that only steady-state pushes count.
        ingester
            .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &push_body)
            .unwrap();
        b.report_allocs();
        b.set_bytes(raw_len);
        b.reset_timer();
        while b.keep_running() {
            black_box(
                ingester
                    .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &push_body)
                    .unwrap(),
            );
        }
    });

    // The same series as `prom-router` forwards them: the batch it decoded, as IPC frames.
    let decoded = Rw2Decoder::new(Rw2Config::default())
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap()
        .0
        .batch;
    let frames = encode_ingest_flight_data("team-a", &decoded).unwrap();
    let frame_bytes: u64 = frames
        .iter()
        .map(|f| (f.data_header.len() + f.data_body.len()) as u64)
        .sum();

    let decode_frames = frames.clone();
    suite = suite.bench("FlightPush/series=2k/op=decode", move |b| {
        b.report_allocs();
        b.set_bytes(frame_bytes);
        b.reset_timer();
        while b.keep_running() {
            black_box(
                decode_ingest_flight_data(&decode_frames, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap(),
            );
        }
    });

    let flight_dir = dir.join("flight");
    suite = suite.bench("FlightPush/series=2k/op=push", move |b| {
        let ingester = ingester(&flight_dir);
        // Registers the series, so that only steady-state pushes count.
        let push = |ingester: &Ingester| {
            let mut requests =
                decode_ingest_flight_data(&frames, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap();
            let request = requests.pop().unwrap();
            ingester
                .push_chunk_batch(&request.tenant_id, &request.batch)
                .unwrap()
        };
        push(&ingester);
        b.report_allocs();
        b.set_bytes(frame_bytes);
        b.reset_timer();
        while b.keep_running() {
            black_box(push(&ingester));
        }
    });

    // One op is `REQUESTS_PER_CUT` pushes of new samples and the cut that writes them to a part.
    let cut_dir = dir.join("cut");
    let requests: Vec<_> = (0..REQUESTS_PER_CUT as i64)
        .map(|i| request(1_700_000_000_000 + i * 1_000))
        .collect();
    let raw_bytes = requests.iter().map(|(_, raw_len)| raw_len).sum();
    let bodies: Vec<_> = requests.into_iter().map(|(body, _)| body).collect();
    let runtime = &runtime;
    suite = suite.bench("Rw2Push/series=2k/requests=30/op=push_and_cut", move |b| {
        let ingester = ingester(&cut_dir);
        let push_and_cut = || {
            for body in &bodies {
                ingester
                    .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], body)
                    .unwrap();
            }
            let report = runtime.block_on(ingester.cut_parts()).unwrap();
            assert_eq!(report.samples, (SERIES * REQUESTS_PER_CUT) as u64);
        };
        // Registers the series, creates the tenant's directory, and fills the decoder pool, so
        // that only steady-state rounds count.
        push_and_cut();
        b.report_allocs();
        b.set_bytes(raw_bytes);
        b.reset_timer();
        while b.keep_running() {
            push_and_cut();
        }
        // Parts pile up during the loop, which `max_local_bytes` allows, so that removing them is
        // not measured. The directory is removed at the end.
    });

    suite.run();
    let _ = std::fs::remove_dir_all(&dir);
}
