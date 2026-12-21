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

//! Benchmarks for canonical `chunk_hot_variant_v1` Arrow Flight encoding, decoding, and shard-slice
//! compaction.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingest --bench canonical_flight -- -- \
//!   -bench '^CanonicalFlight' -benchtime 500ms -count 6 -cpu 2 -benchmem | tee canonical_flight.txt
//! ```

use std::hint::black_box;

use arrow_array::RecordBatch;
use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::{
    DEFAULT_MAX_CANONICAL_BATCH_BYTES, SchemaConfig, compact_record_batch,
    decode_canonical_flight_data, encode_canonical_flight_data,
};
use prometheus_schema::{ChunkBatchBuilder, Sample};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const SAMPLES_PER_SERIES: usize = 10;
const METRICS: [&str; 4] = [
    "http_requests_total",
    "http_request_duration_seconds_sum",
    "process_cpu_seconds_total",
    "go_memstats_alloc_bytes",
];
const JOBS: [&str; 3] = ["api", "checkout", "billing"];
const NAMESPACES: [&str; 2] = ["prod-us", "prod-eu"];
const TENANT_ID: &str = "tenant-bench";

fn build_batch(num_series: usize) -> RecordBatch {
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    let samples: Vec<Sample> = (0..SAMPLES_PER_SERIES)
        .map(|s| Sample::new(1_700_000_000_000 + (s as i64) * 15_000, (s as f64) * 1.25))
        .collect();
    for i in 0..num_series {
        let pod = format!("api-server-7d9f8b6c5-{i:05x}");
        let handler = format!("/api/v1/resource/{i:05}/status");
        builder
            .push_series(
                METRICS[i % METRICS.len()],
                [
                    ("cluster", "prod-eu-west-1"),
                    ("handler", handler.as_str()),
                    ("job", JOBS[i % JOBS.len()]),
                    ("namespace", NAMESPACES[i % NAMESPACES.len()]),
                    ("pod", pod.as_str()),
                ],
                samples.iter().copied(),
            )
            .expect("push series");
    }
    builder.finish().expect("finish batch").batch
}

fn ipc_wire_bytes(frames: &[arrow_flight::FlightData]) -> u64 {
    frames
        .iter()
        .map(|f| (f.data_header.len() + f.data_body.len()) as u64)
        .sum()
}

fn main() {
    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    for num_series in [1_000usize, 10_000] {
        let batch = build_batch(num_series);
        let frames = encode_canonical_flight_data(TENANT_ID, &batch).expect("encode batch");
        let wire_bytes = ipc_wire_bytes(&frames);
        let total_samples = (num_series * SAMPLES_PER_SERIES) as u64;

        let slice_len = num_series / 8;
        let shard_slice = batch.slice(num_series / 2, slice_len);
        let compacted_once = compact_record_batch(&shard_slice).expect("compact shard slice");
        let compacted_wire_bytes = ipc_wire_bytes(
            &encode_canonical_flight_data(TENANT_ID, &compacted_once).expect("encode shard"),
        );

        let encode_batch = batch.clone();
        suite = suite.bench(
            format!("CanonicalFlight/op=encode/series={num_series}/samples={SAMPLES_PER_SERIES}"),
            move |b| {
                let warm = encode_canonical_flight_data(TENANT_ID, black_box(&encode_batch))
                    .expect("encode");
                assert_eq!(ipc_wire_bytes(&warm), wire_bytes);
                black_box(warm);
                b.set_bytes(wire_bytes);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = encode_canonical_flight_data(TENANT_ID, black_box(&encode_batch))
                        .expect("encode");
                    black_box(out);
                }
            },
        );

        suite = suite.bench(
            format!("CanonicalFlight/op=decode/series={num_series}/samples={SAMPLES_PER_SERIES}"),
            move |b| {
                let warm = decode_canonical_flight_data(
                    black_box(&frames),
                    DEFAULT_MAX_CANONICAL_BATCH_BYTES,
                )
                .expect("decode");
                assert_eq!(warm.len(), 1);
                assert_eq!(warm[0].sample_count, total_samples);
                black_box(warm);
                b.set_bytes(wire_bytes);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = decode_canonical_flight_data(
                        black_box(&frames),
                        DEFAULT_MAX_CANONICAL_BATCH_BYTES,
                    )
                    .expect("decode");
                    black_box(out);
                }
            },
        );

        suite = suite.bench(
            format!(
                "CanonicalFlight/op=compact_1of8/series={num_series}/samples={SAMPLES_PER_SERIES}"
            ),
            move |b| {
                let warm = compact_record_batch(black_box(&shard_slice)).expect("compact");
                assert_eq!(warm.num_rows(), slice_len);
                black_box(warm);
                b.set_bytes(compacted_wire_bytes);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = compact_record_batch(black_box(&shard_slice)).expect("compact");
                    black_box(out);
                }
            },
        );
    }

    suite.run();
}
