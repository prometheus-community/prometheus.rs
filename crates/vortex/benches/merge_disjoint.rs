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

//! Benchmarks for [`prometheus_vortex::merge_disjoint`] across disjoint metric shards.
//!
//! Covers three shapes to separate fixed per-block compressor scratch from per-byte scaling:
//! - `small`: 4 shards, 2,000 series total, 20 samples/series (40,000 samples).
//! - `l1_2h`: 4 shards, 2,000 series total, 480 samples/series (960,000 samples, 2h at 15s).
//! - `multi_block`: 4 shards, 10,000 series total, 20 samples/series (200,000 samples, crossing
//!   Vortex's 8,192-row default block size and `DictStrategy` probe window).
//!
//! Two more shapes write several row blocks of 480 samples/series, on 2 threads and on all cores,
//! to show how compressing blocks in parallel scales:
//! - `l1_2h_12k`: 4 shards, 12,000 series total (5,760,000 samples).
//! - `l1_2h_32k`: 4 shards, 32,768 series total (15,728,640 samples).
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-vortex --bench merge_disjoint -- -- -benchtime 500ms -count 6 | tee merge_disjoint.txt
//! ```

use std::hint::black_box;

use arrow_schema::SchemaRef;
use benchfmt::{ProcessAlloc, Suite};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
use prometheus_vortex::{
    ByteBuffer, CompressionPreset, VortexSession, default_session, merge_disjoint,
    write_vortex_bytes,
};
use tokio::runtime::Runtime;

// Vortex runs write compression on Tokio worker threads, so use `ProcessAlloc` to count Rust
// allocations across all threads. `vortex-zstd` links C `libzstd`, whose `malloc` calls bypass
// `#[global_allocator]`, so `preset=compact` `B/op` excludes C `libzstd` allocations.
#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

#[derive(Clone, Copy)]
struct Shape {
    name: &'static str,
    num_shards: usize,
    metrics_per_shard: usize,
    series_per_metric: usize,
    samples_per_series: usize,
}

const SHAPES: &[Shape] = &[
    Shape {
        name: "small",
        num_shards: 4,
        metrics_per_shard: 5,
        series_per_metric: 100,
        samples_per_series: 20,
    },
    Shape {
        name: "l1_2h",
        num_shards: 4,
        metrics_per_shard: 5,
        series_per_metric: 100,
        samples_per_series: 480,
    },
    Shape {
        name: "multi_block",
        num_shards: 4,
        metrics_per_shard: 25,
        series_per_metric: 100,
        samples_per_series: 20,
    },
];

const MULTI_BLOCK_2H_SHAPES: &[Shape] = &[
    Shape {
        name: "l1_2h_12k",
        num_shards: 4,
        metrics_per_shard: 30,
        series_per_metric: 100,
        samples_per_series: 480,
    },
    Shape {
        name: "l1_2h_32k",
        num_shards: 4,
        metrics_per_shard: 64,
        series_per_metric: 128,
        samples_per_series: 480,
    },
];

struct ShardFixture {
    shards: Vec<(ByteBuffer, SchemaRef)>,
    expected_rows: usize,
    input_bytes: u64,
}

async fn build_shards(
    session: &VortexSession,
    config: &SchemaConfig,
    preset: CompressionPreset,
    shape: Shape,
) -> ShardFixture {
    let mut shards = Vec::with_capacity(shape.num_shards);
    let mut total_rows = 0usize;
    let mut input_bytes = 0u64;

    for shard_idx in 0..shape.num_shards {
        let mut builder = ChunkBatchBuilder::new(config.clone());
        for m in 0..shape.metrics_per_shard {
            let metric_idx = shard_idx * shape.metrics_per_shard + m;
            let metric_name = format!("app_metric_{metric_idx:03}_total");
            for s in 0..shape.series_per_metric {
                let cluster = format!("cluster-{}", s % 2);
                let job = format!("job-{}", m % 4);
                let namespace = format!("ns-{}", s % 10);
                let instance = format!("10.0.{shard_idx}.{s}:8080");
                let pod = format!("app-{m}-{s:03}");
                let extra_k1 = format!("m{metric_idx}_route");
                let extra_v1 = format!("/v1/op/{}", s % 8);
                let extra_k2 = format!("m{metric_idx}_code");
                let extra_v2 = ["200", "404", "500"][s % 3].to_owned();
                let labels = [
                    ("cluster", cluster.as_str()),
                    ("job", job.as_str()),
                    ("namespace", namespace.as_str()),
                    ("instance", instance.as_str()),
                    ("pod", pod.as_str()),
                    (extra_k1.as_str(), extra_v1.as_str()),
                    (extra_k2.as_str(), extra_v2.as_str()),
                ];
                let samples = (0..shape.samples_per_series).map(|i| {
                    Sample::new(
                        1_760_000_000_000 + (i as i64) * 15_000,
                        ((metric_idx * 1_000 + s) as f64) + (i as f64) * 1.5,
                    )
                });
                builder
                    .push_series(&metric_name, labels, samples)
                    .expect("push series");
                total_rows += 1;
            }
        }
        let built = builder.finish().expect("finish shard");
        // Measure throughput against uncompressed Arrow input bytes so `MB/s` stays comparable
        // across compression presets and future compression-ratio changes.
        input_bytes += built.batch.get_array_memory_size() as u64;
        let schema = built.batch.schema();
        let (bytes, _) = write_vortex_bytes(session, &built, preset)
            .await
            .expect("write shard");
        shards.push((bytes, schema));
    }

    ShardFixture {
        shards,
        expected_rows: total_rows,
        input_bytes,
    }
}

fn runtime(threads: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn add_bench<'a>(
    suite: Suite<'a>,
    name: String,
    rt: &'a Runtime,
    session: &'a VortexSession,
    config: SchemaConfig,
    preset: CompressionPreset,
    shape: Shape,
) -> Suite<'a> {
    let bench_name = name.clone();
    let mut fixture: Option<ShardFixture> = None;
    suite.bench(name, move |b| {
        // Build and warm up shards lazily on first invocation so `--list` and filtered
        // `-bench` runs skip unused cases without rebuilding across calibration passes
        // or `-count` epochs.
        let fixture = fixture.get_or_insert_with(|| {
            let built = rt.block_on(build_shards(session, &config, preset, shape));
            let shard_bytes: u64 = built.shards.iter().map(|(buf, _)| buf.len() as u64).sum();
            let total_samples = (built.expected_rows * shape.samples_per_series) as f64;
            let (warmup_out, warmup_rows) = rt
                .block_on(merge_disjoint(session, &built.shards, preset))
                .expect("warmup merge disjoint");
            assert_eq!(warmup_rows, built.expected_rows);
            // Emit exact serialized shard and merged sizes to stderr so stdout stays
            // pure benchfmt for benchstat.
            eprintln!(
                "# {bench_name}: input={shard_bytes} B, output={} B ({:.4} bytes/sample)",
                warmup_out.len(),
                warmup_out.len() as f64 / total_samples
            );
            built
        });
        b.report_allocs();
        b.set_bytes(fixture.input_bytes);
        b.reset_timer();
        while b.keep_running() {
            let (out, rows) = rt
                .block_on(merge_disjoint(session, &fixture.shards, preset))
                .expect("merge disjoint");
            assert_eq!(rows, fixture.expected_rows);
            black_box((out, rows));
        }
    })
}

fn main() {
    // Use a fixed 2-worker multi-thread runtime (unlike `current_thread` in `merge.rs`) so
    // Vortex's `spawn_cpu` column compression runs on worker threads while keeping variance
    // bounded across hosts with different core counts.
    let rt = runtime(2);
    let rt_all = runtime(std::thread::available_parallelism().map_or(2, usize::from));
    let session = default_session();

    let mut suite = Suite::from_env("prometheus-vortex").with_alloc(&ALLOC);
    let configs = [
        ("default", SchemaConfig::default()),
        (
            "unshredded",
            SchemaConfig::new(Vec::<String>::new()).expect("empty hot_labels"),
        ),
    ];

    for &shape in SHAPES {
        for (labels_mode, config) in &configs {
            for preset in [CompressionPreset::Default, CompressionPreset::Compact] {
                let name = format!(
                    "MergeDisjoint/shape={}/labels={labels_mode}/preset={}",
                    shape.name,
                    preset.as_str()
                );
                suite = add_bench(suite, name, &rt, &session, config.clone(), preset, shape);
            }
        }
    }

    for &shape in MULTI_BLOCK_2H_SHAPES {
        for preset in [CompressionPreset::Default, CompressionPreset::Compact] {
            for (threads, rt) in [("2", &rt), ("all", &rt_all)] {
                let name = format!(
                    "MergeDisjoint/shape={}/labels=default/preset={}/threads={threads}",
                    shape.name,
                    preset.as_str()
                );
                let config = SchemaConfig::default();
                suite = add_bench(suite, name, rt, &session, config, preset, shape);
            }
        }
    }

    suite.run();
}
