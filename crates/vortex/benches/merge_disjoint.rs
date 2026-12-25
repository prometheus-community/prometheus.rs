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

// Vortex runs write compression on Tokio worker threads, so use `ProcessAlloc` to count Rust
// allocations across all threads. `vortex-zstd` links C `libzstd`, whose `malloc` calls bypass
// `#[global_allocator]`, so `preset=compact` `B/op` excludes C `libzstd` allocations.
#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

const NUM_SHARDS: usize = 4;
const METRICS_PER_SHARD: usize = 5;
const SERIES_PER_METRIC: usize = 100;
const SAMPLES_PER_SERIES: usize = 20;

struct ShardFixture {
    shards: Vec<(ByteBuffer, SchemaRef)>,
    expected_rows: usize,
    input_bytes: u64,
}

async fn build_shards(
    session: &VortexSession,
    config: &SchemaConfig,
    preset: CompressionPreset,
) -> ShardFixture {
    let mut shards = Vec::with_capacity(NUM_SHARDS);
    let mut total_rows = 0usize;
    let mut input_bytes = 0u64;

    for shard_idx in 0..NUM_SHARDS {
        let mut builder = ChunkBatchBuilder::new(config.clone());
        for m in 0..METRICS_PER_SHARD {
            let metric_idx = shard_idx * METRICS_PER_SHARD + m;
            let metric_name = format!("app_metric_{metric_idx:03}_total");
            for s in 0..SERIES_PER_METRIC {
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
                let samples = (0..SAMPLES_PER_SERIES).map(|i| {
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

fn main() {
    // Use a fixed 2-worker multi-thread runtime (unlike `current_thread` in `merge.rs`) so
    // Vortex's `spawn_cpu` column compression runs on worker threads while keeping variance
    // bounded across hosts with different core counts.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let session = default_session();

    let mut suite = Suite::from_env("prometheus-vortex").with_alloc(&ALLOC);
    let configs = [
        ("default", SchemaConfig::default()),
        (
            "unshredded",
            SchemaConfig::new(Vec::<String>::new()).expect("empty hot_labels"),
        ),
    ];

    for (labels_mode, config) in configs {
        for preset in [CompressionPreset::Default, CompressionPreset::Compact] {
            let config = config.clone();
            let name = format!(
                "MergeDisjoint/labels={labels_mode}/preset={}",
                preset.as_str()
            );
            let rt_ref = &rt;
            let sess_ref = &session;
            let mut fixture: Option<ShardFixture> = None;
            suite = suite.bench(name, move |b| {
                // Build and cache shards lazily on first invocation so `--list` and filtered
                // `-bench` runs skip unused cases without rebuilding across calibration passes or
                // `-count` epochs.
                let fixture = fixture.get_or_insert_with(|| {
                    rt_ref.block_on(build_shards(sess_ref, &config, preset))
                });
                b.report_allocs();
                b.set_bytes(fixture.input_bytes);
                b.reset_timer();
                while b.keep_running() {
                    let (out, rows) = rt_ref
                        .block_on(merge_disjoint(sess_ref, &fixture.shards, preset))
                        .expect("merge disjoint");
                    assert_eq!(rows, fixture.expected_rows);
                    black_box((out, rows));
                }
            });
        }
    }

    suite.run();
}
