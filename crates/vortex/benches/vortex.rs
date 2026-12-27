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

//! Benchmarks for `prometheus-vortex` (`chunk_hot_variant_v1`) covering `.vortex` writes,
//! disjoint L0 merges, and `promql-rs` scans.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-vortex --bench vortex -- -- -benchtime 200ms -count 6 | tee vortex.txt
//! ```

use std::cell::OnceCell;
use std::hint::black_box;
use std::rc::Rc;

use benchfmt::{ProcessAlloc, Suite};
use prometheus_schema::{ChunkBatchBuilder, PromBatch, STALE_NAN, Sample, SchemaConfig};
use prometheus_vortex::{CompressionPreset, default_session, merge_disjoint, write_vortex_bytes};

// Multi-threaded Tokio spawns Vortex and DataFusion work across worker threads, so use
// `ProcessAlloc` instead of thread-local `CountingAlloc`.
#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

const WINDOW_5M_SERIES: usize = 60_000;
const WINDOW_5M_LABEL_NAMES: usize = 391;

fn build_fixture(num_series: usize, samples_per_series: usize, shard_id: usize) -> PromBatch {
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    let metric = format!("http_requests_total_{shard_id}");
    for s in 0..num_series {
        let cluster = format!("cluster-{}", s % 4);
        let ns = format!("ns-{}", s % 10);
        let job = format!("job-{}", s % 8);
        let instance = format!("10.0.{}.{}:8080", (s / 256) % 256, s % 256);
        let pod = format!("pod-{s}");
        let handler = if s % 40 == 0 { "promql" } else { "ingest" };
        let rare_key = format!("shard_{shard_id}_label");
        let rare_val = format!("v-{}", s % 32);

        let mut samples = Vec::with_capacity(samples_per_series);
        for i in 0..samples_per_series {
            let ts = 1_760_000_000_000 + (i as i64) * 15_000;
            let val = if i + 1 == samples_per_series && s % 20 == 0 {
                STALE_NAN
            } else {
                (s as f64) + (i as f64) * 3.0
            };
            samples.push(Sample::new(ts, val));
        }
        builder
            .push_series(
                &metric,
                [
                    ("cluster", cluster.as_str()),
                    ("namespace", ns.as_str()),
                    ("job", job.as_str()),
                    ("instance", instance.as_str()),
                    ("pod", pod.as_str()),
                    ("handler", handler),
                    (rare_key.as_str(), rare_val.as_str()),
                ],
                samples,
            )
            .expect("push series");
    }
    builder.finish().expect("finish batch")
}

/// Builds a 5-minute window (20 samples/series) with [`WINDOW_5M_LABEL_NAMES`] distinct label
/// names spread over the metrics, so the residual Variant metadata differs between metrics.
fn build_window_5m() -> PromBatch {
    const SERIES_PER_METRIC: usize = 100;
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    for s in 0..WINDOW_5M_SERIES {
        let m = s / SERIES_PER_METRIC;
        let metric = format!("app_subsystem_metric_{m:04}_total");
        let namespace = format!("ns-{}", s % 10);
        let job = format!("job-{}", m % 8);
        let instance = format!("10.0.{}.{}:8080", (s / 256) % 256, s % 256);
        let pod = format!("api-server-7d9f8b6c5-{s:05x}");
        let extra: Vec<(String, String)> = (0..4)
            .map(|k| {
                (
                    format!("label_{:03}", (m * 4 + k) % WINDOW_5M_LABEL_NAMES),
                    format!("value-{}", (s * (k + 1)) % 37),
                )
            })
            .collect();
        let labels = [
            ("cluster", "prod-eu-west-1"),
            ("namespace", namespace.as_str()),
            ("job", job.as_str()),
            ("instance", instance.as_str()),
            ("pod", pod.as_str()),
        ]
        .into_iter()
        .chain(extra.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        let samples = (0..20).map(|i| {
            Sample::new(
                1_760_000_000_000 + (i as i64) * 15_000,
                (s % 1_000) as f64 + (i as f64) * 3.0,
            )
        });
        builder
            .push_series(&metric, labels, samples)
            .expect("push series");
    }
    builder.finish().expect("finish batch")
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let _guard = rt.enter();
    let session = default_session();
    let mut suite = Suite::from_env("prometheus-vortex").with_alloc(&ALLOC);

    // 1. Write benchmarks on l0_1m (4 samples/series) and l1_2h (480 samples/series) for 500 series.
    for (win_name, n_samples) in [("l0_1m", 4usize), ("l1_2h", 480usize)] {
        let built = build_fixture(500, n_samples, 0);
        for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
            let name = format!("Write/window={win_name}/preset={}", preset.as_str());
            let rt_ref = &rt;
            let sess_ref = &session;
            let built_clone = built.clone();
            suite = suite.bench(name, move |b| {
                b.report_allocs();
                let mut last_bytes = 0u64;
                b.reset_timer();
                while b.keep_running() {
                    let (buf, meta) = rt_ref
                        .block_on(write_vortex_bytes(sess_ref, &built_clone, preset))
                        .expect("write");
                    last_bytes = meta.size_bytes;
                    black_box(buf);
                }
                b.set_bytes(last_bytes);
            });
        }
    }

    // 2. Write one 5-minute file of 60,000 series, which spans several row blocks.
    let window_5m: Rc<OnceCell<PromBatch>> = Rc::default();
    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let name = format!("Write/window=l0_5m/preset={}", preset.as_str());
        let rt_ref = &rt;
        let sess_ref = &session;
        let window_5m = Rc::clone(&window_5m);
        suite = suite.bench(name, move |b| {
            // Build the batch on first use, so filtered `-bench` runs skip it.
            let built = window_5m.get_or_init(build_window_5m);
            b.report_allocs();
            b.set_bytes(built.batch.get_array_memory_size() as u64);
            b.reset_timer();
            while b.keep_running() {
                black_box(
                    rt_ref
                        .block_on(write_vortex_bytes(sess_ref, built, preset))
                        .expect("write"),
                );
            }
        });
    }

    // 3. Disjoint L0->L1 merge across 4 shards with disjoint metric/rare-label subsets.
    {
        let mut shards = Vec::with_capacity(4);
        for shard_id in 0..4 {
            let built = build_fixture(125, 20, shard_id);
            let (bytes, _) = rt
                .block_on(write_vortex_bytes(
                    &session,
                    &built,
                    CompressionPreset::Compact,
                ))
                .expect("write shard");
            shards.push((bytes, built.batch.schema()));
        }
        let rt_ref = &rt;
        let sess_ref = &session;
        suite = suite.bench("MergeDisjointL0/shards=4/preset=compact", move |b| {
            b.report_allocs();
            let mut last_bytes = 0usize;
            b.reset_timer();
            while b.keep_running() {
                let (out, rows) = rt_ref
                    .block_on(merge_disjoint(
                        sess_ref,
                        &shards,
                        CompressionPreset::Compact,
                    ))
                    .expect("merge");
                last_bytes = out.len();
                black_box((out, rows));
            }
            b.set_bytes(last_bytes as u64);
        });
    }

    // 4. PromQL scan benchmarks over a 2h L1 file (broad, selective hot, selective rare).
    #[cfg(feature = "promql")]
    {
        use std::sync::Arc;

        use prometheus_vortex::{LocalVortexSource, VortexFileEntry};
        use promql_engine::{Engine, InstantResult, series};

        let built = build_fixture(500, 480, 0);
        let eval_ts = built.meta.max_ts;
        let (bytes, meta) = rt
            .block_on(write_vortex_bytes(
                &session,
                &built,
                CompressionPreset::Compact,
            ))
            .expect("write l1");
        let entry = VortexFileEntry::from_buffer(bytes, meta, built.batch.schema()).expect("entry");
        let source = Arc::new(LocalVortexSource::from_entries(
            default_session(),
            vec![entry],
        ));
        let engine = Arc::new(Engine::new());

        for (case, query, expected_series) in [
            ("broad", r#"rate(http_requests_total_0[5m])"#, 500usize),
            (
                "selective_hot",
                r#"rate(http_requests_total_0{namespace="ns-0"}[5m])"#,
                50,
            ),
            (
                "selective_rare",
                r#"rate(http_requests_total_0{handler="promql"}[5m])"#,
                13,
            ),
        ] {
            // Sanity-check result cardinality once outside the timed loop so empty regressions
            // cannot masquerade as speedups.
            let InstantResult::Vector(check) = rt
                .block_on(engine.instant_query_async(source.as_ref(), query, eval_ts))
                .expect("verify query")
            else {
                panic!("expected vector result for {case}");
            };
            assert_eq!(
                series::decode(&check).expect("decode").len(),
                expected_series,
                "unexpected series count for {case}"
            );

            let rt_ref = &rt;
            let src = Arc::clone(&source);
            let eng = Arc::clone(&engine);
            suite = suite.bench(format!("PromqlScan/case={case}/preset=compact"), move |b| {
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let res = rt_ref
                        .block_on(eng.instant_query_async(src.as_ref(), query, eval_ts))
                        .expect("query");
                    black_box(res);
                }
                b.set_bytes(src.entries()[0].meta().size_bytes);
            });
        }
    }

    suite.run();
}
