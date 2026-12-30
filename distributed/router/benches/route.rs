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

//! Benchmarks for `Router::route_batch` sharding, forwarding orchestration, and metrics overhead.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-router --bench route -- -- \
//!   -bench '^RouteBatch' -benchtime 500ms -count 6 -benchmem | tee route.txt
//! ```

use std::future::Future;
use std::hint::black_box;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

use arrow_array::RecordBatch;
use benchfmt::{AllocSnapshot, AllocTracker, CountingAlloc, Suite};
use prometheus_router::{
    ForwardError, Peer, RendezvousRouter, Router, ShardByLabels, ShardForwarder, StaticDiscovery,
};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();
static TOTAL_ALLOC: TotalAlloc = TotalAlloc {
    allocs: AtomicU64::new(0),
    bytes: AtomicU64::new(0),
};

/// Allocations of the benchmark thread and of the threads it has joined.
///
/// `ProcessAlloc` counts them too, but its shared counters are updated on each allocation. With
/// about 1200 allocations per batch, `RouteBatchParallel` would mostly measure that contention.
struct TotalAlloc {
    allocs: AtomicU64,
    bytes: AtomicU64,
}

impl TotalAlloc {
    /// Adds the allocations of the calling thread. Threads call it once, before they end.
    fn add_thread(&self) {
        let AllocSnapshot { allocs, bytes } = ALLOC.snapshot();
        self.allocs.fetch_add(allocs, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

impl AllocTracker for TotalAlloc {
    fn snapshot(&self) -> AllocSnapshot {
        let own = ALLOC.snapshot();
        AllocSnapshot {
            allocs: own.allocs + self.allocs.load(Ordering::Relaxed),
            bytes: own.bytes + self.bytes.load(Ordering::Relaxed),
        }
    }
}

const PEERS: usize = 8;
const PARALLEL_BATCHES: usize = 64;
const TENANT_ID: &str = "tenant-bench";
const METRICS: [&str; 4] = [
    "http_requests_total",
    "http_request_duration_seconds_sum",
    "process_cpu_seconds_total",
    "go_memstats_alloc_bytes",
];
const JOBS: [&str; 3] = ["api", "checkout", "billing"];

struct NoopForwarder;

impl ShardForwarder for NoopForwarder {
    fn forward<'a>(
        &'a self,
        _peer: &'a Peer,
        _tenant_id: &'a str,
        batch: RecordBatch,
    ) -> Pin<Box<dyn Future<Output = Result<u64, ForwardError>> + Send + 'a>> {
        let rows = batch.num_rows() as u64;
        Box::pin(async move { Ok(rows) })
    }
}

fn build_batch(num_series: usize, samples_per_series: usize) -> RecordBatch {
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    let samples: Vec<Sample> = (0..samples_per_series)
        .map(|s| Sample::new(1_700_000_000_000 + (s as i64) * 15_000, (s as f64) * 1.25))
        .collect();
    for i in 0..num_series {
        let pod = format!("api-server-7d9f8b6c5-{i:05x}");
        builder
            .push_series(
                METRICS[i % METRICS.len()],
                [
                    ("cluster", "prod-eu-west-1"),
                    ("job", JOBS[i % JOBS.len()]),
                    ("pod", pod.as_str()),
                ],
                samples.iter().copied(),
            )
            .expect("push series");
    }
    builder.finish().expect("finish batch").batch
}

fn make_router() -> Arc<Router> {
    let peers = (0..PEERS)
        .map(|i| Peer::new(format!("ingester-{i}"), format!("http://10.0.0.{i}:9095")))
        .collect();
    Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(peers)),
        Arc::new(RendezvousRouter),
        Arc::new(NoopForwarder),
        ShardByLabels::default(),
    ))
}

fn main() {
    let mut suite = Suite::from_env("prometheus-router").with_alloc(&TOTAL_ALLOC);

    for (num_series, samples_per_series) in [(16usize, 1usize), (100, 1), (1_000, 10)] {
        let batch = build_batch(num_series, samples_per_series);
        let batch_bytes = batch.get_array_memory_size() as u64;
        let router = make_router();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("build current-thread runtime");

        suite = suite.bench(
            format!("RouteBatch/peers={PEERS}/series={num_series}/samples={samples_per_series}"),
            move |b| {
                let warm = rt
                    .block_on(router.route_batch(TENANT_ID, black_box(&batch)))
                    .expect("route warm");
                assert_eq!(warm.written_samples, num_series as u64);
                b.set_bytes(batch_bytes);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = rt
                        .block_on(router.route_batch(TENANT_ID, black_box(&batch)))
                        .expect("route");
                    black_box(out);
                }
            },
        );
    }

    // Identical total work (`PARALLEL_BATCHES` per op) split over OS threads, so that the time falls
    // with the number of threads unless they wait for each other. A multi-thread Tokio runtime does
    // not do that here: `route_batch` never yields with `NoopForwarder`, and a task woken by another
    // one stays in the LIFO slot of that worker, where no idle worker can steal it.
    //
    // Each thread has its own copy of the batch, so that the router and its metrics are the only
    // state they share.
    for threads in [1usize, 2, 4] {
        let batches: Vec<_> = (0..threads).map(|_| build_batch(16, 1)).collect();
        let total_bytes = (batches[0].get_array_memory_size() * PARALLEL_BATCHES) as u64;
        let router = make_router();
        let runtimes: Vec<_> = (0..threads)
            .map(|_| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("build current-thread runtime")
            })
            .collect();

        suite = suite.bench(
            format!(
                "RouteBatchParallel/peers={PEERS}/series=16/batches={PARALLEL_BATCHES}/threads={threads}"
            ),
            move |b| {
                let warm = runtimes[0]
                    .block_on(router.route_batch(TENANT_ID, black_box(&batches[0])))
                    .expect("route warm");
                assert_eq!(warm.written_samples, 16);
                b.set_bytes(total_bytes);
                b.report_allocs();
                b.reset_timer();
                let per_thread = PARALLEL_BATCHES / threads;
                while b.keep_running() {
                    let start = Barrier::new(threads);
                    std::thread::scope(|scope| {
                        for (rt, batch) in runtimes.iter().zip(&batches) {
                            let (router, start) = (&router, &start);
                            scope.spawn(move || {
                                start.wait();
                                for _ in 0..per_thread {
                                    let out = rt
                                        .block_on(router.route_batch(TENANT_ID, black_box(batch)))
                                        .expect("route");
                                    black_box(out);
                                }
                                TOTAL_ALLOC.add_thread();
                            });
                        }
                    });
                }
            },
        );
    }

    suite.run();
}
