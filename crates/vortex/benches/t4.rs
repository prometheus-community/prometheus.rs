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

//! Exploratory benchmarks for reading `.vortex` files from a simulated object store through the
//! `t4` block cache.
//!
//! The fixture is a compact-preset L1 file (2h of 15s samples, noisy values) of several MiB, so
//! it is larger than Vortex's ~64 KiB open read and larger than one `t4` 1 MiB block. Every
//! remote case reads the same object from [`SimRemote`], which charges a fixed latency per GET
//! plus transfer time at a fixed per-GET bandwidth:
//!
//! - `source=file`: `open_path` over a local copy in the OS page cache, the "downloaded the whole
//!   block" ceiling.
//! - `source=remote`: straight to the store, no cache.
//! - `source=remote_segcache`: straight to the store behind an unbounded in-process Vortex
//!   `SegmentCache`, the cache Vortex already offers.
//! - `source=t4_mem`: `T4ReadAt` over a warm `t4` memory tier.
//! - `source=t4_disk`: `T4ReadAt` over a warm `t4` disk tier, with a 1 MiB memory tier smaller
//!   than the file. On Linux with `t4/io-uring` this is `io_uring` + `O_DIRECT`; elsewhere it is
//!   `t4`'s blocking pool (`F_NOCACHE` on macOS).
//! - `source=t4_cold`: a new `t4` cache per iteration, so every block misses (`ReadAll` only).
//!
//! `PromqlScan` keeps the opened file across queries, as `LocalVortexSource` does, so each query
//! pays only segment reads. `ReadAll` reopens the file every iteration. `conc` runs that many
//! queries at once. Each case logs `gets/op` and `fetched_B/op` against the store to stderr.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-vortex --features t4 --bench t4 -- -- -benchtime 300ms -count 6 | tee t4.txt
//! ```

use std::collections::HashMap;
use std::future::Future;
use std::hint::black_box;
use std::ops::Range;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use benchfmt::{ProcessAlloc, Suite};
use bytes::Bytes;
use prometheus_schema::{BuiltBatch, ChunkBatchBuilder, STALE_NAN, Sample, SchemaConfig};
use prometheus_vortex::{
    CompressionPreset, LocalVortexSource, RemoteCache, RemoteStorage, T4ReadAt, VortexFileEntry,
    default_session, open_vortex_file, read_all_batches, write_vortex_file,
};
use promql_engine::{Engine, InstantResult, series};
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::VortexResult;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::layout::segments::{SegmentCache, SegmentId};
use vortex::session::VortexSession;

// Multi-threaded Tokio spawns Vortex and DataFusion work across worker threads.
#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

const OBJECT: &str = "l1.vortex";
const NUM_SERIES: usize = 2_000;
const SAMPLES_PER_SERIES: usize = 480;
/// Time to first byte per GET.
const REMOTE_LATENCY: Duration = Duration::from_millis(5);
/// Per-GET transfer rate, in bytes per second (about one S3 stream).
const REMOTE_BYTES_PER_SEC: u64 = 100 << 20;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Deterministic noisy values so Pco cannot collapse the file to a few KiB.
fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn build_fixture() -> BuiltBatch {
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    let mut rng = 42u64;
    for s in 0..NUM_SERIES {
        let cluster = format!("cluster-{}", s % 4);
        let ns = format!("ns-{}", s % 10);
        let job = format!("job-{}", s % 8);
        let instance = format!("10.0.{}.{}:8080", (s / 256) % 256, s % 256);
        let pod = format!("pod-{s}");
        let mut samples = Vec::with_capacity(SAMPLES_PER_SERIES);
        for i in 0..SAMPLES_PER_SERIES {
            let jitter = (splitmix(&mut rng) % 500) as i64;
            let ts = 1_760_000_000_000 + (i as i64) * 15_000 + jitter;
            let val = if i + 1 == SAMPLES_PER_SERIES && s % 20 == 0 {
                STALE_NAN
            } else {
                (splitmix(&mut rng) >> 11) as f64 / (1u64 << 53) as f64 * 1e6
            };
            samples.push(Sample::new(ts, val));
        }
        builder
            .push_series(
                "http_requests_total",
                [
                    ("cluster", cluster.as_str()),
                    ("namespace", ns.as_str()),
                    ("job", job.as_str()),
                    ("instance", instance.as_str()),
                    ("pod", pod.as_str()),
                ],
                samples,
            )
            .expect("push series");
    }
    builder.finish().expect("finish batch")
}

/// Simulated object store over an in-memory object, counting GETs and bytes served.
struct SimRemote {
    object: Bytes,
    gets: AtomicU64,
    bytes: AtomicU64,
}

impl SimRemote {
    async fn get_range(&self, range: Range<u64>) -> std::io::Result<Bytes> {
        let len = self.object.len() as u64;
        if range.start > range.end || range.end > len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("range {range:?} outside object of {len} bytes"),
            ));
        }
        let n = range.end - range.start;
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(n, Ordering::Relaxed);
        let transfer = Duration::from_secs_f64(n as f64 / REMOTE_BYTES_PER_SEC as f64);
        tokio::time::sleep(REMOTE_LATENCY + transfer).await;
        Ok(self.object.slice(range.start as usize..range.end as usize))
    }

    fn take_counters(&self) -> (u64, u64) {
        (
            self.gets.swap(0, Ordering::Relaxed),
            self.bytes.swap(0, Ordering::Relaxed),
        )
    }
}

#[async_trait::async_trait]
impl RemoteStorage for SimRemote {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> t4::RemoteResult<t4::RemoteByteStream> {
        let bytes = self.get_range(range).await?;
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(bytes) },
        )))
    }
}

/// [`VortexReadAt`] straight over [`SimRemote`] with Vortex's object-storage coalescing.
struct SimRemoteReadAt(Arc<SimRemote>);

impl VortexReadAt for SimRemoteReadAt {
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        Some(CoalesceConfig::object_storage())
    }

    fn concurrency(&self) -> usize {
        32
    }

    fn size(&self) -> BoxFuture<VortexResult<u64>> {
        let len = self.0.object.len() as u64;
        Box::pin(std::future::ready(Ok(len)))
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<VortexResult<BufferHandle>> {
        let remote = Arc::clone(&self.0);
        Box::pin(async move {
            let bytes = remote.get_range(offset..offset + length as u64).await?;
            Ok(BufferHandle::new_host(
                ByteBuffer::from(bytes).aligned(alignment),
            ))
        })
    }
}

/// Unbounded in-process Vortex segment cache for one file.
#[derive(Default)]
struct MapSegmentCache(Mutex<HashMap<SegmentId, ByteBuffer>>);

#[async_trait::async_trait]
impl SegmentCache for MapSegmentCache {
    async fn get(&self, id: SegmentId) -> VortexResult<Option<ByteBuffer>> {
        Ok(self.0.lock().expect("segment cache").get(&id).cloned())
    }

    async fn put(&self, id: SegmentId, buffer: ByteBuffer) -> VortexResult<()> {
        self.0.lock().expect("segment cache").insert(id, buffer);
        Ok(())
    }
}

fn t4_reader(remote: &Arc<SimRemote>, memory: u64, disk: Option<PathBuf>) -> Arc<dyn VortexReadAt> {
    let mut builder = RemoteCache::builder(Arc::clone(remote) as Arc<dyn RemoteStorage>)
        .with_memory_capacity(memory);
    if let Some(path) = disk {
        builder = builder.with_disk_file(path, 256 << 20);
    }
    let cache = builder.build().expect("build t4");
    Arc::new(T4ReadAt::new(cache.open(
        OBJECT,
        None,
        remote.object.len() as u64,
    )))
}

/// How a case reaches the file.
#[derive(Clone)]
enum Source {
    Path(PathBuf),
    ReadAt(Arc<dyn VortexReadAt>, Option<Arc<dyn SegmentCache>>),
    /// A new `t4` memory cache per open.
    T4Cold(Arc<SimRemote>),
}

impl Source {
    async fn open(&self, session: &VortexSession) -> VortexFile {
        match self {
            Self::Path(p) => open_vortex_file(session, p).await.expect("open file"),
            Self::ReadAt(r, cache) => {
                let mut opts = session.open_options().include_metadata();
                if let Some(c) = cache {
                    opts = opts.with_segment_cache(Arc::clone(c));
                }
                opts.open(Arc::clone(r)).await.expect("open read_at")
            }
            Self::T4Cold(remote) => session
                .open_options()
                .include_metadata()
                .open(t4_reader(remote, 64 << 20, None))
                .await
                .expect("open cold t4"),
        }
    }

    fn entry(&self, built: &BuiltBatch, size: u64) -> Option<VortexFileEntry> {
        let mut meta = built.meta.clone();
        meta.size_bytes = size;
        let schema = built.batch.schema();
        let entry = match self {
            Self::Path(p) => VortexFileEntry::from_path(p.clone(), meta, schema),
            Self::ReadAt(r, cache) => {
                let e = VortexFileEntry::from_read_at(Arc::clone(r), meta, schema);
                match cache {
                    Some(c) => e.map(|e| e.with_segment_cache(Arc::clone(c))),
                    None => e,
                }
            }
            Self::T4Cold(_) => return None,
        };
        Some(entry.expect("entry"))
    }
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let _guard = rt.enter();
    let session = default_session();
    let mut suite = Suite::from_env("prometheus-vortex").with_alloc(&ALLOC);

    let dir =
        std::env::temp_dir().join(format!("prometheus_vortex_t4_bench_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("bench dir");
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(dir.clone());

    let built = build_fixture();
    let eval_ts = built.meta.max_ts;
    let schema = built.batch.schema();
    let path = dir.join(OBJECT);
    rt.block_on(write_vortex_file(
        &session,
        &path,
        &built,
        CompressionPreset::Compact,
    ))
    .expect("write file");
    let object = Bytes::from(std::fs::read(&path).expect("read back"));
    let size = object.len() as u64;
    eprintln!("fixture: {NUM_SERIES} series x {SAMPLES_PER_SERIES} samples, {size} bytes");
    assert!(
        size > 2 << 20,
        "fixture is {size} bytes; it must exceed Vortex's open read and several t4 blocks"
    );

    let remote = Arc::new(SimRemote {
        object,
        gets: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    let remote_reader: Arc<dyn VortexReadAt> = Arc::new(SimRemoteReadAt(Arc::clone(&remote)));
    let cases: Vec<(&str, Source)> = vec![
        ("file", Source::Path(path.clone())),
        ("remote", Source::ReadAt(Arc::clone(&remote_reader), None)),
        (
            "remote_segcache",
            Source::ReadAt(
                Arc::clone(&remote_reader),
                Some(Arc::new(MapSegmentCache::default())),
            ),
        ),
        (
            "t4_mem",
            Source::ReadAt(t4_reader(&remote, 256 << 20, None), None),
        ),
        (
            "t4_disk",
            Source::ReadAt(
                t4_reader(&remote, 1 << 20, Some(dir.join("t4.cache"))),
                None,
            ),
        ),
        ("t4_cold", Source::T4Cold(Arc::clone(&remote))),
    ];

    for (name, source) in cases {
        let dims = format!("source={name}");

        // Warm caches and check the read once, then log one steady-state op's store traffic.
        let read_all = |source: &Source| {
            rt.block_on(async {
                let file = source.open(&session).await;
                read_all_batches(&file, schema.as_ref())
                    .await
                    .expect("read")
                    .iter()
                    .map(|b| b.num_rows())
                    .sum::<usize>()
            })
        };
        assert_eq!(read_all(&source), built.batch.num_rows(), "rows for {dims}");
        remote.take_counters();
        read_all(&source);
        log_counters(&format!("ReadAll/{dims}"), &remote);

        {
            let rt_ref = &rt;
            let sess = &session;
            let schema = Arc::clone(&schema);
            let source = source.clone();
            suite = suite.bench(format!("ReadAll/{dims}"), move |b| {
                b.report_allocs();
                b.set_bytes(size);
                b.reset_timer();
                while b.keep_running() {
                    let batches = rt_ref.block_on(async {
                        let file = source.open(sess).await;
                        read_all_batches(&file, schema.as_ref()).await
                    });
                    black_box(batches.expect("read"));
                }
            });
        }

        let Some(entry) = source.entry(&built, size) else {
            continue;
        };
        let src = Arc::new(LocalVortexSource::from_entries(
            default_session(),
            vec![entry],
        ));
        let engine = Arc::new(Engine::new());
        let query = "rate(http_requests_total[5m])";
        let InstantResult::Vector(check) = rt
            .block_on(engine.instant_query_async(src.as_ref(), query, eval_ts))
            .expect("verify query")
        else {
            panic!("expected vector for {dims}");
        };
        assert_eq!(series::decode(&check).expect("decode").len(), NUM_SERIES);
        remote.take_counters();
        rt.block_on(engine.instant_query_async(src.as_ref(), query, eval_ts))
            .expect("probe query");
        log_counters(&format!("PromqlScan/{dims}"), &remote);

        for conc in [1usize, 8] {
            let rt_ref = &rt;
            let src = Arc::clone(&src);
            let eng = Arc::clone(&engine);
            suite = suite.bench(
                format!("PromqlScan/case=broad/conc={conc}/{dims}"),
                move |b| {
                    b.report_allocs();
                    b.set_bytes(size * conc as u64);
                    b.reset_timer();
                    while b.keep_running() {
                        let res =
                            rt_ref
                                .block_on(futures_util::future::join_all((0..conc).map(|_| {
                                    eng.instant_query_async(src.as_ref(), query, eval_ts)
                                })));
                        for r in res {
                            black_box(r.expect("query"));
                        }
                    }
                },
            );
        }
    }

    suite.run();
}

/// Prints store GETs and bytes for one untimed steady-state operation to stderr, since
/// `benchfmt` v0.1.0 has no custom per-op metrics.
fn log_counters(name: &str, remote: &SimRemote) {
    let (gets, bytes) = remote.take_counters();
    eprintln!("# {name}: gets/op={gets} fetched_B/op={bytes}");
}
