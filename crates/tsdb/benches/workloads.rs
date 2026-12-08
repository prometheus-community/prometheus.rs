//! Full-directory replay and query workloads over a Go-generated data directory.
//!
//! `TSDB_WORKLOAD` names an output directory of `tools/generate-workload-fixtures.go`.
//! Without it, the small checked-in ST directory provides a smoke run with no oracle.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    env, fs,
    hint::black_box,
    io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    time::Instant,
};

use benchfmt::{Bencher, CountingAlloc, Suite};
use prometheus_tsdb::{Matcher, ReplayOptions, Result, SelectHints, Tsdb};
use serde::Deserialize;

/// Counts allocations for benchfmt and tracks live and peak heap bytes.
struct PeakAlloc {
    counting: CountingAlloc,
    live: AtomicUsize,
    peak: AtomicUsize,
}

impl PeakAlloc {
    fn grow(&self, bytes: usize) {
        let live = self.live.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(live, Ordering::Relaxed);
    }

    /// Restart peak tracking and return the current live heap bytes.
    fn reset_peak(&self) -> usize {
        let live = self.live.load(Ordering::Relaxed);
        self.peak.store(live, Ordering::Relaxed);
        live
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }
}

// SAFETY: Every call delegates to the counting allocator with unchanged
// arguments; only atomic counters are updated around successful calls.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for PeakAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Upheld by the caller.
        let ptr = unsafe { self.counting.alloc(layout) };
        if !ptr.is_null() {
            self.grow(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Upheld by the caller.
        let ptr = unsafe { self.counting.alloc_zeroed(layout) };
        if !ptr.is_null() {
            self.grow(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Upheld by the caller.
        unsafe { self.counting.dealloc(ptr, layout) };
        self.live.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Upheld by the caller.
        let new_ptr = unsafe { self.counting.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            self.live.fetch_sub(layout.size(), Ordering::Relaxed);
            self.grow(new_size);
        }
        new_ptr
    }
}

#[global_allocator]
static ALLOC: PeakAlloc = PeakAlloc {
    counting: CountingAlloc::with_allocator(System),
    live: AtomicUsize::new(0),
    peak: AtomicUsize::new(0),
};

#[derive(Deserialize)]
struct Workload {
    params: serde_json::Value,
    queries: Vec<Query>,
}

#[derive(Deserialize)]
struct Query {
    name: String,
    range: String,
    start: i64,
    end: i64,
    matchers: Vec<MatcherSpec>,
    go_series: u64,
    go_samples: u64,
}

#[derive(Deserialize)]
struct MatcherSpec {
    #[serde(rename = "type")]
    kind: String,
    name: String,
    value: String,
}

fn matchers(specs: &[MatcherSpec]) -> Result<Vec<Matcher>> {
    specs
        .iter()
        .map(|m| match m.kind.as_str() {
            "=" => Ok(Matcher::equal(&m.name, &m.value)),
            "!=" => Ok(Matcher::not_equal(&m.name, &m.value)),
            "=~" => Matcher::regex(&m.name, &m.value),
            "!~" => Matcher::not_regex(&m.name, &m.value),
            other => panic!("unknown matcher type {other}"),
        })
        .collect()
}

/// Per-operation latencies and peak heap growth, recorded without timed allocation.
struct Recorder {
    latencies: Vec<u64>,
    peak: usize,
}

impl Recorder {
    fn new() -> Self {
        Self {
            latencies: Vec::with_capacity(1 << 16),
            peak: 0,
        }
    }

    fn measure<T>(&mut self, operation: impl FnOnce() -> T) -> T {
        let live = ALLOC.reset_peak();
        let start = Instant::now();
        let output = operation();
        let elapsed = start.elapsed().as_nanos() as u64;
        self.peak = self.peak.max(ALLOC.peak().saturating_sub(live));
        if self.latencies.len() < self.latencies.capacity() {
            self.latencies.push(elapsed);
        }
        output
    }

    fn report(mut self, b: &mut Bencher<'_>) {
        self.latencies.sort_unstable();
        let quantile = |q: f64| {
            let index = ((self.latencies.len() as f64 - 1.0) * q).round() as usize;
            self.latencies[index] as f64
        };
        if !self.latencies.is_empty() {
            b.report_metric(quantile(0.5), "p50-ns/op");
            b.report_metric(quantile(0.9), "p90-ns/op");
            b.report_metric(quantile(0.99), "p99-ns/op");
            b.report_metric(quantile(1.0), "max-ns/op");
        }
        b.report_metric(self.peak as f64, "peak-B/op");
    }
}

/// A private data-directory view whose files are hard links to the immutable input.
struct LinkedDirectory {
    path: PathBuf,
}

impl LinkedDirectory {
    fn new(source: &Path) -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = env::temp_dir().join(format!(
            "tsdb-rs-workload-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let directory = Self { path };
        link_directory(source, &directory.path, true)?;
        Ok(directory)
    }
}

impl Drop for LinkedDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn link_directory(source: &Path, destination: &Path, root: bool) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        if root && entry.file_name() == "lock" {
            continue;
        }
        let target = destination.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            fs::create_dir(&target)?;
            link_directory(&entry.path(), &target, false)?;
        } else if kind.is_file() {
            if fs::hard_link(entry.path(), &target).is_err() {
                fs::copy(entry.path(), &target)?;
            }
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported entry {}", entry.path().display()),
            ));
        }
    }
    Ok(())
}

// tools/bench-workload-go.go opens with Go's DefaultOptions: XOR float chunks
// and histogram chunks without start timestamps, which `read_only` matches.
// The Rust default re-encodes the head as XOR2, which Go does not read here.
fn go_default_options() -> ReplayOptions {
    ReplayOptions::read_only()
}

#[cfg(feature = "mmap")]
#[allow(unsafe_code)]
fn open_mmap(path: &Path) -> Result<Tsdb> {
    // SAFETY: Generated workload inputs are immutable for the whole run.
    unsafe { Tsdb::open_mmap_with_options(path, go_default_options()) }
}

fn open(backend: &str, path: &Path) -> Result<Tsdb> {
    match backend {
        #[cfg(feature = "mmap")]
        "mmap" => open_mmap(path),
        _ => Tsdb::open_with_options(path, go_default_options()),
    }
}

#[derive(Clone, Copy, Default)]
struct Output {
    series: u64,
    samples: u64,
}

fn run_query(db: &Tsdb, query: &Query, matchers: &[Matcher], mode: &str) -> Result<Output> {
    let querier = db.querier(query.start..query.end)?;
    let hints = SelectHints {
        series_only: mode == "series",
        ..Default::default()
    };
    let mut output = Output::default();
    for series in querier.select_with_hints(matchers, hints)? {
        let series = black_box(series?);
        output.series += 1;
        if mode == "samples" {
            // Like Go's benchmark, which calls Iterator.Next without reading
            // values, advance the cursor without building histograms.
            let mut samples = series.samples()?;
            while let Some(kind) = samples.advance() {
                black_box(kind?);
                output.samples += 1;
            }
        }
    }
    Ok(output)
}

/// Traverse lazy block postings only, as a lower bound for matcher selection.
fn run_postings(db: &Tsdb, matchers: &[Matcher]) -> Result<u64> {
    let mut count = 0;
    for block in db.store().blocks() {
        for reference in block.index().postings_for_matchers(matchers)? {
            black_box(reference?);
            count += 1;
        }
    }
    Ok(count)
}

fn main() -> Result<()> {
    let (data, workload) = match env::var_os("TSDB_WORKLOAD") {
        Some(root) => {
            let root = PathBuf::from(root);
            let workload: Workload = serde_json::from_slice(&fs::read(root.join("workload.json"))?)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            (root.join("data"), Some(workload))
        }
        None => (
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tsdb/st"),
            None,
        ),
    };
    let queries = match &workload {
        Some(workload) => &workload.queries[..],
        None => &[],
    };
    let backends: &[&str] = if cfg!(feature = "mmap") {
        &["buffered", "mmap"]
    } else {
        &["buffered"]
    };
    let opening = LinkedDirectory::new(&data)?;
    let mut views = Vec::new();
    for backend in backends {
        let directory = LinkedDirectory::new(&data)?;
        let db = open(backend, &directory.path)?;
        views.push((*backend, db, directory));
    }
    let mut suite = Suite::from_env("prometheus-tsdb/workloads")
        .with_alloc(&ALLOC.counting)
        .with_tag("cache", "warm");
    if let Some(workload) = &workload {
        for (key, value) in workload.params.as_object().into_iter().flatten() {
            suite = suite.with_tag(format!("workload-{key}"), value.to_string());
        }
    }
    let opening = &opening.path;
    for &backend in backends {
        suite = suite.bench(format!("Open/backend={backend}"), move |b| {
            b.report_allocs();
            let mut recorder = Recorder::new();
            let mut samples = 0;
            let mut series = 0;
            while b.keep_running() {
                // Each operation opens, replays and drops one database view.
                let stats = recorder.measure(|| {
                    let db = black_box(open(backend, opening).expect("open failed"));
                    let stats = db.replay_stats();
                    (stats.series as u64, stats.samples as u64)
                });
                series += stats.0;
                samples += stats.1;
            }
            let iterations = b.iterations() as f64;
            b.report_metric(series as f64 / iterations, "head-series/op");
            b.report_metric(samples as f64 / iterations, "head-samples/op");
            recorder.report(b);
        });
    }
    for (backend, db, _) in &views {
        for query in queries {
            let matchers = matchers(&query.matchers)?;
            let postings_matchers = matchers.clone();
            // Postings ignore time ranges, so one range per query shape suffices.
            if query.range == "full" {
                suite = suite.bench(
                    format!(
                        "Postings/query={}/range={}/backend={backend}",
                        query.name, query.range
                    ),
                    move |b| {
                        b.report_allocs();
                        let mut recorder = Recorder::new();
                        let mut refs = 0;
                        while b.keep_running() {
                            refs += recorder.measure(|| {
                                run_postings(db, &postings_matchers).expect("postings failed")
                            });
                        }
                        b.report_metric(refs as f64 / b.iterations() as f64, "block-refs/op");
                        recorder.report(b);
                    },
                );
            }
            for mode in ["series", "samples"] {
                let matchers = matchers.clone();
                suite = suite.bench(
                    format!(
                        "Query/query={}/range={}/mode={mode}/backend={backend}",
                        query.name, query.range
                    ),
                    move |b| {
                        b.report_allocs();
                        let mut recorder = Recorder::new();
                        let mut total = Output::default();
                        while b.keep_running() {
                            let output = recorder.measure(|| {
                                run_query(db, query, &matchers, mode).expect("query failed")
                            });
                            assert_eq!(output.series, query.go_series, "{} series", query.name);
                            if mode == "samples" {
                                assert_eq!(
                                    output.samples, query.go_samples,
                                    "{} samples",
                                    query.name
                                );
                            }
                            total.series += output.series;
                            total.samples += output.samples;
                        }
                        let iterations = b.iterations() as f64;
                        b.report_metric(total.series as f64 / iterations, "series/op");
                        if mode == "samples" {
                            b.report_metric(total.samples as f64 / iterations, "samples/op");
                        }
                        recorder.report(b);
                    },
                );
            }
        }
        suite = suite.bench(format!("LabelNames/backend={backend}"), move |b| {
            b.report_allocs();
            let mut recorder = Recorder::new();
            let mut names = 0;
            while b.keep_running() {
                names += recorder.measure(|| {
                    let querier = db.querier(i64::MIN..i64::MAX).expect("querier failed");
                    black_box(querier.label_names(&[]).expect("label names failed")).len() as u64
                });
            }
            b.report_metric(names as f64 / b.iterations() as f64, "names/op");
            recorder.report(b);
        });
        suite = suite.bench(
            format!("LabelValues/name=instance/backend={backend}"),
            move |b| {
                b.report_allocs();
                let mut recorder = Recorder::new();
                let mut values = 0;
                while b.keep_running() {
                    values += recorder.measure(|| {
                        let querier = db.querier(i64::MIN..i64::MAX).expect("querier failed");
                        black_box(
                            querier
                                .label_values("instance", &[])
                                .expect("label values failed"),
                        )
                        .len() as u64
                    });
                }
                b.report_metric(values as f64 / b.iterations() as f64, "values/op");
                recorder.report(b);
            },
        );
    }
    suite.run();
    drop(suite);
    Ok(())
}
