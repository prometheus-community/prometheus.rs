//! Multi-appender write-path contention benchmark (Issue #74 part 2).
//!
//! Measures throughput (samples/s) and per-batch append, commit, and total
//! latency across 1, 2, 4, and 8 concurrent appenders with and without
//! `HeadSeriesRef` hints, mixed series churn, and concurrent `Db::view()` reads.
//!
//! Usage: `cargo bench --bench write_contention [filter]`

use prometheus_tsdb::{Db, DbOptions, HeadSeriesRef, Matcher};
use std::{
    hint::black_box,
    path::PathBuf,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tsdb-rs-write-contention-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct LatencySummary {
    samples: usize,
    p50_us: u64,
    p95_us: u64,
    p99_us: u64,
    max_us: u64,
}

fn summarize(mut micros: Vec<u64>) -> LatencySummary {
    if micros.is_empty() {
        return LatencySummary {
            samples: 0,
            p50_us: 0,
            p95_us: 0,
            p99_us: 0,
            max_us: 0,
        };
    }
    micros.sort_unstable();
    let n = micros.len();
    let pct = |p: usize| micros[(n - 1) * p / 100];
    LatencySummary {
        samples: n,
        p50_us: pct(50),
        p95_us: pct(95),
        p99_us: pct(99),
        max_us: *micros.last().unwrap_or(&0),
    }
}

type SeriesLabels = [(String, String); 6];
type ThreadSeries = (Vec<SeriesLabels>, Vec<HeadSeriesRef>);

fn make_labels(thread_id: usize, series_idx: usize) -> SeriesLabels {
    [
        ("__name__".into(), "http_requests_total".into()),
        ("env".into(), "production".into()),
        (
            "instance".into(),
            format!("node-{thread_id:02}-{series_idx:05}"),
        ),
        ("job".into(), format!("api-server-{thread_id:02}")),
        (
            "method".into(),
            if series_idx.is_multiple_of(2) {
                "GET"
            } else {
                "POST"
            }
            .into(),
        ),
        (
            "status".into(),
            if series_idx.is_multiple_of(5) {
                "500"
            } else {
                "200"
            }
            .into(),
        ),
    ]
}

fn print_report(
    name: &str,
    elapsed: Duration,
    total_samples: usize,
    views: Option<usize>,
    append: &LatencySummary,
    commit: &LatencySummary,
    total: &LatencySummary,
) {
    let secs = elapsed.as_secs_f64();
    let samples_per_sec = (total_samples as f64) / secs;
    let commits_per_sec = (total.samples as f64) / secs;
    let views_str = match views {
        Some(v) => format!(" views={v}"),
        None => String::new(),
    };
    println!(
        "{name:<28} | {samples_per_sec:>10.0} samples/s ({commits_per_sec:>6.0} commits/s, batches={}{views_str}) | append_us p50={:>5} p95={:>5} p99={:>5} | commit_us p50={:>5} p95={:>5} p99={:>5} | total_us p50={:>5} p95={:>5} p99={:>5} max={:>6}",
        total.samples,
        append.p50_us,
        append.p95_us,
        append.p99_us,
        commit.p50_us,
        commit.p95_us,
        commit.p99_us,
        total.p50_us,
        total.p95_us,
        total.p99_us,
        total.max_us,
    );
}

struct ThreadMetrics {
    samples: usize,
    append_us: Vec<u64>,
    commit_us: Vec<u64>,
    total_us: Vec<u64>,
}

fn bench_steady(
    name: &str,
    threads: usize,
    batch_size: usize,
    use_ref_hints: bool,
    duration: Duration,
) {
    let dir = TempDir::new(name);
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let base_ts = 1_700_000_000_000i64;
    let mut thread_series: Vec<ThreadSeries> = Vec::with_capacity(threads);
    for t in 0..threads {
        let labels: Vec<_> = (0..batch_size).map(|i| make_labels(t, i)).collect();
        let mut refs = Vec::with_capacity(batch_size);
        let mut app = db.appender();
        for l in &labels {
            refs.push(app.append(None, l, base_ts, 1.0).expect("seed append"));
        }
        app.commit().expect("seed commit");
        thread_series.push((labels, refs));
    }

    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let shared_step = Arc::new(AtomicUsize::new(10));
    let mut handles = Vec::with_capacity(threads);

    for (t, (labels, refs)) in thread_series.into_iter().enumerate() {
        let db = db.clone();
        let barrier = Arc::clone(&start_barrier);
        let stop = Arc::clone(&stop);
        let shared_step = Arc::clone(&shared_step);
        handles.push(std::thread::spawn(move || {
            let mut append_us = Vec::with_capacity(1024);
            let mut commit_us = Vec::with_capacity(1024);
            let mut total_us = Vec::with_capacity(1024);
            let mut samples = 0usize;

            // Warmup batch before barrier.
            {
                let step = shared_step.fetch_add(1, Ordering::Relaxed) as i64;
                let ts = base_ts + step * 10;
                let mut app = db.appender();
                for (i, l) in labels.iter().enumerate() {
                    let hint = use_ref_hints.then_some(refs[i]);
                    black_box(app.append(hint, l, ts, step as f64).expect("warmup append"));
                }
                app.commit().expect("warmup commit");
            }

            barrier.wait();
            while !stop.load(Ordering::Relaxed) {
                let step = shared_step.fetch_add(1, Ordering::Relaxed) as i64;
                let ts = base_ts + step * 10;
                let t0 = Instant::now();
                let mut app = db.appender();
                for (i, l) in labels.iter().enumerate() {
                    let hint = use_ref_hints.then_some(refs[i]);
                    black_box(
                        app.append(hint, l, ts, (step + t as i64) as f64)
                            .expect("append"),
                    );
                }
                let tc = Instant::now();
                app.commit().expect("commit");
                let done = Instant::now();
                append_us.push(tc.duration_since(t0).as_micros() as u64);
                commit_us.push(done.duration_since(tc).as_micros() as u64);
                total_us.push(done.duration_since(t0).as_micros() as u64);
                samples += batch_size;
            }
            ThreadMetrics {
                samples,
                append_us,
                commit_us,
                total_us,
            }
        }));
    }

    start_barrier.wait();
    let t_start = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut total_samples = 0usize;
    let mut all_append = Vec::new();
    let mut all_commit = Vec::new();
    let mut all_total = Vec::new();
    for h in handles {
        let m = h.join().expect("worker join");
        total_samples += m.samples;
        all_append.extend(m.append_us);
        all_commit.extend(m.commit_us);
        all_total.extend(m.total_us);
    }
    let elapsed = t_start.elapsed();
    print_report(
        name,
        elapsed,
        total_samples,
        None,
        &summarize(all_append),
        &summarize(all_commit),
        &summarize(all_total),
    );
}

fn bench_churn_mixed(
    name: &str,
    threads: usize,
    existing_per_batch: usize,
    new_per_batch: usize,
    duration: Duration,
) {
    let dir = TempDir::new(name);
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let base_ts = 1_700_000_000_000i64;
    let mut thread_labels: Vec<Vec<[(String, String); 6]>> = Vec::with_capacity(threads);
    for t in 0..threads {
        let labels: Vec<_> = (0..existing_per_batch).map(|i| make_labels(t, i)).collect();
        let mut app = db.appender();
        for l in &labels {
            app.append(None, l, base_ts, 1.0).expect("seed append");
        }
        app.commit().expect("seed commit");
        thread_labels.push(labels);
    }

    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let shared_step = Arc::new(AtomicUsize::new(10));
    let mut handles = Vec::with_capacity(threads);

    for (t, labels) in thread_labels.into_iter().enumerate() {
        let db = db.clone();
        let barrier = Arc::clone(&start_barrier);
        let stop = Arc::clone(&stop);
        let shared_step = Arc::clone(&shared_step);
        handles.push(std::thread::spawn(move || {
            let mut append_us = Vec::with_capacity(512);
            let mut commit_us = Vec::with_capacity(512);
            let mut total_us = Vec::with_capacity(512);
            let mut samples = 0usize;
            let mut churn_id = 0usize;

            barrier.wait();
            while !stop.load(Ordering::Relaxed) {
                let step = shared_step.fetch_add(1, Ordering::Relaxed) as i64;
                let ts = base_ts + step * 10;
                let t0 = Instant::now();
                let mut app = db.appender();
                for l in &labels {
                    black_box(
                        app.append(None, l, ts, step as f64)
                            .expect("append existing"),
                    );
                }
                for _ in 0..new_per_batch {
                    let inst = format!("churn-{t:02}-{churn_id:07}");
                    churn_id += 1;
                    black_box(
                        app.append(
                            None,
                            &[
                                ("__name__", "http_requests_total"),
                                ("env", "production"),
                                ("instance", &inst),
                                ("job", "churn"),
                                ("method", "GET"),
                                ("status", "200"),
                            ],
                            ts,
                            step as f64,
                        )
                        .expect("append new"),
                    );
                }
                let tc = Instant::now();
                app.commit().expect("commit");
                let done = Instant::now();
                append_us.push(tc.duration_since(t0).as_micros() as u64);
                commit_us.push(done.duration_since(tc).as_micros() as u64);
                total_us.push(done.duration_since(t0).as_micros() as u64);
                samples += existing_per_batch + new_per_batch;
            }
            ThreadMetrics {
                samples,
                append_us,
                commit_us,
                total_us,
            }
        }));
    }

    start_barrier.wait();
    let t_start = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut total_samples = 0usize;
    let mut all_append = Vec::new();
    let mut all_commit = Vec::new();
    let mut all_total = Vec::new();
    for h in handles {
        let m = h.join().expect("worker join");
        total_samples += m.samples;
        all_append.extend(m.append_us);
        all_commit.extend(m.commit_us);
        all_total.extend(m.total_us);
    }
    let elapsed = t_start.elapsed();
    print_report(
        name,
        elapsed,
        total_samples,
        None,
        &summarize(all_append),
        &summarize(all_commit),
        &summarize(all_total),
    );
}

fn bench_with_view(
    name: &str,
    threads: usize,
    batch_size: usize,
    use_ref_hints: bool,
    duration: Duration,
) {
    let dir = TempDir::new(name);
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let base_ts = 1_700_000_000_000i64;
    let mut thread_series: Vec<ThreadSeries> = Vec::with_capacity(threads);
    for t in 0..threads {
        let labels: Vec<_> = (0..batch_size).map(|i| make_labels(t, i)).collect();
        let mut refs = Vec::with_capacity(batch_size);
        let mut app = db.appender();
        for l in &labels {
            refs.push(app.append(None, l, base_ts, 1.0).expect("seed append"));
        }
        app.commit().expect("seed commit");
        thread_series.push((labels, refs));
    }

    let start_barrier = Arc::new(Barrier::new(threads + 2));
    let stop = Arc::new(AtomicBool::new(false));
    let views_done = Arc::new(AtomicUsize::new(0));
    let shared_step = Arc::new(AtomicUsize::new(10));

    let reader = {
        let db = db.clone();
        let barrier = Arc::clone(&start_barrier);
        let stop = Arc::clone(&stop);
        let views_done = Arc::clone(&views_done);
        std::thread::spawn(move || {
            let matcher = [Matcher::equal("env", "production")];
            barrier.wait();
            while !stop.load(Ordering::Relaxed) {
                let view = db.view().expect("view");
                let q = view.querier(i64::MIN..i64::MAX).expect("querier");
                let mut count = 0usize;
                for series in q.select(&matcher).expect("select") {
                    let s = series.expect("series");
                    let mut samples = s.samples().expect("samples");
                    while let Some(kind) = samples.advance() {
                        black_box(kind.expect("sample"));
                        count += 1;
                    }
                }
                black_box(count);
                views_done.fetch_add(1, Ordering::Release);
            }
        })
    };

    let mut handles = Vec::with_capacity(threads);
    for (t, (labels, refs)) in thread_series.into_iter().enumerate() {
        let db = db.clone();
        let barrier = Arc::clone(&start_barrier);
        let stop = Arc::clone(&stop);
        let shared_step = Arc::clone(&shared_step);
        handles.push(std::thread::spawn(move || {
            let mut append_us = Vec::with_capacity(1024);
            let mut commit_us = Vec::with_capacity(1024);
            let mut total_us = Vec::with_capacity(1024);
            let mut samples = 0usize;

            barrier.wait();
            while !stop.load(Ordering::Relaxed) {
                let step = shared_step.fetch_add(1, Ordering::Relaxed) as i64;
                let ts = base_ts + step * 10;
                let t0 = Instant::now();
                let mut app = db.appender();
                for (i, l) in labels.iter().enumerate() {
                    let hint = use_ref_hints.then_some(refs[i]);
                    black_box(
                        app.append(hint, l, ts, (step + t as i64) as f64)
                            .expect("append"),
                    );
                }
                let tc = Instant::now();
                app.commit().expect("commit");
                let done = Instant::now();
                append_us.push(tc.duration_since(t0).as_micros() as u64);
                commit_us.push(done.duration_since(tc).as_micros() as u64);
                total_us.push(done.duration_since(t0).as_micros() as u64);
                samples += batch_size;
            }
            ThreadMetrics {
                samples,
                append_us,
                commit_us,
                total_us,
            }
        }));
    }

    start_barrier.wait();
    let t_start = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut total_samples = 0usize;
    let mut all_append = Vec::new();
    let mut all_commit = Vec::new();
    let mut all_total = Vec::new();
    for h in handles {
        let m = h.join().expect("worker join");
        total_samples += m.samples;
        all_append.extend(m.append_us);
        all_commit.extend(m.commit_us);
        all_total.extend(m.total_us);
    }
    reader.join().expect("reader join");
    let elapsed = t_start.elapsed();
    print_report(
        name,
        elapsed,
        total_samples,
        Some(views_done.load(Ordering::Acquire)),
        &summarize(all_append),
        &summarize(all_commit),
        &summarize(all_total),
    );
}

fn main() {
    let filter = std::env::args().nth(1);
    let matches = |name: &str| filter.as_deref().is_none_or(|f| name.contains(f));
    let dur = Duration::from_millis(1200);

    for threads in [1, 2, 4, 8] {
        let name = format!("ref_hints_{threads}t_1000");
        if matches(&name) {
            bench_steady(&name, threads, 1_000, true, dur);
        }
    }
    for threads in [1, 2, 4, 8] {
        let name = format!("label_lookup_{threads}t_1000");
        if matches(&name) {
            bench_steady(&name, threads, 1_000, false, dur);
        }
    }
    if matches("churn_mixed_4t_500_50") {
        bench_churn_mixed("churn_mixed_4t_500_50", 4, 500, 50, dur);
    }
    if matches("view_ref_hints_4t_500") {
        bench_with_view("view_ref_hints_4t_500", 4, 500, true, dur);
    }
    if matches("view_label_lookup_4t_500") {
        bench_with_view("view_label_lookup_4t_500", 4, 500, false, dur);
    }
}
