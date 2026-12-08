//! Concurrent write latency probe while another thread repeatedly creates
//! views and reads every series or exemplar (Issue #20).
//!
//! Usage: `cargo bench --bench view_contention`

use prometheus_tsdb::{Db, DbOptions, Exemplar, HeadSeriesRef, Histogram, Matcher, Span};
use std::{
    hint::black_box,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tsdb-rs-view-contention-{name}-{}",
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
    micros.sort_unstable();
    let n = micros.len();
    let pct = |p: usize| micros[(n.saturating_sub(1)) * p / 100];
    LatencySummary {
        samples: n,
        p50_us: pct(50),
        p95_us: pct(95),
        p99_us: pct(99),
        max_us: *micros.last().unwrap_or(&0),
    }
}

fn print_report(name: &str, views: usize, commit: &LatencySummary, total: &LatencySummary) {
    println!(
        "{name}: commits={} views={} | commit_us p50={} p95={} p99={} max={} | append+commit_us p50={} p95={} p99={} max={}",
        commit.samples,
        views,
        commit.p50_us,
        commit.p95_us,
        commit.p99_us,
        commit.max_us,
        total.p50_us,
        total.p95_us,
        total.p99_us,
        total.max_us,
    );
}

fn bench_series_churn() {
    let dir = TempDir::new("series-churn");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let initial_series = 20_000usize;
    let mut base_ts = 1_700_000_000_000i64;
    let mut refs: Vec<Option<HeadSeriesRef>> = vec![None; initial_series];
    let labels: Vec<[(String, String); 3]> = (0..initial_series)
        .map(|i| {
            [
                ("__name__".into(), "http_requests_total".into()),
                ("instance".into(), format!("host-{i:06}")),
                ("job".into(), "bench".into()),
            ]
        })
        .collect();
    for scrape in 0..3i64 {
        let mut app = db.appender();
        let ts = base_ts + scrape * 15_000;
        for (i, l) in labels.iter().enumerate() {
            refs[i] = Some(
                app.append(refs[i], l, ts, (scrape as f64) + 1.0)
                    .expect("append"),
            );
        }
        app.commit().expect("commit");
    }
    base_ts += 3 * 15_000;

    let stop = Arc::new(AtomicBool::new(false));
    let views_done = Arc::new(AtomicUsize::new(0));
    let reader_db = db.clone();
    let reader_stop = Arc::clone(&stop);
    let reader_views = Arc::clone(&views_done);
    let reader = std::thread::spawn(move || {
        let matcher = [Matcher::equal("job", "bench")];
        while !reader_stop.load(Ordering::Relaxed) {
            let view = reader_db.view().expect("view");
            let querier = view.querier(i64::MIN..i64::MAX).expect("querier");
            let mut count = 0usize;
            for series in querier.select(&matcher).expect("select") {
                for sample in series.expect("series").samples().expect("samples") {
                    black_box(sample.expect("sample"));
                    count += 1;
                }
            }
            black_box(count);
            reader_views.fetch_add(1, Ordering::Release);
        }
    });

    while views_done.load(Ordering::Acquire) < 1 {
        std::thread::yield_now();
    }

    let mut commit_us = Vec::with_capacity(300);
    let mut total_us = Vec::with_capacity(300);
    let mut next_new = initial_series;
    let start = Instant::now();
    let mut round = 0usize;
    while (round < 150 || views_done.load(Ordering::Acquire) < 10)
        && round < 500
        && start.elapsed() < Duration::from_secs(8)
    {
        let ts = base_ts + (round as i64 + 1) * 1000;
        let t0 = Instant::now();
        let mut app = db.appender();
        // Create 20 new series so the next view must merge labels and rebuild HeadIndex.
        for _ in 0..20 {
            let inst = format!("churn-{next_new:06}");
            next_new += 1;
            app.append(
                None,
                &[
                    ("__name__", "http_requests_total"),
                    ("instance", &inst),
                    ("job", "bench"),
                ],
                ts,
                round as f64,
            )
            .expect("append new");
        }
        // Also update 80 existing series.
        for offset in 0..80 {
            let idx = (round * 80 + offset) % initial_series;
            app.append(refs[idx], &labels[idx], ts, round as f64)
                .expect("append existing");
        }
        let tc = Instant::now();
        app.commit().expect("commit");
        let done = Instant::now();
        commit_us.push(done.duration_since(tc).as_micros() as u64);
        total_us.push(done.duration_since(t0).as_micros() as u64);
        round += 1;
        std::thread::sleep(Duration::from_millis(1));
    }

    stop.store(true, Ordering::Relaxed);
    reader.join().expect("reader join");
    print_report(
        "series_churn_20k",
        views_done.load(Ordering::Acquire),
        &summarize(commit_us),
        &summarize(total_us),
    );
}

fn sample_histogram(k: u64) -> Histogram {
    Histogram {
        schema: 0,
        zero_threshold: 0.001,
        zero_count: k,
        count: k + 4,
        sum: (k as f64) * 1.5,
        positive_spans: vec![Span {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![1, 0, 1],
        ..Default::default()
    }
}

fn bench_cold_complex_series() {
    let dir = TempDir::new("cold-complex");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            out_of_order_time_window_ms: 3_600_000,
            ..Default::default()
        },
    )
    .expect("open");

    let series_count = 1_500usize;
    let base_ts = 1_700_000_000_000i64;
    let mut refs: Vec<Option<HeadSeriesRef>> = vec![None; series_count];
    let labels: Vec<[(String, String); 3]> = (0..series_count)
        .map(|i| {
            [
                ("__name__".into(), "request_duration_seconds".into()),
                ("instance".into(), format!("h-{i:05}")),
                ("job".into(), "hist".into()),
            ]
        })
        .collect();
    for step in 0..8i64 {
        let mut app = db.appender();
        let ts = base_ts + step * 15_000;
        for (i, l) in labels.iter().enumerate() {
            refs[i] = Some(
                app.append_histogram(refs[i], l, ts, sample_histogram(step as u64 + 1))
                    .expect("append hist"),
            );
        }
        app.commit().expect("commit");
    }
    // Add OOO samples and tombstones so `finish_series` runs full reconstruction.
    {
        let mut app = db.appender();
        for (i, l) in labels.iter().enumerate() {
            for ooo in 0..4i64 {
                app.append_histogram(
                    refs[i],
                    l,
                    base_ts + ooo * 15_000 + 5_000,
                    sample_histogram(ooo as u64 + 10),
                )
                .expect("append ooo hist");
            }
        }
        app.commit().expect("commit ooo");
    }
    db.delete(
        base_ts + 15_000..=base_ts + 20_000,
        &[Matcher::equal("job", "hist")],
    )
    .expect("delete");

    let stop = Arc::new(AtomicBool::new(false));
    let views_done = Arc::new(AtomicUsize::new(0));
    let reader_db = db.clone();
    let reader_stop = Arc::clone(&stop);
    let reader_views = Arc::clone(&views_done);
    let reader = std::thread::spawn(move || {
        let matcher = [Matcher::equal("job", "hist")];
        let mut prev_view = None;
        while !reader_stop.load(Ordering::Relaxed) {
            let view = reader_db.view().expect("view");
            let querier = view.querier(i64::MIN..i64::MAX).expect("querier");
            let mut count = 0usize;
            for series in querier.select(&matcher).expect("select") {
                for sample in series.expect("series").samples().expect("samples") {
                    black_box(sample.expect("sample"));
                    count += 1;
                }
            }
            black_box(count);
            // Keep one prior view alive across the next view creation to force
            // cold/non-refresh publication paths as well.
            prev_view = Some(view);
            reader_views.fetch_add(1, Ordering::Release);
        }
        drop(prev_view);
    });

    while views_done.load(Ordering::Acquire) < 1 {
        std::thread::yield_now();
    }

    let mut commit_us = Vec::with_capacity(300);
    let mut total_us = Vec::with_capacity(300);
    let start = Instant::now();
    let mut round = 0usize;
    while (round < 150 || views_done.load(Ordering::Acquire) < 10)
        && round < 500
        && start.elapsed() < Duration::from_secs(8)
    {
        let ts = base_ts + 1_000_000 + (round as i64) * 1000;
        let t0 = Instant::now();
        let mut app = db.appender();
        for offset in 0..50 {
            let idx = (round * 50 + offset) % series_count;
            app.append_histogram(
                refs[idx],
                &labels[idx],
                ts,
                sample_histogram(round as u64 + 20),
            )
            .expect("append");
        }
        let tc = Instant::now();
        app.commit().expect("commit");
        let done = Instant::now();
        commit_us.push(done.duration_since(tc).as_micros() as u64);
        total_us.push(done.duration_since(t0).as_micros() as u64);
        round += 1;
        std::thread::sleep(Duration::from_millis(1));
    }

    stop.store(true, Ordering::Relaxed);
    reader.join().expect("reader join");
    print_report(
        "cold_complex_1500",
        views_done.load(Ordering::Acquire),
        &summarize(commit_us),
        &summarize(total_us),
    );
}

fn bench_exemplar_churn() {
    let dir = TempDir::new("exemplar-churn");
    let mut options = DbOptions {
        auto_compaction: false,
        head_chunks_mmap_interval: None,
        ..Default::default()
    };
    options.replay.max_exemplars = 50_000;
    let db = Db::open_with_options(&dir.0, options).expect("open");

    let series_count = 10_000usize;
    let base_ts = 1_700_000_000_000i64;
    let mut refs: Vec<Option<HeadSeriesRef>> = vec![None; series_count];
    let labels: Vec<[(String, String); 3]> = (0..series_count)
        .map(|i| {
            [
                ("__name__".into(), "rpc_duration_seconds".into()),
                ("instance".into(), format!("e-{i:05}")),
                ("job".into(), "ex".into()),
            ]
        })
        .collect();
    {
        let mut app = db.appender();
        for (i, l) in labels.iter().enumerate() {
            refs[i] = Some(app.append(None, l, base_ts, 1.0).expect("append"));
        }
        app.commit().expect("commit series");
    }
    // Populate all 50,000 exemplar slots (5 per series).
    for ex_round in 0..5i64 {
        let mut app = db.appender();
        let ts = base_ts + (ex_round + 1) * 1000;
        for (i, l) in labels.iter().enumerate() {
            app.append_exemplar(
                refs[i],
                l,
                Exemplar {
                    labels: vec![
                        ("trace_id".into(), format!("trace-{i:05}-{ex_round}")),
                        ("span_id".into(), format!("span-{ex_round}")),
                    ],
                    timestamp: ts,
                    value: (ex_round as f64) + 0.5,
                    has_timestamp: true,
                },
            )
            .expect("append exemplar");
        }
        app.commit().expect("commit exemplars");
    }

    let stop = Arc::new(AtomicBool::new(false));
    let views_done = Arc::new(AtomicUsize::new(0));
    let reader_db = db.clone();
    let reader_stop = Arc::clone(&stop);
    let reader_views = Arc::clone(&views_done);
    let reader = std::thread::spawn(move || {
        while !reader_stop.load(Ordering::Relaxed) {
            let view = reader_db.view().expect("view");
            let eq = view
                .exemplar_querier(i64::MIN..i64::MAX)
                .expect("exemplar querier");
            let mut count = 0usize;
            for result in eq.select(&[&[]]).expect("select exemplars") {
                count += result.expect("exemplar series").exemplars().len();
            }
            black_box(count);
            reader_views.fetch_add(1, Ordering::Release);
        }
    });

    while views_done.load(Ordering::Acquire) < 1 {
        std::thread::yield_now();
    }

    let mut commit_us = Vec::with_capacity(300);
    let mut total_us = Vec::with_capacity(300);
    let start = Instant::now();
    let mut round = 0usize;
    while (round < 150 || views_done.load(Ordering::Acquire) < 15)
        && round < 500
        && start.elapsed() < Duration::from_secs(8)
    {
        let ts = base_ts + 100_000 + (round as i64) * 1000;
        let t0 = Instant::now();
        let mut app = db.appender();
        for offset in 0..10 {
            let idx = (round * 10 + offset) % series_count;
            app.append(refs[idx], &labels[idx], ts, round as f64)
                .expect("append");
            app.append_exemplar(
                refs[idx],
                &labels[idx],
                Exemplar {
                    labels: vec![
                        ("trace_id".into(), format!("live-{round}-{offset}")),
                        ("span_id".into(), format!("sp-{offset}")),
                    ],
                    timestamp: ts,
                    value: (round as f64) + 0.25,
                    has_timestamp: true,
                },
            )
            .expect("append exemplar");
        }
        let tc = Instant::now();
        app.commit().expect("commit");
        let done = Instant::now();
        commit_us.push(done.duration_since(tc).as_micros() as u64);
        total_us.push(done.duration_since(t0).as_micros() as u64);
        round += 1;
        std::thread::sleep(Duration::from_millis(1));
    }

    stop.store(true, Ordering::Relaxed);
    reader.join().expect("reader join");
    print_report(
        "exemplar_churn_50k",
        views_done.load(Ordering::Acquire),
        &summarize(commit_us),
        &summarize(total_us),
    );
}

fn main() {
    bench_series_churn();
    bench_cold_complex_series();
    bench_exemplar_churn();
}
