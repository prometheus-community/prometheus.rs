//! Concurrent commit latency and open-view memory probe during `Db::compact()`
//! under series churn and sparse out-of-order data (Issues #135, #74 part 5).
//!
//! Usage: `cargo bench --bench compaction_locks`

use prometheus_tsdb::{Db, DbOptions, HeadSeriesRef};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tsdb-rs-compaction-locks-{name}-{}",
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
    let pct = |p: usize| {
        if n == 0 { 0 } else { micros[(n - 1) * p / 100] }
    };
    LatencySummary {
        samples: n,
        p50_us: pct(50),
        p95_us: pct(95),
        p99_us: pct(99),
        max_us: *micros.last().unwrap_or(&0),
    }
}

fn run_compact_with_probe(db: &Db, probe_ts: &mut i64) -> (Duration, LatencySummary) {
    let stop = Arc::new(AtomicBool::new(false));
    let writer_db = db.clone();
    let writer_stop = Arc::clone(&stop);
    let mut ts = *probe_ts;
    let probe_labels = [
        ("__name__", "compaction_probe_metric"),
        ("job", "probe"),
        ("instance", "probe-0"),
    ];
    let writer = std::thread::spawn(move || {
        let mut commit_us = Vec::with_capacity(4096);
        let mut probe_ref: Option<HeadSeriesRef> = None;
        while !writer_stop.load(Ordering::Relaxed) {
            ts += 1;
            let t0 = Instant::now();
            let mut app = writer_db.appender();
            probe_ref = Some(
                app.append(probe_ref, &probe_labels, ts, 1.0)
                    .expect("probe append"),
            );
            app.commit().expect("probe commit");
            commit_us.push(t0.elapsed().as_micros() as u64);
        }
        (ts, commit_us)
    });
    // Let the probe thread warm up and start committing before compact starts.
    std::thread::sleep(Duration::from_millis(2));
    let t0 = Instant::now();
    db.compact().expect("compact");
    let compact_dur = t0.elapsed();
    stop.store(true, Ordering::Relaxed);
    let (final_ts, commit_us) = writer.join().expect("probe join");
    *probe_ts = final_ts;
    (compact_dur, summarize(commit_us))
}

fn make_labels(prefix: &str, generation: usize, idx: usize) -> [(String, String); 3] {
    [
        ("__name__".to_owned(), "http_requests_total".to_owned()),
        (
            "instance".to_owned(),
            format!("{prefix}-{generation}-{idx:06}"),
        ),
        ("job".to_owned(), "bench".to_owned()),
    ]
}

fn append_batch(
    db: &Db,
    labels: &[[(String, String); 3]],
    refs: &mut [Option<HeadSeriesRef>],
    ts: i64,
    val: f64,
) {
    for (chunk_idx, chunk) in labels.chunks(5_000).enumerate() {
        let base = chunk_idx * 5_000;
        let mut app = db.appender();
        for (offset, l) in chunk.iter().enumerate() {
            let i = base + offset;
            refs[i] = Some(app.append(refs[i], l, ts, val).expect("append"));
        }
        app.commit().expect("commit");
    }
}

/// 100k series, 15% churn per 2h round across 3 compaction rounds.
fn bench_churn_100k_15pct() {
    let dir = TempDir::new("churn-100k-15pct");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let steady_n = 85_000usize;
    let churn_n = 15_000usize;
    let steady_labels: Vec<_> = (0..steady_n).map(|i| make_labels("steady", 0, i)).collect();
    let mut steady_refs = vec![None; steady_n];

    let mut churn_labels: Vec<_> = (0..churn_n).map(|i| make_labels("churn", 0, i)).collect();
    let mut churn_refs = vec![None; churn_n];

    // Initial 2h window [0, 2h) with 85k steady + 15k churn gen 0.
    append_batch(&db, &steady_labels, &mut steady_refs, 0, 1.0);
    append_batch(&db, &churn_labels, &mut churn_refs, 0, 1.0);
    append_batch(&db, &steady_labels, &mut steady_refs, HOUR, 2.0);
    append_batch(&db, &churn_labels, &mut churn_refs, HOUR, 2.0);

    let mut probe_ts = 3 * HOUR + 5 * MINUTE;
    for round in 1..=3usize {
        let base = (round as i64) * 2 * HOUR;
        // Next window [base, base + 1.5h) with 85k steady + 15k NEW churn gen `round`.
        // Previous churn generation receives no samples and is GC'd by `compact()`.
        churn_labels = (0..churn_n)
            .map(|i| make_labels("churn", round, i))
            .collect();
        churn_refs = vec![None; churn_n];

        append_batch(&db, &steady_labels, &mut steady_refs, base, 3.0);
        append_batch(&db, &churn_labels, &mut churn_refs, base, 3.0);
        let tip = base + HOUR + 10 * MINUTE;
        append_batch(&db, &steady_labels, &mut steady_refs, tip, 4.0);
        append_batch(&db, &churn_labels, &mut churn_refs, tip, 4.0);

        probe_ts = probe_ts.max(tip + MINUTE);
        let (compact_dur, lat) = run_compact_with_probe(&db, &mut probe_ts);
        let stats = db.memory_stats().expect("stats");
        println!(
            "churn_100k_15pct round={round}: compact_ms={:.2} commits={} probe_us p50={} p95={} p99={} max={} | series={} head_mb={:.2}",
            compact_dur.as_secs_f64() * 1000.0,
            lat.samples,
            lat.p50_us,
            lat.p95_us,
            lat.p99_us,
            lat.max_us,
            stats.series,
            stats.head_bytes as f64 / (1024.0 * 1024.0),
        );
    }
}

/// 100k series with an open view: 85k untouched (>= 2h), 15k deleted (< 2h).
/// Measures `#74` part 5 (`before_change_all` vs per-series `before_change`).
fn bench_open_view_sparse_truncation_100k() {
    let dir = TempDir::new("open-view-sparse-100k");
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let untouched_n = 85_000usize;
    let deleted_n = 15_000usize;
    let deleted_labels: Vec<_> = (0..deleted_n).map(|i| make_labels("old", 0, i)).collect();
    let mut deleted_refs = vec![None; deleted_n];
    let untouched_labels: Vec<_> = (0..untouched_n)
        .map(|i| make_labels("fresh", 0, i))
        .collect();
    let mut untouched_refs = vec![None; untouched_n];

    append_batch(&db, &deleted_labels, &mut deleted_refs, 0, 1.0);
    append_batch(&db, &deleted_labels, &mut deleted_refs, HOUR, 2.0);
    append_batch(&db, &untouched_labels, &mut untouched_refs, 2 * HOUR, 3.0);
    append_batch(
        &db,
        &untouched_labels,
        &mut untouched_refs,
        3 * HOUR + 10 * MINUTE,
        4.0,
    );

    let view = db.view().expect("open view");
    let mut probe_ts = 3 * HOUR + 15 * MINUTE;
    let (compact_dur, lat) = run_compact_with_probe(&db, &mut probe_ts);
    let stats = db.memory_stats().expect("stats");
    println!(
        "open_view_sparse_100k: compact_ms={:.2} commits={} probe_us p50={} p95={} p99={} max={} | series={} kept_series={} kept_mb={:.2}",
        compact_dur.as_secs_f64() * 1000.0,
        lat.samples,
        lat.p50_us,
        lat.p95_us,
        lat.p99_us,
        lat.max_us,
        stats.series,
        stats.kept_series,
        stats.kept_bytes as f64 / (1024.0 * 1024.0),
    );
    drop(view);
}

/// 100k series where only 500 series have OOO data (250 on existing in-order
/// series, 250 OOO-only), tested without and with an open view.
fn bench_ooo_sparse_100k(with_open_view: bool) {
    let tag = if with_open_view {
        "ooo_sparse_100k_open_view"
    } else {
        "ooo_sparse_100k_no_view"
    };
    let dir = TempDir::new(tag);
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            out_of_order_time_window_ms: 4 * HOUR,
            ..Default::default()
        },
    )
    .expect("open");

    let trigger_n = 100usize;
    let steady_n = 99_650usize;
    let ooo_only_n = 250usize;

    let trigger_labels: Vec<_> = (0..trigger_n)
        .map(|i| make_labels("trigger", 0, i))
        .collect();
    let mut trigger_refs = vec![None; trigger_n];
    let steady_labels: Vec<_> = (0..steady_n).map(|i| make_labels("steady", 0, i)).collect();
    let mut steady_refs = vec![None; steady_n];
    let ooo_only_labels: Vec<_> = (0..ooo_only_n)
        .map(|i| make_labels("ooo_only", 0, i))
        .collect();
    let mut ooo_only_refs = vec![None; ooo_only_n];

    // 100 trigger series at [0, 1h] make the head compactable once steady series
    // reach 3h+10m; steady series live strictly in [2h, 3h+10m] (untouched by
    // head truncation at 2h).
    append_batch(&db, &trigger_labels, &mut trigger_refs, 0, 1.0);
    append_batch(&db, &trigger_labels, &mut trigger_refs, HOUR, 2.0);
    append_batch(&db, &steady_labels, &mut steady_refs, 2 * HOUR, 3.0);
    append_batch(
        &db,
        &steady_labels,
        &mut steady_refs,
        3 * HOUR + 10 * MINUTE,
        4.0,
    );

    // Append OOO samples to 250 steady series and 250 OOO-only series.
    {
        let mut app = db.appender();
        for i in 0..250 {
            app.append(steady_refs[i], &steady_labels[i], HOUR + 30 * MINUTE, 9.0)
                .expect("ooo steady");
        }
        for i in 0..ooo_only_n {
            ooo_only_refs[i] = Some(
                app.append(None, &ooo_only_labels[i], HOUR + 30 * MINUTE, 8.0)
                    .expect("ooo only"),
            );
        }
        app.commit().expect("ooo commit");
    }

    let view = with_open_view.then(|| db.view().expect("open view"));
    let mut probe_ts = 3 * HOUR + 15 * MINUTE;
    let (compact_dur, lat) = run_compact_with_probe(&db, &mut probe_ts);
    let stats = db.memory_stats().expect("stats");
    println!(
        "{tag}: compact_ms={:.2} commits={} probe_us p50={} p95={} p99={} max={} | series={} kept_series={} kept_mb={:.2}",
        compact_dur.as_secs_f64() * 1000.0,
        lat.samples,
        lat.p50_us,
        lat.p95_us,
        lat.p99_us,
        lat.max_us,
        stats.series,
        stats.kept_series,
        stats.kept_bytes as f64 / (1024.0 * 1024.0),
    );
    drop(view);
}

fn run_compact_with_multi_probe(
    db: &Db,
    probe_ts: &mut i64,
    writers: usize,
    with_view_reader: bool,
) -> (Duration, LatencySummary, Option<LatencySummary>) {
    let stop = Arc::new(AtomicBool::new(false));
    let base_ts = *probe_ts;
    let mut writer_handles = Vec::with_capacity(writers);
    for w in 0..writers {
        let writer_db = db.clone();
        let writer_stop = Arc::clone(&stop);
        let instance = format!("probe-{w}");
        let mut ts = base_ts;
        writer_handles.push(std::thread::spawn(move || {
            let mut commit_us = Vec::with_capacity(4096);
            let mut probe_ref: Option<HeadSeriesRef> = None;
            let probe_labels = [
                ("__name__", "compaction_probe_metric"),
                ("job", "probe"),
                ("instance", instance.as_str()),
            ];
            while !writer_stop.load(Ordering::Relaxed) {
                ts += 1;
                let t0 = Instant::now();
                let mut app = writer_db.appender();
                probe_ref = Some(
                    app.append(probe_ref, &probe_labels, ts, 1.0)
                        .expect("probe append"),
                );
                app.commit().expect("probe commit");
                commit_us.push(t0.elapsed().as_micros() as u64);
            }
            (ts, commit_us)
        }));
    }
    let reader_handle = with_view_reader.then(|| {
        let reader_db = db.clone();
        let reader_stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut view_us = Vec::with_capacity(256);
            while !reader_stop.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let view = reader_db.view().expect("probe view");
                view_us.push(t0.elapsed().as_micros() as u64);
                drop(view);
                std::thread::sleep(Duration::from_millis(2));
            }
            view_us
        })
    });
    // Let probe threads warm up and start committing before compact starts.
    std::thread::sleep(Duration::from_millis(2));
    let t0 = Instant::now();
    db.compact().expect("compact");
    let compact_dur = t0.elapsed();
    stop.store(true, Ordering::Relaxed);
    let mut all_commit_us = Vec::new();
    let mut max_ts = base_ts;
    for handle in writer_handles {
        let (final_ts, commit_us) = handle.join().expect("probe join");
        max_ts = max_ts.max(final_ts);
        all_commit_us.extend(commit_us);
    }
    let view_summary = reader_handle.map(|h| summarize(h.join().expect("reader join")));
    *probe_ts = max_ts;
    (compact_dur, summarize(all_commit_us), view_summary)
}

fn bench_churn_scaled(
    tag: &str,
    total_series: usize,
    churn_pct: usize,
    rounds: usize,
    writers: usize,
    with_view_reader: bool,
) {
    let dir = TempDir::new(tag);
    let db = Db::open_with_options(
        &dir.0,
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            ..Default::default()
        },
    )
    .expect("open");

    let churn_n = total_series * churn_pct / 100;
    let steady_n = total_series - churn_n;
    let steady_labels: Vec<_> = (0..steady_n).map(|i| make_labels("steady", 0, i)).collect();
    let mut steady_refs = vec![None; steady_n];

    let mut churn_labels: Vec<_> = (0..churn_n).map(|i| make_labels("churn", 0, i)).collect();
    let mut churn_refs = vec![None; churn_n];

    append_batch(&db, &steady_labels, &mut steady_refs, 0, 1.0);
    append_batch(&db, &churn_labels, &mut churn_refs, 0, 1.0);
    append_batch(&db, &steady_labels, &mut steady_refs, HOUR, 2.0);
    append_batch(&db, &churn_labels, &mut churn_refs, HOUR, 2.0);

    let mut probe_ts = 3 * HOUR + 5 * MINUTE;
    for round in 1..=rounds {
        let base = (round as i64) * 2 * HOUR;
        churn_labels = (0..churn_n)
            .map(|i| make_labels("churn", round, i))
            .collect();
        churn_refs = vec![None; churn_n];

        append_batch(&db, &steady_labels, &mut steady_refs, base, 3.0);
        append_batch(&db, &churn_labels, &mut churn_refs, base, 3.0);
        let tip = base + HOUR + 10 * MINUTE;
        append_batch(&db, &steady_labels, &mut steady_refs, tip, 4.0);
        append_batch(&db, &churn_labels, &mut churn_refs, tip, 4.0);

        probe_ts = probe_ts.max(tip + MINUTE);
        let (compact_dur, lat, view_lat) =
            run_compact_with_multi_probe(&db, &mut probe_ts, writers, with_view_reader);
        let stats = db.memory_stats().expect("stats");
        if let Some(v) = view_lat {
            println!(
                "{tag} round={round}: compact_ms={:.2} commits={} probe_us p50={} p95={} p99={} max={} | views={} view_us p50={} p99={} max={} | series={} head_mb={:.2}",
                compact_dur.as_secs_f64() * 1000.0,
                lat.samples,
                lat.p50_us,
                lat.p95_us,
                lat.p99_us,
                lat.max_us,
                v.samples,
                v.p50_us,
                v.p99_us,
                v.max_us,
                stats.series,
                stats.head_bytes as f64 / (1024.0 * 1024.0),
            );
        } else {
            println!(
                "{tag} round={round}: compact_ms={:.2} commits={} probe_us p50={} p95={} p99={} max={} | series={} head_mb={:.2}",
                compact_dur.as_secs_f64() * 1000.0,
                lat.samples,
                lat.p50_us,
                lat.p95_us,
                lat.p99_us,
                lat.max_us,
                stats.series,
                stats.head_bytes as f64 / (1024.0 * 1024.0),
            );
        }
    }
}

fn main() {
    let filter = std::env::args().skip(1).find(|arg| !arg.starts_with('-'));
    let run = |name: &str| filter.as_deref().is_none_or(|f| name.contains(f));
    let run_explicit = |name: &str| filter.as_deref().is_some_and(|f| name.contains(f));
    if run("churn_100k_15pct") && !run_explicit("4w_1v") {
        bench_churn_100k_15pct();
    }
    if run("churn_100k_15pct_4w_1v") {
        bench_churn_scaled("churn_100k_15pct_4w_1v", 100_000, 15, 3, 4, true);
    }
    if run("open_view_sparse") {
        bench_open_view_sparse_truncation_100k();
    }
    if run("ooo") {
        bench_ooo_sparse_100k(false);
        bench_ooo_sparse_100k(true);
    }
    if run_explicit("500k") {
        bench_churn_scaled("churn_500k_15pct", 500_000, 15, 2, 1, false);
    }
    if run_explicit("1m") {
        bench_churn_scaled("churn_1m_15pct", 1_000_000, 15, 1, 1, false);
    }
}
