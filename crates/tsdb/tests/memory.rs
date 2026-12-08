//! `Db::memory_stats`: what the head, its shared open chunk buffers and live
//! views hold, and that dropping views releases what only they kept.

use prometheus_tsdb::{Db, DbOptions, Result, Tsdb};
use std::path::PathBuf;

const HOUR: i64 = 3_600_000;

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tsdb-rs-memory-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn options() -> DbOptions {
    DbOptions {
        auto_compaction: false,
        ..Default::default()
    }
}

// One sample per series at each timestamp, every minute, one commit per call.
fn scrape(db: &Db, series: usize, from: i64, to: i64) -> Result<()> {
    let mut app = db.appender();
    let mut t = from;
    while t < to {
        for s in 0..series {
            let name = s.to_string();
            app.append(None, &[("__name__", "m"), ("s", &name)], t, t as f64)?;
        }
        t += 60_000;
    }
    app.commit()
}

// Read every sample, so the view builds each series.
fn read(view: &Tsdb) -> Result<usize> {
    let mut samples = 0;
    for series in view.querier(i64::MIN..i64::MAX)?.select(&[])? {
        samples += series?.samples()?.count();
    }
    Ok(samples)
}

#[test]
fn live_views_keep_changed_series_until_dropped() -> Result<()> {
    let path = dir("views");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 100, 0, 30 * 60_000)?;
    let start = db.memory_stats()?;
    assert_eq!(start.series, 100);
    assert!(start.head_bytes > 0);
    assert_eq!(
        (start.views, start.kept_series, start.kept_bytes),
        (0, 0, 0)
    );
    assert_eq!(start.open_chunk_buffer_bytes, 0);

    // The first read publishes exact copies of the open chunks; a read after
    // a commit, with no view holding the previous version, moves each open
    // chunk to a buffer with room to grow that later views share.
    assert_eq!(read(&db.view()?)?, 100 * 30);
    scrape(&db, 100, 30 * 60_000, 31 * 60_000)?;
    let first = db.view()?;
    assert_eq!(read(&first)?, 100 * 31);
    let shared = db.memory_stats()?;
    assert_eq!(
        (shared.views, shared.kept_series, shared.kept_bytes),
        (1, 0, 0)
    );
    assert!(shared.open_chunk_buffer_bytes >= 100 * 64);

    // Changing every series makes the head keep the version the view reads,
    // with its open chunk buffer.
    scrape(&db, 100, 31 * 60_000, 32 * 60_000)?;
    let one_view = db.memory_stats()?;
    assert_eq!((one_view.views, one_view.kept_series), (1, 100));
    assert!(one_view.kept_bytes >= shared.open_chunk_buffer_bytes);

    // A second view, then another change: each view keeps its own version.
    let second = db.view()?;
    assert_eq!(read(&second)?, 100 * 32);
    scrape(&db, 100, 32 * 60_000, 33 * 60_000)?;
    let two_views = db.memory_stats()?;
    assert_eq!((two_views.views, two_views.kept_series), (2, 200));
    assert!(two_views.kept_bytes > one_view.kept_bytes);
    assert_eq!(read(&first)?, 100 * 31);

    drop(first);
    let one_left = db.memory_stats()?;
    assert_eq!((one_left.views, one_left.kept_series), (1, 100));
    assert!(one_left.kept_bytes < two_views.kept_bytes);
    drop(second);
    let none = db.memory_stats()?;
    assert_eq!((none.views, none.kept_series, none.kept_bytes), (0, 0, 0));
    assert!(none.total_bytes() < two_views.total_bytes());
    // Views of an unchanged head share one version and keep nothing.
    let (view, again) = (db.view()?, db.view()?);
    assert_eq!(db.memory_stats()?.views, 1);
    drop((view, again));
    assert_eq!(db.memory_stats()?, none);
    Ok(())
}

#[test]
fn a_live_view_keeps_what_compaction_truncates() -> Result<()> {
    let path = dir("compaction");
    let db = Db::open_with_options(&path, options())?;
    for hour in 0..7 {
        scrape(&db, 10, hour * HOUR, (hour + 1) * HOUR)?;
    }
    let view = db.view()?;
    let before = db.memory_stats()?;
    db.compact()?;
    assert_eq!(db.store()?.blocks().len(), 2);
    let pinned = db.memory_stats()?;
    // The head dropped four hours, which the view still holds.
    assert!(pinned.head_bytes < before.head_bytes);
    assert_eq!(pinned.kept_series, 10);
    assert!(pinned.kept_bytes >= before.head_bytes - pinned.head_bytes);
    assert_eq!(read(&view)?, 10 * 7 * 60);
    drop(view);
    let released = db.memory_stats()?;
    assert_eq!((released.kept_series, released.kept_bytes), (0, 0));
    assert!(released.total_bytes() < pinned.total_bytes());
    Ok(())
}

#[test]
fn every_read_view_holds_a_slot_per_series() -> Result<()> {
    let path = dir("cells");
    let db = Db::open_with_options(&path, options())?;
    scrape(&db, 100, 0, 10 * 60_000)?;
    let mut views = Vec::new();
    let mut stats = Vec::new();
    for i in 0..4 {
        // One changed series between views: each view still fills a slot
        // for every series it reads, though they share nearly all versions.
        let mut app = db.appender();
        app.append(
            None,
            &[("__name__", "m"), ("s", "0")],
            (10 + i) * 60_000,
            1.0,
        )?;
        app.commit()?;
        let view = db.view()?;
        read(&view)?;
        views.push(view);
        stats.push(db.memory_stats()?);
    }
    assert_eq!(stats[0].kept_series, 0);
    for pair in stats.windows(2) {
        assert_eq!(pair[1].views, pair[0].views + 1);
        assert_eq!(pair[1].kept_series, pair[0].kept_series + 1);
        assert!(pair[1].view_bytes >= pair[0].view_bytes + 100 * size_of::<usize>());
    }
    drop(views);
    let released = db.memory_stats()?;
    assert_eq!((released.views, released.kept_series), (0, 0));
    assert_eq!(released.view_bytes, 0);
    Ok(())
}

fn noisy(i: i64) -> f64 {
    (i as f64 + 0.5).sqrt() * 1e3
}

type SeriesDump = (Vec<(String, String)>, Vec<(i64, f64)>);

fn dump_all(view: &Tsdb) -> Result<Vec<SeriesDump>> {
    let mut out = Vec::new();
    for series in view.querier(i64::MIN..i64::MAX)?.select(&[])? {
        let series = series?;
        let labels = series
            .labels()
            .iter()
            .map(|l| (l.name.to_owned(), l.value.to_owned()))
            .collect();
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let value = match sample.value {
                prometheus_tsdb::SampleValue::Float(v) => v,
                prometheus_tsdb::SampleValue::Histogram(h) => h.sum,
                prometheus_tsdb::SampleValue::FloatHistogram(h) => h.sum,
            };
            samples.push((sample.timestamp, value));
        }
        out.push((labels, samples));
    }
    Ok(out)
}

#[test]
fn mmap_head_chunks_frees_head_bytes_while_keeping_queries_identical() -> Result<()> {
    let path = dir("mmap-frees-ram");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            head_chunks_mmap_interval: None,
            ..options()
        },
    )?;
    // Append 10 noisy float series across 1200 samples (~10 chunks each) and
    // 2 histogram series across 400 samples (multiple histogram chunks each).
    let mut app = db.appender();
    let mut float_refs = [None; 10];
    for i in 0..1200 {
        for (s, reference) in float_refs.iter_mut().enumerate() {
            let name = s.to_string();
            *reference = Some(app.append(
                *reference,
                &[("__name__", "f"), ("s", &name)],
                i * 1000,
                noisy(i + s as i64 * 17),
            )?);
        }
    }
    let mut hist_refs = [None; 2];
    for i in 0..400 {
        for (s, reference) in hist_refs.iter_mut().enumerate() {
            let name = s.to_string();
            let h = prometheus_tsdb::Histogram {
                count: (2 * i + 4) as u64,
                zero_count: 1,
                sum: noisy(i + s as i64 * 31),
                positive_spans: vec![prometheus_tsdb::Span {
                    offset: 0,
                    length: 2,
                }],
                positive_buckets: vec![i + 1, 1],
                ..Default::default()
            };
            *reference = Some(app.append_histogram(
                *reference,
                &[("__name__", "h"), ("s", &name)],
                i * 60_000,
                h,
            )?);
        }
    }
    app.commit()?;

    let expected = dump_all(&db.view()?)?;
    let before = db.memory_stats()?;
    let written = db.mmap_head_chunks()?;
    assert!(
        written >= 10 * 9,
        "expected >= 90 mmapped chunks, got {written}"
    );

    let after = db.memory_stats()?;
    let view = db.view()?;
    let mut persisted_bytes = 0usize;
    for series in view.head_reader().series() {
        for chunk in series.chunks().filter(|c| c.is_persisted()) {
            persisted_bytes += chunk.encoded()?.bytes().len();
        }
    }
    assert_eq!(dump_all(&view)?, expected);
    drop(view);

    assert!(
        persisted_bytes >= 50_000,
        "expected >= 50 KiB persisted payloads, got {persisted_bytes}"
    );
    let freed = before.head_bytes.saturating_sub(after.head_bytes);
    assert!(
        freed >= persisted_bytes * 3 / 4,
        "head_bytes did not drop materially after mmap_head_chunks: before={}, after={}, persisted={}",
        before.head_bytes,
        after.head_bytes,
        persisted_bytes
    );
    assert!(
        after.total_bytes() < before.total_bytes(),
        "total_bytes did not drop: before={}, after={}",
        before.total_bytes(),
        after.total_bytes()
    );
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

#[test]
fn live_views_survive_chunks_head_truncation() -> Result<()> {
    let path = dir("view-truncation");
    let db = Db::open_with_options(
        &path,
        DbOptions {
            head_chunks_mmap_interval: None,
            ..options()
        },
    )?;
    let append = |from_min: i64, to_min: i64| -> Result<()> {
        let mut app = db.appender();
        for m in from_min..to_min {
            for s in 0..4 {
                let name = s.to_string();
                app.append(
                    None,
                    &[("__name__", "m"), ("s", &name)],
                    m * 60_000,
                    noisy(m * 13 + s),
                )?;
            }
        }
        app.commit()
    };

    // 0..5h: mmap writes chunks_head/000001.
    append(0, 5 * 60)?;
    assert!(db.mmap_head_chunks()? > 0);
    assert!(path.join("chunks_head/000001").exists());

    let view_read = db.view()?;
    let expected_read = dump_all(&view_read)?;

    // Commit one more sample so `db.view()` creates a distinct lazy view
    // instead of returning the cached `view_read` handle; do not touch
    // `view_unread` until after `chunks_head/000001` is removed.
    append(5 * 60, 5 * 60 + 1)?;
    let view_unread = db.view()?;
    let mut expected_unread = expected_read.clone();
    for (s, (labels, samples)) in expected_unread.iter_mut().enumerate() {
        assert_eq!(labels[1], ("s".to_owned(), s.to_string()));
        samples.push((5 * 60 * 60_000, noisy(5 * 60 * 13 + s as i64)));
    }
    assert_eq!(expected_unread[0].1.len(), expected_read[0].1.len() + 1);

    // Advance and compact so chunks_head/000001 is closed, then advance further
    // and compact again so chunks_head/000001 is truncated and removed.
    db.compact()?;
    append(5 * 60 + 1, 10 * 60)?;
    assert!(db.mmap_head_chunks()? > 0);
    db.compact()?;
    append(10 * 60, 15 * 60)?;
    assert!(db.mmap_head_chunks()? > 0);
    db.compact()?;

    #[cfg(unix)]
    assert!(
        !path.join("chunks_head/000001").exists(),
        "chunks_head/000001 should have been truncated"
    );

    // Both the already-materialized view and the distinct unread lazy view
    // still read every chunk from their original snapshot cleanly.
    assert_eq!(dump_all(&view_read)?, expected_read);
    assert_eq!(dump_all(&view_unread)?, expected_unread);
    drop((view_read, view_unread));

    let stats = db.memory_stats()?;
    assert_eq!(
        (stats.views, stats.kept_series, stats.kept_bytes),
        (0, 0, 0)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}

type ChunkDump = (Vec<(String, String)>, Vec<(i64, i64, u8, Vec<u8>)>);

fn dump_head_chunks(view: &Tsdb) -> Result<Vec<ChunkDump>> {
    let mut out = Vec::new();
    for series in view.head_reader().series() {
        let labels = series
            .labels()
            .map(|l| (l.name.to_owned(), l.value.to_owned()))
            .collect();
        let mut chunks = Vec::new();
        for chunk in series.chunks() {
            let range = chunk.time_range();
            let encoded = chunk.encoded()?;
            chunks.push((
                *range.start(),
                *range.end(),
                chunk.encoding(),
                encoded.bytes().to_vec(),
            ));
        }
        out.push((labels, chunks));
    }
    Ok(out)
}

#[test]
fn mmap_head_chunks_preserves_histogram_reset_headers() -> Result<()> {
    let mmapped_path = dir("mmap-hist-reset-mmapped");
    let baseline_path = dir("mmap-hist-reset-baseline");
    let open = |path: &PathBuf| {
        Db::open_with_options(
            path,
            DbOptions {
                head_chunks_mmap_interval: None,
                ..options()
            },
        )
    };
    let mmapped = open(&mmapped_path)?;
    let baseline = open(&baseline_path)?;

    let append_batch = |db: &Db, from: i64, to: i64| -> Result<()> {
        let mut app = db.appender();
        for i in from..to {
            // Reset counter periodically (including across chunk boundaries).
            let cycle = i % 150;
            let count = (2 * cycle + 4) as u64;
            let counter_hist = prometheus_tsdb::Histogram {
                count,
                zero_count: 1,
                sum: noisy(cycle + 1),
                positive_spans: vec![prometheus_tsdb::Span {
                    offset: 0,
                    length: 2,
                }],
                positive_buckets: vec![cycle + 1, 1],
                ..Default::default()
            };
            let gauge_hist = prometheus_tsdb::Histogram {
                counter_reset_hint: prometheus_tsdb::CounterResetHint::Gauge,
                ..counter_hist.clone()
            };
            let float_hist = prometheus_tsdb::FloatHistogram {
                count: count as f64,
                zero_count: 1.0,
                sum: noisy(cycle + 17),
                positive_spans: vec![prometheus_tsdb::Span {
                    offset: 0,
                    length: 2,
                }],
                positive_buckets: vec![(cycle + 1) as f64, (cycle + 2) as f64],
                ..Default::default()
            };
            let ts = i * 60_000;
            app.append_histogram(None, &[("__name__", "hc")], ts, counter_hist)?;
            app.append_histogram(None, &[("__name__", "hg")], ts, gauge_hist)?;
            app.append_float_histogram(None, &[("__name__", "hf")], ts, float_hist)?;
        }
        app.commit()
    };

    // First batch: > 6h of samples -> multiple completed chunks with both
    // normal continuations and counter resets.
    append_batch(&mmapped, 0, 400)?;
    append_batch(&baseline, 0, 400)?;

    let before_mmap = dump_head_chunks(&mmapped.view()?)?;
    assert_eq!(before_mmap, dump_head_chunks(&baseline.view()?)?);

    let written = mmapped.mmap_head_chunks()?;
    assert!(
        written >= 6,
        "expected >= 6 mmapped histogram chunks, got {written}"
    );
    assert_eq!(dump_head_chunks(&mmapped.view()?)?, before_mmap);

    // Second batch after mmap: exercises `HistogramSeed::ResetHeader` when
    // extending the active chunk and cutting subsequent chunks.
    append_batch(&mmapped, 400, 750)?;
    append_batch(&baseline, 400, 750)?;
    assert_eq!(
        dump_head_chunks(&mmapped.view()?)?,
        dump_head_chunks(&baseline.view()?)?
    );

    let written_more = mmapped.mmap_head_chunks()?;
    assert!(written_more >= 6);
    let final_chunks = dump_head_chunks(&mmapped.view()?)?;
    assert_eq!(final_chunks, dump_head_chunks(&baseline.view()?)?);

    // Verify the test actually exercised both NotReset (0x40) and Reset (0x80)
    // counter reset headers on counter histograms, and Gauge (0xc0) on gauges.
    let headers_for = |metric: &str| -> Vec<u8> {
        final_chunks
            .iter()
            .find(|(labels, _)| labels.as_slice() == [("__name__".to_owned(), metric.to_owned())])
            .expect("histogram series present")
            .1
            .iter()
            .map(|(_, _, _, bytes)| bytes[2] & 0xc0)
            .collect()
    };
    let hc_headers = headers_for("hc");
    assert!(
        hc_headers.contains(&0x40),
        "expected NotReset chunk in {hc_headers:x?}"
    );
    assert!(
        hc_headers.contains(&0x80),
        "expected Reset chunk in {hc_headers:x?}"
    );
    let hf_headers = headers_for("hf");
    assert!(
        hf_headers.contains(&0x40),
        "expected NotReset float chunk in {hf_headers:x?}"
    );
    assert!(
        hf_headers.contains(&0x80),
        "expected Reset float chunk in {hf_headers:x?}"
    );
    let hg_headers = headers_for("hg");
    assert!(
        hg_headers.iter().all(|&h| h == 0xc0),
        "expected all Gauge headers in {hg_headers:x?}"
    );

    drop((mmapped, baseline));
    let _ = std::fs::remove_dir_all(&mmapped_path);
    let _ = std::fs::remove_dir_all(&baseline_path);
    Ok(())
}
