//! Write-path workloads: scrape-like appends and commits, and view publication.
//!
//! Each scrape appends one float sample to every series with cached references
//! and commits once. `tools/bench-write-go.go` runs the same workload in Go.
//! `TSDB_APPEND_SERIES` overrides the series count (default 10000).

use std::{env, hint::black_box};

use benchfmt::{CountingAlloc, Suite};
use prometheus_tsdb::{Db, HeadSeriesRef, Matcher};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

struct Head {
    db: Db,
    labels: Vec<[(String, String); 3]>,
    refs: Vec<Option<HeadSeriesRef>>,
    scrape: i64,
    _dir: TempDir,
}

struct TempDir(std::path::PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Head {
    fn new(name: &str, series: usize) -> Self {
        let dir = env::temp_dir().join(format!(
            "tsdb-rs-bench-append-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let labels = (0..series)
            .map(|i| {
                [
                    ("__name__".to_owned(), "metric".to_owned()),
                    ("instance".to_owned(), format!("host-{i}")),
                    ("job".to_owned(), "bench".to_owned()),
                ]
            })
            .collect();
        let mut head = Self {
            db: Db::open(&dir).expect("open"),
            labels,
            refs: vec![None; series],
            scrape: 0,
            _dir: TempDir(dir),
        };
        head.scrape();
        head
    }

    fn scrape(&mut self) {
        let timestamp = 1_700_000_000_000 + self.scrape * 15_000;
        let mut app = self.db.appender();
        for (labels, reference) in self.labels.iter().zip(&mut self.refs) {
            let value = (self.scrape as f64).sin();
            *reference = Some(
                app.append(*reference, labels, timestamp, value)
                    .expect("append"),
            );
        }
        app.commit().expect("commit");
        self.scrape += 1;
    }

    // Select every series and read its samples of the last minute, five per
    // series, like `read` in tools/bench-write-go.go.
    fn read(&self) -> usize {
        let t = 1_700_000_000_000 + (self.scrape - 1) * 15_000;
        let view = self.db.view().expect("view");
        let query = view.querier(t - 60_000..t + 1).expect("querier");
        let mut samples = 0;
        for series in query
            .select(&[Matcher::equal("job", "bench")])
            .expect("select")
        {
            for sample in series.expect("series").samples().expect("samples") {
                black_box(sample.expect("sample"));
                samples += 1;
            }
        }
        samples
    }
}

fn main() {
    let series: usize = env::var("TSDB_APPEND_SERIES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(10_000);
    Suite::from_env("prometheus-tsdb/append")
        .with_alloc(&ALLOC)
        .bench(format!("Scrape/series={series}"), move |b| {
            b.report_allocs();
            let mut head = Head::new("scrape", series);
            while b.keep_running() {
                head.scrape();
            }
            b.report_metric(series as f64, "samples/op");
        })
        .bench(format!("ScrapeAndView/series={series}"), move |b| {
            b.report_allocs();
            let mut head = Head::new("scrape-view", series);
            // The first view builds every series; later ones only what a
            // scrape changed, which is what this measures.
            black_box(head.db.view().expect("view"));
            while b.keep_running() {
                head.scrape();
                black_box(head.db.view().expect("view"));
            }
            b.report_metric(series as f64, "samples/op");
        })
        .bench(format!("ScrapeAndRead/series={series}"), move |b| {
            b.report_allocs();
            let mut head = Head::new("scrape-read", series);
            for _ in 0..5 {
                head.scrape();
            }
            black_box(head.db.view().expect("view"));
            while b.keep_running() {
                head.scrape();
                assert_eq!(head.read(), 5 * series);
            }
            b.report_metric(series as f64, "samples/op");
        })
        .bench(format!("View/changed=none/series={series}"), move |b| {
            b.report_allocs();
            let head = Head::new("view", series);
            black_box(head.db.view().expect("view"));
            while b.keep_running() {
                black_box(head.db.view().expect("view"));
            }
        })
        .run();
}
