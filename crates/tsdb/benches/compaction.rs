//! Head compaction probe: fill just over three hours at 15s per sample, then
//! time one `Db::compact` and a reopen. `tools/bench-write-go.go` runs the
//! same workload in Go. Usage: `cargo bench --bench compaction -- [series]`.

use prometheus_tsdb::{Db, DbOptions, HeadSeriesRef};
use std::time::Instant;
fn main() {
    // Cargo passes `--bench`; the series count is the first numeric argument.
    let series: usize = std::env::args()
        .skip(1)
        .find_map(|a| a.parse().ok())
        .unwrap_or(10_000);
    let path = std::env::temp_dir().join("tsdb-rs-compact-probe");
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )
    .unwrap();
    let labels: Vec<[(String, String); 3]> = (0..series)
        .map(|i| {
            [
                ("__name__".into(), "metric".into()),
                ("instance".into(), format!("host-{i}")),
                ("job".into(), "bench".into()),
            ]
        })
        .collect();
    let mut refs: Vec<Option<HeadSeriesRef>> = vec![None; series];
    let scrapes = (3 * 3600 + 300) / 15;
    for s in 0..scrapes {
        let mut app = db.appender();
        for (i, l) in labels.iter().enumerate() {
            refs[i] = Some(
                app.append(refs[i], l, 1_700_000_000_000 + s * 15_000, (s as f64).sin())
                    .unwrap(),
            );
        }
        app.commit().unwrap();
    }
    let start = Instant::now();
    db.compact().unwrap();
    let compact = start.elapsed();
    let blocks = db.store().unwrap().blocks().len();
    drop(db);
    let start = Instant::now();
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )
    .unwrap();
    let reopen = start.elapsed();
    drop(db);
    println!("rust series {series}: compact {compact:?} blocks {blocks} reopen {reopen:?}");
}
