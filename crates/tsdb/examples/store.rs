//! Query a snapshot directory containing multiple immutable TSDB blocks.

use prometheus_tsdb::{QueryOptions, Result, Store};

fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("usage: store SNAPSHOT_DIRECTORY [SELECTOR]");
    let selector = std::env::args().nth(2).unwrap_or_else(|| "{}".to_owned());
    let store = Store::open(path)?;
    let query = store
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_series: Some(10_000),
            max_samples: Some(1_000_000),
            max_memory_bytes: Some(128 * 1024 * 1024),
            ..Default::default()
        });
    for series in query.select_selector(&selector)? {
        let series = series?;
        println!("{:?} ({} blocks)", series.labels(), series.source_count());
        for sample in series.samples()? {
            println!("{:?}", sample?);
        }
    }
    Ok(())
}
