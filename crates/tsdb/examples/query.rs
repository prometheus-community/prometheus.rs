//! Select series and discover labels in an immutable block.

use prometheus_tsdb::{Block, CancellationToken, QueryOptions, Result};

fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("usage: query BLOCK_DIRECTORY");
    let block = Block::open(path)?;
    let cancellation = CancellationToken::new();
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            cancellation,
            max_series: Some(1_000),
            max_samples: Some(100_000),
            max_memory_bytes: Some(64 * 1024 * 1024),
            ..Default::default()
        });
    println!("Label names: {:?}", query.label_names(&[])?);
    println!("Metrics: {:?}", query.label_values("__name__", &[])?);
    for series in query.select_selector(r#"{__name__=~".+"}"#)? {
        let series = series?;
        println!("{:?}", series.labels());
        for sample in series.samples()? {
            let sample = sample?;
            println!(
                "{} {:?} {:?}",
                sample.timestamp, sample.start_timestamp, sample.value
            );
        }
    }
    Ok(())
}
