//! Query blocks and replayed head data from a stable Prometheus directory.

use prometheus_tsdb::{QueryOptions, ReplayOptions, Result, Tsdb};

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().expect("usage: tsdb DATA_DIRECTORY [SELECTOR]");
    let selector = args.next().map_or_else(
        || "{}".to_owned(),
        |value| value.into_string().expect("selector must be UTF-8"),
    );
    let db = Tsdb::open_with_options(
        path,
        ReplayOptions {
            max_head_bytes: Some(256 * 1024 * 1024),
            ..Default::default()
        },
    )?;
    eprintln!("Replay: {:?}", db.replay_stats());
    let query = db.querier(i64::MIN..i64::MAX)?.with_options(QueryOptions {
        max_series: Some(10_000),
        max_samples: Some(1_000_000),
        max_memory_bytes: Some(64 * 1024 * 1024),
        ..Default::default()
    });
    println!("Label names: {:?}", query.label_names(&[])?);
    for series in query.select_selector(&selector)? {
        let series = series?;
        println!("{:?} ({} sources)", series.labels(), series.source_count());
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
