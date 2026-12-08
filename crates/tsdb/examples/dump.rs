//! Print labels and surviving samples from one immutable block.

use prometheus_tsdb::Block;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("usage: dump <block-directory>")?;
    let block = Block::open(path)?;
    for series in block.index().series() {
        let series = series?;
        println!("{:?}", series.labels);
        for sample in block.samples(
            series.reference,
            block.meta().min_time..block.meta().max_time,
        )? {
            let sample = sample?;
            println!(
                "{} {:?} {:?}",
                sample.timestamp, sample.start_timestamp, sample.value
            );
        }
    }
    Ok(())
}
