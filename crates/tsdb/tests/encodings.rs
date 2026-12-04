//! Full-field interoperability checks against Prometheus's six chunk encodings.
#[path = "support/zst.rs"]
mod zst;

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Block, CounterResetHint, Result, Sample, SampleValue, Span};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Expected {
    series: Vec<ExpectedSeries>,
}

#[derive(Deserialize)]
struct ExpectedSeries {
    labels: BTreeMap<String, String>,
    chunks: usize,
    encodings: Vec<u8>,
    samples: Vec<Value>,
    raw_samples: Vec<Value>,
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/encodings")
}

fn expected() -> Expected {
    serde_json::from_str(&zst::text(
        &fs::read(fixture().join("expected.json.zst")).unwrap(),
    ))
    .unwrap()
}

fn bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

fn float_bits(values: &[f64]) -> Vec<String> {
    values.iter().copied().map(bits).collect()
}

fn spans(values: &[Span]) -> Vec<Value> {
    values
        .iter()
        .map(|span| json!({"offset": span.offset, "length": span.length}))
        .collect()
}

fn hint(value: CounterResetHint) -> u8 {
    match value {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}

fn sample_json(sample: &Sample<SampleValue>) -> Value {
    let mut value = json!({
        "timestamp": sample.timestamp,
        "start_timestamp": sample.start_timestamp,
    });
    match &sample.value {
        SampleValue::Float(number) => {
            value["kind"] = "float".into();
            value["value_bits"] = bits(*number).into();
        }
        SampleValue::Histogram(histogram) => {
            value["kind"] = "histogram".into();
            value["histogram"] = json!({
                "counter_reset_hint": hint(histogram.counter_reset_hint),
                "schema": histogram.schema,
                "zero_threshold_bits": bits(histogram.zero_threshold),
                "zero_count": histogram.zero_count,
                "count": histogram.count,
                "sum_bits": bits(histogram.sum),
                "positive_spans": spans(&histogram.positive_spans),
                "negative_spans": spans(&histogram.negative_spans),
                "positive_buckets": histogram.positive_buckets,
                "negative_buckets": histogram.negative_buckets,
                "custom_values_bits": float_bits(&histogram.custom_values),
            });
        }
        SampleValue::FloatHistogram(histogram) => {
            value["kind"] = "float_histogram".into();
            value["histogram"] = json!({
                "counter_reset_hint": hint(histogram.counter_reset_hint),
                "schema": histogram.schema,
                "zero_threshold_bits": bits(histogram.zero_threshold),
                "zero_count_bits": bits(histogram.zero_count),
                "count_bits": bits(histogram.count),
                "sum_bits": bits(histogram.sum),
                "positive_spans": spans(&histogram.positive_spans),
                "negative_spans": spans(&histogram.negative_spans),
                "positive_buckets_bits": float_bits(&histogram.positive_buckets),
                "negative_buckets_bits": float_bits(&histogram.negative_buckets),
                "custom_values_bits": float_bits(&histogram.custom_values),
            });
        }
    }
    value
}

fn assert_samples(actual: &[Sample<SampleValue>], expected: &[Value], context: &str) {
    assert_eq!(actual.len(), expected.len(), "{context}");
    for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(sample_json(actual), *expected, "{context}, sample {index}");
    }
}

struct RawBlock(PathBuf);

impl RawBlock {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-encodings-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        let block = Self(path);
        fs::create_dir(block.0.join("chunks")).unwrap();
        for name in ["index", "meta.json"] {
            fs::copy(fixture().join(name), block.0.join(name)).unwrap();
        }
        for entry in fs::read_dir(fixture().join("chunks")).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), block.0.join("chunks").join(entry.file_name())).unwrap();
        }
        block
    }
}

impl Drop for RawBlock {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn chunk_encoding(path: &Path, reference: u64) -> u8 {
    let segment = (reference >> 32) + 1;
    let bytes = fs::read(path.join("chunks").join(format!("{segment:06}"))).unwrap();
    let mut position = (reference & 0xffff_ffff) as usize;
    while bytes[position] & 0x80 != 0 {
        position += 1;
    }
    bytes[position + 1]
}

#[test]
fn all_encodings_match_go_before_and_after_tombstones() -> Result<()> {
    let expected = expected();
    let raw = RawBlock::new();
    for (path, deleted) in [(fixture(), true), (raw.0.clone(), false)] {
        let block = Block::open(&path)?;
        assert_eq!(block.meta().stats.num_samples, 1602);
        assert_eq!(block.meta().stats.num_series, 13);
        assert_eq!(block.meta().stats.num_chunks, 24);
        assert_eq!(block.index().len(), expected.series.len());
        let mut count = 0;
        for (series, expected) in block.index().series().zip(&expected.series) {
            let series = series?;
            let labels: BTreeMap<_, _> = series
                .labels
                .iter()
                .map(|label| (label.name.to_owned(), label.value.to_owned()))
                .collect();
            assert_eq!(labels, expected.labels);
            assert_eq!(series.chunks.len(), expected.chunks);
            let encodings: Vec<_> = series
                .chunks
                .iter()
                .map(|chunk| chunk_encoding(&path, chunk.reference.get()))
                .collect();
            assert_eq!(encodings, expected.encodings);
            let samples = block
                .samples(series.reference, i64::MIN..i64::MAX)?
                .collect::<Result<Vec<_>>>()?;
            let points = if deleted {
                &expected.samples
            } else {
                &expected.raw_samples
            };
            assert_samples(
                &samples,
                points,
                &format!("{labels:?}, tombstones={deleted}"),
            );
            count += samples.len();
        }
        assert_eq!(count, if deleted { 1598 } else { 1602 });
    }
    Ok(())
}

#[test]
fn ranges_filter_observation_timestamps_and_preserve_start_timestamps() -> Result<()> {
    let expected = expected();
    let raw = RawBlock::new();
    for (path, deleted) in [(fixture(), true), (raw.0.clone(), false)] {
        let block = Block::open(path)?;
        for (series, expected) in block.index().series().zip(&expected.series) {
            let series = series?;
            let points = if deleted {
                &expected.samples
            } else {
                &expected.raw_samples
            };
            for range in [
                -1000..-900,
                -900..-800,
                0..100,
                1000..2000,
                3000..4100,
                10000..10100,
                10050..12900,
                16300..16500,
                22700..22900,
                22900..22901,
                0..0,
            ] {
                let expected_points: Vec<_> = points
                    .iter()
                    .filter(|sample| range.contains(&sample["timestamp"].as_i64().unwrap()))
                    .cloned()
                    .collect();
                let mut iterator = block.samples(series.reference, range.clone())?;
                let samples = iterator.by_ref().collect::<Result<Vec<_>>>()?;
                assert_samples(
                    &samples,
                    &expected_points,
                    &format!("{:?}, {range:?}, tombstones={deleted}", expected.labels),
                );
                assert!(iterator.next().is_none());
                assert!(iterator.next().is_none());
            }
        }
    }
    Ok(())
}

#[allow(unsafe_code)]
fn encoded_sample_fields(mapped: bool) -> Result<()> {
    #[cfg(feature = "mmap")]
    let block = if mapped {
        // SAFETY: These fixture files remain immutable for the block's lifetime.
        unsafe { Block::open_mmap(fixture())? }
    } else {
        Block::open(fixture())?
    };
    #[cfg(not(feature = "mmap"))]
    let block = {
        assert!(!mapped);
        Block::open(fixture())?
    };
    for (series, expected) in block.index().series().zip(expected().series) {
        let mut borrowed = Vec::new();
        let mut owned = Vec::new();
        for meta in series?.chunks {
            let chunk = block.chunk(meta.reference)?;
            borrowed.extend(chunk.samples()?.collect::<Result<Vec<_>>>()?);
            owned.extend(chunk.into_samples()?.collect::<Result<Vec<_>>>()?);
        }
        assert_samples(&borrowed, &expected.raw_samples, "borrowed raw chunk");
        assert_samples(&owned, &expected.raw_samples, "moved raw chunk");
    }
    Ok(())
}

#[test]
fn raw_chunk_decoders_match_every_go_sample_field() -> Result<()> {
    encoded_sample_fields(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_raw_chunk_decoders_match_every_go_sample_field() -> Result<()> {
    encoded_sample_fields(true)
}
