//! Index versions checked against the pinned Prometheus index and block queriers.

use std::{collections::BTreeMap, fs, path::PathBuf};

use prometheus_tsdb::{Block, Label, Matcher, QueryOptions, Result, Sample, SampleValue};
use serde::Deserialize;

#[derive(Deserialize)]
struct Oracle {
    version: u8,
    index: Vec<Indexed>,
    series: Vec<ExpectedSeries>,
    label_names: Vec<String>,
    label_values: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
struct Indexed {
    reference: u64,
    labels: BTreeMap<String, String>,
    chunks: Vec<Chunk>,
}

#[derive(Deserialize)]
struct Chunk {
    min_time: i64,
    max_time: i64,
    reference: u64,
}

#[derive(Deserialize)]
struct ExpectedSeries {
    labels: BTreeMap<String, String>,
    samples: Vec<Point>,
}

#[derive(Deserialize)]
struct Point {
    timestamp: i64,
    bits: String,
}

fn fixture(version: u8) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb/index-versions")
        .join(format!("v{version}"))
}

fn labels<'a>(labels: &'a [Label<'a>]) -> BTreeMap<&'a str, &'a str> {
    labels
        .iter()
        .map(|label| (label.name, label.value))
        .collect()
}

fn expected_labels(labels: &BTreeMap<String, String>) -> BTreeMap<&str, &str> {
    labels
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect()
}

fn assert_sample(sample: &Sample<SampleValue>, expected: &Point) {
    assert_eq!(sample.timestamp, expected.timestamp);
    assert_eq!(sample.start_timestamp, None);
    assert_eq!(
        sample.value.as_float().unwrap().to_bits(),
        u64::from_str_radix(&expected.bits, 16).unwrap()
    );
}

fn check(block: &Block, version: u8) -> Result<()> {
    let oracle: Oracle =
        serde_json::from_slice(&fs::read(fixture(version).join("expected.json"))?)?;
    assert_eq!(block.index().version(), oracle.version);
    assert_eq!(block.index().len(), oracle.index.len());
    for (actual, expected) in block.index().series().zip(&oracle.index) {
        let actual = actual?;
        assert_eq!(actual.reference.get(), expected.reference);
        assert_eq!(labels(&actual.labels), expected_labels(&expected.labels));
        assert_eq!(actual.chunks.len(), expected.chunks.len());
        for (actual, expected) in actual.chunks.iter().zip(&expected.chunks) {
            assert_eq!(
                (actual.min_time, actual.max_time, actual.reference.get()),
                (expected.min_time, expected.max_time, expected.reference)
            );
        }
        for label in &actual.labels {
            let refs = block
                .index()
                .postings(label.name, label.value)?
                .map(|reference| reference.get())
                .collect::<Vec<_>>();
            let expected_refs = oracle
                .index
                .iter()
                .filter(|series| {
                    series
                        .labels
                        .get(label.name)
                        .is_some_and(|value| value == label.value)
                })
                .map(|series| series.reference)
                .collect::<Vec<_>>();
            assert_eq!(refs, expected_refs);
        }
    }
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_memory_bytes: Some(8 * 1024 * 1024),
            ..Default::default()
        });
    let matchers = [Matcher::regex("__name__", ".*")?];
    assert_eq!(query.label_names(&matchers)?, oracle.label_names);
    for (name, values) in &oracle.label_values {
        assert_eq!(query.label_values(name, &matchers)?, *values);
    }
    let selected = query
        .select_series(&matchers)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(selected.len(), oracle.series.len());
    for (actual, expected) in selected.iter().zip(&oracle.series) {
        assert_eq!(labels(actual.labels()), expected_labels(&expected.labels));
        let samples = actual.samples()?.collect::<Result<Vec<_>>>()?;
        assert_eq!(samples.len(), expected.samples.len());
        for (actual, expected) in samples.iter().zip(&expected.samples) {
            assert_sample(actual, expected);
        }
        let mut samples = actual.samples()?;
        for expected in &expected.samples {
            assert_sample(&samples.seek(expected.timestamp).unwrap()?, expected);
        }
        assert!(samples.next().is_none());
        for label in actual.labels() {
            let matched = query
                .select(&[Matcher::equal(label.name, label.value)])?
                .collect::<Result<Vec<_>>>()?;
            assert!(
                matched
                    .iter()
                    .any(|series| labels(&series.labels) == expected_labels(&expected.labels))
            );
        }
    }
    Ok(())
}

#[test]
fn buffered_index_versions_match_go() -> Result<()> {
    for version in [1, 3] {
        check(&Block::open(fixture(version))?, version)?;
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_index_versions_match_go() -> Result<()> {
    for version in [1, 3] {
        // Checked-in fixture files remain unchanged for the mapping lifetime.
        let block = unsafe { Block::open_mmap(fixture(version))? };
        check(&block, version)?;
    }
    Ok(())
}
