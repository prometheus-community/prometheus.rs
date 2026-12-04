//! Compatibility checks against independently generated Prometheus blocks.

use prometheus_tsdb::ErrorKind;
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Block, Result, Sample, SampleValue};
use serde::Deserialize;

#[derive(Deserialize)]
struct Expected {
    series: Vec<ExpectedSeries>,
}

#[derive(Deserialize)]
struct ExpectedSeries {
    labels: BTreeMap<String, String>,
    chunks: usize,
    samples: Vec<ExpectedSample>,
    raw_samples: Vec<ExpectedSample>,
}

#[derive(Deserialize)]
struct ExpectedSample {
    timestamp: i64,
    value_bits: String,
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/xor")
}

fn expected() -> Expected {
    serde_json::from_slice(&fs::read(fixture().join("expected.json")).unwrap()).unwrap()
}

fn assert_samples(actual: &[Sample<SampleValue>], expected: &[ExpectedSample]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.timestamp, expected.timestamp);
        assert_eq!(
            format!("{:016x}", actual.value.as_float().unwrap().to_bits()),
            expected.value_bits
        );
        assert_eq!(actual.start_timestamp, None);
    }
}

#[test]
fn reads_prometheus_block_and_applies_tombstones() -> Result<()> {
    let block = Block::open(fixture())?;
    assert_eq!(block.meta().version, 1);
    assert_eq!(block.meta().stats.num_samples, 21);
    let expected = expected();
    assert_eq!(block.index().len(), expected.series.len());
    for (actual, expected) in block.index().series().zip(expected.series) {
        let actual = actual?;
        let labels: BTreeMap<_, _> = actual
            .labels
            .iter()
            .map(|label| (label.name.to_owned(), label.value.to_owned()))
            .collect();
        assert_eq!(labels, expected.labels);
        assert_eq!(actual.chunks.len(), expected.chunks);
        let samples = block
            .samples(actual.reference, i64::MIN..i64::MAX)?
            .collect::<Result<Vec<_>>>()?;
        assert_samples(&samples, &expected.samples);
    }
    Ok(())
}

#[test]
fn range_is_half_open_and_supports_empty_intervals() -> Result<()> {
    let block = Block::open(fixture())?;
    let series = block.index().series().next().unwrap()?;
    let samples = block
        .samples(series.reference, 0..301)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        samples.iter().map(|s| s.timestamp).collect::<Vec<_>>(),
        [0, 100]
    );
    assert!(block.samples(series.reference, 0..0)?.next().is_none());
    // Like Go's mint > maxt, reversed ranges are accepted; trimming leaves nothing.
    // See ../../testdata/tsdb/empty-range/README.md.
    let reversed = std::ops::Range { start: 1, end: 0 };
    assert!(block.samples(series.reference, reversed)?.next().is_none());
    assert!(block.samples(series.reference, 50..50)?.next().is_none());
    Ok(())
}

struct TempBlock(PathBuf);

impl TempBlock {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-test-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        fs::create_dir(path.join("chunks")).unwrap();
        for name in ["index", "meta.json", "tombstones", "chunks/000001"] {
            fs::copy(fixture().join(name), path.join(name)).unwrap();
        }
        Self(path)
    }
}

impl Drop for TempBlock {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn relative_path_is_anchored_at_open() -> Result<()> {
    const CHILD: &str = "TSDB_RS_TEST_BLOCK_CWD_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let block = Block::open(".")?;
        std::env::set_current_dir("..")?;
        for (series, expected) in block.index().series().zip(expected().series) {
            let samples = block
                .samples(series?.reference, i64::MIN..i64::MAX)?
                .collect::<Result<Vec<_>>>()?;
            assert_samples(&samples, &expected.samples);
        }
        return Ok(());
    }
    let temp = TempBlock::new();
    let output = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "relative_path_is_anchored_at_open",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .current_dir(&temp.0)
        .output()?;
    assert!(
        output.status.success(),
        "child failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn missing_tombstone_file_keeps_all_samples() -> Result<()> {
    let temp = TempBlock::new();
    fs::remove_file(temp.0.join("tombstones"))?;
    let block = Block::open(&temp.0)?;
    for (series, expected) in block.index().series().zip(expected().series) {
        let samples = block
            .samples(series?.reference, i64::MIN..i64::MAX)?
            .collect::<Result<Vec<_>>>()?;
        assert_samples(&samples, &expected.raw_samples);
    }
    Ok(())
}

#[test]
fn corrupt_chunks_fail_once_and_unselected_chunks_are_not_read() -> Result<()> {
    let temp = TempBlock::new();
    let mut bytes = fs::read(temp.0.join("chunks/000001"))?;
    bytes[12] ^= 1;
    fs::write(temp.0.join("chunks/000001"), bytes)?;
    let block = Block::open(&temp.0)?;
    let series = block.index().series().next().unwrap()?;
    let mut samples = block.samples(series.reference, i64::MIN..i64::MAX)?;
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert!(samples.next().is_none());
    assert!(samples.next().is_none());
    let samples = block
        .samples(series.reference, 100..1001)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(samples.len(), 3);
    Ok(())
}

#[test]
fn bad_metadata_tombstones_and_segment_headers_are_errors() -> Result<()> {
    let temp = TempBlock::new();
    let original = fs::read(temp.0.join("meta.json"))?;
    let mut meta: serde_json::Value = serde_json::from_slice(&original)?;
    meta["version"] = 2.into();
    fs::write(temp.0.join("meta.json"), serde_json::to_vec(&meta)?)?;
    assert!(matches!(
        (Block::open(&temp.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::UnsupportedVersion {
            format: "metadata",
            version: 2
        })
    ));
    fs::write(temp.0.join("meta.json"), original)?;
    let original = fs::read(temp.0.join("tombstones"))?;
    let mut bytes = original.clone();
    bytes[5] ^= 1;
    fs::write(temp.0.join("tombstones"), bytes)?;
    assert!(matches!(
        (Block::open(&temp.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::ChecksumMismatch)
    ));
    fs::write(temp.0.join("tombstones"), original)?;
    let mut bytes = fs::read(temp.0.join("chunks/000001"))?;
    bytes[4] = 2;
    fs::write(temp.0.join("chunks/000001"), bytes)?;
    assert!(matches!(
        (Block::open(&temp.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::UnsupportedVersion {
            format: "chunk segment",
            version: 2
        })
    ));
    Ok(())
}

#[test]
fn truncated_chunk_files_never_return_partial_success() -> Result<()> {
    let temp = TempBlock::new();
    let bytes = fs::read(temp.0.join("chunks/000001"))?;
    for end in 0..44 {
        fs::write(temp.0.join("chunks/000001"), &bytes[..end])?;
        if end < 8 {
            assert!(Block::open(&temp.0).is_err(), "short segment header {end}");
            continue;
        }
        let block = Block::open(&temp.0)?;
        let series = block.index().series().next().unwrap()?;
        assert!(
            block
                .samples(series.reference, i64::MIN..0)?
                .collect::<Result<Vec<_>>>()
                .is_err(),
            "length {end}"
        );
    }
    Ok(())
}

#[test]
fn unsupported_encodings_are_errors_not_missing_samples() -> Result<()> {
    let temp = TempBlock::new();
    let original = fs::read(temp.0.join("chunks/000001"))?;
    for encoding in [0, 7, 255] {
        let mut bytes = original.clone();
        bytes[9] = encoding;
        fs::write(temp.0.join("chunks/000001"), bytes)?;
        let block = Block::open(&temp.0)?;
        let series = block.index().series().next().unwrap()?;
        let mut samples = block.samples(series.reference, i64::MIN..i64::MAX)?;
        assert!(
            matches!(samples.next().as_ref().map(|r| r.as_ref().map_err(|e| e.kind())), Some(Err(ErrorKind::UnsupportedEncoding(actual))) if *actual == encoding)
        );
        assert!(samples.next().is_none());
    }
    Ok(())
}

#[test]
fn oversized_xor_payload_is_rejected_before_allocation() -> Result<()> {
    let temp = TempBlock::new();
    let original = fs::read(temp.0.join("chunks/000001"))?;
    let mut bytes = original[..8].to_vec();
    let mut length = 1_500_000u64;
    while length >= 128 {
        bytes.push(length as u8 | 0x80);
        length >>= 7;
    }
    bytes.push(length as u8);
    bytes.push(1);
    let path = temp.0.join("chunks/000001");
    fs::write(&path, bytes)?;
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(1_500_100)?;
    let block = Block::open(&temp.0)?;
    let series = block.index().series().next().unwrap()?;
    assert!(matches!(
        (block.samples(series.reference, i64::MIN..i64::MAX)?.next())
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::InvalidData(
            "XOR chunk exceeds maximum encoded size"
        )))
    ));
    Ok(())
}
