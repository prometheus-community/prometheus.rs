//! Forward seeking preserves decoded values and reads earlier chunks like Go.

use prometheus_tsdb::ErrorKind;
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Block, Result, Sample, SampleValue};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(name)
}

fn same(left: &Sample<SampleValue>, right: &Sample<SampleValue>) {
    assert_eq!(left.timestamp, right.timestamp);
    assert_eq!(left.start_timestamp, right.start_timestamp);
    assert_eq!(format!("{:?}", left.value), format!("{:?}", right.value));
    let floating_bits = |sample: &Sample<SampleValue>| match &sample.value {
        SampleValue::Float(value) => vec![value.to_bits()],
        SampleValue::Histogram(value) => [value.zero_threshold, value.sum]
            .into_iter()
            .chain(value.custom_values.iter().copied())
            .map(f64::to_bits)
            .collect(),
        SampleValue::FloatHistogram(value) => [
            value.zero_threshold,
            value.count,
            value.zero_count,
            value.sum,
        ]
        .into_iter()
        .chain(value.custom_values.iter().copied())
        .chain(value.positive_buckets.iter().copied())
        .chain(value.negative_buckets.iter().copied())
        .map(f64::to_bits)
        .collect(),
    };
    assert_eq!(floating_bits(left), floating_bits(right));
}

fn check_seeking(block: &Block) -> Result<()> {
    for series in block.index().series() {
        let reference = series?.reference;
        let expected = block
            .samples(reference, i64::MIN..i64::MAX)?
            .collect::<Result<Vec<_>>>()?;
        let mut targets = vec![i64::MIN, -1000, -900, -1, 0, 1, 1000, 3000, 20000, i64::MAX];
        targets.extend(
            expected
                .iter()
                .step_by(17)
                .flat_map(|sample| [sample.timestamp, sample.timestamp.saturating_add(1)]),
        );
        targets.extend(
            expected
                .iter()
                .skip(127)
                .take(3)
                .map(|sample| sample.timestamp),
        );
        for target in targets {
            let start = expected.partition_point(|sample| sample.timestamp < target);
            let mut samples = block.samples(reference, i64::MIN..i64::MAX)?;
            let found = samples.seek(target).transpose()?;
            match (found, expected.get(start)) {
                (Some(actual), Some(expected)) => same(&actual, expected),
                (None, None) => {}
                _ => panic!("seek result differs at {target}"),
            }
            let remaining = samples.collect::<Result<Vec<_>>>()?;
            let expected_tail = &expected[start.saturating_add(1).min(expected.len())..];
            assert_eq!(remaining.len(), expected_tail.len());
            for (actual, expected) in remaining.iter().zip(expected_tail) {
                same(actual, expected);
            }
        }
    }
    Ok(())
}

#[test]
fn seek_preserves_every_encoding_and_start_timestamp() -> Result<()> {
    for name in ["xor", "encodings"] {
        check_seeking(&Block::open(fixture(name))?)?;
    }
    Ok(())
}

#[test]
#[cfg(feature = "mmap")]
#[allow(unsafe_code)]
fn mapped_seek_preserves_every_encoding_and_start_timestamp() -> Result<()> {
    for name in ["xor", "encodings"] {
        // SAFETY: Checked-in fixtures remain unchanged throughout each mapping.
        check_seeking(&unsafe { Block::open_mmap(fixture(name))? })?;
    }
    Ok(())
}

#[test]
fn seeking_consumes_samples_and_never_rewinds() -> Result<()> {
    let block = Block::open(fixture("xor"))?;
    let reference = block.index().series().next().unwrap()?.reference;
    let mut samples = block.samples(reference, i64::MIN..i64::MAX)?;
    assert_eq!(samples.next().unwrap()?.timestamp, -1000);
    assert_eq!(samples.seek(-900).unwrap()?.timestamp, -699);
    assert_eq!(samples.seek(i64::MIN).unwrap()?.timestamp, -400);
    assert_eq!(samples.seek(301).unwrap()?.timestamp, 301);
    assert_eq!(samples.next().unwrap()?.timestamp, 1000);
    assert!(samples.seek(i64::MIN).is_none());
    assert!(samples.seek(i64::MIN).is_none());
    assert!(samples.next().is_none());
    let mut bounded = block.samples(reference, 0..301)?;
    assert_eq!(bounded.seek(i64::MIN).unwrap()?.timestamp, 0);
    assert_eq!(bounded.seek(1).unwrap()?.timestamp, 100);
    assert!(bounded.seek(301).is_none());
    assert!(bounded.seek(0).is_none());
    Ok(())
}

struct TempBlock(PathBuf);

impl TempBlock {
    fn new() -> Result<Self> {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-seek-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let block = Self(path);
        fs::create_dir(block.0.join("chunks"))?;
        for name in ["index", "meta.json", "tombstones", "chunks/000001"] {
            fs::copy(fixture("xor").join(name), block.0.join(name))?;
        }
        Ok(block)
    }
}

impl Drop for TempBlock {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn check_corrupt_seek(block: &Block) -> Result<()> {
    let reference = block.index().series().next().unwrap()?.reference;
    let mut samples = block.samples(reference, i64::MIN..i64::MAX)?;
    // Like Go, a seek reads every chunk before the target.
    assert!(matches!(
        (samples.seek(100))
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert!(samples.next().is_none());
    let mut failing = block.samples(reference, i64::MIN..i64::MAX)?;
    assert!(matches!(
        (failing.seek(-1000))
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert!(failing.seek(100).is_none());
    assert!(failing.next().is_none());
    Ok(())
}

#[test]
fn seeks_read_corrupt_earlier_chunks_and_errors_fuse() -> Result<()> {
    let temp = TempBlock::new()?;
    let path = temp.0.join("chunks/000001");
    let mut bytes = fs::read(&path)?;
    bytes[12] ^= 1;
    fs::write(&path, bytes)?;
    check_corrupt_seek(&Block::open(&temp.0)?)?;
    #[cfg(feature = "mmap")]
    {
        #[allow(unsafe_code)]
        // SAFETY: This test owns the directory and makes no writes while mapped.
        let mapped = unsafe { Block::open_mmap(&temp.0)? };
        check_corrupt_seek(&mapped)?;
    }
    Ok(())
}
