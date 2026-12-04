//! Buffered and mapped readers must expose identical samples and corruption errors.

#![cfg(feature = "mmap")]
#![allow(unsafe_code)]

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

fn bits(values: &[f64]) -> Vec<u64> {
    values.iter().map(|value| value.to_bits()).collect()
}

fn same_sample(left: &Sample<SampleValue>, right: &Sample<SampleValue>) {
    assert_eq!(left.timestamp, right.timestamp);
    assert_eq!(left.start_timestamp, right.start_timestamp);
    match (&left.value, &right.value) {
        (SampleValue::Float(left), SampleValue::Float(right)) => {
            assert_eq!(left.to_bits(), right.to_bits());
        }
        (SampleValue::Histogram(left), SampleValue::Histogram(right)) => {
            assert_eq!(left.counter_reset_hint, right.counter_reset_hint);
            assert_eq!(left.schema, right.schema);
            assert_eq!(left.count, right.count);
            assert_eq!(left.zero_count, right.zero_count);
            assert_eq!(
                left.zero_threshold.to_bits(),
                right.zero_threshold.to_bits()
            );
            assert_eq!(left.sum.to_bits(), right.sum.to_bits());
            assert_eq!(left.positive_spans, right.positive_spans);
            assert_eq!(left.negative_spans, right.negative_spans);
            assert_eq!(left.positive_buckets, right.positive_buckets);
            assert_eq!(left.negative_buckets, right.negative_buckets);
            assert_eq!(bits(&left.custom_values), bits(&right.custom_values));
        }
        (SampleValue::FloatHistogram(left), SampleValue::FloatHistogram(right)) => {
            assert_eq!(left.counter_reset_hint, right.counter_reset_hint);
            assert_eq!(left.schema, right.schema);
            assert_eq!(left.count.to_bits(), right.count.to_bits());
            assert_eq!(left.zero_count.to_bits(), right.zero_count.to_bits());
            assert_eq!(
                left.zero_threshold.to_bits(),
                right.zero_threshold.to_bits()
            );
            assert_eq!(left.sum.to_bits(), right.sum.to_bits());
            assert_eq!(left.positive_spans, right.positive_spans);
            assert_eq!(left.negative_spans, right.negative_spans);
            assert_eq!(bits(&left.positive_buckets), bits(&right.positive_buckets));
            assert_eq!(bits(&left.negative_buckets), bits(&right.negative_buckets));
            assert_eq!(bits(&left.custom_values), bits(&right.custom_values));
        }
        _ => panic!("value kind differs"),
    }
}

#[test]
fn mappings_match_buffered_reader_for_every_encoding() -> Result<()> {
    for name in ["xor", "encodings"] {
        let path = fixture(name);
        let buffered = Block::open(&path)?;
        // SAFETY: Checked-in fixtures are not modified by any test.
        let mapped = unsafe { Block::open_mmap(&path)? };
        assert_eq!(buffered.index().len(), mapped.index().len());
        for (left, right) in buffered.index().series().zip(mapped.index().series()) {
            let (left, right) = (left?, right?);
            assert_eq!(left.labels, right.labels);
            assert_eq!(left.chunks, right.chunks);
            for range in [i64::MIN..i64::MAX, 0..100, 1000..4100, 16300..16500, 0..0] {
                let left = buffered
                    .samples(left.reference, range.clone())?
                    .collect::<Result<Vec<_>>>()?;
                let right = mapped
                    .samples(right.reference, range)?
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(left.len(), right.len());
                for (left, right) in left.iter().zip(&right) {
                    same_sample(left, right);
                }
            }
        }
    }
    Ok(())
}

struct TempBlock(PathBuf);

impl TempBlock {
    fn new() -> Result<Self> {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-mmap-{}-{}",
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

fn first_chunk_fails(block: &Block) -> Result<()> {
    let series = block.index().series().next().unwrap()?;
    let mut samples = block.samples(series.reference, i64::MIN..0)?;
    assert!(samples.next().unwrap().is_err());
    assert!(samples.next().is_none());
    assert!(samples.next().is_none());
    Ok(())
}

#[test]
fn mapped_framing_errors_fail_once_and_do_not_read_unselected_chunks() -> Result<()> {
    let temp = TempBlock::new()?;
    let path = temp.0.join("chunks/000001");
    let original = fs::read(&path)?;
    // Reserved header bytes are valid with any value, as covered by the Go
    // block-eligibility oracle. Corrupt the magic, version or payload instead.
    for offset in [0, 4, 8, 9, 12] {
        let mut bytes = original.clone();
        bytes[offset] ^= 0xff;
        fs::write(&path, bytes)?;
        let buffered = Block::open(&temp.0);
        // SAFETY: This test owns the directory and does not modify mapped files.
        let mapped = unsafe { Block::open_mmap(&temp.0) };
        if offset < 8 {
            assert!(buffered.is_err());
            assert!(mapped.is_err());
            continue;
        }
        let buffered = buffered?;
        let mapped = mapped?;
        first_chunk_fails(&buffered)?;
        first_chunk_fails(&mapped)?;
        if offset >= 8 {
            let reference = mapped.index().series().next().unwrap()?.reference;
            assert_eq!(
                mapped
                    .samples(reference, 100..1001)?
                    .collect::<Result<Vec<_>>>()?
                    .len(),
                3
            );
        }
        drop(mapped);
    }
    for length in 0..44 {
        fs::write(&path, &original[..length])?;
        let buffered = Block::open(&temp.0);
        // SAFETY: This test owns the directory and does not modify mapped files.
        let mapped = unsafe { Block::open_mmap(&temp.0) };
        if length < 8 {
            assert!(buffered.is_err());
            assert!(mapped.is_err());
            continue;
        }
        let buffered = buffered?;
        let mapped = mapped?;
        first_chunk_fails(&buffered)?;
        first_chunk_fails(&mapped)?;
        drop(mapped);
    }
    Ok(())
}

#[test]
fn mappings_release_files_on_drop_and_missing_segments_are_errors() -> Result<()> {
    let temp = TempBlock::new()?;
    // SAFETY: This test owns the directory and does not modify mapped files.
    let block = unsafe { Block::open_mmap(&temp.0)? };
    drop(block);
    fs::remove_file(temp.0.join("index"))?;
    fs::copy(fixture("xor").join("index"), temp.0.join("index"))?;
    fs::remove_file(temp.0.join("chunks/000001"))?;
    // SAFETY: This test owns the directory and does not modify mapped files.
    let block = unsafe { Block::open_mmap(&temp.0)? };
    let reference = block.index().series().next().unwrap()?.reference;
    assert!(matches!(
        (block.samples(reference, i64::MIN..0)?.next()).as_ref().map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Io(error))) if error.kind() == std::io::ErrorKind::NotFound
    ));
    drop(block);
    fs::remove_file(temp.0.join("index"))?;
    Ok(())
}
