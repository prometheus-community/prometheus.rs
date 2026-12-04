//! Multi-block discovery, deterministic merging and shared query limits.

use prometheus_tsdb::ErrorKind;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Block, Matcher, QueryOptions, Result, Store};

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-store-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn block(&self, fixture: &str, number: u8) -> PathBuf {
        let name = format!("{number:026}");
        let path = self.0.join(&name);
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb")
            .join(fixture);
        fs::create_dir(&path).unwrap();
        fs::create_dir(path.join("chunks")).unwrap();
        for file in ["meta.json", "index", "tombstones"] {
            fs::copy(source.join(file), path.join(file)).unwrap();
        }
        for entry in fs::read_dir(source.join("chunks")).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), path.join("chunks").join(entry.file_name())).unwrap();
        }
        let mut meta: serde_json::Value =
            serde_json::from_slice(&fs::read(path.join("meta.json")).unwrap()).unwrap();
        meta["ulid"] = name.into();
        fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        path
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

fn uvarint(bytes: &[u8], position: &mut usize) -> usize {
    let mut value = 0;
    let mut shift = 0;
    loop {
        let byte = bytes[*position];
        *position += 1;
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}

fn negate_scalar_chunks(path: &Path) -> Result<()> {
    let block = Block::open(path)?;
    let refs = block
        .index()
        .series()
        .flat_map(|series| {
            series
                .unwrap()
                .chunks
                .into_iter()
                .map(|chunk| chunk.reference.get())
        })
        .collect::<Vec<_>>();
    drop(block);
    for reference in refs {
        let file = path
            .join("chunks")
            .join(format!("{:06}", (reference >> 32) + 1));
        let mut bytes = fs::read(&file)?;
        let mut position = (reference & 0xffff_ffff) as usize;
        let length = uvarint(&bytes, &mut position);
        let payload_start = position;
        assert_eq!(bytes[position], 1);
        position += 3;
        uvarint(&bytes, &mut position);
        bytes[position] ^= 0x80;
        let end = payload_start + 1 + length;
        let crc = crc32c(&bytes[payload_start..end]);
        bytes[end..end + 4].copy_from_slice(&crc.to_be_bytes());
        fs::write(file, bytes)?;
    }
    Ok(())
}

#[test]
fn discovery_ignores_non_blocks_and_reports_skipped_metadata() -> Result<()> {
    let directory = Directory::new();
    directory.block("query", 2);
    directory.block("query", 1);
    fs::create_dir(directory.0.join("wal"))?;
    fs::create_dir(directory.0.join("00000000000000000000000003.tmp"))?;
    let store = Store::open(&directory.0)?;
    assert_eq!(
        store
            .blocks()
            .iter()
            .map(|block| block.meta().ulid.as_str())
            .collect::<Vec<_>>(),
        ["00000000000000000000000001", "00000000000000000000000002"]
    );
    assert_eq!(store.querier(0..21)?.select(&[])?.count(), 5);
    fs::create_dir(directory.0.join("00000000000000000000000003"))?;
    let store = Store::open(&directory.0)?;
    assert_eq!(store.blocks().len(), 2);
    assert_eq!(store.open_warnings().len(), 1);
    assert_eq!(
        store.open_warnings()[0].path,
        directory.0.join("00000000000000000000000003")
    );
    assert!(matches!(
        (store.open_warnings()[0].error).kind(),
        ErrorKind::Io(_)
    ));
    let empty = Directory::new();
    assert!(
        Store::open(&empty.0)?
            .querier(0..21)?
            .select(&[])?
            .next()
            .is_none()
    );
    assert!(
        Store::from_blocks(vec![
            Block::open(directory.0.join("00000000000000000000000001"))?,
            Block::open(directory.0.join("00000000000000000000000001"))?
        ])
        .is_err()
    );
    Ok(())
}

#[test]
fn duplicate_timestamps_follow_chain_order_and_deletions_are_block_local() -> Result<()> {
    let directory = Directory::new();
    let low = directory.block("query", 1);
    let high = directory.block("query", 2);
    fs::remove_file(low.join("tombstones"))?;
    negate_scalar_chunks(&high)?;
    let store = Store::from_blocks(vec![Block::open(high)?, Block::open(low)?])?;
    let query = store.querier(0..21)?;
    let mut selected = query.select(&[Matcher::equal("id", "value")])?;
    let series = selected.next().unwrap()?;
    assert_eq!(series.source_count(), 2);
    assert!(selected.next().is_none());
    let samples = series.samples()?.collect::<Result<Vec<_>>>()?;
    assert_eq!(
        samples
            .iter()
            .map(|sample| (sample.timestamp, sample.value.as_float().unwrap()))
            .collect::<Vec<_>>(),
        [(0, -500.0), (10, 510.0), (20, -520.0)]
    );
    assert_eq!(query.label_values("id", &[])?.len(), 6);
    let mut seek = series.samples()?;
    assert_eq!(seek.seek(9).unwrap()?.timestamp, 10);
    assert_eq!(seek.seek(0).unwrap()?.timestamp, 20);
    assert!(seek.next().is_none());
    assert!(seek.seek(0).is_none());
    let empty = store
        .querier(1..10)?
        .select(&[])?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(empty.len(), 6);
    for series in empty {
        assert!(series.samples()?.next().is_none());
    }
    Ok(())
}

#[test]
fn merging_retains_all_encodings_and_start_timestamps() -> Result<()> {
    let directory = Directory::new();
    let first = directory.block("encodings", 1);
    directory.block("encodings", 2);
    let expected = Block::open(first)?;
    let store = Store::open(&directory.0)?;
    let query = store.querier(i64::MIN..i64::MAX)?;
    let actual = query.select(&[])?.collect::<Result<Vec<_>>>()?;
    assert_eq!(actual.len(), 13);
    for (actual, expected_series) in actual.iter().zip(expected.index().series()) {
        let expected_series = expected_series?;
        assert_eq!(actual.labels(), expected_series.labels);
        assert_eq!(actual.source_count(), 2);
        let got = actual.samples()?.collect::<Result<Vec<_>>>()?;
        let mut want = expected
            .samples(expected_series.reference, i64::MIN..i64::MAX)?
            .collect::<Result<Vec<_>>>()?;
        // Equal timestamps switch the chain cursor on every output, so counter
        // hints become unknown even when the replicated values are identical.
        for sample in &mut want {
            use prometheus_tsdb::{CounterResetHint, SampleValue};
            let hint = match &mut sample.value {
                SampleValue::Histogram(h) => Some(&mut h.counter_reset_hint),
                SampleValue::FloatHistogram(h) => Some(&mut h.counter_reset_hint),
                _ => None,
            };
            if let Some(hint) = hint
                && *hint != CounterResetHint::Gauge
            {
                *hint = CounterResetHint::Unknown;
            }
        }
        assert_eq!(got.len(), want.len());
        for (got, want) in got.iter().zip(&want) {
            assert_eq!(got.timestamp, want.timestamp);
            assert_eq!(got.start_timestamp, want.start_timestamp);
            assert_eq!(format!("{:?}", got.value), format!("{:?}", want.value));
            if let (Some(got), Some(want)) = (got.value.as_float(), want.value.as_float()) {
                assert_eq!(got.to_bits(), want.to_bits());
            }
        }
    }
    Ok(())
}

#[test]
fn shared_limits_apply_after_series_grouping_and_sample_deduplication() -> Result<()> {
    let directory = Directory::new();
    directory.block("query", 1);
    directory.block("query", 2);
    let store = Store::open(&directory.0)?;
    let query = store.querier(0..21)?.with_options(QueryOptions {
        max_series: Some(1),
        max_samples: Some(2),
        ..Default::default()
    });
    let mut selected = query.select_selector("query_metric{id=\"empty\"}")?;
    let series = selected.next().unwrap()?;
    assert!(selected.next().is_none());
    let mut samples = series.samples()?;
    assert_eq!(samples.next().unwrap()?.timestamp, 0);
    assert_eq!(samples.next().unwrap()?.timestamp, 10);
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            limit: 2
        }))
    ));
    assert!(samples.next().is_none());
    let query = store.querier(0..21)?.with_options(QueryOptions {
        max_series: Some(0),
        ..Default::default()
    });
    let mut selected = query.select(&[])?;
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "series",
            limit: 0
        }))
    ));
    assert!(selected.next().is_none());
    let query = store.querier(0..21)?.with_options(QueryOptions {
        max_memory_bytes: Some(0),
        ..Default::default()
    });
    assert!(matches!(
        (query.select(&[])).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "memory bytes",
            ..
        })
    ));
    let token = prometheus_tsdb::CancellationToken::new();
    let query = store.querier(0..21)?.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut selected = query.select(&[])?;
    token.cancel();
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(selected.next().is_none());
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_store_queries_match_buffered_and_release_files() -> Result<()> {
    let directory = Directory::new();
    directory.block("query", 1);
    directory.block("query", 2);
    let buffered = Store::open(&directory.0)?;
    // SAFETY: This test owns and does not modify the mapped files until drop.
    let mapped = unsafe { Store::open_mmap(&directory.0)? };
    assert_eq!(
        buffered.querier(0..21)?.label_names(&[])?,
        mapped.querier(0..21)?.label_names(&[])?
    );
    let mapped_query = mapped.querier(0..21)?;
    let mut selected = mapped_query.select_selector("query_metric{id=\"empty\"}")?;
    let series = selected.next().unwrap()?;
    assert_eq!(series.samples()?.count(), 3);
    drop((series, selected, mapped_query));
    drop(mapped);
    fs::remove_file(directory.0.join("00000000000000000000000001/index"))?;
    Ok(())
}

#[test]
fn duplicate_ulid_corrupt_blocks_preserve_all_errors_and_warnings() -> Result<()> {
    let directory = Directory::new();
    let shared_ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let first = directory.block("query", 1);
    let second = directory.block("query", 2);
    for dir in [&first, &second] {
        let mut meta: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.join("meta.json"))?)?;
        meta["ulid"] = shared_ulid.into();
        fs::write(dir.join("meta.json"), serde_json::to_vec(&meta)?)?;
        fs::remove_file(dir.join("index"))?;
    }

    // Without a replacing child, both corrupt directories must be reported.
    let error = Store::open(&directory.0).unwrap_err();
    match error.kind() {
        ErrorKind::CorruptedBlocks(errors) => {
            let paths: Vec<&Path> = errors.iter().map(|e| e.path.as_path()).collect();
            assert_eq!(paths, [first.as_path(), second.as_path()]);
        }
        other => panic!("expected CorruptedBlocks, got {other:?}"),
    }

    // With a loadable child superseding the shared ULID, both corrupt
    // directories must be recorded in open_warnings.
    let child = directory.block("query", 3);
    let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(child.join("meta.json"))?)?;
    meta["compaction"]["parents"] = serde_json::json!([{
        "ulid": shared_ulid,
        "minTime": 0,
        "maxTime": 21,
    }]);
    fs::write(child.join("meta.json"), serde_json::to_vec(&meta)?)?;

    let store = Store::open(&directory.0)?;
    assert_eq!(store.blocks().len(), 1);
    let warning_paths: Vec<&Path> = store
        .open_warnings()
        .iter()
        .map(|w| w.path.as_path())
        .collect();
    assert_eq!(warning_paths, [first.as_path(), second.as_path()]);
    Ok(())
}
