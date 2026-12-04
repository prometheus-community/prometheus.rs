//! Exact chunk selection, trimming and encoded bytes from Go's block querier.

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, CancellationToken, Matcher, QueryOptions, Result, SelectHints, Shard,
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader},
    path::Path,
};

#[derive(Deserialize)]
struct Query {
    source: String,
    start: i64,
    end: i64,
    #[serde(rename = "override")]
    override_range: bool,
    untrimmed: bool,
    series_only: bool,
    shard_count: u64,
    shard_index: u64,
    limit: usize,
    matcher: String,
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    labels: BTreeMap<String, String>,
    chunks: Vec<Chunk>,
    error: bool,
}
#[derive(Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
    count: usize,
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[allow(unsafe_code)]
fn compare(mapped: bool) -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb");
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        include_bytes!("../../../testdata/tsdb/block-chunk-query.jsonl.zst").as_slice(),
    )
    .unwrap();
    let mut current_source = String::new();
    let mut block = None;
    let mut totals = [0usize; 4];
    for line in BufReader::new(decoder).lines() {
        let case: Query = serde_json::from_str(&line?)?;
        if current_source != case.source {
            current_source = case.source.clone();
            #[cfg(feature = "mmap")]
            let opened = if mapped {
                // SAFETY: Checked-in files remain immutable throughout this test.
                unsafe { Block::open_mmap(root.join(&case.source))? }
            } else {
                Block::open(root.join(&case.source))?
            };
            #[cfg(not(feature = "mmap"))]
            let opened = {
                assert!(!mapped);
                Block::open(root.join(&case.source))?
            };
            block = Some(opened);
        }
        let block = block.as_ref().unwrap();
        let query = block.querier(if case.override_range {
            0..1
        } else {
            case.start..case.end
        })?;
        let hints = SelectHints {
            range: case.override_range.then_some(case.start..case.end),
            disable_trimming: case.untrimmed,
            series_only: case.series_only,
            shard: if case.shard_count == 0 {
                None
            } else {
                Some(Shard::new(case.shard_index, case.shard_count)?)
            },
            limit: case.limit,
        };
        let matchers = if case.matcher.is_empty() {
            vec![]
        } else {
            vec![Matcher::regex("__name__", &case.matcher)?]
        };
        let mut selected = query.select_series_with_hints(&matchers, hints)?;
        for expected in case.series {
            let handle = selected
                .next()
                .unwrap_or_else(|| panic!("Go selected a series in case {}", totals[0]))?;
            let labels: BTreeMap<_, _> = handle
                .labels()
                .iter()
                .map(|l| (l.name.to_owned(), l.value.to_owned()))
                .collect();
            assert_eq!(labels, expected.labels, "case {}", totals[0]);
            let mut chunks = handle.chunks()?;
            for c in expected.chunks {
                let actual = chunks.next().expect("Go returned a chunk")?;
                assert_eq!(
                    (
                        actual.min_time,
                        actual.max_time,
                        actual.chunk.encoding(),
                        actual.chunk.num_samples()
                    ),
                    (c.min, c.max, c.encoding, c.count),
                    "case {} {labels:?}",
                    totals[0]
                );
                assert_eq!(
                    hex(actual.chunk.bytes()),
                    c.hex,
                    "case {} {labels:?}",
                    totals[0]
                );
                totals[2] += 1;
            }
            if expected.error {
                assert!(chunks.next().unwrap().is_err(), "case {}", totals[0]);
                totals[3] += 1;
            }
            assert!(chunks.next().is_none(), "case {} {labels:?}", totals[0]);
            assert!(chunks.next().is_none());
            totals[1] += 1;
        }
        assert!(selected.next().is_none(), "case {}", totals[0]);
        totals[0] += 1;
    }
    assert_eq!(totals, [3480, 47082, 28545, 440]);
    Ok(())
}
#[test]
fn buffered_block_chunks_match_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_block_chunks_match_go() -> Result<()> {
    compare(true)
}

fn block() -> Result<Block> {
    Block::open(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/tsdb/xor"
    ))
}

#[test]
fn chunk_quotas_are_atomic_shared_and_iterators_fuse() -> Result<()> {
    let block = block()?;
    let series = block
        .index()
        .series()
        .find_map(|s| {
            let s = s.unwrap();
            (block.tombstones().get(s.reference).is_empty()
                && block.chunk(s.chunks[0].reference).unwrap().num_samples() > 1)
                .then_some(s)
        })
        .unwrap();
    let source = block.chunk(series.chunks[0].reference)?;
    let count = source.num_samples();
    assert!(count > 1);
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_samples: Some(count - 1),
            ..Default::default()
        });
    let mut chunks = query.chunks(series.reference)?;
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            ..
        }))
    ));
    assert!(chunks.next().is_none());
    // A rejected chunk consumes no quota; sample iteration shares the allowance.
    let mut samples = query.samples(series.reference)?;
    assert_eq!(
        samples
            .by_ref()
            .take(count - 1)
            .collect::<Result<Vec<_>>>()?
            .len(),
        count - 1
    );
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            ..
        }))
    ));
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_samples: Some(count),
            ..Default::default()
        });
    assert_eq!(
        query
            .chunks(series.reference)?
            .next()
            .unwrap()?
            .chunk
            .num_samples(),
        count
    );
    assert!(matches!(
        (query.samples(series.reference)?.next())
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            ..
        }))
    ));
    let token = CancellationToken::new();
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            cancellation: token.clone(),
            ..Default::default()
        });
    let mut chunks = query.chunks(series.reference)?;
    token.cancel();
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(chunks.next().is_none());
    assert!(matches!(
        (query.chunks(series.reference))
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    Ok(())
}

#[test]
fn decoder_and_recoding_reservations_release_after_completion_and_errors() -> Result<()> {
    let block = block()?;
    let series = block
        .index()
        .series()
        .find_map(|s| {
            let s = s.unwrap();
            (block.tombstones().get(s.reference).is_empty()
                && block.chunk(s.chunks[0].reference).unwrap().num_samples() > 1)
                .then_some(s)
        })
        .unwrap();
    let query = block
        .querier(series.chunks[0].min_time + 1..series.chunks[0].max_time)?
        .with_options(QueryOptions {
            max_memory_bytes: Some(100_000),
            ..Default::default()
        });
    for _ in 0..100 {
        let mut chunks = query.chunks(series.reference)?;
        let retained = chunks.by_ref().collect::<Result<Vec<_>>>()?;
        assert!(chunks.next().is_none());
        assert!(!retained.is_empty());
    }
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_chunk_bytes: Some(0),
            ..Default::default()
        });
    for _ in 0..20 {
        let mut chunks = query.chunks(series.reference)?;
        assert!(matches!(
            chunks
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                limit: 0
            }))
        ));
        assert!(chunks.next().is_none());
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn intact_mapped_chunks_borrow_and_recoded_outputs_detach() -> Result<()> {
    // SAFETY: Checked-in files remain unchanged throughout the test.
    let block = unsafe {
        Block::open_mmap(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../testdata/tsdb/xor"
        ))?
    };
    let series = block
        .index()
        .series()
        .find_map(|s| {
            let s = s.unwrap();
            (block.tombstones().get(s.reference).is_empty()
                && block.chunk(s.chunks[0].reference).unwrap().num_samples() > 1)
                .then_some(s)
        })
        .unwrap();
    let mut chunks = block.chunks(series.reference, i64::MIN..i64::MAX)?;
    let unchanged = chunks.next().unwrap()?;
    assert_eq!(
        unchanged.chunk.bytes().as_ptr(),
        block.chunk(series.chunks[0].reference)?.bytes().as_ptr()
    );
    let filtered = block
        .chunks(series.reference, unchanged.min_time + 1..unchanged.max_time)?
        .next()
        .unwrap()?;
    assert_ne!(
        filtered.chunk.bytes().as_ptr(),
        unchanged.chunk.bytes().as_ptr()
    );
    let detached = filtered.chunk.into_owned();
    let expected_count = detached.num_samples();
    drop(chunks);
    drop(unchanged);
    drop(block);
    assert_eq!(
        detached.into_samples()?.collect::<Result<Vec<_>>>()?.len(),
        expected_count
    );
    Ok(())
}

#[test]
fn payload_failures_are_lazy_and_unaffected_chunks_do_not_decode() -> Result<()> {
    use std::fs;
    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let path = std::env::temp_dir().join(format!("tsdb-rs-chunk-errors-{}", std::process::id()));
    fs::create_dir(&path)?;
    let temp = Temp(path);
    fs::create_dir(temp.0.join("chunks"))?;
    for name in ["index", "meta.json", "tombstones", "chunks/000001"] {
        fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/xor")
                .join(name),
            temp.0.join(name),
        )?;
    }
    let original = Block::open(&temp.0)?;
    let series = original
        .index()
        .series()
        .find_map(|s| {
            let s = s.unwrap();
            original
                .tombstones()
                .get(s.reference)
                .is_empty()
                .then_some(s)
        })
        .unwrap();
    let reference = series.reference;
    let meta = series.chunks[0];
    let segment = temp.0.join("chunks/000001");
    let mut data = fs::read(&segment)?;
    let mut offset = (meta.reference.get() & 0xffff_ffff) as usize;
    let mut length = 0usize;
    let mut shift = 0;
    loop {
        let byte = data[offset];
        offset += 1;
        length |= usize::from(byte & 127) << shift;
        shift += 7;
        if byte < 128 {
            break;
        }
    }
    // Inflate the header count, keeping framing and CRC valid. No body is added.
    data[offset + 1..offset + 3].copy_from_slice(&u16::MAX.to_be_bytes());
    let mut crc = !0u32;
    for &byte in &data[offset..offset + 1 + length] {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    data[offset + 1 + length..offset + 5 + length].copy_from_slice(&(!crc).to_be_bytes());
    fs::write(&segment, &data)?;
    drop(series);
    drop(original);
    let block = Block::open(&temp.0)?;
    let intact = block
        .chunks(reference, i64::MIN..i64::MAX)?
        .next()
        .unwrap()?;
    assert_eq!(intact.chunk.num_samples(), u16::MAX as usize);
    assert!(intact.chunk.samples()?.collect::<Result<Vec<_>>>().is_err());
    let mut filtered = block.chunks(reference, meta.min_time + 1..meta.max_time)?;
    assert!(filtered.next().unwrap().is_err());
    assert!(filtered.next().is_none());
    assert!(
        block
            .chunks(reference, i64::MAX..i64::MAX)?
            .next()
            .is_none()
    );
    // A reversed range straddling the chunk trims it, so Go re-encodes and fails lazily.
    let mut reversed = block.chunks(reference, meta.max_time..meta.min_time + 1)?;
    assert!(reversed.next().unwrap().is_err());
    assert!(reversed.next().is_none());
    // Invalid CRC is discovered on iteration, even without decoding samples.
    data[offset + 1] ^= 1;
    fs::write(&segment, &data)?;
    let query = block.querier(i64::MIN..i64::MAX)?;
    let mut chunks = query.chunks(reference)?;
    assert!(chunks.next().unwrap().is_err());
    assert!(chunks.next().is_none());
    Ok(())
}
