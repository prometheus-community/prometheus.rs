//! Exact persisted payloads and header counts from the Go chunk reader.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, EncodedChunk, Result};
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};
#[derive(Deserialize)]
struct Expected {
    source: String,
    reference: u64,
    encoding: u8,
    hex: String,
    count: usize,
}
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let cases: Vec<Expected> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/encoded-chunks.json"))?;
    let mut grouped: BTreeMap<&str, Vec<&Expected>> = BTreeMap::new();
    for e in &cases {
        grouped.entry(&e.source).or_default().push(e);
    }
    assert_eq!(grouped.len(), 7);
    for (source, entries) in grouped {
        if source.is_empty() {
            assert_eq!(entries.len(), 30);
            for e in entries {
                let bytes = unhex(&e.hex);
                let pointer = bytes.as_ptr();
                let chunk = EncodedChunk::from_bytes(e.encoding, bytes)?;
                assert_eq!(chunk.bytes().as_ptr(), pointer);
                assert_eq!(chunk.num_samples(), e.count);
                assert_eq!(chunk.into_owned().bytes().as_ptr(), pointer);
            }
            continue;
        }
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb")
            .join(source);
        #[cfg(feature = "mmap")]
        let block = if mapped {
            // SAFETY: Fixture files remain unchanged for the lifetime of the block.
            unsafe { Block::open_mmap(&path)? }
        } else {
            Block::open(&path)?
        };
        #[cfg(not(feature = "mmap"))]
        let block = {
            assert!(!mapped);
            Block::open(&path)?
        };
        let metadata = block
            .index()
            .series()
            .map(|s| s.map(|s| s.chunks))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(metadata.len(), entries.len(), "{source}");
        let mut detached = Vec::new();
        for (m, e) in metadata.into_iter().zip(entries) {
            assert_eq!(m.reference.get(), e.reference);
            let chunk = block.chunk(m.reference)?;
            assert_eq!(chunk.encoding(), e.encoding);
            assert_eq!(chunk.bytes(), unhex(&e.hex));
            assert_eq!(chunk.num_samples(), e.count);
            if mapped {
                assert_eq!(
                    chunk.bytes().as_ptr(),
                    block.chunk(m.reference)?.bytes().as_ptr()
                );
            }
            assert_eq!(chunk.samples()?.collect::<Result<Vec<_>>>()?.len(), e.count);
            detached.push((chunk.into_owned(), e));
        }
        drop(block);
        for (chunk, e) in detached {
            assert_eq!(chunk.bytes(), unhex(&e.hex));
            let mut decoder = chunk.into_samples()?;
            if e.count > 0 {
                assert!(decoder.next().unwrap().is_ok());
            }
            let remaining = decoder.into_owned().collect::<Result<Vec<_>>>()?;
            assert_eq!(remaining.len(), e.count.saturating_sub(1));
        }
    }
    Ok(())
}
#[test]
fn buffered_encoded_chunks_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_encoded_chunks_match_go() -> Result<()> {
    run(true)
}
#[test]
fn malformed_headers_fail_early_and_truncated_bodies_fail_once() -> Result<()> {
    for encoding in 1..=6 {
        let length = if encoding == 1 { 2 } else { 3 };
        for n in 0..length {
            assert!(matches!(
                (EncodedChunk::new(encoding, &vec![0; n]))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
        let mut bytes = vec![0; length];
        bytes[1] = 1;
        let c = EncodedChunk::from_bytes(encoding, bytes)?;
        assert_eq!(c.num_samples(), 1);
        let mut samples = c.into_samples()?;
        assert!(samples.next().unwrap().is_err());
        assert!(samples.next().is_none());
        assert!(samples.into_owned().next().is_none());
    }
    for encoding in [0, 7, 255] {
        assert!(
            matches!((EncodedChunk::new(encoding,&[0;3])).as_ref().map_err(|e| e.kind()),Err(ErrorKind::UnsupportedEncoding(e)) if *e==encoding)
        );
    }
    Ok(())
}
