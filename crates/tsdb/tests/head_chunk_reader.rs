//! Direct Go head chunk reference lookup, including range eligibility and OOO.
use prometheus_tsdb::{FloatChunkEncoding, HeadChunkRef, ReplayOptions, Result, Tsdb};
use serde::Deserialize;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Payload {
    encoding: u8,
    count: usize,
    hex: String,
    max: i64,
}
#[derive(Deserialize)]
struct Lookup {
    r#ref: u64,
    results: Vec<i64>,
}
#[derive(Deserialize)]
struct Case {
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    windows: Vec<Option<[i64; 2]>>,
    payloads: Vec<Payload>,
    lookups: Vec<Lookup>,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-chunk-reader-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        fn copy(a: &Path, b: &Path) -> Result<()> {
            for e in fs::read_dir(a)? {
                let e = e?;
                let dst = b.join(e.file_name());
                if e.file_type()?.is_dir() {
                    fs::create_dir(&dst)?;
                    copy(&e.path(), &dst)?;
                } else {
                    fs::copy(e.path(), dst)?;
                }
            }
            Ok(())
        }
        copy(source, &result.0)?;
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
        .collect()
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-chunk-reader.jsonl.zst")[..],
    )
    .unwrap();
    let mut count = 0;
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let directory = Directory::copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(&c.input),
        )?;
        let options = ReplayOptions {
            store_histogram_start_timestamps: c.st,
            chunk_range_ms: c.range,
            samples_per_chunk: c.target,
            float_chunk_encoding: if c.encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            },
            out_of_order_cap_max: c.cap,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // SAFETY: The private fixture copy remains unchanged until the database drops.
            unsafe { Tsdb::open_mmap_with_options(&directory.0, options)? }
        } else {
            Tsdb::open_with_options(&directory.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            assert!(!mapped);
            Tsdb::open_with_options(&directory.0, options)?
        };
        let reader = db.head_reader().chunks();
        let payloads: Vec<_> = c.payloads.iter().map(|p| unhex(&p.hex)).collect();
        for lookup in &c.lookups {
            let reference = HeadChunkRef::from_raw(lookup.r#ref);
            for (window, expected) in c.windows.iter().zip(&lookup.results) {
                let r = match window {
                    None => reader,
                    Some([a, b]) => reader.with_range(*a..*b)?,
                };
                let actual = r.chunk(reference);
                if *expected < 0 {
                    assert!(
                        actual.is_none(),
                        "{} ref {} window {window:?} Go status {expected}",
                        c.input,
                        lookup.r#ref
                    );
                    continue;
                }
                let view = actual.unwrap_or_else(|| {
                    panic!("{} ref {} window {window:?} missing", c.input, lookup.r#ref)
                });
                let p = &c.payloads[*expected as usize];
                assert_eq!(view.encoding(), p.encoding);
                assert_eq!(
                    *view.time_range().end(),
                    p.max,
                    "{} ref {} max",
                    c.input,
                    lookup.r#ref
                );
                assert_eq!(view.is_out_of_order(), reference.is_out_of_order());
                let chunk = view.encoded()?;
                assert_eq!(chunk.num_samples(), p.count);
                assert_eq!(
                    chunk.bytes(),
                    payloads[*expected as usize],
                    "{} ref {} window {window:?}",
                    c.input,
                    lookup.r#ref
                );
                if view.is_persisted() && mapped {
                    assert_eq!(chunk.bytes().as_ptr(), view.encoded()?.bytes().as_ptr());
                }
            }
        }
        for reference in db.head_reader().index().all_postings() {
            for meta in db.head_reader().index().series(reference).unwrap().chunks() {
                let meta = meta?;
                assert!(reader.chunk(meta.reference).is_some());
                // Go's maxt = MaxInt64 - 1 excludes every physical chunk.
                assert!(
                    reader
                        .with_range(i64::MAX..i64::MAX)?
                        .chunk(meta.reference)
                        .is_none()
                );
            }
        }
        // Reversed windows are accepted, as in Go; see the empty-range oracle.
        reader.with_range(std::ops::Range { start: 2, end: 1 })?;
        count += 1;
    }
    assert_eq!(count, 48);
    Ok(())
}
#[test]
fn buffered_chunk_references_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_chunk_references_match_go() -> Result<()> {
    run(true)
}
