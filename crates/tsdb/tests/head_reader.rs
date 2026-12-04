//! Physical payloads compared with Go's head reader and OOO disk mapper.
use prometheus_tsdb::{FloatChunkEncoding, ReplayOptions, Result, Tsdb};
use serde::Deserialize;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    count: usize,
    encoding: u8,
    hex: String,
    ooo: bool,
}
#[derive(Deserialize)]
struct Series {
    labels: Vec<(String, String)>,
    chunks: Vec<Chunk>,
}
#[derive(Deserialize)]
struct Case {
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    series: Vec<Series>,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-reader-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let dir = Self(path);
        fn copy(from: &Path, to: &Path) -> Result<()> {
            for entry in fs::read_dir(from)? {
                let entry = entry?;
                let dest = to.join(entry.file_name());
                if entry.file_type()?.is_dir() {
                    fs::create_dir(&dest)?;
                    copy(&entry.path(), &dest)?;
                } else {
                    fs::copy(entry.path(), dest)?;
                }
            }
            Ok(())
        }
        copy(source, &dir.0)?;
        Ok(dir)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn verify(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-reader.jsonl.zst")[..],
    )
    .unwrap();
    let mut chunks = 0;
    let mut samples = 0;
    for line in BufReader::new(decoder).lines() {
        let case: Case = serde_json::from_str(&line?)?;
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb")
            .join(&case.input)
            .join("input");
        let dir = Directory::copy(&root)?;
        let options = ReplayOptions {
            samples_per_chunk: case.target,
            chunk_range_ms: case.range,
            float_chunk_encoding: if case.encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            },
            store_histogram_start_timestamps: case.st,
            out_of_order_cap_max: case.cap,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // SAFETY: This private copy is unchanged until the database drops.
            unsafe { Tsdb::open_mmap_with_options(&dir.0, options)? }
        } else {
            Tsdb::open_with_options(&dir.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            assert!(!mapped);
            Tsdb::open_with_options(&dir.0, options)?
        };
        let actual: Vec<_> = db.head_reader().series().collect();
        assert_eq!(actual.len(), case.series.len(), "{}", case.input);
        for (series, expected) in actual.into_iter().zip(case.series) {
            let labels: Vec<_> = series
                .labels()
                .map(|l| (l.name.to_owned(), l.value.to_owned()))
                .collect();
            assert_eq!(labels, expected.labels);
            let physical: Vec<_> = series.chunks().collect();
            assert_eq!(physical.len(), expected.chunks.len(), "{labels:?}");
            for (index, (view, expected)) in physical.into_iter().zip(expected.chunks).enumerate() {
                assert_eq!(
                    view.time_range(),
                    expected.min..=expected.max,
                    "{labels:?} chunk {index}"
                );
                assert_eq!(view.is_out_of_order(), expected.ooo);
                assert_eq!(view.encoding(), expected.encoding);
                assert!(!view.is_persisted());
                assert_eq!(view.min_valid_time(), i64::MIN);
                let payload = view.encoded()?;
                assert_eq!(payload.num_samples(), expected.count);
                samples += expected.count;
                let expected_bytes: Vec<_> = expected
                    .hex
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|s| u8::from_str_radix(std::str::from_utf8(s).unwrap(), 16).unwrap())
                    .collect();
                let mismatch = payload
                    .bytes()
                    .iter()
                    .zip(&expected_bytes)
                    .position(|(a, b)| a != b);
                assert!(
                    mismatch.is_none() && payload.bytes().len() == expected_bytes.len(),
                    "{} {labels:?} chunk {index} st={} cap={} range={} encoding={} mismatch={mismatch:?} lengths={}/{} headers={:?}/{:?}",
                    case.input,
                    case.st,
                    case.cap,
                    case.range,
                    case.encoding,
                    payload.bytes().len(),
                    expected_bytes.len(),
                    &payload.bytes()[..3.min(payload.bytes().len())],
                    &expected_bytes[..3.min(expected_bytes.len())]
                );
                assert_eq!(
                    payload
                        .samples()?
                        .try_fold(0, |count, sample| sample.map(|_| count + 1))?,
                    expected.count
                );
                chunks += 1;
            }
        }
    }
    assert_eq!((chunks, samples), (71_516, 279_376));
    Ok(())
}

#[test]
fn physical_head_payloads_match_go() -> Result<()> {
    verify(false)
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn physical_head_payloads_match_go_mmap() -> Result<()> {
    verify(true)
}

#[test]
fn persisted_payloads_read_from_snapshot_and_survive_as_owned() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tsdb/st");
    let dir = Directory::copy(&root)?;
    let db = Tsdb::open(&dir.0)?;
    let mut retained = Vec::new();
    let mut tombstones = 0;
    for series in db.head_reader().series() {
        tombstones += series.tombstones().len();
        for view in series.chunks().filter(|c| c.is_persisted()) {
            let first = view.encoded()?;
            let second = view.encoded()?;
            assert_eq!(first.bytes(), second.bytes());
            retained.push(first.into_owned());
        }
    }
    assert!(!retained.is_empty());
    assert!(tombstones > 0);
    drop(db);
    for payload in retained {
        let samples = payload.samples()?.collect::<Result<Vec<_>>>()?;
        assert_eq!(samples.len(), payload.num_samples());
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_persisted_payloads_borrow_snapshot_zero_copy() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tsdb/st");
    let dir = Directory::copy(&root)?;
    // SAFETY: The private fixture copy remains unchanged until the database drops.
    let db = unsafe { Tsdb::open_mmap(&dir.0)? };
    let mut count = 0;
    for series in db.head_reader().series() {
        for view in series.chunks().filter(|c| c.is_persisted()) {
            let first = view.encoded()?;
            let second = view.encoded()?;
            assert_eq!(first.bytes().as_ptr(), second.bytes().as_ptr());
            count += 1;
        }
    }
    assert!(count > 0);
    Ok(())
}
