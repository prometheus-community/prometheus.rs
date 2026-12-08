//! Opening acceptance, error classes and deferred payloads compared with actual Go OpenBlock.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, Error, Result};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Case {
    name: String,
    files: BTreeMap<String, String>,
    dirs: Vec<String>,
    error: String,
    size: u64,
    chunks: Vec<Chunk>,
}
#[derive(Deserialize)]
struct Chunk {
    #[serde(rename = "ref")]
    reference: u64,
    error: bool,
    encoding: u8,
    hex: String,
}
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
struct Directory(PathBuf);
impl Directory {
    fn new(c: &Case) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-block-open-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for dir in &c.dirs {
            fs::create_dir_all(result.0.join(dir))?;
        }
        for (name, hex) in &c.files {
            let path = result.0.join(name);
            fs::create_dir_all(path.parent().unwrap())?;
            fs::write(path, unhex(hex))?;
        }
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn snapshot(path: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
    let mut out = BTreeMap::new();
    for e in fs::read_dir(path)? {
        let e = e?;
        if e.file_type()?.is_dir() {
            out.extend(snapshot(&e.path())?);
        } else {
            out.insert(e.path(), fs::read(e.path())?);
        }
    }
    Ok(out)
}
fn class(error: &Error) -> &'static str {
    match error.kind() {
        ErrorKind::Io(_) => "io",
        ErrorKind::Json(_) => "json",
        ErrorKind::UnexpectedEof => "short",
        ErrorKind::ChecksumMismatch => "checksum",
        ErrorKind::UnsupportedVersion { format, .. } => match *format {
            "metadata" => "metadata-version",
            "index" => "index-version",
            "chunk segment" => "segment-version",
            "tombstones" => "tombstones-version",
            _ => panic!("{error}"),
        },
        ErrorKind::InvalidData(reason) => match *reason {
            "chunk segment magic" => "segment-magic",
            "invalid index magic" => "index-magic",
            "tombstones magic" => "tombstones-magic",
            _ => panic!("{error}"),
        },
        _ => panic!("{error}"),
    }
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/block-open.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0; 4];
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let dir = Directory::new(&c)?;
        let before = snapshot(&dir.0)?;
        #[cfg(feature = "mmap")]
        let block = if mapped {
            // SAFETY: These private input files remain immutable until the block drops.
            unsafe { Block::open_mmap(&dir.0) }
        } else {
            Block::open(&dir.0)
        };
        #[cfg(not(feature = "mmap"))]
        let block = {
            let _ = mapped;
            Block::open(&dir.0)
        };
        assert_eq!(
            block.as_ref().err().map_or("", class),
            c.error,
            "{}: {:?}",
            c.name,
            block.as_ref().err()
        );
        match block {
            Err(_) => counts[1] += 1,
            Ok(block) => {
                assert_eq!(block.size(), c.size, "{} size", c.name);
                let refs = block
                    .index()
                    .series()
                    .map(|s| s.map(|s| s.chunks))
                    .collect::<Result<Vec<_>>>()?
                    .into_iter()
                    .flatten()
                    .map(|c| c.reference)
                    .collect::<Vec<_>>();
                for e in &c.chunks {
                    let reference = *refs
                        .iter()
                        .find(|r| r.get() == e.reference)
                        .expect("Go probe is indexed");
                    let chunk = block.chunk(reference);
                    assert_eq!(chunk.is_err(), e.error, "{} chunk {}", c.name, e.reference);
                    if let Ok(chunk) = chunk {
                        assert_eq!(chunk.encoding(), e.encoding, "{}", c.name);
                        assert_eq!(chunk.bytes(), unhex(&e.hex), "{}", c.name);
                    } else {
                        counts[3] += 1;
                    }
                    counts[2] += 1;
                }
            }
        }
        assert_eq!(snapshot(&dir.0)?, before, "{} modified files", c.name);
        // Opening failures must release mappings and file handles too.
        fs::remove_dir_all(&dir.0)?;
        counts[0] += 1;
    }
    assert_eq!(counts, [593, 574, 19, 6]);
    Ok(())
}
#[test]
fn buffered_block_open_matches_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_block_open_matches_go() -> Result<()> {
    compare(true)
}
