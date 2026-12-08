//! JSON and ULID decoding and opening acceptance compared with the pinned Go reader.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, BlockMeta, Result, SampleValue, Store, Tsdb};
use serde::Deserialize;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Deserialize)]
struct Case {
    size: u64,
    input: String,
    error: bool,
    open_error: bool,
    meta: Option<BlockMeta>,
}
struct Directory(PathBuf);
impl Directory {
    fn empty() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-metadata-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
    fn new() -> Result<Self> {
        let d = Self::empty()?;
        fs::create_dir(d.0.join("chunks"))?;
        let input = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
        for name in ["index", "tombstones", "chunks/000001"] {
            fs::copy(input.join(name), d.0.join(name))?;
        }
        Ok(d)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool) -> Result<()> {
    let dir = Directory::new()?;
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/metadata.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0; 3];
    for (i, line) in BufReader::new(decoder).lines().enumerate() {
        let c: Case = serde_json::from_str(&line?)?;
        let bytes: Vec<_> = c
            .input
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
            .collect();
        let meta = BlockMeta::from_json(&bytes);
        assert_eq!(
            meta.is_err(),
            c.error,
            "case {i}: {}: {meta:?}",
            String::from_utf8_lossy(&bytes)
        );
        if !c.error {
            assert_eq!(
                meta.as_ref().unwrap(),
                c.meta.as_ref().unwrap(),
                "case {i}: {}",
                String::from_utf8_lossy(&bytes)
            );
        }
        fs::write(dir.0.join("meta.json"), &bytes)?;
        #[cfg(feature = "mmap")]
        let block = if mapped {
            // SAFETY: The previous mapping is dropped before rewriting metadata; mapped files never change.
            unsafe { Block::open_mmap(&dir.0) }
        } else {
            Block::open(&dir.0)
        };
        #[cfg(not(feature = "mmap"))]
        let block = {
            let _ = mapped;
            Block::open(&dir.0)
        };
        assert_eq!(block.is_err(), c.open_error, "case {i}: {block:?}");
        if let Ok(block) = block {
            assert_eq!(block.meta(), c.meta.as_ref().unwrap());
            assert_eq!(block.size(), c.size, "case {i} size");
        }
        counts[0] += 1;
        counts[1] += usize::from(c.error);
        counts[2] += usize::from(c.open_error);
    }
    assert_eq!(counts, [4881, 615, 627]);
    Ok(())
}
#[test]
fn buffered_metadata_matches_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_metadata_matches_go() -> Result<()> {
    compare(true)
}

#[derive(Deserialize)]
struct Spec {
    dir: String,
    meta: String,
    damage: String,
    template: usize,
}
#[derive(Deserialize)]
struct Layout {
    head: bool,
    name: String,
    blocks: Vec<Spec>,
    error: bool,
    corrupted: Vec<String>,
    order: Vec<String>,
    ids: Vec<String>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Query {
    range: [i64; 2],
    series: Vec<Series>,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Series {
    labels: Vec<[String; 2]>,
    points: Vec<[String; 3]>,
}
enum Database {
    Store(Store),
    Tsdb(Box<Tsdb>),
}
impl Database {
    fn store(&self) -> &Store {
        match self {
            Self::Store(s) => s,
            Self::Tsdb(s) => s.store(),
        }
    }
    fn series(&self, range: std::ops::Range<i64>) -> Result<Vec<Series>> {
        macro_rules! read {
            ($query:expr) => {{
                $query
                    .select(&[])?
                    .map(|s| {
                        let s = s?;
                        let labels = s
                            .labels()
                            .iter()
                            .map(|l| [l.name.into(), l.value.into()])
                            .collect();
                        let points = s
                            .samples()?
                            .map(|p| {
                                let p = p?;
                                let SampleValue::Float(v) = p.value else {
                                    panic!("Go fixture has only floats")
                                };
                                Ok([
                                    p.timestamp.to_string(),
                                    p.start_timestamp.unwrap_or(0).to_string(),
                                    format!("{:016x}", v.to_bits()),
                                ])
                            })
                            .collect::<Result<_>>()?;
                        Ok(Series { labels, points })
                    })
                    .collect()
            }};
        }
        match self {
            Self::Store(s) => read!(s.querier(range)?),
            Self::Tsdb(s) => read!(s.querier(range)?),
        }
    }
}
fn snapshot(path: &Path) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>> {
    let mut out = std::collections::BTreeMap::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            out.extend(snapshot(&entry.path())?);
        } else {
            out.insert(entry.path(), fs::read(entry.path())?);
        }
    }
    Ok(out)
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare_layouts(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/metadata-store.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0; 4];
    let mut expected = [83, 4, 616, 2916];
    let mut skipped = 0;
    'layouts: for (i, line) in BufReader::new(decoder).lines().enumerate() {
        let c: Layout = serde_json::from_str(&line?)?;
        let dir = Directory::empty()?;
        for b in &c.blocks {
            let dst = dir.0.join(&b.dir);
            if dst.try_exists()? {
                assert_eq!(c.name, "same-directory-identity");
                assert!(!c.head && !c.error);
                // This layout requires distinct names differing only by case.
                eprintln!("skipping {}: filesystem folds directory case", c.name);
                skipped += 1;
                expected[0] -= 1;
                expected[2] -= 2 * c.queries.len();
                expected[3] -= 2 * c
                    .queries
                    .iter()
                    .flat_map(|q| &q.series)
                    .map(|s| s.points.len())
                    .sum::<usize>();
                continue 'layouts;
            }
            fs::create_dir_all(dst.join("chunks"))?;
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/block-order/blocks")
                .join(format!("{:026}", b.template));
            for name in ["index", "chunks/000001"] {
                fs::copy(src.join(name), dst.join(name))?;
            }
            fs::write(dst.join("meta.json"), &b.meta)?;
            match b.damage.as_str() {
                "index" => fs::write(dst.join("index"), [0])?,
                "chunks" => fs::write(dst.join("chunks/000001"), [0])?,
                "" => {}
                _ => panic!("unknown damage"),
            }
        }
        if c.head {
            fs::create_dir(dir.0.join("wal"))?;
            fs::copy(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../testdata/tsdb/block-eligibility/wal/00000000"),
                dir.0.join("wal/00000000"),
            )?;
        }
        let before = snapshot(&dir.0)?;
        for tsdb in [false, true] {
            #[cfg(feature = "mmap")]
            let db = if mapped {
                // SAFETY: Input files remain immutable until each database is dropped.
                unsafe {
                    if tsdb {
                        Tsdb::open_mmap(&dir.0).map(Box::new).map(Database::Tsdb)
                    } else {
                        Store::open_mmap(&dir.0).map(Database::Store)
                    }
                }
            } else if tsdb {
                Tsdb::open(&dir.0).map(Box::new).map(Database::Tsdb)
            } else {
                Store::open(&dir.0).map(Database::Store)
            };
            #[cfg(not(feature = "mmap"))]
            let db = {
                let _ = mapped;
                if tsdb {
                    Tsdb::open(&dir.0).map(Box::new).map(Database::Tsdb)
                } else {
                    Store::open(&dir.0).map(Database::Store)
                }
            };
            assert_eq!(
                db.is_err(),
                c.error,
                "layout {i} {} tsdb={tsdb}: {:?}",
                c.name,
                db.as_ref().err()
            );
            match db.as_ref().map_err(|e| e.kind()) {
                Err(ErrorKind::CorruptedBlocks(errors)) => {
                    let mut ids = errors
                        .iter()
                        .map(|e| {
                            BlockMeta::from_json(&fs::read(e.path.join("meta.json"))?)
                                .map(|m| m.ulid)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    // Go keys corruption errors by ULID, so directories sharing
                    // one keep a single error. Rust keeps one per directory;
                    // compare the set of ULIDs and require distinct paths.
                    let mut paths = errors.iter().map(|e| &e.path).collect::<Vec<_>>();
                    paths.sort();
                    paths.dedup();
                    assert_eq!(paths.len(), errors.len(), "layout {i}: duplicate paths");
                    ids.sort();
                    ids.dedup();
                    assert_eq!(ids, c.corrupted, "layout {i}");
                    counts[1] += 1;
                }
                Err(e) => panic!("unexpected layout {i} error: {e}"),
                Ok(db) => {
                    let blocks = db.store().blocks();
                    assert_eq!(
                        blocks
                            .iter()
                            .map(|b| b.path().file_name().unwrap().to_str().unwrap())
                            .collect::<Vec<_>>(),
                        c.order,
                        "layout {i}"
                    );
                    assert_eq!(
                        blocks
                            .iter()
                            .map(|b| b.meta().ulid.as_str())
                            .collect::<Vec<_>>(),
                        c.ids,
                        "layout {i}"
                    );
                    for q in c.queries.iter().filter(|_| tsdb || !c.head) {
                        assert_eq!(
                            db.series(q.range[0]..q.range[1])?,
                            q.series,
                            "layout {i}, range {:?}",
                            q.range
                        );
                        counts[2] += 1;
                        counts[3] += q.series.iter().map(|s| s.points.len()).sum::<usize>();
                    }
                }
            }
            drop(db);
            assert_eq!(snapshot(&dir.0)?, before, "layout {i} changed input files");
        }
        counts[0] += 1;
    }
    assert!(skipped <= 1);
    assert_eq!(counts, expected);
    Ok(())
}
#[test]
fn buffered_metadata_layouts_match_go() -> Result<()> {
    compare_layouts(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_metadata_layouts_match_go() -> Result<()> {
    compare_layouts(true)
}
