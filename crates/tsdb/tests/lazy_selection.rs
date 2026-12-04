//! Deferred metadata errors compared with the pinned Go merged querier.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, Result, SelectHints, Store, Tsdb};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Debug, Deserialize)]
struct Case {
    source: String,
    corrupt: String,
    offset: usize,
    end: i64,
    limit: usize,
    ids: Vec<String>,
    error: bool,
}
fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(name)
}

struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-lazy-selection-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fn copy(source: &Path, target: &Path) {
            fs::create_dir(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                let target = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target);
                } else {
                    fs::copy(entry.path(), target).unwrap();
                }
            }
        }
        copy(source, &path);
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn directory(case: &Case) -> Directory {
    let root = Directory::copy(&fixture("query"));
    let first = root.0.join("00000000000000000000000003");
    fs::create_dir(&first).unwrap();
    for name in ["index", "meta.json", "chunks", "tombstones"] {
        let from = root.0.join(name);
        if from.exists() {
            fs::rename(from, first.join(name)).unwrap();
        }
    }
    let other = Directory::copy(&fixture("query"));
    let second = root.0.join("00000000000000000000000004");
    fs::rename(&other.0, &second).unwrap();
    let path = second.join("meta.json");
    let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    meta["ulid"] = "00000000000000000000000004".into();
    fs::write(path, serde_json::to_vec(&meta).unwrap()).unwrap();
    for block in [first, second] {
        let path = block.join("index");
        let mut bytes = fs::read(&path).unwrap();
        bytes[case.offset] ^= 1;
        fs::write(path, bytes).unwrap();
    }
    root
}
macro_rules! check {
    ($reader:expr,$method:ident,$case:expr) => {{
        let case = $case;
        let query = $reader.querier(0..case.end)?;
        for series_only in [false, true] {
            let mut selected = query.$method(
                &[],
                SelectHints {
                    limit: case.limit,
                    series_only,
                    ..Default::default()
                },
            )?;
            let mut ids = Vec::new();
            let mut error = false;
            for result in selected.by_ref() {
                match result.as_ref().map_err(|e| e.kind()) {
                    Ok(series) => ids.push(
                        series
                            .labels()
                            .iter()
                            .find(|l| l.name == "id")
                            .unwrap()
                            .value
                            .to_owned(),
                    ),
                    Err(ErrorKind::ChecksumMismatch) => {
                        error = true;
                        break;
                    }
                    Err(other) => panic!("unexpected error {other:?}"),
                }
            }
            assert_eq!(ids, case.ids, "{case:?}");
            assert_eq!(error, case.error, "{case:?}");
            assert!(selected.next().is_none(), "{case:?}");
            assert!(selected.next().is_none());
            assert_eq!(selected.size_hint(), (0, Some(0)));
        }
    }};
}
#[test]
fn corrupt_metadata_fails_only_when_go_advances_to_it() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_corrupt_metadata_matches_go() -> Result<()> {
    run(true)
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/lazy-selection.json"))?;
    assert_eq!(cases.len(), 48);
    for case in &cases {
        assert!(matches!(case.corrupt.as_str(), "empty" | "value"));
        let dir = directory(case);
        match case.source.as_str() {
            "block" => {
                let path = dir.0.join("00000000000000000000000003");
                #[cfg(feature = "mmap")]
                let block = if mapped {
                    unsafe { Block::open_mmap(&path)? }
                } else {
                    Block::open(&path)?
                };
                #[cfg(not(feature = "mmap"))]
                let block = Block::open(&path)?;
                check!(block, select_series_with_hints, case);
            }
            "store" => {
                #[cfg(feature = "mmap")]
                let store = if mapped {
                    unsafe { Store::open_mmap(&dir.0)? }
                } else {
                    Store::open(&dir.0)?
                };
                #[cfg(not(feature = "mmap"))]
                let store = Store::open(&dir.0)?;
                check!(store, select_with_hints, case);
            }
            "tsdb" => {
                #[cfg(feature = "mmap")]
                let db = if mapped {
                    unsafe { Tsdb::open_mmap(&dir.0)? }
                } else {
                    Tsdb::open(&dir.0)?
                };
                #[cfg(not(feature = "mmap"))]
                let db = Tsdb::open(&dir.0)?;
                check!(db, select_with_hints, case);
            }
            _ => panic!("unknown source"),
        }
    }
    let _ = mapped;
    Ok(())
}
