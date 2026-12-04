//! Direct Go duplicate choices and seeks over distinct overlapping blocks.

use prometheus_tsdb::ErrorKind;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Block, Result, Store};

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/store-merge")
}

#[derive(serde::Deserialize)]
struct Case {
    range: [i64; 2],
    points: Vec<[i64; 2]>,
    targets: Option<Vec<i64>>,
    seek: Vec<Option<[i64; 2]>>,
}

fn verify(store: &Store) -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(include_str!(
        "../../../testdata/tsdb/store-merge/expected.json"
    ))?;
    let mut raw = BTreeMap::new();
    for block in store.blocks() {
        let source: i64 = block.meta().ulid.parse().unwrap();
        let reference = block.index().series().next().unwrap()?.reference;
        for sample in block.samples(reference, i64::MIN..i64::MAX)? {
            let sample = sample?;
            raw.insert([sample.timestamp, source], sample);
        }
    }
    for case in cases {
        let query = store.querier(case.range[0]..case.range[1])?;
        let selected = query.select(&[])?.collect::<Result<Vec<_>>>()?;
        if case.points.is_empty() {
            assert!(selected.is_empty());
            continue;
        }
        assert_eq!(selected.len(), 1);
        let series = &selected[0];
        let expected = case
            .points
            .iter()
            .map(|p| raw[p].clone())
            .collect::<Vec<_>>();
        assert_eq!(series.samples()?.collect::<Result<Vec<_>>>()?, expected);
        if let Some(targets) = case.targets {
            let mut samples = series.samples()?;
            for (target, want) in targets.into_iter().zip(case.seek) {
                assert_eq!(
                    samples.seek(target).transpose()?,
                    want.map(|p| raw[&p].clone()),
                    "seek={target}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn distinct_blocks_merge_in_time_order_and_preserve_winning_values() -> Result<()> {
    verify(&Store::open(fixture())?)
}

#[test]
#[cfg(feature = "mmap")]
#[allow(unsafe_code)]
fn mapped_distinct_blocks_match_the_merge_oracle() -> Result<()> {
    // SAFETY: Checked-in fixtures remain unchanged for the mapping lifetime.
    verify(&unsafe { Store::open_mmap(fixture())? })
}

struct TempStore(PathBuf);

impl TempStore {
    fn new() -> Result<Self> {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-store-merge-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root)?;
        let store = Self(root);
        for entry in fs::read_dir(fixture())? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let target = store.0.join(entry.file_name());
            fs::create_dir(&target)?;
            fs::create_dir(target.join("chunks"))?;
            for name in ["index", "meta.json", "chunks/000001"] {
                fs::copy(entry.path().join(name), target.join(name))?;
            }
        }
        Ok(store)
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn later_source_errors_follow_prior_samples_and_fail_seeks() -> Result<()> {
    let temp = TempStore::new()?;
    let high = temp.0.join("00000000000000000000000003");
    let block = Block::open(&high)?;
    let series = block.index().series().next().unwrap()?;
    let reference = series
        .chunks
        .iter()
        .find(|chunk| chunk.min_time == 40)
        .unwrap()
        .reference
        .get();
    let file = high.join("chunks/000001");
    let mut bytes = fs::read(&file)?;
    bytes[(reference & 0xffff_ffff) as usize + 3] ^= 1;
    fs::write(file, bytes)?;
    drop(block);
    let store = Store::open(&temp.0)?;
    let series = store.querier(-200..200)?.select(&[])?.next().unwrap()?;
    let mut samples = series.samples()?;
    for expected in [-100, -50, 0, 10, 15, 20, 30] {
        assert_eq!(samples.next().unwrap()?.timestamp, expected);
    }
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert!(samples.next().is_none());
    assert!(samples.seek(60).is_none());
    // Like Go, a seek past the corrupt chunk still reads it.
    let mut samples = series.samples()?;
    assert!(matches!(
        (samples.seek(60))
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert!(samples.next().is_none());
    Ok(())
}
