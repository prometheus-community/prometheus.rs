//! Query-dependent replay, directory ownership and direct DBReadOnly helpers.
use prometheus_tsdb::{ReadOnlyDb, Result};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-readonly-api-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
    fn layout(name: &str) -> Result<Self> {
        let d = Self::new()?;
        for i in 1..=2 {
            let id = format!("{i:026}");
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/block-order/blocks")
                .join(&id);
            let dst = d.0.join(&id);
            fs::create_dir_all(dst.join("chunks"))?;
            for f in ["index", "chunks/000001"] {
                fs::copy(src.join(f), dst.join(f))?;
            }
            let mut meta = serde_json::json!({"ulid":id,"version":1,"minTime":if i==1{0}else{20},"maxTime":if i==1{200}else{150}});
            if name == "deletable-parent" && i == 2 {
                meta["compaction"] =
                    serde_json::json!({"deletable":true,"parents":[{"ulid":format!("{:026}",1)}]});
            }
            fs::write(dst.join("meta.json"), serde_json::to_vec(&meta)?)?;
        }
        if name == "wal-cutoff" {
            fs::create_dir(d.0.join("wal"))?;
            fs::write(
                d.0.join("wal/00000000"),
                include_bytes!("../../../testdata/tsdb/block-eligibility/wal/00000000"),
            )?;
        }
        if matches!(name, "empty-wal" | "bad-wal") || name.starts_with("head-") {
            fs::create_dir(d.0.join("wal"))?;
            if name == "bad-wal" {
                fs::write(d.0.join("wal/00000000"), [255])?;
            }
        }
        if name.starts_with("head-") {
            let hd = d.0.join("chunks_head");
            fs::create_dir(&hd)?;
            let mut header = [1, 0x30, 0xbc, 0x91, 1, 0, 0, 0];
            let put = |name: &str, bytes: &[u8]| fs::write(hd.join(name), bytes);
            match name {
                "head-zero" => put("000001", &[0; 8])?,
                "head-short" => put("000001", &[1, 2, 3])?,
                "head-zero-sequence" => put("000000", &[0; 8])?,
                "head-magic" => {
                    header[0] = 2;
                    put("000001", &header)?;
                }
                "head-version" => {
                    header[4] = 2;
                    put("000001", &header)?;
                }
                "head-reserved" => {
                    header[7] = 255;
                    put("000001", &header)?;
                }
                "head-gap" => {
                    put("000001", &header)?;
                    put("000003", &header)?;
                }
                "head-last-zero" => {
                    put("000001", &header)?;
                    put("000003", &[0; 8])?;
                }
                "head-alias" => {
                    put("000001", &[255])?;
                    put("1", &header)?;
                }
                "head-alias-directory" => {
                    fs::create_dir(hd.join("000001"))?;
                    put("1", &header)?;
                }
                "head-overflow" => fs::create_dir(hd.join("18446744073709551616"))?,
                _ => unreachable!(),
            }
        }
        Ok(d)
    }
    fn snapshot(&self) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
        fn walk(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) -> Result<()> {
            for e in fs::read_dir(path)? {
                let e = e?;
                if e.file_type()?.is_dir() {
                    walk(root, &e.path(), out)?;
                } else if e.file_name() != "lock" {
                    out.insert(
                        e.path().strip_prefix(root).unwrap().to_owned(),
                        fs::read(e.path())?,
                    );
                }
            }
            Ok(())
        }
        let mut out = BTreeMap::new();
        walk(&self.0, &self.0, &mut out)?;
        Ok(out)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
#[derive(Deserialize)]
struct Probe {
    case: String,
    read_only: bool,
    end_inclusive: i64,
    blocks: Vec<String>,
    query_error: bool,
    tail: Vec<[i64; 2]>,
}

#[derive(Deserialize)]
struct ApiFixture {
    queries: Vec<Probe>,
    last_ids: Vec<LastId>,
}
#[derive(Deserialize)]
struct LastId {
    entries: Vec<String>,
    id: String,
    error: bool,
}
#[test]
fn last_block_id_matches_go() -> Result<()> {
    let fixture: ApiFixture =
        serde_json::from_str(include_str!("../../../testdata/tsdb/read-only-api.json"))?;
    for c in fixture.last_ids {
        let d = Directory::new()?;
        for name in c.entries {
            fs::write(d.0.join(name), [])?;
        }
        let db = ReadOnlyDb::open(&d.0)?;
        let result = db.last_block_id();
        assert_eq!(result.is_err(), c.error);
        if !c.error {
            assert_eq!(result?, c.id);
        }
    }
    Ok(())
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn probes(mapped: bool) -> Result<()> {
    let fixture: ApiFixture =
        serde_json::from_str(include_str!("../../../testdata/tsdb/read-only-api.json"))?;
    let cases = fixture.queries;
    for c in cases.iter().filter(|c| c.read_only) {
        let d = Directory::layout(&c.case)?;
        let before = d.snapshot()?;
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // SAFETY: private block files remain unchanged until the handle drops.
            unsafe { ReadOnlyDb::open_mmap(&d.0)? }
        } else {
            ReadOnlyDb::open(&d.0)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            ReadOnlyDb::open(&d.0)?
        };
        // Go OpenDBReadOnly takes no lock: no lock file, and others may open.
        assert!(!d.0.join("lock").exists());
        drop(ReadOnlyDb::open(&d.0)?);
        assert_eq!(
            db.store()?
                .blocks()
                .iter()
                .map(|b| b.meta().ulid.clone())
                .collect::<Vec<_>>(),
            c.blocks
        );
        let query = db.querier(0..c.end_inclusive + 1);
        assert_eq!(
            query.is_err(),
            c.query_error,
            "{} end {}",
            c.case,
            c.end_inclusive
        );
        if let Ok(q) = query {
            let mut tail = Vec::new();
            for s in q.select_selector("tail")? {
                for p in s?.samples()? {
                    let p = p?;
                    tail.push([p.timestamp, p.value.as_float().unwrap() as i64]);
                }
            }
            assert_eq!(tail, c.tail);
        }
        // A prior replay or replay failure must not affect the earlier query.
        let earlier = db.querier(0..150);
        let expected = cases
            .iter()
            .find(|p| p.case == c.case && p.end_inclusive == 149)
            .unwrap();
        assert_eq!(earlier.is_err(), expected.query_error);
        if let Ok(q) = earlier {
            assert!(q.select_selector("tail")?.next().is_none());
        }
        assert_eq!(d.snapshot()?, before);
        drop(db);
        ReadOnlyDb::open(&d.0)?;
    }
    Ok(())
}
#[test]
fn buffered_read_only_boundary_probes() -> Result<()> {
    probes(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_read_only_boundary_probes() -> Result<()> {
    probes(true)
}

#[test]
fn direct_blocks_and_last_id_use_directory_names() -> Result<()> {
    let d = Directory::layout("deletable-parent")?;
    let db = ReadOnlyDb::open(&d.0)?;
    assert!(db.last_block_id().is_err());
    assert_eq!(db.block(&format!("{:026}", 2))?.meta().max_time, 150);
    drop(db);
    // An entry need not contain a block or even be a directory.
    for name in [
        "0000000001000000000000000a",
        "0000000001000000000000000b",
        "0000000000000000000000000z",
        "80000000000000000000000000",
        "000000000I0000000000000000",
    ] {
        fs::write(d.0.join(name), [])?;
    }
    let db = ReadOnlyDb::open(&d.0)?;
    assert_eq!(db.last_block_id()?, "0000000001000000000000000a");
    Ok(())
}

#[test]
fn empty_wbl_directory_replays_nothing() -> Result<()> {
    let d = Directory::layout("empty-wal")?;
    fs::create_dir(d.0.join("wbl"))?;
    let before = d.snapshot()?;
    let db = ReadOnlyDb::open(&d.0)?;
    db.head_reader()?;
    assert_eq!(db.replay_stats().unwrap().wbl_records, 0);
    drop(db);
    let db = ReadOnlyDb::open(&d.0)?;
    db.querier(0..i64::MAX)?;
    assert_eq!(d.snapshot()?, before);
    Ok(())
}

#[test]
fn head_headers_are_checked_below_wal_threshold_without_mutation() -> Result<()> {
    for (sequence, bytes, valid) in [
        (1, vec![], true),
        (0, vec![], false),
        (1, vec![0; 8], true),
        (1, vec![1, 0x30, 0xbc, 0x91, 1, 0, 0, 0], true),
        (1, vec![1, 0x30, 0xbc, 0x91, 2, 0, 0, 0], false),
        (1, vec![1; 8], false),
    ] {
        let d = Directory::layout("missing-wal")?;
        fs::create_dir(d.0.join("chunks_head"))?;
        fs::write(d.0.join(format!("chunks_head/{sequence:06}")), bytes)?;
        let before = d.snapshot()?;
        let db = ReadOnlyDb::open(&d.0)?;
        assert_eq!(db.querier(0..150).is_ok(), valid, "sequence {sequence}");
        assert_eq!(d.snapshot()?, before);
    }
    Ok(())
}

#[test]
fn shared_handle_serves_concurrent_queriers_blocks_and_stats() -> Result<()> {
    let d = Directory::layout("wal-cutoff")?;
    let before = d.snapshot()?;
    let db = ReadOnlyDb::open(&d.0)?;
    // Below the last block's maximum time: no replay, the head stays empty.
    let low = db.querier(0..100)?;
    let high = db.querier(0..i64::MAX)?;
    let stats = db
        .replay_stats()
        .expect("the full-range querier replays the WAL");
    let first = db.block(&format!("{:026}", 1))?;
    let second = db.block(&format!("{:026}", 2))?;
    assert_eq!((first.meta().max_time, second.meta().max_time), (200, 150));
    let expected = high.label_names(&[])?.len();
    assert!(low.label_names(&[])?.len() <= expected);
    assert!(stats.wal_records > 0);
    let names = std::thread::scope(|s| {
        let workers: Vec<_> = (0..4)
            .map(|_| s.spawn(|| db.querier(0..i64::MAX)?.label_names(&[]).map(|n| n.len())))
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Result<Vec<_>>>()
    })?;
    assert_eq!(names, vec![expected; 4]);
    drop((low, high, first, second));
    assert_eq!(d.snapshot()?, before);
    Ok(())
}
