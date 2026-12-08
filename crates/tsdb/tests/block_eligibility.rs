//! Default Go DB eligibility, recoverable corruption and retained-head cutoffs.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, Matcher, Result, Sample, SampleValue, SelectHints, Store, Tsdb};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Debug, Deserialize)]
struct Spec {
    min: i64,
    max: i64,
    parents: Vec<usize>,
    sources: Vec<usize>,
    deletable: bool,
    failed: bool,
    damage: String,
}
#[derive(Debug, Deserialize)]
struct Case {
    name: String,
    blocks: Vec<Spec>,
    head: bool,
    errors: Vec<usize>,
    order: Vec<usize>,
    queries: Vec<Query>,
}
#[derive(Debug, Deserialize)]
struct Query {
    range: [i64; 2],
    selection: Option<[i64; 2]>,
    matcher: String,
    targets: Vec<i64>,
    series: Vec<Series>,
}
#[derive(Debug, Deserialize)]
struct Series {
    name: String,
    points: Vec<[i64; 3]>,
    seek: Vec<Option<[i64; 3]>>,
}
struct Directory(PathBuf);
impl Directory {
    fn new(case: &Case) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-eligibility-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for (i, b) in case.blocks.iter().enumerate() {
            let id = format!("{:026}", i + 1);
            let source = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/block-order/blocks")
                .join(&id);
            let dest = result.0.join(&id);
            fs::create_dir_all(dest.join("chunks"))?;
            for file in ["index", "chunks/000001"] {
                fs::copy(source.join(file), dest.join(file))?;
            }
            let mut meta: serde_json::Value =
                serde_json::from_slice(&fs::read(source.join("meta.json"))?)?;
            meta["minTime"] = b.min.into();
            meta["maxTime"] = b.max.into();
            meta["compaction"] = serde_json::json!({"parents":b.parents.iter().map(|id|serde_json::json!({"ulid":format!("{id:026}"),"minTime":-100,"maxTime":121})).collect::<Vec<_>>(),"sources":b.sources.iter().map(|id|format!("{id:026}")).collect::<Vec<_>>(),"deletable":b.deletable,"failed":b.failed,"level":2});
            if b.damage == "version" || b.damage.starts_with("legacy-") {
                meta["version"] = 2.into();
            }
            if b.damage == "unsupported-version" {
                meta["version"] = 3.into();
            }
            fs::write(dest.join("meta.json"), serde_json::to_vec(&meta)?)?;
            match b.damage.as_str() {
                "chunk-magic" | "chunk-version" | "chunk-short" | "chunk-padding" => {
                    let file = dest.join("chunks/000001");
                    let mut data = fs::read(&file)?;
                    match b.damage.as_str() {
                        "chunk-magic" => data[0] ^= 1,
                        "chunk-version" => data[4] = 2,
                        "chunk-short" => data.truncate(7),
                        "chunk-padding" => data[5..8].copy_from_slice(&[17, 42, 255]),
                        _ => unreachable!(),
                    };
                    fs::write(file, data)?;
                }
                "missing-chunks" => fs::remove_dir_all(dest.join("chunks"))?,
                "tombstone" => fs::write(dest.join("tombstones"), b"broken")?,
                "" | "version" | "unsupported-version" => {}
                "legacy-index" => {
                    let mut index = fs::read(dest.join("index"))?;
                    index[4] = 1;
                    fs::write(dest.join("index"), index)?;
                }
                "index" => fs::write(dest.join("index"), b"broken")?,
                "missing-index" | "legacy-missing-index" => fs::remove_file(dest.join("index"))?,
                "meta" => fs::write(dest.join("meta.json"), b"{")?,
                "missing-meta" => fs::remove_file(dest.join("meta.json"))?,
                other => panic!("unknown damage {other}"),
            }
        }
        if case.head {
            fs::create_dir(result.0.join("wal"))?;
            fs::write(
                result.0.join("wal/00000000"),
                include_bytes!("../../../testdata/tsdb/block-eligibility/wal/00000000"),
            )?;
        }
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn snapshot(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn collect(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for e in fs::read_dir(path).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                collect(root, &e.path(), out)
            } else {
                out.insert(
                    e.path().strip_prefix(root).unwrap().to_owned(),
                    fs::read(e.path()).unwrap(),
                );
            }
        }
    }
    let mut result = BTreeMap::new();
    collect(path, path, &mut result);
    result
}
fn point(s: Sample<SampleValue>) -> [i64; 3] {
    let v = s.value.as_float().unwrap();
    let n = v as i64;
    assert_eq!(v.to_bits(), (n as f64).to_bits());
    [s.timestamp, s.start_timestamp.unwrap_or(0), n]
}
fn order(store: &Store) -> Vec<usize> {
    store
        .blocks()
        .iter()
        .map(|b| b.meta().ulid.parse().unwrap())
        .collect()
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/block-eligibility/expected.json.zst")[..],
    )
    .unwrap();
    let cases: Vec<Case> = serde_json::from_reader(std::io::BufReader::new(decoder))?;
    assert_eq!(cases.len(), 147);
    for c in cases {
        let dir = Directory::new(&c)?;
        let before = snapshot(&dir.0);
        #[cfg(feature = "mmap")]
        let (store, db) = if mapped {
            unsafe { (Store::open_mmap(&dir.0), Tsdb::open_mmap(&dir.0)) }
        } else {
            (Store::open(&dir.0), Tsdb::open(&dir.0))
        };
        #[cfg(not(feature = "mmap"))]
        let (store, db) = {
            let _ = mapped;
            (Store::open(&dir.0), Tsdb::open(&dir.0))
        };
        if !c.errors.is_empty() {
            for error in [store.unwrap_err(), db.unwrap_err()] {
                let ErrorKind::CorruptedBlocks(failures) = &error.kind() else {
                    panic!("{}: {error}", c.name)
                };
                let ids = failures
                    .iter()
                    .map(|e| {
                        e.path
                            .file_name()
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .parse::<usize>()
                            .unwrap()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(ids, c.errors, "{}: {error}", c.name);
                assert!(std::error::Error::source(&error).is_some());
                for e in failures {
                    assert!(std::error::Error::source(e).is_some());
                }
            }
        } else {
            let store = store.unwrap_or_else(|e| panic!("{} store: {e}", c.name));
            let db = db.unwrap_or_else(|e| panic!("{} Tsdb: {e}", c.name));
            let warning_ids = c
                .blocks
                .iter()
                .enumerate()
                .filter(|(_, b)| {
                    !matches!(
                        b.damage.as_str(),
                        "" | "version" | "legacy-index" | "chunk-padding"
                    )
                })
                .map(|(i, _)| i + 1)
                .collect::<Vec<_>>();
            for s in [&store, db.store()] {
                let ids = s
                    .open_warnings()
                    .iter()
                    .map(|e| {
                        e.path
                            .file_name()
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .parse::<usize>()
                            .unwrap()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(ids, warning_ids, "{} warnings", c.name);
            }
            for b in store.blocks() {
                assert_eq!(b.meta().version, 1);
                assert_eq!(b.index().version(), 2);
            }
            assert_eq!(order(&store), c.order, "{} store", c.name);
            assert_eq!(order(db.store()), c.order, "{} Tsdb", c.name);
            let explicit = if c.blocks.iter().all(|b| b.damage.is_empty()) {
                let blocks = (1..=c.blocks.len())
                    .rev()
                    .map(|id| Block::open(dir.0.join(format!("{id:026}"))))
                    .collect::<Result<Vec<_>>>()?;
                let s = Store::from_blocks(blocks)?;
                assert_eq!(order(&s), c.order, "{} explicit", c.name);
                Some(s)
            } else {
                None
            };
            for q in &c.queries {
                macro_rules! check {
                    ($reader:expr) => {{
                        let reader = $reader.querier(q.range[0]..q.range[1])?;
                        let series = reader
                            .select_with_hints(
                                &[Matcher::regex("__name__", &q.matcher)?],
                                SelectHints {
                                    range: q.selection.map(|[a, b]| a..b),
                                    ..Default::default()
                                },
                            )?
                            .collect::<Result<Vec<_>>>()?;
                        assert_eq!(series.len(), q.series.len(), "{} {q:?}", c.name);
                        for (s, want) in series.iter().zip(&q.series) {
                            assert_eq!(s.labels().len(), 1);
                            assert_eq!(s.labels()[0].name, "__name__");
                            assert_eq!(s.labels()[0].value, want.name);
                            assert_eq!(
                                s.samples()?
                                    .map(|s| s.map(point))
                                    .collect::<Result<Vec<_>>>()?,
                                want.points,
                                "{} {q:?}",
                                c.name
                            );
                            let mut samples = s.samples()?;
                            for (target, want) in q.targets.iter().zip(&want.seek) {
                                assert_eq!(
                                    samples.seek(*target).transpose()?.map(point),
                                    *want,
                                    "{} {q:?} seek {target}",
                                    c.name
                                );
                            }
                        }
                    }};
                }
                check!(db);
                if !c.head {
                    check!(store);
                    if let Some(ref s) = explicit {
                        check!(s);
                    }
                }
            }
        }
        assert_eq!(snapshot(&dir.0), before, "{} modified source", c.name);
    }
    Ok(())
}
#[test]
fn buffered_block_eligibility_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_block_eligibility_matches_go() -> Result<()> {
    run(true)
}
