//! Go DBReadOnly block permutations, identities, direct access and metadata queries.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    BlockMeta, LabelHints, Matcher, ReadOnlyDb, Result, Sample, SampleValue, SearchHints,
    SearchOrder, SearchResults, SelectHints, Store,
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Deserialize)]
struct Spec {
    dir: String,
    meta: String,
    damage: String,
    template: usize,
}
#[derive(Deserialize)]
struct Direct {
    name: String,
    error: bool,
    id: String,
    version: i64,
    min: i64,
    max: i64,
}
#[derive(Deserialize)]
struct Layout {
    name: String,
    blocks: Vec<Spec>,
    head: bool,
    missing_wal: bool,
    error: bool,
    corrupted: Vec<String>,
    order: Vec<String>,
    ids: Vec<String>,
    direct: Vec<Direct>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Query {
    range: [i64; 2],
    selection: Option<[i64; 2]>,
    matcher: String,
    error: bool,
    series: Option<Vec<Series>>,
    encoded: Option<Vec<EncodedSeries>>,
    limit: usize,
    smallest: bool,
    names: Option<Vec<String>>,
    values: Option<BTreeMap<String, Vec<String>>>,
    order: u8,
    search_names: Option<Vec<Scored>>,
    search_values: Option<BTreeMap<String, Vec<Scored>>>,
}
type Point = [String; 3];
#[derive(Debug, Deserialize)]
struct Series {
    labels: Vec<[String; 2]>,
    points: Vec<Point>,
    seek: Vec<Option<Point>>,
}
#[derive(Debug, Deserialize)]
struct EncodedSeries {
    labels: Vec<[String; 2]>,
    chunks: Vec<Chunk>,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Scored {
    value: String,
    score: f64,
}
struct Directory(PathBuf);
impl Directory {
    fn new(c: &Layout) -> Result<Option<Self>> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-read-only-layout-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        for b in &c.blocks {
            let dst = result.0.join(&b.dir);
            if dst.try_exists()? {
                assert!(c.name.ends_with("same-directory-identity"));
                eprintln!("skipping {}: filesystem folds directory case", c.name);
                return Ok(None);
            }
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/block-order/blocks")
                .join(format!("{:026}", b.template));
            fs::create_dir_all(dst.join("chunks"))?;
            for name in ["index", "chunks/000001"] {
                fs::copy(src.join(name), dst.join(name))?;
            }
            fs::write(dst.join("meta.json"), &b.meta)?;
            match b.damage.as_str() {
                "index" => fs::write(dst.join("index"), b"broken")?,
                "chunks" => fs::write(dst.join("chunks/000001"), [0])?,
                "missing-index" | "legacy-missing-index" => fs::remove_file(dst.join("index"))?,
                "meta" => fs::write(dst.join("meta.json"), b"{")?,
                "missing-meta" => fs::remove_file(dst.join("meta.json"))?,
                "missing-chunks" => fs::remove_dir_all(dst.join("chunks"))?,
                "tombstone" => fs::write(dst.join("tombstones"), b"broken")?,
                "legacy-index" => {
                    let path = dst.join("index");
                    let mut bytes = fs::read(&path)?;
                    bytes[4] = 1;
                    fs::write(path, bytes)?;
                }
                "chunk-magic" | "chunk-version" | "chunk-short" | "chunk-padding" => {
                    let path = dst.join("chunks/000001");
                    let mut bytes = fs::read(&path)?;
                    match b.damage.as_str() {
                        "chunk-magic" => bytes[0] ^= 1,
                        "chunk-version" => bytes[4] = 2,
                        "chunk-short" => bytes.truncate(7),
                        "chunk-padding" => bytes[5..8].copy_from_slice(&[17, 42, 255]),
                        _ => unreachable!(),
                    }
                    fs::write(path, bytes)?;
                }
                "" | "version" | "unsupported-version" => {}
                other => panic!("unknown damage {other}"),
            }
        }
        if !c.missing_wal {
            fs::create_dir(result.0.join("wal"))?;
            let bytes: &[u8] = if c.head {
                include_bytes!("../../../testdata/tsdb/block-eligibility/wal/00000000")
            } else {
                &[]
            };
            fs::write(result.0.join("wal/00000000"), bytes)?;
        }
        Ok(Some(result))
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn snapshot(path: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            out.extend(snapshot(&entry.path())?);
        } else if entry.file_name() != "lock" {
            out.insert(entry.path(), fs::read(entry.path())?);
        }
    }
    Ok(out)
}
fn point(sample: Sample<SampleValue>) -> Point {
    let SampleValue::Float(value) = sample.value else {
        panic!("scalar Go fixture")
    };
    [
        sample.timestamp.to_string(),
        sample.start_timestamp.unwrap_or(0).to_string(),
        format!("{:016x}", value.to_bits()),
    ]
}
fn scored(results: SearchResults<'_>) -> Result<Vec<Scored>> {
    results
        .map(|r| {
            r.map(|r| Scored {
                value: r.value.into(),
                score: r.score,
            })
        })
        .collect()
}
fn check_store(c: &Layout, result: Result<&Store>) -> Result<()> {
    assert_eq!(result.is_err(), c.error, "{}: {result:?}", c.name);
    match result.as_ref().map_err(|e| e.kind()) {
        Ok(s) => {
            assert_eq!(
                s.blocks()
                    .iter()
                    .map(|b| b.path().file_name().unwrap().to_str().unwrap())
                    .collect::<Vec<_>>(),
                c.order,
                "{} directory order",
                c.name
            );
            assert_eq!(
                s.blocks()
                    .iter()
                    .map(|b| b.meta().ulid.as_str())
                    .collect::<Vec<_>>(),
                c.ids,
                "{} metadata identities",
                c.name
            );
        }
        Err(ErrorKind::CorruptedBlocks(errors)) if !c.corrupted.is_empty() => {
            let mut ids = errors
                .iter()
                .map(|e| BlockMeta::from_json(&fs::read(e.path.join("meta.json"))?).map(|m| m.ulid))
                .collect::<Result<Vec<_>>>()?;
            // Go keys corruption errors by ULID; Rust keeps one per directory.
            let mut paths = errors.iter().map(|e| &e.path).collect::<Vec<_>>();
            paths.sort();
            paths.dedup();
            assert_eq!(paths.len(), errors.len(), "{} duplicate paths", c.name);
            ids.sort();
            ids.dedup();
            assert_eq!(ids, c.corrupted, "{} corruption identities", c.name);
        }
        Err(_) => assert!(
            c.corrupted.is_empty(),
            "{} missing corruption identities",
            c.name
        ),
    }
    Ok(())
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn open(path: &Path, mapped: bool) -> Result<ReadOnlyDb> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: Each private directory remains unchanged while its handle is alive.
        return unsafe { ReadOnlyDb::open_mmap(path) };
    }
    let _ = mapped;
    ReadOnlyDb::open(path)
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/read-only-layouts.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0usize; 12];
    let mut expected_counts = [
        449, 13, 6925, 503, 16164, 672, 13690, 38476, 82140, 13676, 46476, 46476,
    ];
    let mut skipped = 0;
    for line in BufReader::new(decoder).lines() {
        let c: Layout = serde_json::from_str(&line?)?;
        let Some(dir) = Directory::new(&c)? else {
            skipped += 1;
            for (total, omitted) in expected_counts
                .iter_mut()
                .zip([1, 0, 3, 1, 36, 0, 36, 102, 216, 36, 108, 108])
            {
                *total -= omitted;
            }
            continue;
        };
        let before = snapshot(&dir.0)?;
        let db = open(&dir.0, mapped)?;
        for expected in &c.direct {
            let result = db.block(&expected.name);
            assert_eq!(
                result.is_err(),
                expected.error,
                "{} direct {}: {:?}",
                c.name,
                expected.name,
                result.as_ref().err()
            );
            if let Ok(b) = result {
                let m = b.meta();
                assert_eq!(
                    (&m.ulid, m.version, m.min_time, m.max_time),
                    (&expected.id, expected.version, expected.min, expected.max),
                    "{} direct {}",
                    c.name,
                    expected.name
                );
            }
            counts[2] += 1;
            counts[3] += usize::from(expected.error);
        }
        check_store(&c, db.store())?;
        #[cfg(feature = "mmap")]
        let store = if mapped {
            // SAFETY: Private files remain immutable until the store is dropped.
            unsafe { Store::open_read_only_mmap(&dir.0) }
        } else {
            Store::open_read_only(&dir.0)
        };
        #[cfg(not(feature = "mmap"))]
        let store = Store::open_read_only(&dir.0);
        match store {
            Ok(store) => check_store(&c, Ok(&store))?,
            Err(e) => check_store(&c, Err(e))?,
        }
        for (qi, expected) in c.queries.iter().enumerate() {
            let label = format!("{} query {qi}", c.name);
            let result = db.querier(expected.range[0]..expected.range[1]);
            assert_eq!(result.is_err(), expected.error, "{label}: {result:?}");
            counts[4] += 1;
            if expected.error {
                counts[5] += 1;
                continue;
            }
            let q = result?;
            let ms = [Matcher::regex("__name__", &expected.matcher)?];
            let hints = SelectHints {
                range: expected.selection.map(|r| r[0]..r[1]),
                ..SelectHints::default()
            };
            let mut selected = q.select_with_hints(&ms, hints.clone())?;
            for e in expected.series.as_ref().unwrap() {
                let s = selected.next().expect(&label)?;
                assert_eq!(
                    s.labels()
                        .iter()
                        .map(|l| [l.name.to_owned(), l.value.to_owned()])
                        .collect::<Vec<_>>(),
                    e.labels,
                    "{label}"
                );
                let points = s
                    .samples()?
                    .map(|p| p.map(point))
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(points, e.points, "{label} {:?}", e.labels);
                let mut samples = s.samples()?;
                for (&t, want) in [i64::MIN, 105, 105, 100, 125, i64::MAX].iter().zip(&e.seek) {
                    let found = samples.seek(t).transpose()?.map(point);
                    assert_eq!(&found, want, "{label} seek {t}");
                    counts[8] += 1;
                }
                counts[6] += 1;
                counts[7] += points.len();
            }
            assert!(selected.next().is_none(), "{label} extra series");
            let mut selected = q.select_with_hints(&ms, hints)?;
            for e in expected.encoded.as_ref().unwrap() {
                let s = selected.next().expect(&label)?;
                assert_eq!(
                    s.labels()
                        .iter()
                        .map(|l| [l.name.to_owned(), l.value.to_owned()])
                        .collect::<Vec<_>>(),
                    e.labels,
                    "{label}"
                );
                let chunks = s
                    .chunks()?
                    .map(|c| {
                        c.map(|c| Chunk {
                            min: c.min_time,
                            max: c.max_time,
                            encoding: c.chunk.encoding(),
                            hex: c.chunk.bytes().iter().map(|b| format!("{b:02x}")).collect(),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(chunks, e.chunks, "{label} {:?}", e.labels);
                counts[9] += chunks.len();
            }
            assert!(selected.next().is_none(), "{label} extra chunk series");
            let lh = LabelHints {
                limit: expected.limit,
                limit_smallest: expected.smallest,
            };
            assert_eq!(
                q.label_names_with_hints(&ms, lh)?,
                *expected.names.as_ref().unwrap(),
                "{label} label names"
            );
            counts[10] += 1;
            for (name, want) in expected.values.as_ref().unwrap() {
                assert_eq!(
                    q.label_values_with_hints(name, &ms, lh)?,
                    *want,
                    "{label} label {name}"
                );
                counts[10] += 1;
            }
            let filter = |s: &str| {
                Some(s.bytes().fold(0usize, |sum, b| (sum + usize::from(b)) % 17) as f64 / 16.0)
            };
            let sh = SearchHints {
                limit: expected.limit,
                order: match expected.order {
                    0 => SearchOrder::ValueAsc,
                    1 => SearchOrder::ValueDesc,
                    2 => SearchOrder::ScoreDesc,
                    _ => panic!("order"),
                },
                filter: Some(&filter),
            };
            assert_eq!(
                scored(q.search_label_names(&ms, sh)?)?,
                *expected.search_names.as_ref().unwrap(),
                "{label} search names"
            );
            counts[11] += 1;
            for (name, want) in expected.search_values.as_ref().unwrap() {
                assert_eq!(
                    scored(q.search_label_values(name, &ms, sh)?)?,
                    *want,
                    "{label} search {name}"
                );
                counts[11] += 1;
            }
        }
        assert_eq!(snapshot(&dir.0)?, before, "{} changed data", c.name);
        counts[0] += 1;
        counts[1] += usize::from(c.error);
    }
    assert!(skipped <= 1);
    eprintln!("read-only layout counts {counts:?}, skipped {skipped}");
    assert_eq!(counts, expected_counts);
    Ok(())
}
#[test]
fn buffered_read_only_layouts_match_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_read_only_layouts_match_go() -> Result<()> {
    compare(true)
}
