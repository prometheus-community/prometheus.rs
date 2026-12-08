//! Series-set presence compared with actual Go Select output.
use prometheus_tsdb::{Block, ReplayOptions, Result, Store, Tsdb};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Debug, Deserialize, PartialEq)]
struct Series {
    labels: BTreeMap<String, String>,
    times: Vec<i64>,
}
#[derive(Debug, Deserialize)]
struct Case {
    source: String,
    start: i64,
    end: i64,
    series: Vec<Series>,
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
            "tsdb-presence-{}-{}",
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

macro_rules! check {
    ($reader:expr,$select:ident,$cases:expr) => {{
        for case in $cases {
            let query = $reader.querier(case.start..case.end)?;
            let mut actual = Vec::new();
            for selected in query.$select(&[])? {
                let selected = selected?;
                let labels = selected
                    .labels()
                    .iter()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect();
                let times = selected
                    .samples()?
                    .map(|s| Ok(s?.timestamp))
                    .collect::<Result<Vec<_>>>()?;
                actual.push(Series { labels, times });
            }
            let expected: Vec<_> = case.series.iter().collect();
            assert_eq!(
                actual.iter().collect::<Vec<_>>(),
                expected,
                "{} {}..{}",
                case.source,
                case.start,
                case.end
            );
        }
    }};
}
#[test]
fn buffered_presence_matches_go() -> Result<()> {
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/presence.json"))?;

    let block = Block::open(fixture("query"))?;
    check!(
        block,
        select_series,
        cases.iter().filter(|c| c.source == "block/query")
    );
    let store = Store::from_blocks(vec![Block::open(fixture("query"))?])?;
    check!(
        store,
        select,
        cases.iter().filter(|c| c.source == "store/query")
    );
    for source in [
        "tsdb/legacy",
        "tsdb/st",
        "tsdb/discovery",
        "tsdb/checkpoint",
        "tsdb/semantic",
    ] {
        let dir = Directory::copy(&fixture(source));
        let db = Tsdb::open_with_options(
            &dir.0,
            ReplayOptions {
                // The Go oracle reopens all but tsdb/legacy with EncXOR2.
                float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
                samples_per_chunk: 4,
                out_of_order_cap_max: 2,
                ..Default::default()
            },
        )?;
        check!(db, select, cases.iter().filter(|c| c.source == source));
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_presence_matches_go() -> Result<()> {
    // Fixtures and private copies remain immutable for each mapping lifetime.
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/presence.json"))?;

    let block = unsafe { Block::open_mmap(fixture("query"))? };
    check!(
        block,
        select_series,
        cases.iter().filter(|c| c.source == "block/query")
    );
    let store = Store::from_blocks(vec![unsafe { Block::open_mmap(fixture("query"))? }])?;
    check!(
        store,
        select,
        cases.iter().filter(|c| c.source == "store/query")
    );
    for source in [
        "tsdb/legacy",
        "tsdb/st",
        "tsdb/discovery",
        "tsdb/checkpoint",
        "tsdb/semantic",
    ] {
        let dir = Directory::copy(&fixture(source));
        let db = unsafe {
            Tsdb::open_mmap_with_options(
                &dir.0,
                ReplayOptions {
                    // The Go oracle reopens all but tsdb/legacy with EncXOR2.
                    float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
                    samples_per_chunk: 4,
                    out_of_order_cap_max: 2,
                    ..Default::default()
                },
            )?
        };
        check!(db, select, cases.iter().filter(|c| c.source == source));
    }
    Ok(())
}
