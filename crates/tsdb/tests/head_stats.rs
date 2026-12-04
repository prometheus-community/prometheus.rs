//! Head statistics, cardinality, time bounds and start times from direct Go readers.
use prometheus_tsdb::{
    FloatChunkEncoding, HEAD_ULID, HeadReader, PostingsStat, ReadOnlyDb, ReplayOptions, Result,
    Store, Tsdb,
};
use serde::Deserialize;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Deserialize)]
struct Stat {
    name: String,
    count: u64,
}
#[derive(Deserialize)]
struct StatsCase {
    label: String,
    limit: usize,
    metrics: Vec<Stat>,
    labels: Vec<Stat>,
    memory: Vec<Stat>,
    pairs: Vec<Stat>,
    num_label_pairs: usize,
    ambiguous: usize,
}
#[derive(Deserialize)]
struct BlockCase {
    ulid: String,
    symbol_table_size: u64,
}
#[derive(Deserialize)]
struct Case {
    input: String,
    read_only: bool,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    num_series: u64,
    min_time: i64,
    max_time: i64,
    min_ooo_time: i64,
    max_ooo_time: i64,
    meta_ulid: String,
    stale: u64,
    histograms: u64,
    // Go's bucket gauge accumulates append deltas; see the fixture README.
    #[allow(dead_code)]
    buckets: u64,
    tombstones: u64,
    start_time: Option<i64>,
    blocks: Vec<BlockCase>,
    stats: Vec<StatsCase>,
}

struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-stats-{}-{}",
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

fn min_sentinel(value: i64) -> Option<i64> {
    (value != i64::MAX).then_some(value)
}
fn max_sentinel(value: i64) -> Option<i64> {
    (value != i64::MIN).then_some(value)
}
fn same(actual: &[PostingsStat], expected: &[Stat]) -> bool {
    actual.len() == expected.len()
        && actual
            .iter()
            .zip(expected)
            .all(|(a, e)| a.name == e.name && a.count == e.count)
}

fn check_blocks(store: &Store, c: &Case) {
    let blocks: Vec<_> = store
        .blocks()
        .iter()
        .map(|b| (b.meta().ulid.clone(), b.symbol_table_size()))
        .collect();
    let expected: Vec<_> = c
        .blocks
        .iter()
        .map(|b| (b.ulid.clone(), b.symbol_table_size))
        .collect();
    assert_eq!(blocks, expected, "{} blocks", c.input);
}

fn check(head: HeadReader<'_>, c: &Case) -> usize {
    let what = format!("{} read_only={}", c.input, c.read_only);
    assert_eq!(head.num_series(), c.num_series, "{what}");
    assert_eq!(head.min_time(), min_sentinel(c.min_time), "{what}");
    assert_eq!(head.max_time(), max_sentinel(c.max_time), "{what}");
    assert_eq!(head.min_ooo_time(), min_sentinel(c.min_ooo_time), "{what}");
    assert_eq!(head.max_ooo_time(), max_sentinel(c.max_ooo_time), "{what}");
    let meta = head.meta();
    assert_eq!(meta.ulid, c.meta_ulid);
    assert_eq!(meta.ulid, HEAD_ULID);
    assert_eq!(
        (meta.min_time, meta.max_time, meta.stats.num_series),
        (c.min_time, c.max_time, c.num_series),
        "{what}"
    );
    assert_eq!(head.num_stale_series(), c.stale, "{what} stale");
    assert_eq!(
        head.num_native_histogram_series(),
        c.histograms,
        "{what} histograms"
    );
    assert_eq!(head.tombstones_total(), c.tombstones, "{what} tombstones");
    for s in &c.stats {
        let stats = head.stats(&s.label, s.limit);
        assert_eq!(stats.num_series, c.num_series);
        assert_eq!(
            (stats.min_time, stats.max_time),
            (head.min_time(), head.max_time())
        );
        let p = &stats.index_posting_stats;
        let case = format!("{what} label={:?} limit={}", s.label, s.limit);
        assert!(
            same(&p.cardinality_metrics_stats, &s.metrics),
            "{case} metrics"
        );
        assert!(same(&p.cardinality_label_stats, &s.labels), "{case} labels");
        assert!(same(&p.label_value_stats, &s.memory), "{case} memory");
        assert!(same(&p.label_value_pairs_stats, &s.pairs), "{case} pairs");
        assert_eq!(p.num_label_pairs, s.num_label_pairs, "{case}");
        assert_eq!(*p, head.postings_cardinality_stats(&s.label, s.limit));
    }
    c.stats.len()
}

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-stats/expected.jsonl.zst")[..],
    )
    .unwrap();
    let (mut configs, mut cases, mut ambiguous) = (0, 0, 0);
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb")
            .join(&c.input);
        let directory = Directory::copy(&source)?;
        let _ = mapped;
        if c.read_only {
            #[cfg(feature = "mmap")]
            let db = if mapped {
                unsafe { ReadOnlyDb::open_mmap(&directory.0)? }
            } else {
                ReadOnlyDb::open(&directory.0)?
            };
            #[cfg(not(feature = "mmap"))]
            let db = ReadOnlyDb::open(&directory.0)?;
            assert_eq!(c.start_time, None);
            check_blocks(db.store()?, &c);
            cases += check(db.head_reader()?, &c);
        } else {
            let options = ReplayOptions {
                enable_head_sharding: true,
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
                unsafe { Tsdb::open_mmap_with_options(&directory.0, options)? }
            } else {
                Tsdb::open_with_options(&directory.0, options)?
            };
            #[cfg(not(feature = "mmap"))]
            let db = Tsdb::open_with_options(&directory.0, options)?;
            assert_eq!(
                db.start_time(),
                c.start_time.and_then(min_sentinel),
                "{}",
                c.input
            );
            check_blocks(db.store(), &c);
            cases += check(db.head_reader(), &c);
        }
        ambiguous += c.stats.iter().map(|s| s.ambiguous).sum::<usize>();
        configs += 1;
    }
    assert_eq!((configs, cases), (63, 2205));
    assert!(ambiguous > 0);
    Ok(())
}

#[test]
fn head_stats_match_go() -> Result<()> {
    run(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_head_stats_match_go() -> Result<()> {
    run(true)
}
