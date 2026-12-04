//! Go tombstone decoding and sample/chunk queries, including reversed intervals.
#[allow(dead_code)]
#[path = "support/chunk_encoding.rs"]
mod support;
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, Result, SelectHints, Tombstones};
use serde::Deserialize;
use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Debug, Deserialize)]
struct Group {
    #[serde(rename = "ref")]
    reference: u64,
    intervals: Vec<[i64; 2]>,
}
#[derive(Deserialize)]
struct Decoded {
    hex: String,
    total: u64,
    groups: Vec<Group>,
}
fn compare_stones(stones: &Tombstones, expected: &Decoded) {
    assert_eq!(stones.total(), expected.total);
    let actual: Vec<_> = stones
        .iter()
        .map(|(reference, intervals)| {
            assert_eq!(stones.get(reference), intervals);
            (
                reference.get(),
                intervals
                    .iter()
                    .map(|r| [*r.start(), *r.end()])
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    let expected: Vec<_> = expected
        .groups
        .iter()
        .map(|g| (g.reference, g.intervals.clone()))
        .collect();
    assert_eq!(actual, expected);
}
#[test]
fn tombstone_normalization_matches_go() -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/tombstone-order/normalization.jsonl.zst")[..],
    )
    .unwrap();
    let mut count = 0;
    for line in BufReader::new(decoder).lines() {
        let case: Decoded = serde_json::from_str(&line?)?;
        let stones = Tombstones::from_bytes(&support::unhex(&case.hex))
            .unwrap_or_else(|e| panic!("case {count}: {e}"));
        compare_stones(&stones, &case);
        count += 1;
    }
    assert_eq!(count, 117_748);
    Ok(())
}
#[derive(Deserialize)]
struct Case {
    name: String,
    stones: Decoded,
    points: Vec<Value>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Query {
    start: i64,
    end: i64,
    untrimmed: bool,
    targets: Vec<Vec<i64>>,
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    name: String,
    points: Vec<usize>,
    seek: Vec<Vec<Option<usize>>>,
    chunks: Vec<Chunk>,
}
#[derive(Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}
struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-tombstone-order-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        let base =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tombstone-order/input");
        fs::create_dir(result.0.join("chunks"))?;
        for name in ["index", "meta.json", "chunks/000001"] {
            fs::copy(base.join(name), result.0.join(name))?;
        }
        Ok(result)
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
        &include_bytes!("../../../testdata/tsdb/tombstone-order/queries.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0usize; 6];
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        for point in &mut case.points {
            support::normalize(point);
        }
        let raw = support::unhex(&case.stones.hex);
        fs::write(dir.0.join("tombstones"), &raw)?;
        #[cfg(feature = "mmap")]
        let block = if mapped {
            // SAFETY: All files remain immutable until this block and its borrowers drop.
            unsafe { Block::open_mmap(&dir.0)? }
        } else {
            Block::open(&dir.0)?
        };
        #[cfg(not(feature = "mmap"))]
        let block = {
            let _ = mapped;
            Block::open(&dir.0)?
        };
        compare_stones(block.tombstones(), &case.stones);
        for q in case.queries {
            let query = block.querier(q.start..q.end)?;
            let mut series = query.select_series_with_hints(
                &[],
                SelectHints {
                    disable_trimming: q.untrimmed,
                    ..Default::default()
                },
            )?;
            for expected in q.series {
                let label = format!(
                    "{} {}..{} untrimmed={} {}",
                    case.name, q.start, q.end, q.untrimmed, expected.name
                );
                let handle = series
                    .next()
                    .unwrap_or_else(|| panic!("missing series {label}"))?;
                assert_eq!(
                    handle
                        .labels()
                        .iter()
                        .find(|l| l.name == "__name__")
                        .unwrap()
                        .value,
                    expected.name,
                    "{label}"
                );
                let actual = handle
                    .samples()?
                    .map(|p| p.map(support::point))
                    .collect::<Result<Vec<_>>>()?;
                let points: Vec<_> = expected
                    .points
                    .iter()
                    .map(|&i| case.points[i].clone())
                    .collect();
                assert_eq!(actual, points, "samples {label}");
                for (targets, seeks) in q.targets.iter().zip(&expected.seek) {
                    let mut samples = handle.samples()?;
                    for (target, expected) in targets.iter().zip(seeks) {
                        let actual = samples.seek(*target).transpose()?.map(support::point);
                        assert_eq!(
                            actual,
                            expected.map(|i| case.points[i].clone()),
                            "seek {target} {label}"
                        );
                        counts[4] += 1;
                    }
                }
                let mut chunks = handle.chunks()?;
                for c in expected.chunks {
                    let actual = chunks
                        .next()
                        .unwrap_or_else(|| panic!("missing chunk {label}"))?;
                    assert_eq!(
                        (actual.min_time, actual.max_time, actual.chunk.encoding()),
                        (c.min, c.max, c.encoding),
                        "chunk bounds {label}"
                    );
                    assert_eq!(
                        actual.chunk.bytes(),
                        support::unhex(&c.hex),
                        "chunk bytes {label}"
                    );
                    counts[5] += 1;
                }
                assert!(chunks.next().is_none(), "extra chunk {label}");
                assert!(chunks.next().is_none());
                counts[2] += 1;
                counts[3] += points.len();
            }
            assert!(series.next().is_none(), "extra series {}", case.name);
            counts[1] += 1;
        }
        assert_eq!(fs::read(dir.0.join("tombstones"))?, raw);
        counts[0] += 1;
    }
    assert_eq!(counts, [858, 13_728, 47_184, 145_896, 849_312, 69_270]);
    let base =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/tombstone-order/input");
    for name in ["index", "meta.json", "chunks/000001"] {
        assert_eq!(fs::read(dir.0.join(name))?, fs::read(base.join(name))?);
    }
    Ok(())
}
#[test]
fn buffered_tombstone_queries_match_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_tombstone_queries_match_go() -> Result<()> {
    compare(true)
}

#[test]
fn malformed_interval_queries_release_workspace_and_count_only_emitted_samples() -> Result<()> {
    use prometheus_tsdb::{CancellationToken, QueryOptions};
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/tombstone-order/queries.jsonl.zst")[..],
    )
    .unwrap();
    let case = BufReader::new(decoder)
        .lines()
        .map(|l| serde_json::from_str::<Case>(&l.unwrap()).unwrap())
        .find(|c| c.name == "case-6")
        .unwrap();
    let dir = Directory::new()?;
    fs::write(dir.0.join("tombstones"), support::unhex(&case.stones.hex))?;
    let block = Block::open(&dir.0)?;
    let reference = block.index().series().next().unwrap()?.reference;
    let query = block.querier(15..35)?.with_options(QueryOptions {
        max_memory_bytes: Some(100_000),
        ..Default::default()
    });
    for _ in 0..100 {
        let mut samples = query.samples(reference)?;
        assert_eq!(samples.seek(40).transpose()?.unwrap().timestamp, 40);
        assert!(samples.next().is_none());
        let mut chunks = query.chunks(reference)?;
        assert!(!chunks.by_ref().collect::<Result<Vec<_>>>()?.is_empty());
        assert!(chunks.next().is_none());
    }
    let query = block.querier(15..35)?.with_options(QueryOptions {
        max_samples: Some(1),
        ..Default::default()
    });
    let mut samples = query.samples(reference)?;
    assert_eq!(samples.seek(11).transpose()?.unwrap().timestamp, 20);
    assert!(matches!(
        (samples.seek(35))
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            limit: 1
        }))
    ));
    assert!(samples.next().is_none());
    assert!(samples.seek(0).is_none());
    let token = CancellationToken::new();
    let query = block.querier(15..35)?.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut samples = query.samples(reference)?;
    let mut chunks = query.chunks(reference)?;
    token.cancel();
    assert!(matches!(
        (samples.seek(40))
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(samples.next().is_none());
    assert!(chunks.next().is_none());
    Ok(())
}
