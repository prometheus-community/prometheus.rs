//! Prometheus stable hashes, sharded postings and cross-source query partitions.

use prometheus_tsdb::ErrorKind;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{
    Block, CancellationToken, Index, Label, Matcher, QueryOptions, ReplayOptions, Result,
    SelectHints, Shard, Store, Tsdb, stable_hash,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Oracle {
    hashes: Vec<HashCase>,
    shards: Vec<ShardCase>,
}

#[derive(Deserialize)]
struct HashCase {
    labels: BTreeMap<String, String>,
    hash: String,
}

#[derive(Deserialize)]
struct ShardCase {
    fixture: String,
    index: u64,
    count: u64,
    refs: Vec<u64>,
    series: Vec<ExpectedSeries>,
}

#[derive(Debug, Deserialize, PartialEq)]
struct ExpectedSeries {
    labels: BTreeMap<String, String>,
    timestamps: Vec<i64>,
}

fn oracle() -> Oracle {
    serde_json::from_str(include_str!("../../../testdata/tsdb/sharding.json")).unwrap()
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(name)
}

fn owned(labels: &[Label<'_>]) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|label| (label.name.to_owned(), label.value.to_owned()))
        .collect()
}

fn hints(index: u64, count: u64) -> SelectHints {
    SelectHints {
        shard: Some(Shard::new(index, count).unwrap()),
        ..Default::default()
    }
}

#[test]
fn hashes_match_go_including_utf8_and_streaming_boundaries() {
    for case in oracle().hashes {
        let labels = case
            .labels
            .iter()
            .map(|(name, value)| Label { name, value })
            .collect::<Vec<_>>();
        assert_eq!(
            stable_hash(&labels),
            u64::from_str_radix(&case.hash, 16).unwrap()
        );
    }
}

fn check_block(block: &Block, case: &ShardCase) -> Result<()> {
    let shard = Shard::new(case.index, case.count)?;
    let refs = block
        .index()
        .sharded_postings(block.index().all_postings(), shard)
        .map(|reference| reference.map(|r| r.get()))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(refs, case.refs);
    for series in block.index().series() {
        let series = series?;
        assert_eq!(
            block.index().series_hash(series.reference)?,
            stable_hash(&series.labels)
        );
    }
    let query = block.querier(i64::MIN..i64::MAX)?;
    let selected = query.select_series_with_hints(
        &[Matcher::regex("__name__", ".*")?],
        hints(case.index, case.count),
    )?;
    let mut actual = Vec::new();
    for series in selected {
        let series = series?;
        actual.push(ExpectedSeries {
            labels: owned(series.labels()),
            timestamps: series
                .samples()?
                .map(|sample| sample.map(|s| s.timestamp))
                .collect::<Result<Vec<_>>>()?,
        });
    }
    assert_eq!(
        actual, case.series,
        "{} shard {}/{}",
        case.fixture, case.index, case.count
    );
    Ok(())
}

#[test]
fn buffered_shards_match_go_postings_and_queries() -> Result<()> {
    for case in oracle().shards {
        check_block(&Block::open(fixture(&case.fixture))?, &case)?;
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_shards_match_go_postings_and_queries() -> Result<()> {
    for case in oracle().shards {
        // Fixture files stay unchanged throughout the mapping lifetime.
        let block = unsafe { Block::open_mmap(fixture(&case.fixture))? };
        check_block(&block, &case)?;
    }
    Ok(())
}

type Snapshot = BTreeMap<BTreeMap<String, String>, Vec<String>>;

fn expected_shard(snapshot: &Snapshot, shard: Shard) -> Snapshot {
    let oracle = oracle();
    snapshot
        .iter()
        .filter(|(labels, _)| {
            let hash = &oracle
                .hashes
                .iter()
                .find(|case| &case.labels == *labels)
                .expect("Go hash for every series")
                .hash;
            shard.contains_hash(u64::from_str_radix(hash, 16).unwrap())
        })
        .map(|(labels, samples)| (labels.clone(), samples.clone()))
        .collect()
}

#[test]
fn store_shards_partition_merged_samples_and_apply_matchers() -> Result<()> {
    let duplicate = Directory::copy(&fixture("query"));
    let mut meta: serde_json::Value =
        serde_json::from_slice(&fs::read(duplicate.0.join("meta.json"))?)?;
    meta["ulid"] = "00000000000000000000000002".into();
    fs::write(duplicate.0.join("meta.json"), serde_json::to_vec(&meta)?)?;
    let store = Store::from_blocks(vec![
        Block::open(fixture("query"))?,
        Block::open(fixture("index-versions/v1"))?,
        Block::open(&duplicate.0)?,
    ])?;
    assert!(
        store
            .querier(i64::MIN..i64::MAX)?
            .select(&[])?
            .any(|series| series.unwrap().source_count() == 2)
    );
    for matchers in [
        vec![],
        vec![Matcher::not_equal("id", "empty")],
        vec![Matcher::equal("__name__", "absent")],
    ] {
        let query = store.querier(i64::MIN..i64::MAX)?;
        let collect = |hints| -> Result<Snapshot> {
            query
                .select_with_hints(&matchers, hints)?
                .map(|series| {
                    let series = series?;
                    let samples = series
                        .samples()?
                        .map(|s| s.map(|s| format!("{s:?}")))
                        .collect::<Result<Vec<_>>>()?;
                    Ok((owned(series.labels()), samples))
                })
                .collect()
        };
        let baseline = collect(SelectHints::default())?;
        let mut union = Snapshot::new();
        for index in 0..7 {
            let actual = collect(hints(index, 7))?;
            assert_eq!(actual, expected_shard(&baseline, Shard::new(index, 7)?));
            for (labels, samples) in actual {
                assert!(union.insert(labels, samples).is_none());
            }
        }
        assert_eq!(union, baseline);
    }
    Ok(())
}

struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-shards-{}-{}",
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

#[test]
fn tsdb_shards_partition_blocks_head_and_out_of_order_samples() -> Result<()> {
    for name in ["st", "legacy", "counter-hints", "semantic", "checkpoint"] {
        let directory = Directory::copy(&fixture(&format!("tsdb/{name}")));
        // Go DefaultOptions disables head sharding: shard hints then fail.
        let unsharded = Tsdb::open(&directory.0)?;
        assert!(matches!(
            (unsharded
                .querier(i64::MIN..i64::MAX)?
                .select_with_hints(&[], hints(0, 2)))
            .as_ref()
            .map_err(|e| e.kind()),
            Err(ErrorKind::UnsupportedFeature(_))
        ));
        drop(unsharded);
        let db = Tsdb::open_with_options(
            &directory.0,
            ReplayOptions {
                enable_head_sharding: true,
                ..Default::default()
            },
        )?;
        for range in [i64::MIN..i64::MAX, 0..200, 200..201, 0..0] {
            let query = db.querier(range)?;
            let collect = |hints| -> Result<Snapshot> {
                query
                    .select_with_hints(&[], hints)?
                    .map(|series| {
                        let series = series?;
                        let samples = series
                            .samples()?
                            .map(|s| s.map(|s| format!("{s:?}")))
                            .collect::<Result<Vec<_>>>()?;
                        Ok((owned(series.labels()), samples))
                    })
                    .collect()
            };
            let baseline = collect(SelectHints::default())?;
            let mut union = Snapshot::new();
            for index in 0..7 {
                let actual = collect(hints(index, 7))?;
                assert_eq!(
                    actual,
                    expected_shard(&baseline, Shard::new(index, 7)?),
                    "{name}"
                );
                for (labels, samples) in actual {
                    assert!(union.insert(labels, samples).is_none());
                }
            }
            assert_eq!(union, baseline);
        }
    }
    Ok(())
}

#[test]
fn excluded_shards_do_not_read_chunks_or_consume_output_limits() -> Result<()> {
    let block = Block::open(fixture("query"))?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_series: Some(0),
        max_samples: Some(0),
        max_chunk_bytes: Some(0),
        ..Default::default()
    });
    assert!(
        query
            .select_with_hints(&[], hints(0, u64::MAX))?
            .collect::<Result<Vec<_>>>()?
            .is_empty()
    );
    assert!(query.select(&[])?.next().unwrap().is_err());
    let token = CancellationToken::new();
    let query = block.querier(0..21)?.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut selected = query.select_with_hints(&[], hints(0, u64::MAX))?;
    token.cancel();
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(selected.next().is_none());
    Ok(())
}

#[test]
fn sharded_postings_propagate_checksum_errors_once() -> Result<()> {
    let mut bytes = fs::read(fixture("query").join("index"))?;
    let index = Index::from_bytes(bytes.clone())?;
    let reference = index.all_postings().next().unwrap();
    bytes[reference.get() as usize * 16 + 2] ^= 1;
    let index = Index::from_bytes(bytes)?;
    let mut selected = index.sharded_postings(index.all_postings(), Shard::new(0, 1)?);
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert_eq!(selected.size_hint(), (0, Some(0)));
    assert!(selected.next().is_none());
    Ok(())
}

#[test]
fn shard_limits_count_selected_output_and_share_the_query_scope() -> Result<()> {
    let case = oracle()
        .shards
        .into_iter()
        .find(|case| case.fixture == "query" && case.count > 1 && !case.series.is_empty())
        .unwrap();
    let block = Block::open(fixture("query"))?;
    let query = block
        .querier(i64::MIN..i64::MAX)?
        .with_options(QueryOptions {
            max_series: Some(case.series.len()),
            ..Default::default()
        });
    assert_eq!(
        query
            .select_with_hints(&[], hints(case.index, case.count))?
            .collect::<Result<Vec<_>>>()?
            .len(),
        case.series.len()
    );
    let mut again = query.select_with_hints(&[], hints(case.index, case.count))?;
    assert!(matches!(
        again
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "series",
            ..
        }))
    ));
    assert!(again.next().is_none());
    Ok(())
}
