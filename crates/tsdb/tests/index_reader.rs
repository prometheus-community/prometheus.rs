//! Persisted index helper results from the pinned Go IndexReader.

use std::{collections::BTreeMap, fs, path::PathBuf};

#[cfg(feature = "mmap")]
use prometheus_tsdb::Block;
use prometheus_tsdb::{Index, MergedPostings, Result, SeriesRef, Shard};
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    path: String,
    symbols: Vec<String>,
    targets: Vec<u64>,
    queries: Vec<Query>,
}

#[derive(Debug, Deserialize)]
struct Query {
    operation: String,
    name: String,
    values: Option<Vec<String>>,
    filter: String,
    input: Option<Vec<u64>>,
    refs: Vec<u64>,
    label_names: Vec<String>,
    seek: Option<Vec<Option<u64>>>,
    shards: Vec<Vec<u64>>,
}

fn fixture(path: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(path)
}

fn merged<'a>(index: &'a Index, query: &Query) -> Result<MergedPostings<'a>> {
    match query.operation.as_str() {
        "values" => index.postings_for_values(&query.name, query.values.as_ref().unwrap()),
        "all" => index.postings_for_all_label_values(&query.name),
        "filter" => {
            index.postings_for_label_matching(&query.name, |value| match query.filter.as_str() {
                "all" => true,
                "none" => false,
                "even_bytes" => value.len().is_multiple_of(2),
                "contains_zero" => value.contains('0'),
                other => panic!("unknown filter {other}"),
            })
        }
        other => panic!("unknown operation {other}"),
    }
}

fn check(index: &Index, expected: &Fixture) -> Result<()> {
    let symbols = index.symbols();
    assert_eq!(symbols.len(), expected.symbols.len());
    assert_eq!(symbols.collect::<Vec<_>>(), expected.symbols);
    assert_eq!(
        index.symbols().rev().collect::<Vec<_>>(),
        expected.symbols.iter().rev().collect::<Vec<_>>()
    );
    let all = index.all_postings().collect::<Vec<_>>();
    let reference = |value: u64| {
        *all.iter()
            .find(|reference| reference.get() == value)
            .unwrap()
    };
    for query in &expected.queries {
        let refs = if query.operation == "sorted" {
            let input = query
                .input
                .as_ref()
                .unwrap()
                .iter()
                .map(|&value| reference(value));
            index.sorted_postings(input).collect::<Vec<_>>()
        } else {
            let mut postings = merged(index, query)?;
            for (&target, expected) in expected.targets.iter().zip(query.seek.as_ref().unwrap()) {
                assert_eq!(
                    postings.seek(reference(target)).map(SeriesRef::get),
                    *expected,
                    "{query:?}"
                );
            }
            assert!(postings.next().is_none());
            assert!(postings.seek(all[0]).is_none());
            merged(index, query)?.collect()
        };
        assert_eq!(
            refs.iter()
                .map(|reference| reference.get())
                .collect::<Vec<_>>(),
            query.refs,
            "{query:?}"
        );
        assert_eq!(
            index.label_names_for(refs.iter().copied())?,
            query.label_names,
            "{query:?}"
        );
        for (shard, expected_refs) in query.shards.iter().enumerate() {
            let shard = Shard::new(shard as u64, 3)?;
            let actual = if query.operation == "sorted" {
                index
                    .sharded_postings(refs.iter().copied(), shard)
                    .collect::<Result<Vec<_>>>()?
            } else {
                index
                    .sharded_postings(merged(index, query)?, shard)
                    .collect::<Result<Vec<_>>>()?
            };
            assert_eq!(
                actual
                    .iter()
                    .map(|reference| reference.get())
                    .collect::<Vec<_>>(),
                *expected_refs,
                "{query:?}"
            );
            if query.operation != "sorted" {
                let mut postings = index.sharded_postings(merged(index, query)?, shard);
                let mut expected_refs = expected_refs.iter().copied();
                for &target in &expected.targets {
                    let expected = expected_refs.find(|&value| value >= target);
                    assert_eq!(
                        postings
                            .seek(reference(target))
                            .transpose()?
                            .map(SeriesRef::get),
                        expected
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn buffered_helpers_match_go_without_chunk_files() -> Result<()> {
    let oracle: Vec<Fixture> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/index-reader.json")).unwrap();
    for expected in oracle {
        // Opening only index bytes proves that these helpers need no chunk files.
        let index = Index::from_bytes(fs::read(fixture(&expected.path).join("index"))?)?;
        check(&index, &expected)?;
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_helpers_match_go() -> Result<()> {
    let oracle: Vec<Fixture> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/index-reader.json")).unwrap();
    for expected in oracle {
        // Checked-in files remain unchanged for the mapping lifetime.
        let block = unsafe { Block::open_mmap(fixture(&expected.path))? };
        check(block.index(), &expected)?;
    }
    Ok(())
}

#[derive(Debug, Deserialize, PartialEq)]
struct Chunk {
    min_time: i64,
    max_time: i64,
    reference: u64,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Indexed {
    reference: u64,
    labels: BTreeMap<String, String>,
    chunks: Vec<Chunk>,
}

#[test]
fn repeated_chunk_references_decode_like_go() -> Result<()> {
    // Go's index writer accepts equal chunk references within a series and
    // encodes the repeat as a zero delta.
    let dir = fixture("index-chunk-refs");
    let expected: Vec<Indexed> =
        serde_json::from_slice(&fs::read(dir.join("expected.json"))?).unwrap();
    let index = Index::from_bytes(fs::read(dir.join("index"))?)?;
    let actual = index
        .series()
        .map(|series| {
            let series = series?;
            Ok(Indexed {
                reference: series.reference.get(),
                labels: series
                    .labels
                    .iter()
                    .map(|label| (label.name.to_owned(), label.value.to_owned()))
                    .collect(),
                chunks: series
                    .chunks
                    .iter()
                    .map(|chunk| Chunk {
                        min_time: chunk.min_time,
                        max_time: chunk.max_time,
                        reference: chunk.reference.get(),
                    })
                    .collect(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(actual, expected);
    Ok(())
}
