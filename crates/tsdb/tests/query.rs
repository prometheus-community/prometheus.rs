//! Query checks against official Go Select output and reopened block data.
#[path = "support/zst.rs"]
mod zst;

use prometheus_tsdb::ErrorKind;
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Block, Matcher, Querier, Result, Selector};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct ExpectedMatcher {
    kind: String,
    name: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct ExpectedPoint {
    timestamp: i64,
    bits: String,
}

#[derive(Debug, Deserialize)]
struct ExpectedSeries {
    labels: BTreeMap<String, String>,
    samples: Vec<ExpectedPoint>,
}

#[derive(Debug, Deserialize)]
struct ExpectedQuery {
    source: String,
    start: i64,
    end: i64,
    matchers: Vec<ExpectedMatcher>,
    series: Vec<ExpectedSeries>,
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query")
}

fn matcher(expected: &ExpectedMatcher) -> Result<Matcher> {
    match expected.kind.as_str() {
        "=" => Ok(Matcher::equal(&expected.name, &expected.value)),
        "!=" => Ok(Matcher::not_equal(&expected.name, &expected.value)),
        "=~" => Matcher::regex(&expected.name, &expected.value),
        "!~" => Matcher::not_regex(&expected.name, &expected.value),
        other => panic!("unexpected fixture matcher {other}"),
    }
}

#[test]
fn queries_match_go_matchers_and_surviving_samples() -> Result<()> {
    let block = Block::open(fixture())?;
    assert_queries(&block)
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_queries_match_go_matchers_and_surviving_samples() -> Result<()> {
    // SAFETY: These checked-in fixture files stay immutable for the block's lifetime.
    let block = unsafe { Block::open_mmap(fixture())? };
    assert_queries(&block)
}

fn assert_queries(block: &Block) -> Result<()> {
    let expected: Vec<ExpectedQuery> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/matchers.json.zst"
    )))?;
    let expected: Vec<_> = expected
        .into_iter()
        .filter(|case| case.source == "block/query")
        .collect();
    assert_eq!(expected.len(), 1471);
    assert_eq!(
        expected
            .iter()
            .flat_map(|case| &case.series)
            .filter(|series| series.samples.is_empty())
            .count(),
        59
    );
    for (case, expected) in expected.into_iter().enumerate() {
        let query = block.querier(expected.start..expected.end)?;
        let matchers = expected
            .matchers
            .iter()
            .map(matcher)
            .collect::<Result<Vec<_>>>()?;
        let mut selection = query.select(&matchers)?;
        let actual = selection.by_ref().collect::<Result<Vec<_>>>()?;
        assert!(selection.next().is_none());
        assert!(selection.next().is_none());
        assert_eq!(
            actual.len(),
            expected.series.len(),
            "case {case}: {expected:?}"
        );
        for (actual, expected) in actual.iter().zip(&expected.series) {
            let labels: BTreeMap<_, _> = actual
                .labels
                .iter()
                .map(|label| (label.name.to_owned(), label.value.to_owned()))
                .collect();
            assert_eq!(labels, expected.labels, "case {case}");
            let samples = query
                .samples(actual.reference)?
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(samples.len(), expected.samples.len(), "case {case}");
            for (actual, expected) in samples.iter().zip(&expected.samples) {
                assert_eq!(actual.timestamp, expected.timestamp, "case {case}");
                assert_eq!(actual.start_timestamp, None);
                assert_eq!(
                    format!("{:016x}", actual.value.as_float().unwrap().to_bits()),
                    expected.bits,
                    "case {case}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn matchers_are_anchored_dot_matches_newlines_and_errors_are_explicit() -> Result<()> {
    let equal = Matcher::equal("key", "東京");
    assert_eq!(equal.name(), "key");
    assert!(equal.matches("東京"));
    assert!(!equal.matches("東京駅"));
    assert!(Matcher::not_equal("key", "東京").matches(""));
    let regex = Matcher::regex("key", "line.break|東京")?;
    for value in ["line\nbreak", "line-break", "東京"] {
        assert!(regex.matches(value));
    }
    for value in ["", "beforeline-break", "東京駅", "東京\n"] {
        assert!(!regex.matches(value));
    }
    let negative = Matcher::not_regex("key", "line.break|東京")?;
    assert!(!negative.matches("line\nbreak"));
    assert!(negative.matches(""));
    assert!(Matcher::regex("key", "")?.matches(""));
    assert!(!Matcher::regex("key", "")?.matches("x"));
    assert!(!Matcher::not_regex("key", ".*")?.matches(""));
    for pattern in ["[", "(", "a{3,2}", "(?=x)", r"(x)\1"] {
        assert!(Matcher::regex("key", pattern).is_err(), "{pattern}");
        assert!(Matcher::not_regex("key", pattern).is_err(), "{pattern}");
    }
    Ok(())
}

#[test]
fn reversed_ranges_select_straddling_series_and_discovery_includes_deleted_series() -> Result<()> {
    let block = Block::open(fixture())?;
    // Go's mint > maxt selects only chunks straddling the bounds, with empty
    // trimmed iterators (../../testdata/tsdb/empty-range/README.md).
    let reversed = std::ops::Range { start: 1, end: 0 };
    assert!(block.querier(reversed)?.select(&[])?.next().is_none());
    let straddling = block.querier(10..10)?;
    let selected = straddling.select(&[])?.collect::<Result<Vec<_>>>()?;
    assert_eq!(selected.len(), 5);
    for series in selected {
        assert!(straddling.samples(series.reference)?.next().is_none());
    }
    assert_eq!(block.index().len(), 6);
    let query = block.querier(0..21)?;
    assert_eq!(query.select(&[])?.collect::<Result<Vec<_>>>()?.len(), 5);
    assert!(query.label_names(&[])?.contains(&"deleted_only"));
    assert_eq!(
        query.label_values("opt", &[])?,
        ["", "gone", "line\nbreak", "prod", "東京"]
    );
    Ok(())
}

#[test]
fn selected_series_can_outlive_the_query_handle() -> Result<()> {
    let block = Block::open(fixture())?;
    let selected = {
        let query = block.querier(0..21)?;
        let matchers = [Matcher::equal("id", "unicode")];
        query.select(&matchers)?.collect::<Result<Vec<_>>>()?
    };
    assert_eq!(selected.len(), 1);
    assert!(
        selected[0]
            .labels
            .iter()
            .any(|label| label.name == "opt" && label.value == "東京")
    );
    assert_eq!(
        block
            .samples(selected[0].reference, 0..21)?
            .collect::<Result<Vec<_>>>()?
            .len(),
        3
    );
    Ok(())
}

fn selected_ids(query: &Querier<'_>, matchers: &[Matcher]) -> Result<Vec<String>> {
    query
        .select(matchers)?
        .map(|series| {
            Ok(series?
                .labels
                .iter()
                .find(|label| label.name == "id")
                .unwrap()
                .value
                .to_owned())
        })
        .collect()
}

#[test]
fn redundant_and_contradictory_matchers_are_order_independent() -> Result<()> {
    let block = Block::open(fixture())?;
    let query = block.querier(0..21)?;
    let cases = [
        (
            [
                Matcher::not_equal("opt", ""),
                Matcher::equal("opt", "prod"),
                Matcher::regex("opt", "prod|東京")?,
            ],
            vec!["value"],
        ),
        (
            [
                Matcher::regex("opt", "prod||東京")?,
                Matcher::not_equal("opt", "prod"),
                Matcher::not_regex("opt", "東京")?,
            ],
            vec!["empty", "missing"],
        ),
        (
            [
                Matcher::equal("opt", "prod"),
                Matcher::not_equal("opt", "prod"),
                Matcher::regex("opt", ".*")?,
            ],
            vec![],
        ),
        (
            [
                Matcher::equal("id", "unicode"),
                Matcher::equal("id", "unicode"),
                Matcher::regex("opt", "東京")?,
            ],
            vec!["unicode"],
        ),
    ];
    for (matchers, expected) in cases {
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let reordered = order.map(|i| matchers[i].clone());
            assert_eq!(selected_ids(&query, &reordered)?, expected, "{reordered:?}");
        }
    }
    Ok(())
}

#[test]
fn selector_alternation_and_scoped_flags_reach_correct_postings() -> Result<()> {
    let block = Block::open(fixture())?;
    let query = block.querier(0..21)?;
    for (expression, expected) in [
        (
            r#"query_metric{opt=~"(prod||東京)"}"#,
            vec!["empty", "missing", "unicode", "value"],
        ),
        (r#"{opt=~"x||y"}"#, vec!["empty", "missing"]),
        (r#"{opt!~"(x||y)"}"#, vec!["newline", "unicode", "value"]),
        (r#"{opt=~"(?-s:line.*)|東京"}"#, vec!["unicode"]),
        (r#"{opt=~"(?i:PROD)|東京"}"#, vec!["unicode", "value"]),
        (
            r#"{opt=~"(?:prod){0,1}"}"#,
            vec!["empty", "missing", "value"],
        ),
        (r#"query_metric{__name__="other"}"#, vec![]),
        (r#"query_metric{"query_metric",id="empty"}"#, vec!["empty"]),
        (r#"query_metric{"other",id="empty"}"#, vec![]),
    ] {
        let selector = Selector::parse(expression)?;
        assert_eq!(
            selected_ids(&query, selector.matchers())?,
            expected,
            "{expression}"
        );
        let handles = query
            .select_selector(expression)?
            .collect::<Result<Vec<_>>>()?;
        let ids: Vec<_> = handles
            .iter()
            .map(|handle| {
                handle
                    .labels()
                    .iter()
                    .find(|label| label.name == "id")
                    .unwrap()
                    .value
            })
            .collect();
        assert_eq!(ids, expected, "{expression}");
    }
    Ok(())
}

#[test]
fn half_open_ranges_and_tombstones_match_every_fixture_timestamp_boundary() -> Result<()> {
    let block = Block::open(fixture())?;
    assert_timestamp_boundaries(&block)
}

fn assert_timestamp_boundaries(block: &Block) -> Result<()> {
    let boundaries = [i64::MIN, -1, 0, 1, 9, 10, 11, 19, 20, 21, i64::MAX];
    for (start_index, start) in boundaries.iter().enumerate() {
        for end in &boundaries[start_index..] {
            let query = block.querier(*start..*end)?;
            for (id, timestamps) in [
                ("empty", &[0, 10, 20][..]),
                ("missing", &[0, 20][..]),
                ("newline", &[0, 10, 20][..]),
                ("unicode", &[0, 10, 20][..]),
                ("value", &[0, 20][..]),
                ("deleted", &[][..]),
            ] {
                let expected: Vec<_> = timestamps
                    .iter()
                    .copied()
                    .filter(|t| *start <= *t && *t < *end)
                    .collect();
                let handles = query
                    .select_series(&[Matcher::equal("id", id)])?
                    .collect::<Result<Vec<_>>>()?;
                // Go selects the [0, 20] chunk when it straddles start..end,
                // including empty ranges (../../testdata/tsdb/empty-range/README.md).
                assert_eq!(
                    handles.len(),
                    usize::from(id != "deleted" && *start <= 20 && *end > 0),
                    "{start}..{end}, {id}"
                );
                if let Some(handle) = handles.first() {
                    let actual = handle
                        .samples()?
                        .map(|sample| Ok(sample?.timestamp))
                        .collect::<Result<Vec<_>>>()?;
                    assert_eq!(actual, expected, "{start}..{end}, {id}");
                }
            }
        }
    }
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_timestamp_boundaries_match_literal_oracles() -> Result<()> {
    // SAFETY: Checked-in fixture files remain immutable while this block is open.
    let block = unsafe { Block::open_mmap(fixture())? };
    assert_timestamp_boundaries(&block)
}

#[test]
fn independent_queries_do_not_trim_shared_tombstones_or_sample_cursors() -> Result<()> {
    let block = Block::open(fixture())?;
    let query = block.querier(0..21)?;
    let selected = query
        .select_series(&[Matcher::equal("id", "value")])?
        .next()
        .unwrap()?;
    let mut first = selected.samples()?;
    let mut second = selected.samples()?;
    assert_eq!(first.next().unwrap()?.timestamp, 0);
    assert_eq!(first.seek(10).unwrap()?.timestamp, 20);
    for range in [10..11, 0..10, 10..21, 0..21] {
        let narrow = block.querier(range.clone())?;
        let actual = selected_ids(&narrow, &[Matcher::equal("id", "value")])?;
        assert_eq!(actual, ["value"]);
    }
    assert_eq!(second.next().unwrap()?.timestamp, 0);
    assert_eq!(second.next().unwrap()?.timestamp, 20);
    assert!(first.next().is_none());
    assert!(second.next().is_none());
    assert_eq!(selected.samples()?.collect::<Result<Vec<_>>>()?.len(), 2);
    Ok(())
}

#[test]
fn concurrent_queries_share_matchers_without_reordering_or_mutation() -> Result<()> {
    let block = Block::open(fixture())?;
    let query = block.querier(0..21)?;
    let matchers = [
        Matcher::not_equal("opt", ""),
        Matcher::regex("opt", "prod|東京")?,
        Matcher::regex("absent", ".*")?,
    ];
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    for _ in 0..16 {
                        assert_eq!(
                            selected_ids(&query.clone(), &matchers).unwrap(),
                            ["unicode", "value"]
                        );
                        assert_eq!(
                            query.label_values("opt", &matchers).unwrap(),
                            ["prod", "東京"]
                        );
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    });
    assert_eq!(
        matchers.each_ref().map(Matcher::name),
        ["opt", "opt", "absent"]
    );
    assert!(!matchers[0].matches(""));
    assert!(matchers[1].matches("東京"));
    assert!(matchers[2].matches(""));
    Ok(())
}

struct TempFixture(PathBuf);

impl TempFixture {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-query-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        let temp = Self(path);
        fs::create_dir(temp.0.join("chunks")).unwrap();
        for name in ["index", "meta.json", "tombstones", "chunks/000001"] {
            fs::copy(fixture().join(name), temp.0.join(name)).unwrap();
        }
        temp
    }
}

impl Drop for TempFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn selected_chunk_errors_are_lazy_and_sample_iterators_fuse() -> Result<()> {
    let original = Block::open(fixture())?;
    let series = original
        .index()
        .series()
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .find(|series| {
            series
                .labels
                .iter()
                .any(|label| label.name == "id" && label.value == "value")
        })
        .unwrap();
    let reference = series.chunks[0].reference.get();
    assert_eq!(reference >> 32, 0);
    let temp = TempFixture::new();
    let path = temp.0.join("chunks/000001");
    let mut bytes = fs::read(&path)?;
    bytes[(reference & 0xffff_ffff) as usize + 3] ^= 1;
    fs::write(path, bytes)?;
    let block = Block::open(&temp.0)?;
    let query = block.querier(0..21)?;
    let matching = [Matcher::equal("id", "value")];
    let mut selected = query.select(&matching)?;
    let series = selected.next().unwrap()?;
    let mut samples = query.samples(series.reference)?;
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::ChecksumMismatch))
    ));
    assert!(samples.next().is_none());
    assert!(selected.next().is_none());
    assert!(selected.next().is_none());
    assert_eq!(selected.size_hint(), (0, Some(0)));
    assert_eq!(query.label_names(&matching)?, ["__name__", "id", "opt"]);
    assert_eq!(query.label_values("opt", &matching)?, ["prod"]);
    assert_eq!(
        query
            .select(&[Matcher::equal("id", "unicode")])?
            .collect::<Result<Vec<_>>>()?
            .len(),
        1
    );
    Ok(())
}

#[test]
fn whole_chunk_tombstones_skip_missing_payloads() -> Result<()> {
    let temp = TempFixture::new();
    // Keep only the 8-byte segment header so `Block::open` succeeds while every
    // chunk payload is missing.
    let segment = temp.0.join("chunks/000001");
    let mut bytes = fs::read(&segment)?;
    bytes.truncate(8);
    fs::write(&segment, bytes)?;
    let block = Block::open(&temp.0)?;
    let query = block.querier(0..21)?;
    let selected = query.select(&[])?.collect::<Result<Vec<_>>>()?;
    assert_eq!(selected.len(), 5);
    let deleted = block.index().postings("id", "deleted")?.next().unwrap();
    assert!(query.samples(deleted)?.next().is_none());
    let partial = block.index().postings("id", "value")?.next().unwrap();
    assert!(query.samples(partial)?.next().unwrap().is_err());
    Ok(())
}
