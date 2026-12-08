//! Selection hints compared with official Go block and merged queriers.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, Matcher, QueryOptions, ReplayOptions, Result, SelectHints, Shard, Store, Tsdb,
};
use prometheus_tsdb::{CounterResetHint, Sample, SampleValue, Span};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize)]
struct Predicate {
    kind: String,
    name: String,
    value: String,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Series {
    points: Option<Vec<Value>>,
    seek: Option<Vec<Option<Value>>>,
    labels: BTreeMap<String, String>,
    times: Vec<i64>,
}
#[derive(Debug, Deserialize)]
struct Candidate {
    labels: BTreeMap<String, String>,
    point: Value,
}

#[derive(Debug, Deserialize)]
struct Case {
    #[serde(default)]
    candidates: Vec<Candidate>,
    select_start: Option<i64>,
    select_end: Option<i64>,
    #[serde(default)]
    function: String,
    #[serde(default)]
    untrimmed: bool,
    source: String,
    start: i64,
    end: i64,
    limit: usize,
    shard_index: u64,
    shard_count: u64,
    matchers: Vec<Predicate>,
    series: Vec<Series>,
}
fn bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}
fn floats(v: &[f64]) -> Vec<String> {
    v.iter().copied().map(bits).collect()
}
fn spans(v: &[Span]) -> Vec<Value> {
    v.iter()
        .map(|s| json!({"Offset":s.offset,"Length":s.length}))
        .collect()
}
fn hint(h: CounterResetHint) -> u8 {
    match h {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}
fn point(sample: Sample<SampleValue>) -> Value {
    let mut p = json!({"time":sample.timestamp,"start":sample.start_timestamp.unwrap_or(0)});
    macro_rules! common {
        ($h:ident) => {{
            p["hint"] = json!(hint($h.counter_reset_hint));
            p["schema"] = json!($h.schema);
            p["threshold"] = json!(bits($h.zero_threshold));
            p["sum"] = json!(bits($h.sum));
            p["positive"] = json!(spans(&$h.positive_spans));
            p["negative"] = json!(spans(&$h.negative_spans));
            p["custom"] = json!(floats(&$h.custom_values));
        }};
    }
    match sample.value {
        SampleValue::Histogram(h) => {
            common!(h);
            p["kind"] = json!("integer");
            p["count"] = json!(h.count);
            p["zero"] = json!(h.zero_count);
            p["pb"] = json!(h.positive_buckets);
            p["nb"] = json!(h.negative_buckets);
        }
        SampleValue::FloatHistogram(h) => {
            common!(h);
            p["kind"] = json!("float");
            p["count"] = json!(bits(h.count));
            p["zero"] = json!(bits(h.zero_count));
            p["pb"] = json!(floats(&h.positive_buckets));
            p["nb"] = json!(floats(&h.negative_buckets));
        }
        SampleValue::Float(value) => {
            p = json!({"time":sample.timestamp,"start":sample.start_timestamp.unwrap_or(0),
            "kind":"scalar","hint":0,"schema":0,"threshold":"","sum":"","count":null,
            "zero":null,"positive":[],"negative":[],"pb":[],"nb":[],"custom":[],"value":bits(value)});
        }
    }
    p
}
fn normalize(point: &mut Value) {
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if point[field].is_null() {
            point[field] = json!([]);
        }
    }
}

fn check_point(
    got: &Value,
    expected: &Value,
    case: &Case,
    labels: &BTreeMap<String, String>,
    context: &str,
) {
    if got == expected {
        return;
    }
    assert_eq!(got["time"], expected["time"], "{context}");
    assert_eq!(
        case.source, "store/merge",
        "{context}: {got:?} != {expected:?}"
    );
    let mut got_value = got.clone();
    let mut expected_value = expected.clone();
    got_value.as_object_mut().unwrap().remove("hint");
    expected_value.as_object_mut().unwrap().remove("hint");
    assert_ne!(
        got_value, expected_value,
        "{context}: a reset-hint mismatch is not an arbitrary duplicate choice"
    );
    assert!(
        case.candidates
            .iter()
            .any(|c| &c.labels == labels && &c.point == got),
        "{context}: output is not an independently queried source sample: {got:?}"
    );
    assert!(
        case.candidates
            .iter()
            .any(|c| &c.labels == labels && &c.point == expected),
        "{context}: Go output is not an independently queried source sample: {expected:?}"
    );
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
            "tsdb-select-limit-{}-{}",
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
    ($reader:expr,$method:ident,$cases:expr) => {{
        for case in $cases {
            let series_only = case.function == "series";
            let query = $reader
                .querier(case.start..case.end)?
                .with_options(QueryOptions {
                    max_samples: series_only.then_some(0),
                    max_chunk_bytes: series_only.then_some(0),
                    ..Default::default()
                });
            let hints = SelectHints {
                range: case
                    .select_start
                    .zip(case.select_end)
                    .map(|(start, end)| start..end),
                series_only,
                disable_trimming: case.untrimmed,
                limit: case.limit,
                shard: if case.shard_count == 0 {
                    None
                } else {
                    Some(Shard::new(case.shard_index, case.shard_count)?)
                },
            };
            let matchers = case
                .matchers
                .iter()
                .map(|p| match p.kind.as_str() {
                    "=" => Ok(Matcher::equal(&p.name, &p.value)),
                    "!=" => Ok(Matcher::not_equal(&p.name, &p.value)),
                    "=~" => Matcher::regex(&p.name, &p.value),
                    _ => panic!("unknown matcher"),
                })
                .collect::<Result<Vec<_>>>()?;
            let mut actual = Vec::new();
            for s in query.$method(&matchers, hints.clone())? {
                let s = s?;
                if series_only {
                    assert!(s.float_histogram_samples()?.next().is_none());
                    let mut empty = s.samples()?;
                    for timestamp in [i64::MIN, case.start, case.end, i64::MAX] {
                        assert!(empty.seek(timestamp).is_none());
                        assert!(empty.next().is_none());
                    }
                }
                let samples = s.samples()?.collect::<Result<Vec<_>>>()?;
                let points = case
                    .select_start
                    .map(|_| samples.iter().cloned().map(point).collect());
                let seek = if let Some(start) = case.select_start {
                    let end = case.select_end.unwrap();
                    let mut iterator = s.samples()?;
                    Some(
                        [i64::MIN, start, end - 1, end, i64::MAX, case.start]
                            .into_iter()
                            .map(|t| iterator.seek(t).transpose().map(|v| v.map(point)))
                            .collect::<Result<Vec<_>>>()?,
                    )
                } else {
                    None
                };
                actual.push(Series {
                    points,
                    seek,
                    labels: s
                        .labels()
                        .iter()
                        .map(|l| (l.name.to_owned(), l.value.to_owned()))
                        .collect(),
                    times: samples.iter().map(|s| s.timestamp).collect(),
                });
            }
            let context = format!("{} original={}..{} selection={:?}..{:?} untrimmed={} function={} limit={} shard={}", case.source, case.start, case.end, case.select_start, case.select_end, case.untrimmed, case.function,case.limit,case.shard_count);
            assert_eq!(actual.len(), case.series.len(), "{context}");
            for (got, expected) in actual.iter().zip(&case.series) {
                let labels = got.labels.clone();
                assert_eq!(got.labels,expected.labels,"{context}");
                assert_eq!(got.times,expected.times,"{context}");
                assert_eq!(got.points.as_ref().map(Vec::len),expected.points.as_ref().map(Vec::len),"{context}");
                assert_eq!(got.seek.as_ref().map(Vec::len),expected.seek.as_ref().map(Vec::len),"{context}");
                if let (Some(got), Some(expected)) = (&got.points, &expected.points) {
                    for (index, (got, expected)) in got.iter().zip(expected).enumerate() { check_point(got, expected, case, &labels, &format!("{context} point={index}")); }
                }
                if let (Some(got), Some(expected)) = (&got.seek, &expected.seek) {
                    for (index, (got, expected)) in got.iter().zip(expected).enumerate() { match (got, expected) {
                            (Some(got), Some(expected)) => check_point(got, expected, case, &labels, &format!("{context} seek={index}")),
                            _ => assert_eq!(got, expected, "{context} seek={index}"),
                        } }
                }
            }

        }
    }};
}

fn database_directory(source: &str) -> Directory {
    if source == "tsdb/block" {
        let dir = Directory::copy(&fixture("query"));
        let meta: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.0.join("meta.json")).unwrap()).unwrap();
        let block = dir.0.join(meta["ulid"].as_str().unwrap());
        fs::create_dir(&block).unwrap();
        for name in ["index", "meta.json", "chunks", "tombstones"] {
            let from = dir.0.join(name);
            if from.exists() {
                fs::rename(from, block.join(name)).unwrap();
            }
        }
        dir
    } else {
        Directory::copy(&fixture(source))
    }
}

#[test]
fn limits_match_go_source_shortcuts_shards_and_grouping() -> Result<()> {
    run(
        false,
        &zst::text(include_bytes!(
            "../../../testdata/tsdb/select-limits.json.zst"
        )),
        5280,
    )
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_limits_match_go() -> Result<()> {
    run(
        true,
        &zst::text(include_bytes!(
            "../../../testdata/tsdb/select-limits.json.zst"
        )),
        5280,
    )
}

#[allow(unsafe_code)]
fn run(mapped: bool, json: &str, count: usize) -> Result<()> {
    let mut cases: Vec<Case> = serde_json::from_str(json)?;
    for case in &mut cases {
        for p in &mut case.candidates {
            normalize(&mut p.point);
        }
        for series in &mut case.series {
            for p in series.points.iter_mut().flatten() {
                normalize(p);
            }
            for p in series.seek.iter_mut().flatten().flatten() {
                normalize(p);
            }
        }
    }
    assert_eq!(cases.len(), count);
    for source in cases
        .iter()
        .map(|c| c.source.as_str())
        .collect::<std::collections::BTreeSet<_>>()
    {
        let cases = cases.iter().filter(|c| c.source == source);
        let open = |path: &Path| -> Result<Block> {
            #[cfg(feature = "mmap")]
            if mapped {
                return unsafe { Block::open_mmap(path) };
            }
            let _ = mapped;
            Block::open(path)
        };
        if let Some(block) = source.strip_prefix("block/") {
            let path = if block == "query" {
                fixture("query")
            } else {
                fixture(&format!("index-versions/{block}"))
            };
            let block = open(&path)?;
            check!(block, select_series_with_hints, cases);
        } else if source.starts_with("store/") {
            let duplicate;
            let store = if source == "store/duplicate" {
                duplicate = duplicate_block();
                Store::from_blocks(vec![open(&fixture("query"))?, open(&duplicate.0)?])?
            } else if source == "store/mixed" {
                Store::from_blocks(vec![
                    open(&fixture("query"))?,
                    open(&fixture("index-versions/v1"))?,
                ])?
            } else if source == "store/query" {
                Store::from_blocks(vec![open(&fixture("query"))?])?
            } else {
                Store::from_blocks(
                    [
                        "00000000000000000000000001",
                        "00000000000000000000000002",
                        "00000000000000000000000003",
                    ]
                    .iter()
                    .map(|id| open(&fixture("store-merge").join(id)))
                    .collect::<Result<_>>()?,
                )?
            };
            check!(store, select_with_hints, cases);
        } else {
            let dir = database_directory(source);
            let opts = ReplayOptions {
                // The Go oracle reopens with EncXOR2.
                float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
                // Go oracle generators set EnableSharding = true.
                enable_head_sharding: true,
                samples_per_chunk: 4,
                out_of_order_cap_max: 2,
                ..Default::default()
            };
            #[cfg(feature = "mmap")]
            let db = if mapped {
                unsafe { Tsdb::open_mmap_with_options(&dir.0, opts)? }
            } else {
                Tsdb::open_with_options(&dir.0, opts)?
            };
            #[cfg(not(feature = "mmap"))]
            let db = Tsdb::open_with_options(&dir.0, opts)?;
            check!(db, select_with_hints, cases);
        }
    }
    Ok(())
}

fn duplicate_block() -> Directory {
    let dir = Directory::copy(&fixture("query"));
    let path = dir.0.join("meta.json");
    let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    meta["ulid"] = "00000000000000000000000004".into();
    fs::write(path, serde_json::to_vec(&meta).unwrap()).unwrap();
    dir
}

#[test]
fn truncation_counts_unique_output_without_consuming_extra_quota() -> Result<()> {
    let dir = duplicate_block();
    let store = Store::from_blocks(vec![Block::open(fixture("query"))?, Block::open(&dir.0)?])?;
    let query = store.querier(0..21)?.with_options(QueryOptions {
        max_series: Some(1),
        max_chunk_bytes: Some(0),
        ..Default::default()
    });
    let hints = SelectHints {
        limit: 1,
        ..Default::default()
    };
    let mut selected = query.select_with_hints(&[], hints.clone())?;
    let first = selected.next().unwrap()?;
    assert_eq!(first.source_count(), 2);
    assert!(selected.next().is_none());
    assert!(selected.next().is_none());
    assert!(matches!(
        (query.select_with_hints(&[], hints.clone())?.next())
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "series",
            ..
        }))
    ));
    let options = QueryOptions::default();
    let token = options.cancellation.clone();
    let cancelled = store.querier(0..21)?.with_options(options);
    let mut selected = cancelled.select_with_hints(&[], hints.clone())?;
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
fn empty_head_participation_enables_truncation_but_single_block_does_not() -> Result<()> {
    let dir = database_directory("tsdb/block");
    let db = Tsdb::open(&dir.0)?;
    let hints = SelectHints {
        limit: 1,
        ..Default::default()
    };
    for (end, truncated) in [(21, false), (22, true)] {
        let query = db.querier(0..end)?.with_options(QueryOptions {
            max_series: Some(1),
            max_chunk_bytes: Some(0),
            ..Default::default()
        });
        let mut selected = query.select_with_hints(&[], hints.clone())?;
        assert!(selected.next().unwrap().is_ok());
        if truncated {
            assert!(selected.next().is_none());
        } else {
            assert!(matches!(
                selected
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind())),
                Some(Err(ErrorKind::LimitExceeded {
                    resource: "series",
                    ..
                }))
            ));
        }
        assert!(selected.next().is_none());
    }
    Ok(())
}

#[test]
fn series_only_and_inert_hints_match_go() -> Result<()> {
    run(
        false,
        &zst::text(include_bytes!(
            "../../../testdata/tsdb/series-only.json.zst"
        )),
        3168,
    )
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_series_only_and_inert_hints_match_go() -> Result<()> {
    run(
        true,
        &zst::text(include_bytes!(
            "../../../testdata/tsdb/series-only.json.zst"
        )),
        3168,
    )
}

#[test]
fn series_only_preserves_limits_and_does_not_consume_sample_quota() -> Result<()> {
    let directory = database_directory("tsdb/st");
    let db = Tsdb::open_with_options(
        &directory.0,
        ReplayOptions {
            // The Go oracle reopens with EncXOR2.
            float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
            // Go oracle generators set EnableSharding = true.
            enable_head_sharding: true,
            samples_per_chunk: 4,
            out_of_order_cap_max: 2,
            ..Default::default()
        },
    )?;
    let query = db.querier(i64::MIN..i64::MAX)?.with_options(QueryOptions {
        max_series: Some(1),
        max_samples: Some(0),
        max_chunk_bytes: Some(0),
        ..Default::default()
    });
    let hints = SelectHints {
        series_only: true,
        ..Default::default()
    };
    let mut selected = query.select_with_hints(&[], hints.clone())?;
    let series = selected.next().unwrap()?;
    assert!(series.samples()?.next().is_none());
    assert!(series.float_histogram_samples()?.seek(i64::MIN).is_none());
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "series",
            ..
        }))
    ));
    assert!(selected.next().is_none());
    assert!(selected.next().is_none());
    let options = QueryOptions::default();
    let token = options.cancellation.clone();
    let query = db.querier(i64::MIN..i64::MAX)?.with_options(options);
    let series = query
        .select_with_hints(&[], hints.clone())?
        .next()
        .unwrap()?;
    let mut samples = series.samples()?;
    token.cancel();
    assert!(matches!(
        samples
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(samples.next().is_none());
    assert!(matches!(
        series.samples().as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    Ok(())
}

#[test]
fn series_only_ignores_corrupt_payloads_but_normal_samples_fail() -> Result<()> {
    let directory = Directory::copy(&fixture("query"));
    for entry in fs::read_dir(directory.0.join("chunks"))? {
        let path = entry?.path();
        let mut bytes = fs::read(&path)?;
        bytes[8..].fill(0xff);
        fs::write(path, bytes)?;
    }
    let block = Block::open(&directory.0)?;
    let query = block.querier(i64::MIN..i64::MAX)?;
    let mut saw_error = false;
    for s in query.select_series(&[])? {
        if s?.samples()?.any(|s| s.is_err()) {
            saw_error = true;
        }
    }
    assert!(saw_error);
    let hints = SelectHints {
        series_only: true,
        ..Default::default()
    };
    let handles = query
        .select_series_with_hints(&[], hints.clone())?
        .collect::<Result<Vec<_>>>()?;
    assert!(!handles.is_empty());
    for handle in handles {
        assert!(handle.samples()?.next().is_none());
        assert!(handle.float_histogram_samples()?.next().is_none());
    }
    let store = Store::from_blocks(vec![block])?;
    for handle in store
        .querier(i64::MIN..i64::MAX)?
        .select_with_hints(&[], hints.clone())?
    {
        assert!(handle?.samples()?.next().is_none());
    }
    Ok(())
}

#[test]
fn selection_ranges_match_go_source_windows() -> Result<()> {
    run(
        false,
        &zst::text(include_bytes!(
            "../../../testdata/tsdb/selection-range.json.zst"
        )),
        12672,
    )
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_selection_ranges_match_go_source_windows() -> Result<()> {
    run(
        true,
        &zst::text(include_bytes!(
            "../../../testdata/tsdb/selection-range.json.zst"
        )),
        12672,
    )
}

#[test]
fn selection_ranges_validate_before_work_and_preserve_cancellation() -> Result<()> {
    let block = Block::open(fixture("query"))?;
    let store = Store::from_blocks(vec![Block::open(fixture("query"))?])?;
    let directory = database_directory("tsdb/st");
    let db = Tsdb::open(&directory.0)?;
    macro_rules! check {
        ($reader:expr, $method:ident) => {{
            let options = QueryOptions {
                max_memory_bytes: Some(0),
                max_samples: Some(0),
                max_chunk_bytes: Some(0),
                max_series: Some(0),
                ..Default::default()
            };
            let token = options.cancellation.clone();
            let query = $reader.querier(i64::MIN..i64::MAX)?.with_options(options);
            // Like Go, empty and reversed hints are accepted and still read
            // postings, so they share the memory limit (empty-range oracle).
            let mut hints = SelectHints {
                range: Some(std::ops::Range { start: 11, end: 10 }),
                ..Default::default()
            };
            assert!(matches!(
                (query.$method(&[], hints.clone()))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::LimitExceeded {
                    resource: "memory bytes",
                    ..
                })
            ));
            hints.range = Some(0..21);
            assert!(matches!(
                (query.$method(&[], hints.clone()))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::LimitExceeded {
                    resource: "memory bytes",
                    ..
                })
            ));
            hints.range = Some(10..10);
            token.cancel();
            assert!(matches!(
                (query.$method(&[], hints.clone()))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::Cancelled)
            ));
            let options = QueryOptions::default();
            let token = options.cancellation.clone();
            let query = $reader.querier(i64::MIN..i64::MAX)?.with_options(options);
            hints.range = Some(i64::MIN..i64::MAX);
            let mut cancelled = query.$method(&[], hints)?;
            token.cancel();
            assert!(matches!(
                cancelled
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind())),
                Some(Err(ErrorKind::Cancelled))
            ));
            assert!(cancelled.next().is_none());
        }};
    }
    check!(block, select_series_with_hints);
    check!(store, select_with_hints);
    check!(db, select_with_hints);
    Ok(())
}

#[test]
fn selection_range_overrides_are_local_to_handles() -> Result<()> {
    let block = Block::open(fixture("query"))?;
    let query = block.querier(0..1)?;
    let hints = SelectHints {
        range: Some(20..21),
        ..Default::default()
    };
    let handles = query
        .select_series_with_hints(&[], hints)?
        .collect::<Result<Vec<_>>>()?;
    assert!(!handles.is_empty());
    let mut count = 0;
    for handle in handles {
        for sample in handle.samples()? {
            assert_eq!(sample?.timestamp, 20);
            count += 1;
        }
    }
    assert!(count > 0);
    let mut count = 0;
    for handle in query.select_series(&[])? {
        for sample in handle?.samples()? {
            assert_eq!(sample?.timestamp, 0);
            count += 1;
        }
    }
    assert!(count > 0);
    let store = Store::from_blocks(vec![block])?;
    assert!(
        store
            .querier(-100..-50)?
            .select_with_hints(
                &[],
                SelectHints {
                    range: Some(0..21),
                    ..Default::default()
                }
            )?
            .next()
            .is_none()
    );
    Ok(())
}
