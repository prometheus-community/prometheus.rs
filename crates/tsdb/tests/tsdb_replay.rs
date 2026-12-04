//! Full-directory interoperability against reopened official Prometheus TSDBs.

use prometheus_tsdb::{
    CounterResetHint, Matcher, Sample, SampleValue, Span, Tsdb, WalReader, WalRecord, decode_record,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    ops::Deref,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

/// The Go oracle reopens `st` and `checkpoint` with `EncXOR2`, which keeps
/// float start timestamps. `legacy` keeps XOR2 too, as it was checked with it.
fn options() -> prometheus_tsdb::ReplayOptions {
    prometheus_tsdb::ReplayOptions {
        float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
        ..Default::default()
    }
}

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb/tsdb")
        .join(name)
}

struct FixtureDirectory(PathBuf);

impl FixtureDirectory {
    fn copy(name: &str) -> Self {
        fn copy_tree(source: &Path, target: &Path) {
            fs::create_dir(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                if entry.file_name() == "lock" {
                    continue;
                }
                let destination = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_tree(&entry.path(), &destination);
                } else {
                    fs::copy(entry.path(), destination).unwrap();
                }
            }
        }
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-replay-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let directory = Self(path);
        copy_tree(&fixture(name), &directory.0);
        directory
    }
}

impl Drop for FixtureDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct CopiedDatabase {
    // Drop the database and its lock before removing the copied files.
    database: Tsdb,
    _directory: FixtureDirectory,
}

impl CopiedDatabase {
    fn open(name: &str) -> Self {
        let directory = FixtureDirectory::copy(name);
        let database = Tsdb::open_with_options(&directory.0, options()).unwrap();
        Self {
            database,
            _directory: directory,
        }
    }
}

impl Deref for CopiedDatabase {
    type Target = Tsdb;
    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

fn bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

fn float_bits(values: &[f64]) -> Vec<String> {
    values.iter().copied().map(bits).collect()
}

fn spans(values: &[Span]) -> Vec<Value> {
    values
        .iter()
        .map(|span| json!({"offset": span.offset, "length": span.length}))
        .collect()
}

fn hint(value: CounterResetHint) -> u8 {
    match value {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}

fn sample_json(sample: &Sample<SampleValue>) -> Value {
    let mut value = json!({
        "timestamp": sample.timestamp,
        "start_timestamp": sample.start_timestamp,
    });
    match &sample.value {
        SampleValue::Float(number) => {
            value["kind"] = "float".into();
            value["value_bits"] = bits(*number).into();
        }
        SampleValue::Histogram(histogram) => {
            value["kind"] = "histogram".into();
            value["histogram"] = json!({
                "counter_reset_hint": hint(histogram.counter_reset_hint),
                "schema": histogram.schema,
                "zero_threshold_bits": bits(histogram.zero_threshold),
                "zero_count": histogram.zero_count,
                "count": histogram.count,
                "sum_bits": bits(histogram.sum),
                "positive_spans": spans(&histogram.positive_spans),
                "negative_spans": spans(&histogram.negative_spans),
                "positive_buckets": histogram.positive_buckets,
                "negative_buckets": histogram.negative_buckets,
                "custom_values_bits": float_bits(&histogram.custom_values),
            });
        }
        SampleValue::FloatHistogram(histogram) => {
            value["kind"] = "float_histogram".into();
            value["histogram"] = json!({
                "counter_reset_hint": hint(histogram.counter_reset_hint),
                "schema": histogram.schema,
                "zero_threshold_bits": bits(histogram.zero_threshold),
                "zero_count_bits": bits(histogram.zero_count),
                "count_bits": bits(histogram.count),
                "sum_bits": bits(histogram.sum),
                "positive_spans": spans(&histogram.positive_spans),
                "negative_spans": spans(&histogram.negative_spans),
                "positive_buckets_bits": float_bits(&histogram.positive_buckets),
                "negative_buckets_bits": float_bits(&histogram.negative_buckets),
                "custom_values_bits": float_bits(&histogram.custom_values),
            });
        }
    }
    value
}

fn assert_database(name: &str) -> CopiedDatabase {
    let database = CopiedDatabase::open(name);
    assert_database_view(name, &database);
    database
}

fn assert_database_view(name: &str, database: &Tsdb) {
    let path = fixture(name);
    let expected: Value =
        serde_json::from_slice(&fs::read(path.join("expected.json")).unwrap()).unwrap();
    let query = database.querier(i64::MIN..i64::MAX).unwrap();
    let mut actual = Vec::new();
    for series in query.select(&[]).unwrap() {
        let series = series.unwrap();
        let labels = series
            .labels()
            .iter()
            .map(|label| (label.name, label.value))
            .collect::<BTreeMap<_, _>>();
        let samples = series
            .samples()
            .unwrap()
            .map(|sample| sample_json(&sample.unwrap()))
            .collect::<Vec<_>>();
        actual.push(json!({"labels":labels,"samples":samples}));
    }
    let expected_series = expected["series"].as_array().unwrap();
    assert_eq!(actual.len(), expected_series.len(), "fixture {name}");
    for (actual, expected) in actual.iter().zip(expected_series) {
        assert_eq!(actual["labels"], expected["labels"], "fixture {name}");
        let samples = actual["samples"].as_array().unwrap();
        let expected_samples = expected["samples"].as_array().unwrap();
        assert_eq!(
            samples.len(),
            expected_samples.len(),
            "fixture {name}, labels {}",
            actual["labels"]
        );
        for (sample, expected) in samples.iter().zip(expected_samples) {
            assert_eq!(
                sample, expected,
                "fixture {name}, labels {}",
                actual["labels"]
            );
        }
    }
}

#[test]
fn legacy_blocks_head_chunks_wal_and_wbl_match_go() {
    let database = assert_database("legacy");
    assert_eq!(database.store().blocks().len(), 1);
    let stats = database.replay_stats();
    assert!(stats.head_chunks > 0);
    assert!(stats.samples > 0);
    assert!(stats.wal_records > 0);
    assert!(stats.wbl_records > 0);
    assert!(stats.samples_in_chunks > 0);
}

#[test]
fn start_timestamp_blocks_head_chunks_wal_and_wbl_match_go() {
    let database = assert_database("st");
    assert_eq!(database.store().blocks().len(), 1);
    assert!(database.replay_stats().head_chunks > 0);
    assert!(database.replay_stats().wbl_records > 0);
    let query = database.querier(100..501).unwrap();
    for series in query.select(&[]).unwrap() {
        for sample in series.unwrap().samples().unwrap() {
            assert!(sample.unwrap().start_timestamp.is_some());
        }
    }
}

#[test]
fn latest_checkpoint_cutoff_aliases_and_tombstones_match_go() {
    let database = assert_database("checkpoint");
    let stats = database.replay_stats();
    assert_eq!(stats.min_valid_time, 115);
    assert_eq!(stats.series, 1);
    assert_eq!(stats.unknown_records, 1);
    assert_eq!(stats.samples_before_cutoff, 2);
    let series = database
        .querier(0..200)
        .unwrap()
        .select(&[])
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let timestamps = series
        .samples()
        .unwrap()
        .map(|sample| sample.unwrap().timestamp)
        .collect::<Vec<_>>();
    assert_eq!(timestamps, [120, 140, 150]);
}

#[test]
fn full_directory_queries_discover_labels_and_seek_across_sources() {
    let database = CopiedDatabase::open("st");
    let query = database.querier(0..1000).unwrap();
    assert_eq!(query.label_names(&[]).unwrap(), ["__name__", "region"]);
    assert_eq!(query.label_values("region", &[]).unwrap(), ["東京"]);
    let series = query
        .select(&[Matcher::equal("__name__", "scalar")])
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut samples = series.samples().unwrap();
    assert_eq!(samples.seek(130).unwrap().unwrap().timestamp, 130);
    assert_eq!(samples.next().unwrap().unwrap().timestamp, 200);
    assert_eq!(samples.seek(210).unwrap().unwrap().timestamp, 210);
    assert_eq!(samples.next().unwrap().unwrap().timestamp, 215);
    assert_eq!(samples.seek(220).unwrap().unwrap().timestamp, 235);
    assert_eq!(samples.seek(0).unwrap().unwrap().timestamp, 240);
}

#[test]
fn counter_histogram_tail_matches_go_chunk_derived_hints() {
    let database = CopiedDatabase::open("counter-hints");
    let expected: Value =
        serde_json::from_slice(&fs::read(fixture("counter-hints").join("expected.json")).unwrap())
            .unwrap();
    let selected = database
        .querier(0..1000)
        .unwrap()
        .select(&[])
        .unwrap()
        .collect::<prometheus_tsdb::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(selected.len(), expected["series"].as_array().unwrap().len());
    for (series, expected) in selected
        .into_iter()
        .zip(expected["series"].as_array().unwrap())
    {
        let labels = series
            .labels()
            .iter()
            .map(|label| (label.name, label.value))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(json!(labels), expected["labels"]);
        let samples = series
            .samples()
            .unwrap()
            .collect::<prometheus_tsdb::Result<Vec<_>>>()
            .unwrap();
        let expected = expected["samples"].as_array().unwrap();
        assert_eq!(samples.len(), expected.len());
        for (sample, expected) in samples.iter().zip(expected) {
            assert_eq!(sample_json(sample), *expected, "labels {labels:?}");
        }
    }
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_blocks_and_replayed_head_match_go() {
    for name in ["legacy", "st", "checkpoint"] {
        let directory = FixtureDirectory::copy(name);
        // SAFETY: Copied block files remain immutable for the mapped view's lifetime.
        let database = unsafe { Tsdb::open_mmap_with_options(&directory.0, options()) }.unwrap();
        assert_database_view(name, &database);
    }
}

#[test]
fn out_of_order_fixture_contains_all_sample_record_families_and_mmap_markers() {
    for (name, expected_types) in [
        ("legacy", vec![2, 5, 7, 8, 9, 10]),
        ("st", vec![5, 11, 12, 13]),
    ] {
        let mut kinds = std::collections::BTreeSet::new();
        let mut markers = 0;
        for bytes in WalReader::new(fs::File::open(fixture(name).join("wbl/00000000")).unwrap()) {
            let bytes = bytes.unwrap();
            kinds.insert(bytes[0]);
            if let WalRecord::MmapMarkers(values) = decode_record(&bytes).unwrap() {
                markers += values.len();
            }
        }
        assert_eq!(
            kinds.into_iter().collect::<Vec<_>>(),
            expected_types,
            "{name}"
        );
        assert_eq!(markers, 15, "{name}");
    }
}

#[test]
fn half_open_sample_ranges_match_filtered_go_oracles() {
    for name in ["legacy", "st", "checkpoint"] {
        let database = CopiedDatabase::open(name);
        let expected: Value =
            serde_json::from_slice(&fs::read(fixture(name).join("expected.json")).unwrap())
                .unwrap();
        for range in [120..205, 205..236, 489..491, 220..231, 140..200, 200..200] {
            let filtered = expected["series"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|series| {
                    let samples = series["samples"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|sample| range.contains(&sample["timestamp"].as_i64().unwrap()))
                        .cloned()
                        .collect::<Vec<_>>();
                    (!samples.is_empty())
                        .then(|| json!({"labels":series["labels"],"samples":samples}))
                })
                .collect::<Vec<_>>();
            let actual = database
                .querier(range.clone())
                .unwrap()
                .select(&[])
                .unwrap()
                .map(|series| {
                    let series = series.unwrap();
                    let labels = series
                        .labels()
                        .iter()
                        .map(|label| (label.name, label.value))
                        .collect::<BTreeMap<_, _>>();
                    let samples = series
                        .samples()
                        .unwrap()
                        .map(|sample| sample_json(&sample.unwrap()))
                        .collect::<Vec<_>>();
                    json!({"labels":labels,"samples":samples})
                })
                .filter(|series| !series["samples"].as_array().unwrap().is_empty())
                .collect::<Vec<_>>();
            assert_eq!(actual, filtered, "fixture {name}, range {range:?}");
        }
    }
}

#[test]
fn opening_and_querying_preserves_database_files_apart_from_root_lock() {
    fn snapshot(root: &std::path::Path) -> BTreeMap<PathBuf, Vec<u8>> {
        fn visit(
            root: &std::path::Path,
            directory: &std::path::Path,
            out: &mut BTreeMap<PathBuf, Vec<u8>>,
        ) {
            for entry in fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                if entry.path() == root.join("lock") {
                    continue;
                }
                if entry.file_type().unwrap().is_dir() {
                    visit(root, &entry.path(), out);
                } else {
                    out.insert(
                        entry.path().strip_prefix(root).unwrap().to_path_buf(),
                        fs::read(entry.path()).unwrap(),
                    );
                }
            }
        }
        let mut out = BTreeMap::new();
        visit(root, root, &mut out);
        out
    }
    for name in ["legacy", "st", "checkpoint"] {
        let directory = FixtureDirectory::copy(name);
        let before = snapshot(&directory.0);
        let database = Tsdb::open_with_options(&directory.0, options()).unwrap();
        assert_database_view(name, &database);
        assert_eq!(
            snapshot(&directory.0),
            before,
            "fixture {name}, while locked"
        );
        drop(database);
        assert_eq!(
            snapshot(&directory.0),
            before,
            "fixture {name}, after closing"
        );
    }
}

#[test]
fn interleaved_counter_hints_and_stale_marker_types_match_go() {
    let database = assert_database("semantic");
    for name in ["semantic_0", "semantic_1", "semantic_2", "semantic_3"] {
        let series = database
            .querier(0..500)
            .unwrap()
            .select(&[Matcher::equal("__name__", name)])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let mut samples = series.samples().unwrap();
        let at = samples.seek(310).unwrap().unwrap();
        let reset = match at.value {
            SampleValue::Histogram(h) => h.counter_reset_hint,
            SampleValue::FloatHistogram(h) => h.counter_reset_hint,
            _ => panic!("histogram expected"),
        };
        assert_eq!(
            reset,
            if name == "semantic_2" || name == "semantic_3" {
                CounterResetHint::Gauge
            } else {
                CounterResetHint::Unknown
            }
        );
        assert!(samples.next().unwrap().unwrap().value.is_stale());
    }
}
