//! Exact sample and chunk recovery after damaging each supported persisted codec.
use prometheus_tsdb::{
    CounterResetHint, Matcher, ReadOnlyDb, ReplayOptions, Result, Sample, SampleValue, SelectHints,
    Shard, Span, Tsdb, TsdbQuerier,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Case {
    read_only: bool,
    damage_file: String,
    damage_offset: usize,
    damaged_encoding: u8,
    points: Vec<Value>,
    input: String,
    chunks: Vec<Chunk>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    count: usize,
    hex: String,
}
#[derive(Deserialize)]
struct Query {
    range: [i64; 2],
    selection: [i64; 2],
    untrimmed: bool,
    mode: u8,
    select_error: bool,
    query_error: bool,
    series: Vec<Series>,
    samples: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    labels: Vec<(String, String)>,
    chunks: Option<Vec<usize>>,
    samples: Option<Vec<usize>>,
    error: bool,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-modern-head-recovery-{}-{}",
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

enum Database {
    ReadOnly(Box<ReadOnlyDb>),
    Default(Box<Tsdb>),
}
impl Database {
    fn from_read_only(db: ReadOnlyDb) -> Self {
        Self::ReadOnly(Box::new(db))
    }
    fn from_default(db: Tsdb) -> Self {
        Self::Default(Box::new(db))
    }

    fn querier(&mut self, range: std::ops::Range<i64>) -> Result<TsdbQuerier<'_>> {
        match self {
            Self::ReadOnly(db) => db.querier(range),
            Self::Default(db) => db.querier(range),
        }
    }
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-recovery-modern.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0usize; 6];
    let mut encodings = std::collections::BTreeSet::new();
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let directory = Directory::copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(&c.input),
        )?;
        let damaged_path = directory.0.join(&c.damage_file);
        let mut damaged = fs::read(&damaged_path)?;
        damaged[c.damage_offset] ^= 1;
        fs::write(&damaged_path, &damaged)?;
        encodings.insert(c.damaged_encoding);
        #[cfg(feature = "mmap")]
        let mut db = if mapped {
            // SAFETY: the private damaged copy stays unchanged for every borrowed result.
            unsafe {
                if c.read_only {
                    Database::from_read_only(ReadOnlyDb::open_mmap(&directory.0)?)
                } else {
                    Database::from_default(Tsdb::open_mmap_with_options(
                        &directory.0,
                        ReplayOptions::read_only(),
                    )?)
                }
            }
        } else if c.read_only {
            Database::from_read_only(ReadOnlyDb::open(&directory.0)?)
        } else {
            Database::from_default(Tsdb::open_with_options(
                &directory.0,
                ReplayOptions::read_only(),
            )?)
        };
        #[cfg(not(feature = "mmap"))]
        let mut db = {
            let _ = mapped;
            if c.read_only {
                Database::from_read_only(ReadOnlyDb::open(&directory.0)?)
            } else {
                Database::from_default(Tsdb::open_with_options(
                    &directory.0,
                    ReplayOptions::read_only(),
                )?)
            }
        };
        let payloads = c
            .chunks
            .iter()
            .map(|c| {
                c.hex
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        for (qi, q) in c.queries.iter().enumerate() {
            let query = db.querier(q.range[0]..q.range[1]);
            assert_eq!(
                query.is_err(),
                q.query_error,
                "{} query {qi}: {query:?}",
                c.input
            );
            counts[0] += 1;
            if q.query_error {
                counts[1] += 1;
                continue;
            }
            let query = query?;
            let hints = SelectHints {
                range: Some(q.selection[0]..q.selection[1]),
                disable_trimming: q.untrimmed,
                series_only: q.mode == 1 || q.mode == 4,
                limit: if q.mode == 5 {
                    3
                } else {
                    usize::from(q.mode == 1)
                },
                shard: if q.mode == 2 || q.mode == 3 {
                    Some(Shard::new(u64::from((q.mode - 2) * 2), 3)?)
                } else {
                    None
                },
            };
            let ms = if q.mode == 1 {
                vec![Matcher::regex(
                    "__name__",
                    "scalar.*|.*hist.*|float.*|integer.*|mixed.*",
                )?]
            } else {
                vec![]
            };
            for samples in [false, true] {
                let selected = query.select_with_hints(&ms, hints.clone());
                assert_eq!(
                    selected.is_err(),
                    q.select_error,
                    "{} query {qi}: select error",
                    c.input
                );
                if q.select_error {
                    counts[5] += 1;
                    continue;
                }
                let mut selected = selected?;
                for expected in if samples { &q.samples } else { &q.series } {
                    let found = selected.next().unwrap_or_else(|| {
                        panic!(
                            "{} query {qi} missing series {:?}",
                            c.input, expected.labels
                        )
                    })?;
                    assert_eq!(
                        found
                            .labels()
                            .iter()
                            .map(|l| (l.name, l.value))
                            .collect::<Vec<_>>(),
                        expected
                            .labels
                            .iter()
                            .map(|(k, v)| (k.as_str(), v.as_str()))
                            .collect::<Vec<_>>(),
                        "{} query {qi}",
                        c.input
                    );
                    if samples {
                        let mut actual = found.samples()?;
                        for &point in expected.samples.as_ref().unwrap() {
                            let e = &c.points[point];
                            let a = actual.next().expect("Go sample")?;
                            assert_eq!(
                                &sample_json(&a),
                                e,
                                "{} query {qi} labels {:?}",
                                c.input,
                                expected.labels
                            );
                            counts[4] += 1;
                        }
                        if expected.error {
                            assert!(actual.next().unwrap().is_err());
                            counts[5] += 1;
                        }
                        assert!(
                            actual.next().is_none(),
                            "{} query {qi} extra sample {:?}",
                            c.input,
                            expected.labels
                        );
                    } else {
                        let mut actual = found.chunks()?;
                        for &id in expected.chunks.as_ref().unwrap() {
                            let a = actual.next().expect("Go chunk")?;
                            let e = &c.chunks[id];
                            assert_eq!(
                                (
                                    a.min_time,
                                    a.max_time,
                                    a.chunk.encoding(),
                                    a.chunk.num_samples()
                                ),
                                (e.min, e.max, e.encoding, e.count),
                                "{} query {qi} labels {:?}",
                                c.input,
                                expected.labels
                            );
                            assert_eq!(
                                a.chunk.bytes(),
                                payloads[id],
                                "{} query {qi} labels {:?}",
                                c.input,
                                expected.labels
                            );
                            counts[3] += 1;
                        }
                        if expected.error {
                            assert!(actual.next().unwrap().is_err());
                            counts[5] += 1;
                        }
                        assert!(
                            actual.next().is_none(),
                            "{} query {qi} extra chunk {:?}",
                            c.input,
                            expected.labels
                        );
                    }
                    counts[2] += 1;
                }
                assert!(
                    selected.next().is_none(),
                    "{} query {qi} extra series samples={samples}",
                    c.input
                );
            }
        }
        assert_eq!(
            fs::read(&damaged_path)?,
            damaged,
            "{} modified damaged input",
            c.input
        );
    }
    assert_eq!(
        encodings.into_iter().collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6]
    );
    assert_eq!(counts, [132, 0, 1776, 1756, 11964, 0]);
    Ok(())
}
#[test]
fn buffered_modern_head_recovery_matches_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_modern_head_recovery_matches_go() -> Result<()> {
    compare(true)
}
