//! Direct combined head index/iterable oracle; ranges select whole physical groups.
use prometheus_tsdb::{
    CounterResetHint, FloatChunkEncoding, HeadSeriesRef, ReplayOptions, Result, Sample,
    SampleValue, Span, Tsdb,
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
struct Payload {
    encoding: u8,
    count: usize,
    hex: String,
}
#[derive(Debug, Deserialize)]
struct Group {
    r#ref: u64,
    min: i64,
    max: i64,
    read_max: i64,
    composite: bool,
    payload: i64,
    points: Vec<Vec<usize>>,
    seek: Vec<Vec<Option<usize>>>,
}
#[derive(Debug, Deserialize)]
struct Query {
    r#ref: u64,
    range: [i64; 2],
    in_order: i64,
    default: bool,
    labels: Vec<(String, String)>,
    groups: Vec<Group>,
}
#[derive(Deserialize)]
struct Case {
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    points: Vec<Value>,
    payloads: Vec<Payload>,
    targets: Vec<i64>,
    queries: Vec<Query>,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-combined-{}-{}",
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

#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-combined.jsonl.zst")[..],
    )
    .unwrap();
    let mut count = 0;
    for line in BufReader::new(decoder).lines() {
        let mut c: Case = serde_json::from_str(&line?)?;
        for p in &mut c.points {
            for name in ["positive", "negative", "pb", "nb", "custom"] {
                if p[name].is_null() {
                    p[name] = json!([])
                }
            }
        }
        let bytes: Vec<Vec<u8>> = c
            .payloads
            .iter()
            .map(|p| {
                p.hex
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                    .collect()
            })
            .collect();
        let directory = Directory::copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(&c.input),
        )?;
        let options = ReplayOptions {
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
            // SAFETY: The private copy remains unchanged until the database drops.
            unsafe { Tsdb::open_mmap_with_options(&directory.0, options)? }
        } else {
            Tsdb::open_with_options(&directory.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            assert!(!mapped);
            Tsdb::open_with_options(&directory.0, options)?
        };
        let reader = db.head_reader();
        for q in &c.queries {
            let reference = HeadSeriesRef::from_raw(q.r#ref);
            let actual = if q.default {
                reader.combined_chunks(reference, q.range[0]..q.range[1])?
            } else {
                reader.combined_chunks_with_in_order_start(
                    reference,
                    q.range[0]..q.range[1],
                    q.in_order,
                )?
            }
            .expect("retained series");
            assert_eq!(actual.reference(), reference);
            assert_eq!(actual.is_empty(), q.groups.is_empty());
            assert_eq!(
                actual
                    .labels()
                    .map(|l| (l.name, l.value))
                    .collect::<Vec<_>>(),
                q.labels
                    .iter()
                    .map(|(a, b)| (a.as_str(), b.as_str()))
                    .collect::<Vec<_>>()
            );
            let groups = actual.iter().collect::<Vec<_>>();
            assert_eq!(
                groups.len(),
                q.groups.len(),
                "{} ref {} range {:?} ino {}",
                c.input,
                q.r#ref,
                q.range,
                q.in_order
            );
            for (group, want) in groups.into_iter().zip(&q.groups) {
                let context = || {
                    format!(
                        "{} ref {} range {:?} ino {} group ref {}",
                        c.input, q.r#ref, q.range, q.in_order, want.r#ref
                    )
                };
                assert_eq!(group.reference()?.get(), want.r#ref, "{}", context());
                assert_eq!(group.time_range(), want.min..=want.max, "{}", context());
                assert_eq!(group.is_composite(), want.composite, "{}", context());
                if let Some(view) = group.chunk() {
                    assert!(want.payload >= 0);
                    let payload = &c.payloads[want.payload as usize];
                    assert_eq!(*view.time_range().end(), want.read_max, "{}", context());
                    let encoded = view.encoded()?;
                    assert_eq!(encoded.encoding(), payload.encoding);
                    assert_eq!(encoded.num_samples(), payload.count);
                    assert_eq!(
                        encoded.bytes(),
                        bytes[want.payload as usize],
                        "{}",
                        context()
                    );
                } else {
                    assert_eq!(want.payload, -1);
                    assert_eq!(*group.time_range().end(), want.read_max);
                }
                for projected in [false, true] {
                    let make = || {
                        if projected {
                            group.float_histogram_samples()
                        } else {
                            group.samples()
                        }
                    };
                    let mut samples = make()?;
                    for &id in &want.points[usize::from(projected)] {
                        let sample = samples
                            .next()
                            .unwrap_or_else(|| panic!("{} ended early", context()))?;
                        assert_eq!(
                            point(sample),
                            c.points[id],
                            "{} projected {projected}",
                            context()
                        );
                    }
                    assert!(samples.next().is_none(), "{} excess samples", context());
                    assert!(samples.seek(i64::MIN).is_none());
                    let mut samples = make()?;
                    for (&target, want) in c.targets.iter().zip(&want.seek[usize::from(projected)])
                    {
                        assert_eq!(
                            samples.seek(target).transpose()?.map(point),
                            want.map(|id| c.points[id].clone()),
                            "{} seek {target} projected {projected}",
                            context()
                        );
                    }
                    assert!(samples.next().is_none());
                }
            }
        }
        if let Some(reference) = reader.index().all_postings().next() {
            let groups = reader
                .combined_chunks(reference, i64::MIN..i64::MAX)?
                .unwrap();
            let samples = groups.iter().next().map(|g| g.samples()).transpose()?;
            drop(groups);
            if let Some(samples) = samples {
                for sample in samples {
                    sample?;
                }
            }
            assert!(
                reader
                    .combined_chunks(reference, i64::MAX..i64::MAX)?
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(
            reader
                .combined_chunks(HeadSeriesRef::from_raw(u64::MAX), 0..1)?
                .is_none()
        );
        // Reversed ranges are accepted, as in Go; see the empty-range oracle.
        assert!(
            reader
                .combined_chunks(
                    HeadSeriesRef::from_raw(0),
                    std::ops::Range { start: 1, end: 0 }
                )
                .is_ok()
        );
        count += 1;
    }
    assert_eq!(count, 59);
    Ok(())
}
#[test]
fn buffered_combined_groups_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_combined_groups_match_go() -> Result<()> {
    run(true)
}
