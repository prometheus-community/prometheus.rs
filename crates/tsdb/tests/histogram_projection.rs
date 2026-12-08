//! Reserved-schema chunk, record and query projections compared with Go.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::{
    Block, ChunkSamples, CounterResetHint, Matcher, Result, Sample, SampleValue, SelectHints, Span,
    Tsdb, WalRecord, decode_record,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Fixture {
    chunks: Vec<Encoded>,
    records: Vec<Encoded>,
    points: Vec<Value>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Encoded {
    name: String,
    #[serde(default)]
    encoding: u8,
    hex: String,
    points: Vec<Value>,
    error: bool,
    #[serde(default)]
    references: Vec<u64>,
}
#[derive(Debug, Deserialize)]
struct Query {
    source: String,
    name: String,
    start: i64,
    end: i64,
    untrimmed: bool,
    present: bool,
    points: Vec<usize>,
    targets: Vec<i64>,
    seek: Vec<Option<usize>>,
}
struct Directory(PathBuf);
impl Directory {
    fn new(source: &str) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-histogram-projection-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fn copy(from: &Path, to: &Path) -> Result<()> {
            fs::create_dir(to)?;
            for entry in fs::read_dir(from)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    copy(&entry.path(), &to.join(entry.file_name()))?;
                } else {
                    fs::copy(entry.path(), to.join(entry.file_name()))?;
                }
            }
            Ok(())
        }
        let result = Self(path);
        copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/histogram-projection")
                .join(source),
            &result.0,
        )?;
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The Go oracle reopens the database with `EncXOR2`.
fn options() -> prometheus_tsdb::ReplayOptions {
    prometheus_tsdb::ReplayOptions {
        float_chunk_encoding: prometheus_tsdb::FloatChunkEncoding::Xor2,
        ..Default::default()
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
fn normalize(point: &mut Value) {
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if point[field].is_null() {
            point[field] = json!([]);
        }
    }
}
fn fixture() -> Result<Fixture> {
    let mut f: Fixture = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/histogram-projection/expected.json.zst"
    )))?;
    for p in &mut f.points {
        normalize(p);
    }
    for c in f.chunks.iter_mut().chain(&mut f.records) {
        for p in &mut c.points {
            normalize(p);
        }
    }
    Ok(f)
}
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
#[test]
fn chunk_and_record_projection_matches_go() -> Result<()> {
    let f = fixture()?;
    assert_eq!(f.chunks.len(), 308);
    assert_eq!(f.records.len(), 338);
    for c in f.chunks {
        let bytes = unhex(&c.hex);
        let actual = ChunkSamples::new(c.encoding, &bytes)?
            .map(|s| s.map(point))
            .collect::<Result<Vec<_>>>();
        assert_eq!(actual.is_err(), c.error, "{}", c.name);
        if !c.error {
            assert_eq!(actual?, c.points, "{}", c.name);
        }
    }
    for c in f.records {
        let actual = decode_record(&unhex(&c.hex));
        assert_eq!(actual.is_err(), c.error, "{}", c.name);
        if c.error {
            continue;
        }
        let WalRecord::Samples(samples) = actual? else {
            panic!("sample record expected")
        };
        assert_eq!(
            samples.iter().map(|s| s.reference).collect::<Vec<_>>(),
            c.references,
            "{}",
            c.name
        );
        assert_eq!(
            samples
                .into_iter()
                .map(|s| point(s.sample))
                .collect::<Vec<_>>(),
            c.points,
            "{}",
            c.name
        );
    }
    Ok(())
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let f = fixture()?;
    let mut count = 0;
    for source in ["block", "persisted", "wal", "ooo"] {
        let dir = Directory::new(source)?;
        #[cfg(feature = "mmap")]
        let block = if source == "block" {
            Some(if mapped {
                unsafe { Block::open_mmap(&dir.0)? }
            } else {
                Block::open(&dir.0)?
            })
        } else {
            None
        };
        #[cfg(not(feature = "mmap"))]
        let block = {
            let _ = mapped;
            if source == "block" {
                Some(Block::open(&dir.0)?)
            } else {
                None
            }
        };
        #[cfg(feature = "mmap")]
        let db = if source != "block" {
            Some(if mapped {
                unsafe { Tsdb::open_mmap_with_options(&dir.0, options())? }
            } else {
                Tsdb::open_with_options(&dir.0, options())?
            })
        } else {
            None
        };
        #[cfg(not(feature = "mmap"))]
        let db = if source != "block" {
            Some(Tsdb::open_with_options(&dir.0, options())?)
        } else {
            None
        };
        for q in f.queries.iter().filter(|q| q.source == source) {
            count += 1;
            let matcher = [Matcher::equal("__name__", &q.name)];
            let hints = SelectHints {
                disable_trimming: q.untrimmed,
                ..Default::default()
            };
            let context = format!(
                "{} {} {}..{} untrimmed={}",
                source, q.name, q.start, q.end, q.untrimmed
            );
            let (present, actual, seek) = if let Some(block) = &block {
                let query = block.querier(q.start..q.end)?;
                let selected = query
                    .select_series_with_hints(&matcher, hints)?
                    .collect::<Result<Vec<_>>>()?;
                let mut actual = Vec::new();
                let mut seek = Vec::new();
                if let Some(series) = selected.first() {
                    actual = series
                        .samples()?
                        .map(|s| s.map(point))
                        .collect::<Result<Vec<_>>>()?;
                    let mut it = series.samples()?;
                    for target in &q.targets {
                        seek.push(it.seek(*target).transpose()?.map(point));
                    }
                }
                (selected.len(), actual, seek)
            } else {
                let query = db.as_ref().unwrap().querier(q.start..q.end)?;
                let selected = query
                    .select_with_hints(&matcher, hints)?
                    .collect::<Result<Vec<_>>>()?;
                let mut actual = Vec::new();
                let mut seek = Vec::new();
                if let Some(series) = selected.first() {
                    actual = series
                        .samples()?
                        .map(|s| s.map(point))
                        .collect::<Result<Vec<_>>>()?;
                    let mut it = series.samples()?;
                    for target in &q.targets {
                        seek.push(it.seek(*target).transpose()?.map(point));
                    }
                }
                (selected.len(), actual, seek)
            };
            assert_eq!(present, usize::from(q.present), "{context}");
            assert_eq!(actual.len(), q.points.len(), "{context}");
            for (actual, index) in actual.iter().zip(&q.points) {
                assert_eq!(*actual, f.points[*index], "{context}");
            }
            let expected = q
                .seek
                .iter()
                .map(|i| i.map(|i| f.points[i].clone()))
                .collect::<Vec<_>>();
            assert_eq!(seek, expected, "{context} seek");
        }
    }
    assert_eq!(count, 9920);
    Ok(())
}
#[test]
fn buffered_projection_queries_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_projection_queries_match_go() -> Result<()> {
    run(true)
}
