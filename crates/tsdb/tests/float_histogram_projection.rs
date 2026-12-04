//! Floating histogram accessors compared with direct Go queries.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, CancellationToken, ChunkSamples, CounterResetHint, EncodedChunk, HistogramSamples,
    Matcher, QueryOptions, Result, Sample, SampleValue, SelectHints, Span, Store, Tsdb,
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
        "../../../testdata/tsdb/histogram-projection/expected-float.json.zst"
    )))?;
    for p in &mut f.points {
        normalize(p);
    }
    for c in &mut f.chunks {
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
fn floating_chunk_projection_matches_go() -> Result<()> {
    let f = fixture()?;
    assert_eq!(f.chunks.len(), 308);
    for c in f.chunks {
        let bytes = unhex(&c.hex);
        let actual = ChunkSamples::with_float_histograms(c.encoding, &bytes)?
            .map(|s| s.map(point))
            .collect::<Result<Vec<_>>>();
        assert_eq!(actual.is_err(), c.error, "{}", c.name);
        if !c.error {
            assert_eq!(actual?, c.points, "{}", c.name);
            let owned = EncodedChunk::from_bytes(c.encoding, bytes)?
                .into_float_histogram_samples()?
                .map(|s| s.map(point))
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(owned, c.points, "{} owned", c.name);
        }
    }
    Ok(())
}

#[test]
fn typed_accessors_can_alternate_without_changing_decoder_state() -> Result<()> {
    let native: Fixture = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/histogram-projection/expected.json.zst"
    )))?;
    for (c, original) in fixture()?.chunks.into_iter().zip(native.chunks) {
        if !matches!(c.encoding, 2 | 5) {
            continue;
        }
        let bytes = unhex(&c.hex);
        let mut it = if c.encoding == 2 {
            HistogramSamples::new(&bytes)?
        } else {
            HistogramSamples::with_start_timestamps(&bytes)?
        };
        assert_eq!(
            it.clone()
                .into_float_histograms()
                .map(|s| s.map(|s| point(s.map(|h| SampleValue::FloatHistogram(Box::new(h))))))
                .collect::<Result<Vec<_>>>()?,
            c.points,
            "{}",
            c.name
        );
        for (i, expected) in c.points.iter().enumerate() {
            if i % 2 == 0 {
                let mut expected = original.points[i].clone();
                normalize(&mut expected);
                assert_eq!(
                    point(
                        it.next()
                            .unwrap()?
                            .map(|h| SampleValue::Histogram(Box::new(h)))
                    ),
                    expected
                );
            } else {
                assert_eq!(
                    point(
                        it.next_float_histogram()
                            .unwrap()?
                            .map(|h| SampleValue::FloatHistogram(Box::new(h)))
                    ),
                    *expected
                );
            }
        }
        assert!(it.next_float_histogram().is_none());
        assert!(it.next().is_none());
        assert!(it.into_float_histograms().next().is_none());
    }
    for encoding in [2, 5] {
        let bytes = [0, 1, 0];
        let mut it = ChunkSamples::with_float_histograms(encoding, &bytes)?;
        assert!(it.next().unwrap().is_err());
        assert!(it.next().is_none());
        assert!(it.next().is_none());
        let mut typed = HistogramSamples::new(&bytes)?;
        assert!(typed.next_float_histogram().unwrap().is_err());
        assert!(typed.next().is_none());
        assert!(typed.next_float_histogram().is_none());
    }
    Ok(())
}

#[test]
fn scalar_and_native_float_samples_survive_projection_and_tombstones() -> Result<()> {
    let block = Block::open(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/tsdb/encodings"
    ))?;
    let query = block.querier(i64::MIN..i64::MAX)?;
    let mut scalars = 0;
    let mut floats = 0;
    for series in block.index().series() {
        let reference = series?.reference;
        let expected = block
            .samples(reference, i64::MIN..i64::MAX)?
            .collect::<Result<Vec<_>>>()?;
        let direct = block
            .float_histogram_samples(reference, i64::MIN..i64::MAX)?
            .map(|s| s.map(point))
            .collect::<Result<Vec<_>>>()?;
        let queried = query
            .float_histogram_samples(reference)?
            .map(|s| s.map(point))
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(direct, queried);
        assert_eq!(expected.len(), direct.len());
        for (native, projected) in expected.into_iter().zip(direct) {
            match native.value {
                SampleValue::Histogram(_) => {
                    assert_eq!(projected["kind"], "float");
                }
                SampleValue::Float(_) => {
                    scalars += 1;
                    assert_eq!(point(native), projected);
                }
                SampleValue::FloatHistogram(_) => {
                    floats += 1;
                    assert_eq!(point(native), projected);
                }
            }
        }
    }
    assert!(scalars > 0 && floats > 0);
    Ok(())
}

#[test]
fn projected_and_native_head_iterators_share_limits_and_cancellation() -> Result<()> {
    for source in ["persisted", "wal", "ooo"] {
        let dir = Directory::new(source)?;
        let db = Tsdb::open_with_options(&dir.0, options())?;
        let token = CancellationToken::new();
        let query = db.querier(i64::MIN..i64::MAX)?.with_options(QueryOptions {
            max_samples: Some(2),
            cancellation: token.clone(),
            ..Default::default()
        });
        let handle = query
            .select(&[Matcher::equal("__name__", "schema_-53_ordinary_2")])?
            .next()
            .unwrap()?;
        let mut native = handle.samples()?;
        let mut projected = handle.float_histogram_samples()?;
        assert!(matches!(
            native.next().unwrap()?.value,
            SampleValue::Histogram(_)
        ));
        assert!(matches!(
            projected.next().unwrap()?.value,
            SampleValue::FloatHistogram(_)
        ));
        assert!(matches!(
            projected
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "samples",
                limit: 2,
            }))
        ));
        assert!(projected.next().is_none());
        token.cancel();
        assert!(matches!(
            native
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::Cancelled))
        ));
        assert!(native.next().is_none());
        assert!(matches!(
            handle
                .float_histogram_samples()
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
    }
    Ok(())
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let f = fixture()?;
    let mut count = 0;
    for source in ["block", "persisted", "wal", "ooo", "store"] {
        let dir = Directory::new(if source == "store" { "block" } else { source })?;
        let second_dir = if source == "store" {
            Some(Directory::new("block")?)
        } else {
            None
        };
        let store = if let Some(second) = &second_dir {
            let path = second.0.join("meta.json");
            let mut meta: Value = serde_json::from_slice(&fs::read(&path)?)?;
            meta["ulid"] = json!("00000000000000000000000002");
            fs::write(path, serde_json::to_vec(&meta)?)?;
            #[cfg(feature = "mmap")]
            let blocks = if mapped {
                unsafe { vec![Block::open_mmap(&dir.0)?, Block::open_mmap(&second.0)?] }
            } else {
                vec![Block::open(&dir.0)?, Block::open(&second.0)?]
            };
            #[cfg(not(feature = "mmap"))]
            let blocks = vec![Block::open(&dir.0)?, Block::open(&second.0)?];
            Some(Store::from_blocks(blocks)?)
        } else {
            None
        };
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
        let db = if source != "block" && source != "store" {
            Some(if mapped {
                unsafe { Tsdb::open_mmap_with_options(&dir.0, options())? }
            } else {
                Tsdb::open_with_options(&dir.0, options())?
            })
        } else {
            None
        };
        #[cfg(not(feature = "mmap"))]
        let db = if source != "block" && source != "store" {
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
                        .float_histogram_samples()?
                        .map(|s| s.map(point))
                        .collect::<Result<Vec<_>>>()?;
                    let mut it = series.float_histogram_samples()?;
                    for target in &q.targets {
                        seek.push(it.seek(*target).transpose()?.map(point));
                    }
                }
                (selected.len(), actual, seek)
            } else if let Some(store) = &store {
                let query = store.querier(q.start..q.end)?;
                let selected = query
                    .select_with_hints(&matcher, hints)?
                    .collect::<Result<Vec<_>>>()?;
                let mut actual = Vec::new();
                let mut seek = Vec::new();
                if let Some(series) = selected.first() {
                    actual = series
                        .float_histogram_samples()?
                        .map(|s| s.map(point))
                        .collect::<Result<Vec<_>>>()?;
                    let mut it = series.float_histogram_samples()?;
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
                        .float_histogram_samples()?
                        .map(|s| s.map(point))
                        .collect::<Result<Vec<_>>>()?;
                    let mut it = series.float_histogram_samples()?;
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
    assert_eq!(count, 12400);
    Ok(())
}
#[test]
fn buffered_float_projection_queries_match_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_float_projection_queries_match_go() -> Result<()> {
    run(true)
}
