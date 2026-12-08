//! Scalar WAL chunk reconstruction compared with direct Go head queries.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::{
    FloatChunkEncoding, Matcher, ReplayOptions, Result, Sample, SampleValue, SelectHints, Tsdb,
};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize)]
struct Point {
    time: i64,
    start: i64,
    bits: String,
}
#[derive(Deserialize)]
struct Input {
    name: String,
    encoding: u8,
    points: Vec<Point>,
}
#[derive(Debug, Deserialize)]
struct Query {
    start: i64,
    end: i64,
    untrimmed: bool,
    present: bool,
    positions: Vec<usize>,
}
#[derive(Deserialize)]
struct Series {
    name: String,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Case {
    encoding: u8,
    target: u16,
    range: i64,
    series: Vec<Series>,
}

struct Directory(PathBuf);
impl Directory {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-scalar-replay-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        fs::create_dir(result.0.join("wal"))?;
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb/scalar-replay/input/wal");
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            fs::copy(entry.path(), result.0.join("wal").join(entry.file_name()))?;
        }
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn check(sample: Sample<SampleValue>, expected: &Point, encoding: u8) {
    assert_eq!(sample.timestamp, expected.time);
    assert_eq!(
        sample.start_timestamp.unwrap_or(0),
        if encoding == 1 { 0 } else { expected.start }
    );
    let SampleValue::Float(value) = sample.value else {
        panic!("expected scalar")
    };
    assert_eq!(format!("{:016x}", value.to_bits()), expected.bits);
}

#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let inputs: Vec<Input> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/scalar-replay/sizes.json.zst"
    )))?;
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/scalar-replay/expected.json.zst"
    )))?;
    let mut count = 0;
    for case in cases {
        let dir = Directory::new()?;
        let options = ReplayOptions {
            samples_per_chunk: case.target,
            chunk_range_ms: case.range,
            float_chunk_encoding: if case.encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            },
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            // The private fixture directory remains unchanged while the reader lives.
            unsafe { Tsdb::open_mmap_with_options(&dir.0, options)? }
        } else {
            Tsdb::open_with_options(&dir.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            Tsdb::open_with_options(&dir.0, options)?
        };
        for series in case.series {
            let input = inputs
                .iter()
                .find(|i| i.encoding == case.encoding && i.name == series.name)
                .unwrap();
            let matcher = [Matcher::equal("__name__", &series.name)];
            for q in series.queries {
                count += 1;
                let reader = db.querier(q.start..q.end)?;
                let selected = reader
                    .select_with_hints(
                        &matcher,
                        SelectHints {
                            disable_trimming: q.untrimmed,
                            ..Default::default()
                        },
                    )?
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    selected.len(),
                    usize::from(q.present),
                    "{} encoding={} target={} range={} {q:?}",
                    series.name,
                    case.encoding,
                    case.target,
                    case.range
                );
                let Some(series) = selected.first() else {
                    continue;
                };
                let actual = series.samples()?.collect::<Result<Vec<_>>>()?;
                assert_eq!(actual.len(), q.positions.len(), "{q:?}");
                for (sample, &position) in actual.into_iter().zip(&q.positions) {
                    check(sample, &input.points[position], case.encoding);
                }
                // Derive consuming seek expectations from the independent Go output.
                let mut samples = series.samples()?;
                let mut position = 0;
                for target in [i64::MIN, q.start, q.start, q.end, q.start, i64::MAX] {
                    while position < q.positions.len()
                        && input.points[q.positions[position]].time < target
                    {
                        position += 1;
                    }
                    let expected = q.positions.get(position).map(|&p| &input.points[p]);
                    let actual = samples.seek(target).transpose()?;
                    assert_eq!(actual.is_some(), expected.is_some(), "{q:?} seek={target}");
                    if let (Some(actual), Some(expected)) = (actual, expected) {
                        check(actual, expected, case.encoding);
                        position += 1;
                    }
                }
            }
        }
    }
    assert_eq!(count, 1536);
    Ok(())
}

#[test]
fn buffered_scalar_replay_matches_go() -> Result<()> {
    run(false)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_scalar_replay_matches_go() -> Result<()> {
    run(true)
}
