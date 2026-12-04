//! Exact storage series encoding compared with the pinned Go implementation.

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    FloatChunkEncoding, FloatHistogram, Histogram, Result, Sample, SampleValue, SeriesChunks,
};
use serde::Deserialize;
use serde_json::Value;
use std::io::{BufRead, BufReader};

#[path = "support/chunk_encoding.rs"]
mod chunk_encoding;
use chunk_encoding::{input, normalize, point, unhex};

#[derive(Deserialize)]
struct Case {
    name: String,
    points: Vec<Value>,
    float_encoding: u8,
    fail: bool,
    error: Option<String>,
    chunks: Vec<Chunk>,
}
#[derive(Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
    decoded: Vec<Value>,
}

#[test]
fn series_chunks_match_go_bytes_bounds_samples_and_atomic_errors() -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        include_bytes!("../../../testdata/tsdb/series-chunks.jsonl.zst").as_slice(),
    )
    .unwrap();
    let mut totals = [0usize; 4];
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        for p in &mut case.points {
            normalize(p);
        }
        let encoding = match case.float_encoding {
            1 => FloatChunkEncoding::Xor,
            4 => FloatChunkEncoding::Xor2,
            _ => panic!("unexpected float encoding"),
        };
        let samples = case
            .points
            .iter()
            .map(|p| Ok(input(p)))
            .chain(case.fail.then_some(Err(
                ErrorKind::InvalidData("synthetic input failure").into(),
            )));
        let result = SeriesChunks::with_float_encoding(samples, encoding);
        totals[0] += 1;
        if let Some(error) = case.error {
            assert!(case.fail, "{} unexpected Go error: {error}", case.name);
            assert!(case.chunks.is_empty(), "{} error leaked chunks", case.name);
            assert!(
                matches!(
                    result.as_ref().map_err(|e| e.kind()),
                    Err(ErrorKind::InvalidData("synthetic input failure"))
                ),
                "{} expected {error}",
                case.name
            );
            totals[3] += 1;
            continue;
        }
        let mut chunks = result?;
        assert_eq!(chunks.len(), case.chunks.len(), "{}", case.name);
        for (index, mut expected) in case.chunks.into_iter().enumerate() {
            let actual = chunks
                .next()
                .unwrap_or_else(|| panic!("{} chunk {index} missing", case.name));
            assert_eq!(
                (actual.min_time, actual.max_time, actual.chunk.encoding()),
                (expected.min, expected.max, expected.encoding),
                "{} encoding {} chunk {index}",
                case.name,
                case.float_encoding
            );
            assert_eq!(
                actual.chunk.bytes(),
                unhex(&expected.hex),
                "{} encoding {} chunk {index}",
                case.name,
                case.float_encoding
            );
            for p in &mut expected.decoded {
                normalize(p);
            }
            let decoded = actual
                .chunk
                .into_samples()?
                .map(|s| s.map(point))
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(decoded, expected.decoded, "{} chunk {index}", case.name);
            assert!(decoded.len() <= 120);
            totals[1] += 1;
            totals[2] += decoded.len();
        }
        assert!(chunks.next().is_none(), "{} trailing chunk", case.name);
        assert_eq!(chunks.len(), 0);
        assert!(chunks.next().is_none());
    }
    assert_eq!(totals, [7428, 44110, 343092, 36]);
    Ok(())
}

#[test]
fn construction_consumes_input_once_and_discards_all_output_on_failure() -> Result<()> {
    let sample = |timestamp| Sample {
        timestamp,
        start_timestamp: None,
        value: SampleValue::Float(1.),
    };
    let mut calls = 0;
    let samples = std::iter::from_fn(|| {
        calls += 1;
        match calls {
            1..=1000 => Some(Ok(sample(calls))),
            1001 => Some(Err(ErrorKind::UnexpectedEof.into())),
            _ => panic!("consumed after input failure"),
        }
    });
    assert!(matches!(
        (SeriesChunks::new(samples)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::UnexpectedEof)
    ));
    assert_eq!(calls, 1001);
    for invalid in [
        sample(0),
        Sample {
            timestamp: 1001,
            start_timestamp: None,
            value: SampleValue::Histogram(Box::new(Histogram {
                schema: 100,
                ..Histogram::default()
            })),
        },
        Sample {
            timestamp: 1001,
            start_timestamp: None,
            value: SampleValue::FloatHistogram(Box::new(FloatHistogram {
                schema: 100,
                ..FloatHistogram::default()
            })),
        },
    ] {
        let samples = (1..=1000)
            .map(|t| Ok(sample(t)))
            .chain([Ok(invalid)])
            .chain(std::iter::from_fn(|| {
                panic!("consumed after codec failure")
            }));
        assert!(matches!(
            (SeriesChunks::new(samples)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
    }
    let mut chunks = SeriesChunks::new((0..241).map(|t| Ok(sample(t))))?;
    assert_eq!(chunks.len(), 3);
    assert_eq!(chunks.next().unwrap().chunk.num_samples(), 120);
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks.next().unwrap().chunk.num_samples(), 120);
    assert_eq!(chunks.next().unwrap().chunk.num_samples(), 1);
    assert!(chunks.next().is_none());
    assert!(chunks.next().is_none());
    assert!(SeriesChunks::new(std::iter::empty())?.next().is_none());
    Ok(())
}
