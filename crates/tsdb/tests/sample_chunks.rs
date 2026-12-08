//! Streaming encoding compared to Go's composite iterable chunk query path.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{FloatHistogram, Histogram, Result, Sample, SampleChunks, SampleValue, Span};
use serde::Deserialize;
use serde_json::Value;
use std::io::{BufRead, BufReader};
#[derive(Deserialize)]
struct Case {
    name: String,
    points: Vec<Value>,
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
#[path = "support/chunk_encoding.rs"]
mod chunk_encoding;
use chunk_encoding::{input, normalize, point, unhex};

#[test]
fn composite_chunks_match_go_payloads_bounds_and_samples() -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        include_bytes!("../../../testdata/tsdb/sample-chunks.jsonl.zst").as_slice(),
    )
    .unwrap();
    let mut totals = [0usize; 3];
    for line in BufReader::new(decoder).lines() {
        let mut case: Case = serde_json::from_str(&line?)?;
        for p in &mut case.points {
            normalize(p);
        }
        let mut chunks = SampleChunks::new(case.points.iter().map(|p| Ok(input(p))));
        for (index, mut expected) in case.chunks.into_iter().enumerate() {
            let actual = chunks
                .next()
                .unwrap_or_else(|| panic!("{} chunk {index} missing", case.name))?;
            assert_eq!(
                (actual.min_time, actual.max_time, actual.chunk.encoding()),
                (expected.min, expected.max, expected.encoding),
                "{} chunk {index}",
                case.name
            );
            assert_eq!(
                actual.chunk.bytes(),
                unhex(&expected.hex),
                "{} chunk {index}",
                case.name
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
            totals[1] += 1;
            totals[2] += decoded.len();
        }
        assert!(
            chunks.next().is_none(),
            "{} unexpected trailing chunk",
            case.name
        );
        assert!(chunks.next().is_none());
        totals[0] += 1;
    }
    assert_eq!(totals, [3526, 5528, 130088]);
    Ok(())
}
#[test]
fn malformed_inputs_and_upstream_errors_stop_consumption() -> Result<()> {
    let sample = |timestamp| Sample {
        timestamp,
        start_timestamp: None,
        value: SampleValue::Float(1.),
    };
    let mut calls = 0;
    let input = std::iter::from_fn(|| {
        calls += 1;
        match calls {
            1 => Some(Ok(sample(1))),
            2 => Some(Err(ErrorKind::UnexpectedEof.into())),
            _ => panic!("read after error"),
        }
    });
    let mut chunks = SampleChunks::new(input);
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::UnexpectedEof))
    ));
    assert!(chunks.next().is_none());
    drop(chunks);
    assert_eq!(calls, 2);
    let mut chunks = SampleChunks::new([Ok(sample(2)), Ok(sample(1))].into_iter());
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::InvalidData(_)))
    ));
    assert!(chunks.next().is_none());
    let mut chunks = SampleChunks::new(std::iter::empty());
    assert!(chunks.next().is_none());
    for floating in [false, true] {
        let value = if floating {
            SampleValue::FloatHistogram(Box::new(FloatHistogram {
                positive_spans: vec![Span {
                    offset: 0,
                    length: u32::MAX,
                }],
                ..Default::default()
            }))
        } else {
            SampleValue::Histogram(Box::new(Histogram {
                positive_spans: vec![Span {
                    offset: 0,
                    length: u32::MAX,
                }],
                ..Default::default()
            }))
        };
        let mut chunks = SampleChunks::new(std::iter::once(Ok(Sample {
            timestamp: 0,
            start_timestamp: None,
            value,
        })));
        assert!(chunks.next().unwrap().is_err());
        assert!(chunks.next().is_none());
    }
    Ok(())
}

#[test]
fn boundary_lookahead_is_bounded_and_emitted_chunks_survive_errors() -> Result<()> {
    let mut count = 0;
    let input = std::iter::from_fn(|| {
        count += 1;
        Some(match count {
            1 => Ok(Sample {
                timestamp: 0,
                start_timestamp: None,
                value: SampleValue::Float(1.),
            }),
            2 => Ok(Sample {
                timestamp: 1,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::default()),
            }),
            3 => Err(ErrorKind::UnexpectedEof.into()),
            _ => panic!("consumed input after error"),
        })
    });
    let mut chunks = SampleChunks::new(input);
    let first = chunks.next().unwrap()?;
    assert_eq!(
        (first.min_time, first.max_time, first.chunk.num_samples()),
        (0, 0, 1)
    );
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::UnexpectedEof))
    ));
    assert!(chunks.next().is_none());
    drop(chunks);
    assert_eq!(count, 3);
    assert_eq!(
        first
            .chunk
            .into_samples()?
            .collect::<Result<Vec<_>>>()?
            .len(),
        1
    );
    Ok(())
}
