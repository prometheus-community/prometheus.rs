//! Exact scalar chunk encoding compared with independent Go appender output.
#[path = "support/zst.rs"]
mod zst;

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{ChunkEncoding, EncodedChunk, FloatChunkEncoding, Result, Sample};
use serde::Deserialize;
use std::num::NonZeroI64;

#[derive(Deserialize)]
struct Point {
    time: i64,
    start: i64,
    bits: String,
}

#[derive(Deserialize)]
struct Snapshot {
    count: usize,
    hex: String,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    encoding: u8,
    points: Vec<Point>,
    snapshots: Vec<Snapshot>,
}

fn unhex(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|bytes| u8::from_str_radix(std::str::from_utf8(bytes).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn encoded_bytes_match_go_for_replay_and_encoding_boundaries() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/scalar-encoding.json.zst"
    )))
    .unwrap();
    assert_eq!(cases.len(), 64);
    for case in cases {
        let encoding = match case.encoding {
            1 => FloatChunkEncoding::Xor,
            4 => FloatChunkEncoding::Xor2,
            other => panic!("{}: encoding {other}", case.name),
        };
        let points: Vec<_> = case
            .points
            .iter()
            .map(|p| Sample {
                timestamp: p.time,
                start_timestamp: NonZeroI64::new(p.start),
                value: f64::from_bits(u64::from_str_radix(&p.bits, 16).unwrap()),
            })
            .collect();
        for snapshot in case.snapshots {
            let chunk = EncodedChunk::from_float_samples(
                encoding,
                points[..snapshot.count].iter().copied(),
            )?;
            assert_eq!(chunk.encoding(), ChunkEncoding::try_from(case.encoding)?);
            assert_eq!(chunk.encoding().as_u8(), case.encoding);
            assert_eq!(chunk.num_samples(), snapshot.count);
            assert_eq!(
                chunk.bytes(),
                unhex(&snapshot.hex),
                "{} encoding={} count={}",
                case.name,
                case.encoding,
                snapshot.count
            );
        }
        let chunk = EncodedChunk::from_float_samples(encoding, points.iter().copied())?;
        let decoded = chunk.into_samples()?.collect::<Result<Vec<_>>>()?;
        assert_eq!(decoded.len(), points.len());
        for (index, (actual, expected)) in decoded.iter().zip(&points).enumerate() {
            assert_eq!(
                actual.timestamp, expected.timestamp,
                "{} sample={index}",
                case.name
            );
            assert_eq!(
                actual.start_timestamp,
                if case.encoding == 1 {
                    None
                } else {
                    expected.start_timestamp
                },
                "{} sample={index}",
                case.name
            );
            let Some(value) = actual.value.as_float() else {
                panic!("{} sample={index} is not a float", case.name);
            };
            assert_eq!(
                value.to_bits(),
                expected.value.to_bits(),
                "{} sample={index}",
                case.name
            );
        }
    }
    Ok(())
}

#[test]
fn invalid_scalar_inputs_fail_without_reading_the_remaining_iterator() {
    for encoding in [FloatChunkEncoding::Xor, FloatChunkEncoding::Xor2] {
        let sample = |timestamp| Sample {
            timestamp,
            start_timestamp: None,
            value: 1.0,
        };
        let reversed = [sample(10), sample(9)]
            .into_iter()
            .chain(std::iter::from_fn(|| panic!("read after invalid order")));
        assert!(matches!(
            (EncodedChunk::from_float_samples(encoding, reversed))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::OutOfOrderTimestamp)
        ));
        let oversized = std::iter::repeat_n(sample(0), 65536)
            .chain(std::iter::from_fn(|| panic!("read after chunk capacity")));
        assert!(matches!(
            (EncodedChunk::from_float_samples(encoding, oversized))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::ChunkCapacityExceeded)
        ));
    }
}
