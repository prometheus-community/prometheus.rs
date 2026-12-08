//! Owned decoding of Prometheus WAL record payloads.
//!
//! These payloads exclude WAL page framing, compression and checksums. Histogram
//! schemas 9 through 52 are reduced to 8; unknown schemas are skipped, as in Go.

use crate::ErrorKind;
use crate::{
    CounterResetHint, FloatHistogram, Histogram, Result, Sample, SampleValue, Span, decode::Cursor,
};

/// A decoded WAL payload, independent of its page framing.
#[derive(Clone, Debug, PartialEq)]
pub enum WalRecord {
    /// Series references and their label sets.
    Series(Vec<WalSeries>),
    /// Scalar or histogram samples, including optional start timestamps.
    Samples(Vec<WalSample>),
    /// Inclusive deletion intervals.
    Tombstones(Vec<WalTombstone>),
    /// Exemplars associated with series references.
    Exemplars(Vec<WalExemplar>),
    /// Metric metadata associated with series references.
    Metadata(Vec<WalMetadata>),
    /// References to persisted out-of-order head chunks.
    MmapMarkers(Vec<WalMmapMarker>),
    /// Checkpoint replay cutoff, in Unix milliseconds.
    MinValidTime(i64),
    /// Unrecognized record types can be skipped during replay for downgrade compatibility.
    Unknown {
        /// Original type byte; the uninterpreted payload is not retained.
        kind: u8,
    },
}

/// A WAL series definition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalSeries {
    /// Series reference local to the TSDB head.
    pub reference: u64,
    /// Owned label names and values, in wire order.
    pub labels: Vec<(String, String)>,
}

/// A WAL sample associated with a series reference.
#[derive(Clone, Debug, PartialEq)]
pub struct WalSample {
    /// Series reference local to the TSDB head.
    pub reference: u64,
    /// Observation timestamp, optional start timestamp and typed sample value.
    pub sample: Sample<SampleValue>,
}

/// An inclusive WAL tombstone interval.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalTombstone {
    /// Series reference local to the TSDB head.
    pub reference: u64,
    /// First deleted timestamp, inclusive.
    pub min_time: i64,
    /// Last deleted timestamp, inclusive.
    pub max_time: i64,
}

/// A WAL exemplar with its own label set.
#[derive(Clone, Debug, PartialEq)]
pub struct WalExemplar {
    /// Series reference local to the TSDB head.
    pub reference: u64,
    /// Observation timestamp in Unix milliseconds.
    pub timestamp: i64,
    /// Scalar value, retaining its IEEE 754 bits.
    pub value: f64,
    /// Owned exemplar labels, in wire order.
    pub labels: Vec<(String, String)>,
}

/// Metric metadata recorded in the WAL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalMetadata {
    /// Series reference local to the TSDB head.
    pub reference: u64,
    /// Prometheus metric type code; unknown codes are preserved.
    pub metric_type: u8,
    /// Unit, or an empty string when absent.
    pub unit: String,
    /// Help text, or an empty string when absent.
    pub help: String,
}

/// A WAL marker for an out-of-order chunk in `chunks_head`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalMmapMarker {
    /// Series reference local to the TSDB head.
    pub reference: u64,
    /// Chunk disk-mapper reference, containing file sequence and byte offset.
    pub chunk_reference: u64,
}

/// Decode one complete, decompressed WAL record payload.
///
/// Supports all record types 1 through 14. Unknown types retain their type byte
/// for callers to count and skip. An empty payload is an error. Variable-length
/// counts are checked against the remaining payload before allocation, and all
/// owned allocations are fallible. References and timestamp deltas use the
/// wrapping arithmetic of the wire format. No series lookup or replay cutoff is
/// applied here. Histogram schemas 9 through 52 are reduced to schema 8,
/// and samples with unknown schemas are skipped. Projection validates span
/// offsets and bucket counts before compacting the decoded vectors in place.
pub fn decode_record(bytes: &[u8]) -> Result<WalRecord> {
    decode_record_counting_unknown_schemas(bytes, &mut 0)
}

pub(crate) fn decode_record_counting_unknown_schemas(
    bytes: &[u8],
    skipped: &mut u64,
) -> Result<WalRecord> {
    decode_record_reusing(
        bytes,
        skipped,
        Cutoff {
            min_time: i64::MIN,
            dropped: &mut 0,
        },
        Vec::new(),
    )
}

/// Replay's in-order cutoff, applied while decoding sample records.
pub(crate) struct Cutoff<'a> {
    /// Samples with earlier timestamps are dropped after validation.
    pub min_time: i64,
    /// Counts the dropped samples.
    pub dropped: &'a mut u64,
}

/// Decode like `decode_record_counting_unknown_schemas`, filling `spare` with
/// sample records to reuse its allocation; other records drop it. Samples
/// with known schemas before `cutoff` are validated and projected, then
/// dropped and counted without allocating.
pub(crate) fn decode_record_reusing(
    bytes: &[u8],
    skipped: &mut u64,
    cutoff: Cutoff<'_>,
    spare: Vec<WalSample>,
) -> Result<WalRecord> {
    let mut cursor = Cursor::new(bytes);
    let kind = cursor.byte()?;
    match kind {
        1 => {
            let mut series = Vec::new();
            while cursor.remaining() != 0 {
                let reference = cursor.be_u64()?;
                let labels = read_labels(&mut cursor)?;
                push(&mut series, WalSeries { reference, labels })?;
            }
            Ok(WalRecord::Series(series))
        }
        2 | 7..=13 => {
            read_samples(&mut cursor, kind, skipped, cutoff, spare).map(WalRecord::Samples)
        }
        3 => {
            let mut tombstones = Vec::new();
            while cursor.remaining() != 0 {
                let stone = WalTombstone {
                    reference: cursor.be_u64()?,
                    min_time: cursor.varint()?,
                    max_time: cursor.varint()?,
                };
                push(&mut tombstones, stone)?;
            }
            Ok(WalRecord::Tombstones(tombstones))
        }
        4 => read_exemplars(&mut cursor).map(WalRecord::Exemplars),
        5 => {
            let mut markers = Vec::new();
            while cursor.remaining() != 0 {
                let marker = WalMmapMarker {
                    reference: cursor.be_u64()?,
                    chunk_reference: cursor.be_u64()?,
                };
                push(&mut markers, marker)?;
            }
            Ok(WalRecord::MmapMarkers(markers))
        }
        6 => read_metadata(&mut cursor).map(WalRecord::Metadata),
        14 => {
            let time = cursor.be_u64()? as i64;
            if cursor.remaining() != 0 {
                return Err(
                    ErrorKind::InvalidData("trailing bytes in minimum valid time record").into(),
                );
            }
            Ok(WalRecord::MinValidTime(time))
        }
        _ => Ok(WalRecord::Unknown { kind }),
    }
}

fn push<T>(values: &mut Vec<T>, value: T) -> Result<()> {
    values
        .try_reserve(1)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    values.push(value);
    Ok(())
}

fn owned_string(value: &str) -> Result<String> {
    let mut result = String::new();
    result
        .try_reserve_exact(value.len())
        .map_err(|_| ErrorKind::AllocationFailed)?;
    result.push_str(value);
    Ok(result)
}

fn count(cursor: &mut Cursor<'_>, min_bytes: usize) -> Result<usize> {
    let count = usize::try_from(cursor.uvarint()?)
        .map_err(|_| ErrorKind::InvalidData("WAL field count exceeds address space"))?;
    if count > cursor.remaining() / min_bytes {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    Ok(count)
}

fn read_vec<T>(
    cursor: &mut Cursor<'_>,
    min_bytes: usize,
    mut read: impl FnMut(&mut Cursor<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    let count = count(cursor, min_bytes)?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    for _ in 0..count {
        values.push(read(cursor)?);
    }
    Ok(values)
}

fn read_labels(cursor: &mut Cursor<'_>) -> Result<Vec<(String, String)>> {
    read_vec(cursor, 2, |cursor| {
        let name = owned_string(cursor.string()?)?;
        let value = owned_string(cursor.string()?)?;
        Ok((name, value))
    })
}

fn read_metadata(cursor: &mut Cursor<'_>) -> Result<Vec<WalMetadata>> {
    let mut values = Vec::new();
    while cursor.remaining() != 0 {
        let reference = cursor.uvarint()?;
        let metric_type = cursor.byte()?;
        let fields = count(cursor, 2)?;
        let mut unit = String::new();
        let mut help = String::new();
        for _ in 0..fields {
            let name = cursor.string()?;
            let value = cursor.string()?;
            if value.is_empty() {
                continue;
            }
            match name {
                "UNIT" => unit = owned_string(value)?,
                "HELP" => help = owned_string(value)?,
                _ => {}
            }
        }
        push(
            &mut values,
            WalMetadata {
                reference,
                metric_type,
                unit,
                help,
            },
        )?;
    }
    Ok(values)
}

fn read_exemplars(cursor: &mut Cursor<'_>) -> Result<Vec<WalExemplar>> {
    let mut values = Vec::new();
    if cursor.remaining() == 0 {
        return Ok(values);
    }
    let reference = cursor.be_u64()?;
    let timestamp = cursor.be_u64()? as i64;
    while cursor.remaining() != 0 {
        let exemplar = WalExemplar {
            reference: reference.wrapping_add(cursor.varint()? as u64),
            timestamp: timestamp.wrapping_add(cursor.varint()?),
            value: read_float(cursor)?,
            labels: read_labels(cursor)?,
        };
        push(&mut values, exemplar)?;
    }
    Ok(values)
}

fn read_samples(
    cursor: &mut Cursor<'_>,
    kind: u8,
    skipped: &mut u64,
    cutoff: Cutoff<'_>,
    mut samples: Vec<WalSample>,
) -> Result<Vec<WalSample>> {
    samples.clear();
    if cursor.remaining() == 0 {
        return Ok(samples);
    }
    // Every encoded sample takes at least ten bytes (two varints and a float or
    // histogram header), so this bounds the count; the cap limits hostile input.
    samples
        .try_reserve((cursor.remaining() / 10).min(4096))
        .map_err(|_| ErrorKind::AllocationFailed)?;
    let v2 = kind >= 11;
    let (base_reference, first_time, first_start) = if v2 {
        (cursor.varint()? as u64, cursor.varint()?, cursor.varint()?)
    } else {
        (cursor.be_u64()?, cursor.be_u64()? as i64, 0)
    };
    let mut previous_reference = base_reference;
    let mut previous_start = first_start;
    // Histograms decode into reused buffers and are copied out when kept.
    let mut histogram = Histogram::default();
    let mut float_histogram = FloatHistogram::default();
    let mut first = true;
    while cursor.remaining() != 0 {
        let (reference, timestamp, start) = if v2 && first {
            (base_reference, first_time, first_start)
        } else {
            let reference = if v2 {
                previous_reference
            } else {
                base_reference
            }
            .wrapping_add(cursor.varint()? as u64);
            let timestamp = first_time.wrapping_add(cursor.varint()?);
            let start = if v2 {
                match cursor.byte()? {
                    0 => 0,
                    1 => previous_start,
                    _ => first_start.wrapping_add(cursor.varint()?),
                }
            } else {
                0
            };
            (reference, timestamp, start)
        };
        let float = match kind {
            2 | 11 => Some(read_float(cursor)?),
            7 | 9 | 12 => {
                read_histogram(cursor, &mut histogram)?;
                None
            }
            8 | 10 | 13 => {
                read_float_histogram(cursor, &mut float_histogram)?;
                None
            }
            _ => unreachable!(),
        };
        previous_reference = reference;
        previous_start = start;
        first = false;
        let schema = match kind {
            2 | 11 => None,
            7 | 9 | 12 => Some(histogram.schema),
            _ => Some(float_histogram.schema),
        };
        if schema.is_some_and(|schema| !crate::histogram_projection::known_schema(schema)) {
            *skipped += 1;
            continue;
        }
        match kind {
            2 | 11 => {}
            7 | 9 | 12 => crate::histogram_projection::histogram(&mut histogram)?,
            _ => crate::histogram_projection::float_histogram(&mut float_histogram)?,
        }
        if timestamp < cutoff.min_time {
            *cutoff.dropped += 1;
            continue;
        }
        let value = match (float, kind) {
            (Some(value), _) => SampleValue::Float(value),
            (None, 7 | 9 | 12) => SampleValue::Histogram(Box::new(copy_histogram(&histogram)?)),
            (None, _) => {
                SampleValue::FloatHistogram(Box::new(copy_float_histogram(&float_histogram)?))
            }
        };
        push(
            &mut samples,
            WalSample {
                reference,
                sample: Sample {
                    timestamp,
                    start_timestamp: (start != 0).then_some(start),
                    value,
                },
            },
        )?;
    }
    // Scalar V2 records carry a value with their first header. The Go histogram
    // V2 decoder also accepts a header-only record, yielding no histograms.
    if kind == 11 && first {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    Ok(samples)
}

fn read_float(cursor: &mut Cursor<'_>) -> Result<f64> {
    Ok(f64::from_bits(cursor.be_u64()?))
}

fn read_hint(cursor: &mut Cursor<'_>) -> Result<CounterResetHint> {
    match cursor.byte()? {
        0 => Ok(CounterResetHint::Unknown),
        1 => Ok(CounterResetHint::Reset),
        2 => Ok(CounterResetHint::NotReset),
        3 => Ok(CounterResetHint::Gauge),
        _ => Err(ErrorKind::InvalidData("unknown WAL histogram reset hint").into()),
    }
}

fn read_i32(cursor: &mut Cursor<'_>) -> Result<i32> {
    i32::try_from(cursor.varint()?)
        .map_err(|_| ErrorKind::InvalidData("WAL histogram field exceeds i32").into())
}

// Like `read_vec`, but refills `values` to reuse its allocation.
fn read_vec_into<T>(
    cursor: &mut Cursor<'_>,
    values: &mut Vec<T>,
    min_bytes: usize,
    mut read: impl FnMut(&mut Cursor<'_>) -> Result<T>,
) -> Result<()> {
    let count = count(cursor, min_bytes)?;
    values.clear();
    values
        .try_reserve_exact(count)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    for _ in 0..count {
        values.push(read(cursor)?);
    }
    Ok(())
}

fn copy_vec<T: Copy>(values: &[T]) -> Result<Vec<T>> {
    let mut copy = Vec::new();
    copy.try_reserve_exact(values.len())
        .map_err(|_| ErrorKind::AllocationFailed)?;
    copy.extend_from_slice(values);
    Ok(copy)
}

fn read_span(cursor: &mut Cursor<'_>) -> Result<Span> {
    Ok(Span {
        offset: read_i32(cursor)?,
        length: u32::try_from(cursor.uvarint()?)
            .map_err(|_| ErrorKind::InvalidData("WAL histogram span length exceeds u32"))?,
    })
}

fn read_histogram(cursor: &mut Cursor<'_>, histogram: &mut Histogram) -> Result<()> {
    histogram.counter_reset_hint = read_hint(cursor)?;
    histogram.schema = read_i32(cursor)?;
    histogram.zero_threshold = read_float(cursor)?;
    histogram.zero_count = cursor.uvarint()?;
    histogram.count = cursor.uvarint()?;
    histogram.sum = read_float(cursor)?;
    read_vec_into(cursor, &mut histogram.positive_spans, 2, read_span)?;
    read_vec_into(cursor, &mut histogram.negative_spans, 2, read_span)?;
    read_vec_into(cursor, &mut histogram.positive_buckets, 1, |cursor| {
        cursor.varint()
    })?;
    read_vec_into(cursor, &mut histogram.negative_buckets, 1, |cursor| {
        cursor.varint()
    })?;
    histogram.custom_values.clear();
    if histogram.schema == -53 {
        read_vec_into(cursor, &mut histogram.custom_values, 8, read_float)?;
    }
    Ok(())
}

fn copy_histogram(histogram: &Histogram) -> Result<Histogram> {
    Ok(Histogram {
        positive_spans: copy_vec(&histogram.positive_spans)?,
        negative_spans: copy_vec(&histogram.negative_spans)?,
        positive_buckets: copy_vec(&histogram.positive_buckets)?,
        negative_buckets: copy_vec(&histogram.negative_buckets)?,
        custom_values: copy_vec(&histogram.custom_values)?,
        ..*histogram
    })
}

fn read_float_histogram(cursor: &mut Cursor<'_>, histogram: &mut FloatHistogram) -> Result<()> {
    histogram.counter_reset_hint = read_hint(cursor)?;
    histogram.schema = read_i32(cursor)?;
    histogram.zero_threshold = read_float(cursor)?;
    histogram.zero_count = read_float(cursor)?;
    histogram.count = read_float(cursor)?;
    histogram.sum = read_float(cursor)?;
    read_vec_into(cursor, &mut histogram.positive_spans, 2, read_span)?;
    read_vec_into(cursor, &mut histogram.negative_spans, 2, read_span)?;
    read_vec_into(cursor, &mut histogram.positive_buckets, 8, read_float)?;
    read_vec_into(cursor, &mut histogram.negative_buckets, 8, read_float)?;
    histogram.custom_values.clear();
    if histogram.schema == -53 {
        read_vec_into(cursor, &mut histogram.custom_values, 8, read_float)?;
    }
    Ok(())
}

fn copy_float_histogram(histogram: &FloatHistogram) -> Result<FloatHistogram> {
    Ok(FloatHistogram {
        positive_spans: copy_vec(&histogram.positive_spans)?,
        negative_spans: copy_vec(&histogram.negative_spans)?,
        positive_buckets: copy_vec(&histogram.positive_buckets)?,
        negative_buckets: copy_vec(&histogram.negative_buckets)?,
        custom_values: copy_vec(&histogram.custom_values)?,
        ..*histogram
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn fixtures() -> Vec<Value> {
        serde_json::from_str(include_str!("../../../testdata/tsdb/wal-records.json")).unwrap()
    }

    fn unhex(value: &str) -> Vec<u8> {
        value
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    fn bits(value: f64) -> String {
        format!("{:016x}", value.to_bits())
    }
    fn floats(values: &[f64]) -> Vec<String> {
        values.iter().map(|&value| bits(value)).collect()
    }
    fn spans(values: &[Span]) -> Vec<Value> {
        values
            .iter()
            .map(|span| json!({"offset":span.offset,"length":span.length}))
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

    fn normalize(record: WalRecord) -> Value {
        let (variant, items): (&str, Vec<Value>) = match record {
            WalRecord::Series(values) => ("series",values.into_iter().map(|value|json!({"reference":value.reference,"labels":value.labels})).collect()),
            WalRecord::Samples(values) => ("samples",values.into_iter().map(|value| {
                let (kind, sample) = match value.sample.value {
                    SampleValue::Float(value) => ("float",json!(bits(value))),
                    SampleValue::Histogram(h) => ("histogram",json!({
                        "hint":hint(h.counter_reset_hint),"schema":h.schema,"zero_threshold":bits(h.zero_threshold),
                        "zero_count":h.zero_count,"count":h.count,"sum":bits(h.sum),
                        "positive_spans":spans(&h.positive_spans),"negative_spans":spans(&h.negative_spans),
                        "positive_buckets":h.positive_buckets,"negative_buckets":h.negative_buckets,"custom_values":floats(&h.custom_values)
                    })),
                    SampleValue::FloatHistogram(h) => ("float_histogram",json!({
                        "hint":hint(h.counter_reset_hint),"schema":h.schema,"zero_threshold":bits(h.zero_threshold),
                        "zero_count":bits(h.zero_count),"count":bits(h.count),"sum":bits(h.sum),
                        "positive_spans":spans(&h.positive_spans),"negative_spans":spans(&h.negative_spans),
                        "positive_buckets":floats(&h.positive_buckets),"negative_buckets":floats(&h.negative_buckets),"custom_values":floats(&h.custom_values)
                    })),
                };
                json!({"reference":value.reference,"timestamp":value.sample.timestamp,"start":value.sample.start_timestamp.unwrap_or(0),"type":kind,"value":sample})
            }).collect()),
            WalRecord::Tombstones(values) => ("tombstones",values.into_iter().map(|value|json!({"reference":value.reference,"min_time":value.min_time,"max_time":value.max_time})).collect()),
            WalRecord::Exemplars(values) => ("exemplars",values.into_iter().map(|value|json!({"reference":value.reference,"timestamp":value.timestamp,"value":bits(value.value),"labels":value.labels})).collect()),
            WalRecord::Metadata(values) => ("metadata",values.into_iter().map(|value|json!({"reference":value.reference,"metric_type":value.metric_type,"unit":value.unit,"help":value.help})).collect()),
            WalRecord::MmapMarkers(values) => ("mmap_markers",values.into_iter().map(|value|json!({"reference":value.reference,"chunk_reference":value.chunk_reference})).collect()),
            WalRecord::MinValidTime(time) => return json!({"variant":"min_valid_time","time":time}),
            WalRecord::Unknown{kind} => return json!({"variant":"unknown","kind":kind}),
        };
        json!({"variant":variant,"items":items})
    }

    fn assert_case(name: &str) {
        let fixtures = fixtures();
        let fixture = fixtures
            .iter()
            .find(|fixture| fixture["name"] == name)
            .unwrap();
        let bytes = unhex(fixture["hex"].as_str().unwrap());
        let record = decode_record(&bytes).unwrap();
        drop(bytes);
        assert_eq!(normalize(record), fixture["expected"], "{name}");
    }

    #[test]
    fn every_byte_truncation_matches_the_go_record_decoder() {
        for fixture in fixtures() {
            let bytes = unhex(fixture["hex"].as_str().unwrap());
            let valid = fixture["valid_prefixes"].as_array().unwrap();
            for end in 0..bytes.len() {
                assert_eq!(
                    decode_record(&bytes[..end]).is_ok(),
                    valid.contains(&json!(end)),
                    "{} at byte {end}",
                    fixture["name"]
                );
            }
        }
    }

    #[test]
    fn all_unrecognized_types_are_skippable_and_empty_records_are_errors() {
        assert!(matches!(
            (decode_record(&[])).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        for kind in (0u8..=255).filter(|kind| !(1..=14).contains(kind)) {
            assert_eq!(
                decode_record(&[kind, 0xff, 0x80]).unwrap(),
                WalRecord::Unknown { kind }
            );
        }
    }

    #[test]
    fn checkpoint_cutoff_rejects_trailing_bytes() {
        let mut bytes = vec![14];
        bytes.extend((-123i64).to_be_bytes());
        assert_eq!(
            decode_record(&bytes).unwrap(),
            WalRecord::MinValidTime(-123)
        );
        bytes.push(0);
        assert!(matches!(
            (decode_record(&bytes)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
    }

    #[test]
    fn counts_are_bounded_before_allocation() {
        let maximum = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1];
        let mut series = vec![1];
        series.extend([0; 8]);
        series.extend(maximum);
        assert!(decode_record(&series).is_err());
        let mut metadata = vec![6, 0, 0];
        metadata.extend(maximum);
        assert!(decode_record(&metadata).is_err());
        let mut histogram = vec![7];
        histogram.extend([0; 38]);
        histogram.extend(maximum);
        assert!(decode_record(&histogram).is_err());
    }

    fn read_spans(cursor: &mut Cursor<'_>) -> Result<Vec<Span>> {
        let mut spans = Vec::new();
        read_vec_into(cursor, &mut spans, 2, read_span)?;
        Ok(spans)
    }

    #[test]
    fn histogram_span_fields_reject_narrowing_overflow() {
        // One span with an offset of 2^31, represented as a signed varint.
        let offset = [1, 0x80, 0x80, 0x80, 0x80, 0x10, 0];
        assert!(matches!(
            (read_spans(&mut Cursor::new(&offset)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
        // One span with zero offset and a length of 2^32.
        let length = [1, 0, 0x80, 0x80, 0x80, 0x80, 0x10];
        assert!(matches!(
            (read_spans(&mut Cursor::new(&length)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
    }

    #[test]
    fn malformed_records_do_not_panic_or_trust_arbitrary_counts() {
        let mut state = 0x5eed_cafe_d00d_beefu64;
        for case in 0..5000 {
            let mut bytes = vec![0; 1 + case % 128];
            for byte in &mut bytes {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *byte = state as u8;
            }
            bytes[0] = 1 + (case % 14) as u8;
            let _ = decode_record(&bytes);
        }
    }

    #[test]
    fn invalid_utf8_labels_are_rejected_without_lossy_conversion() {
        let mut series = vec![1];
        series.extend([0; 8]);
        series.extend([1, 1, 0xff, 0]);
        assert!(matches!(
            (decode_record(&series)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
    }

    #[test]
    fn nonstandard_explicit_start_marker_matches_go() {
        let mut bytes = vec![11, 2, 20, 10];
        bytes.extend([0; 8]);
        bytes.extend([2, 4, 255, 1]);
        bytes.extend(1f64.to_bits().to_be_bytes());
        let WalRecord::Samples(samples) = decode_record(&bytes).unwrap() else {
            panic!("samples expected")
        };
        assert_eq!(samples[1].reference, 2);
        assert_eq!(samples[1].sample.timestamp, 12);
        assert_eq!(samples[1].sample.start_timestamp, Some(4));
    }

    #[test]
    fn invalid_histogram_reset_hints_are_rejected() {
        let fixture = fixtures()
            .into_iter()
            .find(|fixture| fixture["name"] == "histogram_v1_extremes")
            .unwrap();
        let bytes = unhex(fixture["hex"].as_str().unwrap());
        let mut cursor = Cursor::new(&bytes);
        cursor.take(17).unwrap();
        cursor.varint().unwrap();
        cursor.varint().unwrap();
        let hint_offset = bytes.len() - cursor.remaining();
        let mut changed = bytes;
        changed[hint_offset] = 255;
        assert!(matches!(
            (decode_record(&changed)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
    }
    #[test]
    fn go_series_unicode_and_empty() {
        assert_case("series_unicode_and_empty");
    }

    #[test]
    fn go_tombstones_extremes() {
        assert_case("tombstones_extremes");
    }

    #[test]
    fn go_exemplars_negative_deltas() {
        assert_case("exemplars_negative_deltas");
    }

    #[test]
    fn go_mmap_markers_extremes() {
        assert_case("mmap_markers_extremes");
    }

    #[test]
    fn go_metadata_unicode_and_unknown_type() {
        assert_case("metadata_unicode_and_unknown_type");
    }

    #[test]
    fn go_metadata_unknown_duplicate_empty_fields() {
        assert_case("metadata_unknown_duplicate_empty_fields");
    }

    #[test]
    fn go_min_valid_time_negative_9223372036854775808() {
        assert_case("min_valid_time_-9223372036854775808");
    }

    #[test]
    fn go_min_valid_time_negative_1() {
        assert_case("min_valid_time_-1");
    }

    #[test]
    fn go_min_valid_time_0() {
        assert_case("min_valid_time_0");
    }

    #[test]
    fn go_min_valid_time_9223372036854775807() {
        assert_case("min_valid_time_9223372036854775807");
    }

    #[test]
    fn go_samples_v1_extremes() {
        assert_case("samples_v1_extremes");
    }

    #[test]
    fn go_samples_v2_all_st_markers_and_wrapping() {
        assert_case("samples_v2_all_st_markers_and_wrapping");
    }

    #[test]
    fn go_histogram_v1_extremes() {
        assert_case("histogram_v1_extremes");
    }

    #[test]
    fn go_float_histogram_v1_extremes() {
        assert_case("float_histogram_v1_extremes");
    }

    #[test]
    fn go_custom_histogram_v1() {
        assert_case("custom_histogram_v1");
    }

    #[test]
    fn go_custom_float_histogram_v1() {
        assert_case("custom_float_histogram_v1");
    }

    #[test]
    fn go_histogram_v2_extremes() {
        assert_case("histogram_v2_extremes");
    }

    #[test]
    fn go_float_histogram_v2_extremes() {
        assert_case("float_histogram_v2_extremes");
    }

    #[test]
    fn go_custom_histogram_v2() {
        assert_case("custom_histogram_v2");
    }

    #[test]
    fn go_custom_float_histogram_v2() {
        assert_case("custom_float_histogram_v2");
    }

    #[test]
    fn go_mixed_histogram_v2() {
        assert_case("mixed_histogram_v2");
    }

    #[test]
    fn go_mixed_float_histogram_v2() {
        assert_case("mixed_float_histogram_v2");
    }

    #[test]
    fn go_empty_type_1() {
        assert_case("empty_type_1");
    }

    #[test]
    fn go_empty_type_2() {
        assert_case("empty_type_2");
    }

    #[test]
    fn go_empty_type_3() {
        assert_case("empty_type_3");
    }

    #[test]
    fn go_empty_type_4() {
        assert_case("empty_type_4");
    }

    #[test]
    fn go_empty_type_5() {
        assert_case("empty_type_5");
    }

    #[test]
    fn go_empty_type_6() {
        assert_case("empty_type_6");
    }

    #[test]
    fn go_empty_type_7() {
        assert_case("empty_type_7");
    }

    #[test]
    fn go_empty_type_8() {
        assert_case("empty_type_8");
    }

    #[test]
    fn go_empty_type_9() {
        assert_case("empty_type_9");
    }

    #[test]
    fn go_empty_type_10() {
        assert_case("empty_type_10");
    }

    #[test]
    fn go_empty_type_11() {
        assert_case("empty_type_11");
    }

    #[test]
    fn go_empty_type_12() {
        assert_case("empty_type_12");
    }

    #[test]
    fn go_empty_type_13() {
        assert_case("empty_type_13");
    }

    #[test]
    fn go_unknown_type() {
        assert_case("unknown_type");
    }
}
