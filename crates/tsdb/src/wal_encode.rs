//! Encoding of WAL record payloads, matching Go's `record.Encoder`.
//!
//! Payloads exclude page framing, compression and checksums; see
//! [`crate::wal_writer`]. Every function appends one complete record.

use crate::{
    CounterResetHint, FloatHistogram, Histogram, SampleValue, WalExemplar, WalMetadata, WalSample,
    WalSeries,
};

const SERIES: u8 = 1;
const SAMPLES: u8 = 2;
const TOMBSTONES: u8 = 3;
const EXEMPLARS: u8 = 4;
const MMAP_MARKERS: u8 = 5;
const METADATA: u8 = 6;
const HISTOGRAMS: u8 = 7;
const FLOAT_HISTOGRAMS: u8 = 8;
const CUSTOM_HISTOGRAMS: u8 = 9;
const CUSTOM_FLOAT_HISTOGRAMS: u8 = 10;
const SAMPLES_V2: u8 = 11;
const MIN_VALID_TIME: u8 = 14;
const HISTOGRAMS_V2: u8 = 12;
const FLOAT_HISTOGRAMS_V2: u8 = 13;
const CUSTOM_SCHEMA: i32 = -53;

/// Go's `Encbuf` primitives over a growable byte buffer.
pub(crate) struct Buf(Vec<u8>);

impl Buf {
    pub(crate) fn empty() -> Self {
        Self(Vec::new())
    }
    pub(crate) fn new(kind: u8) -> Self {
        Self(vec![kind])
    }
    fn with_capacity(kind: u8, capacity: usize) -> Self {
        let mut bytes = Vec::with_capacity(capacity.max(1));
        bytes.push(kind);
        Self(bytes)
    }
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.0
    }
    pub(crate) fn byte(&mut self, value: u8) {
        self.0.push(value);
    }
    pub(crate) fn be64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_be_bytes());
    }
    fn float(&mut self, value: f64) {
        self.be64(value.to_bits());
    }
    pub(crate) fn uvarint(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.0.push(value as u8 | 0x80);
            value >>= 7;
        }
        self.0.push(value as u8);
    }
    pub(crate) fn varint(&mut self, value: i64) {
        self.uvarint(((value as u64) << 1) ^ ((value >> 63) as u64));
    }
    pub(crate) fn bytes(&mut self, value: &[u8]) {
        self.uvarint(value.len() as u64);
        self.0.extend_from_slice(value);
    }
    fn string(&mut self, value: &str) {
        self.bytes(value.as_bytes());
    }
    pub(crate) fn labels(&mut self, labels: &[(String, String)]) {
        self.uvarint(labels.len() as u64);
        for (name, value) in labels {
            self.string(name);
            self.string(value);
        }
    }
    fn hint(&mut self, hint: CounterResetHint) {
        self.byte(match hint {
            CounterResetHint::Unknown => 0,
            CounterResetHint::Reset => 1,
            CounterResetHint::NotReset => 2,
            CounterResetHint::Gauge => 3,
        });
    }
    fn spans(&mut self, spans: &[crate::Span]) {
        self.uvarint(spans.len() as u64);
        for span in spans {
            self.varint(i64::from(span.offset));
            self.uvarint(u64::from(span.length));
        }
    }
    pub(crate) fn histogram(&mut self, value: &Histogram) {
        self.hint(value.counter_reset_hint);
        self.varint(i64::from(value.schema));
        self.float(value.zero_threshold);
        self.uvarint(value.zero_count);
        self.uvarint(value.count);
        self.float(value.sum);
        self.spans(&value.positive_spans);
        self.spans(&value.negative_spans);
        self.uvarint(value.positive_buckets.len() as u64);
        for &bucket in &value.positive_buckets {
            self.varint(bucket);
        }
        self.uvarint(value.negative_buckets.len() as u64);
        for &bucket in &value.negative_buckets {
            self.varint(bucket);
        }
        if value.schema == CUSTOM_SCHEMA {
            self.uvarint(value.custom_values.len() as u64);
            for &bound in &value.custom_values {
                self.float(bound);
            }
        }
    }
    pub(crate) fn float_histogram(&mut self, value: &FloatHistogram) {
        self.hint(value.counter_reset_hint);
        self.varint(i64::from(value.schema));
        self.float(value.zero_threshold);
        self.float(value.zero_count);
        self.float(value.count);
        self.float(value.sum);
        self.spans(&value.positive_spans);
        self.spans(&value.negative_spans);
        self.uvarint(value.positive_buckets.len() as u64);
        for &bucket in &value.positive_buckets {
            self.float(bucket);
        }
        self.uvarint(value.negative_buckets.len() as u64);
        for &bucket in &value.negative_buckets {
            self.float(bucket);
        }
        if value.schema == CUSTOM_SCHEMA {
            self.uvarint(value.custom_values.len() as u64);
            for &bound in &value.custom_values {
                self.float(bound);
            }
        }
    }
    // Go's `writeSTMarker`: absent, repeated or explicit start timestamps.
    fn start(&mut self, start: i64, first: i64, previous: i64) {
        if start == 0 {
            self.byte(0);
        } else if start == previous {
            self.byte(1);
        } else {
            self.byte(2);
            self.varint(start.wrapping_sub(first));
        }
    }
}

fn start(sample: &WalSample) -> i64 {
    sample.sample.start_timestamp.unwrap_or(0)
}

/// Encode series definitions with their labels in the given order.
pub(crate) fn series(series: &[WalSeries]) -> Vec<u8> {
    let mut buf = Buf::with_capacity(
        SERIES,
        1usize.saturating_add(series.len().saturating_mul(64)),
    );
    for entry in series {
        buf.be64(entry.reference);
        buf.labels(&entry.labels);
    }
    buf.0
}

/// Encode a checkpoint's minimum valid time.
pub(crate) fn min_valid_time(time: i64) -> Vec<u8> {
    let mut buf = Buf::with_capacity(MIN_VALID_TIME, 9);
    buf.be64(time as u64);
    buf.0
}

/// Encode tombstones, one interval per entry.
pub(crate) fn tombstones(stones: &[crate::WalTombstone]) -> Vec<u8> {
    let mut buf = Buf::with_capacity(
        TOMBSTONES,
        1usize.saturating_add(stones.len().saturating_mul(24)),
    );
    for stone in stones {
        buf.be64(stone.reference);
        buf.varint(stone.min_time);
        buf.varint(stone.max_time);
    }
    buf.0
}

/// Encode out-of-order chunk markers: series and chunk references.
pub(crate) fn mmap_markers(markers: &[crate::WalMmapMarker]) -> Vec<u8> {
    let mut buf = Buf::with_capacity(
        MMAP_MARKERS,
        1usize.saturating_add(markers.len().saturating_mul(16)),
    );
    for marker in markers {
        buf.be64(marker.reference);
        buf.be64(marker.chunk_reference);
    }
    buf.0
}

/// Encode metadata with Go's two fields, `UNIT` then `HELP`.
pub(crate) fn metadata(metadata: &[WalMetadata]) -> Vec<u8> {
    let mut buf = Buf::with_capacity(
        METADATA,
        1usize.saturating_add(metadata.len().saturating_mul(64)),
    );
    for entry in metadata {
        buf.uvarint(entry.reference);
        buf.byte(entry.metric_type);
        buf.uvarint(2);
        buf.string("UNIT");
        buf.string(&entry.unit);
        buf.string("HELP");
        buf.string(&entry.help);
    }
    buf.0
}

/// Encode exemplars as deltas from the first reference and timestamp.
pub(crate) fn exemplars(exemplars: &[WalExemplar]) -> Vec<u8> {
    let Some(first) = exemplars.first() else {
        return Buf::with_capacity(EXEMPLARS, 1).0;
    };
    let mut buf = Buf::with_capacity(
        EXEMPLARS,
        17usize.saturating_add(exemplars.len().saturating_mul(48)),
    );
    buf.be64(first.reference);
    buf.be64(first.timestamp as u64);
    for exemplar in exemplars {
        buf.varint(exemplar.reference.wrapping_sub(first.reference) as i64);
        buf.varint(exemplar.timestamp.wrapping_sub(first.timestamp));
        buf.float(exemplar.value);
        buf.labels(&exemplar.labels);
    }
    buf.0
}

/// Encode scalar samples. V2 records keep start timestamps; V1 drops them.
///
/// Every sample must hold a float value.
pub(crate) fn floats(samples: &[WalSample], store_st: bool) -> Vec<u8> {
    let kind = if store_st { SAMPLES_V2 } else { SAMPLES };
    if samples.is_empty() {
        return Buf::with_capacity(kind, 1).0;
    }
    let header = if store_st { 25usize } else { 17usize };
    let capacity = header.saturating_add(samples.len().saturating_mul(24));
    let mut stream = RecordStream::new(kind, store_st);
    for sample in samples {
        let value = match sample.sample.value {
            SampleValue::Float(value) => value,
            _ => unreachable!("float sample record"),
        };
        stream.push(
            sample.reference,
            sample.sample.timestamp,
            start(sample),
            capacity,
            |buf| buf.float(value),
        );
    }
    stream.finish().expect("non-empty float sample record")
}

/// Encode integer or float histogram samples into one or two records.
///
/// V1 splits custom-bucket histograms into their own record type after the
/// exponential ones, like Go; V2 keeps one record. Empty V1 parts produce no
/// record. Every sample must hold the same histogram type.
pub(crate) fn histograms(samples: &[WalSample], store_st: bool) -> Vec<Vec<u8>> {
    let float = matches!(
        samples.first().map(|sample| &sample.sample.value),
        Some(SampleValue::FloatHistogram(_))
    );
    let encode = |buf: &mut Buf, sample: &WalSample| match &sample.sample.value {
        SampleValue::Histogram(value) => buf.histogram(value),
        SampleValue::FloatHistogram(value) => buf.float_histogram(value),
        SampleValue::Float(_) => unreachable!("histogram sample record"),
    };
    let custom = |sample: &WalSample| match &sample.sample.value {
        SampleValue::Histogram(value) => value.schema == CUSTOM_SCHEMA,
        SampleValue::FloatHistogram(value) => value.schema == CUSTOM_SCHEMA,
        SampleValue::Float(_) => false,
    };
    if store_st {
        let kind = if float {
            FLOAT_HISTOGRAMS_V2
        } else {
            HISTOGRAMS_V2
        };
        if samples.is_empty() {
            return vec![Buf::with_capacity(kind, 1).0];
        }
        let capacity = 25usize.saturating_add(samples.len().saturating_mul(64));
        let mut stream = RecordStream::new(kind, true);
        for sample in samples {
            stream.push(
                sample.reference,
                sample.sample.timestamp,
                start(sample),
                capacity,
                |buf| encode(buf, sample),
            );
        }
        return vec![stream.finish().expect("non-empty v2 histogram record")];
    }
    let (kind, custom_kind) = match float {
        true => (FLOAT_HISTOGRAMS, CUSTOM_FLOAT_HISTOGRAMS),
        false => (HISTOGRAMS, CUSTOM_HISTOGRAMS),
    };
    // Go emits an empty exponential record only when there are no samples at all.
    if samples.is_empty() {
        return vec![Buf::with_capacity(kind, 1).0];
    }
    let custom_count = samples.iter().filter(|s| custom(s)).count();
    let exp_count = samples.len() - custom_count;
    let exp_capacity = 17usize.saturating_add(exp_count.saturating_mul(64));
    let custom_capacity = 17usize.saturating_add(custom_count.saturating_mul(64));
    let mut exponential = RecordStream::new(kind, false);
    let mut custom_stream = RecordStream::new(custom_kind, false);
    for sample in samples {
        let (target, capacity) = if custom(sample) {
            (&mut custom_stream, custom_capacity)
        } else {
            (&mut exponential, exp_capacity)
        };
        target.push(
            sample.reference,
            sample.sample.timestamp,
            0,
            capacity,
            |buf| {
                encode(buf, sample);
            },
        );
    }
    let mut records = Vec::new();
    if let Some(record) = exponential.finish() {
        records.push(record);
    }
    if let Some(record) = custom_stream.finish() {
        records.push(record);
    }
    records
}

struct RecordStream {
    buf: Option<Buf>,
    kind: u8,
    v2: bool,
    first_ref: u64,
    first_ts: i64,
    first_start: i64,
    prev_ref: u64,
    prev_start: i64,
}

impl RecordStream {
    fn new(kind: u8, v2: bool) -> Self {
        Self {
            buf: None,
            kind,
            v2,
            first_ref: 0,
            first_ts: 0,
            first_start: 0,
            prev_ref: 0,
            prev_start: 0,
        }
    }

    fn push(
        &mut self,
        reference: u64,
        timestamp: i64,
        start: i64,
        initial_capacity: usize,
        value: impl FnOnce(&mut Buf),
    ) {
        if let Some(buf) = &mut self.buf {
            if self.v2 {
                buf.varint(reference.wrapping_sub(self.prev_ref) as i64);
                buf.varint(timestamp.wrapping_sub(self.first_ts));
                buf.start(start, self.first_start, self.prev_start);
                value(buf);
                self.prev_ref = reference;
                self.prev_start = start;
            } else {
                buf.varint(reference.wrapping_sub(self.first_ref) as i64);
                buf.varint(timestamp.wrapping_sub(self.first_ts));
                value(buf);
            }
            return;
        }
        let mut buf = Buf::with_capacity(self.kind, initial_capacity);
        self.first_ref = reference;
        self.first_ts = timestamp;
        self.first_start = start;
        self.prev_ref = reference;
        self.prev_start = start;
        if self.v2 {
            buf.varint(reference as i64);
            buf.varint(timestamp);
            buf.varint(start);
            value(&mut buf);
        } else {
            buf.be64(reference);
            buf.be64(timestamp as u64);
            buf.varint(0);
            buf.varint(0);
            value(&mut buf);
        }
        self.buf = Some(buf);
    }

    fn finish(&mut self) -> Option<Vec<u8>> {
        self.buf.take().map(|buf| buf.0)
    }
}

/// Incremental WBL sample encoder that emits floats, histograms (exponential
/// then custom-bucket in V1), and float histograms in Go's `collectOOORecords`
/// order without cloning samples into intermediate buffers.
pub(crate) struct WblSampleBatch {
    store_st: bool,
    floats: RecordStream,
    histograms: RecordStream,
    custom_histograms: RecordStream,
    float_histograms: RecordStream,
    custom_float_histograms: RecordStream,
}

impl WblSampleBatch {
    pub(crate) fn new(store_st: bool) -> Self {
        Self {
            store_st,
            floats: RecordStream::new(if store_st { SAMPLES_V2 } else { SAMPLES }, store_st),
            histograms: RecordStream::new(
                if store_st { HISTOGRAMS_V2 } else { HISTOGRAMS },
                store_st,
            ),
            custom_histograms: RecordStream::new(CUSTOM_HISTOGRAMS, false),
            float_histograms: RecordStream::new(
                if store_st {
                    FLOAT_HISTOGRAMS_V2
                } else {
                    FLOAT_HISTOGRAMS
                },
                store_st,
            ),
            custom_float_histograms: RecordStream::new(CUSTOM_FLOAT_HISTOGRAMS, false),
        }
    }

    pub(crate) fn push(&mut self, sample: &WalSample) {
        let reference = sample.reference;
        let timestamp = sample.sample.timestamp;
        let st = start(sample);
        match &sample.sample.value {
            SampleValue::Float(value) => {
                // Sized for a singleton record (V1 is 27 bytes, V2 up to 39).
                let initial = if self.store_st { 40 } else { 32 };
                self.floats
                    .push(reference, timestamp, st, initial, |buf| buf.float(*value));
            }
            SampleValue::Histogram(value) => {
                let stream = if !self.store_st && value.schema == CUSTOM_SCHEMA {
                    &mut self.custom_histograms
                } else {
                    &mut self.histograms
                };
                stream.push(reference, timestamp, st, 64, |buf| buf.histogram(value));
            }
            SampleValue::FloatHistogram(value) => {
                let stream = if !self.store_st && value.schema == CUSTOM_SCHEMA {
                    &mut self.custom_float_histograms
                } else {
                    &mut self.float_histograms
                };
                stream.push(reference, timestamp, st, 64, |buf| {
                    buf.float_histogram(value)
                });
            }
        }
    }

    pub(crate) fn flush(&mut self, records: &mut Vec<Vec<u8>>) {
        for stream in [
            &mut self.floats,
            &mut self.histograms,
            &mut self.custom_histograms,
            &mut self.float_histograms,
            &mut self.custom_float_histograms,
        ] {
            if let Some(record) = stream.finish() {
                records.push(record);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WalRecord, decode_record};

    fn unhex(value: &str) -> Vec<u8> {
        (0..value.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
            .collect()
    }

    // Re-encoding Go's records reproduces their exact bytes.
    #[test]
    fn reencoding_go_records_matches_their_bytes() {
        let fixtures: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../../testdata/tsdb/wal-records.json")).unwrap();
        let mut checked = 0;
        for fixture in fixtures {
            let name = fixture["name"].as_str().unwrap();
            let bytes = unhex(fixture["hex"].as_str().unwrap());
            // Mixed V2 records are not produced by one Go encoder call with
            // custom histograms split out, and tombstones, markers and
            // MinValidTime are never written by appenders.
            let kind = bytes[0];
            let Ok(record) = decode_record(&bytes) else {
                continue;
            };
            // Go's empty records carry only their type byte.
            if matches!(&record, WalRecord::Samples(samples) if samples.is_empty()) {
                continue;
            }
            let encoded = match (kind, record) {
                (SERIES, WalRecord::Series(series)) => vec![super::series(&series)],
                (METADATA, WalRecord::Metadata(entries)) => {
                    // Go's decoder drops unknown fields; only canonical inputs round-trip.
                    if name.contains("unknown_duplicate") {
                        continue;
                    }
                    vec![metadata(&entries)]
                }
                (EXEMPLARS, WalRecord::Exemplars(entries)) => vec![exemplars(&entries)],
                (MMAP_MARKERS, WalRecord::MmapMarkers(entries)) => vec![mmap_markers(&entries)],
                (TOMBSTONES, WalRecord::Tombstones(entries)) => vec![tombstones(&entries)],
                (MIN_VALID_TIME, WalRecord::MinValidTime(time)) => vec![min_valid_time(time)],
                (SAMPLES, WalRecord::Samples(samples)) => vec![floats(&samples, false)],
                (SAMPLES_V2, WalRecord::Samples(samples)) => {
                    vec![floats(&samples, true)]
                }
                (HISTOGRAMS | FLOAT_HISTOGRAMS, WalRecord::Samples(samples)) => {
                    histograms(&samples, false)
                }
                (CUSTOM_HISTOGRAMS | CUSTOM_FLOAT_HISTOGRAMS, WalRecord::Samples(samples)) => {
                    histograms(&samples, false)
                }
                (HISTOGRAMS_V2 | FLOAT_HISTOGRAMS_V2, WalRecord::Samples(samples)) => {
                    histograms(&samples, true)
                }
                _ => continue,
            };
            assert_eq!(encoded, vec![bytes], "{name}");
            checked += 1;
        }
        assert!(checked >= 15, "{checked}");
    }

    #[test]
    fn v1_histograms_split_custom_buckets_after_exponential() {
        let sample = |reference, schema| WalSample {
            reference,
            sample: crate::Sample {
                timestamp: 10,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::new(Histogram {
                    schema,
                    ..Default::default()
                })),
            },
        };
        let samples = [sample(1, -53), sample(2, 0), sample(3, -53)];
        let records = histograms(&samples, false);
        assert_eq!(records.len(), 2);
        let decoded: Vec<_> = records
            .iter()
            .map(|record| match decode_record(record).unwrap() {
                WalRecord::Samples(samples) => samples.iter().map(|s| s.reference).collect(),
                _ => unreachable!(),
            })
            .collect::<Vec<Vec<u64>>>();
        assert_eq!(decoded, vec![vec![2], vec![1, 3]]);
        assert_eq!(records[0][0], HISTOGRAMS);
        assert_eq!(records[1][0], CUSTOM_HISTOGRAMS);
        assert_eq!(histograms(&samples[..1], false)[0][0], CUSTOM_HISTOGRAMS);
        assert_eq!(histograms(&samples, true).len(), 1);
    }

    #[test]
    fn wbl_sample_batch_matches_slice_encoders_for_v1_and_v2() {
        let float_samples = vec![
            WalSample {
                reference: 5,
                sample: crate::Sample {
                    timestamp: 100,
                    start_timestamp: Some(50),
                    value: SampleValue::Float(1.5),
                },
            },
            WalSample {
                reference: 8,
                sample: crate::Sample {
                    timestamp: 120,
                    start_timestamp: Some(50),
                    value: SampleValue::Float(2.5),
                },
            },
            WalSample {
                reference: 3,
                sample: crate::Sample {
                    timestamp: 110,
                    start_timestamp: None,
                    value: SampleValue::Float(3.5),
                },
            },
        ];
        let hist_samples = vec![
            WalSample {
                reference: 10,
                sample: crate::Sample {
                    timestamp: 200,
                    start_timestamp: Some(150),
                    value: SampleValue::Histogram(Box::new(Histogram {
                        schema: CUSTOM_SCHEMA,
                        custom_values: vec![1.0, 2.0],
                        ..Default::default()
                    })),
                },
            },
            WalSample {
                reference: 11,
                sample: crate::Sample {
                    timestamp: 210,
                    start_timestamp: Some(150),
                    value: SampleValue::Histogram(Box::new(Histogram {
                        schema: 0,
                        count: 1,
                        zero_count: 1,
                        ..Default::default()
                    })),
                },
            },
        ];
        let fhist_samples = vec![
            WalSample {
                reference: 20,
                sample: crate::Sample {
                    timestamp: 300,
                    start_timestamp: None,
                    value: SampleValue::FloatHistogram(Box::new(FloatHistogram {
                        schema: 1,
                        count: 2.0,
                        zero_count: 2.0,
                        ..Default::default()
                    })),
                },
            },
            WalSample {
                reference: 21,
                sample: crate::Sample {
                    timestamp: 310,
                    start_timestamp: Some(250),
                    value: SampleValue::FloatHistogram(Box::new(FloatHistogram {
                        schema: CUSTOM_SCHEMA,
                        custom_values: vec![0.5],
                        ..Default::default()
                    })),
                },
            },
        ];
        for store_st in [false, true] {
            let mut batch = WblSampleBatch::new(store_st);
            // Interleave all sample types as OOO commits do.
            for sample in [
                &float_samples[0],
                &hist_samples[0],
                &fhist_samples[0],
                &float_samples[1],
                &hist_samples[1],
                &fhist_samples[1],
                &float_samples[2],
            ] {
                batch.push(sample);
            }
            let mut actual = Vec::new();
            batch.flush(&mut actual);
            let mut expected = vec![floats(&float_samples, store_st)];
            expected.extend(histograms(&hist_samples, store_st));
            expected.extend(histograms(&fhist_samples, store_st));
            assert_eq!(actual, expected, "store_st={store_st}");
            // Flushing an already-flushed batch emits nothing.
            let mut empty = Vec::new();
            batch.flush(&mut empty);
            assert!(empty.is_empty());
        }
        // Singleton WBL float record does not over-reserve hundreds of bytes.
        let mut singleton = WblSampleBatch::new(false);
        singleton.push(&float_samples[0]);
        let mut out = Vec::new();
        singleton.flush(&mut out);
        assert_eq!(out[0], floats(&float_samples[..1], false));
        assert!(out[0].capacity() <= 64, "capacity={}", out[0].capacity());

        // V1 histogram split sizes each record from its own sample count.
        let mut skewed = vec![hist_samples[0].clone()];
        skewed.extend(std::iter::repeat_n(hist_samples[1].clone(), 1000));
        let split = histograms(&skewed, false);
        assert_eq!(split.len(), 2);
        assert!(
            split[1].capacity() <= 128,
            "custom capacity={}",
            split[1].capacity()
        );
    }
}
