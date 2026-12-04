use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::bits::Bits;
use crate::histogram_common::{Layout, STALE_NAN, XorValue, decode_xor_f64, reset_hint};
use crate::st::StartTimestamp;
use crate::{CounterResetHint, FloatHistogram, Result, Sample};

/// Structure-of-arrays bucket state: contiguous `f64` values (copied directly
/// in `fill`) and 2-byte `(leading, width)` XOR windows (10 B/bucket total).
#[derive(Debug, Clone, Default)]
struct XorBuckets {
    values: Vec<f64>,
    windows: Vec<(u8, u8)>,
}

impl XorBuckets {
    fn reserve_fresh(count: usize) -> Result<Self> {
        let mut values = Vec::new();
        values
            .try_reserve_exact(count)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        let mut windows = Vec::new();
        windows
            .try_reserve_exact(count)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        Ok(Self { values, windows })
    }

    fn read_first(&mut self, count: usize, bits: &mut Bits<'_>) -> Result<()> {
        for _ in 0..count {
            self.values.push(f64::from_bits(bits.read(64)?));
        }
        self.windows.resize(count, (0, 64));
        Ok(())
    }

    fn decode_next(&mut self, bits: &mut Bits<'_>) -> Result<()> {
        for (value, (leading, width)) in self.values.iter_mut().zip(&mut self.windows) {
            decode_xor_f64(value, leading, width, bits)?;
        }
        Ok(())
    }
}

/// Decodes Prometheus floating-point native histogram chunk payloads.
///
/// Each sample owns its spans and bucket populations. Floating-point fields
/// retain their IEEE 754 bits. A stale sample has only its sum populated,
/// matching the Prometheus iterator. Errors are yielded once and end iteration.
#[derive(Debug, Clone)]
pub struct FloatHistogramSamples<'a> {
    bits: Bits<'a>,
    remaining: u16,
    decoded: u16,
    reset_header: u8,
    start_timestamp: Option<StartTimestamp>,
    timestamp: i64,
    delta: i64,
    layout: Option<Layout>,
    count: XorValue,
    zero_count: XorValue,
    sum: XorValue,
    positive_buckets: XorBuckets,
    negative_buckets: XorBuckets,
    project: bool,
}

impl<'a> FloatHistogramSamples<'a> {
    /// Creates an iterator over an encoding 3 payload, excluding its framing.
    ///
    /// Checks the header immediately and sample bodies during iteration.
    pub fn new(data: &'a [u8]) -> Result<Self> {
        Self::from_storage(Cow::Borrowed(data), 0, false)
    }

    /// Creates an iterator over an encoding 6 payload with start timestamps.
    pub fn with_start_timestamps(data: &'a [u8]) -> Result<Self> {
        Self::from_storage(Cow::Borrowed(data), 0, true)
    }

    /// Decode at the chunk's stored resolution without projecting schemas
    /// `9..=52` down to 8. Used when recoding an active chunk in place.
    pub(crate) fn without_projection(mut self) -> Self {
        self.project = false;
        self
    }

    pub(crate) fn into_owned(self) -> FloatHistogramSamples<'static> {
        FloatHistogramSamples {
            bits: self.bits.into_owned(),
            remaining: self.remaining,
            decoded: self.decoded,
            reset_header: self.reset_header,
            start_timestamp: self.start_timestamp,
            timestamp: self.timestamp,
            delta: self.delta,
            layout: self.layout,
            count: self.count,
            zero_count: self.zero_count,
            sum: self.sum,
            positive_buckets: self.positive_buckets,
            negative_buckets: self.negative_buckets,
            project: self.project,
        }
    }

    pub(crate) fn from_storage(
        data: Cow<'a, [u8]>,
        offset: usize,
        with_start_timestamps: bool,
    ) -> Result<Self> {
        let header: [u8; 3] = data
            .get(offset..)
            .and_then(|data| data.get(..3))
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?
            .try_into()
            .unwrap();
        let count = u16::from_be_bytes([header[0], header[1]]);
        Ok(Self {
            bits: Bits::from_storage(data, offset + 3),
            remaining: if with_start_timestamps {
                count & 0x3fff
            } else {
                count
            },
            decoded: 0,
            reset_header: header[if with_start_timestamps { 0 } else { 2 }],
            start_timestamp: with_start_timestamps.then(|| StartTimestamp::new(header[2])),
            timestamp: 0,
            delta: 0,
            layout: None,
            count: XorValue::default(),
            zero_count: XorValue::default(),
            sum: XorValue::default(),
            positive_buckets: XorBuckets::default(),
            negative_buckets: XorBuckets::default(),
            project: true,
        })
    }

    fn decode(&mut self) -> Result<Sample<FloatHistogram>> {
        let start_timestamp = self.decode_state()?;
        let mut value = FloatHistogram::default();
        self.fill(&mut value, self.decoded + 1)?;
        Ok(Sample {
            timestamp: self.timestamp,
            start_timestamp,
            value,
        })
    }

    fn decode_state(&mut self) -> Result<Option<i64>> {
        let previous_timestamp = self.timestamp;
        if self.decoded == 0 {
            let mut layout = Layout::read(&mut self.bits)?;
            self.timestamp = self.bits.varbit_int()?;
            self.count.first(&mut self.bits)?;
            self.zero_count.first(&mut self.bits)?;
            self.sum.first(&mut self.bits)?;
            let (positive, negative) = layout.bucket_counts(&self.bits, 64)?;
            if self.project && self.remaining > 1 {
                layout.prepare_projection()?;
            }
            // At least 64 bits per bucket remain, so this is bounded by the input.
            self.positive_buckets = XorBuckets::reserve_fresh(positive)?;
            self.negative_buckets = XorBuckets::reserve_fresh(negative)?;
            self.positive_buckets.read_first(positive, &mut self.bits)?;
            self.negative_buckets.read_first(negative, &mut self.bits)?;
            self.layout = Some(layout);
        } else {
            self.delta = self.delta.wrapping_add(self.bits.varbit_int()?);
            // Timestamp differences use signed arithmetic modulo 2^64.
            self.timestamp = self.timestamp.wrapping_add(self.delta);
            self.count.next(&mut self.bits)?;
            self.zero_count.next(&mut self.bits)?;
            self.sum.next(&mut self.bits)?;
            if self.sum.bits != STALE_NAN {
                self.positive_buckets.decode_next(&mut self.bits)?;
                self.negative_buckets.decode_next(&mut self.bits)?;
            }
        }
        match &mut self.start_timestamp {
            Some(start) => start.read(
                &mut self.bits,
                self.decoded,
                self.timestamp,
                previous_timestamp,
            ),
            None => Ok(None),
        }
    }

    // Write the decoded state of sample `ordinal` (one-based) into `into`,
    // reusing its allocations.
    fn fill(&self, into: &mut FloatHistogram, ordinal: u16) -> Result<()> {
        into.sum = f64::from_bits(self.sum.bits);
        if self.sum.bits == STALE_NAN {
            into.counter_reset_hint = CounterResetHint::Unknown;
            into.schema = 0;
            into.zero_threshold = 0.0;
            into.zero_count = 0.0;
            into.count = 0.0;
            into.positive_spans.clear();
            into.negative_spans.clear();
            into.positive_buckets.clear();
            into.negative_buckets.clear();
            into.custom_values.clear();
            return Ok(());
        }
        let Some(layout) = self.layout.as_ref() else {
            return Err(ErrorKind::InvalidData("missing histogram layout").into());
        };
        into.counter_reset_hint = reset_hint(self.reset_header, ordinal);
        into.zero_threshold = layout.zero_threshold;
        into.zero_count = f64::from_bits(self.zero_count.bits);
        into.count = f64::from_bits(self.count.bits);
        into.custom_values.clone_from(&layout.custom_values);
        match &layout.projection {
            None => {
                into.schema = layout.schema;
                into.positive_spans.clone_from(&layout.positive_spans);
                into.negative_spans.clone_from(&layout.negative_spans);
                into.positive_buckets
                    .clone_from(&self.positive_buckets.values);
                into.negative_buckets
                    .clone_from(&self.negative_buckets.values);
                if self.project {
                    crate::histogram_projection::float_histogram(into)?;
                }
                Ok(())
            }
            Some(projection) => {
                let (positive, negative) = projection.sides()?;
                into.schema = 8;
                into.positive_spans.clone_from(&positive.spans);
                into.negative_spans.clone_from(&negative.spans);
                positive.apply_floats(&self.positive_buckets.values, &mut into.positive_buckets);
                negative.apply_floats(&self.negative_buckets.values, &mut into.negative_buckets);
                Ok(())
            }
        }
    }

    /// End iteration, as a decode error does.
    pub(crate) fn exhaust(&mut self) {
        self.remaining = 0;
    }

    /// Advance one sample without building its value, returning its timestamp
    /// and start timestamp. [`Self::write_float_histogram`] then fills a
    /// caller-owned value.
    pub(crate) fn advance(&mut self) -> Option<Result<(i64, Option<i64>)>> {
        if self.remaining == 0 {
            return None;
        }
        match self.decode_state() {
            Ok(start) => {
                self.remaining -= 1;
                self.decoded += 1;
                Some(Ok((self.timestamp, start)))
            }
            Err(error) => {
                self.remaining = 0;
                Some(Err(error))
            }
        }
    }

    /// Fill `into` with the sample returned by the last successful advance.
    pub(crate) fn write_float_histogram(&self, into: &mut FloatHistogram) -> Result<()> {
        self.fill(into, self.decoded)
    }
}

impl Iterator for FloatHistogramSamples<'_> {
    type Item = Result<Sample<FloatHistogram>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let sample = self.decode();
        if sample.is_ok() {
            self.remaining -= 1;
            self.decoded += 1;
        } else {
            self.remaining = 0;
        }
        Some(sample)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(usize::from(self.remaining)))
    }
}

impl FusedIterator for FloatHistogramSamples<'_> {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Span;

    // Generated by the Prometheus float histogram appenders at commit
    // 0e62286556b1cb798d0afdde11f11689b6cfcd7a.
    const CLASSIC: &[u8] = &[
        0, 4, 192, 255, 63, 80, 98, 77, 210, 241, 169, 252, 140, 101, 104, 198, 94, 193, 132, 1,
        16, 0, 0, 0, 0, 0, 3, 253, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 255, 128, 0, 0, 0,
        0, 0, 4, 0, 64, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 15, 15, 166, 208, 108, 62, 255, 248,
        0, 0, 0, 0, 18, 55, 9, 191, 255, 96, 7, 138, 194, 124, 1, 92, 69, 127, 187, 51, 128, 0, 0,
        0, 1, 35, 126, 30, 0,
    ];
    const WITH_ST: &[u8] = &[
        192, 4, 130, 255, 63, 80, 98, 77, 210, 241, 169, 252, 140, 101, 104, 198, 94, 193, 132, 1,
        16, 0, 0, 0, 0, 0, 3, 253, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 255, 128, 0, 0, 0,
        0, 0, 4, 0, 64, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 13, 0, 255, 15, 166, 208, 108, 62,
        255, 248, 0, 0, 0, 0, 18, 55, 9, 191, 255, 96, 7, 138, 194, 124, 1, 92, 69, 127, 187, 51,
        128, 0, 0, 0, 1, 35, 126, 231, 15, 15, 0, 240, 205, 0,
    ];

    #[test]
    fn decodes_float_fields_and_stale_samples() {
        for (data, with_st) in [(CLASSIC, false), (WITH_ST, true)] {
            let samples = FloatHistogramSamples::from_storage(Cow::Borrowed(data), 0, with_st)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert_eq!(samples.len(), 4);
            for (index, (sample, timestamp)) in
                samples.iter().zip([-1000, -500, 10, 1000]).enumerate()
            {
                assert_eq!(sample.timestamp, timestamp);
                assert_eq!(
                    sample.start_timestamp,
                    if with_st {
                        [Some(-2000), Some(-2000), Some(-100), None][index]
                    } else {
                        None
                    }
                );
            }
            for (index, sample) in samples[..2].iter().enumerate() {
                let value = &sample.value;
                assert_eq!(value.counter_reset_hint, CounterResetHint::Gauge);
                assert_eq!(value.schema, 1);
                assert_eq!(value.zero_threshold, 0.001);
                assert_eq!(value.zero_count, 0.25);
                assert_eq!(value.count, 4.25 + index as f64);
                assert_eq!(
                    value.positive_spans,
                    [Span {
                        offset: -2,
                        length: 2
                    }]
                );
                assert_eq!(
                    value.negative_spans,
                    [Span {
                        offset: 2,
                        length: 1
                    }]
                );
                assert_eq!(value.positive_buckets, [1.5 + index as f64, 2.5]);
                assert_eq!(value.negative_buckets[0].to_bits(), (index as u64) << 63);
                assert_eq!(value.sum.to_bits(), [0, 0x7ff8_0000_0000_1234][index]);
            }
            for sample in &samples[2..] {
                let value = &sample.value;
                assert_eq!(value.counter_reset_hint, CounterResetHint::Unknown);
                assert_eq!(value.sum.to_bits(), STALE_NAN);
                assert_eq!(value.count, 0.0);
                assert_eq!(value.zero_count, 0.0);
                assert_eq!(value.schema, 0);
                assert_eq!(value.zero_threshold, 0.0);
                assert!(value.positive_spans.is_empty());
                assert!(value.negative_spans.is_empty());
                assert!(value.positive_buckets.is_empty());
                assert!(value.negative_buckets.is_empty());
                assert!(value.custom_values.is_empty());
            }
        }
    }

    #[test]
    fn all_truncations_fail_and_fuse() {
        for (data, with_st) in [(CLASSIC, false), (WITH_ST, true)] {
            for end in 0..data.len() {
                let result =
                    FloatHistogramSamples::from_storage(Cow::Borrowed(&data[..end]), 0, with_st);
                if end < 3 {
                    assert!(matches!(
                        result.as_ref().map_err(|e| e.kind()),
                        Err(ErrorKind::UnexpectedEof)
                    ));
                    continue;
                }
                let mut samples = result.unwrap();
                loop {
                    match samples.next() {
                        Some(Ok(_)) => {}
                        Some(Err(_)) => break,
                        None => panic!("truncation at {end} did not fail (ST: {with_st})"),
                    }
                }
                assert!(samples.next().is_none());
                assert!(samples.next().is_none());
            }
        }
    }

    #[test]
    fn empty_chunks_ignore_header_flags() {
        for (data, with_st) in [([0, 0, 192], false), ([192, 0, 255], true)] {
            let mut samples =
                FloatHistogramSamples::from_storage(Cow::Borrowed(&data), 0, with_st).unwrap();
            assert_eq!(samples.size_hint(), (0, Some(0)));
            assert!(samples.next().is_none());
            assert!(samples.next().is_none());
        }
    }

    #[test]
    fn owning_partly_decoded_chunk_preserves_bit_position_and_state() {
        let data = WITH_ST.to_vec();
        let mut borrowed = FloatHistogramSamples::with_start_timestamps(&data).unwrap();
        let mut first = borrowed.next().unwrap().unwrap();
        let mut owned = borrowed.into_owned();
        drop(data);
        first.value.positive_buckets[0] = 99.0;
        first.value.positive_spans[0].offset = 99;

        let second = owned.next().unwrap().unwrap();
        assert_eq!(second.timestamp, -500);
        assert_eq!(second.start_timestamp, Some(-2000));
        assert_eq!(second.value.positive_buckets, [2.5, 2.5]);
        assert_eq!(second.value.positive_spans[0].offset, -2);
        assert_eq!(second.value.sum.to_bits(), 0x7ff8_0000_0000_1234);
        assert_eq!(owned.next().unwrap().unwrap().start_timestamp, Some(-100));
        assert_eq!(owned.next().unwrap().unwrap().start_timestamp, None);
        assert!(owned.next().is_none());
    }

    #[test]
    fn soa_buckets_layout_reuse_and_multi_sample_reserved_schema_projection() {
        assert_eq!(
            std::mem::size_of::<f64>() + std::mem::size_of::<(u8, u8)>(),
            10
        );
        // Verify write_float_histogram reuses output allocations across samples.
        let mut samples = FloatHistogramSamples::new(CLASSIC).unwrap();
        let mut reused = FloatHistogram {
            positive_spans: Vec::with_capacity(8),
            negative_spans: Vec::with_capacity(8),
            positive_buckets: Vec::with_capacity(8),
            negative_buckets: Vec::with_capacity(8),
            ..Default::default()
        };
        let pointers = (
            reused.positive_spans.as_ptr(),
            reused.negative_spans.as_ptr(),
            reused.positive_buckets.as_ptr(),
            reused.negative_buckets.as_ptr(),
        );
        assert_eq!(samples.advance().unwrap().unwrap(), (-1000, None));
        samples.write_float_histogram(&mut reused).unwrap();
        assert_eq!(reused.positive_buckets, [1.5, 2.5]);
        assert_eq!(samples.advance().unwrap().unwrap(), (-500, None));
        samples.write_float_histogram(&mut reused).unwrap();
        assert_eq!(reused.positive_buckets, [2.5, 2.5]);
        assert_eq!(
            (
                reused.positive_spans.as_ptr(),
                reused.negative_spans.as_ptr(),
                reused.positive_buckets.as_ptr(),
                reused.negative_buckets.as_ptr(),
            ),
            pointers
        );

        // Multi-sample schema 10 float histogram chunk decoded via precomputed projection.
        let raw_samples = [
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: FloatHistogram {
                    counter_reset_hint: CounterResetHint::Gauge,
                    schema: 10,
                    zero_threshold: 0.001,
                    zero_count: 1.0,
                    count: 10.0,
                    sum: 20.0,
                    positive_spans: vec![Span {
                        offset: 0,
                        length: 5,
                    }],
                    negative_spans: vec![Span {
                        offset: 1,
                        length: 4,
                    }],
                    positive_buckets: vec![1.0, 2.0, 3.0, 4.0, 5.0],
                    negative_buckets: vec![0.5, 1.5, 2.5, 3.5],
                    custom_values: Vec::new(),
                },
            },
            Sample {
                timestamp: 200,
                start_timestamp: None,
                value: FloatHistogram {
                    counter_reset_hint: CounterResetHint::Gauge,
                    schema: 10,
                    zero_threshold: 0.001,
                    zero_count: 2.0,
                    count: 15.0,
                    sum: 35.0,
                    positive_spans: vec![Span {
                        offset: 0,
                        length: 5,
                    }],
                    negative_spans: vec![Span {
                        offset: 1,
                        length: 4,
                    }],
                    positive_buckets: vec![2.0, 2.0, 6.0, 4.0, 7.0],
                    negative_buckets: vec![1.0, 1.5, 3.0, 3.5],
                    custom_values: Vec::new(),
                },
            },
        ];
        let bytes = crate::histogram_replay::encode_float(&raw_samples, false).unwrap();
        let decoded = FloatHistogramSamples::new(&bytes)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(decoded.len(), 2);
        for (actual, expected) in decoded.into_iter().zip(&raw_samples) {
            let mut expected_value = expected.value.clone();
            crate::histogram_projection::float_histogram(&mut expected_value).unwrap();
            assert_eq!(actual.timestamp, expected.timestamp);
            assert_eq!(actual.value, expected_value);
        }

        // Single-sample reserved-schema chunks skip building a ChunkProjection
        // plan and fall back to in-place reduction.
        let single_bytes = crate::histogram_replay::encode_float(&raw_samples[..1], false).unwrap();
        let mut single = FloatHistogramSamples::new(&single_bytes).unwrap();
        let decoded_single = single.next().unwrap().unwrap();
        assert!(single.layout.as_ref().unwrap().projection.is_none());
        let mut expected_single = raw_samples[0].value.clone();
        crate::histogram_projection::float_histogram(&mut expected_single).unwrap();
        assert_eq!(decoded_single.value, expected_single);
    }
}
