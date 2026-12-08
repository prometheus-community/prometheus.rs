use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::{
    FloatHistogram, Histogram, Result, Sample,
    bits::Bits,
    histogram_common::{Layout, STALE_NAN, XorValue, reset_hint},
    st::StartTimestamp,
};

/// Decodes integer native histogram chunk payloads, including custom buckets.
///
/// The input includes the three-byte chunk header and excludes the segment's
/// length, encoding tag and checksum. Each yielded sample owns its histogram.
/// Errors are yielded once, after which the iterator is exhausted.
#[derive(Clone, Debug)]
pub struct HistogramSamples<'a> {
    bits: Bits<'a>,
    remaining: u16,
    decoded: u16,
    header: u8,
    layout: Layout,
    timestamp: i64,
    timestamp_delta: i64,
    count: u64,
    count_delta: i64,
    zero_count: u64,
    zero_count_delta: i64,
    sum: XorValue,
    positive: Vec<i64>,
    negative: Vec<i64>,
    positive_delta: Vec<i64>,
    negative_delta: Vec<i64>,
    start_timestamp: Option<StartTimestamp>,
    project: bool,
}

impl<'a> HistogramSamples<'a> {
    /// Creates an iterator over a classic integer histogram payload (encoding 2).
    pub fn new(data: &'a [u8]) -> Result<Self> {
        Self::from_storage(Cow::Borrowed(data), 0, false)
    }

    /// Creates an iterator over a histogram payload with start timestamps (encoding 5).
    pub fn with_start_timestamps(data: &'a [u8]) -> Result<Self> {
        Self::from_storage(Cow::Borrowed(data), 0, true)
    }

    /// Decode at the chunk's stored resolution without projecting schemas
    /// `9..=52` down to 8. Used when recoding an active chunk in place.
    pub(crate) fn without_projection(mut self) -> Self {
        self.project = false;
        self
    }

    pub(crate) fn into_owned(self) -> HistogramSamples<'static> {
        HistogramSamples {
            bits: self.bits.into_owned(),
            remaining: self.remaining,
            decoded: self.decoded,
            header: self.header,
            layout: self.layout,
            timestamp: self.timestamp,
            timestamp_delta: self.timestamp_delta,
            count: self.count,
            count_delta: self.count_delta,
            zero_count: self.zero_count,
            zero_count_delta: self.zero_count_delta,
            sum: self.sum,
            positive: self.positive,
            negative: self.negative,
            positive_delta: self.positive_delta,
            negative_delta: self.negative_delta,
            start_timestamp: self.start_timestamp,
            project: self.project,
        }
    }

    pub(crate) fn from_storage(
        data: Cow<'a, [u8]>,
        offset: usize,
        with_start: bool,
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
            remaining: if with_start { count & 0x3fff } else { count },
            decoded: 0,
            header: if with_start { header[0] } else { header[2] },
            layout: Layout::default(),
            timestamp: 0,
            timestamp_delta: 0,
            count: 0,
            count_delta: 0,
            zero_count: 0,
            zero_count_delta: 0,
            sum: XorValue::default(),
            positive: Vec::new(),
            negative: Vec::new(),
            positive_delta: Vec::new(),
            negative_delta: Vec::new(),
            start_timestamp: with_start.then(|| StartTimestamp::new(header[2])),
            project: true,
        })
    }

    /// Consume the remaining integer samples as floating-point histograms.
    /// Conversion uses the original chunk resolution before schema projection.
    pub fn into_float_histograms(
        mut self,
    ) -> impl FusedIterator<Item = Result<Sample<FloatHistogram>>> + 'a {
        std::iter::from_fn(move || self.next_float_histogram()).fuse()
    }

    /// Consume the next sample, converting integer buckets to absolute floats.
    /// Calls can alternate with ordinary iteration; each consumes one sample.
    pub fn next_float_histogram(&mut self) -> Option<Result<Sample<FloatHistogram>>> {
        if self.remaining == 0 {
            return None;
        }
        let sample = self.decode_float();
        if sample.is_ok() {
            self.remaining -= 1;
            self.decoded += 1;
        } else {
            self.remaining = 0;
        }
        Some(sample)
    }

    fn decode_float(&mut self) -> Result<Sample<FloatHistogram>> {
        let start_timestamp = self.decode_state()?;
        let mut value = FloatHistogram::default();
        self.fill_float(&mut value, self.decoded + 1)?;
        Ok(Sample {
            timestamp: self.timestamp,
            start_timestamp,
            value,
        })
    }

    // Write the decoded state of sample `ordinal` (one-based) into `into`,
    // converting buckets to absolute floats and reusing its allocations.
    fn fill_float(&self, into: &mut FloatHistogram, ordinal: u16) -> Result<()> {
        if self.sum.bits == STALE_NAN {
            into.sum = f64::from_bits(STALE_NAN);
            into.counter_reset_hint = crate::CounterResetHint::default();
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
        into.counter_reset_hint = reset_hint(self.header, ordinal);
        into.zero_threshold = self.layout.zero_threshold;
        into.zero_count = self.zero_count as f64;
        into.count = self.count as f64;
        into.sum = f64::from_bits(self.sum.bits);
        into.custom_values.clone_from(&self.layout.custom_values);
        match &self.layout.projection {
            None => {
                into.schema = self.layout.schema;
                into.positive_spans.clone_from(&self.layout.positive_spans);
                into.negative_spans.clone_from(&self.layout.negative_spans);
                crate::histogram_projection::absolute_float_buckets_into(
                    &self.positive,
                    &mut into.positive_buckets,
                );
                crate::histogram_projection::absolute_float_buckets_into(
                    &self.negative,
                    &mut into.negative_buckets,
                );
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
                positive.apply_deltas_as_floats(&self.positive, &mut into.positive_buckets);
                negative.apply_deltas_as_floats(&self.negative, &mut into.negative_buckets);
                Ok(())
            }
        }
    }

    fn decode_state(&mut self) -> Result<Option<i64>> {
        let previous_timestamp = self.timestamp;
        if self.decoded == 0 {
            let mut layout = Layout::read(&mut self.bits)?;
            let (positive, negative) = layout.bucket_counts(&self.bits, 1)?;
            if self.project && self.remaining > 1 {
                layout.prepare_projection()?;
            }
            self.layout = layout;
            self.timestamp = self.bits.varbit_int()?;
            self.count = self.bits.varbit_uint()?;
            self.zero_count = self.bits.varbit_uint()?;
            self.sum.first(&mut self.bits)?;
            // The counts fit the remaining bits, at least one per bucket, so
            // one exact reservation replaces the regrowth of every chunk.
            for (buckets, count) in [
                (&mut self.positive, positive),
                (&mut self.negative, negative),
            ] {
                buckets
                    .try_reserve_exact(count)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
            }
            for _ in 0..positive {
                self.positive.push(self.bits.varbit_int()?);
            }
            for _ in 0..negative {
                self.negative.push(self.bits.varbit_int()?);
            }
            // The counts were decoded above, so these match the input size.
            for (deltas, count) in [
                (&mut self.positive_delta, positive),
                (&mut self.negative_delta, negative),
            ] {
                deltas
                    .try_reserve_exact(count.saturating_sub(deltas.len()))
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                deltas.resize(count, 0);
            }
        } else {
            self.timestamp_delta = self.timestamp_delta.wrapping_add(self.bits.varbit_int()?);
            self.timestamp = self.timestamp.wrapping_add(self.timestamp_delta);
            self.count_delta = self.count_delta.wrapping_add(self.bits.varbit_int()?);
            self.count = self.count.wrapping_add(self.count_delta as u64);
            self.zero_count_delta = self.zero_count_delta.wrapping_add(self.bits.varbit_int()?);
            self.zero_count = self.zero_count.wrapping_add(self.zero_count_delta as u64);
            self.sum.next(&mut self.bits)?;
            if self.sum.bits != STALE_NAN {
                for (buckets, deltas) in [
                    (&mut self.positive, &mut self.positive_delta),
                    (&mut self.negative, &mut self.negative_delta),
                ] {
                    for (bucket, delta) in buckets.iter_mut().zip(deltas) {
                        *delta = delta.wrapping_add(self.bits.varbit_int()?);
                        *bucket = bucket.wrapping_add(*delta);
                    }
                }
            }
        }
        let start_timestamp = match &mut self.start_timestamp {
            Some(start) => start.read(
                &mut self.bits,
                self.decoded,
                self.timestamp,
                previous_timestamp,
            )?,
            None => None,
        };
        Ok(start_timestamp)
    }

    fn decode(&mut self) -> Result<Sample<Histogram>> {
        let start_timestamp = self.decode_state()?;
        let mut value = Histogram::default();
        self.fill(&mut value, self.decoded + 1)?;
        Ok(Sample {
            timestamp: self.timestamp,
            start_timestamp,
            value,
        })
    }

    // Write the decoded state of sample `ordinal` (one-based) into `into`,
    // reusing its allocations.
    fn fill(&self, into: &mut Histogram, ordinal: u16) -> Result<()> {
        if self.sum.bits == STALE_NAN {
            into.sum = f64::from_bits(STALE_NAN);
            into.counter_reset_hint = crate::CounterResetHint::Unknown;
            into.schema = 0;
            into.zero_threshold = 0.0;
            into.zero_count = 0;
            into.count = 0;
            into.positive_spans.clear();
            into.negative_spans.clear();
            into.positive_buckets.clear();
            into.negative_buckets.clear();
            into.custom_values.clear();
            return Ok(());
        }
        into.counter_reset_hint = reset_hint(self.header, ordinal);
        into.zero_threshold = self.layout.zero_threshold;
        into.zero_count = self.zero_count;
        into.count = self.count;
        into.sum = f64::from_bits(self.sum.bits);
        into.custom_values.clone_from(&self.layout.custom_values);
        match &self.layout.projection {
            None => {
                into.schema = self.layout.schema;
                into.positive_spans.clone_from(&self.layout.positive_spans);
                into.negative_spans.clone_from(&self.layout.negative_spans);
                into.positive_buckets.clone_from(&self.positive);
                into.negative_buckets.clone_from(&self.negative);
                if self.project {
                    crate::histogram_projection::histogram(into)?;
                }
                Ok(())
            }
            Some(projection) => {
                let (positive, negative) = projection.sides()?;
                into.schema = 8;
                into.positive_spans.clone_from(&positive.spans);
                into.negative_spans.clone_from(&negative.spans);
                positive.apply_deltas(&self.positive, &mut into.positive_buckets);
                negative.apply_deltas(&self.negative, &mut into.negative_buckets);
                Ok(())
            }
        }
    }

    /// End iteration, as a decode error does.
    pub(crate) fn exhaust(&mut self) {
        self.remaining = 0;
    }

    /// Advance one sample without building its value, returning its timestamp
    /// and start timestamp. [`Self::write_histogram`] and
    /// [`Self::write_float_histogram`] then fill a caller-owned value.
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
    pub(crate) fn write_histogram(&self, into: &mut Histogram) -> Result<()> {
        self.fill(into, self.decoded)
    }

    /// Fill `into` with the last advanced sample as absolute float buckets.
    pub(crate) fn write_float_histogram(&self, into: &mut FloatHistogram) -> Result<()> {
        self.fill_float(into, self.decoded)
    }
}

impl Iterator for HistogramSamples<'_> {
    type Item = Result<Sample<Histogram>>;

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

impl FusedIterator for HistogramSamples<'_> {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CounterResetHint, Span};

    // Produced and read back by Prometheus chunkenc at commit
    // 0e62286556b1cb798d0afdde11f11689b6cfcd7a.
    const EXPONENTIAL: &str = "0005c0f194a568ce317b06328000000000000000094ef4f0fa4e388cffd8de31184bffe1e190360743d9c062f7ffe0000000000020";
    const CUSTOM: &str = "0005c000ee5c664d7fe40000000000011200490fdaa22168c7b06328000000000000000094efe1f49b119ffb1bc4612fff8f0c81b03a3d9c062f7ffe000000000002";
    const EXPONENTIAL_ST: &str = "c00582f194a568ce317b06328000000000000000094ef4e807f0fa4e388cffd8de31184bffe1e2bcf0c81b03a1ed44f67018bdfff800000000000f8640";
    const CUSTOM_ST: &str = "c0058200ee5c664d7fe40000000000011200490fdaa22168c7b06328000000000000000094efd00fe1f49b119ffb1bc4612fff8f15e78640d81d1ed44f67018bdfff800000000000f86400";

    fn unhex(input: &str) -> Vec<u8> {
        input
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn go_histograms_with_both_layouts_and_start_timestamps() {
        for (encoded, custom, start) in [
            (EXPONENTIAL, false, false),
            (CUSTOM, true, false),
            (EXPONENTIAL_ST, false, true),
            (CUSTOM_ST, true, true),
        ] {
            let data = unhex(encoded);
            let iterator = if start {
                HistogramSamples::with_start_timestamps(&data)
            } else {
                HistogramSamples::new(&data)
            };
            let samples = iterator.unwrap().collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(samples.len(), 5);
            for (i, sample) in samples.iter().enumerate() {
                assert_eq!(sample.timestamp, [-1000, -500, 0, 900, 1000][i]);
                assert_eq!(
                    sample.start_timestamp,
                    if start {
                        [Some(-1500), Some(-1500), Some(-1200), None, Some(500)][i]
                    } else {
                        None
                    }
                );
                let h = &sample.value;
                if i == 4 {
                    assert_eq!(h.sum.to_bits(), STALE_NAN);
                    assert_eq!(h.counter_reset_hint, CounterResetHint::Unknown);
                    assert_eq!(h.schema, 0);
                    assert_eq!(h.count, 0);
                    assert!(h.positive_buckets.is_empty());
                    assert!(h.negative_buckets.is_empty());
                    assert!(h.positive_spans.is_empty());
                    assert!(h.custom_values.is_empty());
                    continue;
                }
                assert_eq!(h.counter_reset_hint, CounterResetHint::Gauge);
                assert_eq!(h.count, 20 + i as u64 * 3);
                assert_eq!(h.sum, i as f64 * 1.25);
                assert_eq!(
                    h.positive_buckets,
                    [2 + i as i64, 3 - i as i64, -1 + i as i64]
                );
                if custom {
                    assert_eq!(h.schema, -53);
                    assert_eq!(h.zero_count, 0);
                    assert_eq!(h.zero_threshold, 0.0);
                    assert_eq!(h.custom_values, [-1.125, 0.0, std::f64::consts::PI]);
                    assert_eq!(
                        h.positive_spans,
                        [Span {
                            offset: 0,
                            length: 3
                        }]
                    );
                    assert!(h.negative_spans.is_empty());
                    assert!(h.negative_buckets.is_empty());
                } else {
                    assert_eq!(h.schema, 2);
                    assert_eq!(h.zero_count, i as u64);
                    assert_eq!(h.zero_threshold, 0.125);
                    assert_eq!(
                        h.positive_spans,
                        [
                            Span {
                                offset: -2,
                                length: 2
                            },
                            Span {
                                offset: 3,
                                length: 1
                            }
                        ]
                    );
                    assert_eq!(
                        h.negative_spans,
                        [Span {
                            offset: 0,
                            length: 1
                        }]
                    );
                    assert_eq!(h.negative_buckets, [4 + i as i64]);
                }
            }
        }
    }

    #[test]
    fn full_integer_ranges_and_exact_float_bits() {
        let data = unhex(
            "0002c0ff3fd3333333333333de1ff0000000000000001ffffffffffffffffffffffffffffffffffff00000000000000017bdf07dfff0000000002468",
        );
        let samples = HistogramSamples::new(&data)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(samples[0].timestamp, i64::MIN);
        assert_eq!(samples[1].timestamp, i64::MAX);
        for (i, sample) in samples.iter().enumerate() {
            assert_eq!(sample.value.schema, -4);
            assert_eq!(sample.value.zero_threshold, 0.3);
            assert_eq!(sample.value.count, u64::MAX - i as u64);
            assert_eq!(sample.value.zero_count, u64::MAX - i as u64);
            assert_eq!(
                sample.value.sum.to_bits(),
                [0x8000_0000_0000_0000, 0x7ff8_0000_0000_1234][i]
            );
        }
    }

    #[test]
    fn owned_iterator_retains_unaligned_decode_state() {
        let mut iterator = {
            let data = unhex(EXPONENTIAL_ST);
            let mut borrowed = HistogramSamples::with_start_timestamps(&data).unwrap();
            assert_eq!(borrowed.next().unwrap().unwrap().timestamp, -1000);
            borrowed.into_owned()
        };
        let second = iterator.next().unwrap().unwrap();
        assert_eq!(second.timestamp, -500);
        assert_eq!(second.start_timestamp, Some(-1500));
        assert_eq!(second.value.positive_buckets, [3, 2, 0]);
        let third = iterator.next().unwrap().unwrap();
        assert_eq!(third.timestamp, 0);
        assert_eq!(third.start_timestamp, Some(-1200));
        assert_eq!(third.value.positive_buckets, [4, 1, 1]);
        assert_eq!(iterator.collect::<Result<Vec<_>>>().unwrap().len(), 2);
    }

    #[test]
    fn stale_first_sample_and_start_timestamp_change_after_127_samples() {
        // Go-generated chunks of 130 stale samples force the ST header's
        // seven-bit change position to 127, even while the ST stays constant.
        for (encoded, start) in [
            (
                "00820000111ffc000000000000b14000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
                false,
            ),
            (
                "0082ff00111ffc000000000000b2807140000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003caa218a0f54e80",
                true,
            ),
        ] {
            let data = unhex(encoded);
            let iterator = if start {
                HistogramSamples::with_start_timestamps(&data)
            } else {
                HistogramSamples::new(&data)
            };
            let samples = iterator.unwrap().collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(samples.len(), 130);
            for (index, sample) in samples.iter().enumerate() {
                assert_eq!(sample.timestamp, index as i64 * 10 + 1);
                assert_eq!(
                    sample.start_timestamp,
                    if start {
                        Some(if index == 129 { 1289 } else { -100 })
                    } else {
                        None
                    }
                );
                assert_eq!(sample.value.sum.to_bits(), STALE_NAN);
                assert_eq!(sample.value.count, 0);
                assert!(sample.value.positive_spans.is_empty());
                assert!(sample.value.negative_buckets.is_empty());
            }
        }
    }

    #[test]
    fn all_truncations_fail_and_fuse() {
        for (encoded, start) in [
            (EXPONENTIAL, false),
            (CUSTOM, false),
            (EXPONENTIAL_ST, true),
            (CUSTOM_ST, true),
        ] {
            let data = unhex(encoded);
            for end in 0..data.len() {
                let result = if start {
                    HistogramSamples::with_start_timestamps(&data[..end])
                } else {
                    HistogramSamples::new(&data[..end])
                };
                if end < 3 {
                    assert!(result.is_err());
                    continue;
                }
                let mut iter = result.unwrap();
                let mut errors = 0;
                for sample in iter.by_ref() {
                    if sample.is_err() {
                        errors += 1;
                    }
                }
                assert_eq!(errors, 1, "prefix {end} of {encoded}");
                assert!(iter.next().is_none());
                assert!(iter.next().is_none());
            }
        }
    }

    #[test]
    fn empty_headers_and_counter_reset_hints() {
        for header in [0, 0x40, 0x80, 0xc0] {
            assert!(
                HistogramSamples::new(&[0, 0, header])
                    .unwrap()
                    .next()
                    .is_none()
            );
            assert!(
                HistogramSamples::with_start_timestamps(&[header, 0, 0])
                    .unwrap()
                    .next()
                    .is_none()
            );
            let mut data = unhex(EXPONENTIAL);
            data[2] = header;
            let samples = HistogramSamples::new(&data)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                samples[0].value.counter_reset_hint,
                if header == 0xc0 {
                    CounterResetHint::Gauge
                } else {
                    CounterResetHint::Unknown
                }
            );
            assert_eq!(
                samples[1].value.counter_reset_hint,
                if header == 0xc0 {
                    CounterResetHint::Gauge
                } else {
                    CounterResetHint::NotReset
                }
            );
        }
    }

    #[test]
    fn multi_sample_reserved_schema_projection_matches_in_place_reduce() {
        let raw_samples = [
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: Histogram {
                    counter_reset_hint: CounterResetHint::Gauge,
                    schema: 12,
                    zero_threshold: 0.001,
                    zero_count: 1,
                    count: 20,
                    sum: 12.5,
                    positive_spans: vec![
                        Span {
                            offset: -1,
                            length: 4,
                        },
                        Span {
                            offset: 2,
                            length: 3,
                        },
                    ],
                    negative_spans: vec![Span {
                        offset: 0,
                        length: 5,
                    }],
                    positive_buckets: vec![2, 1, -1, 3, 2, -1, 4],
                    negative_buckets: vec![1, 2, -1, 3, -2],
                    custom_values: Vec::new(),
                },
            },
            Sample {
                timestamp: 200,
                start_timestamp: None,
                value: Histogram {
                    counter_reset_hint: CounterResetHint::Gauge,
                    schema: 12,
                    zero_threshold: 0.001,
                    zero_count: 3,
                    count: 35,
                    sum: 25.0,
                    positive_spans: vec![
                        Span {
                            offset: -1,
                            length: 4,
                        },
                        Span {
                            offset: 2,
                            length: 3,
                        },
                    ],
                    negative_spans: vec![Span {
                        offset: 0,
                        length: 5,
                    }],
                    positive_buckets: vec![4, 0, 2, -1, 3, 1, 2],
                    negative_buckets: vec![3, -1, 2, 1, 0],
                    custom_values: Vec::new(),
                },
            },
        ];
        let bytes = crate::histogram_replay::encode_integer(&raw_samples, false).unwrap();

        let int_decoded = HistogramSamples::new(&bytes)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let float_decoded = HistogramSamples::new(&bytes)
            .unwrap()
            .into_float_histograms()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(int_decoded.len(), 2);
        assert_eq!(float_decoded.len(), 2);
        for ((actual_int, actual_float), expected) in
            int_decoded.into_iter().zip(float_decoded).zip(&raw_samples)
        {
            let mut expected_int = expected.value.clone();
            crate::histogram_projection::histogram(&mut expected_int).unwrap();
            assert_eq!(actual_int.value, expected_int);

            let mut expected_float =
                crate::histogram_projection::float_from_integer(&expected.value);
            crate::histogram_projection::float_histogram(&mut expected_float).unwrap();
            assert_eq!(actual_float.value, expected_float);
        }

        // Single-sample reserved-schema chunks skip building a ChunkProjection
        // plan and fall back to in-place reduction.
        let single_bytes =
            crate::histogram_replay::encode_integer(&raw_samples[..1], false).unwrap();
        let mut single = HistogramSamples::new(&single_bytes).unwrap();
        let decoded_single = single.next().unwrap().unwrap();
        assert!(single.layout.projection.is_none());
        let mut expected_single = raw_samples[0].value.clone();
        crate::histogram_projection::histogram(&mut expected_single).unwrap();
        assert_eq!(decoded_single.value, expected_single);
    }
}
