use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::{Result, Sample, bits::Bits, st::StartTimestamp};

const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

/// Decodes Prometheus XOR2 chunk payloads without allocating.
///
/// Input includes the sample count and start timestamp header, excluding the
/// segment's length, encoding tag and checksum. Float bits are preserved,
/// including NaN payloads and signed zero. An error exhausts the iterator.
#[derive(Debug, Clone)]
pub struct Xor2Samples<'a> {
    bits: Bits<'a>,
    st: StartTimestamp,
    remaining: u16,
    decoded: u16,
    timestamp: i64,
    delta: u64,
    baseline: u64,
    leading: u8,
    width: u8,
    // The last decoded sample's value bits and start timestamp.
    value: u64,
    start: Option<i64>,
}

impl<'a> Xor2Samples<'a> {
    /// Creates an iterator, checking the three-byte header.
    ///
    /// Sample bodies are checked lazily. Use the block reader to validate the
    /// segment checksum.
    pub fn new(data: &'a [u8]) -> Result<Self> {
        Self::from_storage(Cow::Borrowed(data), 0)
    }

    pub(crate) fn from_storage(data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let header: [u8; 3] = data
            .get(offset..)
            .and_then(|data| data.get(..3))
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?
            .try_into()
            .unwrap();
        Ok(Self {
            bits: Bits::from_storage(data, offset + 3),
            st: StartTimestamp::new(header[2]),
            remaining: u16::from_be_bytes([header[0], header[1]]),
            decoded: 0,
            timestamp: 0,
            delta: 0,
            baseline: 0,
            leading: 0,
            width: 64,
            value: 0,
            start: None,
        })
    }

    pub(crate) fn into_owned(self) -> Xor2Samples<'static> {
        Xor2Samples {
            bits: self.bits.into_owned(),
            st: self.st,
            remaining: self.remaining,
            decoded: self.decoded,
            timestamp: self.timestamp,
            delta: self.delta,
            baseline: self.baseline,
            leading: self.leading,
            width: self.width,
            value: self.value,
            start: self.start,
        }
    }

    #[inline]
    fn advance_timestamp(&mut self) -> Result<()> {
        // The delta is unsigned, so the sum can only overflow upwards.
        match self.timestamp.checked_add_unsigned(self.delta) {
            Some(timestamp) => {
                self.timestamp = timestamp;
                Ok(())
            }
            None => Err(timestamp_overflow()),
        }
    }

    #[inline]
    fn read_window(&mut self, replace: bool) -> Result<u64> {
        if replace {
            self.leading = self.bits.read(5)? as u8;
            self.width = self.bits.read(6)? as u8;
            if self.width == 0 {
                self.width = 64;
            }
            if self.leading + self.width > 64 {
                return Err(invalid_value_window());
            }
        }
        let trailing = 64 - self.leading - self.width;
        self.baseline ^= self.bits.read(self.width)? << trailing;
        Ok(self.baseline)
    }

    #[inline]
    fn read_value(&mut self) -> Result<u64> {
        if self.bits.read(1)? == 0 {
            return Ok(self.baseline);
        }
        if self.bits.read(1)? == 0 {
            return self.read_window(false);
        }
        if self.bits.read(1)? == 0 {
            self.read_window(true)
        } else {
            Ok(STALE_NAN)
        }
    }

    #[inline]
    fn decode(&mut self) -> Result<Sample<f64>> {
        self.decode_state()?;
        Ok(Sample {
            timestamp: self.timestamp,
            start_timestamp: self.start,
            value: f64::from_bits(self.value),
        })
    }

    /// Advance one sample, keeping it only in this decoder's state.
    #[inline]
    pub(crate) fn step(&mut self) -> Option<Result<()>> {
        if self.remaining == 0 {
            return None;
        }
        let result = self.decode_state();
        if result.is_ok() {
            self.remaining -= 1;
            self.decoded += 1;
        } else {
            self.remaining = 0;
        }
        Some(result)
    }

    #[inline]
    pub(crate) fn current_timestamp(&self) -> i64 {
        self.timestamp
    }

    #[inline]
    pub(crate) fn current_value(&self) -> f64 {
        f64::from_bits(self.value)
    }

    #[inline]
    pub(crate) fn current_start(&self) -> Option<i64> {
        self.start
    }

    #[inline]
    fn decode_state(&mut self) -> Result<()> {
        let previous_t = self.timestamp;
        let value = if self.decoded < 2 {
            self.decode_leading_sample()?
        } else if let Some(window) = self.bits.window() {
            // Away from the end, one 16-byte load holds a whole sample unless
            // its delta of delta takes 64 bits.
            self.decode_window(window)?
        } else {
            self.decode_bitwise()?
        };
        self.start = self
            .st
            .read(&mut self.bits, self.decoded, self.timestamp, previous_t)?;
        self.value = value;
        Ok(())
    }

    /// Decodes the first sample, or the second one with its varint delta.
    #[inline(never)]
    fn decode_leading_sample(&mut self) -> Result<u64> {
        if self.decoded == 0 {
            self.timestamp = self.bits.varint()?;
            let value = self.bits.read(64)?;
            if value != STALE_NAN {
                self.baseline = value;
            }
            return Ok(value);
        }
        self.delta = self.bits.uvarint()?;
        self.advance_timestamp()?;
        self.read_value()
    }

    /// Decodes a later sample bit by bit, for 64-bit deltas of delta and the
    /// input's end.
    #[inline(never)]
    fn decode_bitwise(&mut self) -> Result<u64> {
        let mut control = 0;
        while control < 5 && self.bits.read(1)? != 0 {
            control += 1;
        }
        if (2..=4).contains(&control) {
            let width = match control {
                2 => 13,
                3 => 20,
                _ => 64,
            };
            let bits = self.bits.read(width)?;
            let dod = if width == 64 {
                bits as i64
            } else {
                ((bits << (64 - width)) as i64) >> (64 - width)
            };
            // Timestamp delta differences are represented modulo 2^64.
            self.delta = self.delta.wrapping_add(dod as u64);
        }
        self.advance_timestamp()?;
        match control {
            0 => Ok(self.baseline),
            1 => {
                let replace = self.bits.read(1)? != 0;
                self.read_window(replace)
            }
            5 => Ok(STALE_NAN),
            _ => self.read_value(),
        }
    }

    /// `decode_bitwise` for a sample read from one window of at least 121
    /// bits. Without a 64-bit delta of delta, a sample takes at most 102 bits:
    /// a 4-bit control, a 20-bit delta of delta, a 3-bit value control, an
    /// 11-bit value window and 64 value bits.
    #[inline]
    fn decode_window(&mut self, window: u128) -> Result<u64> {
        let ones = window.leading_ones();
        // Five ones end the control without a terminating zero.
        let (control, mut used) = if ones >= 5 { (5, 5) } else { (ones, ones + 1) };
        match control {
            2 | 3 => {
                let width = if control == 2 { 13 } else { 20 };
                let bits = ((window << used) >> (128 - width)) as u64;
                used += width;
                let dod = ((bits << (64 - width)) as i64) >> (64 - width);
                // Timestamp delta differences are represented modulo 2^64.
                self.delta = self.delta.wrapping_add(dod as u64);
            }
            4 => return self.decode_bitwise(),
            _ => {}
        }
        self.advance_timestamp()?;
        let value = match control {
            0 => self.baseline,
            5 => STALE_NAN,
            1 => {
                let replace = (window << used) >> 127 != 0;
                used += 1;
                self.window_value(window, &mut used, replace)?
            }
            _ => match (window << used).leading_ones() {
                0 => {
                    used += 1;
                    self.baseline
                }
                1 => {
                    used += 2;
                    self.window_value(window, &mut used, false)?
                }
                2 => {
                    used += 3;
                    self.window_value(window, &mut used, true)?
                }
                _ => {
                    used += 3;
                    STALE_NAN
                }
            },
        };
        self.bits.skip(used);
        Ok(value)
    }

    /// `read_window` for the bits of `window` after the first `used` bits,
    /// advancing `used` past the window fields and value bits it reads.
    #[inline]
    fn window_value(&mut self, window: u128, used: &mut u32, replace: bool) -> Result<u64> {
        if replace {
            let fields = window << *used;
            self.leading = (fields >> 123) as u8;
            self.width = match (fields >> 117) as u8 & 0x3f {
                0 => 64,
                width => width,
            };
            *used += 11;
            if self.leading + self.width > 64 {
                self.bits.skip(*used);
                return Err(invalid_value_window());
            }
        }
        let width = u32::from(self.width);
        let trailing = 64 - self.leading - self.width;
        self.baseline ^= (((window << *used) >> (128 - width)) as u64) << trailing;
        *used += width;
        Ok(self.baseline)
    }
}

#[cold]
fn timestamp_overflow() -> crate::Error {
    ErrorKind::InvalidData("XOR2 timestamp overflow").into()
}

#[cold]
fn invalid_value_window() -> crate::Error {
    ErrorKind::InvalidData("invalid XOR2 value window").into()
}

impl Iterator for Xor2Samples<'_> {
    type Item = Result<Sample<f64>>;

    #[inline]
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

impl FusedIterator for Xor2Samples<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    // Generated and checked with Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
    // tools/generate-codec-edge-fixtures.go records the upstream test for each case.
    type ExpectedSample = (i64, Option<i64>, u64);

    fn reference_case(name: &str) -> (Vec<u8>, Vec<ExpectedSample>) {
        let corpus: serde_json::Value =
            serde_json::from_str(include_str!("../../../testdata/tsdb/codec-edges.json")).unwrap();
        let case = corpus
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["encoding"] == "xor2" && case["name"] == name)
            .unwrap();
        let data = case["hex"]
            .as_str()
            .unwrap()
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        let expected = case["samples"]
            .as_array()
            .unwrap()
            .iter()
            .map(|sample| {
                let st = sample["start"].as_i64().unwrap();
                (
                    sample["timestamp"].as_i64().unwrap(),
                    (st != 0).then_some(st),
                    u64::from_str_radix(sample["bits"].as_str().unwrap(), 16).unwrap(),
                )
            })
            .collect();
        (data, expected)
    }

    fn assert_reference_case(name: &str) {
        let (data, expected) = reference_case(name);
        let mut samples = Xor2Samples::new(&data).unwrap();
        let midpoint = expected.len() / 2;
        let mut owned = None;
        for (index, &(timestamp, st, bits)) in expected.iter().enumerate() {
            assert_eq!(samples.size_hint(), (0, Some(expected.len() - index)));
            if index == midpoint {
                owned = Some(samples.clone().into_owned());
            }
            let sample = samples.next().unwrap().unwrap();
            assert_eq!(
                (
                    sample.timestamp,
                    sample.start_timestamp,
                    sample.value.to_bits()
                ),
                (timestamp, st, bits),
                "sample {index} of {name}"
            );
        }
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
        drop(samples);
        drop(data);
        let remainder = owned
            .unwrap()
            .map(|sample| {
                let sample = sample.unwrap();
                (
                    sample.timestamp,
                    sample.start_timestamp,
                    sample.value.to_bits(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(remainder, expected[midpoint..]);
    }

    #[test]
    fn go_large_dod_active_st() {
        assert_reference_case("large_dod_active_st");
    }

    #[test]
    fn go_active_st_width_boundaries() {
        assert_reference_case("active_st_width_boundaries");
    }

    #[test]
    fn go_active_st_13bit_dod() {
        assert_reference_case("active_st_13bit_dod");
    }

    #[test]
    fn go_joint_unchanged_then_changed() {
        assert_reference_case("joint_unchanged_then_changed");
    }

    #[test]
    fn go_constant_st_irregular_timestamps() {
        assert_reference_case("constant_st_irregular_timestamps");
    }

    #[test]
    fn go_active_st_dod_zero_value_change() {
        assert_reference_case("active_st_dod_zero_value_change");
    }

    #[test]
    fn go_active_st_zero_delta() {
        assert_reference_case("active_st_zero_delta");
    }

    #[test]
    fn go_active_st_value_change_widths() {
        assert_reference_case("active_st_value_change_widths");
    }

    #[test]
    fn go_stale_nonzero_dod() {
        assert_reference_case("stale_nonzero_dod");
    }

    #[test]
    fn go_after_127_zero() {
        assert_reference_case("after_127_zero");
    }

    #[test]
    fn go_after_127_constant() {
        assert_reference_case("after_127_constant");
    }

    #[test]
    fn go_after_127_late() {
        assert_reference_case("after_127_late");
    }

    #[test]
    fn go_stale_runs_restore_baseline() {
        assert_reference_case("stale_runs_restore_baseline");
    }

    #[test]
    fn go_duplicate_timestamps() {
        assert_reference_case("duplicate_timestamps");
    }

    #[test]
    fn go_value_windows() {
        assert_reference_case("value_windows");
    }

    #[test]
    fn go_deterministic_mixed_300() {
        assert_reference_case("deterministic_mixed_300");
    }

    // Fixtures use Prometheus chunkenc.NewXOR2Chunk at commit
    // 0e62286556b1cb798d0afdde11f11689b6cfcd7a, verified by its iterator.
    fn assert_samples(data: &[u8], expected: &[(i64, i64, u64)]) {
        let mut samples = Xor2Samples::new(data).unwrap();
        assert_eq!(samples.size_hint(), (0, Some(expected.len())));
        for &(timestamp, st, bits) in expected {
            let sample = samples.next().unwrap().unwrap();
            assert_eq!(sample.timestamp, timestamp);
            assert_eq!(sample.start_timestamp, (st != 0).then_some(st));
            assert_eq!(sample.value.to_bits(), bits);
        }
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
        for end in 0..data.len() {
            if end < 3 {
                assert!(matches!(
                    (Xor2Samples::new(&data[..end]))
                        .as_ref()
                        .map_err(|e| e.kind()),
                    Err(ErrorKind::UnexpectedEof)
                ));
                continue;
            }
            let mut truncated = Xor2Samples::new(&data[..end]).unwrap();
            loop {
                match truncated
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind()))
                {
                    Some(Ok(_)) => {}
                    Some(Err(ErrorKind::UnexpectedEof)) => break,
                    other => panic!("unexpected truncation result at length {end}: {other:?}"),
                }
            }
            assert!(truncated.next().is_none());
            assert!(truncated.next().is_none());
        }
    }

    #[test]
    fn special_values() {
        let data = [
            0, 12, 0, 207, 15, 127, 240, 0, 0, 0, 0, 0, 2, 244, 3, 80, 3, 160, 51, 255, 228, 0, 80,
            125, 0, 16, 0, 0, 0, 0, 36, 111, 216, 0, 62, 128, 7, 255, 128, 0, 0, 0, 1, 35, 91, 248,
            64, 0, 0, 0, 112, 0, 0, 0, 6,
        ];
        let expected = [
            (-1000, 0, 0x7ff0000000000002),
            (-500, 0, 0x0000000000000000),
            (0, 0, 0x8000000000000000),
            (500, 0, 0x7ff0000000000000),
            (1000, 0, 0xfff0000000000000),
            (1500, 0, 0x7ff8000000001234),
            (2000, 0, 0x7ff0000000000002),
            (2500, 0, 0x7ff8000000001234),
            (3001, 0, 0x7ff0000000000002),
            (3502, 0, 0x0000000000000001),
            (4003, 0, 0x0000000000000002),
            (4504, 0, 0x0000000000000001),
        ];
        assert_samples(&data, &expected);
    }

    #[test]
    fn timestamp_boundaries() {
        let data = [
            0, 10, 0, 0, 63, 240, 0, 0, 0, 0, 0, 0, 192, 132, 61, 104, 0, 51, 255, 221, 253, 255,
            238, 1, 0, 7, 64, 0, 3, 159, 255, 253, 239, 255, 255, 255, 255, 255, 127, 255, 247,
            128, 0, 0, 0, 0, 2, 0, 0, 0,
        ];
        let expected = [
            (0, 0, 0x3ff0000000000000),
            (1000000, 0, 0x3ff0000000000000),
            (1995904, 0, 0x3ff0000000000000),
            (2995903, 0, 0x3ff0000000000000),
            (3991805, 0, 0x3ff0000000000000),
            (4991803, 0, 0x3ff0000000000000),
            (5467513, 0, 0x3ff0000000000000),
            (6467510, 0, 0x3ff0000000000000),
            (6943218, 0, 0x3ff0000000000000),
            (7943214, 0, 0x3ff0000000000000),
        ];
        assert_samples(&data, &expected);
    }

    #[test]
    fn full_timestamp_range() {
        let data = [
            0, 2, 0, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 63, 240, 0, 0, 0, 0, 0, 0,
            255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 193, 47, 255, 128,
        ];
        let expected = [
            (-9223372036854775808, 0, 0x3ff0000000000000),
            (9223372036854775807, 0, 0x4000000000000000),
        ];
        assert_samples(&data, &expected);
    }

    #[test]
    fn constant_st() {
        let data = [
            0, 3, 128, 208, 15, 63, 240, 0, 0, 0, 0, 0, 0, 232, 7, 232, 7, 80, 151, 255, 192,
        ];
        let expected = [
            (1000, 500, 0x3ff0000000000000),
            (2000, 500, 0x3ff0000000000000),
            (3000, 500, 0x4000000000000000),
        ];
        assert_samples(&data, &expected);
    }

    #[test]
    fn changing_st() {
        let data = [
            0, 7, 1, 208, 15, 63, 240, 0, 0, 0, 0, 0, 0, 232, 7, 123, 8, 148, 104, 29, 0, 255, 192,
            178, 19, 239, 163, 208,
        ];
        let expected = [
            (1000, 0, 0x3ff0000000000000),
            (2000, 1990, 0x3ff0000000000000),
            (3000, 2986, 0x3ff0000000000000),
            (4000, 3954, 0x3ff0000000000000),
            (5000, 4698, 0x3ff0000000000000),
            (6000, 0, 0x7ff0000000000002),
            (7000, 6900, 0x3ff0000000000000),
        ];
        assert_samples(&data, &expected);
    }

    #[test]
    fn late_st() {
        let data = [
            0, 130, 127, 2, 63, 240, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 1, 228, 237, 98, 158, 176, 0,
        ];
        let expected: Vec<_> = (0..130)
            .map(|i| {
                (
                    i * 10 + 1,
                    if i == 129 { 1290 } else { 0 },
                    1.0f64.to_bits(),
                )
            })
            .collect();
        assert_samples(&data, &expected);
    }

    #[test]
    fn empty_chunk_is_exhausted() {
        let mut samples = Xor2Samples::new(&[0, 0, 0]).unwrap();
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
    }

    #[test]
    fn rejects_overflowing_varints() {
        let mut data = vec![0, 1, 0];
        data.extend([0xff; 10]);
        let mut samples = Xor2Samples::new(&data).unwrap();
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData(_)))
        ));
        assert!(samples.next().is_none());
    }

    #[test]
    fn rejects_timestamp_overflow() {
        let data = [
            0, 2, 0, 254, 255, 255, 255, 255, 255, 255, 255, 255, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0,
        ];
        let mut samples = Xor2Samples::new(&data).unwrap();
        assert_eq!(samples.next().unwrap().unwrap().timestamp, i64::MAX);
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData(_)))
        ));
        assert!(samples.next().is_none());
    }

    #[test]
    fn rejects_invalid_value_window() {
        // Two samples: zero at t=0, then delta=1 and window leading=31, width=64.
        let data = [0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xdf, 0];
        let mut samples = Xor2Samples::new(&data).unwrap();
        assert!(samples.next().unwrap().is_ok());
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData(_)))
        ));
        assert!(samples.next().is_none());
    }

    #[test]
    fn maximum_sample_count_finishes_without_counter_overflow() {
        // First timestamp/value are zero; second delta is one. Every later
        // sample has unchanged delta/value and needs one joint control bit.
        let mut data = vec![0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        data.resize(data.len() + 65534usize.div_ceil(8), 0);
        let mut samples = Xor2Samples::new(&data).unwrap();
        for timestamp in 0..65535 {
            let sample = samples.next().unwrap().unwrap();
            assert_eq!(sample.timestamp, timestamp);
            assert_eq!(sample.value.to_bits(), 0);
            assert_eq!(sample.start_timestamp, None);
        }
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
    }

    #[test]
    fn value_controls_preserve_baseline_and_windows_at_every_padding() {
        // Same wire cases as Go TestXOR2DecodeFunctionsAcrossPadding. Literal
        // payloads cover unchanged, reused, narrow, full-width and stale values.
        let full = format!("11000000000000{:064b}", 0xfedc_ba98_7654_3211u64);
        let cases = [
            ("0", 0, false),
            ("101001", 0x0900_0000_0000_0000, false),
            ("110111110000011", 0x0000_0001_0000_0000, false),
            (full.as_str(), 0xfedc_ba98_7654_3211, false),
            ("111", 0, true),
        ];
        for padding in 0..64 {
            for (payload, difference, stale) in cases {
                let wire = format!("{}{payload}101101", "0".repeat(padding));
                let bytes = wire
                    .as_bytes()
                    .chunks(8)
                    .map(|chunk| {
                        chunk.iter().enumerate().fold(0u8, |byte, (bit, digit)| {
                            byte | ((digit - b'0') << (7 - bit))
                        })
                    })
                    .collect::<Vec<_>>();
                let mut samples = Xor2Samples::new(&[0, 0, 0]).unwrap();
                samples.bits = Bits::new(&bytes);
                samples.bits.read(padding as u8).unwrap();
                samples.baseline = 1234.5f64.to_bits();
                samples.leading = 4;
                samples.width = 4;
                let expected = 1234.5f64.to_bits() ^ difference;
                assert_eq!(
                    samples.read_value().unwrap(),
                    if stale { STALE_NAN } else { expected }
                );
                assert_eq!(samples.baseline, expected);
                assert_eq!(samples.bits.read(6).unwrap(), 0b101101);
                if stale || payload == "0" || payload == "101001" {
                    assert_eq!((samples.leading, samples.width), (4, 4));
                }
            }
        }
    }

    #[test]
    fn overflowing_second_timestamp_varint_is_reported_once() {
        let mut data = vec![0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        data.extend([0xff; 10]);
        let mut samples = Xor2Samples::new(&data).unwrap();
        assert!(samples.next().unwrap().is_ok());
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData(_)))
        ));
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
    }

    /// The overflow check this decoder used before `checked_add_unsigned`.
    fn widened_sum(timestamp: i64, delta: u64) -> Option<i64> {
        i64::try_from(i128::from(timestamp) + i128::from(delta)).ok()
    }

    #[test]
    fn timestamp_advance_matches_widened_sum_at_the_edges() {
        let timestamps = [
            i64::MIN,
            i64::MIN + 1,
            -(1 << 62),
            -1,
            0,
            1,
            1 << 62,
            i64::MAX - 1,
            i64::MAX,
        ];
        let deltas = [
            0,
            1,
            2,
            1 << 62,
            (1 << 63) - 1,
            1 << 63,
            (1 << 63) + 1,
            u64::MAX - 1,
            u64::MAX,
        ];
        for timestamp in timestamps {
            for delta in deltas {
                let mut samples = Xor2Samples::new(&[0, 0, 0]).unwrap();
                samples.timestamp = timestamp;
                samples.delta = delta;
                let result = samples.advance_timestamp();
                match widened_sum(timestamp, delta) {
                    Some(expected) => {
                        assert!(result.is_ok(), "{timestamp} + {delta}: {result:?}");
                        assert_eq!(samples.timestamp, expected, "{timestamp} + {delta}");
                    }
                    None => assert!(
                        matches!(
                            result.as_ref().map_err(|e| e.kind()),
                            Err(ErrorKind::InvalidData("XOR2 timestamp overflow"))
                        ),
                        "{timestamp} + {delta}: {result:?}"
                    ),
                }
            }
        }
        for (timestamp, delta, expected) in [
            (i64::MIN, u64::MAX, Some(i64::MAX)),
            (i64::MIN + 1, u64::MAX, None),
            (-1, 1 << 63, Some(i64::MAX)),
            (0, 1 << 63, None),
            (i64::MAX, 0, Some(i64::MAX)),
            (i64::MAX, 1, None),
        ] {
            assert_eq!(widened_sum(timestamp, delta), expected);
            let mut samples = Xor2Samples::new(&[0, 0, 0]).unwrap();
            samples.timestamp = timestamp;
            samples.delta = delta;
            assert_eq!(
                samples.advance_timestamp().ok().map(|()| samples.timestamp),
                expected
            );
        }
    }

    /// Decodes one sample like `decode_state`, through `decode_window` when
    /// `window` is set and through `decode_bitwise` otherwise.
    fn decode_one(samples: &mut Xor2Samples<'_>, window: Option<u128>) -> Result<u64> {
        let previous_t = samples.timestamp;
        let value = if samples.decoded < 2 {
            samples.decode_leading_sample()?
        } else if let Some(window) = window {
            samples.decode_window(window)?
        } else {
            samples.decode_bitwise()?
        };
        samples.start = samples.st.read(
            &mut samples.bits,
            samples.decoded,
            samples.timestamp,
            previous_t,
        )?;
        samples.value = value;
        Ok(value)
    }

    /// Decodes `data` through `decode_window` wherever a window is available
    /// and through `decode_bitwise` only, comparing the state and the read
    /// position after every sample and the error that ends decoding. Returns
    /// how many window-decoded samples had each control, 0 to 5; control 4
    /// falls back to `decode_bitwise`.
    fn assert_window_matches_bitwise(data: &[u8]) -> [usize; 6] {
        let mut fast = Xor2Samples::new(data).unwrap();
        let mut reference = fast.clone();
        let mut controls = [0; 6];
        while fast.remaining > 0 {
            let window = if fast.decoded >= 2 {
                fast.bits.window()
            } else {
                None
            };
            if let Some(window) = window {
                controls[window.leading_ones().min(5) as usize] += 1;
            }
            let index = fast.decoded;
            let result = decode_one(&mut fast, window);
            let expected = decode_one(&mut reference, None);
            match (result, expected) {
                (Ok(value), Ok(expected)) => {
                    assert_eq!(
                        (
                            fast.timestamp,
                            fast.start,
                            value,
                            fast.delta,
                            fast.baseline,
                            fast.leading,
                            fast.width,
                            fast.bits.remaining_bits(),
                        ),
                        (
                            reference.timestamp,
                            reference.start,
                            expected,
                            reference.delta,
                            reference.baseline,
                            reference.leading,
                            reference.width,
                            reference.bits.remaining_bits(),
                        ),
                        "sample {index} of {data:02x?}"
                    );
                    fast.remaining -= 1;
                    fast.decoded += 1;
                    reference.remaining -= 1;
                    reference.decoded += 1;
                }
                (Err(error), Err(expected)) => {
                    assert_eq!(
                        format!("{:?}", error.kind()),
                        format!("{:?}", expected.kind()),
                        "sample {index} of {data:02x?}"
                    );
                    break;
                }
                (result, expected) => {
                    panic!("sample {index}: window {result:?}, bitwise {expected:?}")
                }
            }
        }
        controls
    }

    #[test]
    fn window_decoding_matches_bitwise_decoding_on_reference_cases() {
        let corpus: serde_json::Value =
            serde_json::from_str(include_str!("../../../testdata/tsdb/codec-edges.json")).unwrap();
        let mut windowed = 0;
        for case in corpus
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["encoding"] == "xor2")
        {
            let (data, _) = reference_case(case["name"].as_str().unwrap());
            // Trailing bytes let the last samples use a window too.
            for fill in [None, Some(0x00), Some(0xa5), Some(0xff)] {
                let mut padded = data.clone();
                if let Some(fill) = fill {
                    padded.extend([fill; 16]);
                }
                windowed += assert_window_matches_bitwise(&padded).iter().sum::<usize>();
            }
        }
        assert!(windowed > 0);
    }

    fn random_bytes(seed: u64, len: usize, ones_in_eight: u64) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                (0..8).fold(0u8, |byte, bit| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    if state % 8 < ones_in_eight {
                        byte | (1 << bit)
                    } else {
                        byte
                    }
                })
            })
            .collect()
    }

    #[test]
    fn window_decoding_matches_bitwise_decoding_on_random_streams() {
        let mut controls = [0; 6];
        for seed in 0..3000u64 {
            // Sparse streams reach many samples; dense ones reach the long
            // controls, value windows, stale markers and invalid windows.
            let mut data = vec![0xff, 0xff, (seed >> 3) as u8];
            data.extend(random_bytes(
                seed.wrapping_mul(0x9e37_79b9_7f4a_7c15),
                32 + (seed % 200) as usize,
                seed % 7 + 1,
            ));
            let counts = assert_window_matches_bitwise(&data);
            for (total, count) in controls.iter_mut().zip(counts) {
                *total += count;
            }
        }
        assert!(controls.iter().all(|&count| count > 0), "{controls:?}");
    }
}
