use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::{Error, Result, Sample, bits::Bits};

/// Decodes classic Prometheus XOR chunk payloads without allocating.
///
/// The input starts with the two-byte sample count, excluding the segment's
/// length, encoding tag and checksum. Values retain their original IEEE 754
/// bits, including NaN payloads and signed zero. Errors are yielded once, after
/// which the iterator is exhausted.
#[derive(Debug, Clone)]
pub struct XorSamples<'a> {
    bits: Bits<'a>,
    remaining: u16,
    decoded: u16,
    timestamp: i64,
    delta: u64,
    value: u64,
    leading: u8,
    width: u8,
}

impl<'a> XorSamples<'a> {
    /// Creates an iterator over a classic XOR payload, checking its header.
    ///
    /// Sample bodies are checked lazily during iteration. This does not verify
    /// a segment checksum, which is outside the payload.
    pub fn new(data: &'a [u8]) -> Result<Self> {
        Self::from_storage(Cow::Borrowed(data), 0)
    }

    pub(crate) fn from_storage(data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let count: [u8; 2] = data
            .get(offset..)
            .and_then(|data| data.get(..2))
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?
            .try_into()
            .unwrap();
        Ok(Self {
            bits: Bits::from_storage(data, offset + 2),
            remaining: u16::from_be_bytes([count[0], count[1]]),
            decoded: 0,
            timestamp: 0,
            delta: 0,
            value: 0,
            leading: 0,
            width: 64,
        })
    }

    #[inline]
    fn decode(&mut self) -> Result<Sample> {
        self.decode_state()?;
        Ok(Sample {
            timestamp: self.timestamp,
            start_timestamp: None,
            value: f64::from_bits(self.value),
        })
    }

    #[inline]
    fn decode_state(&mut self) -> Result<()> {
        if self.decoded < 2 {
            return self.decode_leading_sample();
        }
        // Away from the end, one 16-byte load holds a whole sample: at most 24
        // delta bits, 13 control bits and a 64-bit value, 101 bits in all.
        if let Some(window) = self.bits.window() {
            return self.decode_window(window);
        }
        // A refilled buffer holds the control bits of a common sample: delta
        // prefixes up to 1110 with their payloads take at most 24 bits.
        let valid = self.bits.fill(32);
        let buffer = self.bits.peek();
        let ones = buffer.leading_ones();
        if valid < 32 || ones >= 4 {
            return self.decode_bitwise();
        }
        let mut used = 1;
        if ones > 0 {
            let width = 11 + 3 * ones;
            let bits = (buffer << (ones + 1)) >> (64 - width);
            used = ones + 1 + width;
            // The midpoint denotes a positive value; this is not sign extension.
            let dod = if bits > 1 << (width - 1) {
                bits.wrapping_sub(1 << width)
            } else {
                bits
            };
            // The wire format represents delta differences modulo 2^64.
            self.delta = self.delta.wrapping_add(dod);
        }
        self.advance_timestamp()?;
        // At least eight buffered bits follow the delta.
        let control = buffer << used;
        if control >> 63 == 0 {
            self.bits.consume(used + 1);
            return Ok(());
        }
        if control >> 62 == 0b10 {
            used += 2;
        } else if used + 13 <= valid {
            self.leading = (control >> 57) as u8 & 0x1f;
            self.width = match (control >> 51) as u8 & 0x3f {
                0 => 64,
                width => width,
            };
            used += 13;
            if self.leading + self.width > 64 {
                self.bits.consume(used);
                return Err(ErrorKind::InvalidData("invalid XOR value window").into());
            }
        } else {
            self.bits.consume(used);
            return self.read_value();
        }
        let trailing = 64 - self.leading - self.width;
        let width = u32::from(self.width);
        if used + width < 64 && used + width <= valid {
            self.value ^= (buffer << used) >> (64 - width) << trailing;
            self.bits.consume(used + width);
        } else {
            self.bits.consume(used);
            self.value ^= self.bits.read(self.width)? << trailing;
        }
        Ok(())
    }

    // `decode_state` for a sample read from one window of at least 121 bits.
    #[inline]
    fn decode_window(&mut self, window: u128) -> Result<()> {
        let ones = window.leading_ones();
        if ones >= 4 {
            return self.decode_bitwise();
        }
        let mut used = 1;
        if ones > 0 {
            let width = 11 + 3 * ones;
            let bits = ((window << (ones + 1)) >> (128 - width)) as u64;
            used = ones + 1 + width;
            // The midpoint denotes a positive value; this is not sign extension.
            let dod = if bits > 1 << (width - 1) {
                bits.wrapping_sub(1 << width)
            } else {
                bits
            };
            // The wire format represents delta differences modulo 2^64.
            self.delta = self.delta.wrapping_add(dod);
        }
        self.advance_timestamp()?;
        let control = window << used;
        if control >> 127 == 0 {
            self.bits.skip(used + 1);
            return Ok(());
        }
        if control >> 126 == 0b10 {
            used += 2;
        } else {
            self.leading = (control >> 121) as u8 & 0x1f;
            self.width = match (control >> 115) as u8 & 0x3f {
                0 => 64,
                width => width,
            };
            used += 13;
            if self.leading + self.width > 64 {
                self.bits.skip(used);
                return Err(ErrorKind::InvalidData("invalid XOR value window").into());
            }
        }
        let width = u32::from(self.width);
        let trailing = 64 - self.leading - self.width;
        self.value ^= (((window << used) >> (128 - width)) as u64) << trailing;
        self.bits.skip(used + width);
        Ok(())
    }

    /// Decodes a later sample bit by bit, for wide deltas and the input's end.
    #[inline(never)]
    fn decode_bitwise(&mut self) -> Result<()> {
        // The wire format represents delta differences modulo 2^64.
        self.delta = self.delta.wrapping_add(self.delta_of_delta()? as u64);
        self.advance_timestamp()?;
        self.read_value()
    }

    /// Decodes the first sample, or the second one with its varint delta.
    #[inline(never)]
    fn decode_leading_sample(&mut self) -> Result<()> {
        if self.decoded == 0 {
            let encoded = self.bits.uvarint()?;
            self.timestamp = ((encoded >> 1) as i64) ^ -((encoded & 1) as i64);
            self.value = self.bits.read(64)?;
            return Ok(());
        }
        self.delta = self.bits.uvarint()?;
        self.advance_timestamp()?;
        self.read_value()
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
    fn read_value(&mut self) -> Result<()> {
        if self.bits.read(1)? != 0 {
            if self.bits.read(1)? != 0 {
                self.read_window()?;
            }
            let trailing = 64 - self.leading - self.width;
            self.value ^= self.bits.read(self.width)? << trailing;
        }
        Ok(())
    }

    fn read_window(&mut self) -> Result<()> {
        self.leading = self.bits.read(5)? as u8;
        self.width = self.bits.read(6)? as u8;
        if self.width == 0 {
            self.width = 64;
        }
        if self.leading + self.width > 64 {
            return Err(ErrorKind::InvalidData("invalid XOR value window").into());
        }
        Ok(())
    }
}

impl Iterator for XorSamples<'_> {
    type Item = Result<Sample>;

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

impl FusedIterator for XorSamples<'_> {}

#[cold]
fn timestamp_overflow() -> Error {
    ErrorKind::InvalidData("XOR timestamp overflow").into()
}

impl XorSamples<'_> {
    /// Detach the remaining decoder state from its borrowed payload.
    /// Already owned payloads are moved without copying.
    pub fn into_owned(self) -> XorSamples<'static> {
        XorSamples {
            bits: self.bits.into_owned(),
            remaining: self.remaining,
            decoded: self.decoded,
            timestamp: self.timestamp,
            delta: self.delta,
            value: self.value,
            leading: self.leading,
            width: self.width,
        }
    }

    fn delta_of_delta(&mut self) -> Result<i64> {
        let mut ones = 0;
        while ones < 4 && self.bits.read(1)? != 0 {
            ones += 1;
        }
        let width = match ones {
            0 => return Ok(0),
            1 => 14,
            2 => 17,
            3 => 20,
            _ => return Ok(self.bits.read(64)? as i64),
        };
        let bits = self.bits.read(width)? as i64;
        // The midpoint denotes a positive value; this is not sign extension.
        Ok(if bits > 1 << (width - 1) {
            bits - (1 << width)
        } else {
            bits
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Generated and checked with Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
    // crates/tsdb/tools/generate-codec-edge-fixtures.go records the upstream test for each case.
    type ExpectedSample = (i64, Option<std::num::NonZeroI64>, u64);

    fn reference_case(name: &str) -> (Vec<u8>, Vec<ExpectedSample>) {
        let corpus: serde_json::Value =
            serde_json::from_str(include_str!("../../../testdata/tsdb/codec-edges.json")).unwrap();
        let case = corpus
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["encoding"] == "xor" && case["name"] == name)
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
                    std::num::NonZeroI64::new(st),
                    u64::from_str_radix(sample["bits"].as_str().unwrap(), 16).unwrap(),
                )
            })
            .collect();
        (data, expected)
    }

    fn assert_reference_case(name: &str) {
        let (data, expected) = reference_case(name);
        let mut samples = XorSamples::new(&data).unwrap();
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

    // Generated by Prometheus chunkenc.NewXORChunk at commit
    // 0e62286556b1cb798d0afdde11f11689b6cfcd7a.
    const SIMPLE: &[u8] = &[
        0, 4, 207, 15, 63, 240, 0, 0, 0, 0, 0, 0, 244, 3, 48, 151, 255, 219, 1, 128,
    ];

    #[test]
    fn negative_timestamps_and_value_windows() {
        let samples = XorSamples::new(SIMPLE)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(samples.len(), 4);
        for (sample, (timestamp, value)) in
            samples
                .iter()
                .zip([(-1000, 1.0), (-500, 1.0), (0, 2.0), (500, 3.0)])
        {
            assert_eq!(sample.timestamp, timestamp);
            assert_eq!(sample.value, value);
        }
    }

    #[test]
    fn asymmetric_delta_boundaries() {
        let data = [
            0, 9, 0, 64, 69, 0, 0, 0, 0, 0, 0, 192, 132, 61, 80, 0, 40, 0, 90, 0, 0, 208, 0, 23,
            64, 0, 3, 160, 0, 5, 224, 0, 0, 0, 0, 1, 232, 72, 0,
        ];
        let expected = [
            0, 1_000_000, 2_008_192, 3_008_193, 4_073_730, 5_073_732, 6_598_022, 7_598_025,
            9_598_028,
        ];
        let samples = XorSamples::new(&data)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(samples.len(), expected.len());
        for (sample, timestamp) in samples.iter().zip(expected) {
            assert_eq!(sample.timestamp, timestamp);
            assert_eq!(sample.value, 42.0);
        }
    }

    #[test]
    fn preserves_special_value_bits() {
        let data = [
            0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 192, 13, 128, 207, 255, 80, 0, 193, 252, 0, 0, 0,
            0, 0, 0, 0, 20, 0, 16, 0, 0, 0, 0, 36, 109, 135, 255, 255, 0, 0, 0, 0, 2, 70, 160,
        ];
        let expected = [
            0,
            0x8000_0000_0000_0000,
            0x7ff0_0000_0000_0000,
            0xfff0_0000_0000_0000,
            0x7ff0_0000_0000_0002,
            0x7ff8_0000_0000_1234,
            1,
        ];
        let samples = XorSamples::new(&data)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(samples.len(), expected.len());
        for (index, (sample, bits)) in samples.iter().zip(expected).enumerate() {
            assert_eq!(sample.timestamp, index as i64);
            assert_eq!(sample.value.to_bits(), bits);
        }
    }

    #[test]
    fn supports_the_full_timestamp_range() {
        let data = [
            0, 2, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 63, 240, 0, 0, 0, 0, 0, 0, 255,
            255, 255, 255, 255, 255, 255, 255, 255, 1, 194, 95, 255,
        ];
        let samples = XorSamples::new(&data)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(samples[0].timestamp, i64::MIN);
        assert_eq!(samples[1].timestamp, i64::MAX);
        assert_eq!(samples[0].value, 1.0);
        assert_eq!(samples[1].value, 2.0);
    }

    #[test]
    fn all_truncations_fail_and_fuse() {
        for end in 0..SIMPLE.len() {
            let result = XorSamples::new(&SIMPLE[..end]);
            if end < 2 {
                assert!(matches!(
                    result.as_ref().map_err(|e| e.kind()),
                    Err(ErrorKind::UnexpectedEof)
                ));
                continue;
            }
            let mut samples = result.unwrap();
            loop {
                match samples
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind()))
                {
                    Some(Ok(_)) => {}
                    Some(Err(ErrorKind::UnexpectedEof)) => break,
                    other => panic!("unexpected result for length {end}: {other:?}"),
                }
            }
            assert!(samples.next().is_none());
            assert!(samples.next().is_none());
        }
    }

    #[test]
    fn rejects_overflowing_varints() {
        let mut data = vec![0, 1];
        data.extend([0xff; 10]);
        let mut samples = XorSamples::new(&data).unwrap();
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
            0, 2, 254, 255, 255, 255, 255, 255, 255, 255, 255, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0,
        ];
        let mut samples = XorSamples::new(&data).unwrap();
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

    fn outcomes(data: &[u8]) -> Vec<String> {
        XorSamples::new(data)
            .unwrap()
            .chain(std::iter::once(Err(ErrorKind::InvalidData(
                "end of outcomes",
            )
            .into())))
            .map(|sample| match sample {
                Ok(sample) => format!("{} {:x}", sample.timestamp, sample.value.to_bits()),
                Err(error) => format!("{error:?}"),
            })
            .collect()
    }

    fn outcomes_bitwise(data: &[u8]) -> Vec<String> {
        let mut samples = XorSamples::new(data).unwrap();
        let mut results = Vec::new();
        while samples.remaining > 0 {
            let step = if samples.decoded < 2 {
                samples.decode_leading_sample()
            } else {
                samples.decode_bitwise()
            };
            match step {
                Ok(()) => {
                    samples.remaining -= 1;
                    samples.decoded += 1;
                    results.push(format!("{} {:x}", samples.timestamp, samples.value));
                }
                Err(error) => {
                    samples.remaining = 0;
                    results.push(format!("{error:?}"));
                }
            }
        }
        results.push(format!(
            "{:?}",
            Error::from(ErrorKind::InvalidData("end of outcomes"))
        ));
        results
    }

    #[test]
    fn buffered_fast_paths_match_bitwise_decoding_near_the_end() {
        let mut inputs: Vec<Vec<u8>> = [
            "stale_runs_restore_baseline",
            "duplicate_timestamps",
            "value_windows",
            "deterministic_mixed_300",
        ]
        .into_iter()
        .map(|name| reference_case(name).0)
        .collect();
        inputs.push(SIMPLE.to_vec());
        // Asymmetric 14/17/20/64-bit dod boundaries.
        inputs.push(vec![
            0, 9, 0, 64, 69, 0, 0, 0, 0, 0, 0, 192, 132, 61, 80, 0, 40, 0, 90, 0, 0, 208, 0, 23,
            64, 0, 3, 160, 0, 5, 224, 0, 0, 0, 0, 1, 232, 72, 0,
        ]);
        // The third sample has dod 0 and the invalid window 31 + 64.
        inputs.push(vec![0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x3f, 0x80]);
        // The third sample keeps the delta of one and overflows i64::MAX.
        let mut overflow = vec![
            0, 3, 0xfc, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1,
        ];
        overflow.extend([0; 8]);
        overflow.extend([1, 0]);
        inputs.push(overflow);
        // The third sample starts at bit offset 5 with a 20-bit dod (24 bits)
        // followed by a `11` value header (13 bits = 37 > 35 valid bits when
        // 5 bytes remain), exercising `decode_state`'s `read_value()` fallback.
        let mut state_fallback = crate::encode::BitBytes::default();
        state_fallback.write(3, 16);
        state_fallback.varint(0);
        state_fallback.write(0, 64);
        state_fallback.uvarint(100);
        // 13 header bits + 8 payload bits = 21 bits -> bit offset 5.
        state_fallback.write(0b11, 2);
        state_fallback.write(0, 5);
        state_fallback.write(8, 6);
        state_fallback.write(0xaa, 8);
        // Sample 2: 20-bit dod (0b1110 + 20 bits = 24 bits) + `11` header (13) + 1 value bit.
        state_fallback.write(0b1110, 4);
        state_fallback.write(100_000, 20);
        state_fallback.write(0b11, 2);
        state_fallback.write(0, 5);
        state_fallback.write(1, 6);
        state_fallback.write(1, 1);
        inputs.push(state_fallback.bytes);

        for data in inputs {
            let expected = outcomes_bitwise(&data);
            assert!(expected.len() > 2);
            assert_eq!(outcomes(&data), expected);
            for pad in 1..=16 {
                for fill in [0x00, 0xa5, 0xff] {
                    let mut padded = data.clone();
                    padded.extend(std::iter::repeat_n(fill, pad));
                    assert_eq!(outcomes(&padded), expected, "pad={pad} fill={fill:#x}");
                }
            }
        }
    }

    #[test]
    fn value_control_10_before_any_11_header_reuses_full_64_bit_window() {
        let v0 = 0x3ff0_0000_0000_0000u64;
        let xor_bits = 0x1234_5678_9abc_def0u64;

        // Sample 2 uses control `10` before any `11` header (sample 1 is unchanged).
        let mut three = crate::encode::BitBytes::default();
        three.write(3, 16);
        three.varint(100);
        three.write(v0, 64);
        three.uvarint(10);
        three.write(0, 1);
        three.write(0, 1);
        three.write(0b10, 2);
        three.write(xor_bits, 64);

        let expected = [(100, v0), (110, v0), (120, v0 ^ xor_bits)];
        for pad in 0..=16 {
            for fill in [0x00, 0xff] {
                let mut data = three.bytes.clone();
                data.extend(std::iter::repeat_n(fill, pad));
                let actual: Vec<_> = XorSamples::new(&data)
                    .unwrap()
                    .map(|sample| {
                        let sample = sample.unwrap();
                        (sample.timestamp, sample.value.to_bits())
                    })
                    .collect();
                assert_eq!(actual, expected, "pad={pad} fill={fill:#x}");
            }
        }

        // Sample 1 itself (decode_leading_sample) uses control `10` before any `11` header.
        let mut two = crate::encode::BitBytes::default();
        two.write(2, 16);
        two.varint(50);
        two.write(v0, 64);
        two.uvarint(5);
        two.write(0b10, 2);
        two.write(xor_bits, 64);
        let actual: Vec<_> = XorSamples::new(&two.bytes)
            .unwrap()
            .map(|sample| {
                let sample = sample.unwrap();
                (sample.timestamp, sample.value.to_bits())
            })
            .collect();
        assert_eq!(actual, [(50, v0), (55, v0 ^ xor_bits)]);
    }

    #[test]
    fn rejects_invalid_value_window() {
        // Two samples: zero at t=0, then delta=1 and window leading=31, width=64.
        let data = [0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xfe, 0];
        let mut samples = XorSamples::new(&data).unwrap();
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
    fn empty_chunk_is_exhausted() {
        let mut samples = XorSamples::new(&[0, 0]).unwrap();
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
    }

    #[test]
    fn maximum_sample_count_finishes_without_counter_overflow() {
        // First timestamp/value are zero; second delta is one. Every later
        // sample uses a zero delta-of-delta and an unchanged value (two bits).
        let mut data = vec![0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        data.resize(data.len() + (1usize + 2 * 65533).div_ceil(8), 0);
        let mut samples = XorSamples::new(&data).unwrap();
        for timestamp in 0..65535 {
            let sample = samples.next().unwrap().unwrap();
            assert_eq!(sample.timestamp, timestamp);
            assert_eq!(sample.value.to_bits(), 0);
        }
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
    }

    #[test]
    fn header_count_limits_decoding_before_invalid_trailing_data() {
        let mut data = SIMPLE.to_vec();
        data[1] = 1;
        data[12..].fill(0xff);
        let mut samples = XorSamples::new(&data).unwrap();
        assert_eq!(samples.next().unwrap().unwrap().timestamp, -1000);
        assert!(samples.next().is_none());
    }

    #[test]
    fn overflowing_second_timestamp_varint_is_reported_once() {
        let mut data = vec![0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        data.extend([0xff; 10]);
        let mut samples = XorSamples::new(&data).unwrap();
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
}
