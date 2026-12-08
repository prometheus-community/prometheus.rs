//! Internal bit writer for chunk encoders.

/// A big-endian bit writer, like Go's `chunkenc.bstream`.
#[derive(Clone, Debug, Default)]
pub(crate) struct BitBytes {
    pub(crate) bytes: Vec<u8>,
    // Unwritten low bits in the last byte.
    free: u32,
}

impl BitBytes {
    /// Append the low `width` bits of `value`, most significant first.
    #[inline]
    pub(crate) fn write(&mut self, value: u64, mut width: u32) {
        debug_assert!(width <= 64);
        if width == 0 {
            return;
        }
        let mut bits = value << (64 - width);
        if self.free > 0 {
            *self.bytes.last_mut().expect("partial byte") |= (bits >> (64 - self.free)) as u8;
            let take = width.min(self.free);
            width -= take;
            self.free -= take;
            bits <<= take;
            if width == 0 {
                return;
            }
        }
        let whole = (width / 8) as usize;
        let bytes = bits.to_be_bytes();
        self.bytes.extend_from_slice(&bytes[..whole]);
        if !width.is_multiple_of(8) {
            self.bytes.push(bytes[whole]);
            self.free = 8 - width % 8;
        }
    }

    /// Overwrite one already written byte.
    #[inline]
    pub(crate) fn header(&mut self, index: usize, byte: u8) {
        self.bytes[index] = byte;
    }

    /// Bytes written, the partial last byte included.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Append a Go `binary.PutUvarint` value, as whole bytes at the current bit offset.
    #[inline]
    pub(crate) fn uvarint(&mut self, mut value: u64) {
        while value >= 128 {
            self.write(value | 128, 8);
            value >>= 7;
        }
        self.write(value, 8);
    }

    /// Append a Go `binary.PutVarint` (zigzag) value.
    #[inline]
    pub(crate) fn varint(&mut self, value: i64) {
        self.uvarint(((value as u64) << 1) ^ ((value >> 63) as u64));
    }

    /// Append a Go `putVarbitUint` value: a one-terminated prefix, then the
    /// value in the smallest of the 0, 3, 6, 9, 12, 18, 25, 56 or 64 bit buckets.
    #[inline]
    pub(crate) fn varbit_uint(&mut self, value: u64) {
        if value == 0 {
            self.write(0, 1);
            return;
        }
        for (index, width) in [3, 6, 9, 12, 18, 25, 56].into_iter().enumerate() {
            if value < 1_u64 << width {
                let prefix_width = index as u32 + 2;
                let prefix = (1_u64 << prefix_width) - 2;
                self.write((prefix << width) | value, prefix_width + width);
                return;
            }
        }
        self.write(255, 8);
        self.write(value, 64);
    }

    /// Append a Go `putVarbitInt` value: a one-terminated prefix, then the
    /// value in the smallest of the 0, 3, 6, 9, 12, 18, 25, 56 or 64 bit buckets.
    #[inline]
    pub(crate) fn varbit(&mut self, value: i64) {
        if value == 0 {
            self.write(0, 1);
            return;
        }
        for (index, width) in [3, 6, 9, 12, 18, 25, 56].into_iter().enumerate() {
            if in_bits(value, width) {
                let prefix_width = index as u32 + 2;
                let prefix = (1_u64 << prefix_width) - 2;
                let mask = (1_u64 << width) - 1;
                self.write(
                    (prefix << width) | ((value as u64) & mask),
                    prefix_width + width,
                );
                return;
            }
        }
        self.write(255, 8);
        self.write(value as u64, 64);
    }
}

// Go's `bitRange`: an asymmetric signed range of `bits` bits.
#[inline]
pub(crate) fn in_bits(value: i64, bits: u32) -> bool {
    -((1i64 << (bits - 1)) - 1) <= value && value <= 1i64 << (bits - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bit_bytes_match_a_bitwise_reference_for_mixed_widths() {
        for seed in 0..32u64 {
            let mut sink = BitBytes::default();
            let mut expected = Vec::new();
            let mut state = seed;
            for _ in 0..200 {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let width = ((state >> 33) % 65) as u32;
                let value = state.rotate_left(17);
                sink.write(value, width);
                expected.extend((0..width).rev().map(|bit| (value >> bit) & 1 == 1));
                assert_eq!(sink.len(), expected.len().div_ceil(8), "seed {seed}");
            }
            let mut bytes = vec![0u8; expected.len().div_ceil(8)];
            for (index, bit) in expected.iter().enumerate() {
                bytes[index / 8] |= u8::from(*bit) << (7 - index % 8);
            }
            assert_eq!(sink.bytes, bytes, "seed {seed}");
        }
    }

    #[test]
    fn varbits_round_trip_every_bucket_boundary_at_every_bit_offset() {
        let signed = [
            0i64,
            1,
            -3,
            4,
            -31,
            32,
            -255,
            256,
            -2047,
            2048,
            -131071,
            131072,
            -16777215,
            16777216,
            -36028797018963967,
            36028797018963968,
            i64::MIN,
            i64::MAX,
        ];
        for lead in 0..8u32 {
            let mut sink = BitBytes::default();
            sink.write(0xff, lead);
            for &v in &signed {
                sink.varbit(v);
            }
            let mut bits = crate::bits::Bits::new(&sink.bytes);
            if lead > 0 {
                bits.read(lead as u8).unwrap();
            }
            for &v in &signed {
                assert_eq!(bits.varbit_int().unwrap(), v, "lead {lead} signed {v}");
            }
        }
        let unsigned = [
            0u64,
            1,
            7,
            8,
            63,
            64,
            511,
            512,
            4095,
            4096,
            262143,
            262144,
            33554431,
            33554432,
            (1u64 << 56) - 1,
            1u64 << 56,
            u64::MAX,
        ];
        for lead in 0..8u32 {
            let mut sink = BitBytes::default();
            sink.write(0xff, lead);
            for &v in &unsigned {
                sink.varbit_uint(v);
            }
            let mut bits = crate::bits::Bits::new(&sink.bytes);
            if lead > 0 {
                bits.read(lead as u8).unwrap();
            }
            for &v in &unsigned {
                assert_eq!(bits.varbit_uint().unwrap(), v, "lead {lead} unsigned {v}");
            }
        }
    }

    #[test]
    fn varints_round_trip_at_every_bit_offset() {
        let signed = [0i64, 1, -1, 63, -64, 64, -65, i64::MIN, i64::MAX];
        let unsigned = [0u64, 127, 128, 16383, 16384, u64::MAX];
        for lead in 0..8u32 {
            let mut sink = BitBytes::default();
            sink.write(0xff, lead);
            for &v in &signed {
                sink.varint(v);
            }
            for &v in &unsigned {
                sink.uvarint(v);
            }
            let mut bits = crate::bits::Bits::new(&sink.bytes);
            if lead > 0 {
                bits.read(lead as u8).unwrap();
            }
            for &v in &signed {
                assert_eq!(bits.varint().unwrap(), v, "lead {lead} signed {v}");
            }
            for &v in &unsigned {
                assert_eq!(bits.uvarint().unwrap(), v, "lead {lead} unsigned {v}");
            }
        }
    }
}
