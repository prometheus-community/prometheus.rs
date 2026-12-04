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
