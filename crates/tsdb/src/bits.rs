use crate::ErrorKind;
use crate::Result;
use std::borrow::Cow;

/// Reads big-endian bit fields through a 64-bit buffer, like Go's
/// bstreamReader.
#[derive(Clone, Debug)]
pub(crate) struct Bits<'a> {
    bytes: Cow<'a, [u8]>,
    /// Unread bits, most significant first; the bits after `valid` are zero.
    buffer: u64,
    valid: u32,
    /// Bit index in `bytes` just past the last buffered bit.
    end: usize,
}

// Bit positions are `usize`, so inputs are capped where they could overflow
// it: only on 32-bit targets, where bits past the first 512 MiB less a byte
// then read as missing instead of wrapping the positions.
const MAX_BYTES: usize = usize::MAX / 8;

impl<'a> Bits<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes: Cow::Borrowed(&bytes[..bytes.len().min(MAX_BYTES)]),
            buffer: 0,
            valid: 0,
            end: 0,
        }
    }

    /// Read `bytes` from byte `position`. A position past the end reads
    /// nothing, for borrowed and owned storage alike.
    pub(crate) fn from_storage(bytes: Cow<'a, [u8]>, position: usize) -> Self {
        match bytes {
            Cow::Borrowed(bytes) => Self::new(bytes.get(position..).unwrap_or_default()),
            Cow::Owned(mut bytes) => {
                bytes.truncate(MAX_BYTES);
                let end = position.min(bytes.len()) * 8;
                Self {
                    bytes: Cow::Owned(bytes),
                    buffer: 0,
                    valid: 0,
                    end,
                }
            }
        }
    }

    pub(crate) fn into_owned(self) -> Bits<'static> {
        match self.bytes {
            Cow::Owned(bytes) => Bits {
                bytes: Cow::Owned(bytes),
                buffer: self.buffer,
                valid: self.valid,
                end: self.end,
            },
            Cow::Borrowed(bytes) => {
                let position = self.end - self.valid as usize;
                let consumed_bytes = (position / 8).min(bytes.len());
                Bits {
                    bytes: Cow::Owned(bytes[consumed_bytes..].to_vec()),
                    buffer: self.buffer,
                    valid: self.valid,
                    end: self.end - consumed_bytes * 8,
                }
            }
        }
    }

    pub(crate) fn remaining_bits(&self) -> usize {
        self.bytes
            .len()
            .saturating_mul(8)
            .saturating_sub(self.end - self.valid as usize)
    }

    /// Reloads the buffer at the current bit position with one unaligned
    /// load, leaving at least 57 valid bits unless the input ends sooner.
    #[inline]
    fn refill(&mut self) {
        let position = self.end - self.valid as usize;
        let byte = position / 8;
        if let Some(word) = self.bytes.get(byte..byte.wrapping_add(8)) {
            let word = u64::from_be_bytes(word.try_into().expect("eight bytes"));
            let offset = (position % 8) as u32;
            self.buffer = word << offset;
            self.valid = 64 - offset;
            self.end = byte * 8 + 64;
        } else {
            self.refill_tail(position);
        }
    }

    #[cold]
    fn refill_tail(&mut self, position: usize) {
        let rest = self.bytes.get(position / 8..).unwrap_or_default();
        let mut word = [0u8; 8];
        word[..rest.len()].copy_from_slice(rest);
        self.end = (position / 8 + rest.len()) * 8;
        self.buffer = u64::from_be_bytes(word) << (position % 8);
        self.valid = self.end.saturating_sub(position) as u32;
    }

    /// Refills unless `width` bits are buffered, then returns the number of
    /// buffered bits, which is less than `width` only near the input's end.
    #[inline]
    pub(crate) fn fill(&mut self, width: u32) -> u32 {
        if self.valid < width {
            self.refill();
        }
        self.valid
    }

    /// Returns the buffered bits, most significant first, without consuming
    /// them; the bits after the buffered ones are zero.
    #[inline]
    pub(crate) fn peek(&self) -> u64 {
        self.buffer
    }

    /// The next bits, most significant first, with at least 121 of them
    /// valid; None near the end of the input.
    #[inline]
    pub(crate) fn window(&self) -> Option<u128> {
        let position = self.end - self.valid as usize;
        let byte = position / 8;
        let bytes = self.bytes.get(byte..byte.wrapping_add(16))?;
        let word = u128::from_be_bytes(bytes.try_into().expect("sixteen bytes"));
        Some(word << (position % 8))
    }

    /// Drops `width` bits of a [`Self::window`]; the buffer refills after.
    #[inline]
    pub(crate) fn skip(&mut self, width: u32) {
        debug_assert!(width as usize <= self.remaining_bits());
        self.end = self.end - self.valid as usize + width as usize;
        self.buffer = 0;
        self.valid = 0;
    }

    /// Drops `width` bits, which must be fewer than 64 and buffered.
    #[inline]
    pub(crate) fn consume(&mut self, width: u32) {
        debug_assert!(width < 64 && width <= self.valid);
        self.buffer <<= width;
        self.valid -= width;
    }

    /// Takes `width` buffered bits, which must be between 1 and `valid`.
    #[inline]
    fn take(&mut self, width: u32) -> u64 {
        debug_assert!((1..=self.valid).contains(&width));
        let value = self.buffer >> (64 - width);
        self.buffer = self.buffer.checked_shl(width).unwrap_or(0);
        self.valid -= width;
        value
    }

    #[inline]
    pub(crate) fn read(&mut self, width: u8) -> Result<u64> {
        let width = u32::from(width);
        // A zero-width read consumes nothing.
        if width == 0 {
            return Ok(0);
        }
        if width < 64 {
            if width > self.valid {
                self.refill();
            }
            if width <= self.valid {
                let value = self.buffer >> (64 - width);
                self.buffer <<= width;
                self.valid -= width;
                return Ok(value);
            }
        }
        self.read_slow(width)
    }

    fn read_slow(&mut self, width: u32) -> Result<u64> {
        if width > 64 {
            return Err(ErrorKind::InvalidData("bit field exceeds 64 bits").into());
        }
        if width == 0 {
            return Ok(0);
        }
        // A field wider than the buffer holds (XOR values of up to 64 bits):
        // one 9-byte load covers any 64 bits at any bit offset.
        let position = self.end - self.valid as usize;
        let byte = position / 8;
        if let Some(bytes) = self.bytes.get(byte..byte.wrapping_add(9)) {
            let mut word = [0u8; 16];
            word[..9].copy_from_slice(bytes);
            let word = u128::from_be_bytes(word) << (position % 8);
            self.buffer = 0;
            self.valid = 0;
            self.end = position + width as usize;
            return Ok((word >> (128 - width)) as u64);
        }
        if self.remaining_bits() < width as usize {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if width > self.valid {
            self.refill();
        }
        // Fewer than 9 bytes remain from `byte`, so refill loads every
        // remaining bit into the 64-bit buffer.
        debug_assert!(width <= self.valid);
        Ok(self.take(width))
    }

    #[inline]
    pub(crate) fn uvarint(&mut self) -> Result<u64> {
        let mut value = 0;
        for index in 0..10 {
            let byte = self.read(8)?;
            if index == 9 && byte > 1 {
                return Err(ErrorKind::InvalidData("bitstream varint overflow").into());
            }
            value |= (byte & 0x7f) << (index * 7);
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(ErrorKind::InvalidData("bitstream varint overflow").into())
    }

    #[cfg(test)]
    pub(crate) fn varint(&mut self) -> Result<i64> {
        let encoded = self.uvarint()?;
        Ok(((encoded >> 1) as i64) ^ -((encoded & 1) as i64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_positions_past_the_end_read_nothing() {
        for position in [2, 3, 100, usize::MAX] {
            let mut borrowed = Bits::from_storage(Cow::Borrowed(&[0xff, 0xff][..]), position);
            assert_eq!(borrowed.remaining_bits(), 0, "{position}");
            assert!(borrowed.read(1).is_err(), "{position}");
            let mut owned = Bits::from_storage(Cow::Owned(vec![0xff, 0xff]), position);
            assert_eq!(owned.remaining_bits(), 0, "{position}");
            assert!(owned.read(1).is_err(), "{position}");
        }
    }

    #[test]
    fn moving_owned_storage_preserves_allocation_and_skips_framing() {
        let bytes = vec![99, 98, 97, 0b1011_0110, 0b0101_1111];
        let pointer = bytes.as_ptr();
        let mut bits = Bits::from_storage(Cow::Owned(bytes), 3);
        assert_eq!(bits.bytes.as_ptr(), pointer);
        assert_eq!(bits.remaining_bits(), 16);
        assert_eq!(bits.read(5).unwrap(), 0b10110);
        let mut owned = bits.into_owned();
        assert_eq!(owned.bytes.as_ptr(), pointer);
        assert_eq!(owned.read(7).unwrap(), 0b1100101);
        assert_eq!(owned.read(4).unwrap(), 0b1111);
        assert!(owned.read(1).is_err());
    }

    #[test]
    fn every_field_width_at_every_bit_alignment() {
        let bytes = [0xd3, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef];
        let word = 0xd3_0123_4567_89ab_cdef_u128;
        for offset in 0..8 {
            for width in 0..=64 {
                let mut bits = Bits::new(&bytes);
                bits.read(offset).unwrap();
                let expected = (word >> (72 - offset - width)) & ((1u128 << width) - 1);
                assert_eq!(bits.read(width).unwrap(), expected as u64);
                assert_eq!(bits.remaining_bits(), usize::from(72 - offset - width));
            }
        }
    }

    #[test]
    fn mixed_width_sequences_match_a_bitwise_reference_across_refills() {
        let bytes: Vec<u8> = (0u32..64)
            .map(|i| (i.wrapping_mul(0x9e) ^ 0x5a) as u8)
            .collect();
        let bit = |index: usize| u64::from(bytes[index / 8] >> (7 - index % 8) & 1);
        for seed in 0..64u32 {
            let mut bits = Bits::new(&bytes);
            let mut position = 0;
            let mut state = seed;
            loop {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12345);
                let width = ((state >> 16) % 65) as u8;
                if position + usize::from(width) > bytes.len() * 8 {
                    assert!(matches!(
                        (bits.read(width)).as_ref().map_err(|e| e.kind()),
                        Err(ErrorKind::UnexpectedEof)
                    ));
                    assert_eq!(bits.remaining_bits(), bytes.len() * 8 - position);
                    break;
                }
                let expected = (position..position + usize::from(width))
                    .fold(0, |value, index| (value << 1) | bit(index));
                assert_eq!(bits.read(width).unwrap(), expected, "seed {seed}");
                position += usize::from(width);
                assert_eq!(bits.remaining_bits(), bytes.len() * 8 - position);
            }
        }
    }

    #[test]
    fn zero_width_and_invalid_width_do_not_consume_input() {
        let mut bits = Bits::new(&[0xa5]);
        assert_eq!(bits.read(0).unwrap(), 0);
        assert!(matches!(
            (bits.read(65)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
        assert_eq!(bits.remaining_bits(), 8);
        assert_eq!(bits.read(8).unwrap(), 0xa5);
        assert_eq!(bits.read(0).unwrap(), 0);
        assert!(matches!(
            (bits.read(1)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
    }

    #[test]
    fn ownership_conversion_preserves_unaligned_position_and_clone_independence() {
        let (mut owned, mut clone) = {
            let bytes = vec![0xa5, 0x6c, 0xf0];
            let mut borrowed = Bits::new(&bytes);
            assert_eq!(borrowed.read(11).unwrap(), 0x52b);
            let owned = borrowed.into_owned();
            let clone = owned.clone();
            (owned, clone)
        };
        assert_eq!(owned.read(5).unwrap(), 12);
        assert_eq!(clone.remaining_bits(), 13);
        assert_eq!(clone.read(13).unwrap(), 0xcf0);
        assert_eq!(owned.read(8).unwrap(), 0xf0);
        assert_eq!(owned.remaining_bits(), 0);
    }

    #[test]
    fn into_owned_drops_consumed_leading_bytes_from_borrowed_slices() {
        let bytes: Vec<u8> = (0u8..64).map(|i| i.wrapping_mul(37) ^ 0x5a).collect();
        for consumed_bits in [0usize, 1, 7, 8, 11, 63, 64, 131, 504, 511, 512] {
            let mut borrowed = Bits::new(&bytes);
            let mut remaining_skip = consumed_bits;
            while remaining_skip > 0 {
                let step = remaining_skip.min(64) as u8;
                borrowed.read(step).unwrap();
                remaining_skip -= usize::from(step);
            }
            let expected_remaining = bytes.len() * 8 - consumed_bits;
            let mut reference = borrowed.clone();
            let mut owned = borrowed.into_owned();
            assert_eq!(
                owned.bytes.len(),
                bytes.len() - consumed_bits / 8,
                "consumed_bits={consumed_bits}"
            );
            assert_eq!(owned.remaining_bits(), expected_remaining);
            assert_eq!(owned.window(), reference.window());
            // Drain with mixed widths (including 64-bit slow reads) and verify parity.
            let mut left = expected_remaining;
            let mut width = 1u8;
            while left > 0 {
                let take = left.min(usize::from(width)) as u8;
                assert_eq!(
                    owned.read(take).unwrap(),
                    reference.read(take).unwrap(),
                    "consumed_bits={consumed_bits} left={left}"
                );
                left -= usize::from(take);
                width = (width % 64) + 1;
            }
            assert_eq!(owned.remaining_bits(), 0);
            assert!(owned.read(1).is_err());
        }
    }

    #[test]
    fn varints_cover_unaligned_values_and_integer_extremes() {
        // One leading bit, then the two-byte unsigned varint ac 02 (300).
        let mut unaligned = Bits::new(&[0xd6, 0x01, 0x00]);
        assert_eq!(unaligned.read(1).unwrap(), 1);
        assert_eq!(unaligned.uvarint().unwrap(), 300);
        assert_eq!(unaligned.remaining_bits(), 7);
        let maximum = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
        assert_eq!(Bits::new(&maximum).uvarint().unwrap(), u64::MAX);
        assert_eq!(Bits::new(&maximum).varint().unwrap(), i64::MIN);
        let maximum_signed = [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
        assert_eq!(Bits::new(&maximum_signed).varint().unwrap(), i64::MAX);
        assert_eq!(Bits::new(&[1]).varint().unwrap(), -1);
    }

    #[test]
    fn varints_reject_truncation_and_tenth_byte_overflow() {
        for bytes in [&[][..], &[0x80], &[0x80; 9]] {
            assert!(matches!(
                (Bits::new(bytes).uvarint()).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
        for final_byte in [2, 0x80, 0xff] {
            let mut bytes = [0xff; 10];
            bytes[9] = final_byte;
            assert!(matches!(
                (Bits::new(&bytes).uvarint()).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData(_))
            ));
        }
    }

    #[test]
    fn unaligned_reads_and_bounds() {
        let mut bits = Bits::new(&[0b10110101, 0b11001100]);
        assert_eq!(bits.read(3).unwrap(), 5);
        assert_eq!(bits.read(7).unwrap(), 0b1010111);
        assert_eq!(bits.remaining_bits(), 6);
        assert!(bits.read(7).is_err());
        assert!(Bits::new(&[0; 9]).read(65).is_err());
    }

    #[test]
    fn read_slow_64_bits_at_exact_eight_byte_tail() {
        let bytes = [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef];
        let mut bits = Bits::new(&bytes);
        assert_eq!(bits.read(64).unwrap(), 0x0123_4567_89ab_cdef);
        assert_eq!(bits.remaining_bits(), 0);
        assert!(matches!(
            bits.read(1).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));

        // Unaligned tail within 8 bytes: 3 bits + 61 bits = 64 bits.
        let mut unaligned = Bits::new(&bytes);
        assert_eq!(unaligned.read(3).unwrap(), 0);
        assert_eq!(unaligned.read(61).unwrap(), 0x0123_4567_89ab_cdef);
        assert_eq!(unaligned.remaining_bits(), 0);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic]
    fn skip_past_remaining_bits_panics() {
        let mut bits = Bits::new(&[0xff]);
        bits.skip(9);
    }
}
