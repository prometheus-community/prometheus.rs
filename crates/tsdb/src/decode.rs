use crate::ErrorKind;
use crate::Result;

pub(crate) struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        // Building the error only on failure keeps its drop off the hot path.
        let Some((value, rest)) = self.bytes.split_at_checked(n) else {
            return Err(ErrorKind::UnexpectedEof.into());
        };
        self.bytes = rest;
        Ok(value)
    }

    #[inline]
    pub(crate) fn byte(&mut self) -> Result<u8> {
        let Some((&byte, rest)) = self.bytes.split_first() else {
            return Err(ErrorKind::UnexpectedEof.into());
        };
        self.bytes = rest;
        Ok(byte)
    }

    pub(crate) fn be_u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub(crate) fn be_u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub(crate) fn uvarint(&mut self) -> Result<u64> {
        let mut value = 0;
        for i in 0..10 {
            let byte = self.byte()?;
            if i == 9 && byte > 1 {
                return Err(ErrorKind::InvalidData("varint overflows u64").into());
            }
            value |= u64::from(byte & 0x7f) << (i * 7);
            if byte < 0x80 {
                return Ok(value);
            }
        }
        Err(ErrorKind::InvalidData("varint overflows u64").into())
    }

    pub(crate) fn varint(&mut self) -> Result<i64> {
        let n = self.uvarint()?;
        Ok((n >> 1) as i64 ^ -((n & 1) as i64))
    }

    pub(crate) fn string(&mut self) -> Result<&'a str> {
        let n = usize::try_from(self.uvarint()?)
            .map_err(|_| ErrorKind::InvalidData("string length exceeds address space"))?;
        std::str::from_utf8(self.take(n)?)
            .map_err(|_| ErrorKind::InvalidData("invalid UTF-8 symbol").into())
    }
}

pub(crate) fn verify_crc(data: &[u8], expected: u32) -> Result<()> {
    if crc32c(data) != expected {
        return Err(ErrorKind::ChecksumMismatch.into());
    }
    Ok(())
}

/// Returns the CRC-32C (Castagnoli) checksum of `data`.
///
/// The `crc32c` crate uses SSE4.2 on `x86_64` and the CRC instructions on
/// `aarch64` when the CPU has them, and falls back to software otherwise.
#[inline]
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_take_does_not_consume_input() {
        let mut cursor = Cursor::new(&[1, 2, 3]);
        assert!(cursor.take(0).unwrap().is_empty());
        assert!(matches!(
            (cursor.take(usize::MAX)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        assert_eq!(cursor.remaining(), 3);
        assert_eq!(cursor.take(3).unwrap(), &[1, 2, 3]);
        assert_eq!(cursor.remaining(), 0);
        assert!(matches!(
            cursor.byte().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        assert!(cursor.take(0).unwrap().is_empty());
    }

    #[test]
    fn big_endian_fields_can_start_at_unaligned_offsets() {
        let mut cursor = Cursor::new(&[0xaa, 1, 2, 3, 4, 0x80, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(cursor.byte().unwrap(), 0xaa);
        assert_eq!(cursor.be_u32().unwrap(), 0x0102_0304);
        assert_eq!(cursor.be_u64().unwrap(), 0x8000_0000_0000_0001);
        assert_eq!(cursor.remaining(), 0);
        let mut short = Cursor::new(&[1, 2, 3]);
        assert!(matches!(
            short.be_u32().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        assert_eq!(short.byte().unwrap(), 1);
    }

    #[test]
    fn unsigned_varint_boundaries_and_consumption() {
        for (encoded, expected) in [
            (&[0][..], 0),
            (&[0x7f][..], 127),
            (&[0x80, 1][..], 128),
            (&[0xff, 0x7f][..], 16_383),
            (&[0x80, 0x80, 1][..], 16_384),
            (
                &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1][..],
                u64::MAX,
            ),
        ] {
            let mut bytes = encoded.to_vec();
            bytes.push(0x42);
            let mut cursor = Cursor::new(&bytes);
            assert_eq!(cursor.uvarint().unwrap(), expected);
            assert_eq!(cursor.byte().unwrap(), 0x42);
            for end in 0..encoded.len() {
                assert!(matches!(
                    (Cursor::new(&encoded[..end]).uvarint())
                        .as_ref()
                        .map_err(|e| e.kind()),
                    Err(ErrorKind::UnexpectedEof)
                ));
            }
        }
    }

    #[test]
    fn signed_varints_preserve_extrema() {
        for (encoded, expected) in [
            (&[0][..], 0),
            (&[1][..], -1),
            (&[2][..], 1),
            (
                &[0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1][..],
                i64::MAX,
            ),
            (
                &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1][..],
                i64::MIN,
            ),
        ] {
            assert_eq!(Cursor::new(encoded).varint().unwrap(), expected);
        }
    }

    #[test]
    fn strings_use_byte_lengths_and_preserve_following_fields() {
        let mut cursor = Cursor::new(&[0, 3, 0xe6, 0x9d, 0xb1, 0x42]);
        assert_eq!(cursor.string().unwrap(), "");
        assert_eq!(cursor.string().unwrap(), "東");
        assert_eq!(cursor.byte().unwrap(), 0x42);
        assert!(matches!(
            (Cursor::new(&[3, 0xe6, 0x9d]).string())
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        for bytes in [
            &[1, 0xff][..],
            &[1, 0xc2],
            &[2, 0xc0, 0x80],
            &[3, 0xed, 0xa0, 0x80],
        ] {
            assert!(matches!(
                (Cursor::new(bytes).string()).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData("invalid UTF-8 symbol"))
            ));
        }
    }

    #[test]
    fn castagnoli_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn castagnoli_matches_bitwise_oracle_across_lengths_and_alignments() {
        fn bitwise(bytes: &[u8]) -> u32 {
            let mut value = !0u32;
            for &byte in bytes {
                value ^= u32::from(byte);
                for _ in 0..8 {
                    value = if value & 1 != 0 {
                        (value >> 1) ^ 0x82f6_3b78
                    } else {
                        value >> 1
                    };
                }
            }
            !value
        }

        let mut state = 0x91ab_23cd_u32;
        let bytes = (0..4113)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect::<Vec<_>>();
        for offset in 0..16 {
            for length in (0..=257).chain([511, 512, 513, 1023, 1024, 1025, 4095, 4096, 4097]) {
                let data = &bytes[offset..offset + length];
                assert_eq!(
                    crc32c(data),
                    bitwise(data),
                    "offset {offset}, length {length}"
                );
            }
        }
        for byte in 0..=u8::MAX {
            assert_eq!(crc32c(&[byte]), bitwise(&[byte]));
        }
    }

    #[test]
    fn varints_check_overflow_and_sign() {
        assert_eq!(Cursor::new(&[1]).varint().unwrap(), -1);
        assert_eq!(Cursor::new(&[2]).varint().unwrap(), 1);
        assert_eq!(
            Cursor::new(&[255, 255, 255, 255, 255, 255, 255, 255, 255, 1])
                .varint()
                .unwrap(),
            i64::MIN
        );
        assert!(Cursor::new(&[255; 10]).uvarint().is_err());
        assert!(Cursor::new(&[128]).uvarint().is_err());
    }
}
