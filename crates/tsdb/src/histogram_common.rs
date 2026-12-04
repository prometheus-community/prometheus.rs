use crate::ErrorKind;
use crate::histogram_projection::ChunkProjection;
use crate::{CounterResetHint, Result, Span, bits::Bits};

pub(crate) const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

#[derive(Clone, Debug, Default)]
pub(crate) struct Layout {
    pub(crate) schema: i32,
    pub(crate) zero_threshold: f64,
    pub(crate) positive_spans: Vec<Span>,
    pub(crate) negative_spans: Vec<Span>,
    pub(crate) custom_values: Vec<f64>,
    pub(crate) projection: Option<ChunkProjection>,
}

impl Layout {
    pub(crate) fn read(bits: &mut Bits<'_>) -> Result<Self> {
        let zero_threshold = match bits.read(8)? {
            0 => 0.0,
            255 => f64::from_bits(bits.read(64)?),
            exponent => 2.0_f64.powi(exponent as i32 - 244),
        };
        let schema = i32::try_from(bits.varbit_int()?)
            .map_err(|_| ErrorKind::InvalidData("histogram schema overflow"))?;
        if !crate::histogram_projection::known_schema(schema) {
            return Err(ErrorKind::InvalidData("unknown histogram schema").into());
        }
        let positive_spans = read_spans(bits)?;
        let negative_spans = read_spans(bits)?;
        let mut custom_values = Vec::new();
        if schema == -53 {
            let count = bounded_count(bits.varbit_uint()?, bits.remaining_bits())?;
            for _ in 0..count {
                let encoded = bits.varbit_uint()?;
                custom_values
                    .try_reserve(1)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                custom_values.push(if encoded == 0 {
                    f64::from_bits(bits.read(64)?)
                } else {
                    (encoded - 1) as f64 / 1000.0
                });
            }
        }
        Ok(Self {
            schema,
            zero_threshold,
            positive_spans,
            negative_spans,
            custom_values,
            projection: None,
        })
    }

    pub(crate) fn prepare_projection(&mut self) -> Result<()> {
        self.projection =
            ChunkProjection::build(self.schema, &self.positive_spans, &self.negative_spans)?;
        Ok(())
    }

    pub(crate) fn bucket_counts(
        &self,
        bits: &Bits<'_>,
        min_bits_per_bucket: usize,
    ) -> Result<(usize, usize)> {
        let sum = |spans: &[Span]| {
            spans.iter().try_fold(0usize, |n, span| {
                n.checked_add(span.length as usize).ok_or_else(|| {
                    crate::Error::from(ErrorKind::InvalidData("histogram bucket count overflow"))
                })
            })
        };
        let positive = sum(&self.positive_spans)?;
        let negative = sum(&self.negative_spans)?;
        let total = positive
            .checked_add(negative)
            .and_then(|n| n.checked_mul(min_bits_per_bucket))
            .ok_or_else(|| {
                crate::Error::from(ErrorKind::InvalidData("histogram bucket count overflow"))
            })?;
        if total > bits.remaining_bits() {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        Ok((positive, negative))
    }
}

fn bounded_count(value: u64, max: usize) -> Result<usize> {
    let count = usize::try_from(value)
        .map_err(|_| ErrorKind::InvalidData("histogram layout count overflow"))?;
    if count > max {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    Ok(count)
}

fn read_spans(bits: &mut Bits<'_>) -> Result<Vec<Span>> {
    let count = bounded_count(bits.varbit_uint()?, bits.remaining_bits() / 2)?;
    let mut spans = Vec::new();
    for _ in 0..count {
        let length = u32::try_from(bits.varbit_uint()?)
            .map_err(|_| ErrorKind::InvalidData("histogram span length overflow"))?;
        let offset = i32::try_from(bits.varbit_int()?)
            .map_err(|_| ErrorKind::InvalidData("histogram span offset overflow"))?;
        spans
            .try_reserve(1)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        spans.push(Span { offset, length });
    }
    Ok(spans)
}

#[derive(Clone, Debug)]
pub(crate) struct XorValue {
    pub(crate) bits: u64,
    leading: u8,
    width: u8,
}

impl Default for XorValue {
    fn default() -> Self {
        Self {
            bits: 0,
            leading: 0,
            width: 64,
        }
    }
}

impl XorValue {
    #[inline]
    pub(crate) fn first(&mut self, bits: &mut Bits<'_>) -> Result<()> {
        self.bits = bits.read(64)?;
        Ok(())
    }

    #[inline]
    pub(crate) fn next(&mut self, bits: &mut Bits<'_>) -> Result<()> {
        decode_xor_bits(&mut self.bits, &mut self.leading, &mut self.width, bits)
    }
}

#[inline]
pub(crate) fn decode_xor_bits(
    value: &mut u64,
    leading: &mut u8,
    width: &mut u8,
    bits: &mut Bits<'_>,
) -> Result<()> {
    if bits.fill(1) == 0 {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    if (bits.peek() >> 63) == 0 {
        bits.consume(1);
        return Ok(());
    }
    decode_xor_changed(value, leading, width, bits)
}

#[inline]
pub(crate) fn decode_xor_f64(
    value: &mut f64,
    leading: &mut u8,
    width: &mut u8,
    bits: &mut Bits<'_>,
) -> Result<()> {
    if bits.fill(1) == 0 {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    if (bits.peek() >> 63) == 0 {
        bits.consume(1);
        return Ok(());
    }
    let mut raw = value.to_bits();
    decode_xor_changed(&mut raw, leading, width, bits)?;
    *value = f64::from_bits(raw);
    Ok(())
}

#[inline]
fn decode_xor_changed(
    value: &mut u64,
    leading: &mut u8,
    width: &mut u8,
    bits: &mut Bits<'_>,
) -> Result<()> {
    // First bit is already known to be 1. Fill up to 13 bits: 2 control bits
    // plus optional 5-bit leading and 6-bit width.
    let valid = bits.fill(13);
    if valid < 2 {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    let buf = bits.peek();
    let (new_leading, new_width) = if (buf & (1 << 62)) != 0 {
        if valid < 13 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let new_leading = ((buf >> 57) & 0x1f) as u8;
        let raw_width = ((buf >> 51) & 0x3f) as u8;
        let new_width = if raw_width == 0 { 64 } else { raw_width };
        if new_leading + new_width > 64 {
            return Err(ErrorKind::InvalidData("invalid histogram XOR value window").into());
        }
        bits.consume(13);
        (new_leading, new_width)
    } else {
        bits.consume(2);
        (*leading, *width)
    };
    let xor = bits.read(new_width)?;
    *leading = new_leading;
    *width = new_width;
    *value ^= xor << (64 - new_leading - new_width);
    Ok(())
}

pub(crate) fn reset_hint(header: u8, index: u16) -> CounterResetHint {
    if header & 0xc0 == 0xc0 {
        CounterResetHint::Gauge
    } else if index > 1 {
        CounterResetHint::NotReset
    } else {
        // A preceding chunk may be missing or have been backfilled.
        CounterResetHint::Unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packed(input: &str) -> Vec<u8> {
        input
            .as_bytes()
            .chunks(8)
            .map(|chunk| {
                let mut byte = 0;
                for (index, bit) in chunk.iter().enumerate() {
                    if *bit == b'1' {
                        byte |= 1 << (7 - index);
                    }
                }
                byte
            })
            .collect()
    }

    #[test]
    fn rejected_xor_windows_keep_the_previous_one() {
        // A new window of 31 leading bits and 40 significant bits.
        let bytes = packed("1111111101000");
        let mut value = XorValue::default();
        assert!(value.next(&mut Bits::new(&bytes)).is_err());
        assert_eq!((value.leading, value.width), (0, 64));
    }

    #[test]
    fn layout_rejects_unbounded_counts_and_span_field_overflow() {
        let mut count = vec![255];
        count.extend(u64::MAX.to_be_bytes());
        assert!(read_spans(&mut Bits::new(&count)).is_err());

        // One span, with a length that does not fit the public u32 format.
        let length = packed(&format!("1000111111111{:064b}0", 1u64 << 32));
        assert!(matches!(
            (read_spans(&mut Bits::new(&length)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));

        // One empty span, with an offset outside the signed i32 format.
        let offset = packed(&format!("10001011111111{:064b}", 1u64 << 31));
        assert!(matches!(
            (read_spans(&mut Bits::new(&offset)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));

        let layout = Layout {
            positive_spans: vec![Span {
                offset: 0,
                length: u32::MAX,
            }],
            ..Layout::default()
        };
        assert!(layout.bucket_counts(&Bits::new(&[0; 16]), 1).is_err());
        assert!(layout.bucket_counts(&Bits::new(&[0; 16]), 64).is_err());
    }

    #[test]
    fn schemas_retain_reserved_resolution_and_reject_unknown_values() {
        for schema in [-9i64, -4, 8, 9, 52, 53, i64::MAX] {
            // Zero threshold, full-width schema and two empty span lists.
            let mut bytes = vec![0, 255];
            bytes.extend(schema.to_be_bytes());
            bytes.push(0);
            let result = Layout::read(&mut Bits::new(&bytes));
            if (-9..=52).contains(&schema) {
                assert_eq!(result.unwrap().schema, schema as i32);
            } else {
                assert!(matches!(
                    result.as_ref().map_err(|e| e.kind()),
                    Err(ErrorKind::InvalidData(_))
                ));
            }
        }
    }

    #[test]
    fn xor_rejects_windows_wider_than_a_float() {
        let mut value = XorValue {
            bits: 42.5f64.to_bits(),
            leading: 4,
            width: 12,
        };
        let bytes = packed("1111111000000");
        assert!(matches!(
            (value.next(&mut Bits::new(&bytes)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
        assert_eq!(value.bits, 42.5f64.to_bits());
        assert_eq!((value.leading, value.width), (4, 12));
    }

    #[test]
    fn xor_eof_preserves_previous_value_and_window() {
        // Valid new window (leading=2, width=10) followed by only 3 payload bits -> EOF.
        let truncated_payload = packed("1100010001010101");
        let mut value = XorValue {
            bits: 123.25f64.to_bits(),
            leading: 5,
            width: 8,
        };
        assert!(matches!(
            value
                .next(&mut Bits::new(&truncated_payload))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        assert_eq!(value.bits, 123.25f64.to_bits());
        assert_eq!((value.leading, value.width), (5, 8));

        // Same check for the SoA float helper, including a truncated 13-bit header.
        let mut float = 123.25f64;
        let mut leading = 5u8;
        let mut width = 8u8;
        for bytes in [packed("1100010001010101"), vec![0b1100_0000], Vec::new()] {
            assert!(matches!(
                decode_xor_f64(&mut float, &mut leading, &mut width, &mut Bits::new(&bytes))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
            assert_eq!(float.to_bits(), 123.25f64.to_bits());
            assert_eq!((leading, width), (5, 8));
        }
    }

    #[test]
    fn compact_zero_thresholds_cover_the_entire_exponent_range() {
        for code in 0u8..=254 {
            // A zero schema and two empty span lists occupy the next three bits.
            let bytes = [code, 0];
            let mut bits = Bits::new(&bytes);
            let layout = Layout::read(&mut bits).unwrap();
            let expected = if code == 0 { 0 } else { u64::from(code) + 779 };
            assert_eq!(layout.zero_threshold.to_bits(), expected << 52);
            assert_eq!(layout.schema, 0);
            assert!(layout.positive_spans.is_empty());
            assert!(layout.negative_spans.is_empty());
            assert_eq!(bits.remaining_bits(), 5);
        }
    }

    #[test]
    fn explicit_zero_threshold_preserves_exact_float_bits() {
        for value in [
            0,
            1,
            0x8000_0000_0000_0000,
            1025f64.to_bits(),
            2048f64.to_bits(),
            0x7ff8_0000_0000_1234,
        ] {
            let mut bytes = vec![255];
            bytes.extend(value.to_be_bytes());
            bytes.push(0);
            let layout = Layout::read(&mut Bits::new(&bytes)).unwrap();
            assert_eq!(layout.zero_threshold.to_bits(), value);
        }
    }

    #[test]
    fn span_layout_preserves_negative_offsets_and_empty_spans() {
        // Three spans: (length=3, offset=-4), (0, 2), (42, -1).
        let bytes = packed(concat!(
            "10011",
            "10011",
            "110111100",
            "0",
            "10010",
            "110101010",
            "10111"
        ));
        assert_eq!(
            read_spans(&mut Bits::new(&bytes)).unwrap(),
            [
                Span {
                    offset: -4,
                    length: 3
                },
                Span {
                    offset: 2,
                    length: 0
                },
                Span {
                    offset: -1,
                    length: 42
                },
            ]
        );
    }

    #[test]
    fn custom_layout_mixes_raw_bounds_and_compressed_milliseconds() {
        // Schema -53, empty spans, six bounds. The compact maximum is 33554.430;
        // the next millisecond uses a raw IEEE value in Prometheus's writer.
        let mut bytes = vec![0, 255];
        bytes.extend((-53i64).to_be_bytes());
        let payload = format!(
            concat!(
                "00",                               // Empty positive and negative spans.
                "10110",                            // Six custom bounds.
                "0{:064b}",                         // Raw -5.
                "10001",                            // Encoded 1: zero.
                "10010",                            // Encoded 2: 0.001.
                "1110011111011",                    // Encoded 251: 0.250.
                "11111101111111111111111111111111", // Encoded 33554431.
                "0{:064b}",                         // Raw 33554.431.
            ),
            (-5f64).to_bits(),
            33554.431f64.to_bits(),
        );
        bytes.extend(packed(&payload));
        let layout = Layout::read(&mut Bits::new(&bytes)).unwrap();
        assert_eq!(layout.schema, -53);
        assert_eq!(
            layout.custom_values,
            [-5.0, 0.0, 0.001, 0.25, 33554.430, 33554.431]
        );
    }

    #[test]
    fn bucket_counts_use_span_lengths_and_exact_available_bit_budget() {
        let layout = Layout {
            positive_spans: vec![
                Span {
                    offset: -100,
                    length: 2,
                },
                Span {
                    offset: 1000,
                    length: 0,
                },
            ],
            negative_spans: vec![Span {
                offset: -20,
                length: 1,
            }],
            ..Layout::default()
        };
        let mut bits = Bits::new(&[0; 24]);
        assert_eq!(layout.bucket_counts(&bits, 64).unwrap(), (2, 1));
        bits.read(1).unwrap();
        assert!(matches!(
            (layout.bucket_counts(&bits, 64))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        assert_eq!(layout.bucket_counts(&bits, 1).unwrap(), (2, 1));
    }

    #[test]
    fn layout_truncation_is_rejected_before_unbounded_allocation() {
        for bytes in [&[][..], &[255], &[255, 0, 0, 0, 0, 0, 0, 0], &[0]] {
            assert!(matches!(
                (Layout::read(&mut Bits::new(bytes)))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
        let mut custom = vec![0, 255];
        custom.extend((-53i64).to_be_bytes());
        // Empty spans and an impossible full-width custom-bound count.
        custom.extend(packed(&format!("0011111111{:064b}", u64::MAX)));
        assert!(Layout::read(&mut Bits::new(&custom)).is_err());
    }

    #[test]
    fn histogram_value_windows_work_at_every_bit_padding() {
        let full = format!("1100000000000{:064b}", 0xfedc_ba98_7654_3211u64);
        let cases = [
            ("0", 0),
            ("101001", 0x0900_0000_0000_0000),
            ("11111110000011", 0x0000_0001_0000_0000),
            (full.as_str(), 0xfedc_ba98_7654_3211),
        ];
        for padding in 0..64 {
            for (payload, difference) in cases {
                let bytes = packed(&format!("{}{payload}101101", "0".repeat(padding)));
                let mut bits = Bits::new(&bytes);
                bits.read(padding as u8).unwrap();
                let mut value = XorValue {
                    bits: 1234.5f64.to_bits(),
                    leading: 4,
                    width: 4,
                };
                value.next(&mut bits).unwrap();
                assert_eq!(value.bits, 1234.5f64.to_bits() ^ difference);
                assert_eq!(bits.read(6).unwrap(), 0b101101);
            }
        }
    }
}
