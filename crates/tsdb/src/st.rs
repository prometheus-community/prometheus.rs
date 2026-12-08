use crate::{Result, bits::Bits};
use std::num::NonZeroI64;

#[derive(Clone, Debug)]
pub(crate) struct StartTimestamp {
    first_known: bool,
    change_on: u16,
    value: i64,
    difference: i64,
}

impl StartTimestamp {
    pub(crate) fn new(header: u8) -> Self {
        Self {
            first_known: header & 0x80 != 0,
            change_on: u16::from(header & 0x7f),
            value: 0,
            difference: 0,
        }
    }

    #[inline]
    pub(crate) fn read(
        &mut self,
        bits: &mut Bits<'_>,
        index: u16,
        timestamp: i64,
        previous_timestamp: i64,
    ) -> Result<Option<NonZeroI64>> {
        if index == 0 {
            if self.first_known {
                self.difference = bits.varint()?;
                self.value = timestamp.wrapping_sub(self.difference);
            }
        } else if self.change_on != 0 && index >= self.change_on {
            let difference = bits.varbit_int()?;
            self.difference = if index == self.change_on {
                difference
            } else {
                self.difference.wrapping_add(difference)
            };
            // ST deltas reference the preceding observation timestamp.
            self.value = previous_timestamp.wrapping_sub(self.difference);
        }
        Ok(NonZeroI64::new(self.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::ErrorKind;

    fn nz(v: i64) -> Option<NonZeroI64> {
        NonZeroI64::new(v)
    }

    #[test]
    fn unchanged_unknown_and_known_timestamps_consume_only_initial_data() {
        let mut unknown = StartTimestamp::new(0);
        let mut empty = Bits::new(&[]);
        for index in [0, 1, 127, u16::MAX] {
            assert_eq!(unknown.read(&mut empty, index, 100, 90).unwrap(), None);
        }

        let mut known = StartTimestamp::new(0x80);
        let mut bits = Bits::new(&[0x28]);
        assert_eq!(known.read(&mut bits, 0, 100, 0).unwrap(), nz(80));
        for index in [1, 127, u16::MAX] {
            assert_eq!(known.read(&mut bits, index, 1000, 999).unwrap(), nz(80));
        }
        assert_eq!(bits.remaining_bits(), 0);
    }

    #[test]
    fn first_change_replaces_initial_difference_then_deltas_accumulate() {
        // Initial varint 20, then varbits 3 (10011), -1 (10111), 0 (0), 1 (10001).
        let mut bits = Bits::new(&[0x28, 0x9d, 0xd1]);
        let mut st = StartTimestamp::new(0x82);
        for (index, timestamp, previous, expected, remaining) in [
            (0, 100, 0, 80, 16),
            (1, 110, 100, 80, 16),
            (2, 120, 110, 107, 11),
            (3, 130, 120, 118, 6),
            (4, 140, 130, 128, 5),
            (5, 150, 140, 137, 0),
        ] {
            assert_eq!(
                st.read(&mut bits, index, timestamp, previous).unwrap(),
                nz(expected)
            );
            assert_eq!(bits.remaining_bits(), remaining);
        }
    }

    #[test]
    fn largest_change_index_keeps_unknown_state_until_its_boundary() {
        let mut st = StartTimestamp::new(0x7f);
        let mut bits = Bits::new(&[0x88]);
        for index in 0..127 {
            assert_eq!(st.read(&mut bits, index, 100, 99).unwrap(), None);
            assert_eq!(bits.remaining_bits(), 8);
        }
        assert_eq!(st.read(&mut bits, 127, 100, 99).unwrap(), nz(98));
        assert_eq!(bits.remaining_bits(), 3);
    }

    #[test]
    fn zero_start_timestamp_is_unknown_and_can_become_known() {
        let mut known_zero = StartTimestamp::new(0x80);
        assert_eq!(
            known_zero.read(&mut Bits::new(&[6]), 0, 3, 0).unwrap(),
            None
        );

        let mut st = StartTimestamp::new(1);
        // First difference 3, then delta -1, both relative to preceding timestamps.
        let mut bits = Bits::new(&[0x9d, 0xc0]);
        assert_eq!(st.read(&mut bits, 0, 3, 0).unwrap(), None);
        assert_eq!(st.read(&mut bits, 1, 3, 3).unwrap(), None);
        assert_eq!(st.read(&mut bits, 2, 4, 3).unwrap(), nz(1));
    }

    #[test]
    fn signed_difference_arithmetic_wraps_at_both_integer_boundaries() {
        // Initial -1; replace with i64::MAX; then add 1 to wrap to i64::MIN.
        let mut bits = Bits::new(&[
            0x01, 0xff, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x88,
        ]);
        let mut st = StartTimestamp::new(0x81);
        assert_eq!(st.read(&mut bits, 0, i64::MAX, 0).unwrap(), nz(i64::MIN));
        assert_eq!(st.read(&mut bits, 1, 0, i64::MIN).unwrap(), nz(1));
        assert_eq!(st.read(&mut bits, 2, 1, i64::MAX).unwrap(), nz(-1));
    }

    #[test]
    fn missing_initial_or_changed_difference_is_an_error() {
        assert!(matches!(
            (StartTimestamp::new(0x80).read(&mut Bits::new(&[]), 0, 100, 0))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::UnexpectedEof)
        ));
        for bytes in [&[][..], &[0xff], &[0xff, 0, 0, 0, 0, 0, 0, 0]] {
            let mut st = StartTimestamp::new(1);
            let mut bits = Bits::new(bytes);
            assert_eq!(st.read(&mut bits, 0, 100, 0).unwrap(), None);
            assert!(matches!(
                (st.read(&mut bits, 1, 110, 100))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
    }
}
