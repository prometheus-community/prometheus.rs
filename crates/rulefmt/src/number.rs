//! Go's number literals, which YAML scalars and templates both resolve.
//!
//! Only these two questions come up: which integer is it, and is it a float.

/// `strconv.ParseInt(text, 0, 64)`, then `strconv.ParseUint`, which takes no
/// sign. `text` holds no underscores.
pub(crate) fn parse_int(text: &str) -> Option<i128> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (radix, body) = match digits.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, &digits[2..]),
        [b'0', b'o' | b'O', ..] => (8, &digits[2..]),
        [b'0', b'b' | b'B', ..] => (2, &digits[2..]),
        [b'0', _, ..] => (8, &digits[1..]),
        _ => (10, digits),
    };
    // `from_str_radix` takes a sign of its own, which would let `0x+1` in.
    if body.starts_with(['+', '-']) {
        return None;
    }
    let magnitude = i128::from_str_radix(body, radix).ok()?;
    let value = if text.starts_with('-') {
        -magnitude
    } else {
        magnitude
    };
    let unsigned = digits.len() == text.len() && u64::try_from(value).is_ok();
    (unsigned || i64::try_from(value).is_ok()).then_some(value)
}

/// Whether `strconv.ParseFloat(text, 64)` succeeds on a decimal. Overflow is
/// an error there, underflow is not. `text` holds no underscores.
pub(crate) fn is_decimal_float(text: &str) -> bool {
    // Rust spells the decimal syntax as Go does, but also takes `inf`.
    text.bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
        && text.parse().is_ok_and(f64::is_finite)
}

/// Whether `strconv.ParseFloat(text, 64)` succeeds on a hexadecimal float:
/// `0x`, digits with an optional point, and a mandatory `p` exponent.
pub(crate) fn is_hex_float(text: &str) -> bool {
    let text = text.strip_prefix(['+', '-']).unwrap_or(text);
    let Some((mantissa, exponent)) = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))
        .and_then(|rest| rest.split_once(['p', 'P']))
    else {
        return false;
    };
    let mantissa = mantissa.replacen('.', "", 1);
    let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    !mantissa.is_empty()
        && mantissa.bytes().all(|b| b.is_ascii_hexdigit())
        && !exponent.is_empty()
        && exponent.bytes().all(|b| b.is_ascii_digit())
}

/// `strconv.underscoreOK`: every `_` sits between two digits, or between a
/// base prefix and a digit.
pub(crate) fn underscores_ok(text: &str) -> bool {
    let bytes = text.as_bytes();
    let hex = text.contains(['x', 'X']);
    let digit = |b: &u8| b.is_ascii_digit() || hex && b.is_ascii_hexdigit();
    bytes.iter().enumerate().all(|(at, byte)| {
        *byte != b'_'
            || at > 0
                && (digit(&bytes[at - 1]) || b"xXoObB".contains(&bytes[at - 1]))
                && bytes.get(at + 1).is_some_and(digit)
    })
}

#[cfg(test)]
mod tests {
    use super::{is_decimal_float, parse_int};

    #[test]
    fn ints_resolve_the_way_gos_base_zero_parse_does() {
        for (text, want) in [
            ("10", Some(10)),
            ("0", Some(0)),
            ("0x10", Some(16)),
            ("0o17", Some(15)),
            ("017", Some(15)),
            ("0b101", Some(5)),
            ("-12", Some(-12)),
            ("+12", Some(12)),
            ("12a", None),
            ("08", None),
            ("0x", None),
            ("", None),
            // A sign may only lead.
            ("++10", None),
            ("0x+10", None),
            // `ParseInt` covers the negatives, `ParseUint` what is past
            // `i64::MAX`, and that one takes no sign.
            ("-0x8000000000000000", Some(i64::MIN.into())),
            ("-9223372036854775809", None),
            ("18446744073709551615", Some(u64::MAX.into())),
            ("+18446744073709551615", None),
            ("18446744073709551616", None),
        ] {
            assert_eq!(parse_int(text), want, "{text}");
        }
    }

    #[test]
    fn floats_are_decimal_and_finite() {
        for text in ["1.5", ".5", "1.", "-1.5e-3", "10", "1e-9999"] {
            assert!(is_decimal_float(text), "{text}");
        }
        for text in ["1.5.5", ".e3", "1e", "", "inf", "nan", "1e999"] {
            assert!(!is_decimal_float(text), "{text}");
        }
    }
}
