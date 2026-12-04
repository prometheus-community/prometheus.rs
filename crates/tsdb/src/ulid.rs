//! Block identifiers compatible with `github.com/oklog/ulid/v2`.
//!
//! Prometheus names blocks with `ulid.MustNew(ulid.Now(), rand.Reader)`: a
//! 48-bit big-endian Unix millisecond timestamp followed by 80 random bits,
//! printed as 26 Crockford base32 characters.

use std::{
    fmt,
    hash::{BuildHasher, Hasher},
    io::Read,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{Error, ErrorKind};

const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// A 128-bit ULID, ordered like its canonical text form.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct Ulid([u8; 16]);

impl Ulid {
    /// The largest timestamp a ULID can hold, in Unix milliseconds.
    pub(crate) const MAX_TIME: u64 = (1 << 48) - 1;

    /// Build a ULID from its raw big-endian bytes.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Raw big-endian bytes.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) const fn to_bytes(self) -> [u8; 16] {
        self.0
    }

    /// Build a ULID from a millisecond timestamp and 80 bits of entropy.
    ///
    /// Fails when `time_ms` exceeds [`Self::MAX_TIME`], like `ulid.New`.
    pub(crate) fn new(time_ms: u64, entropy: [u8; 10]) -> crate::Result<Self> {
        if time_ms > Self::MAX_TIME {
            return Err(ErrorKind::InvalidData("ULID timestamp exceeds 48 bits").into());
        }
        let mut bytes = [0; 16];
        bytes[..6].copy_from_slice(&time_ms.to_be_bytes()[2..]);
        bytes[6..].copy_from_slice(&entropy);
        Ok(Self(bytes))
    }

    /// Generate a ULID for the current time, as Go's compactor does.
    ///
    /// The timestamp is the system clock in milliseconds (`ulid.Now()`). The
    /// 80 entropy bits come from `/dev/urandom` when it is readable. Otherwise
    /// they come from [`std::hash::RandomState`], whose per-process keys are
    /// seeded by the operating system, mixed with the time and a counter. That
    /// fallback is unpredictable enough for unique names but is not a
    /// cryptographic generator. Go uses `crypto/rand`. Neither guarantees
    /// monotonic ordering within one millisecond.
    pub(crate) fn generate() -> crate::Result<Self> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::from(ErrorKind::InvalidData("system clock before 1970")))?;
        let time_ms = u64::try_from(now.as_millis())
            .map_err(|_| Error::from(ErrorKind::InvalidData("ULID timestamp exceeds 48 bits")))?;
        Self::new(time_ms, entropy(now.as_nanos()))
    }

    /// The embedded Unix millisecond timestamp.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) fn time_ms(self) -> u64 {
        let mut time = [0; 8];
        time[2..].copy_from_slice(&self.0[..6]);
        u64::from_be_bytes(time)
    }
}

/// Generate a random `u64` using `/dev/urandom` when readable, falling back to
/// [`std::hash::RandomState`] mixed with time and a counter.
pub(crate) fn random_u64() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let bytes = entropy(nanos);
    u64::from_be_bytes(bytes[..8].try_into().expect("8 bytes"))
}

fn entropy(nanos: u128) -> [u8; 10] {
    let mut bytes = [0; 10];
    let urandom = std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut bytes));
    if urandom.is_ok() {
        return bytes;
    }
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let counter = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut words = [0_u64; 2];
    for (index, word) in words.iter_mut().enumerate() {
        let mut hasher = std::hash::RandomState::new().build_hasher();
        hasher.write_u128(nanos);
        hasher.write_u64(counter);
        hasher.write_usize(index);
        *word = hasher.finish();
    }
    bytes[..8].copy_from_slice(&words[0].to_be_bytes());
    bytes[8..].copy_from_slice(&words[1].to_be_bytes()[..2]);
    bytes
}

impl fmt::Display for Ulid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut bits = u128::from_be_bytes(self.0);
        let mut text = [b'0'; 26];
        for byte in text.iter_mut().rev() {
            *byte = ALPHABET[(bits & 31) as usize];
            bits >>= 5;
        }
        f.write_str(std::str::from_utf8(&text).expect("ASCII ULID"))
    }
}

impl FromStr for Ulid {
    type Err = Error;

    /// Parse a 26-character ULID, accepting lowercase like `ulid.ParseStrict`.
    ///
    /// Characters outside the Crockford alphabet (including `I`, `L`, `O` and
    /// `U`) and values above 128 bits are rejected.
    fn from_str(text: &str) -> crate::Result<Self> {
        let invalid = || Error::from(ErrorKind::InvalidData("invalid ULID"));
        let bytes = text.as_bytes();
        if bytes.len() != 26 || bytes[0] > b'7' {
            return Err(invalid());
        }
        let mut value = 0_u128;
        for byte in bytes {
            let upper = byte.to_ascii_uppercase();
            let digit = ALPHABET
                .iter()
                .position(|c| *c == upper)
                .ok_or_else(invalid)?;
            value = (value << 5) | digit as u128;
        }
        Ok(Self(value.to_be_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_round_trips_and_matches_oklog_layout() {
        // ulid.MustNew(1469918176385, zero entropy) is "01ARYZ6S41" + 16 zeros.
        let id = Ulid::new(1_469_918_176_385, [0; 10]).unwrap();
        assert_eq!(id.to_string(), "01ARYZ6S410000000000000000");
        assert_eq!(id.time_ms(), 1_469_918_176_385);
        let max = Ulid::from_bytes([0xff; 16]);
        assert_eq!(max.to_string(), "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");
        assert_eq!("7zzzzzzzzzzzzzzzzzzzzzzzzz".parse::<Ulid>().unwrap(), max);
        for bad in [
            "8ZZZZZZZZZZZZZZZZZZZZZZZZZ",
            "01ARYZ6S41000000000000000U",
            "short",
        ] {
            assert!(bad.parse::<Ulid>().is_err(), "{bad}");
        }
        assert!(Ulid::new(Ulid::MAX_TIME + 1, [0; 10]).is_err());
    }

    #[test]
    fn generated_ulids_are_current_and_distinct() {
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let a = Ulid::generate().unwrap();
        let b = Ulid::generate().unwrap();
        assert_ne!(a, b);
        assert!(a.time_ms() >= before && a.time_ms() <= before + 60_000);
        assert_eq!(a.to_string().parse::<Ulid>().unwrap(), a);
        assert_ne!(entropy(1), entropy(1));
    }
}
