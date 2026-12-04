// Copyright 2016 The Oklog Authors.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go-compatible metadata decoding, including repeated object and slice fields.
//! The unchecked ULID decoder is adapted from oklog/ulid v2.1.2.

use crate::ErrorKind;
use std::{borrow::Cow, fmt, marker::PhantomData};

use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
};

use crate::{BlockCompaction, BlockDesc, BlockMeta, BlockStats, Result};

const ZERO_ULID: &str = "00000000000000000000000000";
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const DIGITS: [u8; 256] = {
    let mut table = [255; 256];
    let mut i = 0;
    while i < ALPHABET.len() {
        let b = ALPHABET[i];
        table[b as usize] = i as u8;
        if b.is_ascii_uppercase() {
            table[(b + 32) as usize] = i as u8;
        }
        i += 1;
    }
    table
};

impl Default for BlockMeta {
    fn default() -> Self {
        Self {
            ulid: ZERO_ULID.into(),
            min_time: 0,
            max_time: 0,
            version: 0,
            stats: BlockStats::default(),
            compaction: BlockCompaction::default(),
        }
    }
}
impl Default for BlockDesc {
    fn default() -> Self {
        Self {
            ulid: ZERO_ULID.into(),
            min_time: 0,
            max_time: 0,
        }
    }
}

impl BlockMeta {
    /// Decode metadata with Prometheus's JSON and ULID semantics.
    ///
    /// Missing scalar fields default to zero; null scalars preserve earlier
    /// values, duplicate objects merge and duplicate arrays reuse elements.
    /// Invalid UTF-8 and unpaired escaped surrogates become replacement characters.
    /// Version validation is performed separately when opening a block.
    /// Direct Serde deserialization otherwise uses the supplied parser's Unicode policy.
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        Ok(serde_json::from_slice(&normalize_json(bytes)?)?)
    }
}

fn digit(byte: u8) -> u8 {
    DIGITS[byte as usize]
}

pub(crate) fn is_ulid(value: &str) -> bool {
    value.len() == 26 && value.as_bytes()[0] <= b'7' && value.bytes().all(|b| digit(b) != 255)
}

pub(crate) fn ulid_time(value: &str) -> Option<u64> {
    is_ulid(value).then(|| {
        value
            .bytes()
            .take(10)
            .fold(0, |time, byte| (time << 5) | u64::from(digit(byte)))
    })
}

// UnmarshalText uses the non-strict oklog decoder. Its unchecked bytes can
// spill into neighboring encoded digits, so masking individual digits differs.
fn normalize_ulid(value: &str, output: &mut String) -> std::result::Result<(), &'static str> {
    let v = value.as_bytes();
    if v.len() != 26 {
        return Err("ULID must contain 26 bytes");
    }
    if v[0] > b'7' {
        return Err("ULID overflows 128 bits");
    }
    if v.iter().all(|b| digit(*b) != 255) {
        output.clear();
        output.extend(v.iter().map(|b| b.to_ascii_uppercase() as char));
        return Ok(());
    }
    let d: [u8; 26] = std::array::from_fn(|i| digit(v[i]));
    let bytes = [
        d[0] << 5 | d[1],
        d[2] << 3 | d[3] >> 2,
        d[3] << 6 | d[4] << 1 | d[5] >> 4,
        d[5] << 4 | d[6] >> 1,
        d[6] << 7 | d[7] << 2 | d[8] >> 3,
        d[8] << 5 | d[9],
        d[10] << 3 | d[11] >> 2,
        d[11] << 6 | d[12] << 1 | d[13] >> 4,
        d[13] << 4 | d[14] >> 1,
        d[14] << 7 | d[15] << 2 | d[16] >> 3,
        d[16] << 5 | d[17],
        d[18] << 3 | d[19] >> 2,
        d[19] << 6 | d[20] << 1 | d[21] >> 4,
        d[21] << 4 | d[22] >> 1,
        d[22] << 7 | d[23] << 2 | d[24] >> 3,
        d[24] << 5 | d[25],
    ];
    let mut bits = u128::from_be_bytes(bytes);
    let mut encoded = [b'0'; 26];
    for b in encoded.iter_mut().rev() {
        *b = ALPHABET[(bits & 31) as usize];
        bits >>= 5;
    }
    output.clear();
    output.push_str(std::str::from_utf8(&encoded).expect("ASCII ULID"));
    Ok(())
}

trait Field {
    type Value;
    fn zero() -> Self::Value;
    fn read<'de, D: Deserializer<'de>>(
        value: &mut Self::Value,
        d: D,
    ) -> std::result::Result<(), D::Error>;
}
struct Seed<'a, T: Field>(&'a mut T::Value);
impl<'de, T: Field> DeserializeSeed<'de> for Seed<'_, T> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        T::read(self.0, d)
    }
}
struct Scalar<T>(PhantomData<T>);
impl<T: Default + for<'de> Deserialize<'de>> Field for Scalar<T> {
    type Value = T;
    fn zero() -> T {
        T::default()
    }
    fn read<'de, D: Deserializer<'de>>(value: &mut T, d: D) -> std::result::Result<(), D::Error> {
        if let Some(next) = Option::<T>::deserialize(d)? {
            *value = next;
        }
        Ok(())
    }
}
struct Ulid;
impl Field for Ulid {
    type Value = String;
    fn zero() -> String {
        ZERO_ULID.into()
    }
    fn read<'de, D: Deserializer<'de>>(
        value: &mut String,
        d: D,
    ) -> std::result::Result<(), D::Error> {
        struct Text<'a>(&'a mut String);
        impl<'de> Visitor<'de> for Text<'_> {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a ULID string or null")
            }
            fn visit_none<E: de::Error>(self) -> std::result::Result<(), E> {
                Ok(())
            }
            fn visit_some<D: Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
                d.deserialize_str(self)
            }
            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<(), E> {
                normalize_ulid(v, self.0).map_err(E::custom)
            }
        }
        d.deserialize_option(Text(value))
    }
}
struct List<T>(PhantomData<T>);
struct Slice<T> {
    // Go's repeated-array decoding retains elements past the visible length.
    // Keep that backing data until the whole object is decoded, then truncate.
    values: Vec<T>,
    len: usize,
}
impl<T> Default for Slice<T> {
    fn default() -> Self {
        Self {
            values: Vec::new(),
            len: 0,
        }
    }
}
impl<T> Slice<T> {
    fn finish(mut self) -> Vec<T> {
        self.values.truncate(self.len);
        self.values
    }
}

// arbitrary_precision keeps integer tokens exact, including signed -0. Decimal
// and exponent tokens reach an unsupported visitor type instead of coercing.
struct Integer<T>(PhantomData<T>);

/// The map key serde_json uses for an arbitrary-precision number token.
const NUMBER_TOKEN: &str = "$serde_json::private::Number";
macro_rules! integer {
    ($ty:ty, $signed:expr) => {
        impl Field for Integer<$ty> {
            type Value = $ty;
            fn zero() -> $ty {
                0
            }
            fn read<'de, D: Deserializer<'de>>(
                value: &mut $ty,
                d: D,
            ) -> std::result::Result<(), D::Error> {
                struct Number<'a>(&'a mut $ty);
                impl<'de> Visitor<'de> for Number<'_> {
                    type Value = ();
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str("an integer or null")
                    }
                    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
                        Ok(())
                    }
                    fn visit_u64<E: de::Error>(self, n: u64) -> std::result::Result<(), E> {
                        *self.0 = n.try_into().map_err(|_| E::custom("integer overflow"))?;
                        Ok(())
                    }
                    fn visit_i64<E: de::Error>(self, n: i64) -> std::result::Result<(), E> {
                        if !$signed {
                            return Err(E::custom("negative unsigned integer"));
                        }
                        *self.0 = n.try_into().map_err(|_| E::custom("integer overflow"))?;
                        Ok(())
                    }
                    // serde_json 1.0.154 and later keep `-0` as a number token
                    // instead of `I64(0)`. Go decodes `-0` as 0 into signed
                    // fields and rejects it for unsigned ones, like
                    // `visit_i64(0)`. Other tokens are decimals, exponents or
                    // out-of-range integers, which Go rejects too.
                    fn visit_map<A: MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> std::result::Result<(), A::Error> {
                        let token = map.next_key::<String>()?;
                        if token.as_deref() != Some(NUMBER_TOKEN)
                            || map.next_value::<String>()? != "-0"
                        {
                            return Err(de::Error::invalid_type(de::Unexpected::Map, &self));
                        }
                        self.visit_i64(0)
                    }
                }
                d.deserialize_any(Number(value))
            }
        }
    };
}
integer!(i64, true);
integer!(u64, false);

#[derive(Default)]
struct WireCompaction {
    level: i64,
    sources: Slice<String>,
    deletable: bool,
    parents: Slice<BlockDesc>,
    failed: bool,
    hints: Slice<String>,
}
impl From<WireCompaction> for BlockCompaction {
    fn from(v: WireCompaction) -> Self {
        Self {
            level: v.level,
            sources: v.sources.finish(),
            deletable: v.deletable,
            parents: v.parents.finish(),
            failed: v.failed,
            hints: v.hints.finish(),
        }
    }
}
struct WireMeta {
    ulid: String,
    min_time: i64,
    max_time: i64,
    version: i64,
    stats: BlockStats,
    compaction: WireCompaction,
}
impl Default for WireMeta {
    fn default() -> Self {
        Self {
            ulid: ZERO_ULID.into(),
            min_time: 0,
            max_time: 0,
            version: 0,
            stats: BlockStats::default(),
            compaction: WireCompaction::default(),
        }
    }
}
impl<'de> Deserialize<'de> for BlockMeta {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let v = WireMeta::deserialize(d)?;
        Ok(Self {
            ulid: v.ulid,
            min_time: v.min_time,
            max_time: v.max_time,
            version: v.version,
            stats: v.stats,
            compaction: v.compaction.into(),
        })
    }
}
impl<'de> Deserialize<'de> for BlockCompaction {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Ok(WireCompaction::deserialize(d)?.into())
    }
}
impl<T: Field> Field for List<T> {
    type Value = Slice<T::Value>;
    fn zero() -> Self::Value {
        Slice::default()
    }
    fn read<'de, D: Deserializer<'de>>(
        value: &mut Self::Value,
        d: D,
    ) -> std::result::Result<(), D::Error> {
        struct Values<'a, T: Field>(&'a mut Slice<T::Value>);
        impl<'de, T: Field> Visitor<'de> for Values<'_, T> {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an array or null")
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
                self.0.values.clear();
                self.0.len = 0;
                Ok(())
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
                let mut i = 0;
                loop {
                    if i < self.0.values.len() {
                        if seq
                            .next_element_seed(Seed::<T>(&mut self.0.values[i]))?
                            .is_none()
                        {
                            break;
                        }
                    } else {
                        let mut next = T::zero();
                        if seq.next_element_seed(Seed::<T>(&mut next))?.is_none() {
                            break;
                        }
                        self.0.values.push(next);
                    }
                    i += 1;
                }
                self.0.len = i;
                if i == 0 {
                    self.0.values.clear();
                }
                Ok(())
            }
        }
        d.deserialize_any(Values::<T>(value))
    }
}

struct Key<'a>(Cow<'a, str>);
impl<'de> Deserialize<'de> for Key<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Name;
        impl<'de> Visitor<'de> for Name {
            type Value = Key<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a field name")
            }
            fn visit_borrowed_str<E: de::Error>(
                self,
                v: &'de str,
            ) -> std::result::Result<Self::Value, E> {
                Ok(Key(Cow::Borrowed(v)))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(Key(Cow::Owned(v.into())))
            }
        }
        d.deserialize_identifier(Name)
    }
}
fn field_eq(key: &str, expected: &str) -> bool {
    if key.is_ascii() {
        return key.eq_ignore_ascii_case(expected);
    }
    // Go SimpleFold has two non-ASCII equivalents of ASCII letters.
    key.chars()
        .map(|c| match c {
            'ſ' => 'S',
            'K' => 'K',
            c => c.to_ascii_uppercase(),
        })
        .eq(expected.chars().map(|c| c.to_ascii_uppercase()))
}

macro_rules! object {
    ($ty:ty, $($name:literal => $member:ident : $field:ty),+ $(,)?) => {
        impl Field for $ty {
            type Value = Self;
            fn zero() -> Self { Self::default() }
            fn read<'de, D: Deserializer<'de>>(value: &mut Self, d: D) -> std::result::Result<(), D::Error> {
                struct Object<'a>(&'a mut $ty);
                impl<'de> Visitor<'de> for Object<'_> {
                    type Value = ();
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("an object or null") }
                    fn visit_none<E: de::Error>(self) -> std::result::Result<(), E> { Ok(()) }
                    fn visit_some<D: Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
                        d.deserialize_map(self)
                    }
                    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
                        while let Some(Key(key)) = map.next_key()? {
                            $(if field_eq(&key, $name) { map.next_value_seed(Seed::<$field>(&mut self.0.$member))?; continue; })+
                            map.next_value::<de::IgnoredAny>()?;
                        }
                        Ok(())
                    }
                }
                d.deserialize_option(Object(value))
            }
        }
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
                let mut value = Self::default();
                <Self as Field>::read(&mut value, d)?;
                Ok(value)
            }
        }
    };
}
object!(WireMeta, "ulid" => ulid: Ulid, "minTime" => min_time: Integer<i64>, "maxTime" => max_time: Integer<i64>,
    "version" => version: Integer<i64>, "stats" => stats: BlockStats, "compaction" => compaction: WireCompaction);
object!(BlockStats, "numSamples" => num_samples: Integer<u64>, "numFloatSamples" => num_float_samples: Integer<u64>,
    "numHistogramSamples" => num_histogram_samples: Integer<u64>, "numSeries" => num_series: Integer<u64>,
    "numChunks" => num_chunks: Integer<u64>, "numTombstones" => num_tombstones: Integer<u64>);
object!(BlockDesc, "ulid" => ulid: Ulid, "minTime" => min_time: Integer<i64>, "maxTime" => max_time: Integer<i64>);
object!(WireCompaction, "level" => level: Integer<i64>, "sources" => sources: List<Ulid>, "deletable" => deletable: Scalar<bool>,
    "parents" => parents: List<BlockDesc>, "failed" => failed: Scalar<bool>, "hints" => hints: List<Scalar<String>>);

fn hex4(bytes: &[u8]) -> Option<u16> {
    let bytes = bytes.get(..4)?;
    bytes.iter().try_fold(0u16, |n, &b| {
        (b as char).to_digit(16).map(|d| n * 16 + d as u16)
    })
}

// Go replaces malformed string Unicode while serde_json rejects it. Keep the
// common valid-input path borrowed and let serde validate the JSON grammar.
fn normalize_json(bytes: &[u8]) -> Result<Cow<'_, [u8]>> {
    let mut output = None::<Vec<u8>>;
    let mut copied = 0;
    let mut i = 0;
    let mut string = false;
    let mut depth = 0usize;
    while i < bytes.len() {
        let mut replacement = None;
        let mut width = 1;
        if !string {
            match bytes[i] {
                b'"' => string = true,
                b'[' | b'{' => {
                    depth += 1;
                    if depth > 10_000 {
                        return Err(ErrorKind::InvalidData("JSON nesting exceeds 10000").into());
                    }
                }
                b']' | b'}' => depth = depth.saturating_sub(1),
                _ => {}
            }
        } else {
            match bytes[i] {
                b'"' => string = false,
                b'\\' => {
                    width = 2;
                    if bytes.get(i + 1) == Some(&b'u')
                        && let Some(code) = hex4(&bytes[i + 2..])
                    {
                        width = 6;
                        if (0xd800..=0xdbff).contains(&code)
                            && bytes.get(i + 6..i + 8) == Some(b"\\u")
                            && hex4(&bytes[i + 8..]).is_some_and(|c| (0xdc00..=0xdfff).contains(&c))
                        {
                            width = 12;
                        } else if (0xd800..=0xdfff).contains(&code) {
                            replacement = Some(&b"\\ufffd"[..]);
                        }
                    }
                }
                b if b >= 128 => {
                    width = match b {
                        0xc2..=0xdf => 2,
                        0xe0..=0xef => 3,
                        0xf0..=0xf4 => 4,
                        _ => 1,
                    };
                    if bytes
                        .get(i..i + width)
                        .is_none_or(|s| std::str::from_utf8(s).is_err())
                    {
                        width = 1;
                        replacement = Some(&b"\xef\xbf\xbd"[..]);
                    }
                }
                _ => {}
            }
        }
        if let Some(replacement) = replacement {
            let output = output.get_or_insert_with(|| Vec::with_capacity(bytes.len()));
            output.extend_from_slice(&bytes[copied..i]);
            output.extend_from_slice(replacement);
            copied = i + width;
        }
        i += width;
    }
    Ok(match output {
        None => Cow::Borrowed(bytes),
        Some(mut out) => {
            out.extend_from_slice(&bytes[copied..]);
            Cow::Owned(out)
        }
    })
}
