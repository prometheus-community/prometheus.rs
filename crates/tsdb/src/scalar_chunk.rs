//! Scalar chunk encoding.

use crate::ErrorKind;
use crate::{Result, Sample, encode::BitBytes};

/// Scalar chunk encoding.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum FloatChunkEncoding {
    /// Classic XOR (tag 1), without start timestamps.
    #[default]
    Xor,
}

/// A scalar chunk being appended to, like Go's `chunkenc.XORChunk` appender.
#[derive(Clone, Debug)]
pub(crate) struct ScalarChunk {
    sink: BitBytes,
    count: usize,
    timestamp: i64,
    delta: u64,
    value: u64,
    // 255 until the first value header is written.
    leading: u32,
    trailing: u32,
}

impl ScalarChunk {
    pub(crate) fn new(encoding: FloatChunkEncoding) -> Result<Self> {
        let FloatChunkEncoding::Xor = encoding;
        let mut sink = BitBytes::default();
        sink.bytes
            .try_reserve(64)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        // The two-byte sample count.
        sink.write(0, 16);
        Ok(Self {
            sink,
            count: 0,
            timestamp: 0,
            delta: 0,
            value: 0,
            leading: 255,
            trailing: 0,
        })
    }

    /// Append one sample, checking capacity and timestamp order first.
    pub(crate) fn append_checked(&mut self, sample: Sample<f64>) -> Result<()> {
        if self.count == usize::from(u16::MAX) {
            return Err(ErrorKind::InvalidData("scalar chunk capacity exceeded").into());
        }
        if self.count > 0 && sample.timestamp < self.timestamp {
            return Err(
                ErrorKind::InvalidData("scalar chunk timestamps must be nondecreasing").into(),
            );
        }
        // A sample needs at most 80 timestamp and 77 value bits.
        self.sink
            .bytes
            .try_reserve(32)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        self.append(sample.timestamp, sample.value);
        Ok(())
    }

    #[inline]
    fn append(&mut self, timestamp: i64, value: f64) {
        let bits = value.to_bits();
        let delta = timestamp.wrapping_sub(self.timestamp) as u64;
        if self.count == 0 {
            self.sink.varint(timestamp);
            self.sink.write(bits, 64);
        } else {
            if self.count == 1 {
                self.sink.uvarint(delta);
            } else {
                let dod = delta.wrapping_sub(self.delta) as i64;
                if dod == 0 {
                    self.sink.write(0, 1);
                } else if in_bits(dod, 14) {
                    self.sink.write((0b10 << 14) | ((dod as u64) & 0x3fff), 16);
                } else if in_bits(dod, 17) {
                    self.sink
                        .write((0b110 << 17) | ((dod as u64) & 0x1_ffff), 20);
                } else if in_bits(dod, 20) {
                    self.sink
                        .write((0b1110 << 20) | ((dod as u64) & 0xf_ffff), 24);
                } else {
                    self.sink.write(0b1111, 4);
                    self.sink.write(dod as u64, 64);
                }
            }
            self.value_bits(bits);
        }
        self.value = bits;
        self.delta = if self.count == 0 { 0 } else { delta };
        self.timestamp = timestamp;
        self.count += 1;
        self.sink.header(0, (self.count >> 8) as u8);
        self.sink.header(1, self.count as u8);
    }

    #[inline]
    fn value_bits(&mut self, value: u64) {
        let delta = self.value ^ value;
        if delta == 0 {
            self.sink.write(0, 1);
            return;
        }
        let leading = delta.leading_zeros().min(31);
        let trailing = delta.trailing_zeros();
        if self.leading != 255 && leading >= self.leading && trailing >= self.trailing {
            let sig_bits = 64 - self.leading - self.trailing;
            let payload = delta >> self.trailing;
            if 2 + sig_bits <= 64 {
                self.sink.write((0b10 << sig_bits) | payload, 2 + sig_bits);
            } else {
                self.sink.write(0b10, 2);
                self.sink.write(payload, sig_bits);
            }
            return;
        }
        self.leading = leading;
        self.trailing = trailing;
        let sig_bits = 64 - leading - trailing;
        // Go stores 64 significant bits as 0.
        let header = (0b11 << 11) | (u64::from(leading) << 6) | u64::from(sig_bits & 63);
        let payload = delta >> trailing;
        if 13 + sig_bits <= 64 {
            self.sink
                .write((header << sig_bits) | payload, 13 + sig_bits);
        } else {
            self.sink.write(header, 13);
            self.sink.write(payload, sig_bits);
        }
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.sink.bytes
    }
}

// Go's `bitRange`: an asymmetric signed range of `bits` bits.
#[inline]
fn in_bits(value: i64, bits: u32) -> bool {
    -((1i64 << (bits - 1)) - 1) <= value && value <= 1i64 << (bits - 1)
}

pub(crate) fn encode(
    encoding: FloatChunkEncoding,
    samples: impl IntoIterator<Item = Sample<f64>>,
) -> Result<Vec<u8>> {
    let mut chunk = ScalarChunk::new(encoding)?;
    for sample in samples {
        chunk.append_checked(sample)?;
    }
    Ok(chunk.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Case {
        name: String,
        encoding: u8,
        points: Vec<Point>,
    }
    #[derive(Deserialize)]
    struct Point {
        time: i64,
        bits: String,
        bytes: usize,
    }

    #[test]
    fn encoded_lengths_match_go_after_every_append() {
        let cases: Vec<Case> = serde_json::from_str(&crate::test_zst::text(include_bytes!(
            "../../../testdata/tsdb/scalar-replay/sizes.json.zst"
        )))
        .unwrap();
        let mut tested = 0;
        for case in cases.iter().filter(|case| case.encoding == 1) {
            let mut chunk = ScalarChunk::new(FloatChunkEncoding::Xor).unwrap();
            for (i, p) in case.points.iter().enumerate() {
                chunk.append(
                    p.time,
                    f64::from_bits(u64::from_str_radix(&p.bits, 16).unwrap()),
                );
                assert_eq!(chunk.sink.len(), p.bytes, "{} sample {i}", case.name);
            }
            tested += 1;
        }
        assert!(tested > 0, "no XOR cases");
    }
}
