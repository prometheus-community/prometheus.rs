//! Shared scalar encoding and allocation-free replay size tracking.

use crate::ErrorKind;
use crate::{
    Result, Sample,
    encode::{BitBytes, BitCount, Sink},
    histogram_common::STALE_NAN,
};

/// Scalar chunk encoding, also used to reconstruct in-order WAL chunk boundaries.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum FloatChunkEncoding {
    /// Classic XOR, without start timestamps.
    Xor,
    /// XOR2, retaining recorded start timestamps. This is the enum default;
    /// [`crate::ReplayOptions::default`] uses classic XOR, like Go.
    #[default]
    Xor2,
}

#[derive(Clone, Debug)]
pub(crate) struct ScalarChunk<S = BitCount> {
    encoding: FloatChunkEncoding,
    sink: S,
    count: usize,
    min_time: i64,
    timestamp: i64,
    delta: u64,
    value: u64,
    leading: u32,
    trailing: u32,
    start_timestamp: i64,
    st_difference: i64,
    st_header: u8,
    next_at: i64,
}

#[cfg(test)]
impl ScalarChunk {
    pub(crate) fn new(encoding: FloatChunkEncoding, timestamp: i64, chunk_range: i64) -> Self {
        Self::with_sink(encoding, timestamp, chunk_range, BitCount::default())
    }
}

impl<S: Sink> ScalarChunk<S> {
    fn with_sink(
        encoding: FloatChunkEncoding,
        timestamp: i64,
        chunk_range: i64,
        mut sink: S,
    ) -> Self {
        sink.write(
            0,
            if encoding == FloatChunkEncoding::Xor {
                16
            } else {
                24
            },
        );
        Self {
            encoding,
            sink,
            count: 0,
            min_time: timestamp,
            timestamp: 0,
            delta: 0,
            value: 0,
            leading: 255,
            trailing: 0,
            start_timestamp: 0,
            st_difference: 0,
            st_header: 0,
            // Go uses truncation toward zero and wrapping signed arithmetic.
            next_at: (timestamp / chunk_range)
                .wrapping_mul(chunk_range)
                .wrapping_add(chunk_range),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.sink.len()
    }

    pub(crate) fn cut_before(&mut self, timestamp: i64, samples_per_chunk: u16) -> bool {
        if self.count == 0 {
            return false;
        }
        if self.len() > 1024 - 19 {
            return true;
        }
        let target = usize::from(samples_per_chunk);
        if self.count == target / 4 {
            let width = self.next_at.wrapping_sub(self.min_time);
            let elapsed = self.timestamp.wrapping_sub(self.min_time).wrapping_add(1);
            let n = width as f64 / (elapsed as f64 * 4.0);
            if n > 1.0 {
                let predicted = self.min_time as f64 + width as f64 / n.floor();
                // Go's amd64 conversion returns MinInt64 outside the signed range.
                self.next_at = if predicted >= 9223372036854775808.0 {
                    i64::MIN
                } else {
                    predicted as i64
                };
            }
        }
        timestamp >= self.next_at || self.count >= target * 2
    }

    #[inline]
    pub(crate) fn append(&mut self, timestamp: i64, start_timestamp: Option<i64>, value: f64) {
        let start = start_timestamp.unwrap_or(0);
        let bits = value.to_bits();
        let delta = timestamp.wrapping_sub(self.timestamp) as u64;
        let modern = self.encoding == FloatChunkEncoding::Xor2;
        if self.count == 0 {
            self.sink.varint(timestamp);
            self.sink.write(bits, 64);
            if modern && start != 0 {
                self.sink.varint(timestamp.wrapping_sub(start));
                self.st_header = 128;
            }
        } else {
            if self.count == 1 {
                self.sink.uvarint(delta);
                self.value_bits(bits, false);
            } else {
                let dod = delta.wrapping_sub(self.delta) as i64;
                if modern {
                    if dod == 0 {
                        if bits == STALE_NAN {
                            self.sink.write(0b11111, 5);
                        } else if bits == self.value {
                            self.sink.write(0, 1);
                        } else {
                            // `value_bits(..., true)` folds the `0b10` prefix into the value write.
                            self.value_bits(bits, true);
                        }
                    } else {
                        if (-4096..=4095).contains(&dod) {
                            self.sink.write((0b110 << 13) | ((dod as u64) & 0x1fff), 16);
                        } else if (-524288..=524287).contains(&dod) {
                            self.sink
                                .write((0b1110 << 20) | ((dod as u64) & 0xf_ffff), 24);
                        } else {
                            self.sink.write(0b11110, 5);
                            self.sink.write(dod as u64, 64);
                        }
                        self.value_bits(bits, false);
                    }
                } else {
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
                    self.value_bits(bits, false);
                }
            }
            if modern {
                let difference = self.timestamp.wrapping_sub(start);
                if self.st_header & 127 != 0 {
                    self.sink
                        .varbit(difference.wrapping_sub(self.st_difference));
                    self.st_difference = difference;
                } else if start != self.start_timestamp || self.count == 127 {
                    self.sink.varbit(difference);
                    self.st_difference = difference;
                    self.st_header |= self.count as u8;
                }
            }
        }
        if !modern || bits != STALE_NAN {
            self.value = bits;
        }
        self.delta = if self.count == 0 { 0 } else { delta };
        self.timestamp = timestamp;
        self.start_timestamp = start;
        self.count += 1;
        self.sink.header(0, (self.count >> 8) as u8);
        self.sink.header(1, self.count as u8);
        if modern {
            self.sink.header(2, self.st_header);
        }
    }

    #[inline]
    fn value_bits(&mut self, value: u64, joint: bool) {
        let modern = self.encoding == FloatChunkEncoding::Xor2;
        if modern && value == STALE_NAN {
            self.sink.write(0b111, 3);
            return;
        }
        let delta = self.value ^ value;
        if delta == 0 {
            self.sink.write(0, 1);
            return;
        }
        let mut leading = delta.leading_zeros().min(31);
        let mut trailing = delta.trailing_zeros();
        let overhead = if joint { 11 } else { 12 };
        let reuse = self.leading != 255
            && leading >= self.leading
            && trailing >= self.trailing
            && (!modern || leading + trailing <= self.leading + self.trailing + overhead);
        if reuse {
            let sig_bits = 64 - self.leading - self.trailing;
            let payload = delta >> self.trailing;
            let (prefix, prefix_width): (u64, u32) = if joint { (0b100, 3) } else { (0b10, 2) };
            if prefix_width + sig_bits <= 64 {
                self.sink
                    .write((prefix << sig_bits) | payload, prefix_width + sig_bits);
            } else {
                self.sink.write(prefix, prefix_width);
                self.sink.write(payload, sig_bits);
            }
            return;
        }
        if modern && self.leading != 255 && (leading < self.leading || trailing < self.trailing) {
            let union_leading = leading.min(self.leading);
            let union_trailing = trailing.min(self.trailing);
            if leading + trailing - union_leading - union_trailing <= overhead / 2 {
                leading = union_leading;
                trailing = union_trailing;
            }
        }
        self.leading = leading;
        self.trailing = trailing;
        let (prefix, width): (u64, u32) = if joint {
            (0b101, 3)
        } else if modern {
            (0b110, 3)
        } else {
            (0b11, 2)
        };
        let sig_bits = 64 - leading - trailing;
        let header = (prefix << 11) | (u64::from(leading) << 6) | u64::from(sig_bits & 63);
        let header_width = width + 11;
        let payload = delta >> trailing;
        if header_width + sig_bits <= 64 {
            self.sink
                .write((header << sig_bits) | payload, header_width + sig_bits);
        } else {
            self.sink.write(header, header_width);
            self.sink.write(payload, sig_bits);
        }
    }
}

#[inline]
fn in_bits(value: i64, bits: u32) -> bool {
    -((1i64 << (bits - 1)) - 1) <= value && value <= 1i64 << (bits - 1)
}

pub(crate) fn encode(
    encoding: FloatChunkEncoding,
    samples: impl IntoIterator<Item = Sample<f64>>,
) -> Result<Vec<u8>> {
    encode_fallible(encoding, samples.into_iter().map(Ok))
}

pub(crate) fn encode_fallible(
    encoding: FloatChunkEncoding,
    samples: impl Iterator<Item = Result<Sample<f64>>>,
) -> Result<Vec<u8>> {
    let mut chunk = ScalarChunk::encoded(encoding)?;
    for sample in samples {
        chunk.append_encoded(sample?)?;
    }
    Ok(chunk.into_bytes())
}

impl ScalarChunk<BitBytes> {
    pub(crate) fn encoded(encoding: FloatChunkEncoding) -> Result<Self> {
        let mut sink = BitBytes::default();
        sink.bytes
            .try_reserve(64)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        Ok(Self::with_sink(encoding, 0, 1, sink))
    }
    pub(crate) fn append_encoded(&mut self, sample: Sample<f64>) -> Result<()> {
        if self.count == usize::from(u16::MAX) {
            return Err(ErrorKind::InvalidData("scalar chunk capacity exceeded").into());
        }
        if self.count > 0 && sample.timestamp < self.timestamp {
            return Err(
                ErrorKind::InvalidData("scalar chunk timestamps must be nondecreasing").into(),
            );
        }
        // A sample needs at most 80 timestamp, 78 value and 72 ST bits.
        self.sink
            .bytes
            .try_reserve(32)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        self.append(sample.timestamp, sample.start_timestamp, sample.value);
        Ok(())
    }
    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.sink.bytes
    }
    // Bytes allocated for the encoded chunk, including room to grow.
    pub(crate) fn capacity(&self) -> usize {
        self.sink.bytes.capacity()
    }

    /// A replay appender, as [`ScalarChunk::new`], that also keeps the bytes.
    pub(crate) fn replayed(
        encoding: FloatChunkEncoding,
        timestamp: i64,
        chunk_range: i64,
        capacity: usize,
    ) -> Result<Self> {
        let mut sink = BitBytes::default();
        // The header bytes are written at once, before any sample.
        sink.bytes
            .try_reserve_exact(capacity.max(3))
            .map_err(|_| ErrorKind::AllocationFailed)?;
        Ok(Self::with_sink(encoding, timestamp, chunk_range, sink))
    }
    pub(crate) fn reserve(&mut self, additional: usize) -> Result<()> {
        self.sink
            .bytes
            .try_reserve_exact(additional)
            .map_err(|_| ErrorKind::AllocationFailed.into())
    }
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.sink.bytes
    }
    pub(crate) fn count(&self) -> usize {
        self.count
    }
    pub(crate) fn min_time(&self) -> i64 {
        self.min_time
    }
    pub(crate) fn max_time(&self) -> i64 {
        self.timestamp
    }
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
        start: i64,
        bits: String,
        bytes: usize,
    }

    #[test]
    fn encoded_lengths_match_go_after_every_append() {
        let cases: Vec<Case> = serde_json::from_str(&crate::test_zst::text(include_bytes!(
            "../../../testdata/tsdb/scalar-replay/sizes.json.zst"
        )))
        .unwrap();
        for case in cases {
            let encoding = if case.encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            };
            let mut chunk = ScalarChunk::new(encoding, case.points[0].time, 7200000);
            for (i, p) in case.points.iter().enumerate() {
                chunk.append(
                    p.time,
                    Some(p.start),
                    f64::from_bits(u64::from_str_radix(&p.bits, 16).unwrap()),
                );
                assert_eq!(
                    chunk.len(),
                    p.bytes,
                    "{} encoding {} sample {i}",
                    case.name,
                    case.encoding
                );
            }
        }
    }
}
