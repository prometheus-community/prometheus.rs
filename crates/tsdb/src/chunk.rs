use crate::ErrorKind;
use std::{borrow::Cow, fmt, iter::FusedIterator};

use crate::{
    FloatChunkEncoding, FloatHistogramSamples, HistogramSamples, Result, Sample, SampleValue,
    Xor2Samples, XorSamples,
};

/// Wire encoding tag of a Prometheus chunk payload, like Go's `chunkenc.Encoding`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
#[repr(u8)]
pub enum ChunkEncoding {
    /// Classic XOR float encoding (tag 1), without start timestamps.
    Xor = 1,
    /// Integer native histogram encoding (tag 2), without start timestamps.
    Histogram = 2,
    /// Float native histogram encoding (tag 3), without start timestamps.
    FloatHistogram = 3,
    /// XOR2 float encoding (tag 4), with start timestamps.
    Xor2 = 4,
    /// Integer native histogram encoding (tag 5), with start timestamps.
    HistogramSt = 5,
    /// Float native histogram encoding (tag 6), with start timestamps.
    FloatHistogramSt = 6,
}

impl ChunkEncoding {
    /// Return the Prometheus wire encoding tag.
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    const fn header_length(self) -> usize {
        match self {
            Self::Xor => 2,
            Self::Histogram
            | Self::FloatHistogram
            | Self::Xor2
            | Self::HistogramSt
            | Self::FloatHistogramSt => 3,
        }
    }
}

impl From<ChunkEncoding> for u8 {
    fn from(encoding: ChunkEncoding) -> Self {
        encoding.as_u8()
    }
}

impl From<FloatChunkEncoding> for ChunkEncoding {
    fn from(encoding: FloatChunkEncoding) -> Self {
        match encoding {
            FloatChunkEncoding::Xor => Self::Xor,
            FloatChunkEncoding::Xor2 => Self::Xor2,
        }
    }
}

impl TryFrom<u8> for ChunkEncoding {
    type Error = crate::Error;

    fn try_from(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::Xor),
            2 => Ok(Self::Histogram),
            3 => Ok(Self::FloatHistogram),
            4 => Ok(Self::Xor2),
            5 => Ok(Self::HistogramSt),
            6 => Ok(Self::FloatHistogramSt),
            other => Err(ErrorKind::UnsupportedEncoding(other).into()),
        }
    }
}

impl fmt::Display for ChunkEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Xor => f.write_str("XOR"),
            Self::Histogram => f.write_str("histogram"),
            Self::FloatHistogram => f.write_str("floathistogram"),
            Self::Xor2 => f.write_str("XOR2"),
            Self::HistogramSt => f.write_str("histogramST"),
            Self::FloatHistogramSt => f.write_str("floathistogramST"),
        }
    }
}

/// A fallible iterator over any supported Prometheus chunk payload.
///
/// Accepts all [`ChunkEncoding`] variants (tags 1 through 6). The payload
/// includes its sample-count header, but excludes segment framing and CRC32C.
#[derive(Clone, Debug)]
pub struct ChunkSamples<'a> {
    decoder: Decoder<'a>,
    // Yield integer histograms as float histograms.
    float_histograms: bool,
}

// One variant per supported encoding family. Histogram decoders are boxed:
// inline, they would make every scalar decoder several times larger, and
// scalar chunks are the common case.
#[derive(Clone, Debug)]
enum Decoder<'a> {
    Xor(XorSamples<'a>),
    Xor2(Xor2Samples<'a>),
    Histogram(Box<HistogramSamples<'a>>),
    FloatHistogram(Box<FloatHistogramSamples<'a>>),
}

impl<'a> ChunkSamples<'a> {
    /// Select a decoder by the chunk's validated encoding.
    pub fn new(encoding: ChunkEncoding, data: &'a [u8]) -> Result<Self> {
        Self::from_storage(encoding, Cow::Borrowed(data), 0)
    }

    fn from_storage(encoding: ChunkEncoding, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let decoder = match encoding {
            ChunkEncoding::Xor => Decoder::Xor(XorSamples::from_storage(data, offset)?),
            ChunkEncoding::Histogram => Decoder::Histogram(Box::new(
                HistogramSamples::from_storage(data, offset, false)?,
            )),
            ChunkEncoding::FloatHistogram => Decoder::FloatHistogram(Box::new(
                FloatHistogramSamples::from_storage(data, offset, false)?,
            )),
            ChunkEncoding::Xor2 => Decoder::Xor2(Xor2Samples::from_storage(data, offset)?),
            ChunkEncoding::HistogramSt => Decoder::Histogram(Box::new(
                HistogramSamples::from_storage(data, offset, true)?,
            )),
            ChunkEncoding::FloatHistogramSt => Decoder::FloatHistogram(Box::new(
                FloatHistogramSamples::from_storage(data, offset, true)?,
            )),
        };
        Ok(Self {
            decoder,
            float_histograms: false,
        })
    }

    /// Decode scalars and floating-point histograms, converting integer chunks.
    ///
    /// Like Go's `AtFloatHistogram(nil)`, conversion accumulates integer
    /// buckets first and reduces reserved schemas afterwards, in float space.
    /// Scalars are unchanged.
    pub fn with_float_histograms(encoding: ChunkEncoding, data: &'a [u8]) -> Result<Self> {
        Ok(Self::new(encoding, data)?.project_float_histograms())
    }

    fn project_float_histograms(mut self) -> Self {
        self.float_histograms = true;
        self
    }

    /// Detach the remaining decoder state from its borrowed payload.
    /// Already owned payloads are moved without copying.
    pub fn into_owned(self) -> ChunkSamples<'static> {
        let decoder = match self.decoder {
            Decoder::Xor(it) => Decoder::Xor(it.into_owned()),
            Decoder::Xor2(it) => Decoder::Xor2(it.into_owned()),
            Decoder::Histogram(it) => Decoder::Histogram(Box::new(it.into_owned())),
            Decoder::FloatHistogram(it) => Decoder::FloatHistogram(Box::new(it.into_owned())),
        };
        ChunkSamples {
            decoder,
            float_histograms: self.float_histograms,
        }
    }
}

impl Iterator for ChunkSamples<'_> {
    type Item = Result<Sample<SampleValue>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.decoder {
            Decoder::Xor(it) => Some(it.next()?.map(|sample| sample.map(SampleValue::Float))),
            Decoder::Xor2(it) => Some(it.next()?.map(|sample| sample.map(SampleValue::Float))),
            Decoder::Histogram(it) if self.float_histograms => Some(
                it.next_float_histogram()?
                    .map(|sample| sample.map(|value| SampleValue::FloatHistogram(Box::new(value)))),
            ),
            Decoder::Histogram(it) => Some(
                it.next()?
                    .map(|sample| sample.map(|value| SampleValue::Histogram(Box::new(value)))),
            ),
            Decoder::FloatHistogram(it) => Some(
                it.next()?
                    .map(|sample| sample.map(|value| SampleValue::FloatHistogram(Box::new(value)))),
            ),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.decoder {
            Decoder::Xor(it) => it.size_hint(),
            Decoder::Xor2(it) => it.size_hint(),
            Decoder::Histogram(it) => it.size_hint(),
            Decoder::FloatHistogram(it) => it.size_hint(),
        }
    }
}

impl FusedIterator for ChunkSamples<'_> {}

/// An immutable encoded chunk, including its sample header but excluding segment framing.
///
/// The chunk either borrows or owns its bytes.
#[derive(Clone, Debug)]
pub struct EncodedChunk<'a> {
    encoding: ChunkEncoding,
    data: Cow<'a, [u8]>,
    offset: usize,
}

impl<'a> EncodedChunk<'a> {
    /// Encode one integer histogram chunk with Go's append-only semantics.
    ///
    /// Input timestamps must be nondecreasing. Schema changes, counter resets
    /// and layouts requiring the existing chunk to grow return errors. Missing
    /// zero-valued counter buckets are restored without modifying the input.
    /// With start timestamps (encoding 5), capacity is 16,383 samples;
    /// otherwise (encoding 2) it is 65,535. Empty input produces an empty chunk.
    pub fn from_histogram_samples(
        samples: &[Sample<crate::Histogram>],
        with_start_timestamps: bool,
    ) -> Result<EncodedChunk<'static>> {
        EncodedChunk::from_bytes(
            if with_start_timestamps {
                ChunkEncoding::HistogramSt
            } else {
                ChunkEncoding::Histogram
            },
            crate::histogram_encode::encode_integer(samples, with_start_timestamps)?,
        )
    }

    /// Encode one floating-point histogram chunk with append-only semantics.
    ///
    /// Uses the same layout, timestamp and capacity rules as
    /// [`Self::from_histogram_samples`], preserving floating-point count bits.
    /// Encoding 6 stores start timestamps; encoding 3 does not.
    pub fn from_float_histogram_samples(
        samples: &[Sample<crate::FloatHistogram>],
        with_start_timestamps: bool,
    ) -> Result<EncodedChunk<'static>> {
        EncodedChunk::from_bytes(
            if with_start_timestamps {
                ChunkEncoding::FloatHistogramSt
            } else {
                ChunkEncoding::FloatHistogram
            },
            crate::histogram_encode::encode_float(samples, with_start_timestamps)?,
        )
    }

    /// Encode up to 65,535 scalar samples in nondecreasing timestamp order.
    ///
    /// Equal timestamps and exact floating-point bits are retained. XOR ignores
    /// start timestamps; XOR2 stores them, treating zero as unknown. An empty input produces an empty chunk. Reversed
    /// timestamps and excess samples return errors without producing a partial
    /// chunk.
    pub fn from_float_samples(
        encoding: FloatChunkEncoding,
        samples: impl IntoIterator<Item = Sample<f64>>,
    ) -> Result<EncodedChunk<'static>> {
        let bytes = crate::scalar_chunk::encode(encoding, samples)?;
        EncodedChunk::from_bytes(ChunkEncoding::from(encoding), bytes)
    }

    /// Borrow a standalone payload, validating its sample header.
    /// No segment checksum is available; sample bodies are validated lazily.
    pub fn new(encoding: ChunkEncoding, data: &'a [u8]) -> Result<Self> {
        Self::from_storage(encoding, Cow::Borrowed(data), 0)
    }

    /// Own a standalone payload without copying it, validating its sample header.
    pub fn from_bytes(encoding: ChunkEncoding, data: Vec<u8>) -> Result<EncodedChunk<'static>> {
        EncodedChunk::from_storage(encoding, Cow::Owned(data), 0)
    }

    fn from_storage(encoding: ChunkEncoding, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let header_length = encoding.header_length();
        data.get(offset..)
            .and_then(|bytes| bytes.get(..header_length))
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
        Ok(Self {
            encoding,
            data,
            offset,
        })
    }

    /// Return the chunk's encoding.
    pub fn encoding(&self) -> ChunkEncoding {
        self.encoding
    }

    /// Borrow the exact encoded payload, excluding its length, tag and checksum.
    pub fn bytes(&self) -> &[u8] {
        &self.data[self.offset..]
    }

    /// Return the header's sample count without decoding sample bodies.
    pub fn num_samples(&self) -> usize {
        let bytes = self.bytes();
        let count = u16::from_be_bytes([bytes[0], bytes[1]]);
        // Encodings 5 and 6 keep the counter-reset hint in the top two bits.
        usize::from(
            if matches!(
                self.encoding,
                ChunkEncoding::HistogramSt | ChunkEncoding::FloatHistogramSt
            ) {
                count & 0x3fff
            } else {
                count
            },
        )
    }

    /// Decode independently while borrowing this chunk's bytes.
    pub fn samples(&self) -> Result<ChunkSamples<'_>> {
        ChunkSamples::new(self.encoding, self.bytes())
    }

    /// Decode with integer histograms projected to floating counts.
    pub fn float_histogram_samples(&self) -> Result<ChunkSamples<'_>> {
        ChunkSamples::with_float_histograms(self.encoding, self.bytes())
    }

    /// Consume this chunk and move its storage into a decoder without copying.
    pub fn into_samples(self) -> Result<ChunkSamples<'a>> {
        ChunkSamples::from_storage(self.encoding, self.data, self.offset)
    }

    /// Consume this chunk and decode floating histograms without copying its storage.
    pub fn into_float_histogram_samples(self) -> Result<ChunkSamples<'a>> {
        Ok(self.into_samples()?.project_float_histograms())
    }

    /// Detach borrowed bytes; already owned storage is moved.
    pub fn into_owned(self) -> EncodedChunk<'static> {
        EncodedChunk {
            encoding: self.encoding,
            data: Cow::Owned(self.data.into_owned()),
            offset: self.offset,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroI64;

    fn sample_xor_chunk() -> (Vec<u8>, Vec<Sample<f64>>) {
        let input = vec![
            Sample {
                timestamp: 1_000,
                start_timestamp: None,
                value: 1.5,
            },
            Sample {
                timestamp: 2_000,
                start_timestamp: None,
                value: -0.0,
            },
            Sample {
                timestamp: 3_000,
                start_timestamp: None,
                value: 42.25,
            },
        ];
        let encoded =
            EncodedChunk::from_float_samples(FloatChunkEncoding::Xor, input.iter().copied())
                .unwrap();
        (encoded.bytes().to_vec(), input)
    }

    fn collect_floats(iter: ChunkSamples<'_>) -> Vec<(i64, Option<NonZeroI64>, u64)> {
        iter.map(|item| {
            let sample = item.unwrap();
            (
                sample.timestamp,
                sample.start_timestamp,
                sample.value.as_float().unwrap().to_bits(),
            )
        })
        .collect()
    }

    #[test]
    fn chunk_encoding_converts_wire_tags() {
        assert_eq!(ChunkEncoding::try_from(1).unwrap(), ChunkEncoding::Xor);
        assert_eq!(ChunkEncoding::Xor.as_u8(), 1);
        assert_eq!(u8::from(ChunkEncoding::Xor), 1);
        assert_eq!(
            ChunkEncoding::from(FloatChunkEncoding::Xor),
            ChunkEncoding::Xor
        );
        assert_eq!(ChunkEncoding::Xor.to_string(), "XOR");

        for tag in [0u8, 255u8] {
            assert!(matches!(
                ChunkEncoding::try_from(tag).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::UnsupportedEncoding(got)) if *got == tag
            ));
        }
    }

    #[test]
    fn encoded_chunk_new_samples_and_into_owned() {
        let (raw, input) = sample_xor_chunk();
        let expected: Vec<_> = input
            .iter()
            .map(|s| (s.timestamp, s.start_timestamp, s.value.to_bits()))
            .collect();

        let owned_from_borrowed = {
            let borrowed = EncodedChunk::new(ChunkEncoding::Xor, &raw).unwrap();
            assert_eq!(borrowed.encoding(), ChunkEncoding::Xor);
            assert_eq!(borrowed.num_samples(), 3);
            assert_eq!(borrowed.bytes(), raw.as_slice());
            assert_eq!(collect_floats(borrowed.samples().unwrap()), expected);
            borrowed.into_owned()
        };
        drop(raw);
        assert_eq!(owned_from_borrowed.encoding(), ChunkEncoding::Xor);
        assert_eq!(owned_from_borrowed.num_samples(), 3);
        assert_eq!(
            collect_floats(owned_from_borrowed.samples().unwrap()),
            expected
        );

        // Already-owned chunks move without reallocating.
        let ptr = owned_from_borrowed.bytes().as_ptr();
        let moved = owned_from_borrowed.into_owned();
        assert_eq!(moved.bytes().as_ptr(), ptr);
        assert_eq!(collect_floats(moved.into_samples().unwrap()), expected);
    }

    #[test]
    fn chunk_samples_new_and_into_owned_detach_mid_iteration() {
        let (raw, input) = sample_xor_chunk();
        let mut owned = {
            let mut samples = ChunkSamples::new(ChunkEncoding::Xor, &raw).unwrap();
            assert_eq!(samples.size_hint(), (0, Some(3)));
            let first = samples.next().unwrap().unwrap();
            assert_eq!(first.timestamp, input[0].timestamp);
            assert_eq!(
                first.value.as_float().unwrap().to_bits(),
                input[0].value.to_bits()
            );
            assert_eq!(samples.size_hint(), (0, Some(2)));
            samples.into_owned()
        };
        drop(raw);
        assert_eq!(owned.size_hint(), (0, Some(2)));
        let rest: Vec<_> = (&mut owned)
            .map(|item| {
                let sample = item.unwrap();
                (sample.timestamp, sample.value.as_float().unwrap().to_bits())
            })
            .collect();
        assert_eq!(
            rest,
            vec![
                (input[1].timestamp, input[1].value.to_bits()),
                (input[2].timestamp, input[2].value.to_bits()),
            ]
        );
        assert_eq!(owned.size_hint(), (0, Some(0)));
        assert!(owned.next().is_none());
        assert!(owned.next().is_none());
    }

    #[test]
    fn rejects_short_headers() {
        for short in [&[][..], &[0]] {
            assert!(matches!(
                EncodedChunk::new(ChunkEncoding::Xor, short)
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
            assert!(matches!(
                EncodedChunk::from_bytes(ChunkEncoding::Xor, short.to_vec())
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
            assert!(matches!(
                ChunkSamples::new(ChunkEncoding::Xor, short)
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
    }

    #[test]
    fn truncated_body_fails_lazily_and_fuses() {
        // Header claims 1 sample, body is empty: construction succeeds, iteration fails and fuses.
        let chunk = EncodedChunk::new(ChunkEncoding::Xor, &[0, 1]).unwrap();
        assert_eq!(chunk.num_samples(), 1);
        let mut samples = chunk.samples().unwrap();
        assert_eq!(samples.size_hint(), (0, Some(1)));
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::UnexpectedEof))
        ));
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());

        // Truncated multi-sample body yields earlier samples, then UnexpectedEof, then fuses.
        let (raw, _) = sample_xor_chunk();
        let truncated = &raw[..raw.len() - 1];
        let mut samples = ChunkSamples::new(ChunkEncoding::Xor, truncated).unwrap();
        let mut saw_eof = false;
        for item in samples.by_ref() {
            match item {
                Ok(_) => {}
                Err(err) => {
                    assert!(matches!(err.kind(), ErrorKind::UnexpectedEof));
                    saw_eof = true;
                    break;
                }
            }
        }
        assert!(saw_eof);
        assert_eq!(samples.size_hint(), (0, Some(0)));
        assert!(samples.next().is_none());
        assert!(samples.next().is_none());
    }
}
