use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::{HistogramSamples, Result, Sample, SampleValue, Xor2Samples, XorSamples};

/// A fallible iterator over any supported Prometheus chunk payload.
///
/// Accepts encoding tags 1 (XOR), 2 (integer histogram), 4 (XOR2) and 5
/// (integer histogram with start timestamps). The payload includes its
/// sample-count header, but excludes segment framing and CRC32C.
#[derive(Clone, Debug)]
pub struct ChunkSamples<'a> {
    decoder: Decoder<'a>,
}

// One variant per supported encoding family. Histogram decoders are boxed:
// inline, they would make every scalar decoder several times larger, and
// scalar chunks are the common case.
#[derive(Clone, Debug)]
enum Decoder<'a> {
    Xor(XorSamples<'a>),
    Xor2(Xor2Samples<'a>),
    Histogram(Box<HistogramSamples<'a>>),
}

impl<'a> ChunkSamples<'a> {
    /// Select a decoder by the chunk's on-disk encoding tag.
    pub fn new(encoding: u8, data: &'a [u8]) -> Result<Self> {
        Self::from_storage(encoding, Cow::Borrowed(data), 0)
    }

    fn from_storage(encoding: u8, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let decoder = match encoding {
            1 => Decoder::Xor(XorSamples::from_storage(data, offset)?),
            2 => Decoder::Histogram(Box::new(HistogramSamples::from_storage(
                data, offset, false,
            )?)),
            4 => Decoder::Xor2(Xor2Samples::from_storage(data, offset)?),
            5 => Decoder::Histogram(Box::new(HistogramSamples::from_storage(
                data, offset, true,
            )?)),
            other => return Err(ErrorKind::UnsupportedEncoding(other).into()),
        };
        Ok(Self { decoder })
    }

    /// Detach the remaining decoder state from its borrowed payload.
    /// Already owned payloads are moved without copying.
    pub fn into_owned(self) -> ChunkSamples<'static> {
        let decoder = match self.decoder {
            Decoder::Xor(it) => Decoder::Xor(it.into_owned()),
            Decoder::Xor2(it) => Decoder::Xor2(it.into_owned()),
            Decoder::Histogram(it) => Decoder::Histogram(Box::new(it.into_owned())),
        };
        ChunkSamples { decoder }
    }
}

impl Iterator for ChunkSamples<'_> {
    type Item = Result<Sample<SampleValue>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.decoder {
            Decoder::Xor(it) => Some(it.next()?.map(|sample| sample.map(SampleValue::Float))),
            Decoder::Xor2(it) => Some(it.next()?.map(|sample| sample.map(SampleValue::Float))),
            Decoder::Histogram(it) => Some(
                it.next()?
                    .map(|sample| sample.map(|value| SampleValue::Histogram(Box::new(value)))),
            ),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.decoder {
            Decoder::Xor(it) => it.size_hint(),
            Decoder::Xor2(it) => it.size_hint(),
            Decoder::Histogram(it) => it.size_hint(),
        }
    }
}

impl FusedIterator for ChunkSamples<'_> {}

/// An immutable encoded chunk, including its sample header but excluding segment framing.
///
/// The chunk either borrows or owns its bytes.
#[derive(Clone, Debug)]
pub struct EncodedChunk<'a> {
    encoding: u8,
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
            if with_start_timestamps { 5 } else { 2 },
            crate::histogram_encode::encode_integer(samples, with_start_timestamps)?,
        )
    }

    /// Encode up to 65,535 scalar samples in nondecreasing timestamp order.
    ///
    /// Equal timestamps and exact floating-point bits are retained. XOR ignores
    /// start timestamps; XOR2 stores them, treating zero as unknown. An empty input produces an empty chunk. Reversed
    /// timestamps and excess samples return errors without producing a partial
    /// chunk.
    pub fn from_float_samples(
        encoding: crate::FloatChunkEncoding,
        samples: impl IntoIterator<Item = Sample<f64>>,
    ) -> Result<EncodedChunk<'static>> {
        let bytes = crate::scalar_chunk::encode(encoding, samples)?;
        let tag = match encoding {
            crate::FloatChunkEncoding::Xor => 1,
            crate::FloatChunkEncoding::Xor2 => 4,
        };
        EncodedChunk::from_bytes(tag, bytes)
    }

    /// Borrow a standalone payload, validating its encoding and sample header.
    /// No segment checksum is available; sample bodies are validated lazily.
    pub fn new(encoding: u8, data: &'a [u8]) -> Result<Self> {
        Self::from_storage(encoding, Cow::Borrowed(data), 0)
    }

    /// Own a standalone payload without copying it, validating its sample header.
    pub fn from_bytes(encoding: u8, data: Vec<u8>) -> Result<EncodedChunk<'static>> {
        EncodedChunk::from_storage(encoding, Cow::Owned(data), 0)
    }

    fn from_storage(encoding: u8, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let header_length = match encoding {
            1 => 2,
            2 | 4 | 5 => 3,
            other => return Err(ErrorKind::UnsupportedEncoding(other).into()),
        };
        data.get(offset..)
            .and_then(|bytes| bytes.get(..header_length))
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
        Ok(Self {
            encoding,
            data,
            offset,
        })
    }

    /// Return the Prometheus wire encoding tag.
    pub fn encoding(&self) -> u8 {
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
        // Encoding 5 keeps the counter-reset hint in the top two bits.
        usize::from(if self.encoding == 5 {
            count & 0x3fff
        } else {
            count
        })
    }

    /// Decode independently while borrowing this chunk's bytes.
    pub fn samples(&self) -> Result<ChunkSamples<'_>> {
        ChunkSamples::new(self.encoding, self.bytes())
    }

    /// Consume this chunk and move its storage into a decoder without copying.
    pub fn into_samples(self) -> Result<ChunkSamples<'a>> {
        ChunkSamples::from_storage(self.encoding, self.data, self.offset)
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
