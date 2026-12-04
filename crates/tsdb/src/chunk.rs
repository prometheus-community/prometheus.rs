use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::{
    FloatHistogram, FloatHistogramSamples, Histogram, HistogramSamples, Result, Sample,
    SampleValue, ValueType, Xor2Samples, XorSamples, sample::Position,
};

/// A fallible iterator over any supported Prometheus chunk payload.
///
/// Accepts encoding tags 1 through 6: XOR, integer histogram, float histogram,
/// XOR2, integer histogram with ST, and float histogram with ST. The payload
/// includes its sample-count header, but excludes segment framing and CRC32C.
/// Use [`crate::Block`] when segment checksum validation is required.
#[derive(Clone, Debug)]
pub struct ChunkSamples<'a> {
    decoder: Decoder<'a>,
    float_histograms: bool,
    // Timestamp and start timestamp of the last histogram step; float
    // decoders keep their own.
    histogram: (i64, Option<i64>),
}

// Histogram decoders are boxed: inline, they would make every scalar decoder
// several times larger, and scalar chunks are the common case.
#[derive(Clone, Debug)]
enum Decoder<'a> {
    Xor(XorSamples<'a>),
    Xor2(Xor2Samples<'a>),
    Histogram(Box<HistogramSamples<'a>>),
    FloatHistogram(Box<FloatHistogramSamples<'a>>),
}

impl<'a> ChunkSamples<'a> {
    /// Select a decoder by the chunk's on-disk encoding tag.
    pub fn new(encoding: u8, data: &'a [u8]) -> Result<Self> {
        Self::from_storage(encoding, Cow::Borrowed(data), 0)
    }

    pub(crate) fn from_storage(encoding: u8, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let decoder = match encoding {
            1 => Decoder::Xor(XorSamples::from_storage(data, offset)?),
            2 => Decoder::Histogram(Box::new(HistogramSamples::from_storage(
                data, offset, false,
            )?)),
            3 => Decoder::FloatHistogram(Box::new(FloatHistogramSamples::from_storage(
                data, offset, false,
            )?)),
            4 => Decoder::Xor2(Xor2Samples::from_storage(data, offset)?),
            5 => Decoder::Histogram(Box::new(HistogramSamples::from_storage(
                data, offset, true,
            )?)),
            6 => Decoder::FloatHistogram(Box::new(FloatHistogramSamples::from_storage(
                data, offset, true,
            )?)),
            other => return Err(ErrorKind::UnsupportedEncoding(other).into()),
        };
        Ok(Self {
            decoder,
            float_histograms: false,
            histogram: (0, None),
        })
    }

    /// Decode scalars and floating-point histograms, converting integer chunks.
    /// Conversion precedes reserved-schema reduction and leaves scalars unchanged.
    pub fn with_float_histograms(encoding: u8, data: &'a [u8]) -> Result<Self> {
        Ok(Self::new(encoding, data)?.project_float_histograms(true))
    }

    pub(crate) fn project_float_histograms(mut self, enabled: bool) -> Self {
        self.float_histograms = enabled;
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
            histogram: self.histogram,
        }
    }
}

impl ChunkSamples<'_> {
    /// Advance one sample, decoding histogram state without building a value.
    /// Advance one sample, keeping it in decoder state; the `current_*`
    /// accessors read it without building a sample or position.
    #[inline]
    pub(crate) fn step(&mut self) -> Option<Result<ValueType>> {
        match &mut self.decoder {
            Decoder::Xor(it) => Some(it.step()?.map(|()| ValueType::Float)),
            Decoder::Xor2(it) => Some(it.step()?.map(|()| ValueType::Float)),
            Decoder::Histogram(it) => Some(it.advance()?.map(|current| {
                self.histogram = current;
                if self.float_histograms {
                    ValueType::FloatHistogram
                } else {
                    ValueType::Histogram
                }
            })),
            Decoder::FloatHistogram(it) => Some(it.advance()?.map(|current| {
                self.histogram = current;
                ValueType::FloatHistogram
            })),
        }
    }

    /// Advance to the first sample at or after `min`, as repeated `step` calls
    /// do. Scalar decoders loop without dispatching per sample.
    #[inline]
    pub(crate) fn step_from(&mut self, min: i64) -> Option<Result<ValueType>> {
        match &mut self.decoder {
            Decoder::Xor(it) => loop {
                if let Err(error) = it.step()? {
                    return Some(Err(error));
                }
                if it.current_timestamp() >= min {
                    return Some(Ok(ValueType::Float));
                }
            },
            Decoder::Xor2(it) => loop {
                if let Err(error) = it.step()? {
                    return Some(Err(error));
                }
                if it.current_timestamp() >= min {
                    return Some(Ok(ValueType::Float));
                }
            },
            Decoder::Histogram(_) | Decoder::FloatHistogram(_) => {}
        }
        loop {
            match self.step()? {
                Ok(kind) if self.current_timestamp() >= min => return Some(Ok(kind)),
                Ok(_) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    }

    #[inline]
    pub(crate) fn current_timestamp(&self) -> i64 {
        match &self.decoder {
            Decoder::Xor(it) => it.current_timestamp(),
            Decoder::Xor2(it) => it.current_timestamp(),
            _ => self.histogram.0,
        }
    }

    #[inline]
    pub(crate) fn current_start(&self) -> Option<i64> {
        match &self.decoder {
            Decoder::Xor(_) => None,
            Decoder::Xor2(it) => it.current_start(),
            _ => self.histogram.1,
        }
    }

    #[inline]
    pub(crate) fn current_float(&self) -> f64 {
        match &self.decoder {
            Decoder::Xor(it) => it.current_value(),
            Decoder::Xor2(it) => it.current_value(),
            _ => 0.0,
        }
    }

    /// Advance one sample, decoding histogram state without building a value.
    #[inline]
    pub(crate) fn advance(&mut self) -> Option<Result<Position>> {
        Some(self.step()?.map(|kind| Position {
            timestamp: self.current_timestamp(),
            start_timestamp: self.current_start(),
            kind,
            float: self.current_float(),
        }))
    }

    /// Write the last advanced integer histogram into a reused value.
    /// A failure ends iteration, as a decode error does.
    pub(crate) fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        match &mut self.decoder {
            Decoder::Histogram(it) if !self.float_histograms => {
                it.write_histogram(into).inspect_err(|_| it.exhaust())
            }
            _ => Err(ErrorKind::InvalidData("current sample is not an integer histogram").into()),
        }
    }

    /// Write the last advanced histogram as floats into a reused value.
    /// A failure ends iteration, as a decode error does.
    pub(crate) fn write_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        match &mut self.decoder {
            Decoder::Histogram(it) if self.float_histograms => {
                it.write_float_histogram(into).inspect_err(|_| it.exhaust())
            }
            Decoder::FloatHistogram(it) => {
                it.write_float_histogram(into).inspect_err(|_| it.exhaust())
            }
            _ => Err(ErrorKind::InvalidData("current sample is not a float histogram").into()),
        }
    }

    /// Build the owned sample at an advanced position.
    #[inline]
    pub(crate) fn materialize(&mut self, position: Position) -> Result<Sample<SampleValue>> {
        let value = match position.kind {
            ValueType::Float => SampleValue::Float(position.float),
            ValueType::Histogram => {
                let mut value = Box::<Histogram>::default();
                self.write_histogram(&mut value)?;
                SampleValue::Histogram(value)
            }
            ValueType::FloatHistogram => {
                let mut value = Box::<FloatHistogram>::default();
                self.write_float_histogram(&mut value)?;
                SampleValue::FloatHistogram(value)
            }
        };
        Ok(Sample {
            timestamp: position.timestamp,
            start_timestamp: position.start_timestamp,
            value,
        })
    }
}

impl Iterator for ChunkSamples<'_> {
    type Item = Result<Sample<SampleValue>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        Some(match self.advance()? {
            Ok(position) => self.materialize(position),
            Err(error) => Err(error),
        })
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
/// Buffered block reads own their bytes; mapped reads borrow the block's mapping.
/// Access preserves encoded resolutions and reset headers, including data that
/// sample iterators project. Tombstones and query ranges do not modify these bytes.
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
    /// With start timestamps, capacity is 16,383 samples; otherwise it is 65,535.
    /// Disabling start timestamps omits them. Empty input produces an empty chunk.
    pub fn from_histogram_samples(
        samples: &[crate::Sample<crate::Histogram>],
        with_start_timestamps: bool,
    ) -> Result<EncodedChunk<'static>> {
        EncodedChunk::from_bytes(
            if with_start_timestamps { 5 } else { 2 },
            crate::histogram_replay::encode_integer(samples, with_start_timestamps)?,
        )
    }

    /// Encode one floating-point histogram chunk with append-only semantics.
    ///
    /// Uses the same layout, timestamp and capacity rules as
    /// [`Self::from_histogram_samples`], preserving floating-point count bits.
    pub fn from_float_histogram_samples(
        samples: &[crate::Sample<crate::FloatHistogram>],
        with_start_timestamps: bool,
    ) -> Result<EncodedChunk<'static>> {
        EncodedChunk::from_bytes(
            if with_start_timestamps { 6 } else { 3 },
            crate::histogram_replay::encode_float(samples, with_start_timestamps)?,
        )
    }

    /// Encode up to 65,535 scalar samples in nondecreasing timestamp order.
    ///
    /// Equal timestamps and exact floating-point bits are retained. XOR ignores
    /// start timestamps; XOR2 stores them, treating zero as unknown. An empty
    /// input produces an empty chunk. Reversed timestamps and excess samples
    /// return errors without producing a partial chunk.
    pub fn from_float_samples(
        encoding: crate::FloatChunkEncoding,
        samples: impl IntoIterator<Item = crate::Sample<f64>>,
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

    /// Heap bytes an owned payload holds, its spare capacity included;
    /// borrowed payloads hold none.
    pub(crate) fn heap_bytes(&self) -> usize {
        match &self.data {
            Cow::Owned(data) => data.capacity(),
            Cow::Borrowed(_) => 0,
        }
    }

    pub(crate) fn from_storage(encoding: u8, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let header_length = match encoding {
            1 => 2,
            2..=6 => 3,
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

    /// Return the Prometheus wire encoding tag, from 1 through 6.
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
        usize::from(if matches!(self.encoding, 5 | 6) {
            count & 0x3fff
        } else {
            count
        })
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
        Ok(self.into_samples()?.project_float_histograms(true))
    }

    /// Detach borrowed bytes from the block; already owned storage is moved.
    pub fn into_owned(self) -> EncodedChunk<'static> {
        EncodedChunk {
            encoding: self.encoding,
            data: Cow::Owned(self.data.into_owned()),
            offset: self.offset,
        }
    }
}
