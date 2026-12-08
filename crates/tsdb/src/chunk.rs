use crate::ErrorKind;
use std::{borrow::Cow, iter::FusedIterator};

use crate::{Result, Sample, SampleValue, XorSamples};

/// A fallible iterator over any supported Prometheus chunk payload.
///
/// Accepts encoding tag 1 (XOR). The payload includes its sample-count
/// header, but excludes segment framing and CRC32C.
#[derive(Clone, Debug)]
pub struct ChunkSamples<'a> {
    decoder: Decoder<'a>,
}

// One variant per supported encoding family; later encodings add theirs.
#[derive(Clone, Debug)]
enum Decoder<'a> {
    Xor(XorSamples<'a>),
}

impl<'a> ChunkSamples<'a> {
    /// Select a decoder by the chunk's on-disk encoding tag.
    pub fn new(encoding: u8, data: &'a [u8]) -> Result<Self> {
        Self::from_storage(encoding, Cow::Borrowed(data), 0)
    }

    fn from_storage(encoding: u8, data: Cow<'a, [u8]>, offset: usize) -> Result<Self> {
        let decoder = match encoding {
            1 => Decoder::Xor(XorSamples::from_storage(data, offset)?),
            other => return Err(ErrorKind::UnsupportedEncoding(other).into()),
        };
        Ok(Self { decoder })
    }

    /// Detach the remaining decoder state from its borrowed payload.
    /// Already owned payloads are moved without copying.
    pub fn into_owned(self) -> ChunkSamples<'static> {
        let decoder = match self.decoder {
            Decoder::Xor(it) => Decoder::Xor(it.into_owned()),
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
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.decoder {
            Decoder::Xor(it) => it.size_hint(),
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
    /// Encode up to 65,535 scalar samples in nondecreasing timestamp order.
    ///
    /// Equal timestamps and exact floating-point bits are retained. XOR ignores
    /// start timestamps. An empty input produces an empty chunk. Reversed
    /// timestamps and excess samples return errors without producing a partial
    /// chunk.
    pub fn from_float_samples(
        encoding: crate::FloatChunkEncoding,
        samples: impl IntoIterator<Item = Sample<f64>>,
    ) -> Result<EncodedChunk<'static>> {
        let bytes = crate::scalar_chunk::encode(encoding, samples)?;
        let tag = match encoding {
            crate::FloatChunkEncoding::Xor => 1,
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
        usize::from(u16::from_be_bytes([bytes[0], bytes[1]]))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FloatChunkEncoding;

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

    fn collect_floats(iter: ChunkSamples<'_>) -> Vec<(i64, Option<i64>, u64)> {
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
    fn encoded_chunk_new_samples_and_into_owned() {
        let (raw, input) = sample_xor_chunk();
        let expected: Vec<_> = input
            .iter()
            .map(|s| (s.timestamp, s.start_timestamp, s.value.to_bits()))
            .collect();

        let owned_from_borrowed = {
            let borrowed = EncodedChunk::new(1, &raw).unwrap();
            assert_eq!(borrowed.encoding(), 1);
            assert_eq!(borrowed.num_samples(), 3);
            assert_eq!(borrowed.bytes(), raw.as_slice());
            assert_eq!(collect_floats(borrowed.samples().unwrap()), expected);
            borrowed.into_owned()
        };
        drop(raw);
        assert_eq!(owned_from_borrowed.encoding(), 1);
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
            let mut samples = ChunkSamples::new(1, &raw).unwrap();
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
    fn rejects_unsupported_encoding_and_short_headers() {
        for tag in [0u8, 255u8] {
            assert!(matches!(
                EncodedChunk::new(tag, &[0, 0]).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::UnsupportedEncoding(got)) if *got == tag
            ));
            assert!(matches!(
                EncodedChunk::from_bytes(tag, vec![0, 0])
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnsupportedEncoding(got)) if *got == tag
            ));
            assert!(matches!(
                ChunkSamples::new(tag, &[0, 0]).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::UnsupportedEncoding(got)) if *got == tag
            ));
        }

        for short in [&[][..], &[0]] {
            assert!(matches!(
                EncodedChunk::new(1, short).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
            assert!(matches!(
                EncodedChunk::from_bytes(1, short.to_vec())
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
            assert!(matches!(
                ChunkSamples::new(1, short).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
    }

    #[test]
    fn truncated_body_fails_lazily_and_fuses() {
        // Header claims 1 sample, body is empty: construction succeeds, iteration fails and fuses.
        let chunk = EncodedChunk::new(1, &[0, 1]).unwrap();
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
        let mut samples = ChunkSamples::new(1, truncated).unwrap();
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
