//! Eager encoding for the storage series adapter.

use crate::ErrorKind;
use crate::{FloatChunkEncoding, QueryChunk, Result, Sample, SampleChunks, SampleValue};
use std::{iter::FusedIterator, vec::IntoIter};

/// Owned chunks from Prometheus's storage series encoding policy.
///
/// Construction consumes the complete ordered input before exposing any output.
/// An input or encoding error discards all chunks, matching the failure boundary
/// of Go's `NewSeriesToChunkEncoder`. Each chunk contains at most 120 samples;
/// type changes, histogram start-timestamp transitions, resets and incompatible
/// layouts can cut earlier. Histogram layout growth rewrites the active chunk.
///
/// Unlike [`SampleChunks`], this adapter does not cut at a payload byte threshold.
/// It cannot recover physical chunk boundaries from a plain sample stream.
/// Query resource accounting remains the caller's responsibility.
pub struct SeriesChunks {
    chunks: IntoIter<QueryChunk<'static>>,
}

impl SeriesChunks {
    /// Encode a complete series, using XOR for floats without start timestamps.
    ///
    /// Known start timestamps require XOR2. An open XOR2 chunk continues to
    /// accept floats without start timestamps. Equal timestamps are accepted;
    /// reversed timestamps fail construction.
    pub fn new(samples: impl Iterator<Item = Result<Sample<SampleValue>>>) -> Result<Self> {
        Self::with_float_encoding(samples, FloatChunkEncoding::Xor)
    }

    /// Encode a complete series with the chosen default float encoding.
    /// Known start timestamps always require XOR2, regardless of this setting.
    pub fn with_float_encoding(
        samples: impl Iterator<Item = Result<Sample<SampleValue>>>,
        encoding: FloatChunkEncoding,
    ) -> Result<Self> {
        let mut chunks = Vec::new();
        for chunk in SampleChunks::for_series(samples, encoding) {
            let chunk = chunk?;
            chunks
                .try_reserve(1)
                .map_err(|_| ErrorKind::AllocationFailed)?;
            chunks.push(chunk);
        }
        Ok(Self {
            chunks: chunks.into_iter(),
        })
    }
}

impl Iterator for SeriesChunks {
    type Item = QueryChunk<'static>;

    fn next(&mut self) -> Option<Self::Item> {
        self.chunks.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.chunks.size_hint()
    }
}
impl ExactSizeIterator for SeriesChunks {}
impl FusedIterator for SeriesChunks {}
