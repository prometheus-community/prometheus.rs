//! Lazy encoded chunk queries over immutable blocks.

use crate::ErrorKind;
use std::{iter::FusedIterator, ops::Range};

use crate::{
    Block, ChunkMeta, EncodedChunk, FloatChunkEncoding, Result, Sample, SampleValue, SeriesRef,
    block::ChunkIter, control::QueryContext, tombstones::QueryIntervals,
};

/// One encoded query result with inclusive millisecond bounds.
///
/// Unfiltered chunks preserve the stored payload and index bounds. Filtering
/// returns an owned payload with bounds taken from its surviving samples.
/// No disk reference is attached because recoded chunks have no disk location.
#[derive(Clone, Debug)]
pub struct QueryChunk<'a> {
    /// First timestamp, inclusive.
    pub min_time: i64,
    /// Last timestamp, inclusive.
    pub max_time: i64,
    /// Encoded payload; recoded single chunks retain their source encoding.
    pub chunk: EncodedChunk<'a>,
}

/// Lazy, fallible encoded chunks from one block series.
///
/// Holds chunk metadata and processes at most one payload at a time. Unfiltered
/// mapped payloads borrow the mapping; filtered payloads are owned. Errors are
/// emitted once. Output retained by the caller is outside query memory limits.
pub struct Chunks<'a> {
    query_intervals: Option<Box<QueryIntervals>>,
    // This series' canonical intervals, looked up once rather than per sample.
    tombstones: Option<&'a crate::tombstones::IntervalSet>,
    block: &'a Block,
    range: Range<i64>,
    disable_trimming: bool,
    chunks: ChunkIter,
    context: Option<QueryContext>,
    failed: bool,
    count_samples: bool,
}

impl Block {
    /// Iterate encoded chunks, applying tombstones and the half-open time range.
    ///
    /// Only affected chunks are decoded and re-encoded. Others preserve their
    /// exact bytes, including reserved histogram resolutions and reset headers.
    /// Chunk I/O and decoding are lazy; an error ends iteration permanently.
    pub fn chunks(&self, reference: SeriesRef, range: Range<i64>) -> Result<Chunks<'_>> {
        self.chunks_with_context(reference, range, false, None)
    }

    pub(crate) fn chunks_with_context(
        &self,
        reference: SeriesRef,
        range: Range<i64>,
        disable_trimming: bool,
        context: Option<QueryContext>,
    ) -> Result<Chunks<'_>> {
        if let Some(context) = &context {
            context.check()?;
        }
        let metadata_memory = context
            .as_ref()
            .map(|c| c.reserve(self.index().series_memory_bound(reference)?))
            .transpose()?;
        let series = self.index().series_by_ref(reference)?;
        self.chunks_for_selected(
            reference,
            ChunkIter::owned(series.chunks, metadata_memory),
            range,
            disable_trimming,
            context,
        )
    }

    /// Like [`Self::chunks_with_context`] for a series whose chunk metadata was
    /// already decoded during selection, avoiding a second index decode.
    pub(crate) fn chunks_for_selected(
        &self,
        reference: SeriesRef,
        chunks: ChunkIter,
        range: Range<i64>,
        disable_trimming: bool,
        context: Option<QueryContext>,
    ) -> Result<Chunks<'_>> {
        if let Some(context) = &context {
            context.check()?;
        }
        let query_intervals = self.tombstones().query_intervals(
            reference,
            chunks.as_slice(),
            &range,
            disable_trimming,
            context.as_ref(),
        )?;
        Ok(Chunks {
            tombstones: self.tombstones().intervals(reference),
            query_intervals,
            block: self,
            range,
            disable_trimming,
            chunks,
            context,
            failed: false,
            count_samples: true,
        })
    }
}

impl<'a> Chunks<'a> {
    pub(crate) fn uncounted(mut self) -> Self {
        self.count_samples = false;
        self
    }
    fn stop(&mut self) {
        self.failed = true;
        self.chunks = ChunkIter::empty();
        self.query_intervals = None;
    }

    fn populate(&mut self, meta: ChunkMeta) -> Result<Option<QueryChunk<'a>>> {
        let affected = if let Some(intervals) = &mut self.query_intervals {
            intervals.set_chunk(&meta, self.context.as_ref())?;
            intervals.affected()
        } else {
            // The series' intervals were borrowed once, without a map lookup.
            // They are canonical here, sorted and disjoint: the first one
            // ending at or after the chunk start is the only candidate.
            (!self.disable_trimming
                && (meta.min_time < self.range.start || meta.max_time >= self.range.end))
                || self.tombstones.is_some_and(|intervals| {
                    let all = intervals.as_slice();
                    let first = all.partition_point(|interval| *interval.end() < meta.min_time);
                    all.get(first)
                        .is_some_and(|interval| *interval.start() <= meta.max_time)
                })
        };
        let (chunk, _decoder_memory) =
            self.block
                .read_encoded_chunk(meta.reference, self.context.as_ref(), affected)?;
        let output = if affected {
            let _encoding_memory = self
                .context
                .as_ref()
                .map(|c| {
                    c.reserve(recode_allowance(
                        chunk.encoding(),
                        chunk.bytes().len(),
                        chunk.num_samples(),
                    )?)
                })
                .transpose()?;
            let encoding = chunk.encoding();
            // Deadline polling, see `QueryContext::check_polled`.
            let mut poll = 0u8;
            let samples = chunk.into_samples()?.filter_map(|sample| {
                let sample = match sample.and_then(|s| {
                    if let Some(c) = &self.context {
                        c.check_polled(&mut poll)?;
                    }
                    Ok(s)
                }) {
                    Ok(s) => s,
                    Err(error) => return Some(Err(error)),
                };
                let deleted = if let Some(intervals) = &mut self.query_intervals {
                    intervals.deleted(sample.timestamp)
                } else {
                    Block::deleted_in_chunk(
                        self.tombstones,
                        (meta.min_time, meta.max_time),
                        &self.range,
                        self.disable_trimming,
                        sample.timestamp,
                    )
                };
                if deleted {
                    return None;
                }
                Some(Ok(sample))
            });
            let Some(output) = encode_query_samples(encoding, samples)? else {
                return Ok(None);
            };
            output
        } else {
            QueryChunk {
                min_time: meta.min_time,
                max_time: meta.max_time,
                chunk,
            }
        };
        if let Some(context) = &self.context {
            if let Some(limit) = context.max_chunk_bytes()
                && output.chunk.bytes().len() > limit
            {
                return Err(ErrorKind::LimitExceeded {
                    resource: "chunk bytes",
                    limit,
                }
                .into());
            }
            // Charge a complete chunk atomically, including on the zero-decode path.
            if self.count_samples {
                context.samples(output.chunk.num_samples())?;
            }
        }
        Ok(Some(output))
    }
}

/// Working memory charged before re-encoding a decoded chunk of `length`
/// encoded bytes holding `samples` samples, on top of its decoder workspace.
///
/// Allows for geometric output growth and timestamp/control fields, and for
/// histograms two histogram values and encoder bucket state, which scale with
/// the payload. Scalar values hold no heap memory, and a scalar sample encodes
/// in at most 30 bytes, so scalars are not charged per payload byte.
pub(crate) fn recode_allowance(encoding: u8, length: usize, samples: usize) -> Result<usize> {
    let values = if matches!(encoding, 1 | 4) {
        Some(0)
    } else {
        length.checked_mul(512)
    };
    values
        .and_then(|n| n.checked_add(samples.checked_mul(128)?))
        .and_then(|n| n.checked_add(8192))
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
}

pub(crate) fn encode_query_samples(
    encoding: u8,
    samples: impl Iterator<Item = Result<Sample<SampleValue>>>,
) -> Result<Option<QueryChunk<'static>>> {
    let mut bounds = None;
    let samples = samples.map(|sample| {
        let sample = sample?;
        let times = bounds.get_or_insert((sample.timestamp, sample.timestamp));
        times.1 = sample.timestamp;
        Ok(sample)
    });
    let bytes = match encoding {
        1 | 4 => crate::scalar_chunk::encode_fallible(
            if encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            },
            typed(samples, |value| match value {
                SampleValue::Float(v) => Ok(v),
                _ => Err(ErrorKind::InvalidData("chunk value type changed").into()),
            }),
        )?,
        2 | 5 => crate::histogram_replay::encode_integer_stream(
            typed(samples, |value| match value {
                SampleValue::Histogram(v) => Ok(*v),
                _ => Err(ErrorKind::InvalidData("chunk value type changed").into()),
            }),
            encoding == 5,
        )?,
        3 | 6 => crate::histogram_replay::encode_float_stream(
            typed(samples, |value| match value {
                SampleValue::FloatHistogram(v) => Ok(*v),
                _ => Err(ErrorKind::InvalidData("chunk value type changed").into()),
            }),
            encoding == 6,
        )?,
        _ => unreachable!("validated encoding"),
    };
    let Some((min_time, max_time)) = bounds else {
        return Ok(None);
    };
    Ok(Some(QueryChunk {
        min_time,
        max_time,
        chunk: EncodedChunk::from_bytes(encoding, bytes)?,
    }))
}

fn typed<T>(
    samples: impl Iterator<Item = Result<Sample<SampleValue>>>,
    convert: fn(SampleValue) -> Result<T>,
) -> impl Iterator<Item = Result<Sample<T>>> {
    samples.map(move |s| {
        let s = s?;
        Ok(Sample {
            timestamp: s.timestamp,
            start_timestamp: s.start_timestamp,
            value: convert(s.value)?,
        })
    })
}

impl<'a> Iterator for Chunks<'a> {
    type Item = Result<QueryChunk<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            let result = (|| {
                if let Some(context) = &self.context {
                    context.check()?;
                }
                let Some(meta) = self.chunks.next() else {
                    return Ok(None);
                };
                // `Block::chunk_overlaps`, using the series' intervals looked
                // up once instead of the block's map per chunk.
                if meta.max_time < self.range.start
                    || meta.min_time >= self.range.end
                    || self
                        .tombstones
                        .is_some_and(|i| i.covers(meta.min_time, meta.max_time))
                {
                    return Ok(Some(None));
                }
                self.populate(meta).map(Some)
            })();
            match result {
                Ok(Some(Some(chunk))) => return Some(Ok(chunk)),
                Ok(Some(None)) => continue,
                Ok(None) => {
                    self.stop();
                    return None;
                }
                Err(error) => {
                    self.stop();
                    return Some(Err(error));
                }
            }
        }
    }
}

impl FusedIterator for Chunks<'_> {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueryOptions;
    use std::path::Path;

    #[test]
    fn trimming_scalar_chunks_does_not_charge_per_payload_byte() -> Result<()> {
        let block =
            Block::open(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/xor"))?;
        let (reference, meta, length, samples) = block
            .index()
            .series()
            .find_map(|series| {
                let series = series.unwrap();
                let meta = series.chunks[0];
                let chunk = block.chunk(meta.reference).unwrap();
                if !block.tombstones().get(series.reference).is_empty()
                    || !matches!(chunk.encoding(), 1 | 4)
                    || chunk.num_samples() < 3
                {
                    return None;
                }
                Some((
                    series.reference,
                    meta,
                    chunk.bytes().len(),
                    chunk.num_samples(),
                ))
            })
            .unwrap();
        // Trimming both ends re-encodes the middle samples.
        let range = meta.min_time + 1..meta.max_time;
        let measure = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(usize::MAX),
            ..Default::default()
        });
        let chunks =
            block.chunks_with_context(reference, range.clone(), false, Some(measure.clone()))?;
        let metadata = measure.reserved();
        drop(chunks);
        // Metadata, the decoder workspace and the recoding allowance, with
        // room to spare far below the former 512 bytes per payload byte.
        let limit = metadata + (2 * length + 4096) + (128 * samples + 8192) + 64 * length;
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(limit),
            ..Default::default()
        });
        let output = block
            .chunks_with_context(reference, range, false, Some(context.clone()))?
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(output.len(), 1);
        assert!(output[0].chunk.num_samples() < samples);
        assert_eq!(context.reserved(), 0);
        Ok(())
    }
}
