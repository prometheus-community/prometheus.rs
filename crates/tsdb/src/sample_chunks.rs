//! Streaming chunk construction for composite sample iterables.

use crate::ErrorKind;
use crate::{
    EncodedChunk, Error, FloatChunkEncoding, FloatHistogram, Histogram, QueryChunk, Result, Sample,
    SampleValue, control::QueryContext, encode::BitBytes, histogram_replay::GrowingHistogram,
    scalar_chunk::ScalarChunk,
};
use std::iter::FusedIterator;

enum Active {
    Float(ScalarChunk<BitBytes>),
    Integer(Box<GrowingHistogram<Histogram>>),
    Histogram(Box<GrowingHistogram<FloatHistogram>>),
}
impl Active {
    fn new(value: &SampleValue, st: bool, context: Option<&QueryContext>) -> Result<Self> {
        Ok(match value {
            SampleValue::Float(_) => Self::Float(ScalarChunk::encoded(if st {
                FloatChunkEncoding::Xor2
            } else {
                FloatChunkEncoding::Xor
            })?),
            SampleValue::Histogram(h) => {
                Self::Integer(Box::new(GrowingHistogram::new(st, h.as_ref(), context)?))
            }
            SampleValue::FloatHistogram(h) => {
                Self::Histogram(Box::new(GrowingHistogram::new(st, h.as_ref(), context)?))
            }
        })
    }
    fn same_type(&self, value: &SampleValue) -> bool {
        matches!(
            (self, value),
            (Self::Float(_), SampleValue::Float(_))
                | (Self::Integer(_), SampleValue::Histogram(_))
                | (Self::Histogram(_), SampleValue::FloatHistogram(_))
        )
    }
    fn full(&self) -> bool {
        match self {
            Self::Float(c) => c.len() > 1005,
            Self::Integer(c) => c.len() > 1024 && c.count() > 10,
            Self::Histogram(c) => c.len() > 1024 && c.count() > 10,
        }
    }
    fn bytes(self) -> Vec<u8> {
        match self {
            Self::Float(c) => c.into_bytes(),
            Self::Integer(c) => c.into_bytes(),
            Self::Histogram(c) => c.into_bytes(),
        }
    }
    fn encoding(&self, st: bool) -> u8 {
        match self {
            Self::Float(_) => {
                if st {
                    4
                } else {
                    1
                }
            }
            Self::Integer(_) => {
                if st {
                    5
                } else {
                    2
                }
            }
            Self::Histogram(_) => {
                if st {
                    6
                } else {
                    3
                }
            }
        }
    }
    // Like `GrowingHistogram::append`, `completed` receives a payload
    // completed by this sample even if appending the sample then fails.
    fn append(
        &mut self,
        sample: Sample<SampleValue>,
        completed: &mut Option<Vec<u8>>,
    ) -> Result<()> {
        let Sample {
            timestamp,
            start_timestamp,
            value,
        } = sample;
        match (self, value) {
            (Self::Float(c), SampleValue::Float(value)) => c.append_encoded(Sample {
                timestamp,
                start_timestamp,
                value,
            }),
            (Self::Integer(c), SampleValue::Histogram(value)) => c.append(
                Sample {
                    timestamp,
                    start_timestamp,
                    value: *value,
                },
                completed,
            ),
            (Self::Histogram(c), SampleValue::FloatHistogram(value)) => c.append(
                Sample {
                    timestamp,
                    start_timestamp,
                    value: *value,
                },
                completed,
            ),
            _ => unreachable!("type checked before append"),
        }
    }
}

/// Encode an ordered sample stream into owned chunks using Go's composite-query cuts.
///
/// Changes in value type, the first known start timestamp, payload size, histogram
/// resets and incompatible schemas start new chunks. Histogram layout growth
/// rewrites only the active encoded chunk. This iterator does not retain a vector
/// of all input samples. It consumes one boundary sample ahead of returned output.
///
/// This matches the chunk construction policy for a TSDB composite iterable,
/// not the separate 120-sample storage series adapter. Existing physical chunk
/// boundaries are not available from a plain sample stream.
/// Errors are yielded once and discard the active incomplete chunk. Previously
/// yielded chunks remain valid, and a chunk completed by the sample that fails
/// is yielded before the error. Input errors and reversed timestamps stop input
/// consumption permanently. Query resource controls remain the caller's responsibility.
pub struct SampleChunks<I> {
    samples: I,
    active: Option<Active>,
    start_timestamps: bool,
    min_time: i64,
    max_time: i64,
    previous_time: Option<i64>,
    failed: bool,
    // An error that followed a completed chunk, yielded after that chunk.
    deferred: Option<Error>,
    series_encoding: Option<FloatChunkEncoding>,
    count: usize,
    context: Option<QueryContext>,
}
impl<I: Iterator<Item = Result<Sample<SampleValue>>>> SampleChunks<I> {
    /// Wrap a fallible ordered sample iterator. Equal timestamps are permitted.
    /// Chunk encoding is chosen from sample type and known start timestamps.
    pub fn new(samples: I) -> Self {
        Self {
            samples,
            active: None,
            start_timestamps: false,
            min_time: 0,
            max_time: 0,
            previous_time: None,
            failed: false,
            deferred: None,
            series_encoding: None,
            count: 0,
            context: None,
        }
    }
    pub(crate) fn for_series(samples: I, encoding: FloatChunkEncoding) -> Self {
        Self {
            series_encoding: Some(encoding),
            ..Self::new(samples)
        }
    }
    pub(crate) fn with_context(mut self, context: QueryContext) -> Self {
        self.context = Some(context);
        self
    }
    fn append(&mut self, sample: Sample<SampleValue>) -> Result<Option<QueryChunk<'static>>> {
        if self
            .previous_time
            .is_some_and(|time| sample.timestamp < time)
        {
            return Err(
                ErrorKind::InvalidData("chunk stream timestamps must be nondecreasing").into(),
            );
        }
        self.previous_time = Some(sample.timestamp);
        let has_st = sample.start_timestamp.is_some_and(|st| st != 0);
        let cut = self.active.as_ref().is_none_or(|c| {
            !c.same_type(&sample.value)
                || if self.series_encoding.is_some() {
                    self.count >= 120
                        || if matches!(sample.value, SampleValue::Float(_)) {
                            !self.start_timestamps && has_st
                        } else {
                            self.start_timestamps != has_st
                        }
                } else {
                    (!self.start_timestamps && has_st) || c.full()
                }
        });
        let mut output = None;
        if cut {
            output = self.finish()?;
            self.start_timestamps = has_st
                || (matches!(sample.value, SampleValue::Float(_))
                    && self.series_encoding == Some(FloatChunkEncoding::Xor2));
            match Active::new(&sample.value, self.start_timestamps, self.context.as_ref()) {
                Ok(active) => self.active = Some(active),
                Err(error) => return self.defer(output, error),
            }
            self.min_time = sample.timestamp;
            self.count = 0;
        }
        let time = sample.timestamp;
        let active = self.active.as_mut().expect("active encoder");
        let mut completed = None;
        let appended = active.append(sample, &mut completed);
        if let Some(bytes) = completed {
            match EncodedChunk::from_bytes(active.encoding(self.start_timestamps), bytes) {
                Ok(chunk) => {
                    output = Some(QueryChunk {
                        min_time: self.min_time,
                        max_time: self.max_time,
                        chunk,
                    })
                }
                Err(error) => return self.defer(output, error),
            }
            self.min_time = time;
            self.count = 0;
        }
        if let Err(error) = appended {
            return self.defer(output, error);
        }
        self.max_time = time;
        self.count += 1;
        Ok(output)
    }
    // Yield a chunk completed before `error` first, then the error.
    fn defer(
        &mut self,
        output: Option<QueryChunk<'static>>,
        error: Error,
    ) -> Result<Option<QueryChunk<'static>>> {
        if output.is_none() {
            return Err(error);
        }
        self.deferred = Some(error);
        Ok(output)
    }
    fn finish(&mut self) -> Result<Option<QueryChunk<'static>>> {
        self.active
            .take()
            .map(|active| {
                let encoding = active.encoding(self.start_timestamps);
                Ok(QueryChunk {
                    min_time: self.min_time,
                    max_time: self.max_time,
                    chunk: EncodedChunk::from_bytes(encoding, active.bytes())?,
                })
            })
            .transpose()
    }
}
impl<I: Iterator<Item = Result<Sample<SampleValue>>>> Iterator for SampleChunks<I> {
    type Item = Result<QueryChunk<'static>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if let Some(error) = self.deferred.take() {
            self.failed = true;
            self.active = None;
            return Some(Err(error));
        }
        loop {
            let next = match self.samples.next() {
                Some(sample) => sample.and_then(|s| self.append(s)),
                None => {
                    self.failed = true;
                    self.finish()
                }
            };
            match next {
                Ok(Some(chunk)) => return Some(Ok(chunk)),
                Ok(None) if self.failed => return None,
                Ok(None) => {}
                Err(error) => {
                    self.failed = true;
                    self.active = None;
                    return Some(Err(error));
                }
            }
        }
    }
}
impl<I: Iterator<Item = Result<Sample<SampleValue>>>> FusedIterator for SampleChunks<I> {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Span;

    #[test]
    fn active_encoder_boxes_histogram_variants_to_stay_compact() {
        assert!(std::mem::size_of::<Active>() < std::mem::size_of::<GrowingHistogram<Histogram>>());
        assert!(
            std::mem::size_of::<Active>() < std::mem::size_of::<GrowingHistogram<FloatHistogram>>()
        );
    }

    fn float(timestamp: i64) -> Result<Sample<SampleValue>> {
        Ok(Sample {
            timestamp,
            start_timestamp: None,
            value: SampleValue::Float(1.0),
        })
    }

    #[test]
    fn a_chunk_completed_by_a_failing_sample_is_yielded_first() {
        // Two buckets declared and one given: the histogram is rejected.
        let invalid = Histogram {
            schema: 0,
            count: 1,
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![1],
            ..Histogram::default()
        };
        let samples = vec![
            float(1),
            float(2),
            Ok(Sample {
                timestamp: 3,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::new(invalid)),
            }),
            float(4),
        ];
        let mut chunks = SampleChunks::new(samples.into_iter());
        let first = chunks.next().unwrap().unwrap();
        assert_eq!(
            (first.min_time, first.max_time, first.chunk.num_samples()),
            (1, 2, 2)
        );
        assert!(chunks.next().unwrap().is_err());
        assert!(chunks.next().is_none());
    }
}
