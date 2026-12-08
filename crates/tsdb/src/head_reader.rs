//! Physical chunks in an immutable, replayed head snapshot.

use std::ops::{Range, RangeInclusive};

use crate::{
    EncodedChunk, FloatChunkEncoding, FloatHistogram, HeadChunkRef, Histogram, Label, Result,
    Sample,
    head::{HeadChunk, HeadSample, HeadSeries, HeadSnapshot, HeadValue, ReplayedChunk},
};

/// Low-level access to the physical chunks retained in the head snapshot.
///
/// Includes persisted head chunks and reconstructed WAL/WBL chunks. This view
/// does not filter tombstones, clip ranges, merge overlaps or deduplicate samples.
/// Use [`crate::Tsdb::querier`] for sample queries or [`Self::chunk_querier`]
/// for encoded head queries with clipping, tombstones and resource limits.
#[derive(Clone, Copy, Debug)]
pub struct HeadReader<'a> {
    pub(crate) head: &'a HeadSnapshot,
}

impl<'a> HeadReader<'a> {
    /// Borrow the head index, preserving canonical series and chunk references.
    pub fn index(self) -> crate::HeadIndexReader<'a> {
        crate::HeadIndexReader::new(self.head)
    }

    /// Resolve physical chunk references from this immutable head snapshot.
    pub fn chunks(self) -> HeadChunkReader<'a> {
        HeadChunkReader {
            head: self.head,
            range: None,
        }
    }

    /// Iterate retained series in label order, including series with no chunks.
    pub fn series(self) -> impl ExactSizeIterator<Item = HeadSeriesView<'a>> + DoubleEndedIterator {
        HeadSeriesIter(self.head.series.iter())
    }
}

struct HeadSeriesIter<'a>(crate::head::SeriesSetIter<'a>);

impl<'a> Iterator for HeadSeriesIter<'a> {
    type Item = HeadSeriesView<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|series| HeadSeriesView { series })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        self.0.nth(n).map(|series| HeadSeriesView { series })
    }

    fn fold<B, F>(self, init: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        self.0
            .fold(init, |acc, series| f(acc, HeadSeriesView { series }))
    }
}

impl DoubleEndedIterator for HeadSeriesIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.0.next_back().map(|series| HeadSeriesView { series })
    }

    fn nth_back(&mut self, n: usize) -> Option<Self::Item> {
        self.0.nth_back(n).map(|series| HeadSeriesView { series })
    }

    fn rfold<B, F>(self, init: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        self.0
            .rfold(init, |acc, series| f(acc, HeadSeriesView { series }))
    }
}

impl ExactSizeIterator for HeadSeriesIter<'_> {
    fn len(&self) -> usize {
        self.0.len()
    }
}

impl std::iter::FusedIterator for HeadSeriesIter<'_> {}

/// Reference lookup for whole in-order and sealed out-of-order head chunks.
///
/// Reader ranges reject disjoint in-order chunks without clipping their samples.
/// Sealed OOO chunks ignore the range, matching Go's low-level head reader.
/// Active OOO runs remain accessible through [`HeadSeriesView::chunks`], but
/// have no resolvable physical reference here. Tombstones and query resource
/// limits are not applied.
#[derive(Clone, Copy, Debug)]
pub struct HeadChunkReader<'a> {
    head: &'a HeadSnapshot,
    range: Option<RangeBounds>,
}

#[derive(Clone, Copy, Debug)]
struct RangeBounds {
    start: i64,
    end: i64,
}

impl<'a> HeadChunkReader<'a> {
    /// Set a half-open eligibility window for in-order physical chunks.
    /// Empty and reversed windows use Go's closed-interval comparisons with
    /// `maxt = end - 1`, so a straddling chunk remains eligible; OOO lookup ignores it.
    pub fn with_range(self, range: Range<i64>) -> Result<Self> {
        Ok(Self {
            head: self.head,
            range: Some(RangeBounds {
                start: range.start,
                end: range.end,
            }),
        })
    }

    /// Resolve a canonical packed reference, without allocating or encoding.
    ///
    /// Return `None` for missing series/chunks, active OOO chunks, or disjoint
    /// in-order chunks. Returned views contain the complete physical payload.
    pub fn chunk(self, reference: HeadChunkRef) -> Option<HeadChunkView<'a>> {
        let series = crate::HeadIndexReader::new(self.head)
            .series(reference.series())?
            .physical()
            .series;
        // Replay keeps persisted OOO chunks before persisted in-order chunks.
        let ooo = series.chunks.partition_point(|chunk| chunk.out_of_order);
        let position = reference.chunk_id() as usize;
        let source = if reference.is_out_of_order() {
            if position < ooo {
                Source::Persisted(&series.chunks[position])
            } else {
                let chunk = series.out_of_order_chunks.get(position - ooo)?;
                if chunk.start >= series.out_of_order_active_start {
                    return None;
                }
                Source::Replayed(chunk, &series.out_of_order, true)
            }
        } else {
            let disk = series.chunks.len() - ooo;
            if position < disk {
                Source::Persisted(&series.chunks[ooo + position])
            } else {
                Source::Replayed(
                    series.in_order_chunks.get(position - disk)?,
                    &series.samples,
                    false,
                )
            }
        };
        let view = HeadChunkView { source };
        if !reference.is_out_of_order() {
            let bounds = view.time_range();
            let head_min = self
                .head
                .time_range
                .as_ref()
                .map_or(i64::MAX, |r| *r.start());
            let start = self
                .range
                .map_or(head_min, |range| head_min.max(range.start));
            if *bounds.end() < start || self.range.is_some_and(|range| *bounds.start() >= range.end)
            {
                return None;
            }
        }
        Some(view)
    }
}

/// Borrowed labels, tombstones and physical chunks of one retained head series.
#[derive(Clone, Copy, Debug)]
pub struct HeadSeriesView<'a> {
    pub(crate) series: &'a HeadSeries,
}

impl<'a> HeadSeriesView<'a> {
    /// Canonical reference retained through WAL alias resolution.
    pub fn reference(self) -> crate::HeadSeriesRef {
        crate::HeadSeriesRef::from_raw(self.series.reference)
    }

    /// Iterate labels in name order without allocating.
    pub fn labels(self) -> impl ExactSizeIterator<Item = Label<'a>> + DoubleEndedIterator {
        self.series
            .labels
            .iter()
            .map(|(name, value)| Label { name, value })
    }

    /// Normalized inclusive tombstone intervals, before query-time filtering.
    pub fn tombstones(self) -> &'a [RangeInclusive<i64>] {
        self.series.tombstones.as_slice()
    }

    /// Iterate persisted chunks, then in-order and out-of-order replay chunks.
    ///
    /// Each replay group follows its physical chunk order. The combined result
    /// is not sorted by timestamp; overlapping chunks retain their duplicates.
    /// Constructing and advancing this metadata iterator does not encode data.
    pub fn chunks(self) -> impl DoubleEndedIterator<Item = HeadChunkView<'a>> {
        self.series
            .chunks
            .iter()
            .map(|chunk| HeadChunkView {
                source: Source::Persisted(chunk),
            })
            .chain(
                self.series
                    .in_order_chunks
                    .iter()
                    .map(|chunk| HeadChunkView {
                        source: Source::Replayed(chunk, &self.series.samples, false),
                    }),
            )
            .chain(
                self.series
                    .out_of_order_chunks
                    .iter()
                    .map(|chunk| HeadChunkView {
                        source: Source::Replayed(chunk, &self.series.out_of_order, true),
                    }),
            )
    }
}

#[derive(Clone, Copy, Debug)]
enum Source<'a> {
    Persisted(&'a HeadChunk),
    Replayed(&'a ReplayedChunk, &'a [HeadSample], bool),
}

/// A physical chunk tied to its immutable head snapshot.
#[derive(Clone, Copy, Debug)]
pub struct HeadChunkView<'a> {
    source: Source<'a>,
}

impl<'a> HeadChunkView<'a> {
    pub(crate) fn selected(
        series: &'a HeadSeries,
        kind: crate::head_query::SelectedHeadChunk,
    ) -> Self {
        use crate::head_query::SelectedHeadChunk;
        let source = match kind {
            SelectedHeadChunk::Disk(i) => Source::Persisted(&series.chunks[i]),
            SelectedHeadChunk::InOrder(i) => {
                Source::Replayed(&series.in_order_chunks[i], &series.samples, false)
            }
            SelectedHeadChunk::OutOfOrder(i) => {
                Source::Replayed(&series.out_of_order_chunks[i], &series.out_of_order, true)
            }
        };
        Self { source }
    }
    /// Actual inclusive timestamp bounds, including the newest in-order chunk.
    /// These do not use the open upper bound advertised by Go's head index.
    pub fn time_range(self) -> RangeInclusive<i64> {
        match self.source {
            Source::Persisted(c) => c.min_time..=c.max_time,
            Source::Replayed(c, samples, _) => {
                let (min, max) = c.bounds(samples);
                min..=max
            }
        }
    }

    /// Whether this chunk belongs to out-of-order head storage.
    pub fn is_out_of_order(self) -> bool {
        match self.source {
            Source::Persisted(c) => c.out_of_order,
            Source::Replayed(_, _, out_of_order) => out_of_order,
        }
    }

    /// Whether replay loaded the payload from a head chunk file or chunk snapshot.
    pub fn is_persisted(self) -> bool {
        matches!(self.source, Source::Persisted(_))
    }

    /// Lower eligibility bound for a persisted in-order chunk after startup GC.
    /// Replayed and out-of-order chunks return the minimum timestamp value.
    pub fn min_valid_time(self) -> i64 {
        match self.source {
            Source::Persisted(c) => c.min_valid_time,
            Source::Replayed(..) => i64::MIN,
        }
    }

    /// The Prometheus wire encoding tag, from 1 through 6.
    pub fn encoding(self) -> u8 {
        match self.source {
            Source::Persisted(c) => c.encoding,
            Source::Replayed(c, ..) => c.encoding,
        }
    }

    /// Read or borrow a persisted payload, or encode one reconstructed physical chunk.
    ///
    /// Mapped reads borrow persisted `chunks_head` payloads; buffered reads own
    /// them. Replay retains each chunk's encoding and reset header. Encoding
    /// borrows normalized histogram buckets and allocates only encoder state and
    /// output; repeated calls encode again. Returned payloads are independent of
    /// query quotas, like the standalone [`EncodedChunk`] constructors.
    pub fn encoded(self) -> Result<EncodedChunk<'a>> {
        self.encoded_with_context(None)
    }

    pub(crate) fn encoded_with_context(
        self,
        context: Option<&crate::control::QueryContext>,
    ) -> Result<EncodedChunk<'a>> {
        match self.source {
            Source::Persisted(c) => {
                let data = c.data.read(context)?;
                EncodedChunk::from_storage(c.encoding, data, 0)
            }
            // Replay already holds Go's bytes for in-order scalar chunks.
            Source::Replayed(c, _, _) if c.is_encoded() => EncodedChunk::new(c.encoding, &c.data),
            Source::Replayed(c, samples, _) => c.encode(&samples[c.range()], context),
        }
    }
}

impl ReplayedChunk {
    pub(crate) fn encode(
        &self,
        samples: &[HeadSample],
        context: Option<&crate::control::QueryContext>,
    ) -> Result<EncodedChunk<'static>> {
        let bytes = match self.encoding {
            1 | 4 => crate::scalar_chunk::encode_fallible(
                if self.encoding == 1 {
                    FloatChunkEncoding::Xor
                } else {
                    FloatChunkEncoding::Xor2
                },
                samples.iter().map(|sample| {
                    if let Some(context) = context {
                        context.check()?;
                    }
                    let HeadValue::Float(value) = sample.value else {
                        unreachable!("reconstructed scalar chunk")
                    };
                    Ok(Sample {
                        timestamp: sample.timestamp,
                        start_timestamp: sample.start_timestamp,
                        value,
                    })
                }),
            )?,
            2 | 5 => crate::histogram_replay::encode_replayed::<Histogram>(
                samples,
                self.encoding == 5,
                self.reset_header,
                context,
            )?,
            3 | 6 => crate::histogram_replay::encode_replayed::<FloatHistogram>(
                samples,
                self.encoding == 6,
                self.reset_header,
                context,
            )?,
            _ => unreachable!("reconstructed encoding"),
        };
        EncodedChunk::from_bytes(self.encoding, bytes)
    }
}
