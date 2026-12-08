//! Encoded head queries preserving physical groups and composite error boundaries.

use crate::ErrorKind;
use std::{iter::FusedIterator, ops::Range, sync::Arc};

use crate::{
    HeadChunkView, HeadReader, HeadSeriesRef, Label, Matcher, QueryChunk, QueryOptions, Result,
    SampleChunks, SelectHints,
    control::{MemoryReservation, QueryContext},
    head::HeadSeries,
    head_query::{
        Deletion, HeadChunkMeta, HeadSamples, HeadSelection, HeadWindow, SelectedHeadChunk,
        group_bounds, select_head_series,
    },
    store::reserve_slot,
    tombstones::QueryIntervals,
};

impl<'a> HeadReader<'a> {
    /// Query encoded in-order and OOO head chunks over a half-open time range.
    /// Each querier starts a separate resource scope; clones share that scope.
    /// Empty and reversed ranges are accepted, as in Go.
    pub fn chunk_querier(self, range: Range<i64>) -> Result<HeadChunkQuerier<'a>> {
        Ok(HeadChunkQuerier {
            reader: self,
            range,
            context: QueryContext::new(QueryOptions::default()),
        })
    }
}

/// Encoded chunk selection over one immutable head, including OOO data.
#[derive(Clone, Debug)]
pub struct HeadChunkQuerier<'a> {
    reader: HeadReader<'a>,
    range: Range<i64>,
    context: QueryContext,
}
impl<'a> HeadChunkQuerier<'a> {
    /// Start a fresh resource scope for subsequent selections and their iterators.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.context = QueryContext::new(options);
        self
    }
    /// Select series in label order using indexed matcher semantics.
    pub fn select(&self, matchers: &[Matcher]) -> Result<HeadChunkSelect<'a>> {
        self.select_with_hints(matchers, SelectHints::default())
    }
    /// Apply selection bounds, sharding and optional disabled sample trimming.
    /// Shard hints fail unless the head enables sharding, as in Go: see
    /// [`crate::ReplayOptions::enable_head_sharding`]; never for `ReadOnlyDb`.
    /// Source readers retain the original range. As in Go, a single head source
    /// ignores the series limit hint, and encoded iteration ignores `series_only`.
    pub fn select_with_hints(
        &self,
        matchers: &[Matcher],
        hints: SelectHints,
    ) -> Result<HeadChunkSelect<'a>> {
        self.context.check()?;
        // Go's head ShardedPostings fails whenever sharding is disabled.
        if hints.shard.is_some() && !self.reader.head.sharding {
            return Err(ErrorKind::UnsupportedFeature("head sharding is disabled").into());
        }
        let range = hints.query_range(&self.range);
        let (series, memory) =
            select_head_series(self.reader.head, matchers, hints.shard, &self.context)?;
        Ok(HeadChunkSelect {
            series: series.into_iter(),
            memory: Some(memory),
            window: HeadWindow {
                range: self.range.clone(),
                selection: range,
                in_order_start: self.range.start.max(
                    self.reader
                        .head
                        .time_range
                        .as_ref()
                        .map_or(i64::MAX, |r| *r.start()),
                ),
                // Standalone HeadChunkQuerier mirrors Go's NewBlockChunkQuerier
                // over the combined head readers; TsdbQuerier gates OOO instead.
                include_ooo: true,
            },
            disable_trimming: hints.disable_trimming,
            context: self.context.clone(),
        })
    }
}

/// Fallible head series selection, without reading or encoding payloads.
pub struct HeadChunkSelect<'a> {
    series: std::vec::IntoIter<&'a HeadSeries>,
    memory: Option<MemoryReservation>,
    window: HeadWindow,
    disable_trimming: bool,
    context: QueryContext,
}
impl HeadChunkSelect<'_> {
    fn stop(&mut self) {
        self.series = Vec::new().into_iter();
        self.memory = None;
    }
}
impl<'a> Iterator for HeadChunkSelect<'a> {
    type Item = Result<HeadChunkSeries<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.memory.as_ref()?;
        loop {
            let result = (|| {
                self.context.check()?;
                let Some(series) = self.series.next() else {
                    return Ok(None);
                };
                let selection = HeadSelection::new(series, &self.window, &self.context)?;
                if selection.chunks.is_empty() {
                    return Ok(Some(None));
                }
                let selection = selection.into_shared(&self.context)?;
                self.context.series()?;
                Ok(Some(Some(HeadChunkSeries {
                    selection,
                    range: self.window.selection.clone(),
                    disable_trimming: self.disable_trimming,
                    context: self.context.clone(),
                })))
            })();
            match result {
                Ok(Some(Some(series))) => return Some(Ok(series)),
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
impl FusedIterator for HeadChunkSelect<'_> {}

/// One selected head series with shared metadata and independent chunk cursors.
pub struct HeadChunkSeries<'a> {
    selection: Arc<HeadSelection<'a>>,
    range: Range<i64>,
    disable_trimming: bool,
    context: QueryContext,
}
impl<'a> HeadChunkSeries<'a> {
    /// Canonical head series reference.
    pub fn reference(&self) -> HeadSeriesRef {
        HeadSeriesRef::from_raw(self.selection.series.reference)
    }
    /// Borrow labels in name order.
    pub fn labels(&self) -> impl ExactSizeIterator<Item = Label<'a>> + DoubleEndedIterator {
        self.selection
            .series
            .labels
            .iter()
            .map(|(name, value)| Label { name, value })
    }
    /// Iterate encoded chunks, applying tombstones and optional range trimming.
    /// The iterator can outlive this handle while borrowing the head snapshot.
    pub fn chunks(&self) -> Result<HeadQueryChunks<'a>> {
        HeadQueryChunks::new(
            self.selection.clone(),
            self.range.clone(),
            self.disable_trimming,
            self.context.clone(),
            true,
        )
    }
}

/// Encoded head chunks with atomic per-composite decoding and encoding failures.
///
/// Unaffected single chunks preserve exact bytes and actual physical bounds.
/// Affected singles retain their encoding; composites use Go's adaptive cuts.
/// Each composite is fully encoded before any of its output is returned. Only
/// one group's output is buffered. Sample quotas charge each returned chunk
/// atomically. Caller-retained output is outside the working-memory allowance.
pub struct HeadQueryChunks<'a> {
    selection: Option<Arc<HeadSelection<'a>>>,
    position: usize,
    single: Option<QueryChunk<'a>>,
    pending: std::vec::IntoIter<QueryChunk<'a>>,
    pending_memory: Option<MemoryReservation>,
    // Go's clipped deletion sequence, present only for noncanonical intervals.
    intervals: Option<Box<QueryIntervals>>,
    range: Range<i64>,
    disable_trimming: bool,
    context: QueryContext,
    count_samples: bool,
}
impl<'a> HeadQueryChunks<'a> {
    pub(crate) fn new(
        selection: Arc<HeadSelection<'a>>,
        range: Range<i64>,
        disable_trimming: bool,
        context: QueryContext,
        count_samples: bool,
    ) -> Result<Self> {
        context.check()?;
        let intervals = selection.series.tombstones.query_intervals(
            group_bounds(&selection.chunks),
            &range,
            disable_trimming,
            Some(&context),
        )?;
        Ok(Self {
            selection: Some(selection),
            position: 0,
            single: None,
            pending: Vec::new().into_iter(),
            pending_memory: None,
            intervals,
            range,
            disable_trimming,
            context,
            count_samples,
        })
    }
    fn stop(&mut self) {
        self.selection = None;
        self.single = None;
        self.pending = Vec::new().into_iter();
        self.pending_memory = None;
        self.intervals = None;
    }

    fn populate(&mut self) -> Result<bool> {
        self.pending = Vec::new().into_iter();
        self.pending_memory = None;
        let selected = self.selection.as_ref().expect("live iterator");
        if self.position == selected.chunks.len() {
            return Ok(false);
        }
        let start = self.position;
        while !selected.chunks[self.position].end_group {
            self.position += 1;
        }
        self.position += 1;
        let members = &selected.chunks[start..self.position];
        let max = members.iter().map(|m| m.max).max().expect("nonempty group");
        let affected = if let Some(intervals) = self.intervals.as_mut() {
            // Go rebuilds the clipped intervals overlapping each selected group.
            intervals.set_bounds(members[0].min, max, Some(&self.context))?;
            intervals.affected()
        } else {
            (!self.disable_trimming && (members[0].min < self.range.start || max >= self.range.end))
                || selected
                    .series
                    .tombstones
                    .as_slice()
                    .iter()
                    .any(|r| *r.start() <= max && *r.end() >= members[0].min)
        };
        let mut memory = self.context.reserve(0)?;
        let mut output = Vec::new();
        if members.len() == 1 && !affected {
            let view = HeadChunkView::selected(selected.series, members[0].kind);
            match members[0].kind {
                SelectedHeadChunk::Disk(i) => {
                    let data = &selected.series.chunks[i].data;
                    check_size(&self.context, data.len())?;
                    if data.needs_read_buffer() {
                        memory.grow(&self.context, data.len())?;
                    }
                }
                _ => {
                    memory.grow(
                        &self.context,
                        encoding_allowance(selected.series, &members[0], &self.context)?,
                    )?;
                }
            }
            let chunk = view.encoded_with_context(Some(&self.context))?;
            check_size(&self.context, chunk.bytes().len())?;
            let bounds = view.time_range();
            self.single = Some(QueryChunk {
                min_time: *bounds.start(),
                max_time: *bounds.end(),
                chunk,
            });
        } else {
            for member in members {
                self.context.check()?;
                memory.grow(
                    &self.context,
                    encoding_allowance(selected.series, member, &self.context)?,
                )?;
                // Bound every accessed source payload when a size cap is requested.
                // Persisted and encoded chunks already know their exact byte length,
                // and a decoded scalar chunk within the cap by its size bound is
                // not encoded just to be measured.
                if let Some(limit) = self.context.max_chunk_bytes() {
                    match member.kind {
                        SelectedHeadChunk::Disk(i) => {
                            check_size(&self.context, selected.series.chunks[i].data.len())?;
                        }
                        SelectedHeadChunk::InOrder(i)
                            if selected.series.in_order_chunks[i].is_encoded() =>
                        {
                            check_size(
                                &self.context,
                                selected.series.in_order_chunks[i].data.len(),
                            )?;
                        }
                        _ if scalar_size_bound(selected.series, member)
                            .is_none_or(|n| n > limit) =>
                        {
                            let view = HeadChunkView::selected(selected.series, member.kind);
                            check_size(
                                &self.context,
                                view.encoded_with_context(Some(&self.context))?
                                    .bytes()
                                    .len(),
                            )?;
                        }
                        _ => {}
                    }
                }
            }
            let deletion = match self.intervals.as_deref_mut() {
                Some(intervals) => Deletion::Borrowed(intervals),
                None => Deletion::Canonical(selected.series.tombstones.as_slice()),
            };
            let mut source = HeadSamples::from_chunks(
                selected.series,
                members,
                self.range.clone(),
                self.context.clone(),
                self.disable_trimming,
                false,
                deletion,
            )?;
            let samples = std::iter::from_fn(move || {
                source
                    .advance(None)
                    .map(|v| v.map(|(sample, _memory)| sample))
                    .transpose()
            });
            if members.len() == 1 {
                let encoding = HeadChunkView::selected(selected.series, members[0].kind).encoding();
                if let Some(chunk) = crate::block_chunks::encode_query_samples(encoding, samples)? {
                    check_size(&self.context, chunk.chunk.bytes().len())?;
                    self.single = Some(chunk);
                }
            } else {
                for chunk in SampleChunks::new(samples).with_context(self.context.clone()) {
                    let chunk = chunk?;
                    check_size(&self.context, chunk.chunk.bytes().len())?;
                    reserve_slot(&mut output, &mut memory, &self.context)?;
                    output.push(chunk);
                }
            }
        }
        self.pending = output.into_iter();
        self.pending_memory = Some(memory);
        Ok(true)
    }
}

fn check_size(context: &QueryContext, bytes: usize) -> Result<()> {
    if let Some(limit) = context.max_chunk_bytes()
        && bytes > limit
    {
        return Err(ErrorKind::LimitExceeded {
            resource: "chunk bytes",
            limit,
        }
        .into());
    }
    Ok(())
}

// An upper bound of a decoded scalar chunk's encoded size: XOR2, the larger
// scalar encoding, takes at most 3 header bytes and 30 bytes per sample, as
// block reads also assume. Persisted, encoded and histogram chunks have none.
fn scalar_size_bound(series: &HeadSeries, meta: &HeadChunkMeta) -> Option<usize> {
    let chunk = match meta.kind {
        SelectedHeadChunk::Disk(_) => return None,
        SelectedHeadChunk::InOrder(i) => &series.in_order_chunks[i],
        SelectedHeadChunk::OutOfOrder(i) => &series.out_of_order_chunks[i],
    };
    (!chunk.is_encoded() && matches!(chunk.encoding, 1 | 4))
        .then(|| chunk.len().saturating_mul(30).saturating_add(3))
}

fn encoding_allowance(
    series: &HeadSeries,
    meta: &HeadChunkMeta,
    context: &QueryContext,
) -> Result<usize> {
    let samples = match meta.kind {
        SelectedHeadChunk::Disk(i) => {
            return series.chunks[i]
                .data
                .len()
                .checked_mul(512)
                .and_then(|n| n.checked_add(8192))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed));
        }
        SelectedHeadChunk::InOrder(i) => {
            let chunk = &series.in_order_chunks[i];
            if chunk.is_encoded() {
                // Scalars have no heap bytes; this matches decoded samples.
                return chunk
                    .count
                    .checked_mul(256)
                    .and_then(|n| n.checked_add(8192))
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed));
            }
            &series.samples[chunk.range()]
        }
        SelectedHeadChunk::OutOfOrder(i) => {
            &series.out_of_order[series.out_of_order_chunks[i].range()]
        }
    };
    samples.iter().try_fold(8192usize, |total, sample| {
        context.check()?;
        crate::head_query::sample_heap_bytes(sample)?
            .checked_mul(16)
            .and_then(|n| n.checked_add(256))
            .and_then(|n| total.checked_add(n))
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
    })
}

impl<'a> Iterator for HeadQueryChunks<'a> {
    type Item = Result<QueryChunk<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.selection.as_ref()?;
        loop {
            let result = (|| {
                self.context.check()?;
                if let Some(chunk) = self.single.take().or_else(|| self.pending.next()) {
                    if self.count_samples {
                        self.context.samples(chunk.chunk.num_samples())?;
                    }
                    if self.pending.len() == 0 {
                        self.pending = Vec::new().into_iter();
                        self.pending_memory = None;
                    }
                    return Ok(Some(Some(chunk)));
                }
                Ok(self.populate()?.then_some(None))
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
impl FusedIterator for HeadQueryChunks<'_> {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CancellationToken, EncodedChunk, FloatChunkEncoding, Histogram, Sample,
        head::{HeadChunk, HeadSample, HeadValue, ReplayedChunk},
    };

    fn series() -> HeadSeries {
        HeadSeries {
            reference: 1,
            labels: Vec::new().into(),
            chunks: Vec::new(),
            samples: Vec::new(),
            in_order_chunks: Vec::new(),
            out_of_order: Vec::new(),
            out_of_order_chunks: Vec::new(),
            out_of_order_active_start: 0,
            tombstones: Default::default(),
            open_snapshot_chunk: false,
            restored_state: None,
        }
    }
    fn disk(times: Range<i64>) -> Result<HeadChunk> {
        let chunk = EncodedChunk::from_float_samples(
            FloatChunkEncoding::Xor,
            times.clone().map(|timestamp| Sample {
                timestamp,
                start_timestamp: None,
                value: timestamp as f64,
            }),
        )?;
        Ok(HeadChunk {
            out_of_order: false,
            encoding: 1,
            data: chunk.bytes().into(),
            min_time: times.start,
            max_time: times.end - 1,
            min_valid_time: i64::MIN,
        })
    }
    fn chunks(
        series: &HeadSeries,
        range: Range<i64>,
        context: QueryContext,
    ) -> Result<HeadQueryChunks<'_>> {
        let selection = HeadSelection::new(
            series,
            &HeadWindow {
                range: range.clone(),
                selection: range.clone(),
                in_order_start: range.start,
                include_ooo: true,
            },
            &context,
        )?;
        HeadChunkSeries {
            selection: selection.into_shared(&context)?,
            range,
            disable_trimming: false,
            context,
        }
        .chunks()
    }

    #[test]
    fn composite_encoding_errors_discard_all_pending_chunks_and_release_memory() -> Result<()> {
        const LIMIT: usize = 8_000_000;
        let mut s = series();
        s.chunks.push(disk(-10..-9)?);
        s.samples = (0..3000)
            .map(|timestamp| HeadSample {
                timestamp,
                start_timestamp: None,
                value: HeadValue::Float(f64::from_bits(
                    0x3ff0000000000000
                        | ((timestamp as u64).wrapping_mul(0x9e3779b97f4a7c15)
                            & 0x000fffffffffffff),
                )),
            })
            .collect();
        s.in_order_chunks
            .push(ReplayedChunk::new(0..s.samples.len(), 1, 0));
        s.out_of_order.push(HeadSample {
            timestamp: 4000,
            start_timestamp: None,
            value: HeadValue::Histogram(Box::new(Histogram {
                schema: 100,
                ..Default::default()
            })),
        });
        s.out_of_order_chunks.push(ReplayedChunk::new(0..1, 2, 0));
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        // The standalone streaming helper yields chunks before this late error.
        let streamed = SampleChunks::new(
            s.samples
                .iter()
                .chain(&s.out_of_order)
                .map(|s| Ok(s.to_sample())),
        )
        .collect::<Vec<_>>();
        assert!(streamed.iter().filter(|c| c.is_ok()).count() > 1);
        assert!(streamed.last().unwrap().is_err());
        let mut chunks = chunks(&s, -20..5000, context.clone())?;
        assert_eq!(chunks.next().unwrap()?.min_time, -10);
        assert!(chunks.next().unwrap().is_err());
        assert!(chunks.next().is_none());
        assert!(chunks.selection.is_none());
        assert!(chunks.pending_memory.is_none());
        assert!(context.reserve(LIMIT).is_ok());
        drop(chunks);
        s.out_of_order[0].value = HeadValue::Float(1.0);
        s.out_of_order_chunks[0].encoding = 1;
        let cancellation = CancellationToken::new();
        let context = QueryContext::new(QueryOptions {
            cancellation: cancellation.clone(),
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut active = self::chunks(&s, 0..5000, context.clone())?;
        active.next().unwrap()?;
        assert!(active.pending.len() > 1);
        cancellation.cancel();
        assert!(matches!(
            (active.next().unwrap()).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(active.next().is_none());
        assert!(active.pending_memory.is_none());
        assert!(active.pending.as_slice().is_empty());
        Ok(())
    }

    #[test]
    fn chunk_quotas_are_atomic_and_shared_and_cancellation_clears_pending() -> Result<()> {
        const LIMIT: usize = 1_000_000;
        let mut s = series();
        s.chunks = vec![disk(0..3)?, disk(10..12)?];
        let context = QueryContext::new(QueryOptions {
            max_samples: Some(2),
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut too_many = chunks(&s, -1..20, context.clone())?;
        assert!(matches!(
            (too_many.next().unwrap()).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "samples",
                limit: 2
            })
        ));
        assert!(too_many.next().is_none());
        let mut fits = chunks(&s, 10..12, context.clone())?;
        assert_eq!(fits.next().unwrap()?.chunk.num_samples(), 2);
        assert!(fits.next().is_none());
        assert!(context.reserve(LIMIT).is_ok());
        let mut exhausted = chunks(&s, 10..12, context.clone())?;
        assert!(exhausted.next().unwrap().is_err());
        assert!(context.reserve(LIMIT).is_ok());

        let cancellation = CancellationToken::new();
        let context = QueryContext::new(QueryOptions {
            cancellation: cancellation.clone(),
            ..Default::default()
        });
        let mut active = chunks(&s, -1..20, context)?;
        active.next().unwrap()?;
        cancellation.cancel();
        assert!(matches!(
            (active.next().unwrap()).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(active.pending_memory.is_none());
        assert!(active.next().is_none());
        Ok(())
    }

    #[test]
    fn unchanged_chunks_borrow_bytes_and_delay_body_errors_until_recode() -> Result<()> {
        let mut s = series();
        let mut malformed = disk(0..3)?;
        malformed.data = vec![0, 1].into();
        s.chunks.push(malformed);
        let context = QueryContext::new(QueryOptions::default());
        let raw = chunks(&s, -1..4, context.clone())?.next().unwrap()?;
        assert_eq!(raw.chunk.bytes().as_ptr(), s.chunks[0].data.as_ptr());
        assert_eq!((raw.min_time, raw.max_time), (0, 2));
        assert!(raw.chunk.samples()?.next().unwrap().is_err());
        let mut filtered = chunks(&s, 1..2, context)?;
        assert!(filtered.next().unwrap().is_err());
        assert!(filtered.next().is_none());
        for options in [
            QueryOptions {
                max_chunk_bytes: Some(1),
                ..Default::default()
            },
            QueryOptions {
                max_memory_bytes: Some(0),
                ..Default::default()
            },
        ] {
            match chunks(&s, -1..4, QueryContext::new(options)) {
                Ok(mut iter) => {
                    assert!(iter.next().unwrap().is_err());
                    assert!(iter.next().is_none());
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::LimitExceeded {
                            resource: "memory bytes",
                            ..
                        }
                    ) => {}
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        let mut merged = series();
        for time in 0..8 {
            let encoded = EncodedChunk::from_float_samples(
                FloatChunkEncoding::Xor,
                [
                    Sample {
                        timestamp: time,
                        start_timestamp: None,
                        value: time as f64 + 0.125,
                    },
                    Sample {
                        timestamp: time + 100,
                        start_timestamp: None,
                        value: time as f64 + 0.875,
                    },
                ],
            )?;
            merged.chunks.push(HeadChunk {
                out_of_order: true,
                encoding: 1,
                data: encoded.bytes().into(),
                min_time: time,
                max_time: time + 100,
                min_valid_time: i64::MIN,
            });
        }
        let limit = merged.chunks.iter().map(|c| c.data.len()).max().unwrap();
        let context = QueryContext::new(QueryOptions {
            max_chunk_bytes: Some(limit),
            max_memory_bytes: Some(1_000_000),
            ..Default::default()
        });
        let mut output_capped = chunks(&merged, -1..200, context.clone())?;
        // Every source fits; only the merged encoded output exceeds the cap.
        assert!(
            matches!((output_capped.next().unwrap()).as_ref().map_err(|e| e.kind()), Err(ErrorKind::LimitExceeded { resource: "chunk bytes", limit: actual }) if *actual == limit)
        );
        assert!(output_capped.next().is_none());
        assert!(context.reserve(1_000_000).is_ok());
        Ok(())
    }
}
