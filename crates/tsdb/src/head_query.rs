//! Physical head composites with Go-compatible timestamp-only heap ordering.
use crate::ErrorKind;
use crate::{
    ChunkSamples, CounterResetHint, FloatHistogram, Histogram, Result, Sample, SampleValue,
    ValueType,
    control::{MemoryReservation, QueryContext},
    head::{HeadSample, HeadSeries, HeadValue},
    sample::Position,
    store::reserve_slot,
    tombstones::QueryIntervals,
};
use std::{
    mem::size_of,
    ops::{Range, RangeInclusive},
};

pub(crate) struct HeadWindow {
    pub(crate) range: Range<i64>,
    pub(crate) in_order_start: i64,
    pub(crate) include_ooo: bool,
    pub(crate) selection: Range<i64>,
}

/// Select head series in label order through `PostingsForMatchers`, batching
/// lazy series materialization and applying optional shard filtering.
pub(crate) fn select_head_series<'a>(
    head: &'a crate::head::HeadSnapshot,
    matchers: &[crate::Matcher],
    shard: Option<crate::Shard>,
    context: &QueryContext,
) -> Result<(Vec<&'a HeadSeries>, MemoryReservation)> {
    context.check()?;
    let mut memory = context.reserve(0)?;
    let mut references = Vec::new();
    let mut push_batch = |batch: &[usize]| -> Result<()> {
        // A cancelled query skips the next batch and its writer lock.
        context.check()?;
        // A lazy view builds the selected series a batch per lock.
        head.series.prefetch(batch);
        for &position in batch {
            context.check()?;
            let series = &head.series[position];
            if shard.is_some_and(|shard| {
                !shard.contains_hash(crate::shard::hash_pairs(
                    series
                        .labels
                        .iter()
                        .map(|(name, value)| (name.as_str(), value.as_str())),
                ))
            }) {
                continue;
            }
            reserve_slot(&mut references, &mut memory, context)?;
            references.push(series);
        }
        Ok(())
    };
    if matchers.is_empty() {
        // An empty matcher list selects every series in this crate; stream
        // fixed-size batches without reserving an unfiltered positions buffer.
        let mut batch = [0usize; crate::head::LAZY_BATCH];
        let mut start = 0;
        while start < head.series.len() {
            let end = (start + crate::head::LAZY_BATCH).min(head.series.len());
            let len = end - start;
            for (slot, position) in batch[..len].iter_mut().zip(start..end) {
                *slot = position;
            }
            push_batch(&batch[..len])?;
            start = end;
        }
        return Ok((references, memory));
    }
    let mut positions_memory = context.reserve(0)?;
    // Go selects head series through PostingsForMatchers; scanning every
    // series made selective queries linear in head cardinality.
    let mut positions = Vec::new();
    let index = crate::HeadIndexReader::new(head);
    // Postings come in reference order: gallop instead of a binary search
    // over all references per selected series.
    let mut hint = 0;
    for reference in index.postings_for_matchers(matchers)? {
        context.check()?;
        let position = index
            .position_from(reference?, &mut hint)
            .ok_or_else(crate::error::orphan_head_posting)?;
        reserve_slot(&mut positions, &mut positions_memory, context)?;
        positions.push(position);
    }
    // Head series are label-sorted; restore label order from
    // references. References usually follow label order already.
    if !positions.is_sorted() {
        positions.sort_unstable();
    }
    for batch in positions.chunks(crate::head::LAZY_BATCH) {
        push_batch(batch)?;
    }
    Ok((references, memory))
}

#[derive(Clone, Copy)]
pub(crate) enum SelectedHeadChunk {
    Disk(usize),
    InOrder(usize),
    OutOfOrder(usize),
}

pub(crate) struct HeadChunkMeta {
    pub(crate) kind: SelectedHeadChunk,
    pub(crate) min: i64,
    pub(crate) max: i64,
    pub(crate) end_group: bool,
}

pub(crate) struct HeadSelection<'a> {
    pub(crate) series: &'a HeadSeries,
    pub(crate) chunks: SelectedChunks,
    _memory: MemoryReservation,
}

/// Selected chunk metadata, inline for the common single chunk.
pub(crate) enum SelectedChunks {
    One([HeadChunkMeta; 1]),
    Many(Vec<HeadChunkMeta>),
}

impl std::ops::Deref for SelectedChunks {
    type Target = [HeadChunkMeta];

    fn deref(&self) -> &[HeadChunkMeta] {
        match self {
            Self::One(chunk) => chunk,
            Self::Many(chunks) => chunks,
        }
    }
}

impl<'a> HeadSelection<'a> {
    pub(crate) fn into_shared(mut self, context: &QueryContext) -> Result<std::sync::Arc<Self>> {
        // An inline chunk was charged when selected, and `Self` now holds it.
        let inline = match self.chunks {
            SelectedChunks::One(_) => size_of::<HeadChunkMeta>(),
            SelectedChunks::Many(_) => 0,
        };
        self._memory
            .grow(context, size_of::<Self>() + 2 * size_of::<usize>() - inline)?;
        Ok(std::sync::Arc::new(self))
    }

    pub(crate) fn new(
        series: &'a HeadSeries,
        window: &HeadWindow,
        context: &QueryContext,
    ) -> Result<Self> {
        Self::build(series, window, context, true)
    }

    pub(crate) fn raw(
        series: &'a HeadSeries,
        window: &HeadWindow,
        context: &QueryContext,
    ) -> Result<Self> {
        Self::build(series, window, context, false)
    }

    // Visit the chunks a window selects, before grouping and selection bounds.
    fn visit(
        series: &HeadSeries,
        window: &HeadWindow,
        context: &QueryContext,
        query_filters: bool,
        mut emit: impl FnMut(HeadChunkMeta),
    ) -> Result<()> {
        let overlaps = |min: i64, max: i64, start: i64| min < window.range.end && max >= start;
        for (index, chunk) in series.chunks.iter().enumerate() {
            context.check()?;
            let start = if chunk.out_of_order {
                window.range.start
            } else if query_filters {
                window.in_order_start.max(chunk.min_valid_time)
            } else {
                window.in_order_start
            };
            if (window.include_ooo || !chunk.out_of_order)
                && overlaps(chunk.min_time, chunk.max_time, start)
            {
                emit(HeadChunkMeta {
                    end_group: false,
                    kind: SelectedHeadChunk::Disk(index),
                    min: chunk.min_time,
                    // A restored snapshot head chunk without a tail is still open.
                    max: if series.open_snapshot_chunk && index + 1 == series.chunks.len() {
                        i64::MAX
                    } else {
                        chunk.max_time
                    },
                });
            }
        }
        for (index, chunk) in series.in_order_chunks.iter().enumerate() {
            context.check()?;
            let (min, max) = chunk.bounds(&series.samples);
            if overlaps(min, max, window.in_order_start) {
                emit(HeadChunkMeta {
                    end_group: false,
                    kind: SelectedHeadChunk::InOrder(index),
                    min,
                    // The newest in-order chunk advertises an open upper bound.
                    max: if index + 1 == series.in_order_chunks.len() {
                        i64::MAX
                    } else {
                        max
                    },
                });
            }
        }
        if window.include_ooo {
            let active = &series.out_of_order[series.out_of_order_active_start..];
            // Every encoded run of the active OOO chunk enters together.
            let active_selected = active
                .first()
                .zip(active.last())
                .is_some_and(|(first, last)| {
                    overlaps(first.timestamp, last.timestamp, window.range.start)
                });
            for (index, chunk) in series.out_of_order_chunks.iter().enumerate() {
                context.check()?;
                let min = series.out_of_order[chunk.start].timestamp;
                let max = series.out_of_order[chunk.end - 1].timestamp;
                if (chunk.start >= series.out_of_order_active_start && active_selected)
                    || overlaps(min, max, window.range.start)
                {
                    emit(HeadChunkMeta {
                        end_group: false,
                        kind: SelectedHeadChunk::OutOfOrder(index),
                        min,
                        max,
                    });
                }
            }
        }
        Ok(())
    }

    fn build(
        series: &'a HeadSeries,
        window: &HeadWindow,
        context: &QueryContext,
        query_filters: bool,
    ) -> Result<Self> {
        if let Some(selection) = Self::single(series, window, context, query_filters)? {
            return Ok(selection);
        }
        Self::general(series, window, context, query_filters)
    }

    // `build` for any series.
    fn general(
        series: &'a HeadSeries,
        window: &HeadWindow,
        context: &QueryContext,
        query_filters: bool,
    ) -> Result<Self> {
        // Source windows expose physical chunks before selection bounds apply.
        // Counting first reserves the exact length instead of growing.
        let mut count = 0usize;
        Self::visit(series, window, context, query_filters, |_| count += 1)?;
        let memory = context.reserve(
            count
                .checked_mul(size_of::<HeadChunkMeta>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        let mut chunks = Vec::new();
        chunks
            .try_reserve_exact(count)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        Self::visit(series, window, context, query_filters, |meta| {
            chunks.push(meta)
        })?;
        chunks.sort_unstable_by_key(|c| {
            let order = match c.kind {
                SelectedHeadChunk::Disk(index) => (series.chunks[index].out_of_order, index),
                SelectedHeadChunk::InOrder(index) => (false, series.chunks.len() + index),
                SelectedHeadChunk::OutOfOrder(index) => (true, series.chunks.len() + index),
            };
            (c.min, order)
        });
        let mut read = 0;
        let mut write = 0;
        while read < chunks.len() {
            context.check()?;
            let start = read;
            let min = chunks[start].min;
            let mut max = chunks[start].max;
            read += 1;
            // Go filters combined head chunks after merging overlapping metadata.
            if window.include_ooo {
                while read < chunks.len() && chunks[read].min <= max {
                    context.check()?;
                    max = max.max(chunks[read].max);
                    read += 1;
                }
            }
            if !query_filters
                || (min < window.selection.end
                    && max >= window.selection.start
                    && !series.tombstones.covers(min, max))
            {
                chunks[read - 1].end_group = true;
                for index in start..read {
                    chunks.swap(write, index);
                    write += 1;
                }
            }
        }
        chunks.truncate(write);
        Ok(Self {
            series,
            chunks: SelectedChunks::Many(chunks),
            _memory: memory,
        })
    }

    // `build` for a series whose only chunk is its open in-order chunk, the
    // common case, without the general pass's counting, sorting and grouping.
    fn single(
        series: &'a HeadSeries,
        window: &HeadWindow,
        context: &QueryContext,
        query_filters: bool,
    ) -> Result<Option<Self>> {
        let [chunk] = series.in_order_chunks.as_slice() else {
            return Ok(None);
        };
        if !series.chunks.is_empty() || !series.out_of_order_chunks.is_empty() {
            return Ok(None);
        }
        context.check()?;
        let (min, last) = chunk.bounds(&series.samples);
        // Charged when the window overlaps it, as `build` counts before filtering.
        let visited = min < window.range.end && last >= window.in_order_start;
        // The newest in-order chunk advertises an open upper bound.
        let max = i64::MAX;
        let selected = visited
            && (!query_filters
                || (min < window.selection.end
                    && max >= window.selection.start
                    && !series.tombstones.covers(min, max)));
        let memory = context.reserve(if visited {
            size_of::<HeadChunkMeta>()
        } else {
            0
        })?;
        Ok(Some(Self {
            series,
            chunks: match selected {
                true => SelectedChunks::One([HeadChunkMeta {
                    kind: SelectedHeadChunk::InOrder(0),
                    min,
                    max,
                    end_group: true,
                }]),
                false => SelectedChunks::Many(Vec::new()),
            },
            _memory: memory,
        }))
    }
}

struct Cursor<'a> {
    source: CursorSource<'a>,
    end_group: bool,
    min_time: i64,
    max_time: i64,
}

/// Deletion state for one head sample iterator.
///
/// Canonical intervals use stateless lookups plus range trimming. Noncanonical
/// intervals follow Go's clipped, per-group deletion cursor instead.
pub(crate) enum Deletion<'a> {
    Canonical(&'a [RangeInclusive<i64>]),
    Owned(Box<QueryIntervals>),
    Borrowed(&'a mut QueryIntervals),
}

impl<'a> Deletion<'a> {
    /// Select the deletion mode for chunks of one selected series.
    pub(crate) fn for_series(
        series: &'a HeadSeries,
        chunks: &[HeadChunkMeta],
        range: &Range<i64>,
        disable_trimming: bool,
        context: &QueryContext,
    ) -> Result<Self> {
        Ok(
            match series.tombstones.query_intervals(
                group_bounds(chunks),
                range,
                disable_trimming,
                Some(context),
            )? {
                Some(intervals) => Self::Owned(intervals),
                None => Self::Canonical(series.tombstones.as_slice()),
            },
        )
    }

    fn ordered(&mut self) -> Option<&mut QueryIntervals> {
        match self {
            Self::Canonical(_) => None,
            Self::Owned(intervals) => Some(intervals),
            Self::Borrowed(intervals) => Some(intervals),
        }
    }
}

/// Bounds of each selected group, as Go reports merged chunk metadata.
pub(crate) fn group_bounds(chunks: &[HeadChunkMeta]) -> impl Iterator<Item = (i64, i64)> + '_ {
    chunks
        .split_inclusive(|chunk| chunk.end_group)
        .map(|group| {
            let max = group
                .iter()
                .map(|chunk| chunk.max)
                .max()
                .unwrap_or(i64::MIN);
            (group.first().map_or(i64::MAX, |chunk| chunk.min), max)
        })
}
enum EncodedSource<'a> {
    Bytes(&'a [u8]),
    Persisted(&'a crate::head::HeadChunkData),
}

impl<'a> EncodedSource<'a> {
    fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Persisted(data) => data.len(),
        }
    }

    fn read(&self, context: &QueryContext) -> Result<std::borrow::Cow<'a, [u8]>> {
        match self {
            Self::Bytes(bytes) => Ok(std::borrow::Cow::Borrowed(bytes)),
            Self::Persisted(data) => data.read(Some(context)),
        }
    }
}

enum CursorSource<'a> {
    Tail {
        samples: &'a [HeadSample],
        position: usize,
        exhausted: bool,
    },
    Encoded {
        encoding: u8,
        data: EncodedSource<'a>,
        state: Option<Box<DiskCursor<'a>>>,
        done: bool,
    },
}
struct EncodedTail<'a> {
    decoder: ChunkSamples<'a>,
    // The kind of the last sample advanced to, which the decoder still holds.
    current: Option<ValueType>,
    exhausted: bool,
}

impl EncodedTail<'_> {
    // Advance to the next sample at or after `min`, keeping it in the decoder.
    #[inline]
    fn advance_from(&mut self, min: i64) -> Result<bool> {
        if self.exhausted {
            return Ok(false);
        }
        match self.decoder.step_from(min) {
            Some(Ok(kind)) => {
                self.current = Some(kind);
                Ok(true)
            }
            Some(Err(error)) => Err(error),
            None => {
                self.exhausted = true;
                Ok(false)
            }
        }
    }

    #[inline]
    fn position(&self) -> Position {
        Position {
            timestamp: self.decoder.current_timestamp(),
            start_timestamp: self.decoder.current_start(),
            kind: self.current.expect("advanced cursor"),
            float: self.decoder.current_float(),
        }
    }
}
fn encoded_chunk_allowance(context: &QueryContext, encoding: u8, length: usize) -> Result<usize> {
    if let Some(limit) = context.max_chunk_bytes()
        && length > limit
    {
        return Err(ErrorKind::LimitExceeded {
            resource: "chunk bytes",
            limit,
        }
        .into());
    }
    let factor = if matches!(encoding, 1 | 4) { 2 } else { 512 };
    length
        .checked_mul(factor)
        .and_then(|n| n.checked_add(4096))
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
}

struct DiskCursor<'a> {
    // The decoder stays on the current sample until the next advance.
    tail: EncodedTail<'a>,
    _memory: MemoryReservation,
}

impl<'a> Cursor<'a> {
    fn timestamp(&self) -> i64 {
        match &self.source {
            CursorSource::Tail {
                samples, position, ..
            } => samples[*position - 1].timestamp,
            CursorSource::Encoded { state, .. } => state
                .as_ref()
                .expect("initialized encoded cursor")
                .tail
                .decoder
                .current_timestamp(),
        }
    }
    fn next(&mut self, context: &QueryContext, floating: bool) -> Result<bool> {
        self.next_from(i64::MIN, context, floating)
    }
    // Advance to the next sample at or after `min`, as repeated `next` calls do.
    // Every caller checks the query context first.
    #[inline]
    fn next_from(&mut self, min: i64, context: &QueryContext, floating: bool) -> Result<bool> {
        match &mut self.source {
            CursorSource::Tail {
                samples,
                position,
                exhausted,
            } => loop {
                if *position == samples.len() {
                    *exhausted = true;
                    return Ok(false);
                }
                *position += 1;
                if samples[*position - 1].timestamp >= min {
                    return Ok(true);
                }
            },
            CursorSource::Encoded {
                encoding,
                data,
                state,
                done,
            } => {
                if *done {
                    return Ok(false);
                }
                if state.is_none() {
                    let bytes = encoded_chunk_allowance(context, *encoding, data.len())?;
                    let memory = context.reserve(bytes)?;
                    let storage = data.read(context)?;
                    *state = Some(Box::new(DiskCursor {
                        tail: EncodedTail {
                            decoder: ChunkSamples::from_storage(*encoding, storage, 0)?
                                .project_float_histograms(floating),
                            current: None,
                            exhausted: false,
                        },
                        _memory: memory,
                    }));
                }
                let cursor = state.as_mut().expect("initialized decoder");
                let present = cursor.tail.advance_from(min)?;
                if !present {
                    *done = true;
                    *state = None;
                }
                Ok(present)
            }
        }
    }
    fn seek(&mut self, timestamp: i64, context: &QueryContext, floating: bool) -> Result<bool> {
        context.check()?;
        match &mut self.source {
            CursorSource::Tail {
                samples,
                position,
                exhausted,
            } => {
                if *exhausted {
                    return Ok(false);
                }
                if *position > 0 && samples[*position - 1].timestamp >= timestamp {
                    return Ok(true);
                }
                *position += samples[*position..].partition_point(|s| s.timestamp < timestamp);
                self.next(context, floating)
            }
            CursorSource::Encoded { state, done, .. } => {
                if *done {
                    return Ok(false);
                }
                if state.as_ref().is_some_and(|s| {
                    s.tail.current.is_some() && s.tail.decoder.current_timestamp() >= timestamp
                }) {
                    return Ok(true);
                }
                self.next_from(timestamp, context, floating)
            }
        }
    }
    fn take(
        &mut self,
        context: &QueryContext,
        floating: bool,
    ) -> Result<(Sample<SampleValue>, Option<MemoryReservation>)> {
        match &mut self.source {
            CursorSource::Tail {
                samples, position, ..
            } => copy_tail_sample(&samples[*position - 1], context, floating),
            CursorSource::Encoded { state, .. } => {
                let tail = &mut state.as_mut().expect("initialized encoded cursor").tail;
                let position = tail.position();
                Ok((tail.decoder.materialize(position)?, None))
            }
        }
    }

    // Consume the current sample as `take` does, without building its value.
    fn take_position(&mut self, floating: bool) -> Position {
        match &mut self.source {
            CursorSource::Tail {
                samples, position, ..
            } => {
                let sample = &samples[*position - 1];
                let (kind, float) = match &sample.value {
                    HeadValue::Float(value) => (ValueType::Float, *value),
                    HeadValue::Histogram(_) if floating => (ValueType::FloatHistogram, 0.0),
                    HeadValue::Histogram(_) => (ValueType::Histogram, 0.0),
                    HeadValue::FloatHistogram(_) => (ValueType::FloatHistogram, 0.0),
                };
                Position {
                    timestamp: sample.timestamp,
                    start_timestamp: sample.start_timestamp,
                    kind,
                    float,
                }
            }
            CursorSource::Encoded { state, .. } => state
                .as_ref()
                .expect("initialized encoded cursor")
                .tail
                .position(),
        }
    }

    // Build the sample `take_position` consumed; the source has not moved.
    fn materialize(
        &mut self,
        position: Position,
        context: &QueryContext,
        floating: bool,
    ) -> Result<(Sample<SampleValue>, Option<MemoryReservation>)> {
        match &mut self.source {
            CursorSource::Tail {
                samples,
                position: at,
                ..
            } => copy_tail_sample(&samples[*at - 1], context, floating),
            CursorSource::Encoded { state, .. } => Ok((
                state
                    .as_mut()
                    .expect("initialized encoded cursor")
                    .tail
                    .decoder
                    .materialize(position)?,
                None,
            )),
        }
    }

    fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        match &mut self.source {
            CursorSource::Tail {
                samples, position, ..
            } => match &samples[*position - 1].value {
                HeadValue::Histogram(value) => {
                    into.clone_from(value);
                    Ok(())
                }
                _ => {
                    Err(ErrorKind::InvalidData("current sample is not an integer histogram").into())
                }
            },
            CursorSource::Encoded { state, .. } => state
                .as_mut()
                .expect("initialized encoded cursor")
                .tail
                .decoder
                .write_histogram(into),
        }
    }

    fn write_float_histogram(&mut self, into: &mut FloatHistogram, floating: bool) -> Result<()> {
        match &mut self.source {
            CursorSource::Tail {
                samples, position, ..
            } => match &samples[*position - 1].value {
                HeadValue::FloatHistogram(value) => {
                    into.clone_from(value);
                    Ok(())
                }
                HeadValue::Histogram(value) if floating => {
                    crate::histogram_projection::float_from_integer_into(value, into);
                    Ok(())
                }
                _ => Err(ErrorKind::InvalidData("current sample is not a float histogram").into()),
            },
            CursorSource::Encoded { state, .. } => state
                .as_mut()
                .expect("initialized encoded cursor")
                .tail
                .decoder
                .write_float_histogram(into),
        }
    }
}

pub(crate) struct HeadSamples<'a> {
    disable_trimming: bool,
    float_histograms: bool,
    consecutive: bool,
    cursors: Vec<Cursor<'a>>,
    heap: Vec<usize>,
    group: Range<usize>,
    current: Option<usize>,
    last_time: i64,
    range: Range<i64>,
    deletion: Deletion<'a>,
    // First canonical interval that can cover the last tested timestamp.
    deletion_position: usize,
    context: QueryContext,
    // Deadline polling, see `QueryContext::check_polled`.
    poll: u8,
    memory: Option<MemoryReservation>,
    // Cursor, position and hint reset of the sample `advance_position` consumed.
    selected: Option<(usize, Position, bool)>,
}
impl<'a> HeadSamples<'a> {
    pub(crate) fn from_selection(
        selected: &HeadSelection<'a>,
        range: Range<i64>,
        context: QueryContext,
        disable_trimming: bool,
        float_histograms: bool,
    ) -> Result<Self> {
        let deletion = Deletion::for_series(
            selected.series,
            &selected.chunks,
            &range,
            disable_trimming,
            &context,
        )?;
        Self::from_chunks(
            selected.series,
            &selected.chunks,
            range,
            context,
            disable_trimming,
            float_histograms,
            deletion,
        )
    }

    pub(crate) fn from_raw_chunks(
        series: &'a HeadSeries,
        chunks: &[HeadChunkMeta],
        context: QueryContext,
        float_histograms: bool,
    ) -> Result<Self> {
        Self::from_chunks(
            series,
            chunks,
            i64::MIN..i64::MAX,
            context,
            true,
            float_histograms,
            Deletion::Canonical(&[]),
        )
    }

    pub(crate) fn from_chunks(
        series: &'a HeadSeries,
        chunks: &[HeadChunkMeta],
        range: Range<i64>,
        context: QueryContext,
        disable_trimming: bool,
        float_histograms: bool,
        deletion: Deletion<'a>,
    ) -> Result<Self> {
        // The chunk count is known: charge and allocate every cursor once.
        let memory = context.reserve(
            chunks
                .len()
                .checked_mul(size_of::<Cursor<'_>>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        let mut cursors = Vec::new();
        cursors
            .try_reserve_exact(chunks.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        for chunk in chunks {
            context.check()?;
            let source = match chunk.kind {
                SelectedHeadChunk::Disk(index) => {
                    let chunk = &series.chunks[index];
                    CursorSource::Encoded {
                        encoding: chunk.encoding,
                        data: EncodedSource::Persisted(&chunk.data),
                        state: None,
                        done: false,
                    }
                }
                SelectedHeadChunk::InOrder(index) => {
                    let chunk = &series.in_order_chunks[index];
                    if chunk.is_encoded() {
                        CursorSource::Encoded {
                            encoding: chunk.encoding,
                            data: EncodedSource::Bytes(&chunk.data),
                            state: None,
                            done: false,
                        }
                    } else {
                        CursorSource::Tail {
                            samples: &series.samples[chunk.range()],
                            position: 0,
                            exhausted: false,
                        }
                    }
                }
                SelectedHeadChunk::OutOfOrder(index) => CursorSource::Tail {
                    samples: &series.out_of_order[series.out_of_order_chunks[index].range()],
                    position: 0,
                    exhausted: false,
                },
            };
            cursors.push(Cursor {
                source,
                end_group: chunk.end_group,
                min_time: chunk.min,
                max_time: chunk.max,
            });
        }
        Ok(Self {
            disable_trimming,
            float_histograms,
            consecutive: false,
            cursors,
            heap: Vec::new(),
            group: 0..0,
            current: None,
            last_time: i64::MIN,
            range,
            deletion,
            deletion_position: 0,
            context,
            poll: 0,
            memory: Some(memory),
            selected: None,
        })
    }
    #[cfg(test)]
    pub(crate) fn new(
        series: &'a crate::head::HeadSeries,
        range: Range<i64>,
        context: QueryContext,
        disable_trimming: bool,
    ) -> Result<Self> {
        let selection = HeadSelection::new(
            series,
            &HeadWindow {
                range: range.clone(),
                selection: range.clone(),
                in_order_start: range.start,
                include_ooo: true,
            },
            &QueryContext::new(crate::QueryOptions::default()),
        )?;
        Self::from_selection(&selection, range, context, disable_trimming, false)
    }
    // Go compares timestamps alone. Equal keys keep their heap insertion shape;
    // adding a reference tie-breaker would change which duplicate value survives.
    fn push(&mut self, index: usize) -> Result<()> {
        reserve_slot(
            &mut self.heap,
            self.memory.as_mut().expect("live iterator"),
            &self.context,
        )?;
        self.heap.push(index);
        let mut child = self.heap.len() - 1;
        while child > 0 {
            let parent = (child - 1) / 2;
            if !self.less(child, parent) {
                break;
            }
            self.heap.swap(child, parent);
            child = parent;
        }
        Ok(())
    }
    fn less(&self, left: usize, right: usize) -> bool {
        self.cursors[self.heap[left]].timestamp() < self.cursors[self.heap[right]].timestamp()
    }
    fn pop(&mut self) -> Option<usize> {
        let last = self.heap.len().checked_sub(1)?;
        self.heap.swap(0, last);
        let result = self.heap.pop();
        let mut parent = 0usize;
        while let Some(left) = parent.checked_mul(2usize).and_then(|n| n.checked_add(1)) {
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let child = if right < self.heap.len() && self.less(right, left) {
                right
            } else {
                left
            };
            if !self.less(child, parent) {
                break;
            }
            self.heap.swap(parent, child);
            parent = child;
        }
        result
    }

    fn start_group(&mut self) -> Result<bool> {
        if self.group.end == self.cursors.len() {
            return Ok(false);
        }
        let start = self.group.end;
        let mut end = start + 1;
        while !self.cursors[end - 1].end_group {
            end += 1;
        }
        self.group = start..end;
        self.last_time = i64::MIN;
        self.current = Some(start);
        self.heap.clear();
        let min_time = self.cursors[start].min_time;
        let max_time = self.cursors[start..end]
            .iter()
            .map(|cursor| cursor.max_time)
            .max()
            .expect("nonempty group");
        if let Some(intervals) = self.deletion.ordered() {
            intervals.set_bounds(min_time, max_time, Some(&self.context))?;
        }
        for index in start + 1..end {
            self.context.check()?;
            if self.cursors[index].next(&self.context, self.float_histograms)? {
                self.push(index)?;
            }
        }
        Ok(true)
    }

    fn next_raw(&mut self) -> Result<Option<usize>> {
        let mut changed = false;
        loop {
            // Per sample, including skipped ones: poll the clock.
            self.context.check_polled(&mut self.poll)?;
            if self.current.is_none() {
                changed = true;
                if !self.start_group()? {
                    return Ok(None);
                }
            }
            let current = self.current.expect("initialized group");
            if self.group.len() == 1 {
                // A lone cursor skips samples every caller drops for trimming.
                let min = if self.disable_trimming || self.deletion.ordered().is_some() {
                    i64::MIN
                } else {
                    self.range.start
                };
                if self.cursors[current].next_from(min, &self.context, self.float_histograms)? {
                    self.consecutive = true;
                    return Ok(Some(current));
                }
            } else if self.cursors[current].next(&self.context, self.float_histograms)? {
                let timestamp = self.cursors[current].timestamp();
                if timestamp == self.last_time {
                    continue;
                }
                if self
                    .heap
                    .first()
                    .is_none_or(|&index| timestamp < self.cursors[index].timestamp())
                {
                    self.last_time = timestamp;
                    self.consecutive = !changed;
                    return Ok(Some(current));
                }
                self.push(current)?;
            }
            self.current = self.pop();
            changed = true;
            if let Some(current) = self.current {
                let timestamp = self.cursors[current].timestamp();
                if timestamp != self.last_time {
                    self.last_time = timestamp;
                    self.consecutive = false;
                    return Ok(Some(current));
                }
            }
        }
    }

    fn seek_raw(&mut self, timestamp: i64) -> Result<Option<usize>> {
        let Some(current) = self.current else {
            return Ok(None);
        };
        if self.cursors[current].timestamp() >= timestamp {
            return Ok(Some(current));
        }
        if self.group.len() == 1 {
            if self.cursors[current].seek(timestamp, &self.context, self.float_histograms)? {
                return Ok(Some(current));
            }
            self.current = None;
            return Ok(None);
        }
        self.consecutive = false;
        self.heap.clear();
        for index in self.group.clone() {
            self.context.check()?;
            if self.cursors[index].seek(timestamp, &self.context, self.float_histograms)? {
                self.push(index)?;
            }
        }
        self.current = self.pop();
        if let Some(current) = self.current {
            self.last_time = self.cursors[current].timestamp();
        }
        Ok(self.current)
    }

    pub(crate) fn advance(
        &mut self,
        seek: Option<i64>,
    ) -> Result<Option<(Sample<SampleValue>, Option<MemoryReservation>)>> {
        if self.memory.is_none() {
            return Ok(None);
        }
        self.advance_with_mode(seek, true)
    }

    #[cfg(test)]
    pub(crate) fn seek_from_current(
        &mut self,
        timestamp: i64,
    ) -> Result<Option<(Sample<SampleValue>, Option<MemoryReservation>)>> {
        self.advance_with_mode(Some(timestamp), false)
    }

    fn advance_with_mode(
        &mut self,
        seek: Option<i64>,
        consume: bool,
    ) -> Result<Option<(Sample<SampleValue>, Option<MemoryReservation>)>> {
        if self.memory.is_none() {
            return Ok(None);
        }
        let result = self
            .select(seek, consume)
            .and_then(|index| index.map(|index| self.take(index)).transpose());
        self.fuse(result)
    }

    /// Advance like `advance` or, with `consume` false, `seek_from_current`,
    /// without building the value; [`Self::materialize`] and the write
    /// methods then read the consumed sample from its cursor.
    pub(crate) fn advance_position(
        &mut self,
        seek: Option<i64>,
        consume: bool,
    ) -> Result<Option<Position>> {
        Ok(self
            .advance_kind(seek, consume)?
            .and_then(|_| self.selected_position()))
    }

    /// [`Self::advance_position`] returning only the sample's type, which
    /// fits in registers; [`Self::selected_position`] reads the rest.
    pub(crate) fn advance_kind(
        &mut self,
        seek: Option<i64>,
        consume: bool,
    ) -> Result<Option<ValueType>> {
        if self.memory.is_none() {
            return Ok(None);
        }
        let result = self.select(seek, consume).map(|index| {
            index.map(|index| {
                let position = self.cursors[index].take_position(self.float_histograms);
                self.selected = Some((index, position, !self.consecutive));
                position.kind
            })
        });
        self.fuse(result)
    }

    /// The sample the last advance consumed.
    #[inline]
    pub(crate) fn selected_position(&self) -> Option<Position> {
        self.selected.map(|(_, position, _)| position)
    }

    /// Build the sample the last `advance_position` consumed.
    pub(crate) fn materialize(
        &mut self,
    ) -> Result<(Sample<SampleValue>, Option<MemoryReservation>)> {
        let (index, position, forget) = self.selected.take().expect("selected head sample");
        let (mut sample, memory) =
            self.cursors[index].materialize(position, &self.context, self.float_histograms)?;
        if forget {
            sample.value.forget_counter_reset();
        }
        Ok((sample, memory))
    }

    /// Write the integer histogram the last `advance_position` consumed.
    pub(crate) fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        let (index, _, forget) = self.selected.expect("selected head sample");
        self.cursors[index].write_histogram(into)?;
        if forget && into.counter_reset_hint != CounterResetHint::Gauge {
            into.counter_reset_hint = CounterResetHint::Unknown;
        }
        Ok(())
    }

    /// Write the float histogram the last `advance_position` consumed.
    pub(crate) fn write_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        let (index, _, forget) = self.selected.expect("selected head sample");
        self.cursors[index].write_float_histogram(into, self.float_histograms)?;
        if forget && into.counter_reset_hint != CounterResetHint::Gauge {
            into.counter_reset_hint = CounterResetHint::Unknown;
        }
        Ok(())
    }

    // Errors and exhaustion end the iterator and release its state.
    fn fuse<T>(&mut self, result: Result<Option<T>>) -> Result<Option<T>> {
        if !matches!(result, Ok(Some(_))) {
            self.selected = None;
            self.cursors = Vec::new();
            self.heap = Vec::new();
            self.current = None;
            self.memory = None;
            self.deletion = Deletion::Canonical(&[]);
        }
        result
    }

    // Position the cursors and pick the one holding the next visible sample.
    fn select(&mut self, seek: Option<i64>, consume: bool) -> Result<Option<usize>> {
        self.selected = None;
        if self.deletion.ordered().is_some() {
            return match seek {
                None => self.next_ordered(),
                Some(target) => self.seek_ordered(target, consume),
            };
        }
        let mut positioned = if !consume {
            if let Some(target) = seek {
                self.seek_raw(target)?
            } else {
                None
            }
        } else {
            None
        };
        loop {
            let next = if positioned.is_some() {
                positioned.take()
            } else {
                self.next_raw()?
            };
            let Some(mut index) = next else {
                return Ok(None);
            };
            let timestamp = self.cursors[index].timestamp();
            if (!self.disable_trimming && timestamp < self.range.start)
                || self.canonical_covers(timestamp)
            {
                continue;
            }
            let Some(target) = seek.filter(|&target| timestamp < target) else {
                // The checks above already cover the lower range and deletions.
                if self.disable_trimming || timestamp < self.range.end {
                    return Ok(Some(index));
                }
                continue;
            };
            let Some(found) = self.seek_raw(target)? else {
                continue;
            };
            index = found;
            let timestamp = self.cursors[index].timestamp();
            // Go deletes samples past the range and keeps decoding, so later
            // payload errors in selected chunks still surface.
            if (self.disable_trimming || timestamp >= self.range.start)
                && (self.disable_trimming || timestamp < self.range.end)
                && !self.canonical_covers(timestamp)
            {
                return Ok(Some(index));
            }
        }
    }

    // `tombstones::covers` for one timestamp, walking forward from the last
    // tested one and searching again when timestamps go back.
    #[inline]
    fn canonical_covers(&mut self, timestamp: i64) -> bool {
        let Deletion::Canonical(intervals) = self.deletion else {
            return false;
        };
        let mut position = self.deletion_position;
        if position > 0 && *intervals[position - 1].end() >= timestamp {
            position = intervals.partition_point(|interval| *interval.end() < timestamp);
        }
        while intervals
            .get(position)
            .is_some_and(|interval| *interval.end() < timestamp)
        {
            position += 1;
        }
        self.deletion_position = position;
        intervals
            .get(position)
            .is_some_and(|interval| *interval.start() <= timestamp)
    }

    fn take(&mut self, index: usize) -> Result<(Sample<SampleValue>, Option<MemoryReservation>)> {
        let (mut sample, memory) =
            self.cursors[index].take(&self.context, self.float_histograms)?;
        if !self.consecutive {
            sample.value.forget_counter_reset();
        }
        Ok((sample, memory))
    }

    // Go DeletedIterator.Next over the current group; clipping replaces trimming.
    fn next_ordered(&mut self) -> Result<Option<usize>> {
        loop {
            let Some(index) = self.next_raw()? else {
                return Ok(None);
            };
            let timestamp = self.cursors[index].timestamp();
            let intervals = self.deletion.ordered().expect("ordered deletion");
            if !intervals.deleted(timestamp) {
                return Ok(Some(index));
            }
        }
    }

    // A consuming seek is Go Next followed by Seek. Otherwise only Seek runs,
    // starting from the sample returned last. Go's DeletedIterator.Seek checks
    // interval endpoints in a different order than Next.
    fn seek_ordered(&mut self, target: i64, consume: bool) -> Result<Option<usize>> {
        let mut next = consume;
        loop {
            if next {
                let Some(index) = self.next_ordered()? else {
                    return Ok(None);
                };
                if self.cursors[index].timestamp() >= target {
                    return Ok(Some(index));
                }
            }
            next = true;
            if let Some(index) = self.seek_raw(target)? {
                let timestamp = self.cursors[index].timestamp();
                let intervals = self.deletion.ordered().expect("ordered deletion");
                if !intervals.deleted_after_seek(timestamp) {
                    return Ok(Some(index));
                }
            }
        }
    }
}

/// The samples of a selection whose only chunk is an encoded in-order chunk
/// of a series without tombstones, read as [`HeadSamples`] reads one cursor,
/// without its cursor and heap layers.
enum LoneState<'a> {
    Pending {
        encoding: u8,
        data: &'a [u8],
        float_histograms: bool,
    },
    Active(ChunkSamples<'a>),
    Done,
}

pub(crate) struct LoneChunk<'a> {
    state: LoneState<'a>,
    range: Range<i64>,
    disable_trimming: bool,
    // The type of the sample the last advance stopped on; the decoder holds it.
    current: Option<ValueType>,
    // Charged as `HeadSamples` charges one cursor plus its lazy decoder, and
    // released at the end.
    memory: Option<MemoryReservation>,
}

impl<'a> LoneChunk<'a> {
    /// The lone chunk form of `selected`, or None when it needs [`HeadSamples`].
    pub(crate) fn new(
        selected: &HeadSelection<'a>,
        range: Range<i64>,
        context: &QueryContext,
        disable_trimming: bool,
        float_histograms: bool,
    ) -> Option<Result<Self>> {
        let [chunk] = &selected.chunks[..] else {
            return None;
        };
        let SelectedHeadChunk::InOrder(index) = chunk.kind else {
            return None;
        };
        let series = selected.series;
        let data = &series.in_order_chunks[index];
        if !data.is_encoded() || !series.tombstones.as_slice().is_empty() {
            return None;
        }
        // The charge and checks of `HeadSamples::from_chunks` for one cursor.
        let build = || {
            let memory = context.reserve(size_of::<Cursor<'_>>())?;
            context.check()?;
            Ok(Self {
                state: LoneState::Pending {
                    encoding: data.encoding,
                    data: &data.data,
                    float_histograms,
                },
                range,
                disable_trimming,
                current: None,
                memory: Some(memory),
            })
        };
        Some(build())
    }

    /// Advance to the next sample in range or, with `seek`, to the first one
    /// at or after it, as [`HeadSamples::advance_kind`] does with one cursor.
    #[inline]
    pub(crate) fn advance_kind(
        &mut self,
        seek: Option<i64>,
        context: &QueryContext,
    ) -> Result<Option<ValueType>> {
        let result = self.select(seek, context);
        if !matches!(result, Ok(Some(_))) {
            self.state = LoneState::Done;
            self.current = None;
            self.memory = None;
        }
        result
    }

    #[inline]
    fn select(&mut self, seek: Option<i64>, context: &QueryContext) -> Result<Option<ValueType>> {
        self.current = None;
        if self.memory.is_none() {
            return Ok(None);
        }
        let min = if self.disable_trimming {
            i64::MIN
        } else {
            self.range.start
        };
        loop {
            context.check()?;
            if let LoneState::Pending {
                encoding,
                data,
                float_histograms,
            } = self.state
            {
                let allowance = encoded_chunk_allowance(context, encoding, data.len())?;
                self.memory
                    .as_mut()
                    .expect("live lone chunk")
                    .grow(context, allowance)?;
                self.state = LoneState::Active(
                    ChunkSamples::new(encoding, data)?.project_float_histograms(float_histograms),
                );
            }
            let LoneState::Active(decoder) = &mut self.state else {
                return Ok(None);
            };
            let Some(mut kind) = decoder.step_from(min).transpose()? else {
                return Ok(None);
            };
            let mut timestamp = decoder.current_timestamp();
            if let Some(target) = seek.filter(|&target| timestamp < target) {
                // `Cursor::seek` on an encoded chunk.
                context.check()?;
                let Some(found) = decoder.step_from(target).transpose()? else {
                    return Ok(None);
                };
                kind = found;
                timestamp = decoder.current_timestamp();
            }
            // Go deletes samples past the range and keeps decoding, so later
            // payload errors in the chunk still surface.
            if self.disable_trimming || timestamp < self.range.end {
                self.current = Some(kind);
                return Ok(Some(kind));
            }
        }
    }

    /// The sample the last advance returned.
    #[inline]
    pub(crate) fn position(&self) -> Option<Position> {
        let LoneState::Active(decoder) = &self.state else {
            return None;
        };
        Some(Position {
            timestamp: decoder.current_timestamp(),
            start_timestamp: decoder.current_start(),
            kind: self.current?,
            float: decoder.current_float(),
        })
    }

    /// Build the sample the last advance returned.
    #[inline]
    pub(crate) fn materialize(&mut self) -> Result<Sample<SampleValue>> {
        let position = self.position().expect("advanced lone chunk");
        let LoneState::Active(decoder) = &mut self.state else {
            unreachable!("initialized lone chunk");
        };
        decoder.materialize(position)
    }

    pub(crate) fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        let LoneState::Active(decoder) = &mut self.state else {
            unreachable!("initialized lone chunk");
        };
        decoder.write_histogram(into)
    }

    pub(crate) fn write_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        let LoneState::Active(decoder) = &mut self.state else {
            unreachable!("initialized lone chunk");
        };
        decoder.write_float_histogram(into)
    }
}

fn copy_tail_sample(
    sample: &HeadSample,
    context: &QueryContext,
    float_histograms: bool,
) -> Result<(Sample<SampleValue>, Option<MemoryReservation>)> {
    let bytes = sample_heap_bytes(sample)?;
    let memory = if bytes == 0 {
        None
    } else {
        Some(context.reserve(bytes)?)
    };
    let output = if float_histograms && let HeadValue::Histogram(h) = &sample.value {
        Sample {
            timestamp: sample.timestamp,
            start_timestamp: sample.start_timestamp,
            value: SampleValue::FloatHistogram(Box::new(
                crate::histogram_projection::float_from_integer(h),
            )),
        }
    } else {
        sample.to_sample()
    };
    Ok((output, memory))
}
pub(crate) fn sample_heap_bytes(sample: &HeadSample) -> Result<usize> {
    Ok(match &sample.value {
        HeadValue::Float(_) => 0,
        HeadValue::Histogram(value) => histogram_memory(
            value.positive_spans.len(),
            value.negative_spans.len(),
            value.positive_buckets.len(),
            value.negative_buckets.len(),
            value.custom_values.len(),
        )?,
        HeadValue::FloatHistogram(value) => histogram_memory(
            value.positive_spans.len(),
            value.negative_spans.len(),
            value.positive_buckets.len(),
            value.negative_buckets.len(),
            value.custom_values.len(),
        )?,
    })
}
fn histogram_memory(
    positive_spans: usize,
    negative_spans: usize,
    positive_buckets: usize,
    negative_buckets: usize,
    custom: usize,
) -> Result<usize> {
    let spans = positive_spans
        .checked_add(negative_spans)
        .and_then(|n| n.checked_mul(size_of::<crate::Span>()));
    let buckets = positive_buckets
        .checked_add(negative_buckets)
        .and_then(|n| n.checked_add(custom))
        .and_then(|n| n.checked_mul(size_of::<u64>()));
    spans
        .zip(buckets)
        .and_then(|(a, b)| a.checked_add(b))
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CancellationToken, QueryOptions,
        head::{HeadChunk, HeadValue},
    };

    fn series() -> crate::head::HeadSeries {
        crate::head::HeadSeries {
            reference: 0,
            in_order_chunks: Vec::new(),
            labels: Vec::new().into(),
            chunks: Vec::new(),
            samples: Vec::new(),
            tombstones: Default::default(),
            open_snapshot_chunk: false,
            restored_state: None,
            out_of_order: [1, 3, 2, 3]
                .into_iter()
                .map(|timestamp| HeadSample {
                    timestamp,
                    start_timestamp: None,
                    value: HeadValue::Float(timestamp as f64),
                })
                .collect(),
            out_of_order_chunks: vec![
                crate::head::ReplayedChunk::new(0..2, 4, 0),
                crate::head::ReplayedChunk::new(2..4, 4, 0),
            ],
            out_of_order_active_start: 4,
        }
    }

    fn in_order(times: &[i64], tombstones: &[RangeInclusive<i64>]) -> HeadSeries {
        let mut series = series();
        series.out_of_order.clear();
        series.out_of_order_chunks.clear();
        series.out_of_order_active_start = 0;
        series.samples = times
            .iter()
            .map(|&timestamp| HeadSample {
                timestamp,
                start_timestamp: None,
                value: HeadValue::Float(timestamp as f64),
            })
            .collect();
        series.in_order_chunks = vec![crate::head::ReplayedChunk::new(0..times.len(), 1, 0)];
        series.tombstones = crate::tombstones::IntervalSet::from_encoded(tombstones.to_vec());
        series
    }

    // One encoded in-order chunk, as the head publishes its open chunk.
    fn encoded(
        encoding: crate::FloatChunkEncoding,
        samples: &[(i64, Option<i64>)],
        truncate: usize,
    ) -> Result<HeadSeries> {
        let mut series = in_order(&[], &[]);
        series.samples.clear();
        let mut bytes = crate::scalar_chunk::encode(
            encoding,
            samples.iter().map(|&(timestamp, start_timestamp)| Sample {
                timestamp,
                start_timestamp,
                value: timestamp as f64 / 3.0,
            }),
        )?;
        bytes.truncate(bytes.len() - truncate);
        let tag = match encoding {
            crate::FloatChunkEncoding::Xor => 1,
            crate::FloatChunkEncoding::Xor2 => 4,
        };
        let mut chunk = crate::head::ReplayedChunk::new(0..0, tag, 0);
        chunk.data = bytes.into();
        chunk.min_time = samples[0].0;
        chunk.max_time = samples[samples.len() - 1].0;
        chunk.count = samples.len();
        series.in_order_chunks = vec![chunk];
        Ok(series)
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Next,
        Seek(i64),
        Advance,
    }

    // Run `steps` on a lone head source, recording results and the bytes
    // reserved after each step.
    fn run_lone(
        series: &HeadSeries,
        range: Range<i64>,
        disable_trimming: bool,
        float_histograms: bool,
        lone: bool,
        steps: &[Step],
    ) -> Option<Vec<String>> {
        use crate::sample_merge::{SingleHead, SingleHeadSource};
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(1 << 20),
            ..Default::default()
        });
        let window = HeadWindow {
            range: range.clone(),
            in_order_start: range.start,
            include_ooo: false,
            selection: range.clone(),
        };
        let selected = HeadSelection::new(series, &window, &context).ok()?;
        let mut out = Vec::new();
        let built = (|| -> Result<SingleHead<'_>> {
            let memory = SingleHead::reserve(&context)?;
            let source = if lone {
                SingleHeadSource::Chunk(
                    LoneChunk::new(
                        &selected,
                        range.clone(),
                        &context,
                        disable_trimming,
                        float_histograms,
                    )
                    .ok_or(ErrorKind::InvalidData("no lone chunk"))??,
                )
            } else {
                SingleHeadSource::Samples(Box::new(HeadSamples::from_selection(
                    &selected,
                    range.clone(),
                    context.clone(),
                    disable_trimming,
                    float_histograms,
                )?))
            };
            SingleHead::new(
                context.clone(),
                memory,
                std::sync::Arc::new(context.reserve(0)?),
                source,
            )
        })();
        let mut head = match built {
            Ok(head) => head,
            Err(error) => return Some(vec![format!("open {:?}", error.kind())]),
        };
        out.push(format!("open {}", context.reserved()));
        for &step in steps {
            let result = match step {
                Step::Next => head.next(None).map(|sample| format!("{sample:?}")),
                Step::Seek(target) => head.next(Some(target)).map(|sample| format!("{sample:?}")),
                Step::Advance => head
                    .advance_kind()
                    .map(|kind| format!("{kind:?} {:?}", kind.and(head.position()))),
            };
            out.push(format!(
                "{step:?} {:?} {}",
                result.map_err(|error| format!("{:?}", error.kind())),
                context.reserved()
            ));
        }
        Some(out)
    }

    #[test]
    fn lone_chunk_reads_like_head_samples() -> Result<()> {
        let times: Vec<i64> = (0..12).map(|i| 1000 + i * 15).collect();
        let bounds = [
            i64::MIN,
            0,
            1000,
            1001,
            1030,
            1044,
            1045,
            1165,
            2000,
            i64::MAX,
        ];
        let mut targets: Vec<i64> = vec![i64::MIN, 999, 1000, 1007, 1060, 1164, 1165, 5000];
        targets.extend(&times);
        let plans: Vec<Vec<Step>> = std::iter::once(vec![Step::Next; 14])
            .chain(std::iter::once(vec![Step::Advance; 14]))
            .chain(targets.iter().map(|&target| {
                vec![
                    Step::Next,
                    Step::Seek(target),
                    Step::Advance,
                    Step::Seek(target),
                    Step::Next,
                    Step::Seek(target + 20),
                    Step::Next,
                ]
            }))
            .collect();
        let mut compared = 0;
        for encoding in [
            crate::FloatChunkEncoding::Xor,
            crate::FloatChunkEncoding::Xor2,
        ] {
            let samples: Vec<(i64, Option<i64>)> = times
                .iter()
                .map(|&t| {
                    let start = match encoding {
                        crate::FloatChunkEncoding::Xor => None,
                        crate::FloatChunkEncoding::Xor2 => Some(t - 7),
                    };
                    (t, start)
                })
                .collect();
            // Truncated payloads fail at construction or in the middle.
            for truncate in [0, 1, 3, 6] {
                let series = encoded(encoding, &samples, truncate)?;
                for (&start, &end) in bounds
                    .iter()
                    .flat_map(|a| bounds.iter().map(move |b| (a, b)))
                {
                    for disable_trimming in [false, true] {
                        for float_histograms in [false, true] {
                            for plan in &plans {
                                let run = |lone| {
                                    run_lone(
                                        &series,
                                        start..end,
                                        disable_trimming,
                                        float_histograms,
                                        lone,
                                        plan,
                                    )
                                };
                                let Some(general) = run(false) else {
                                    continue;
                                };
                                let lone = run(true).expect("same selection");
                                // An empty selection has no lone chunk.
                                if lone == ["open InvalidData(\"no lone chunk\")"] {
                                    continue;
                                }
                                assert_eq!(
                                    lone, general,
                                    "{encoding:?} -{truncate} {start}..{end} untrimmed \
                                     {disable_trimming} {plan:?}"
                                );
                                compared += 1;
                            }
                        }
                    }
                }
            }
        }
        assert!(compared > 1000, "{compared}");
        Ok(())
    }

    #[test]
    fn lone_chunk_needs_one_encoded_in_order_chunk() -> Result<()> {
        let range = 0..i64::MAX;
        let window = HeadWindow {
            range: range.clone(),
            in_order_start: 0,
            include_ooo: true,
            selection: range.clone(),
        };
        let context = QueryContext::new(QueryOptions::default());
        let lone = |series: &HeadSeries| -> Result<bool> {
            let selected = HeadSelection::new(series, &window, &context)?;
            Ok(LoneChunk::new(&selected, range.clone(), &context, false, false).is_some())
        };
        let samples = [(10, None), (20, None)];
        let one = encoded(crate::FloatChunkEncoding::Xor, &samples, 0)?;
        assert!(lone(&one)?);
        // Tombstones, decoded samples and out-of-order chunks need the general path.
        let mut deleted = one;
        deleted.tombstones =
            crate::tombstones::IntervalSet::from_encoded(vec![RangeInclusive::new(15, 15)]);
        assert!(!lone(&deleted)?);
        assert!(!lone(&in_order(&[10, 20], &[]))?);
        assert!(!lone(&series())?);
        Ok(())
    }

    #[test]
    fn single_chunk_selection_matches_the_general_build() -> Result<()> {
        let key = |selection: &HeadSelection<'_>| -> Vec<(i64, i64, bool)> {
            selection
                .chunks
                .iter()
                .map(|chunk| {
                    assert!(matches!(chunk.kind, SelectedHeadChunk::InOrder(0)));
                    (chunk.min, chunk.max, chunk.end_group)
                })
                .collect()
        };
        // The last one deletes the whole chunk, up to its open upper bound.
        let tombstones: [&[RangeInclusive<i64>]; 4] = [
            &[],
            &[RangeInclusive::new(0, 25)],
            &[RangeInclusive::new(15, i64::MAX)],
            &[RangeInclusive::new(5, i64::MAX)],
        ];
        let mut checked = 0;
        for deleted in tombstones {
            let series = in_order(&[10, 20, 30], deleted);
            let bounds = [i64::MIN, 0, 10, 11, 20, 30, 31, 40, i64::MAX];
            for (&start, &end) in bounds
                .iter()
                .flat_map(|a| bounds.iter().map(move |b| (a, b)))
            {
                for in_order_start in [i64::MIN, 10, 25, 30, 31] {
                    for selection in [start..end, 15..25, 31..40] {
                        for include_ooo in [false, true] {
                            let window = HeadWindow {
                                range: start..end,
                                in_order_start,
                                include_ooo,
                                selection: selection.clone(),
                            };
                            for query_filters in [false, true] {
                                let context = QueryContext::new(QueryOptions {
                                    max_memory_bytes: Some(1 << 20),
                                    ..Default::default()
                                });
                                let fast = HeadSelection::single(
                                    &series,
                                    &window,
                                    &context,
                                    query_filters,
                                )?
                                .expect("one in-order chunk");
                                let fast_bytes = context.reserved();
                                let general = HeadSelection::general(
                                    &series,
                                    &window,
                                    &context,
                                    query_filters,
                                )?;
                                let general_bytes = context.reserved() - fast_bytes;
                                assert_eq!(
                                    key(&fast),
                                    key(&general),
                                    "{start}..{end} from {in_order_start}"
                                );
                                assert_eq!(fast_bytes, general_bytes);
                                checked += usize::from(!general.chunks.is_empty());
                                // Shared, the inline chunk is charged once, so
                                // a fast selection never needs more memory.
                                let inline = match fast.chunks {
                                    SelectedChunks::One(_) => size_of::<HeadChunkMeta>(),
                                    SelectedChunks::Many(_) => 0,
                                };
                                let before = context.reserved();
                                let fast = fast.into_shared(&context)?;
                                let fast_shared = context.reserved() - before;
                                let general = general.into_shared(&context)?;
                                let general_shared = context.reserved() - before - fast_shared;
                                assert_eq!(
                                    fast_bytes + fast_shared + inline,
                                    general_bytes + general_shared
                                );
                                drop((fast, general));
                            }
                        }
                    }
                }
            }
        }
        // Both selected and dropped chunks were compared.
        assert!(checked > 0);
        // Other series shapes take the general path.
        let mut sealed = in_order(&[10, 20, 30], &[]);
        sealed.in_order_chunks = vec![
            crate::head::ReplayedChunk::new(0..2, 1, 0),
            crate::head::ReplayedChunk::new(2..3, 1, 0),
        ];
        let window = HeadWindow {
            range: 0..40,
            in_order_start: 0,
            include_ooo: true,
            selection: 0..40,
        };
        let context = QueryContext::new(QueryOptions::default());
        assert!(HeadSelection::single(&sealed, &window, &context, true)?.is_none());
        assert!(HeadSelection::single(&series(), &window, &context, true)?.is_none());
        Ok(())
    }

    #[test]
    fn reversed_tombstones_use_go_next_and_seek_cursors() -> Result<()> {
        // Go block oracle case 6, applied to the open in-order head chunk.
        let series = in_order(
            &[0, 10, 20, 30, 40, 50],
            &[0..=0, RangeInclusive::new(50, 30)],
        );
        let context = || QueryContext::new(QueryOptions::default());
        let times = |samples: &mut HeadSamples<'_>| -> Result<Vec<i64>> {
            let mut times = Vec::new();
            while let Some((sample, _)) = samples.advance(None)? {
                times.push(sample.timestamp);
            }
            Ok(times)
        };
        let mut samples = HeadSamples::new(&series, 15..35, context(), false)?;
        assert_eq!(times(&mut samples)?, [20, 30]);
        let mut samples = HeadSamples::new(&series, 15..35, context(), false)?;
        let found = samples.advance(Some(40))?.map(|(s, _)| s.timestamp);
        assert_eq!(found, Some(40));
        // Seeking from the returned position skips Go's extra Next.
        let mut samples = HeadSamples::new(&series, 15..35, context(), false)?;
        assert_eq!(samples.advance(None)?.map(|(s, _)| s.timestamp), Some(20));
        let found = samples.seek_from_current(40)?.map(|(s, _)| s.timestamp);
        assert_eq!(found, Some(40));
        // Untrimmed queries add no clipping intervals.
        let mut samples = HeadSamples::new(&series, 15..35, context(), true)?;
        assert_eq!(times(&mut samples)?, [10, 20, 30, 40, 50]);
        Ok(())
    }

    #[test]
    fn reversed_tombstone_workspace_is_charged_and_released() -> Result<()> {
        const LIMIT: usize = 8192;
        let series = in_order(&[0, 10, 20], &[RangeInclusive::new(5, 1)]);
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut samples = HeadSamples::new(&series, 0..30, context.clone(), false)?;
        assert!(context.reserve(LIMIT).is_err());
        while samples.advance(None)?.is_some() {}
        // Exhaustion releases the interval buffers before the iterator drops.
        drop(context.reserve(LIMIT)?);
        let full = context.reserve(LIMIT)?;
        assert!(matches!(
            (HeadSamples::new(&series, 0..30, context.clone(), false))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        drop(full);
        let cancellation = CancellationToken::new();
        let cancelled = QueryContext::new(QueryOptions {
            cancellation: cancellation.clone(),
            ..Default::default()
        });
        let mut samples = HeadSamples::new(&series, 0..30, cancelled, false)?;
        cancellation.cancel();
        assert!(matches!(
            (samples.advance(Some(10))).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(samples.advance(None)?.is_none());
        Ok(())
    }

    #[test]
    fn persisted_composite_failure_and_cancellation_release_all_decoders() -> Result<()> {
        const LIMIT: usize = 10_000;
        for corrupt in [false, true] {
            let mut series = series();
            let encoded = crate::EncodedChunk::from_float_samples(
                crate::FloatChunkEncoding::Xor,
                [
                    Sample {
                        timestamp: 1,
                        start_timestamp: None,
                        value: 100.,
                    },
                    Sample {
                        timestamp: 5,
                        start_timestamp: None,
                        value: 500.,
                    },
                ],
            )?;
            series.chunks.push(HeadChunk {
                out_of_order: true,
                encoding: 1,
                data: if corrupt {
                    vec![0, 1].into()
                } else {
                    encoded.bytes().into()
                },
                min_time: 1,
                max_time: 5,
                min_valid_time: i64::MIN,
            });
            let cancellation = CancellationToken::new();
            let context = QueryContext::new(QueryOptions {
                max_memory_bytes: Some(LIMIT),
                cancellation: cancellation.clone(),
                ..Default::default()
            });
            let mut samples = HeadSamples::new(&series, 0..6, context.clone(), false)?;
            if corrupt {
                assert!(matches!(
                    (samples.advance(None)).as_ref().map_err(|e| e.kind()),
                    Err(ErrorKind::UnexpectedEof)
                ));
            } else {
                assert!(samples.advance(None)?.is_some());
                assert!(context.reserve(LIMIT).is_err());
                cancellation.cancel();
                assert!(matches!(
                    (samples.advance(None)).as_ref().map_err(|e| e.kind()),
                    Err(ErrorKind::Cancelled)
                ));
            }
            assert!(samples.advance(None)?.is_none());
            assert!(samples.memory.is_none());
            assert!(samples.cursors.is_empty());
            assert!(samples.heap.is_empty());
            // Cancellation remains permanent, so a fresh reservation can check
            // the shared account only in the uncancelled case.
            if corrupt {
                drop(context.reserve(LIMIT)?);
            }
        }
        Ok(())
    }

    #[test]
    fn query_workspace_is_reusable_after_exhaustion_or_heap_allocation_failure() -> Result<()> {
        let series = series();
        for limit in [4096, std::mem::size_of::<Cursor<'_>>() * 2] {
            let context = QueryContext::new(QueryOptions {
                max_memory_bytes: Some(limit),
                ..Default::default()
            });
            let mut samples = HeadSamples::new(&series, 0..4, context.clone(), false)?;
            let mut times = Vec::new();
            let mut failed = false;
            loop {
                match samples.advance(None) {
                    Ok(Some(sample)) => times.push(sample.0.timestamp),
                    Ok(None) => break,
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::LimitExceeded {
                                resource: "memory bytes",
                                ..
                            }
                        ) =>
                    {
                        failed = true;
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            assert_eq!(failed, limit < 4096);
            if !failed {
                assert_eq!(times, [1, 2, 3]);
            }
            let _full_budget = context.reserve(limit)?;
            assert!(samples.advance(None)?.is_none());
        }
        Ok(())
    }

    #[test]
    fn cancellation_after_construction_fuses_the_ooo_iterator() -> Result<()> {
        let series = series();
        let cancellation = CancellationToken::new();
        let context = QueryContext::new(QueryOptions {
            cancellation: cancellation.clone(),
            ..Default::default()
        });
        let mut samples = HeadSamples::new(&series, 0..4, context, false)?;
        cancellation.cancel();
        assert!(matches!(
            (samples.advance(None)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(samples.advance(None)?.is_none());
        Ok(())
    }

    #[test]
    fn untrimmed_ooo_seeks_keep_selected_composites_and_release_workspace() -> Result<()> {
        let mut series = series();
        series.out_of_order.push(HeadSample {
            timestamp: 40,
            start_timestamp: None,
            value: HeadValue::Float(40.0),
        });
        series
            .out_of_order_chunks
            .push(crate::head::ReplayedChunk::new(4..5, 4, 0));
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(4096),
            ..Default::default()
        });
        let mut samples = HeadSamples::new(&series, 2..3, context.clone(), true)?;
        assert_eq!(samples.advance(None)?.unwrap().0.timestamp, 1);
        assert_eq!(samples.advance(Some(3))?.unwrap().0.timestamp, 3);
        assert!(samples.advance(None)?.is_none());
        let _full = context.reserve(4096)?;
        assert!(samples.advance(Some(40))?.is_none());
        Ok(())
    }

    #[test]
    fn encoded_in_order_chunks_enforce_chunk_and_memory_limits() -> Result<()> {
        let series = encoded(
            crate::FloatChunkEncoding::Xor,
            &[(10, None), (20, None), (30, None)],
            0,
        )?;
        let payload_len = series.in_order_chunks[0].data.len();
        assert!(payload_len > 1);
        let range = 0..100;
        let window = HeadWindow {
            range: range.clone(),
            in_order_start: 0,
            include_ooo: true,
            selection: range.clone(),
        };
        let selected =
            HeadSelection::new(&series, &window, &QueryContext::new(Default::default()))?;

        // Both HeadSamples and LoneChunk enforce max_chunk_bytes lazily when reading.
        let capped = QueryContext::new(QueryOptions {
            max_chunk_bytes: Some(payload_len - 1),
            ..Default::default()
        });
        let mut samples =
            HeadSamples::from_selection(&selected, range.clone(), capped.clone(), false, false)?;
        assert!(matches!(
            samples.advance(None).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                limit,
            }) if *limit == payload_len - 1
        ));
        let mut lone =
            LoneChunk::new(&selected, range.clone(), &capped, false, false).expect("lone chunk")?;
        assert!(matches!(
            lone.advance_kind(None, &capped).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                limit,
            }) if *limit == payload_len - 1
        ));

        // Both HeadSamples and LoneChunk charge the decoder workspace lazily and release it.
        let tight = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(size_of::<Cursor<'_>>() + 4095),
            ..Default::default()
        });
        let mut samples =
            HeadSamples::from_selection(&selected, range.clone(), tight.clone(), false, false)?;
        assert_eq!(tight.reserved(), size_of::<Cursor<'_>>());
        assert!(matches!(
            samples.advance(None).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        assert_eq!(tight.reserved(), 0);
        let mut lone =
            LoneChunk::new(&selected, range.clone(), &tight, false, false).expect("lone chunk")?;
        assert_eq!(tight.reserved(), size_of::<Cursor<'_>>());
        assert!(matches!(
            lone.advance_kind(None, &tight)
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        assert_eq!(tight.reserved(), 0);

        let expected = size_of::<Cursor<'_>>() + 2 * payload_len + 4096;
        let ok_ctx = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(expected),
            max_chunk_bytes: Some(payload_len),
            ..Default::default()
        });
        let mut samples =
            HeadSamples::from_selection(&selected, range.clone(), ok_ctx.clone(), false, false)?;
        assert_eq!(ok_ctx.reserved(), size_of::<Cursor<'_>>());
        assert_eq!(samples.advance(None)?.unwrap().0.timestamp, 10);
        assert_eq!(ok_ctx.reserved(), expected);
        while samples.advance(None)?.is_some() {}
        assert_eq!(ok_ctx.reserved(), 0);

        let mut lone =
            LoneChunk::new(&selected, range, &ok_ctx, false, false).expect("lone chunk")?;
        assert_eq!(ok_ctx.reserved(), size_of::<Cursor<'_>>());
        assert!(lone.advance_kind(None, &ok_ctx)?.is_some());
        assert_eq!(ok_ctx.reserved(), expected);
        while lone.advance_kind(None, &ok_ctx)?.is_some() {}
        assert_eq!(ok_ctx.reserved(), 0);

        // 64 nonoverlapping encoded in-order chunks keep only one decoder active at a time.
        let mut many = encoded(crate::FloatChunkEncoding::Xor, &[(0, None)], 0)?;
        many.in_order_chunks.clear();
        for chunk_idx in 0..64i64 {
            let mut chunk =
                crate::scalar_chunk::ScalarChunk::encoded(crate::FloatChunkEncoding::Xor)?;
            let start = chunk_idx * 1000;
            for sample_idx in 0..120i64 {
                chunk.append_encoded(crate::Sample {
                    timestamp: start + sample_idx,
                    start_timestamp: None,
                    value: (chunk_idx * 120 + sample_idx) as f64,
                })?;
            }
            let bytes = chunk.into_bytes();
            let mut replayed = crate::head::ReplayedChunk::new(0..0, 1, 0);
            replayed.data = bytes.into();
            replayed.min_time = start;
            replayed.max_time = start + 119;
            replayed.count = 120;
            many.in_order_chunks.push(replayed);
        }
        let full_range = 0..100_000;
        let full_window = HeadWindow {
            range: full_range.clone(),
            in_order_start: 0,
            include_ooo: true,
            selection: full_range.clone(),
        };
        let selected_many =
            HeadSelection::new(&many, &full_window, &QueryContext::new(Default::default()))?;
        let budget = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(64 * 1024),
            ..Default::default()
        });
        let mut samples =
            HeadSamples::from_selection(&selected_many, full_range, budget.clone(), false, false)?;
        let mut count = 0usize;
        while samples.advance(None)?.is_some() {
            count += 1;
        }
        assert_eq!(count, 64 * 120);
        assert_eq!(budget.reserved(), 0);
        Ok(())
    }
}
