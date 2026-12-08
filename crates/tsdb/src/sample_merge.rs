//! Go-compatible chaining of already selected series sample iterators.

use crate::ErrorKind;
use std::sync::Arc;

use crate::{
    ChunkSamples, CounterResetHint, EncodedChunk, FloatHistogram, Histogram, Result, Sample,
    SampleValue, Samples, ValueType,
    control::{MemoryReservation, QueryContext},
    head_query::{HeadSamples, LoneChunk},
    sample::{Held, Position},
    store::reserve_slot,
};

pub(crate) enum Source<'a> {
    Block(Box<Samples<'a>>),
    Head(Box<HeadSamples<'a>>),
    Encoded(Box<DecodedChunk<'a>>),
    // A nested merge, as when Go merge queriers are members of another merge.
    Chain(Box<ChainSamples<'a>>),
}

pub(crate) struct DecodedChunk<'a> {
    samples: ChunkSamples<'a>,
    context: QueryContext,
    // Deadline polling, see `QueryContext::check_polled`.
    poll: u8,
    _memory: MemoryReservation,
}

impl<'a> Source<'a> {
    pub(crate) fn encoded(chunk: EncodedChunk<'a>, context: &QueryContext) -> Result<Self> {
        let memory = crate::block::reserve_chunk(
            Some(context),
            chunk.encoding(),
            chunk.bytes().len(),
            true,
        )?
        .expect("query context supplied");
        Ok(Self::Encoded(Box::new(DecodedChunk {
            samples: chunk.into_samples()?,
            context: context.clone(),
            poll: 0,
            _memory: memory,
        })))
    }
}

struct Cursor<'a> {
    source: Source<'a>,
    // Block sources hold a position and build the value only when taken.
    sample: Option<Held>,
    done: bool,
}
impl Cursor<'_> {
    #[inline]
    fn timestamp(&self) -> i64 {
        self.sample.as_ref().expect("positioned cursor").timestamp()
    }

    // Build the held sample, which its block source is still positioned on.
    fn take(&mut self) -> Result<Sample<SampleValue>> {
        match self.sample.take().expect("selected sample") {
            Held::Owned(sample) => Ok(sample),
            Held::Position(position) => match &mut self.source {
                Source::Block(samples) => samples.materialize(position),
                Source::Head(samples) => samples.materialize().map(|(sample, _)| sample),
                _ => unreachable!("only block and head sources hold positions"),
            },
        }
    }

    #[inline]
    fn advance(&mut self, seek: Option<i64>) -> Result<bool> {
        if self.done {
            return Ok(false);
        }
        if seek.is_some_and(|t| self.sample.as_ref().is_some_and(|s| s.timestamp() >= t)) {
            return Ok(true);
        }
        let positioned = self.sample.is_some();
        self.sample = None;
        match &mut self.source {
            Source::Block(samples) => {
                self.sample = match seek {
                    // Go seeks a positioned source without first calling Next.
                    Some(t) if positioned => samples.seek_from_current_held(t),
                    Some(t) => samples.seek_held(t),
                    None => samples.advance().map(|r| r.map(Held::Position)),
                }
                .transpose()?;
            }
            Source::Head(samples) => {
                self.sample = if let Some(target) = seek.filter(|_| positioned) {
                    samples.advance_position(Some(target), false)?
                } else {
                    samples.advance_position(seek, true)?
                }
                .map(Held::Position);
            }
            Source::Encoded(chunk) => loop {
                chunk.context.check_polled(&mut chunk.poll)?;
                let sample = chunk.samples.next().transpose()?;
                if sample
                    .as_ref()
                    .is_some_and(|s| seek.is_some_and(|t| s.timestamp < t))
                {
                    continue;
                }
                self.sample = sample.map(Held::Owned);
                break;
            },
            Source::Chain(chain) => {
                self.sample = match seek {
                    // A positioned nested merge receives Go's Seek alone.
                    Some(t) if positioned => chain.seek_from_current(t),
                    Some(t) => chain.advance(Some(t)),
                    None => chain.advance(None),
                }
                .transpose()?
                .map(Held::Owned);
            }
        }
        self.done = self.sample.is_none();
        Ok(!self.done)
    }

    // Go Seek alone on a positioned source, whether its sample is held or taken.
    fn seek_alone(&mut self, target: i64) -> Result<bool> {
        if self.done {
            return Ok(false);
        }
        if self
            .sample
            .as_ref()
            .is_some_and(|s| s.timestamp() >= target)
        {
            return Ok(true);
        }
        self.sample = None;
        match &mut self.source {
            Source::Block(samples) => {
                self.sample = samples.seek_from_current_held(target).transpose()?;
            }
            Source::Head(samples) => {
                self.sample = samples
                    .advance_position(Some(target), false)?
                    .map(Held::Position);
            }
            Source::Encoded(chunk) => loop {
                chunk.context.check_polled(&mut chunk.poll)?;
                let sample = chunk.samples.next().transpose()?;
                if sample.as_ref().is_some_and(|s| s.timestamp < target) {
                    continue;
                }
                self.sample = sample.map(Held::Owned);
                break;
            },
            Source::Chain(chain) => {
                self.sample = chain
                    .seek_from_current(target)
                    .transpose()?
                    .map(Held::Owned);
            }
        }
        self.done = self.sample.is_none();
        Ok(!self.done)
    }
}

enum Selected {
    // A block cursor still positioned on the sample; `forget` drops its
    // counter-reset hint, as `take` does for non-consecutive sources.
    Source { index: usize, forget: bool },
    Owned(Sample<SampleValue>),
}

/// A chain's lone block source, holding the chain's reservations until dropped.
pub(crate) struct SingleBlock<'a> {
    pub(crate) samples: Box<Samples<'a>>,
    _memory: MemoryReservation,
    _series_memory: Arc<MemoryReservation>,
}

/// A chain's lone head source, read without the per-sample chain layer.
///
/// It counts each sample after the source advances and before its value is
/// built, as the chain does for a single cursor, which never forgets counter
/// reset hints.
pub(crate) struct SingleHead<'a> {
    samples: SingleHeadSource<'a>,
    context: QueryContext,
    // Deadline polling, see `QueryContext::check_polled`.
    poll: u8,
    _memory: MemoryReservation,
    _series_memory: Arc<MemoryReservation>,
}

/// A lone head source: any selection, or one encoded chunk, the common case.
pub(crate) enum SingleHeadSource<'a> {
    Samples(Box<HeadSamples<'a>>),
    Chunk(LoneChunk<'a>),
}

impl<'a> SingleHead<'a> {
    /// Charge a lone head source's cursor slot, as a chain's `reserve_sources`
    /// does, before the source is built.
    pub(crate) fn reserve(context: &QueryContext) -> Result<MemoryReservation> {
        context.reserve(size_of::<Cursor<'_>>())
    }

    /// Wrap a lone head source without building a chain, charging the source
    /// as a chain's `push` does; `memory` comes from [`Self::reserve`].
    pub(crate) fn new(
        context: QueryContext,
        mut memory: MemoryReservation,
        series_memory: Arc<MemoryReservation>,
        samples: SingleHeadSource<'a>,
    ) -> Result<Self> {
        // A lone chunk is charged as the general iterator it replaces.
        memory.grow(&context, size_of::<HeadSamples<'_>>())?;
        Ok(Self {
            poll: 0,
            samples,
            context,
            _memory: memory,
            _series_memory: series_memory,
        })
    }

    #[inline]
    fn advance_source(&mut self, seek: Option<i64>) -> Result<Option<ValueType>> {
        match &mut self.samples {
            SingleHeadSource::Samples(samples) => samples.advance_kind(seek, true),
            SingleHeadSource::Chunk(chunk) => chunk.advance_kind(seek, &self.context),
        }
    }

    /// Advance without building the value, returning its type;
    /// [`Self::position`] and the write methods read the sample.
    #[inline]
    pub(crate) fn advance_kind(&mut self) -> Result<Option<ValueType>> {
        let kind = self.advance_source(None)?;
        if kind.is_some() {
            self.context.sample_polled(&mut self.poll)?;
        } else {
            self.context.check()?;
        }
        Ok(kind)
    }

    /// The sample the last advance returned.
    #[inline]
    pub(crate) fn position(&self) -> Option<Position> {
        match &self.samples {
            SingleHeadSource::Samples(samples) => samples.selected_position(),
            SingleHeadSource::Chunk(chunk) => chunk.position(),
        }
    }

    /// Advance, seeking to `seek` when given, and build the sample.
    #[inline]
    pub(crate) fn next(&mut self, seek: Option<i64>) -> Result<Option<Sample<SampleValue>>> {
        if self.advance_source(seek)?.is_none() {
            self.context.check()?;
            return Ok(None);
        }
        self.context.sample_polled(&mut self.poll)?;
        match &mut self.samples {
            SingleHeadSource::Samples(samples) => {
                samples.materialize().map(|(sample, _)| Some(sample))
            }
            SingleHeadSource::Chunk(chunk) => chunk.materialize().map(Some),
        }
    }

    /// Write the integer histogram the last advance returned.
    pub(crate) fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        match &mut self.samples {
            SingleHeadSource::Samples(samples) => samples.write_histogram(into),
            SingleHeadSource::Chunk(chunk) => chunk.write_histogram(into),
        }
    }

    /// Write the float histogram the last advance returned.
    pub(crate) fn write_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        match &mut self.samples {
            SingleHeadSource::Samples(samples) => samples.write_float_histogram(into),
            SingleHeadSource::Chunk(chunk) => chunk.write_float_histogram(into),
        }
    }
}

pub(crate) struct ChainSamples<'a> {
    // Deadline polling, see `QueryContext::check_polled`.
    poll: u8,
    cursors: Vec<Cursor<'a>>,
    heap: Vec<usize>,
    current: Option<usize>,
    initialized: bool,
    last_time: i64,
    consecutive: bool,
    context: QueryContext,
    memory: Option<MemoryReservation>,
    series_memory: Option<Arc<MemoryReservation>>,
    count_samples: bool,
    // The sample `advance_position` returned, for the write methods.
    selected: Option<Selected>,
}

impl<'a> ChainSamples<'a> {
    pub(crate) fn new(
        context: QueryContext,
        series_memory: Arc<MemoryReservation>,
        count_samples: bool,
    ) -> Result<Self> {
        let memory = Some(context.reserve(0)?);
        Ok(Self {
            poll: 0,
            cursors: Vec::new(),
            heap: Vec::new(),
            current: None,
            initialized: false,
            last_time: i64::MIN,
            consecutive: false,
            context,
            memory,
            series_memory: Some(series_memory),
            count_samples,
            selected: None,
        })
    }

    /// Detach a lone block source with this chain's memory reservations.
    ///
    /// The chain only forwards to such a source and counts its samples, so a
    /// source that counts its own samples can skip the per-sample chain.
    pub(crate) fn into_single_block(mut self) -> std::result::Result<SingleBlock<'a>, Box<Self>> {
        if self.initialized
            || self.cursors.len() != 1
            || !matches!(self.cursors[0].source, Source::Block(_))
            || self.memory.is_none()
            || self.series_memory.is_none()
        {
            return Err(Box::new(self));
        }
        let Some(Cursor {
            source: Source::Block(samples),
            ..
        }) = self.cursors.pop()
        else {
            unreachable!("checked lone block source");
        };
        Ok(SingleBlock {
            samples,
            _memory: self.memory.take().expect("checked memory"),
            _series_memory: self.series_memory.take().expect("checked memory"),
        })
    }

    /// Reserve cursor slots for a known source count, charging exactly them.
    pub(crate) fn reserve_sources(&mut self, count: usize) -> Result<()> {
        let additional = count.saturating_sub(self.cursors.capacity() - self.cursors.len());
        if additional == 0 {
            return Ok(());
        }
        self.memory.as_mut().expect("live iterator").grow(
            &self.context,
            additional
                .checked_mul(size_of::<Cursor<'_>>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        self.cursors
            .try_reserve_exact(additional)
            .map_err(|_| ErrorKind::AllocationFailed.into())
    }

    pub(crate) fn push(&mut self, source: Source<'a>) -> Result<()> {
        let memory = self.memory.as_mut().expect("live iterator");
        reserve_slot(&mut self.cursors, memory, &self.context)?;
        if matches!(source, Source::Block(_)) {
            memory.grow(&self.context, size_of::<Samples<'_>>())?;
        }
        if matches!(source, Source::Encoded(_)) {
            memory.grow(&self.context, size_of::<DecodedChunk<'_>>())?;
        }
        if matches!(source, Source::Chain(_)) {
            memory.grow(&self.context, size_of::<ChainSamples<'_>>())?;
        }
        if matches!(source, Source::Head(_)) {
            memory.grow(&self.context, size_of::<HeadSamples<'_>>())?;
        }
        self.cursors.push(Cursor {
            source,
            sample: None,
            done: false,
        });
        Ok(())
    }

    // Go's heap compares only timestamps; equal keys retain its insertion shape.
    #[inline]
    fn less(&self, a: usize, b: usize) -> bool {
        self.cursors[self.heap[a]].timestamp() < self.cursors[self.heap[b]].timestamp()
    }
    #[inline]
    fn push_heap(&mut self, index: usize) -> Result<()> {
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
    #[inline]
    fn pop_heap(&mut self) -> Option<usize> {
        let last = self.heap.len().checked_sub(1)?;
        self.heap.swap(0, last);
        let result = self.heap.pop();
        let mut parent = 0usize;
        while let Some(left) = parent.checked_mul(2).and_then(|n| n.checked_add(1)) {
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

    #[inline]
    fn next_raw(&mut self) -> Result<Option<usize>> {
        let mut changed = false;
        if !self.initialized {
            self.initialized = true;
            changed = true;
            self.current = (!self.cursors.is_empty()).then_some(0);
            // Every cursor can enter the heap; size it once instead of doubling.
            let slots = self.cursors.len().saturating_sub(self.heap.capacity());
            if slots > 0 {
                self.memory.as_mut().expect("live iterator").grow(
                    &self.context,
                    slots
                        .checked_mul(size_of::<usize>())
                        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
                )?;
                self.heap
                    .try_reserve_exact(slots)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
            }
            for index in 1..self.cursors.len() {
                self.context.check()?;
                if self.cursors[index].advance(None)? {
                    self.push_heap(index)?;
                }
            }
        }
        // Every source checks the context when it advances.
        while let Some(current) = self.current {
            if self.cursors[current].advance(None)? {
                let timestamp = self.cursors[current].timestamp();
                if timestamp == self.last_time {
                    continue;
                }
                if self
                    .heap
                    .first()
                    .is_none_or(|&i| timestamp < self.cursors[i].timestamp())
                {
                    self.last_time = timestamp;
                    self.consecutive = !changed;
                    return Ok(Some(current));
                }
                self.push_heap(current)?;
            }
            self.current = self.pop_heap();
            changed = true;
            if let Some(index) = self.current {
                let timestamp = self.cursors[index].timestamp();
                if timestamp != self.last_time {
                    self.last_time = timestamp;
                    self.consecutive = false;
                    return Ok(Some(index));
                }
            }
        }
        Ok(None)
    }

    fn advance_inner(&mut self, seek: Option<i64>) -> Result<Option<Sample<SampleValue>>> {
        let index = self.select(seek)?;
        self.take(index)
    }

    // Position the sources and pick the cursor holding the next sample.
    #[inline]
    fn select(&mut self, seek: Option<i64>) -> Result<Option<usize>> {
        self.selected = None;
        // Counting checks the context once per selected sample instead.
        if !self.count_samples {
            self.context.check_polled(&mut self.poll)?;
        }
        // Go bypasses the chain when a label set has only one contributing series.
        let index = if self.cursors.len() == 1 {
            self.consecutive = true;
            self.cursors[0].advance(seek)?.then_some(0)
        } else {
            let mut index = self.next_raw()?;
            if let (Some(target), Some(current)) = (seek, index)
                && self.cursors[current].timestamp() < target
            {
                self.consecutive = false;
                self.heap.clear();
                for i in 0..self.cursors.len() {
                    self.context.check()?;
                    if self.cursors[i].advance(Some(target))? {
                        self.push_heap(i)?;
                    }
                }
                self.current = self.pop_heap();
                index = self.current;
                if let Some(i) = index {
                    self.last_time = self.cursors[i].timestamp();
                }
            }
            index
        };
        Ok(index)
    }

    pub(crate) fn advance(&mut self, seek: Option<i64>) -> Option<Result<Sample<SampleValue>>> {
        self.memory.as_ref()?;
        let result = self.advance_inner(seek);
        self.fuse(result)
    }

    /// Advance like [`Self::advance`] without building the sample's value; the
    /// write methods then fill caller buffers from the winning source.
    #[inline]
    pub(crate) fn advance_position(
        &mut self,
        out: &mut Option<Position>,
    ) -> Option<Result<ValueType>> {
        self.memory.as_ref()?;
        match self
            .select(None)
            .and_then(|index| self.take_position(index))
        {
            Ok(Some(position)) => {
                *out = Some(position);
                Some(Ok(position.kind))
            }
            other => self.fuse(other).map(|r| r.map(|p| p.kind)),
        }
    }

    // Count and consume the selected sample as `take` does, keeping its value
    // in the source when the source is a positioned block.
    #[inline]
    fn take_position(&mut self, index: Option<usize>) -> Result<Option<Position>> {
        let Some(index) = index else {
            self.context.check()?;
            return Ok(None);
        };
        if self.count_samples {
            self.context.sample_polled(&mut self.poll)?;
        }
        let forget = !self.consecutive;
        let cursor = &mut self.cursors[index];
        Ok(Some(match cursor.sample.take().expect("selected sample") {
            Held::Position(position) => {
                self.selected = Some(Selected::Source { index, forget });
                position
            }
            Held::Owned(mut sample) => {
                if forget {
                    sample.value.forget_counter_reset();
                }
                let position = Position {
                    timestamp: sample.timestamp,
                    start_timestamp: sample.start_timestamp,
                    kind: match sample.value {
                        SampleValue::Float(_) => ValueType::Float,
                        SampleValue::Histogram(_) => ValueType::Histogram,
                        SampleValue::FloatHistogram(_) => ValueType::FloatHistogram,
                    },
                    float: sample.value.as_float().unwrap_or(0.0),
                };
                self.selected = Some(Selected::Owned(sample));
                position
            }
        }))
    }

    /// Write the sample the last `advance_position` returned into `into`.
    pub(crate) fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        let result = match &self.selected {
            Some(Selected::Source { index, forget }) => {
                let forget = *forget;
                match &mut self.cursors[*index].source {
                    Source::Block(samples) => samples.write_histogram(into),
                    Source::Head(samples) => samples.write_histogram(into),
                    _ => unreachable!("only block and head sources hold positions"),
                }
                .map(|()| {
                    if forget && into.counter_reset_hint != CounterResetHint::Gauge {
                        into.counter_reset_hint = CounterResetHint::Unknown;
                    }
                })
            }
            Some(Selected::Owned(Sample {
                value: SampleValue::Histogram(value),
                ..
            })) => {
                into.clone_from(value);
                Ok(())
            }
            _ => {
                return Err(
                    ErrorKind::InvalidData("current sample is not an integer histogram").into(),
                );
            }
        };
        self.fuse_write(result)
    }

    /// Write the sample the last `advance_position` returned into `into`.
    pub(crate) fn write_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        let result = match &self.selected {
            Some(Selected::Source { index, forget }) => {
                let forget = *forget;
                match &mut self.cursors[*index].source {
                    Source::Block(samples) => samples.write_float_histogram(into),
                    Source::Head(samples) => samples.write_float_histogram(into),
                    _ => unreachable!("only block and head sources hold positions"),
                }
                .map(|()| {
                    if forget && into.counter_reset_hint != CounterResetHint::Gauge {
                        into.counter_reset_hint = CounterResetHint::Unknown;
                    }
                })
            }
            Some(Selected::Owned(Sample {
                value: SampleValue::FloatHistogram(value),
                ..
            })) => {
                into.clone_from(value);
                Ok(())
            }
            _ => {
                return Err(
                    ErrorKind::InvalidData("current sample is not a float histogram").into(),
                );
            }
        };
        self.fuse_write(result)
    }

    // A failed write ends iteration and releases the chain, as a failed advance does.
    fn fuse_write(&mut self, result: Result<()>) -> Result<()> {
        if result.is_err() {
            self.fuse::<()>(Ok(None));
        }
        result
    }

    /// Go's `chainSampleIterator.Seek` alone, after this chain returned a sample.
    ///
    /// An enclosing merge calls this only when its held sample, the last one
    /// returned here, is before the target. Every source then receives Go's
    /// `Seek` without a preceding `Next`.
    pub(crate) fn seek_from_current(&mut self, target: i64) -> Option<Result<Sample<SampleValue>>> {
        self.memory.as_ref()?;
        let result = self.seek_inner(target);
        self.fuse(result)
    }

    fn seek_inner(&mut self, target: i64) -> Result<Option<Sample<SampleValue>>> {
        self.selected = None;
        self.context.check()?;
        let index = if self.cursors.len() == 1 {
            self.consecutive = true;
            self.cursors[0].seek_alone(target)?.then_some(0)
        } else {
            // Go's Seek initializes the heap, so a later Next does not restart it.
            self.initialized = true;
            self.consecutive = false;
            self.heap.clear();
            for i in 0..self.cursors.len() {
                self.context.check()?;
                if self.cursors[i].seek_alone(target)? {
                    self.push_heap(i)?;
                }
            }
            self.current = self.pop_heap();
            if let Some(i) = self.current {
                self.last_time = self.cursors[i].timestamp();
            }
            self.current
        };
        self.take(index)
    }

    fn take(&mut self, index: Option<usize>) -> Result<Option<Sample<SampleValue>>> {
        let Some(index) = index else {
            self.context.check()?;
            return Ok(None);
        };
        if self.count_samples {
            self.context.sample_polled(&mut self.poll)?;
        }
        let cursor = &mut self.cursors[index];
        let mut sample = cursor.take()?;
        if !self.consecutive {
            sample.value.forget_counter_reset();
        }
        Ok(Some(sample))
    }

    #[inline]
    fn fuse<T>(&mut self, result: Result<Option<T>>) -> Option<Result<T>> {
        if !matches!(result, Ok(Some(_))) {
            self.selected = None;
            self.cursors = Vec::new();
            self.heap = Vec::new();
            self.memory = None;
            self.series_memory = None;
        }
        result.transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{QueryOptions, Store};

    #[test]
    fn failures_and_cancellation_release_all_chain_lookaheads() -> Result<()> {
        const LIMIT: usize = 1_000_000;
        let store = Store::open(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/store-merge"),
        )?;
        for failure in 0..3 {
            let options = QueryOptions {
                max_memory_bytes: Some(LIMIT),
                max_samples: (failure == 0).then_some(1),
                max_chunk_bytes: (failure == 1).then_some(0),
                ..Default::default()
            };
            let token = options.cancellation.clone();
            let context = QueryContext::new(options);
            let mut chain =
                ChainSamples::new(context.clone(), Arc::new(context.reserve(0)?), true)?;
            for block in store.blocks() {
                let reference = block.index().series().next().unwrap()?.reference;
                chain.push(Source::Block(Box::new(block.samples_with_trimming(
                    reference,
                    -200..200,
                    context.clone(),
                    false,
                    false,
                )?)))?;
            }
            if failure != 1 {
                assert_eq!(chain.advance(None).unwrap()?.timestamp, -100);
            }
            if failure == 2 {
                token.cancel();
                assert!(matches!(
                    (chain.advance(None))
                        .as_ref()
                        .map(|r| r.as_ref().map_err(|e| e.kind())),
                    Some(Err(ErrorKind::Cancelled))
                ));
            } else {
                assert!(matches!(
                    (chain.advance(None))
                        .as_ref()
                        .map(|r| r.as_ref().map_err(|e| e.kind())),
                    Some(Err(ErrorKind::LimitExceeded { .. }))
                ));
                drop(context.reserve(LIMIT)?);
            }
            assert!(chain.advance(None).is_none());
            assert!(chain.advance(Some(100)).is_none());
            assert!(chain.cursors.is_empty());
            assert!(chain.heap.is_empty());
            assert!(chain.memory.is_none());
            assert!(chain.series_memory.is_none());
        }
        Ok(())
    }
}
