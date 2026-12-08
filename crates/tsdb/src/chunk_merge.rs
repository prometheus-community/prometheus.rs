//! Physical chunk merging with Prometheus's compacting iterator order.

use crate::ErrorKind;
use std::{iter::FusedIterator, sync::Arc, vec::IntoIter};

use crate::{
    Chunks, Error, FloatChunkEncoding, HeadQueryChunks, QueryChunk, Result, SampleChunks,
    control::{MemoryReservation, QueryContext},
    sample_merge::{ChainSamples, Source as SampleSource},
    store::reserve_slot,
};

pub(crate) enum Source<'a> {
    Block(Box<Chunks<'a>>),
    Head(Box<HeadQueryChunks<'a>>),
    // A nested compacting merge, as for Go merge queriers inside a merge.
    Merged(Box<MergedChunks<'a>>),
    Pending {
        chunks: IntoIter<QueryChunk<'a>>,
        _memory: MemoryReservation,
    },
    #[cfg(test)]
    Test(IntoIter<Result<QueryChunk<'a>>>),
}
impl<'a> Iterator for Source<'a> {
    type Item = Result<QueryChunk<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Block(chunks) => chunks.next(),
            Self::Head(chunks) => chunks.next(),
            Self::Merged(chunks) => chunks.next(),
            Self::Pending { chunks, .. } => chunks.next().map(Ok),
            #[cfg(test)]
            Self::Test(chunks) => chunks.next(),
        }
    }
}

struct HeldChunk<'a> {
    value: QueryChunk<'a>,
    _memory: MemoryReservation,
}
struct Cursor<'a> {
    source: Option<Source<'a>>,
    current: Option<HeldChunk<'a>>,
    error: Option<Error>,
}

/// Encoded chunks merged across selected block and head sources.
///
/// Nonoverlapping chunks retain their exact bytes. Identical overlapping bounds
/// and payloads are deduplicated; other connected overlaps are decoded, merged
/// and re-encoded with the 120-sample storage policy. Each overlapping group is
/// fully encoded before any output is exposed. Re-encoded remainders participate
/// in subsequent chunk merging. A single contributing source bypasses compaction.
///
/// Source decoding errors are retained while other source chunks are returned.
/// A final error preserves source order; multiple failures use
/// [`ErrorKind::ChunkSources`]. Compactor failures discard the current overlap group.
/// Resource-limit, allocation, cancellation and deadline failures stop iteration
/// immediately and are returned alone, so an enclosing merge stops too.
/// All errors fuse the iterator and release its working reservations.
/// Sample quotas charge only final output chunks, atomically by header count.
pub struct MergedChunks<'a> {
    sources: Vec<Cursor<'a>>,
    heap: Vec<usize>,
    originals: Option<usize>,
    context: QueryContext,
    memory: Option<MemoryReservation>,
    series_memory: Option<Arc<MemoryReservation>>,
    encoding: FloatChunkEncoding,
    count_samples: bool,
}

impl<'a> MergedChunks<'a> {
    pub(crate) fn new(
        context: QueryContext,
        series_memory: Arc<MemoryReservation>,
        encoding: FloatChunkEncoding,
    ) -> Result<Self> {
        Ok(Self {
            sources: Vec::new(),
            heap: Vec::new(),
            originals: None,
            memory: Some(context.reserve(0)?),
            context,
            series_memory: Some(series_memory),
            encoding,
            count_samples: true,
        })
    }

    /// Leave sample quotas to an enclosing merge of this iterator's output.
    pub(crate) fn uncounted(mut self) -> Self {
        self.count_samples = false;
        self
    }

    pub(crate) fn push(&mut self, source: Source<'a>) -> Result<()> {
        let memory = self.memory.as_mut().expect("live iterator");
        reserve_slot(&mut self.sources, memory, &self.context)?;
        memory.grow(
            &self.context,
            match &source {
                Source::Block(_) => size_of::<Chunks<'_>>(),
                Source::Head(_) => size_of::<HeadQueryChunks<'_>>(),
                Source::Merged(_) => size_of::<MergedChunks<'_>>(),
                Source::Pending { .. } => 0,
                #[cfg(test)]
                Source::Test(_) => 0,
            },
        )?;
        self.sources.push(Cursor {
            source: Some(source),
            current: None,
            error: None,
        });
        Ok(())
    }

    fn hold(&self, value: QueryChunk<'a>) -> Result<HeldChunk<'a>> {
        let memory = crate::block::reserve_chunk(
            Some(&self.context),
            value.chunk.encoding(),
            value.chunk.bytes().len(),
            false,
        )?
        .expect("query context supplied");
        Ok(HeldChunk {
            value,
            _memory: memory,
        })
    }

    fn advance_source(&mut self, index: usize) -> Result<()> {
        self.context.check()?;
        let next = self.sources[index].source.as_mut().and_then(Iterator::next);
        match next {
            Some(Ok(value)) => {
                self.sources[index].current = Some(self.hold(value)?);
                self.push_heap(index)?;
            }
            Some(Err(error)) => {
                self.sources[index].source = None;
                if is_fatal(&error) {
                    return Err(error);
                }
                self.sources[index].error = Some(error);
            }
            None => self.sources[index].source = None,
        }
        Ok(())
    }

    fn at(&self, index: usize) -> &QueryChunk<'a> {
        &self.sources[index]
            .current
            .as_ref()
            .expect("positioned source")
            .value
    }

    fn less(&self, a: usize, b: usize) -> bool {
        let a = self.at(self.heap[a]);
        let b = self.at(self.heap[b]);
        (a.min_time, a.max_time) < (b.min_time, b.max_time)
    }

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
            self.heap.swap(child, parent);
            parent = child;
        }
        result
    }

    fn next_chunk(&mut self) -> Result<Option<QueryChunk<'a>>> {
        self.context.check()?;
        if self.sources.len() == 1 && self.originals.is_none() {
            return self.sources[0]
                .source
                .as_mut()
                .and_then(Iterator::next)
                .transpose();
        }
        if self.originals.is_none() {
            self.originals = Some(self.sources.len());
            for index in 0..self.sources.len() {
                self.advance_source(index)?;
            }
        }
        let Some(index) = self.pop_heap() else {
            return Ok(None);
        };
        let first = self.sources[index].current.take().expect("heap cursor");
        self.advance_source(index)?;
        let mut end = first.value.max_time;
        let mut group: Vec<HeldChunk<'a>> = Vec::new();
        // Reserved on the first overlap, so a nonoverlapping chunk passes
        // through without a reservation.
        let mut group_memory = None;
        while let Some(&index) = self.heap.first() {
            self.context.check()?;
            let next = self.at(index);
            if next.min_time > end {
                break;
            }
            let previous = &group.last().unwrap_or(&first).value;
            let duplicate = next.min_time == previous.min_time
                && next.max_time == previous.max_time
                && next.chunk.bytes() == previous.chunk.bytes();
            self.pop_heap();
            let next = self.sources[index].current.take().expect("heap cursor");
            if !duplicate {
                end = end.max(next.value.max_time);
                if group_memory.is_none() {
                    group_memory = Some(self.context.reserve(0)?);
                }
                reserve_slot(
                    &mut group,
                    group_memory.as_mut().expect("reserved"),
                    &self.context,
                )?;
                group.push(next);
            }
            self.advance_source(index)?;
        }
        if group.is_empty() {
            return Ok(Some(first.value));
        }
        // Go appends the original first chunk last in the sample merge order.
        reserve_slot(
            &mut group,
            group_memory.as_mut().expect("overlap group"),
            &self.context,
        )?;
        group.push(first);
        let mut encoding_memory = self.context.reserve(0)?;
        let mut chain = ChainSamples::new(
            self.context.clone(),
            self.series_memory.as_ref().expect("live iterator").clone(),
            false,
        )?;
        for chunk in group {
            self.context.check()?;
            encoding_memory.grow(
                &self.context,
                crate::block_chunks::recode_allowance(
                    chunk.value.chunk.encoding(),
                    chunk.value.chunk.bytes().len(),
                    chunk.value.chunk.num_samples(),
                )?,
            )?;
            chain.push(SampleSource::encoded(chunk.value.chunk, &self.context)?)?;
        }
        let samples = std::iter::from_fn(move || chain.advance(None));
        // The remainders outlive the decoders and the encoder, so they keep
        // only their own reservation, not the recoding allowance.
        let mut output_memory = self.context.reserve(0)?;
        let mut output = Vec::new();
        for value in
            SampleChunks::for_series(samples, self.encoding).with_context(self.context.clone())
        {
            let value = value?;
            self.check_size(&value)?;
            reserve_slot(&mut output, &mut output_memory, &self.context)?;
            output.push(value);
        }
        let mut output = output.into_iter();
        let first = output.next().ok_or_else(|| {
            crate::Error::from(ErrorKind::InvalidData(
                "overlapping chunk group contains no samples",
            ))
        })?;
        if output.len() > 0 {
            let bytes = output
                .as_slice()
                .iter()
                .try_fold(0usize, |total, c| total.checked_add(c.chunk.heap_bytes()))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            // Their buffers, spare capacity included. The recoding
            // allowance covered these bytes: move them over
            // before releasing the rest of it, so they are charged once and
            // no concurrent query can take their budget in between.
            encoding_memory.transfer(&mut output_memory, &self.context, bytes)?;
            drop(encoding_memory);
            let source = Source::Pending {
                chunks: output,
                _memory: output_memory,
            };
            // Reuse exhausted synthetic cursors so long series do not retain
            // one slot for every already-emitted overlap group.
            let slot = (self.originals.expect("initialized")..self.sources.len())
                .find(|&i| self.sources[i].source.is_none() && self.sources[i].current.is_none());
            let index = if let Some(index) = slot {
                self.sources[index].source = Some(source);
                index
            } else {
                self.push(source)?;
                self.sources.len() - 1
            };
            self.advance_source(index)?;
        }
        Ok(Some(first))
    }

    fn check_size(&self, value: &QueryChunk<'_>) -> Result<()> {
        if let Some(limit) = self.context.max_chunk_bytes()
            && value.chunk.bytes().len() > limit
        {
            return Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                limit,
            }
            .into());
        }
        Ok(())
    }

    fn finish(&mut self, error: Option<Error>) -> Option<Error> {
        let mut errors = Vec::new();
        let count = self.sources.iter().filter(|s| s.error.is_some()).count()
            + usize::from(error.is_some());
        // A fatal error stays top level so an enclosing merge stops on it
        // instead of deferring it inside `ChunkSources`.
        let result = if error.as_ref().is_some_and(is_fatal) {
            error
        } else if errors.try_reserve_exact(count).is_err() {
            Some(ErrorKind::AllocationFailed.into())
        } else {
            errors.extend(self.sources.iter_mut().filter_map(|s| s.error.take()));
            errors.extend(error);
            match errors.len() {
                0 => None,
                1 => errors.pop(),
                _ => Some(ErrorKind::ChunkSources(errors).into()),
            }
        };
        self.sources = Vec::new();
        self.heap = Vec::new();
        self.memory = None;
        self.series_memory = None;
        result
    }
}

/// Reports whether a source error stops the merge instead of being deferred.
fn is_fatal(error: &Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::Cancelled
            | ErrorKind::DeadlineExceeded
            | ErrorKind::LimitExceeded { .. }
            | ErrorKind::AllocationFailed
    )
}

impl<'a> Iterator for MergedChunks<'a> {
    type Item = Result<QueryChunk<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.memory.as_ref()?;
        let result = self.next_chunk().and_then(|chunk| {
            if let Some(chunk) = &chunk {
                self.check_size(chunk)?;
                if self.count_samples {
                    self.context.samples(chunk.chunk.num_samples())?;
                }
            }
            Ok(chunk)
        });
        match result {
            Ok(Some(chunk)) => Some(Ok(chunk)),
            Ok(None) => self.finish(None).map(Err),
            Err(error) => self.finish(Some(error)).map(Err),
        }
    }
}
impl FusedIterator for MergedChunks<'_> {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EncodedChunk, QueryOptions, Sample};
    use serde::Deserialize;
    use std::io::{BufRead, BufReader};

    #[derive(Deserialize)]
    struct Payload {
        min: i64,
        max: i64,
        encoding: u8,
        hex: String,
    }
    impl Payload {
        fn chunk(&self) -> QueryChunk<'static> {
            let bytes = self
                .hex
                .as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
                .collect();
            QueryChunk {
                min_time: self.min,
                max_time: self.max,
                chunk: EncodedChunk::from_bytes(self.encoding, bytes).unwrap(),
            }
        }
    }
    #[derive(Deserialize)]
    struct Input {
        chunks: Vec<Payload>,
        error: String,
    }
    #[derive(Deserialize)]
    struct Case {
        name: String,
        encoding: u8,
        sources: Vec<Input>,
        chunks: Vec<Payload>,
        error: String,
    }

    fn merger(
        context: &QueryContext,
        encoding: FloatChunkEncoding,
    ) -> Result<MergedChunks<'static>> {
        MergedChunks::new(context.clone(), Arc::new(context.reserve(0)?), encoding)
    }

    #[test]
    fn direct_go_compactor_bytes_ties_reinsertion_and_error_positions() -> Result<()> {
        let decoder = ruzstd::decoding::StreamingDecoder::new(
            include_bytes!("../../../testdata/tsdb/chunk-merge.jsonl.zst").as_slice(),
        )
        .unwrap();
        let mut totals = [0usize; 3];
        for line in BufReader::new(decoder).lines() {
            let c: Case = serde_json::from_str(&line?)?;
            let context = QueryContext::new(QueryOptions::default());
            let mut merged = merger(
                &context,
                if c.encoding == 1 {
                    FloatChunkEncoding::Xor
                } else {
                    FloatChunkEncoding::Xor2
                },
            )?;
            for source in c.sources {
                let mut chunks = source
                    .chunks
                    .iter()
                    .map(|p| Ok(p.chunk()))
                    .collect::<Vec<_>>();
                match source.error.as_str() {
                    "" => {}
                    "first" => chunks.push(Err(ErrorKind::InvalidData("first").into())),
                    "second" => chunks.push(Err(ErrorKind::InvalidData("second").into())),
                    _ => panic!("unexpected fixture error"),
                }
                merged.push(Source::Test(chunks.into_iter()))?;
            }
            for (i, p) in c.chunks.iter().enumerate() {
                let expected = p.chunk();
                let actual = merged
                    .next()
                    .unwrap_or_else(|| panic!("{} missing {i}", c.name))?;
                assert_eq!(
                    (actual.min_time, actual.max_time, actual.chunk.encoding()),
                    (p.min, p.max, p.encoding),
                    "{} output {i}",
                    c.name
                );
                assert_eq!(
                    actual.chunk.bytes(),
                    expected.chunk.bytes(),
                    "{} output {i}",
                    c.name
                );
                totals[1] += 1;
            }
            if !c.error.is_empty() {
                assert!(
                    merged.next().expect("Go iterator failure").is_err(),
                    "{}",
                    c.name
                );
                totals[2] += 1;
            }
            assert!(merged.next().is_none(), "{} trailing output", c.name);
            assert!(merged.next().is_none());
            totals[0] += 1;
        }
        assert_eq!(totals, [500, 47_262, 10]);
        Ok(())
    }

    fn scalar(start: i64, count: usize, value: f64) -> QueryChunk<'static> {
        QueryChunk {
            min_time: start,
            max_time: start + count as i64 - 1,
            chunk: EncodedChunk::from_float_samples(
                FloatChunkEncoding::Xor,
                (0..count).map(|i| Sample {
                    timestamp: start + i as i64,
                    start_timestamp: None,
                    value: value + i as f64,
                }),
            )
            .unwrap(),
        }
    }

    #[test]
    fn final_chunks_charge_atomic_quotas_and_release_pending_memory() -> Result<()> {
        const MEMORY: usize = 2_000_000;
        for failure in 0..4 {
            let options = QueryOptions {
                max_memory_bytes: Some(if failure == 3 { 1024 } else { MEMORY }),
                max_samples: (failure == 0).then_some(130),
                max_chunk_bytes: (failure == 2).then_some(2),
                ..Default::default()
            };
            let cancellation = options.cancellation.clone();
            let context = QueryContext::new(options);
            let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
            for value in [1., 1000.] {
                merged.push(Source::Test(vec![Ok(scalar(1, 400, value))].into_iter()))?;
            }
            if failure < 2 {
                assert_eq!(merged.next().unwrap()?.chunk.num_samples(), 120);
            }
            if failure == 1 {
                cancellation.cancel();
            }
            assert!(matches!(
                merged
                    .next()
                    .as_ref()
                    .map(|r| r.as_ref().map_err(|e| e.kind())),
                Some(Err(ErrorKind::LimitExceeded { .. } | ErrorKind::Cancelled))
            ));
            assert!(merged.next().is_none());
            assert!(merged.sources.is_empty());
            assert!(merged.heap.is_empty());
            assert!(merged.memory.is_none());
            if failure != 1 {
                drop(context.reserve(if failure == 3 { 1024 } else { MEMORY })?);
            }
            if failure == 0 {
                context.samples(10)?;
            }
        }
        Ok(())
    }

    #[test]
    fn merging_scalar_chunks_does_not_charge_per_payload_byte() -> Result<()> {
        const LIMIT: usize = 1_000_000;
        // Noisy values take most of their 64 bits, as real gauges do.
        let noisy = |offset: f64| QueryChunk {
            min_time: 1,
            max_time: 400,
            chunk: EncodedChunk::from_float_samples(
                FloatChunkEncoding::Xor,
                (0..400).map(|i| Sample {
                    timestamp: 1 + i as i64,
                    start_timestamp: None,
                    value: (i as f64 + offset).sin(),
                }),
            )
            .unwrap(),
        };
        let inputs = [noisy(0.), noisy(0.5)];
        let length = inputs.iter().map(|c| c.chunk.bytes().len()).min().unwrap();
        // The former allowance charged 512 bytes per payload byte of each.
        assert!(2 * 512 * length > LIMIT);
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
        for input in inputs {
            merged.push(Source::Test(vec![Ok(input)].into_iter()))?;
        }
        let output = merged.by_ref().collect::<Result<Vec<_>>>()?;
        assert_eq!(
            output.iter().map(|c| c.chunk.num_samples()).sum::<usize>(),
            400
        );
        drop(merged);
        drop(context.reserve(LIMIT)?);
        Ok(())
    }

    #[test]
    fn pending_remainders_release_the_recoding_allowance() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(2_000_000),
            ..Default::default()
        });
        let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
        for value in [1., 1000.] {
            merged.push(Source::Test(vec![Ok(scalar(1, 400, value))].into_iter()))?;
        }
        assert_eq!(merged.next().unwrap()?.chunk.num_samples(), 120);
        // Recoding charged at least 128 bytes per input sample; the waiting
        // remainders hold far less than one input's share.
        assert!(context.reserved() < 128 * 400);
        // The pending source keeps its four output slots and the buffers of
        // its three remainders, one of them already positioned.
        let (charged, buffers) = merged
            .sources
            .iter()
            .find_map(|cursor| match &cursor.source {
                Some(Source::Pending {
                    chunks,
                    _memory: memory,
                }) => Some((
                    memory.charged(),
                    chunks
                        .as_slice()
                        .iter()
                        .chain(cursor.current.as_ref().map(|held| &held.value))
                        .map(|c| c.chunk.heap_bytes())
                        .sum::<usize>(),
                )),
                _ => None,
            })
            .unwrap();
        assert_eq!(charged, 4 * size_of::<QueryChunk<'_>>() + buffers);
        assert_eq!(
            merged
                .by_ref()
                .map(|c| c.map(|c| c.chunk.num_samples()))
                .sum::<Result<usize>>()?,
            280
        );
        drop(merged);
        assert_eq!(context.reserved(), 0);
        Ok(())
    }

    #[test]
    fn nonoverlapping_chunks_pass_through_without_group_reservations() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(1 << 20),
            ..Default::default()
        });
        let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
        for start in [0, 10] {
            let chunks = (0..3).map(|i| Ok(scalar(start + i * 100, 5, 1.)));
            merged.push(Source::Test(chunks.collect::<Vec<_>>().into_iter()))?;
        }
        let before = context.reservations();
        assert_eq!(merged.by_ref().count(), 6);
        // One reservation holds each source chunk; none is made per group.
        assert_eq!(context.reservations() - before, 6);
        Ok(())
    }

    #[test]
    fn errors_are_deferred_and_ordered_and_single_sources_do_not_read_ahead() -> Result<()> {
        let context = QueryContext::new(QueryOptions::default());
        let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
        merged.push(Source::Test(
            vec![Err(ErrorKind::InvalidData("first").into())].into_iter(),
        ))?;
        merged.push(Source::Test(
            vec![Ok(scalar(1, 1, 1.)), Err(ErrorKind::UnexpectedEof.into())].into_iter(),
        ))?;
        assert_eq!(merged.next().unwrap()?.min_time, 1);
        let error = merged.next().unwrap().unwrap_err();
        assert!(
            matches!(error.kind(), ErrorKind::ChunkSources(e) if matches!(e.iter().map(Error::kind).collect::<Vec<_>>().as_slice(), [ErrorKind::InvalidData("first"), ErrorKind::UnexpectedEof]))
        );
        assert!(std::error::Error::source(&error).is_some());
        assert!(merged.next().is_none());
        let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
        merged.push(Source::Test(
            vec![Ok(scalar(1, 1, 1.)), Err(ErrorKind::Cancelled.into())].into_iter(),
        ))?;
        assert!(merged.next().unwrap().is_ok());
        assert!(matches!(
            merged
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::Cancelled))
        ));
        assert!(merged.next().is_none());
        Ok(())
    }

    #[test]
    fn nested_fatal_errors_are_not_wrapped_with_deferred_errors() -> Result<()> {
        for fatal in 0..2 {
            let context = QueryContext::new(QueryOptions::default());
            let mut inner = merger(&context, FloatChunkEncoding::Xor)?;
            inner.push(Source::Test(
                vec![Err(ErrorKind::InvalidData("corrupt").into())].into_iter(),
            ))?;
            let error: Error = if fatal == 0 {
                ErrorKind::LimitExceeded {
                    resource: "chunk bytes",
                    limit: 1,
                }
                .into()
            } else {
                ErrorKind::AllocationFailed.into()
            };
            inner.push(Source::Test(
                vec![Ok(scalar(1, 1, 1.)), Err(error)].into_iter(),
            ))?;
            let mut outer = merger(&context, FloatChunkEncoding::Xor)?;
            outer.push(Source::Merged(Box::new(inner.uncounted())))?;
            outer.push(Source::Test(
                vec![Ok(scalar(100, 1, 1.)), Ok(scalar(200, 1, 1.))].into_iter(),
            ))?;
            let error = outer.next().unwrap().unwrap_err();
            if fatal == 0 {
                assert!(matches!(
                    error.kind(),
                    ErrorKind::LimitExceeded {
                        resource: "chunk bytes",
                        ..
                    }
                ));
            } else {
                assert!(matches!(error.kind(), ErrorKind::AllocationFailed));
            }
            assert!(outer.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn merged_output_size_cap_and_successful_drop_release_memory() -> Result<()> {
        const MEMORY: usize = 2_000_000;
        let inputs = (0..20)
            .map(|source| QueryChunk {
                min_time: source + 1,
                max_time: source + 41,
                chunk: EncodedChunk::from_float_samples(
                    FloatChunkEncoding::Xor,
                    (0..3).map(|i| Sample {
                        timestamp: source + 1 + i * 20,
                        start_timestamp: None,
                        value: (source * 100 + i) as f64,
                    }),
                )
                .unwrap(),
            })
            .collect::<Vec<_>>();
        let largest_input = inputs.iter().map(|c| c.chunk.bytes().len()).max().unwrap();
        for capped in [false, true] {
            let context = QueryContext::new(QueryOptions {
                max_memory_bytes: Some(MEMORY),
                max_chunk_bytes: capped.then_some(largest_input),
                ..Default::default()
            });
            let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
            for input in &inputs {
                merged.push(Source::Test(vec![Ok(input.clone())].into_iter()))?;
            }
            if capped {
                assert!(matches!(
                    merged
                        .next()
                        .as_ref()
                        .map(|r| r.as_ref().map_err(|e| e.kind())),
                    Some(Err(ErrorKind::LimitExceeded {
                        resource: "chunk bytes",
                        ..
                    }))
                ));
            } else {
                let chunk = merged.next().unwrap()?;
                assert_eq!(chunk.chunk.num_samples(), 60);
                assert!(chunk.chunk.bytes().len() > largest_input);
            }
            assert!(merged.next().is_none());
            drop(context.reserve(MEMORY)?);
            let mut merged = merger(&context, FloatChunkEncoding::Xor)?;
            merged.push(Source::Test(vec![Ok(scalar(0, 400, 1.))].into_iter()))?;
            drop(merged);
            drop(context.reserve(MEMORY)?);
        }
        Ok(())
    }
}
