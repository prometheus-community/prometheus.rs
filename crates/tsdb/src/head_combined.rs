//! Combined physical head metadata and raw composite sample iteration.

use crate::{
    HeadChunkRef, HeadChunkView, HeadReader, HeadSeriesRef, Label, QueryOptions, Result, Sample,
    SampleValue,
    control::QueryContext,
    head::HeadSeries,
    head_query::{HeadChunkMeta, HeadSamples, HeadSelection, HeadWindow, SelectedHeadChunk},
};
use std::{
    iter::FusedIterator,
    ops::{Range, RangeInclusive},
};

impl<'a> HeadReader<'a> {
    /// Collect overlapping in-order and OOO physical chunk groups for one series.
    ///
    /// The half-open window selects physical chunks; samples are not clipped and
    /// tombstones are not applied. In-order selection starts at the larger of
    /// the window start and the head minimum. Missing series return `None`.
    pub fn combined_chunks(
        self,
        reference: HeadSeriesRef,
        range: Range<i64>,
    ) -> Result<Option<HeadChunkGroups<'a>>> {
        let in_order_start = range.start.max(
            self.head
                .time_range
                .as_ref()
                .map_or(i64::MAX, |r| *r.start()),
        );
        self.combined_chunks_with_in_order_start(reference, range, in_order_start)
    }

    /// Collect raw combined metadata with an independent in-order minimum.
    ///
    /// This corresponds to Go's combined head index source windows. The supplied
    /// minimum is used as-is, including when it precedes the reader range or head
    /// minimum. OOO chunks use `range`; both sources use its exclusive end.
    pub fn combined_chunks_with_in_order_start(
        self,
        reference: HeadSeriesRef,
        range: Range<i64>,
        in_order_start: i64,
    ) -> Result<Option<HeadChunkGroups<'a>>> {
        let Some(series) = self.index().series(reference) else {
            return Ok(None);
        };
        let context = QueryContext::new(QueryOptions::default());
        let selection = HeadSelection::raw(
            series.physical().series,
            &HeadWindow {
                range: range.clone(),
                selection: range,
                in_order_start,
                include_ooo: true,
            },
            &context,
        )?;
        Ok(Some(HeadChunkGroups { selection, context }))
    }
}

/// Owned metadata borrowing all physical storage from one immutable head series.
///
/// Groups are ordered by minimum timestamp and retain overlapping chunk members.
/// Metadata construction does not encode or decode sample payloads. There are no
/// query quotas on this low-level view; query adapters apply their own controls.
pub struct HeadChunkGroups<'a> {
    selection: HeadSelection<'a>,
    context: QueryContext,
}
impl<'a> HeadChunkGroups<'a> {
    /// Canonical series identity.
    pub fn reference(&self) -> HeadSeriesRef {
        HeadSeriesRef::from_raw(self.selection.series.reference)
    }
    /// Borrow the series labels in name order.
    pub fn labels(&self) -> impl ExactSizeIterator<Item = Label<'a>> + DoubleEndedIterator {
        self.selection
            .series
            .labels
            .iter()
            .map(|(name, value)| Label { name, value })
    }
    /// Whether the reader window selected no physical chunks.
    pub fn is_empty(&self) -> bool {
        self.selection.chunks.is_empty()
    }
    /// Iterate metadata groups without allocating or reading payloads.
    pub fn iter(&self) -> impl FusedIterator<Item = HeadChunkGroup<'a, '_>> {
        let mut remaining = &self.selection.chunks[..];
        std::iter::from_fn(move || {
            if remaining.is_empty() {
                return None;
            }
            let mut max_time = i64::MIN;
            let end = remaining
                .iter()
                .position(|c| {
                    max_time = max_time.max(c.max);
                    c.end_group
                })
                .expect("terminated physical group")
                + 1;
            let (members, rest) = remaining.split_at(end);
            remaining = rest;
            Some(HeadChunkGroup {
                series: self.selection.series,
                members,
                context: &self.context,
                max_time,
            })
        })
        .fuse()
    }
}

/// One whole physical chunk or a group of overlapping physical chunks.
///
/// Active OOO encoded runs retain their own identity in the group even when
/// they share a packed reference. Keep the group handle for composite reads.
#[derive(Clone, Copy)]
pub struct HeadChunkGroup<'a, 'g> {
    series: &'a HeadSeries,
    members: &'g [HeadChunkMeta],
    context: &'g QueryContext,
    max_time: i64,
}
impl<'a> HeadChunkGroup<'a, '_> {
    /// Inclusive index bounds; a newest in-order member can make the maximum open.
    pub fn time_range(self) -> RangeInclusive<i64> {
        self.members[0].min..=self.max_time
    }
    /// Reference of the first member, matching Go's combined index metadata.
    /// A composite or active OOO group cannot be reconstructed from this ID alone.
    pub fn reference(self) -> Result<HeadChunkRef> {
        let disk_ooo = self.series.chunks.partition_point(|c| c.out_of_order);
        let (position, ooo) = match self.members[0].kind {
            SelectedHeadChunk::Disk(i) if i < disk_ooo => (i, true),
            SelectedHeadChunk::Disk(i) => (i - disk_ooo, false),
            SelectedHeadChunk::InOrder(i) => (self.series.chunks.len() - disk_ooo + i, false),
            SelectedHeadChunk::OutOfOrder(i) => {
                let sealed = self
                    .series
                    .out_of_order_chunks
                    .partition_point(|c| c.start < self.series.out_of_order_active_start);
                (disk_ooo + i.min(sealed), true)
            }
        };
        let reference = HeadChunkRef::in_order(self.series.reference, position)?;
        Ok(HeadChunkRef::from_raw(
            reference.get() | if ooo { 1 << 23 } else { 0 },
        ))
    }
    /// Whether multiple physical chunks require composite sample merging.
    pub fn is_composite(self) -> bool {
        self.members.len() > 1
    }
    /// Return the physical chunk for a single-member group, including active OOO.
    /// A composite instead supplies a sample iterator through `samples()`.
    pub fn chunk(self) -> Option<HeadChunkView<'a>> {
        (!self.is_composite()).then(|| HeadChunkView::selected(self.series, self.members[0].kind))
    }
    /// Iterate all raw samples, merging duplicates within this group like Go.
    /// Tombstones and the reader window do not trim the resulting samples.
    pub fn samples(self) -> Result<HeadChunkSamples<'a>> {
        self.samples_internal(false)
    }
    /// Project integer histograms to float histograms while reading raw samples.
    pub fn float_histogram_samples(self) -> Result<HeadChunkSamples<'a>> {
        self.samples_internal(true)
    }
    fn samples_internal(self, floating: bool) -> Result<HeadChunkSamples<'a>> {
        Ok(HeadChunkSamples {
            inner: HeadSamples::from_raw_chunks(
                self.series,
                self.members,
                self.context.clone(),
                floating,
            )?,
        })
    }
}

/// Fused raw samples from one physical head chunk or composite group.
///
/// The iterator borrows the head snapshot, independently of the metadata handle.
/// Errors are returned once and release decoder/merge workspace.
pub struct HeadChunkSamples<'a> {
    inner: HeadSamples<'a>,
}
impl HeadChunkSamples<'_> {
    /// Consume the next sample at or after the timestamp without rewinding.
    pub fn seek(&mut self, timestamp: i64) -> Option<Result<Sample<SampleValue>>> {
        self.advance(Some(timestamp))
    }
    fn advance(&mut self, timestamp: Option<i64>) -> Option<Result<Sample<SampleValue>>> {
        self.inner
            .advance(timestamp)
            .map(|v| v.map(|(sample, _memory)| sample))
            .transpose()
    }
}
impl Iterator for HeadChunkSamples<'_> {
    type Item = Result<Sample<SampleValue>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.advance(None)
    }
}
impl FusedIterator for HeadChunkSamples<'_> {}
