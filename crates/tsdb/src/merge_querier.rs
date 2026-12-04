//! Caller-composed merges of block, store, head and database queriers.
//!
//! This mirrors Go's `storage.NewMergeQuerier` with `ChainedSeriesMerge` and
//! `NewMergeChunkQuerier` with the compacting chunk merger.

use std::{iter::FusedIterator, mem::size_of, ops::Range, sync::Arc};

use crate::{
    Block, ChunkMeta, FloatChunkEncoding, Label, LabelHints, Matcher, Querier, QueryOptions,
    Result, Sample, SampleValue, SearchHints, SearchResults, SelectHints, Selector, SeriesRef,
    StoreQuerier, TsdbQuerier,
    block::ChunkIter,
    control::{MemoryReservation, QueryContext},
    head_query::{HeadSamples, HeadSelection},
    selection::{Candidate, Cursor, MergeSelection, Sources},
    store::reserve_slot,
};

/// Selection state shared by every source of one member series.
#[derive(Clone)]
pub(crate) struct LeafParams {
    pub(crate) range: Range<i64>,
    pub(crate) disable_trimming: bool,
    pub(crate) series_only: bool,
    pub(crate) context: QueryContext,
}

/// One member's contribution to a merged series: a leaf or a nested merge.
pub(crate) enum MergeSource<'a> {
    Block {
        block: &'a Block,
        reference: SeriesRef,
        chunks: Arc<Vec<ChunkMeta>>,
        memory: Arc<MemoryReservation>,
        params: LeafParams,
    },
    Head {
        selection: Arc<HeadSelection<'a>>,
        params: LeafParams,
    },
    Group {
        sources: Vec<MergeSource<'a>>,
        context: QueryContext,
        encoding: FloatChunkEncoding,
        memory: Arc<MemoryReservation>,
        _sources: MemoryReservation,
    },
}

impl<'a> MergeSource<'a> {
    /// Collapse one source as Go returns a lone series; group several.
    pub(crate) fn group(
        mut sources: Vec<MergeSource<'a>>,
        context: &QueryContext,
        encoding: FloatChunkEncoding,
        memory: Arc<MemoryReservation>,
    ) -> Result<Self> {
        if sources.len() == 1 {
            return Ok(sources.pop().expect("one source"));
        }
        let reservation = context.reserve(sources.capacity() * size_of::<MergeSource<'_>>())?;
        Ok(Self::Group {
            sources,
            context: context.clone(),
            encoding,
            memory,
            _sources: reservation,
        })
    }

    /// Convert collected sources, charging the new list to the member's scope.
    pub(crate) fn collect<T>(
        sources: &[T],
        context: &QueryContext,
        convert: impl Fn(&T) -> MergeSource<'a>,
    ) -> Result<Vec<MergeSource<'a>>> {
        let mut memory = context.reserve(0)?;
        let mut output = Vec::new();
        for source in sources {
            reserve_slot(&mut output, &mut memory, context)?;
            output.push(convert(source));
        }
        Ok(output)
    }

    fn sample_source(
        &self,
        float_histograms: bool,
    ) -> Result<Option<crate::sample_merge::Source<'a>>> {
        use crate::sample_merge::{ChainSamples, Source};
        Ok(match self {
            Self::Block {
                block,
                reference,
                chunks,
                memory,
                params,
            } => {
                params.context.check()?;
                if params.series_only {
                    return Ok(None);
                }
                Some(Source::Block(Box::new(
                    block
                        .samples_for_chunks(
                            *reference,
                            ChunkIter::shared(Arc::clone(chunks), Some(Arc::clone(memory))),
                            params.range.clone(),
                            Some(params.context.clone()),
                            false,
                            params.disable_trimming,
                        )?
                        .project_float_histograms(float_histograms),
                )))
            }
            Self::Head { selection, params } => {
                params.context.check()?;
                if params.series_only {
                    return Ok(None);
                }
                Some(Source::Head(Box::new(HeadSamples::from_selection(
                    selection,
                    params.range.clone(),
                    params.context.clone(),
                    params.disable_trimming,
                    float_histograms,
                )?)))
            }
            Self::Group {
                sources,
                context,
                memory,
                ..
            } => {
                context.check()?;
                let mut chain = ChainSamples::new(context.clone(), memory.clone(), false)?;
                for source in sources {
                    if let Some(source) = source.sample_source(float_histograms)? {
                        chain.push(source)?;
                    }
                }
                Some(Source::Chain(Box::new(chain)))
            }
        })
    }

    fn chunk_source(&self) -> Result<crate::chunk_merge::Source<'a>> {
        use crate::chunk_merge::Source;
        Ok(match self {
            Self::Block {
                block,
                reference,
                chunks,
                memory,
                params,
            } => Source::Block(Box::new(
                block
                    .chunks_for_selected(
                        *reference,
                        ChunkIter::shared(Arc::clone(chunks), Some(Arc::clone(memory))),
                        params.range.clone(),
                        params.disable_trimming,
                        Some(params.context.clone()),
                    )?
                    .uncounted(),
            )),
            Self::Head { selection, params } => {
                Source::Head(Box::new(crate::HeadQueryChunks::new(
                    selection.clone(),
                    params.range.clone(),
                    params.disable_trimming,
                    params.context.clone(),
                    false,
                )?))
            }
            Self::Group {
                sources,
                context,
                encoding,
                memory,
                ..
            } => {
                let mut chunks =
                    crate::MergedChunks::new(context.clone(), memory.clone(), *encoding)?
                        .uncounted();
                for source in sources {
                    chunks.push(source.chunk_source()?)?;
                }
                Source::Merged(Box::new(chunks))
            }
        })
    }
}

/// A querier that can join a [`MergeQuerier`].
///
/// Convert queriers with `From`: block [`Querier`], [`StoreQuerier`],
/// [`TsdbQuerier`], [`crate::HeadQuerier`] and nested [`MergeQuerier`]s. A
/// member keeps its own range, options and accounting scope.
#[derive(Clone, Debug)]
pub struct MergeMember<'a>(Member<'a>);

#[derive(Clone, Debug)]
enum Member<'a> {
    Block(Querier<'a>),
    Store(StoreQuerier<'a>),
    Tsdb(TsdbQuerier<'a>),
    Merge(MergeQuerier<'a>),
}

impl<'a> From<Querier<'a>> for MergeMember<'a> {
    fn from(querier: Querier<'a>) -> Self {
        Self(Member::Block(querier))
    }
}
impl<'a> From<StoreQuerier<'a>> for MergeMember<'a> {
    fn from(querier: StoreQuerier<'a>) -> Self {
        Self(Member::Store(querier))
    }
}
impl<'a> From<TsdbQuerier<'a>> for MergeMember<'a> {
    fn from(querier: TsdbQuerier<'a>) -> Self {
        Self(Member::Tsdb(querier))
    }
}
impl<'a> From<crate::HeadQuerier<'a>> for MergeMember<'a> {
    fn from(querier: crate::HeadQuerier<'a>) -> Self {
        Self(Member::Tsdb(querier.inner))
    }
}
impl<'a> From<MergeQuerier<'a>> for MergeMember<'a> {
    fn from(querier: MergeQuerier<'a>) -> Self {
        Self(Member::Merge(querier))
    }
}

impl<'a> Member<'a> {
    // Go filters no-op queriers before deciding whether to merge at all.
    fn participates(&self) -> bool {
        match self {
            Self::Block(_) => true,
            Self::Store(store) => store.block_querier_count() > 0,
            Self::Tsdb(tsdb) => tsdb.merge_querier_count() > 0,
            Self::Merge(merge) => merge.participating() > 0,
        }
    }

    fn select(
        &self,
        matchers: &[Matcher],
        hints: &SelectHints,
        context: &QueryContext,
    ) -> Result<MemberCursor<'a>> {
        let selected = match self {
            Self::Block(querier) => {
                Selected::Block(querier.select_series_with_hints(matchers, hints.clone())?)
            }
            Self::Store(querier) => {
                Selected::Store(querier.select_with_hints(matchers, hints.clone())?)
            }
            Self::Tsdb(querier) => {
                Selected::Tsdb(querier.select_with_hints(matchers, hints.clone())?)
            }
            Self::Merge(querier) => Selected::Merge(Box::new(
                querier.select_with_hints(matchers, hints.clone())?,
            )),
        };
        Ok(MemberCursor {
            selected,
            context: context.clone(),
        })
    }

    fn discover(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        match (self, name) {
            (Self::Block(q), None) => q.label_names_with_hints(matchers, hints),
            (Self::Block(q), Some(name)) => q.label_values_with_hints(name, matchers, hints),
            (Self::Store(q), None) => q.label_names_with_hints(matchers, hints),
            (Self::Store(q), Some(name)) => q.label_values_with_hints(name, matchers, hints),
            (Self::Tsdb(q), None) => q.label_names_with_hints(matchers, hints),
            (Self::Tsdb(q), Some(name)) => q.label_values_with_hints(name, matchers, hints),
            (Self::Merge(q), None) => q.label_names_with_hints(matchers, hints),
            (Self::Merge(q), Some(name)) => q.label_values_with_hints(name, matchers, hints),
        }
    }

    fn search(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: SearchHints<'_>,
    ) -> Result<SearchResults<'a>> {
        match (self, name) {
            (Self::Block(q), None) => q.search_label_names(matchers, hints),
            (Self::Block(q), Some(name)) => q.search_label_values(name, matchers, hints),
            (Self::Store(q), None) => q.search_label_names(matchers, hints),
            (Self::Store(q), Some(name)) => q.search_label_values(name, matchers, hints),
            (Self::Tsdb(q), None) => q.search_label_names(matchers, hints),
            (Self::Tsdb(q), Some(name)) => q.search_label_values(name, matchers, hints),
            (Self::Merge(q), None) => q.search_label_names(matchers, hints),
            (Self::Merge(q), Some(name)) => q.search_label_values(name, matchers, hints),
        }
    }
}

enum Selected<'a> {
    Block(crate::SeriesHandles<'a>),
    Store(crate::StoreSelect<'a>),
    Tsdb(crate::TsdbSelect<'a>),
    Merge(Box<MergeSelect<'a>>),
}

struct MemberCursor<'a> {
    selected: Selected<'a>,
    context: QueryContext,
}

impl<'a> Cursor<'a> for MemberCursor<'a> {
    type Source = MergeSource<'a>;
    fn advance(&mut self) -> Result<Option<Candidate<'a, MergeSource<'a>>>> {
        self.context.check()?;
        let parts = match &mut self.selected {
            Selected::Block(selected) => selected.next().map(|s| s?.into_merge_parts()),
            Selected::Store(selected) => selected.next().map(|s| s?.into_merge_parts()),
            Selected::Tsdb(selected) => selected.next().map(|s| s?.into_merge_parts()),
            Selected::Merge(selected) => selected.next().map(|s| s?.into_merge_parts()),
        };
        let Some((labels, source)) = parts.transpose()? else {
            return Ok(None);
        };
        let memory = self
            .context
            .reserve(labels.capacity() * size_of::<Label<'_>>())?;
        Ok(Some(Candidate {
            labels,
            source,
            memory,
        }))
    }
}

/// Merges series from caller-owned queriers, like Go's `NewMergeQuerier`.
///
/// Members are selected in order with the same matchers and hints. Equal label
/// sets join in Go's series-set heap order and samples use Go's timestamp-only
/// `ChainedSeriesMerge`, so duplicate choices depend on member order and on
/// nesting. Every member is queried. Like the no-op queriers Go drops, members
/// that select no reader for their range, such as a store with no block in
/// range or a head whose data starts after it, do not count as participants.
/// A member that selects a reader participates even when it returns no series.
/// With a single participant the merge behaves exactly like that member alone,
/// without applying the series limit; [`SelectHints::limit`] truncates the
/// merged output otherwise. Store, database and head members are merges of their own sources.
///
/// Members keep their ranges, options and accounting. They charge the series
/// they select and their own working memory, chunk sizes and cancellation. This
/// querier charges merged series, final samples or chunks and merge workspace
/// to its own options. Selected handles borrow the queried data, not this value.
#[derive(Clone, Debug)]
pub struct MergeQuerier<'a> {
    members: Vec<MergeMember<'a>>,
    context: QueryContext,
    encoding: FloatChunkEncoding,
}

impl<'a> MergeQuerier<'a> {
    /// Merge members in the given order, with default options and XOR compaction.
    pub fn new(members: impl IntoIterator<Item = MergeMember<'a>>) -> Self {
        Self {
            members: members.into_iter().collect(),
            context: QueryContext::new(QueryOptions::default()),
            encoding: FloatChunkEncoding::Xor,
        }
    }

    /// Replace options, starting a fresh budget shared by subsequent results.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.context = QueryContext::new(options);
        self
    }

    /// Float encoding for chunks re-encoded when this merge compacts overlaps.
    /// Known start timestamps still require XOR2. Members keep their own policy.
    pub fn with_float_chunk_encoding(mut self, encoding: FloatChunkEncoding) -> Self {
        self.encoding = encoding;
        self
    }

    fn participating(&self) -> usize {
        self.members.iter().filter(|m| m.0.participates()).count()
    }

    /// Select merged series in lexicographic label order.
    pub fn select(&self, matchers: &[Matcher]) -> Result<MergeSelect<'a>> {
        self.select_with_hints(matchers, SelectHints::default())
    }

    /// Select with hints passed unchanged to every member.
    ///
    /// The series limit applies to merged output when several members
    /// participate. Range overrides, sharding, trimming and series-only
    /// behavior are each applied by the members.
    pub fn select_with_hints(
        &self,
        matchers: &[Matcher],
        hints: SelectHints,
    ) -> Result<MergeSelect<'a>> {
        self.context.check()?;
        let limit = if self.participating() > 1 {
            hints.limit
        } else {
            0
        };
        let mut selected = MergeSelection::new(&self.context, limit)?;
        for member in &self.members {
            selected.push(member.0.select(matchers, &hints, &self.context)?)?;
        }
        Ok(MergeSelect {
            selected,
            context: self.context.clone(),
            encoding: self.encoding,
        })
    }

    /// Parse a metric selector and select merged series without evaluating PromQL.
    pub fn select_selector(&self, expression: &str) -> Result<MergeSelect<'a>> {
        self.context.check()?;
        self.select(Selector::parse(expression)?.matchers())
    }

    /// Return sorted, unique label names from every member.
    pub fn label_names(&self, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.label_names_with_hints(matchers, LabelHints::default())
    }

    /// Return label names, truncated to the smallest `limit` merged names.
    pub fn label_names_with_hints(
        &self,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.discover(None, matchers, hints)
    }

    /// Return sorted, unique values of a label from every member.
    pub fn label_values(&self, name: &str, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.label_values_with_hints(name, matchers, LabelHints::default())
    }

    /// Return label values, truncated to the smallest `limit` merged values.
    ///
    /// Members receive the hints unchanged; with `limit_smallest` false each may
    /// return an arbitrary subset, as in Go.
    pub fn label_values_with_hints(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.discover(Some(name), matchers, hints)
    }

    fn discover(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.context.check()?;
        // Go merges sorted member results and keeps the first `limit` values.
        let mut output = crate::discovery::LabelSet::new(
            &self.context,
            LabelHints {
                limit_smallest: true,
                ..hints
            },
        )?;
        for member in &self.members {
            for value in member.0.discover(name, matchers, hints)? {
                output.insert(value)?;
            }
        }
        Ok(output.finish())
    }

    /// Search label names in every member, then rank and limit unique results.
    ///
    /// Like Go, a member's source failure does not hide the other members'
    /// results: the failures follow them as one final error, in member order.
    pub fn search_label_names(
        &self,
        matchers: &[Matcher],
        hints: SearchHints<'_>,
    ) -> Result<SearchResults<'a>> {
        self.search(None, matchers, hints)
    }

    /// Search values of a label in every member, then rank and limit unique results.
    pub fn search_label_values(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: SearchHints<'_>,
    ) -> Result<SearchResults<'a>> {
        self.search(Some(name), matchers, hints)
    }

    fn search(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: SearchHints<'_>,
    ) -> Result<SearchResults<'a>> {
        self.context.check()?;
        // Each member ranks and limits its own results, as Go's searchers do.
        // Re-ranking their union equals Go's pairwise merge because a filter
        // returns the same score for a value in every source.
        // Like Go's merged search, a member's trailing source failure does not
        // drop the other members' results: it is reported after them. A failed
        // call (cancellation, limits, invalid scores) still fails the merge.
        let mut output = crate::search::SearchCollector::new(&self.context, hints)?;
        for member in &self.members {
            for result in member.0.search(name, matchers, hints)? {
                match result {
                    // Members scored their results with the same hints.
                    Ok(result) => output.insert_scored(result)?,
                    Err(error) => output.defer_error(error)?,
                }
            }
        }
        output.finish()
    }
}

/// Fallible merged series selection; an error permanently ends iteration.
pub struct MergeSelect<'a> {
    selected: MergeSelection<'a, MemberCursor<'a>>,
    context: QueryContext,
    encoding: FloatChunkEncoding,
}

impl<'a> Iterator for MergeSelect<'a> {
    type Item = Result<MergeSeries<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.selected.next().map(|group| {
            let group = group?;
            if let Err(error) = self.context.series() {
                self.selected.finish();
                return Err(error);
            }
            Ok(MergeSeries {
                labels: group.labels,
                sources: group.sources,
                context: self.context.clone(),
                memory: group.memory,
                encoding: self.encoding,
            })
        })
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.selected.size_hint()
    }
}
impl FusedIterator for MergeSelect<'_> {}

/// One merged series, borrowing the queried data, with independent cursors.
pub struct MergeSeries<'a> {
    labels: Vec<Label<'a>>,
    // Inline for a lone source: converting it to a `Vec` would add an
    // infallible allocation per series.
    sources: Sources<MergeSource<'a>>,
    context: QueryContext,
    memory: Arc<MemoryReservation>,
    encoding: FloatChunkEncoding,
}

impl<'a> MergeSeries<'a> {
    /// Labels shared by all contributing members.
    pub fn labels(&self) -> &[Label<'a>] {
        &self.labels
    }

    /// Number of members contributing this series, each possibly a merge itself.
    pub fn source_count(&self) -> usize {
        self.sources.len()
    }

    /// Merge samples with Go's chain iterator; nested members chain their own.
    /// Series-only members contribute empty iterators.
    pub fn samples(&self) -> Result<MergeSamples<'a>> {
        self.samples_internal(false)
    }

    /// Merge samples with integer histograms converted to floating counts.
    pub fn float_histogram_samples(&self) -> Result<MergeSamples<'a>> {
        self.samples_internal(true)
    }

    fn samples_internal(&self, float_histograms: bool) -> Result<MergeSamples<'a>> {
        self.context.check()?;
        let mut chain = crate::sample_merge::ChainSamples::new(
            self.context.clone(),
            self.memory.clone(),
            true,
        )?;
        for source in &self.sources {
            if let Some(source) = source.sample_source(float_histograms)? {
                chain.push(source)?;
            }
        }
        Ok(MergeSamples { chain })
    }

    /// Merge encoded chunks with Go's compacting chunk merger.
    ///
    /// Like Go's chunk queriers, this ignores series-only hints. Nested members
    /// compact their own overlaps first, with their own float encoding.
    pub fn chunks(&self) -> Result<crate::MergedChunks<'a>> {
        self.context.check()?;
        let mut chunks =
            crate::MergedChunks::new(self.context.clone(), self.memory.clone(), self.encoding)?;
        for source in &self.sources {
            chunks.push(source.chunk_source()?)?;
        }
        Ok(chunks)
    }

    pub(crate) fn into_merge_parts(self) -> Result<(Vec<Label<'a>>, MergeSource<'a>)> {
        let source = match self.sources {
            Sources::One([source]) => source,
            Sources::Many(sources) => {
                MergeSource::group(sources, &self.context, self.encoding, self.memory)?
            }
        };
        Ok((self.labels, source))
    }
}

/// Chronological merged samples; errors and exhaustion fuse the iterator.
pub struct MergeSamples<'a> {
    chain: crate::sample_merge::ChainSamples<'a>,
}
impl MergeSamples<'_> {
    /// Consume the first remaining sample at or after the target timestamp.
    /// Earlier targets do not rewind. A later `next` continues after the result.
    pub fn seek(&mut self, timestamp: i64) -> Option<Result<Sample<SampleValue>>> {
        self.chain.advance(Some(timestamp))
    }
}
impl Iterator for MergeSamples<'_> {
    type Item = Result<Sample<SampleValue>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.chain.advance(None)
    }
}
impl FusedIterator for MergeSamples<'_> {}
