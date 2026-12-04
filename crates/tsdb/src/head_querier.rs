//! Sample and label queries over the replayed head alone.

use std::ops::Range;

use crate::{
    FloatChunkEncoding, HeadReader, LabelHints, Matcher, QueryOptions, Result, SearchHints,
    SearchResults, SelectHints, Store, TsdbQuerier, TsdbSelect,
};

// The head part of Go's DB querier is a database querier without blocks.
static NO_BLOCKS: Store = Store::empty();

impl<'a> HeadReader<'a> {
    /// Query samples and labels of the replayed head over a half-open range.
    ///
    /// This is the head part of Go's `DB.Querier`: a `RangeHead` block querier,
    /// wrapped by `HeadAndOOOQuerier` when the range overlaps out-of-order data.
    /// Shard hints follow the head's Go `EnableSharding`:
    /// [`crate::ReplayOptions::enable_head_sharding`] for [`crate::Tsdb`],
    /// always disabled for [`crate::ReadOnlyDb`]. Each querier starts its own
    /// scope.
    pub fn querier(self, range: Range<i64>) -> Result<HeadQuerier<'a>> {
        let inner = TsdbQuerier::new(&NO_BLOCKS, self.head, FloatChunkEncoding::Xor, range)?
            .with_head_sharding(self.head.sharding);
        Ok(HeadQuerier { inner })
    }
}

/// Head-only sample, label and search queries with Go's head semantics.
///
/// The head participates when the range ends after the in-order minimum or
/// overlaps out-of-order data; otherwise every query is empty, and a merge
/// drops this querier as Go drops a missing head querier. In-order chunks start
/// at the later of the range start and the head minimum. Out-of-order chunks are
/// included only when the range overlaps them, and overlapping chunks use Go's
/// composite order. Tombstones apply to samples, not to label discovery, which
/// requires the range to overlap the in-order head bounds. A single head ignores
/// [`SelectHints::limit`]. Shard hints fail while the head participates with a
/// non-empty selection range unless the head enables sharding. Selected series
/// are [`crate::TsdbSeries`] handles.
#[derive(Clone, Debug)]
pub struct HeadQuerier<'a> {
    pub(crate) inner: TsdbQuerier<'a>,
}

impl<'a> HeadQuerier<'a> {
    /// Replace options and start a fresh budget shared by subsequent results.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.inner = self.inner.with_options(options);
        self
    }

    /// Select head series in lexicographic label order.
    pub fn select(&self, matchers: &[Matcher]) -> Result<TsdbSelect<'a>> {
        self.inner.select(matchers)
    }

    /// Apply range overrides, sharding, trimming and series-only hints.
    pub fn select_with_hints(
        &self,
        matchers: &[Matcher],
        hints: SelectHints,
    ) -> Result<TsdbSelect<'a>> {
        self.inner.select_with_hints(matchers, hints)
    }

    /// Parse a metric selector and select head series without evaluating PromQL.
    pub fn select_selector(&self, expression: &str) -> Result<TsdbSelect<'a>> {
        self.inner.select_selector(expression)
    }

    /// Return sorted, unique head label names; tombstones do not filter them.
    pub fn label_names(&self, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.inner.label_names(matchers)
    }

    /// Return label names with an optional smallest-result limit.
    pub fn label_names_with_hints(
        &self,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.inner.label_names_with_hints(matchers, hints)
    }

    /// Return sorted, unique head values of a label.
    pub fn label_values(&self, name: &str, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.inner.label_values(name, matchers)
    }

    /// Return label values with an optional smallest-value or arbitrary-subset limit.
    pub fn label_values_with_hints(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.inner.label_values_with_hints(name, matchers, hints)
    }

    /// Search head label names with filtering, scores and ordering.
    pub fn search_label_names(
        &self,
        matchers: &[Matcher],
        hints: SearchHints<'_>,
    ) -> Result<SearchResults<'a>> {
        self.inner.search_label_names(matchers, hints)
    }

    /// Search head values of a label with filtering, scores and ordering.
    pub fn search_label_values(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: SearchHints<'_>,
    ) -> Result<SearchResults<'a>> {
        self.inner.search_label_values(name, matchers, hints)
    }
}
