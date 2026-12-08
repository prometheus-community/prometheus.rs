use crate::ErrorKind;
use std::{
    iter::FusedIterator,
    ops::{Range, RangeInclusive},
    path::Path,
    sync::Arc,
};

use crate::block::ChunkIter;
use crate::control::{MemoryReservation, QueryContext};
use crate::head::{HeadSeries, HeadSnapshot, ReplayOptions, ReplayStats};
use crate::head_query::{HeadSamples, HeadSelection, HeadWindow, select_head_series};
use crate::lock::DirectoryLock;
use crate::selection::{BlockCursor, BlockSeriesSource, Candidate, Cursor, MergeSelection};
use crate::{
    FloatHistogram, Histogram, Label, Matcher, Querier, QueryOptions, Result, Sample, SampleValue,
    Selector, Store, StoreQuerier, ValueType,
};

/// An immutable view of a full Prometheus data directory, including replayed head data.
///
/// Opening acquires the exclusive Prometheus `lock` file before reading data.
/// Contention fails immediately. The lock is held until this database and its
/// borrowers are dropped. External file changes are unsupported; every process
/// accessing the directory must honor the lock. The directory must be writable
/// for lock-file creation and cleanup.
/// Replayed WAL and WBL data is owned: subsequent changes to those files do not
/// alter this view. Persisted block chunks and `chunks_head` payloads are read
/// lazily from disk, so those files must remain available and unchanged
/// throughout querying, including with the buffered constructor. This is not a
/// complete in-memory database copy.
///
/// Queries have independent cursors. Each new querier starts its own limits and
/// cancellation scope; clones and handles share their originating scope.
///
/// [`crate::Db::view`] also returns a `Tsdb`: one published version of a
/// writable database, unaffected by later commits.
///
/// Histogram WAL/WBL replay reconstructs chunk layouts and reset hints.
/// Reserved resolutions are projected to schema 8 before replay. Persisted
/// chunks project their decoded samples while retaining encoded iterator state.
#[derive(Debug)]
pub struct Tsdb {
    // Shared with the writable database and its other published versions.
    pub(crate) store: Arc<Store>,
    pub(crate) head: Arc<HeadSnapshot>,
    pub(crate) float_encoding: crate::FloatChunkEncoding,
    pub(crate) head_sharding: bool,
    // A writable database's retired blocks: after the blocks, so the last
    // view deletes those it held; before the lock, which guards the deletion.
    pub(crate) _graveyard: Option<Arc<crate::append::Graveyard>>,
    // Keep the lock last so block mappings and head storage drop first.
    pub(crate) _lock: Option<Arc<DirectoryLock>>,
}

impl Tsdb {
    /// Read persisted blocks and replay head data with default replay options.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(path, ReplayOptions::default())
    }

    /// Read persisted blocks and replay head data using explicit replay options.
    pub fn open_with_options(path: impl AsRef<Path>, options: ReplayOptions) -> Result<Self> {
        let path = path.as_ref().canonicalize()?;
        let lock = DirectoryLock::acquire(&path)?;
        let store = Store::open(&path)?;
        let head = HeadSnapshot::open(&path, &store, &options)?;
        Ok(Self {
            store: Arc::new(store),
            head: Arc::new(head),
            float_encoding: options.float_chunk_encoding,
            head_sharding: options.enable_head_sharding,
            _graveyard: None,
            _lock: Some(Arc::new(lock)),
        })
    }

    /// Map immutable block and `chunks_head` files and replay WAL/WBL data into owned memory.
    ///
    /// # Safety
    ///
    /// The caller must prevent all mapped block index, block chunk, and
    /// `chunks_head` files from changing or being truncated until this database
    /// and its borrowers are dropped. WAL and WBL files must be stable while
    /// opening for a coherent replay; replayed WAL/WBL data is owned and is not
    /// memory-mapped.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_mmap(path: impl AsRef<Path>) -> Result<Self> {
        // SAFETY: The caller guarantees mapped block and head-chunk file immutability.
        unsafe { Self::open_mmap_with_options(path, ReplayOptions::default()) }
    }

    /// Map immutable block and `chunks_head` files and reconstruct the head with
    /// explicit replay options.
    ///
    /// # Safety
    ///
    /// The same mapped-file immutability requirements as [`Self::open_mmap`]
    /// apply to every discovered block and `chunks_head` file for the database's
    /// entire lifetime.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_mmap_with_options(
        path: impl AsRef<Path>,
        options: ReplayOptions,
    ) -> Result<Self> {
        let path = path.as_ref().canonicalize()?;
        let lock = DirectoryLock::acquire(&path)?;
        // SAFETY: The caller guarantees mapped block-file immutability.
        let store = unsafe { Store::open_mmap(&path)? };
        // SAFETY: The caller guarantees mapped `chunks_head` file immutability.
        let head = unsafe { HeadSnapshot::open_mmap(&path, &store, &options)? };
        Ok(Self {
            store: Arc::new(store),
            head: Arc::new(head),
            float_encoding: options.float_chunk_encoding,
            head_sharding: options.enable_head_sharding,
            _graveyard: None,
            _lock: Some(Arc::new(lock)),
        })
    }

    /// Inspect the immutable block store underlying this database view.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Inspect statistics from opening and replaying the head.
    pub fn replay_stats(&self) -> &ReplayStats {
        self.head.stats()
    }

    /// Inspect physical head chunks, labels and tombstones without query filtering.
    pub fn head_reader(&self) -> crate::HeadReader<'_> {
        crate::HeadReader { head: &self.head }
    }

    /// Query retained WAL exemplars over a half-open millisecond time range.
    /// Storage is disabled unless [`ReplayOptions::max_exemplars`] is nonzero.
    pub fn exemplar_querier(&self, range: Range<i64>) -> Result<crate::ExemplarQuerier<'_>> {
        crate::ExemplarQuerier::new(&self.head.exemplars, range)
    }

    /// Obtain an incremental source for advisory query-cost sampling.
    ///
    /// The provider borrows this immutable snapshot. Individual windows can
    /// return [`ErrorKind::CostSamplingUnsupported`]; see [`CostSamplingQueryable`].
    pub fn cost_sampling_queryable(&self) -> CostSamplingQueryable<'_> {
        CostSamplingQueryable { tsdb: self }
    }

    /// Query blocks and replayed head samples over a half-open millisecond range.
    ///
    /// Like Go's `DB.Querier(start, end - 1)`, empty and reversed ranges are
    /// accepted: sources and chunks straddling the bounds still participate.
    ///
    /// Each call starts independent accounting and cancellation state. Cloning
    /// the returned querier shares that state, without sharing iterator positions.
    pub fn querier(&self, range: Range<i64>) -> Result<TsdbQuerier<'_>> {
        TsdbQuerier::new(&self.store, &self.head, self.float_encoding, range)
            .map(|querier| querier.with_head_sharding(self.head_sharding))
    }
}

/// Restricts sampling to an empty query or one native block/in-order head reader.
///
/// Multiple participating readers and any overlapping out-of-order head data
/// return [`ErrorKind::CostSamplingUnsupported`] before selection or chunk encoding.
/// Participation depends on the original query window, even when matchers find
/// no series or selection hints narrow the range. Out-of-order data outside the
/// original window does not disqualify an otherwise native reader.
///
/// Returned queriers offer both samples and encoded chunks. They borrow the same
/// immutable database as this provider and can outlive the provider itself.
/// Opening, decoding and query-control failures retain their original errors;
/// only the unsupported-layout error permits advisory sampling fallback.
#[derive(Clone, Copy, Debug)]
pub struct CostSamplingQueryable<'a> {
    tsdb: &'a Tsdb,
}

impl<'a> CostSamplingQueryable<'a> {
    /// Query a half-open millisecond window using incremental native readers.
    /// Each call starts independent accounting and cancellation state.
    pub fn querier(&self, range: Range<i64>) -> Result<TsdbQuerier<'a>> {
        let query = self.tsdb.querier(range)?;
        let blocks = StoreQuerier::with_context(
            &self.tsdb.store,
            query.range.clone(),
            query.context.clone(),
        );
        if query.includes_out_of_order_head()
            || blocks.participating_blocks().take(2).count()
                + usize::from(query.includes_head_reader())
                > 1
        {
            return Err(ErrorKind::CostSamplingUnsupported.into());
        }
        Ok(query)
    }
}

/// Selects series across persisted blocks and the replayed head.
#[derive(Clone, Debug)]
pub struct TsdbQuerier<'a> {
    store: &'a Store,
    head: &'a HeadSnapshot,
    float_encoding: crate::FloatChunkEncoding,
    head_sharding: bool,
    range: Range<i64>,
    context: QueryContext,
}

impl<'a> TsdbQuerier<'a> {
    pub(crate) fn new(
        store: &'a Store,
        head: &'a HeadSnapshot,
        float_encoding: crate::FloatChunkEncoding,
        range: Range<i64>,
    ) -> Result<Self> {
        Ok(Self {
            store,
            head,
            float_encoding,
            head_sharding: false,
            range,
            context: QueryContext::new(QueryOptions::default()),
        })
    }

    pub(crate) fn with_head_sharding(mut self, enabled: bool) -> Self {
        self.head_sharding = enabled;
        self
    }

    fn includes_out_of_order_head(&self) -> bool {
        self.head
            .out_of_order_time_range
            .as_ref()
            .is_some_and(|bounds| {
                self.range.start <= *bounds.end() && self.range.end > *bounds.start()
            })
    }

    fn includes_head_reader(&self) -> bool {
        self.head
            .time_range
            .as_ref()
            .is_some_and(|bounds| self.range.end > *bounds.start())
            || self.includes_out_of_order_head()
    }

    /// Replace options and start a fresh budget shared by subsequent results.
    ///
    /// Existing handles retain their prior budget and cancellation token.
    /// Passing cloned cancellation tokens deliberately connects cancellation
    /// across otherwise independent queriers.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.context = QueryContext::new(options);
        self
    }

    /// Select surviving series in lexicographic label order.
    ///
    /// Identical labels are grouped across blocks and head series. Selection
    /// checks chunk metadata and retained tail samples; sample merging is lazy.
    /// Duplicate timestamps follow the shared Go-style sample chain.
    pub fn select(&self, matchers: &[Matcher]) -> Result<TsdbSelect<'a>> {
        self.select_with_hints(matchers, crate::SelectHints::default())
    }

    /// Apply stable-hash sharding and optional merged-output truncation.
    /// The limit applies when multiple block/head queriers participate, even
    /// when a participating source has no matching series.
    pub fn select_with_hints(
        &self,
        matchers: &[Matcher],
        hints: crate::SelectHints,
    ) -> Result<TsdbSelect<'a>> {
        self.context.check()?;
        let range = hints.query_range(&self.range);
        let blocks =
            StoreQuerier::with_context(self.store, self.range.clone(), self.context.clone());
        let head = self.head;
        let head_querier = self.includes_head_reader();
        if head_querier && hints.shard.is_some() && !self.head_sharding {
            return Err(ErrorKind::UnsupportedFeature("head sharding is disabled").into());
        }
        let limit =
            if hints.limit > 0 && blocks.block_querier_count() + usize::from(head_querier) > 1 {
                hints.limit
            } else {
                0
            };
        let mut selected = MergeSelection::new(&self.context, limit)?;
        if head_querier {
            let (references, memory) =
                select_head_series(self.head, matchers, hints.shard, &self.context)?;
            selected.push(TsdbCursor::Head(HeadCursor {
                references: references.into_iter(),
                memory: Some(memory),
                window: HeadWindow {
                    range: self.range.clone(),
                    in_order_start: self
                        .range
                        .start
                        .max(head.time_range.as_ref().map_or(i64::MAX, |r| *r.start())),
                    include_ooo: self.includes_out_of_order_head(),
                    selection: range.clone(),
                },
                context: self.context.clone(),
            }))?;
        }
        for block in blocks.participating_blocks() {
            let query = Querier::with_context(block, self.range.clone(), self.context.clone());
            selected.push(TsdbCursor::Block(BlockCursor {
                block,
                selected: query.select_internal(matchers, false, hints.clone())?,
                context: self.context.clone(),
            }))?;
        }
        Ok(TsdbSelect {
            float_encoding: self.float_encoding,
            disable_trimming: hints.disable_trimming,
            series_only: hints.series_only,
            selected,
            range,
            context: self.context.clone(),
        })
    }

    /// Parse a metric selector and select matching series without evaluating PromQL.
    pub fn select_selector(&self, expression: &str) -> Result<TsdbSelect<'a>> {
        self.context.check()?;
        self.select(Selector::parse(expression)?.matchers())
    }

    /// Return sorted, unique indexed labels from blocks and head overlapping the query range.
    /// Tombstones and per-series sample presence do not filter discovery.
    pub fn label_names(&self, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.label_names_with_hints(matchers, crate::LabelHints::default())
    }

    /// Return label names with an optional lexicographically smallest-result limit.
    pub fn label_names_with_hints(
        &self,
        matchers: &[Matcher],
        hints: crate::LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.discover_labels(None, matchers, hints)
    }

    /// Return sorted, unique indexed values of a label without reading samples.
    /// Missing labels contribute no value; explicit empty values are retained.
    pub fn label_values(&self, name: &str, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.label_values_with_hints(name, matchers, crate::LabelHints::default())
    }

    /// Return sorted label values with an optional smallest-value or arbitrary-subset limit.
    pub fn label_values_with_hints(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: crate::LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.discover_labels(Some(name), matchers, hints)
    }

    /// Search indexed label names with filtering, relevance scores and ordering.
    /// No sample chunks are read; dropping the result iterator releases its workspace.
    pub fn search_label_names(
        &self,
        matchers: &[Matcher],
        hints: crate::SearchHints<'_>,
    ) -> Result<crate::SearchResults<'a>> {
        self.search_labels(None, matchers, hints)
    }

    /// Search indexed values of a label, including explicit empty values.
    /// Limits apply after filtering, ranking and cross-source deduplication.
    pub fn search_label_values(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: crate::SearchHints<'_>,
    ) -> Result<crate::SearchResults<'a>> {
        self.search_labels(Some(name), matchers, hints)
    }

    fn search_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: crate::SearchHints<'_>,
    ) -> Result<crate::SearchResults<'a>> {
        let mut output = crate::search::SearchCollector::new(&self.context, hints)?;
        self.collect_labels(name, matchers, &mut output)?;
        output.finish()
    }

    fn discover_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: crate::LabelHints,
    ) -> Result<Vec<&'a str>> {
        let mut output = crate::discovery::LabelSet::new(
            &self.context,
            crate::LabelHints {
                limit_smallest: true,
                ..hints
            },
        )?;
        let blocks =
            StoreQuerier::with_context(self.store, self.range.clone(), self.context.clone());
        blocks.collect_discovery(name, matchers, hints, &mut output)?;
        output.collect_source(hints.for_label(name), |source| {
            self.collect_head_labels(name, matchers, source)
        })?;
        Ok(output.finish())
    }

    fn collect_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        output: &mut impl crate::discovery::LabelCollector<'a>,
    ) -> Result<()> {
        let blocks =
            StoreQuerier::with_context(self.store, self.range.clone(), self.context.clone());
        blocks.collect_labels(name, matchers, output)?;
        // Go searches the head first; the order only matters for joined errors,
        // and head collection has no deferrable read failures.
        output.source(|output| self.collect_head_labels(name, matchers, output))
    }

    fn collect_head_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        output: &mut impl crate::discovery::LabelCollector<'a>,
    ) -> Result<()> {
        let head = self.head;
        let overlaps = |bounds: &Option<RangeInclusive<i64>>| {
            bounds.as_ref().is_some_and(|bounds| {
                !bounds.is_empty()
                    && *bounds.start() < self.range.end
                    && *bounds.end() >= self.range.start
            })
        };
        if !overlaps(&head.time_range) {
            return Ok(());
        }
        let index = crate::HeadIndexReader::new(head);
        let Some(name) = name else {
            if matchers.is_empty() {
                // Without matchers, read distinct names from the head index, as
                // Go reads MemPostings, instead of every series label.
                return if output.descending() {
                    collect_head_values(index.distinct_names_rev(), |_| true, &self.context, output)
                } else {
                    collect_head_values(index.distinct_names(), |_| true, &self.context, output)
                };
            }
            // Like Go's LabelNamesFor, from the series PostingsForMatchers selects.
            let mut position = 0;
            for reference in index.postings_for_matchers(matchers)? {
                let series = index
                    .series_after(&mut position, reference?)
                    .ok_or_else(crate::error::orphan_head_posting)?;
                self.context.check()?;
                for (label_name, _) in series.labels.iter() {
                    output.insert(label_name)?;
                }
                if output.is_full() {
                    break;
                }
            }
            return Ok(());
        };
        // Go's labelValuesWithMatchers filters the label's own values before
        // reading postings, so lists that PostingsForMatchers rejects still
        // succeed when no value remains or no other label is matched.
        // Explicit empty values count, and every series holds the empty value
        // of the empty name, as in Go's head postings key ("", "").
        let accepts = |value: &str| {
            matchers
                .iter()
                .filter(|m| m.name() == name)
                .all(|m| m.matches(value))
        };
        let values = || {
            index
                .distinct_values(name)
                .chain((name.is_empty() && !index.is_empty()).then_some(""))
        };
        if !matchers.iter().any(|m| m.name() != name) {
            return if output.descending() {
                collect_head_values(values().rev(), accepts, &self.context, output)
            } else {
                collect_head_values(values(), accepts, &self.context, output)
            };
        }
        // Other labels are matched. Like Go, read postings only when a value
        // passes the same-name matchers. Check the context before every
        // candidate, rejected or not: a lookup that rejects every value would
        // otherwise scan them all past cancellation or the deadline.
        let probe_enabled = !name.is_empty()
            && !output.stops_early()
            && (index.distinct_values(name).len() <= crate::head_index::HEAD_PROBE_LIMIT
                || (!self.context.memory_limited()
                    && output
                        .ordered_limit()
                        .is_some_and(|limit| limit <= crate::head_index::HEAD_PROBE_LIMIT)));
        let mut probe = [""; crate::head_index::HEAD_PROBE_LIMIT];
        let mut probe_len = 0usize;
        let mut last_scanned: Option<&'a str> = None;
        let mut next_raw: Option<&'a str> = None;
        if probe_enabled {
            let mut scanned_after_first = 0usize;
            let mut scan = |iter: &mut dyn Iterator<Item = &'a str>| -> Result<()> {
                for value in iter {
                    if probe_len == crate::head_index::HEAD_PROBE_LIMIT
                        || (probe_len > 0
                            && scanned_after_first == crate::head_index::HEAD_PROBE_LIMIT)
                    {
                        next_raw = Some(value);
                        break;
                    }
                    self.context.check()?;
                    if probe_len > 0 {
                        scanned_after_first += 1;
                    }
                    last_scanned = Some(value);
                    if accepts(value) {
                        probe[probe_len] = value;
                        probe_len += 1;
                    }
                }
                Ok(())
            };
            if output.descending() {
                scan(&mut index.distinct_values(name).rev())?;
            } else {
                scan(&mut index.distinct_values(name))?;
            }
            if probe_len == 0 {
                return Ok(());
            }
        } else {
            let mut accepted = false;
            for value in values() {
                self.context.check()?;
                if accepts(value) {
                    accepted = true;
                    break;
                }
            }
            if !accepted {
                return Ok(());
            }
        }
        let mut selected = index.postings_for_matchers(matchers)?;
        if name.is_empty() {
            // The same-name matchers accept "", which every selected series holds.
            if selected.next().transpose()?.is_some() {
                output.insert("")?;
            }
            return Ok(());
        }
        let value_of = |series: &'a HeadSeries| {
            series
                .labels
                .binary_search_by(|(n, _)| n.as_str().cmp(name))
                .ok()
                .map(|i| series.labels[i].1.as_str())
        };
        let mut position = 0;
        if output.stops_early() {
            // Values follow their first selected series, like Go's
            // FindIntersectingPostings, so the walk stops once the output is full.
            for reference in selected {
                let series = index
                    .series_after(&mut position, reference?)
                    .ok_or_else(crate::error::orphan_head_posting)?;
                self.context.check()?;
                if let Some(value) = value_of(series).filter(|&value| accepts(value)) {
                    output.insert(value)?;
                    if output.is_full() {
                        break;
                    }
                }
            }
            return Ok(());
        }
        let mut probed_bound: Option<&'a str> = None;
        if probe_len > 0 {
            let mut slices = [&[][..]; crate::head_index::HEAD_PROBE_LIMIT];
            for (slot, &value) in slices.iter_mut().zip(&probe[..probe_len]) {
                *slot = index.value_refs(name, value);
            }
            let mut found = [false; crate::head_index::HEAD_PROBE_LIMIT];
            // Unfiltered ordered collectors can stop once `limit` earliest
            // candidates match; filtered collectors decide the whole batch and
            // stop through `can_improve` after inserting matched values.
            let probe_stop = output.unfiltered_ordered_limit().unwrap_or(usize::MAX);
            crate::head_index::probe_values(
                &mut selected,
                &mut slices[..probe_len],
                &mut found[..probe_len],
                probe_stop,
                Some(&self.context),
            )?;
            let exhausted_probe = next_raw.is_none();
            if exhausted_probe || found[..probe_len].iter().any(|&hit| hit) {
                for (&value, &hit) in probe[..probe_len].iter().zip(&found[..probe_len]) {
                    if !hit {
                        continue;
                    }
                    self.context.check()?;
                    if !output.can_improve(value) {
                        return Ok(());
                    }
                    output.insert(value)?;
                }
            }
            if exhausted_probe || next_raw.is_some_and(|next| !output.can_improve(next)) {
                return Ok(());
            }
            // The probe consumed `selected` without finishing the query: skip
            // the already-checked prefix and rebuild `selected` for the rest.
            probed_bound = last_scanned;
            selected = index.postings_for_matchers(matchers)?;
        }
        let descending = output.descending();
        let past_probed = |value: &str| match probed_bound {
            None => true,
            Some(bound) if descending => value < bound,
            Some(bound) => value > bound,
        };
        // Stream the matched series directly into `output` without buffering
        // every matched reference or prefetching ahead of fallible `output.insert`
        // checks under memory or heap limits.
        for reference in selected {
            let series = index
                .series_after(&mut position, reference?)
                .ok_or_else(crate::error::orphan_head_posting)?;
            self.context.check()?;
            if let Some(value) =
                value_of(series).filter(|&value| past_probed(value) && accepts(value))
            {
                output.insert(value)?;
            }
        }
        Ok(())
    }
}

// Insert the accepted values, checking the context before each candidate and
// stopping at the first that cannot improve the output: the values come in
// the output's order.
fn collect_head_values<'a>(
    values: impl Iterator<Item = &'a str>,
    accepts: impl Fn(&str) -> bool,
    context: &QueryContext,
    output: &mut impl crate::discovery::LabelCollector<'a>,
) -> Result<()> {
    for value in values {
        context.check()?;
        if !output.can_improve(value) {
            break;
        }
        if accepts(value) {
            output.insert(value)?;
            if output.is_full() {
                break;
            }
        }
    }
    Ok(())
}

enum Source<'a> {
    Block(BlockSeriesSource<'a>),
    SelectedHead(Arc<HeadSelection<'a>>),
}

struct HeadCursor<'a> {
    references: std::vec::IntoIter<&'a HeadSeries>,
    memory: Option<MemoryReservation>,
    window: HeadWindow,
    context: QueryContext,
}

enum TsdbCursor<'a> {
    Block(BlockCursor<'a>),
    Head(HeadCursor<'a>),
}
impl<'a> Cursor<'a> for TsdbCursor<'a> {
    type Source = Source<'a>;
    fn advance(&mut self) -> Result<Option<Candidate<'a, Source<'a>>>> {
        match self {
            Self::Block(cursor) => Ok(cursor.advance()?.map(|c| Candidate {
                labels: c.labels,
                source: Source::Block(c.source),
                memory: c.memory,
            })),
            Self::Head(cursor) => {
                for series in cursor.references.by_ref() {
                    cursor.context.check()?;
                    let selected = HeadSelection::new(series, &cursor.window, &cursor.context)?;
                    if selected.chunks.is_empty() {
                        continue;
                    }
                    let source = Source::SelectedHead(selected.into_shared(&cursor.context)?);
                    // Reserve the known label count once, as block cursors do.
                    let count = series.labels.len();
                    let memory = cursor.context.reserve(
                        count
                            .checked_mul(size_of::<Label<'_>>())
                            .ok_or_else(crate::error::allocation_failed)?,
                    )?;
                    let mut labels = Vec::new();
                    labels
                        .try_reserve_exact(count)
                        .map_err(|_| crate::ErrorKind::AllocationFailed)?;
                    labels.extend(
                        series
                            .labels
                            .iter()
                            .map(|(name, value)| Label { name, value }),
                    );
                    return Ok(Some(Candidate {
                        labels,
                        source,
                        memory,
                    }));
                }
                cursor.references = Vec::new().into_iter();
                cursor.memory = None;
                Ok(None)
            }
        }
    }
}

/// Fallible series selection; an error permanently ends iteration.
pub struct TsdbSelect<'a> {
    float_encoding: crate::FloatChunkEncoding,
    disable_trimming: bool,
    series_only: bool,
    selected: MergeSelection<'a, TsdbCursor<'a>>,
    range: Range<i64>,
    context: QueryContext,
}
impl<'a> Iterator for TsdbSelect<'a> {
    type Item = Result<TsdbSeries<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.selected.next().map(|group| {
            let group = group?;
            if let Err(error) = self.context.series() {
                self.selected.finish();
                return Err(error);
            }
            Ok(TsdbSeries {
                float_encoding: self.float_encoding,
                disable_trimming: self.disable_trimming,
                series_only: self.series_only,
                labels: group.labels,
                sources: group.sources,
                range: self.range.clone(),
                context: self.context.clone(),
                memory: group.memory,
            })
        })
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.selected.size_hint()
    }
}
impl FusedIterator for TsdbSelect<'_> {}

/// A selected series borrowing its database, with independent sample cursors.
pub struct TsdbSeries<'a> {
    float_encoding: crate::FloatChunkEncoding,
    disable_trimming: bool,
    series_only: bool,
    labels: Vec<Label<'a>>,
    sources: crate::selection::Sources<Source<'a>>,
    range: Range<i64>,
    context: QueryContext,
    memory: Arc<MemoryReservation>,
}

impl<'a> TsdbSeries<'a> {
    /// Labels shared by all contributing sources.
    pub fn labels(&self) -> &[Label<'a>] {
        &self.labels
    }

    /// Number of contributing blocks and replayed head series, including empty iterators.
    pub fn source_count(&self) -> usize {
        self.sources.len()
    }

    /// Merge physical head/block chunks with shared query controls.
    ///
    /// Only connected overlaps are compacted. Re-encoded floats use the opening
    /// [`ReplayOptions::float_chunk_encoding`] setting; known ST requires XOR2.
    /// Series-only hints do not suppress chunks. The returned iterator can
    /// outlive this handle while borrowing the immutable database.
    pub fn chunks(&self) -> Result<crate::MergedChunks<'a>> {
        let mut chunks = crate::MergedChunks::new(
            self.context.clone(),
            self.memory.clone(),
            self.float_encoding,
        )?;
        for source in &self.sources {
            let source = match source {
                Source::Block(source) => crate::chunk_merge::Source::Block(Box::new(
                    source
                        .block
                        .chunks_for_selected(
                            source.reference,
                            ChunkIter::shared(Arc::clone(&source.chunks), None),
                            self.range.clone(),
                            self.disable_trimming,
                            Some(self.context.clone()),
                        )?
                        .uncounted(),
                )),
                Source::SelectedHead(selected) => {
                    crate::chunk_merge::Source::Head(Box::new(crate::HeadQueryChunks::new(
                        selected.clone(),
                        self.range.clone(),
                        self.disable_trimming,
                        self.context.clone(),
                        false,
                    )?))
                }
            };
            chunks.push(source)?;
        }
        Ok(chunks)
    }

    /// Merge samples lazily using Prometheus's timestamp-only chain ordering.
    /// Series-only selections return empty iterators without reading payloads.
    ///
    /// Overlapping physical head chunks follow Go's composite iterator ordering.
    /// Duplicate choices depend on series selection and both merge heaps.
    /// The complete value and start timestamp travel together.
    pub fn samples(&self) -> Result<TsdbSamples<'a>> {
        self.samples_internal(false)
    }

    /// Merge samples with integer histograms converted to floating counts.
    /// Scalars retain their types; trimming and shared query controls still apply.
    pub fn float_histogram_samples(&self) -> Result<TsdbSamples<'a>> {
        self.samples_internal(true)
    }

    fn samples_internal(&self, float_histograms: bool) -> Result<TsdbSamples<'a>> {
        self.context.check()?;
        // A lone head source skips the chain, with the same charges in order.
        if !self.series_only
            && let [Source::SelectedHead(selected)] = &self.sources[..]
        {
            let memory = crate::sample_merge::SingleHead::reserve(&self.context)?;
            let samples = match crate::head_query::LoneChunk::new(
                selected,
                self.range.clone(),
                &self.context,
                self.disable_trimming,
                float_histograms,
            ) {
                Some(chunk) => crate::sample_merge::SingleHeadSource::Chunk(chunk?),
                None => crate::sample_merge::SingleHeadSource::Samples(Box::new(
                    HeadSamples::from_selection(
                        selected,
                        self.range.clone(),
                        self.context.clone(),
                        self.disable_trimming,
                        float_histograms,
                    )?,
                )),
            };
            return Ok(TsdbSamples {
                inner: SamplesInner::Head(crate::sample_merge::SingleHead::new(
                    self.context.clone(),
                    memory,
                    self.memory.clone(),
                    samples,
                )?),
                current: None,
                single: None,
            });
        }
        let mut chain = crate::sample_merge::ChainSamples::new(
            self.context.clone(),
            self.memory.clone(),
            true,
        )?;
        // A lone block source is read without the chain, so it counts its own
        // samples with the same check-then-charge order as the chain.
        let lone_block = self.sources.len() == 1 && matches!(self.sources[0], Source::Block(_));
        if !self.series_only {
            chain.reserve_sources(self.sources.len())?;
            for source in &self.sources {
                let source = match source {
                    Source::Block(source) => crate::sample_merge::Source::Block(Box::new(
                        source
                            .block
                            .samples_for_chunks(
                                source.reference,
                                ChunkIter::shared(Arc::clone(&source.chunks), None),
                                self.range.clone(),
                                Some(self.context.clone()),
                                lone_block,
                                self.disable_trimming,
                            )?
                            .project_float_histograms(float_histograms),
                    )),
                    Source::SelectedHead(selected) => {
                        crate::sample_merge::Source::Head(Box::new(HeadSamples::from_selection(
                            selected,
                            self.range.clone(),
                            self.context.clone(),
                            self.disable_trimming,
                            float_histograms,
                        )?))
                    }
                };
                chain.push(source)?;
            }
        }
        let inner = match chain.into_single_block() {
            Ok(single) => SamplesInner::Single(single),
            Err(chain) => {
                debug_assert!(!lone_block || self.series_only, "lone block left in chain");
                SamplesInner::Chain(chain)
            }
        };
        Ok(TsdbSamples {
            inner,
            current: None,
            single: None,
        })
    }
}

/// Chronological samples merged across blocks and physical head composites.
/// Each source contributes one lookahead; outputs count after deduplication.
/// Errors and exhaustion fuse the iterator. Histograms own their buckets.
pub struct TsdbSamples<'a> {
    inner: SamplesInner<'a>,
    // Sample the cursor API is positioned on; its source holds the value.
    current: Option<crate::sample::Position>,
    // Type of the lone block's current sample, which its decoder holds.
    single: Option<ValueType>,
}

// A lone head source is the common case: boxing it would cost an allocation
// per series read.
#[allow(clippy::large_enum_variant)]
enum SamplesInner<'a> {
    Chain(Box<crate::sample_merge::ChainSamples<'a>>),
    // Go reads a series found in one block without the chain iterator.
    Single(crate::sample_merge::SingleBlock<'a>),
    // A lone head source skips the chain layer too.
    Head(crate::sample_merge::SingleHead<'a>),
    Done,
}

impl TsdbSamples<'_> {
    /// Advance to the next sample without building histogram values, like Go's
    /// `Iterator.Next`, and return its type.
    ///
    /// Read the sample with [`Self::timestamp`], [`Self::float`],
    /// [`Self::read_histogram`] or [`Self::read_float_histogram`]; the latter
    /// two reuse the caller's buffers. Counting, limits and errors match
    /// iteration, which this shares a position with.
    pub fn advance(&mut self) -> Option<Result<ValueType>> {
        self.current = None;
        self.single = None;
        match &mut self.inner {
            SamplesInner::Chain(chain) => chain.advance_position(&mut self.current),
            // The head keeps the position; copying it out of a wide Result
            // per sample stalled store forwarding.
            SamplesInner::Head(head) => match head.advance_kind() {
                Ok(Some(kind)) => {
                    self.current = head.position();
                    Some(Ok(kind))
                }
                other => {
                    self.inner = SamplesInner::Done;
                    other.transpose()
                }
            },
            // The decoder keeps the sample; nothing is copied out per step.
            // The register-sized result avoids copying a wide Result per sample.
            SamplesInner::Single(single) => match single.samples.advance_kind() {
                Some(kind) => {
                    self.single = Some(kind);
                    Some(Ok(kind))
                }
                None => {
                    let error = single.samples.take_error();
                    self.inner = SamplesInner::Done;
                    error.map(Err)
                }
            },
            SamplesInner::Done => None,
        }
    }

    // The positioned single block, if the cursor reads from one.
    fn single_block(&self) -> Option<&crate::Samples<'_>> {
        match (&self.inner, self.single) {
            (SamplesInner::Single(single), Some(_)) => Some(&single.samples),
            _ => None,
        }
    }

    fn kind(&self) -> Option<ValueType> {
        self.single.or(self.current.map(|position| position.kind))
    }

    /// Timestamp of the sample the last successful [`Self::advance`] returned.
    pub fn timestamp(&self) -> Option<i64> {
        match self.single_block() {
            Some(block) => Some(block.current_timestamp()),
            None => self.current.map(|position| position.timestamp),
        }
    }

    /// Start timestamp of the current sample, when it has one.
    pub fn start_timestamp(&self) -> Option<i64> {
        match self.single_block() {
            Some(block) => block.current_start(),
            None => self.current?.start_timestamp,
        }
    }

    /// Value of the current sample when it is a float.
    pub fn float(&self) -> Option<f64> {
        if self.kind() != Some(ValueType::Float) {
            return None;
        }
        match self.single_block() {
            Some(block) => Some(block.current_float()),
            None => self.current.map(|position| position.float),
        }
    }

    /// Write the current integer histogram into `into`, reusing its buffers.
    /// A decoding failure ends iteration, as it does during `next`.
    pub fn read_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        if self.kind() != Some(ValueType::Histogram) {
            return Err(
                ErrorKind::InvalidData("current sample is not an integer histogram").into(),
            );
        }
        let result = match &mut self.inner {
            SamplesInner::Chain(chain) => chain.write_histogram(into),
            SamplesInner::Single(single) => single.samples.write_histogram(into),
            SamplesInner::Head(head) => head.write_histogram(into),
            SamplesInner::Done => unreachable!("positioned cursor"),
        };
        self.fuse_read(result)
    }

    /// Write the current float histogram into `into`, reusing its buffers.
    /// A decoding failure ends iteration, as it does during `next`.
    pub fn read_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        if self.kind() != Some(ValueType::FloatHistogram) {
            return Err(ErrorKind::InvalidData("current sample is not a float histogram").into());
        }
        let result = match &mut self.inner {
            SamplesInner::Chain(chain) => chain.write_float_histogram(into),
            SamplesInner::Single(single) => single.samples.write_float_histogram(into),
            SamplesInner::Head(head) => head.write_float_histogram(into),
            SamplesInner::Done => unreachable!("positioned cursor"),
        };
        self.fuse_read(result)
    }

    fn fuse_read(&mut self, result: Result<()>) -> Result<()> {
        if result.is_err() {
            self.inner = SamplesInner::Done;
            self.current = None;
            self.single = None;
        }
        result
    }

    /// Consume the first remaining sample at or after the target timestamp.
    /// Earlier targets do not rewind. A later `next` continues after the result.
    pub fn seek(&mut self, timestamp: i64) -> Option<Result<Sample<SampleValue>>> {
        self.current = None;
        self.single = None;
        match &mut self.inner {
            SamplesInner::Chain(chain) => chain.advance(Some(timestamp)),
            SamplesInner::Single(single) => {
                let result = single.samples.seek(timestamp);
                self.fuse(result)
            }
            SamplesInner::Head(head) => {
                let result = head.next(Some(timestamp)).transpose();
                self.fuse(result)
            }
            SamplesInner::Done => None,
        }
    }

    // Release a lone block and its reservations on its end, as the chain does.
    #[inline]
    fn fuse(
        &mut self,
        result: Option<Result<Sample<SampleValue>>>,
    ) -> Option<Result<Sample<SampleValue>>> {
        if !matches!(result, Some(Ok(_))) {
            self.inner = SamplesInner::Done;
        }
        result
    }
}

impl Iterator for TsdbSamples<'_> {
    type Item = Result<Sample<SampleValue>>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.current = None;
        self.single = None;
        match &mut self.inner {
            SamplesInner::Chain(chain) => chain.advance(None),
            SamplesInner::Single(single) => {
                let result = single.samples.next();
                self.fuse(result)
            }
            SamplesInner::Head(head) => {
                let result = head.next(None).transpose();
                self.fuse(result)
            }
            SamplesInner::Done => None,
        }
    }
}
impl FusedIterator for TsdbSamples<'_> {}

impl<'a> TsdbQuerier<'a> {
    // Go's DB querier merges the participating head and block queriers.
    pub(crate) fn merge_querier_count(&self) -> usize {
        StoreQuerier::with_context(self.store, self.range.clone(), self.context.clone())
            .block_querier_count()
            + usize::from(self.includes_head_reader())
    }
}

impl<'a> TsdbSeries<'a> {
    pub(crate) fn into_merge_parts(
        self,
    ) -> Result<(Vec<Label<'a>>, crate::merge_querier::MergeSource<'a>)> {
        use crate::merge_querier::{LeafParams, MergeSource};
        let params = LeafParams {
            range: self.range.clone(),
            disable_trimming: self.disable_trimming,
            series_only: self.series_only,
            context: self.context.clone(),
        };
        let sources = MergeSource::collect(&self.sources, &self.context, |source| match source {
            Source::Block(source) => MergeSource::Block {
                block: source.block,
                reference: source.reference,
                chunks: Arc::clone(&source.chunks),
                memory: Arc::clone(&self.memory),
                params: params.clone(),
            },
            Source::SelectedHead(selection) => MergeSource::Head {
                selection: selection.clone(),
                params: params.clone(),
            },
        })?;
        let source = MergeSource::group(sources, &self.context, self.float_encoding, self.memory)?;
        Ok((self.labels, source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Block, CancellationToken, FloatHistogram, Histogram,
        head::{HeadChunk, HeadSample, HeadValue},
    };

    fn head_series(id: &str, samples: &[(i64, f64)]) -> HeadSeries {
        HeadSeries {
            reference: 0,
            in_order_chunks: if samples.is_empty() {
                Vec::new()
            } else {
                vec![crate::head::ReplayedChunk::new(0..samples.len(), 4, 0)]
            },
            labels: vec![
                ("__name__".into(), "query_metric".into()),
                ("id".into(), id.into()),
                ("opt".into(), String::new()),
            ]
            .into(),
            chunks: Vec::new(),
            out_of_order: Vec::new(),
            out_of_order_chunks: Vec::new(),
            out_of_order_active_start: 0,
            samples: samples
                .iter()
                .map(|&(timestamp, value)| HeadSample {
                    timestamp,
                    start_timestamp: Some(-5),
                    value: HeadValue::Float(value),
                })
                .collect(),
            tombstones: Default::default(),
            open_snapshot_chunk: false,
            restored_state: None,
        }
    }

    fn database(mut series: Vec<HeadSeries>, with_block: bool) -> Tsdb {
        for (i, series) in series.iter_mut().enumerate() {
            series.reference = i as u64;
            series.tombstones.normalize();
        }
        series.sort_by(|a, b| a.labels.cmp(&b.labels));
        assert!(
            series
                .windows(2)
                .all(|pair| pair[0].labels != pair[1].labels)
        );
        let blocks = if with_block {
            vec![
                Block::open(
                    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query"),
                )
                .unwrap(),
            ]
        } else {
            vec![]
        };
        let times = series.iter().flat_map(|series| {
            series.samples.iter().map(|sample| sample.timestamp).chain(
                series
                    .chunks
                    .iter()
                    .flat_map(|chunk| [chunk.min_time, chunk.max_time]),
            )
        });
        let time_range = times
            .clone()
            .min()
            .zip(times.max())
            .map(|(min, max)| min..=max);
        let ooo_times = series.iter().flat_map(|s| {
            s.out_of_order.iter().map(|p| p.timestamp).chain(
                s.chunks
                    .iter()
                    .filter(|c| c.out_of_order)
                    .flat_map(|c| [c.min_time, c.max_time]),
            )
        });
        let out_of_order_time_range = ooo_times
            .clone()
            .min()
            .zip(ooo_times.max())
            .map(|(min, max)| min..=max);
        let series = crate::head::SeriesSet::new(series.into_iter().map(Arc::new).collect());
        Tsdb {
            float_encoding: crate::FloatChunkEncoding::Xor2,
            store: Arc::new(Store::from_blocks(blocks).unwrap()),
            head: Arc::new(HeadSnapshot {
                index: crate::head_index::HeadIndex::build(
                    &series,
                    &mut crate::head::Workspace {
                        options: std::borrow::Cow::Borrowed(&ReplayOptions::default()),
                        used: 0,
                    },
                )
                .unwrap()
                .into(),
                series,
                exemplars: Default::default(),
                stats: ReplayStats::default(),
                lazy_stats: std::sync::OnceLock::new(),
                time_range,
                out_of_order_time_range,
                sharding: true,
                stale_series_drift: 0,
                orphan_tombstones: 0,
            }),
            head_sharding: true,
            _graveyard: None,
            _lock: None,
        }
    }

    // `database` without a block, its head series built lazily by a recording
    // source, as a writable database's view.
    fn lazy_database(series: Vec<HeadSeries>) -> (Tsdb, Arc<crate::head::RecordingSource>) {
        let mut db = database(series, false);
        let head = Arc::get_mut(&mut db.head).expect("unshared head");
        let (lazy, source) = std::mem::take(&mut head.series).into_recording();
        head.series = lazy;
        (db, source)
    }

    #[test]
    fn selective_lazy_select_builds_cold_matches_in_one_batch() {
        // Series 10 and 11 are adjacent in label order and the only matches.
        // They lack the label the others carry, so the postings lookup never
        // probes them: only the select builds them.
        let series = || -> Vec<HeadSeries> {
            (0..64)
                .map(|i| {
                    let mut series = head_series(&format!("{i:02}"), &[(0, 1.0)]);
                    if i != 10 && i != 11 {
                        let mut labels = series.labels.to_vec();
                        labels.push(("pair".into(), "yes".into()));
                        labels.sort();
                        series.labels = labels.into();
                    }
                    series
                })
                .collect()
        };
        let matchers = [Matcher::not_equal("pair", "yes")];
        // The postings lookup alone builds the series whose labels it probes.
        let (db, probes) = lazy_database(series());
        let matched = crate::HeadIndexReader::new(&db.head)
            .postings_for_matchers(&matchers)
            .unwrap()
            .count();
        assert_eq!(matched, 2);
        let mut expected = probes.built();
        assert!(
            !expected.contains(&10) && !expected.contains(&11),
            "{expected:?}"
        );
        expected.extend([10, 11]);
        expected.sort_unstable();
        assert!(expected.len() < 32, "{expected:?}");

        let (db, source) = lazy_database(series());
        let query = db.querier(0..1).unwrap();
        let selected = query
            .select(&matchers)
            .unwrap()
            .map(|series| series.map(|_| ()))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(source.built(), expected);
        // Both cold matches are built by one source call.
        let calls = source.calls.lock().unwrap();
        let matches: Vec<_> = calls
            .iter()
            .filter(|call| call.contains(&10) || call.contains(&11))
            .collect();
        assert_eq!(matches, [&vec![10, 11]]);
    }

    #[test]
    fn head_chunk_querier_selective_lazy_select_builds_cold_matches_in_one_batch() {
        let series = || -> Vec<HeadSeries> {
            (0..64)
                .map(|i| {
                    let mut series = head_series(&format!("{i:02}"), &[(0, 1.0)]);
                    if i != 10 && i != 11 {
                        let mut labels = series.labels.to_vec();
                        labels.push(("pair".into(), "yes".into()));
                        labels.sort();
                        series.labels = labels.into();
                    }
                    series
                })
                .collect()
        };
        let matchers = [Matcher::not_equal("pair", "yes")];
        let (db, probes) = lazy_database(series());
        let matched = crate::HeadIndexReader::new(&db.head)
            .postings_for_matchers(&matchers)
            .unwrap()
            .count();
        assert_eq!(matched, 2);
        let mut expected = probes.built();
        assert!(
            !expected.contains(&10) && !expected.contains(&11),
            "{expected:?}"
        );
        expected.extend([10, 11]);
        expected.sort_unstable();
        assert!(expected.len() < 32, "{expected:?}");

        let (db, source) = lazy_database(series());
        let query = db.head_reader().chunk_querier(0..1).unwrap();
        let selected = query
            .select(&matchers)
            .unwrap()
            .map(|series| {
                let series = series?;
                Ok(series
                    .labels()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect::<Vec<_>>())
            })
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(source.built(), expected);
        let calls = source.calls.lock().unwrap();
        let matches: Vec<_> = calls
            .iter()
            .filter(|call| call.contains(&10) || call.contains(&11))
            .collect();
        assert_eq!(matches, [&vec![10, 11]]);

        // A selective matcher matching nothing must not scan every head series.
        let missing = [Matcher::equal("pair", "missing")];
        let (db, probes) = lazy_database(series());
        assert_eq!(
            crate::HeadIndexReader::new(&db.head)
                .postings_for_matchers(&missing)
                .unwrap()
                .count(),
            0
        );
        let expected_missing = probes.built();
        assert!(expected_missing.len() < 32, "{expected_missing:?}");
        let (db, source) = lazy_database(series());
        assert_eq!(
            db.head_reader()
                .chunk_querier(0..1)
                .unwrap()
                .select(&missing)
                .unwrap()
                .count(),
            0
        );
        assert_eq!(source.built(), expected_missing);

        // Inverted series references must still be returned in label order.
        let mut first = head_series("a", &[(0, 1.0)]);
        first.reference = 20;
        let mut second = head_series("b", &[(0, 2.0)]);
        second.reference = 10;
        let db = database(vec![first, second], false);
        let names: Vec<String> = db
            .head_reader()
            .chunk_querier(0..1)
            .unwrap()
            .select(&[Matcher::regex("id", "a|b").unwrap()])
            .unwrap()
            .map(|series| {
                let series = series.unwrap();
                series
                    .labels()
                    .find(|l| l.name == "id")
                    .unwrap()
                    .value
                    .to_owned()
            })
            .collect();
        assert_eq!(names, ["a", "b"]);

        // Selection respects memory limits and releases memory after iteration.
        let zero_mem = db
            .head_reader()
            .chunk_querier(0..1)
            .unwrap()
            .with_options(QueryOptions {
                max_memory_bytes: Some(0),
                ..Default::default()
            });
        assert!(
            zero_mem
                .select(&[Matcher::equal("id", "missing")])
                .unwrap()
                .next()
                .is_none()
        );
        assert!(matches!(
            zero_mem
                .select(&[Matcher::equal("id", "a")])
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                limit: 0
            })
        ));

        // Matcher-free sharded selection under a zero-byte budget returns empty
        // when the shard excludes every series, without charging positions first.
        let sole = head_series("sole", &[(0, 1.0)]);
        let hash = crate::shard::hash_pairs(
            sole.labels
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str())),
        );
        let excluded_index = if hash % 2 == 0 { 1 } else { 0 };
        let sharded_db = database(vec![sole], true);
        let sharded_zero = sharded_db
            .head_reader()
            .chunk_querier(0..1)
            .unwrap()
            .with_options(QueryOptions {
                max_memory_bytes: Some(0),
                ..Default::default()
            });
        let hints = crate::SelectHints {
            shard: Some(crate::Shard::new(excluded_index, 2).unwrap()),
            ..Default::default()
        };
        assert!(
            sharded_zero
                .select_with_hints(&[], hints)
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[test]
    fn head_reader_and_index_multi_series_reads_prefetch_in_batches() {
        let count = 3 * crate::head::LAZY_BATCH + 5;
        let expected_batches = count.div_ceil(crate::head::LAZY_BATCH);
        let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
        let make_series = || -> Vec<HeadSeries> {
            (0..count)
                .map(|i| {
                    let value = if i % 5 == 0 { stale } else { i as f64 };
                    let mut series = head_series(&format!("{i:04}"), &[(0, value)]);
                    let mut labels = series.labels.to_vec();
                    labels.push(("job".into(), "app".into()));
                    labels.push(("group".into(), format!("g{}", i % 4)));
                    labels.sort();
                    series.labels = labels.into();
                    if i % 7 == 0 {
                        series.tombstones = crate::tombstones::IntervalSet::from_encoded(
                            std::iter::once(0..=0).collect(),
                        );
                    }
                    series
                })
                .collect()
        };

        // Step-by-step reads on HeadReader::series() stay incremental (never prefetching
        // unread series if the caller stops early).
        let (db, source) = lazy_database(make_series());
        let mut iter = db.head_reader().series();
        assert!(iter.next().is_some());
        assert!(iter.next().is_some());
        assert_eq!(source.built(), [0, 1]);
        let (db, source) = lazy_database(make_series());
        let mut iter = db.head_reader().series();
        assert!(iter.next_back().is_some());
        assert!(iter.next_back().is_some());
        assert_eq!(source.built(), [count - 2, count - 1]);

        // Consuming HeadReader::series() forward/reverse scans (`fold`/`rfold`,
        // such as `for_each`) prefetch in LAZY_BATCH chunks.
        let (db, source) = lazy_database(make_series());
        let mut refs = Vec::with_capacity(count);
        db.head_reader()
            .series()
            .for_each(|s| refs.push(s.reference().get()));
        assert_eq!(refs.len(), count);
        assert_eq!(source.built(), (0..count).collect::<Vec<_>>());
        assert_eq!(source.calls.lock().unwrap().len(), expected_batches);

        let (db, source) = lazy_database(make_series());
        let mut rev_refs = Vec::with_capacity(count);
        db.head_reader()
            .series()
            .rev()
            .for_each(|s| rev_refs.push(s.reference().get()));
        assert_eq!(rev_refs.into_iter().rev().collect::<Vec<_>>(), refs);
        assert_eq!(source.calls.lock().unwrap().len(), expected_batches);

        let (db, source) = lazy_database(make_series());
        let mut iter = db.head_reader().series();
        // Skipping via nth builds only the requested series, not skipped or future ones.
        assert!(iter.nth(crate::head::LAZY_BATCH + 10).is_some());
        assert_eq!(source.built(), [crate::head::LAZY_BATCH + 10]);
        assert_eq!(source.calls.lock().unwrap().len(), 1);

        // Early-stopping arbitrary-subset label discovery stays incremental even
        // when the first candidate misses (series 0 lacks "late", series 1 has it).
        let mut with_late = make_series();
        for (i, series) in with_late.iter_mut().enumerate().skip(1) {
            let mut labels = series.labels.to_vec();
            labels.push(("late".into(), format!("v{i}")));
            labels.sort();
            series.labels = labels.into();
        }
        let (db, source) = lazy_database(with_late);
        let limited = db
            .head_reader()
            .index()
            .label_values_with_matchers(
                "late",
                &[],
                crate::LabelHints {
                    limit: 1,
                    limit_smallest: false,
                },
            )
            .unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(source.built().len(), 2);

        // HeadReader::num_stale_series / num_native_histogram_series / tombstones_total
        // all batch through SeriesSet::iter_batched().
        let (db, source) = lazy_database(make_series());
        let expected_stale = (0..count).filter(|i| i % 5 == 0).count() as u64;
        assert_eq!(db.head_reader().num_stale_series(), expected_stale);
        assert_eq!(source.calls.lock().unwrap().len(), expected_batches);
        assert_eq!(db.head_reader().num_native_histogram_series(), 0);
        assert_eq!(
            db.head_reader().tombstones_total(),
            (0..count).filter(|i| i % 7 == 0).count() as u64
        );
        // Subsequent stats calls reuse already-built cells without extra locks.
        assert_eq!(source.calls.lock().unwrap().len(), expected_batches);

        // Tsdb::replay_stats() (SeriesSet::totals) prefetches in batches.
        let (db, source) = lazy_database(make_series());
        let _ = db.replay_stats();
        assert_eq!(source.calls.lock().unwrap().len(), expected_batches);

        // HeadReader::postings_cardinality_stats() matches eager stats and batches runs.
        let eager = database(make_series(), false);
        let expected_stats = eager.head_reader().postings_cardinality_stats("group", 10);
        let (db, source) = lazy_database(make_series());
        let lazy_stats = db.head_reader().postings_cardinality_stats("group", 10);
        assert_eq!(lazy_stats, expected_stats);
        let calls = source.calls.lock().unwrap();
        assert!(
            calls.len() <= expected_batches + 1,
            "expected batched run prefetch, got {} calls",
            calls.len()
        );
        drop(calls);

        // HeadIndexReader::sorted_postings() builds zero lazy series.
        let (db, source) = lazy_database(make_series());
        let all_refs: Vec<crate::HeadSeriesRef> = db.head_reader().index().all_postings().collect();
        let sorted = db.head_reader().index().sorted_postings(all_refs).unwrap();
        assert_eq!(sorted.len(), count);
        assert!(
            source.calls.lock().unwrap().is_empty(),
            "sorted_postings must not build lazy series"
        );

        // HeadIndexReader::label_names_for() and TsdbQuerier::label_values()
        // stay incremental so fallible result allocations and query limits
        // fail before later lazy series are materialized.
        let (db, _) = lazy_database(make_series());
        let all_refs: Vec<crate::HeadSeriesRef> = db.head_reader().index().all_postings().collect();
        let names = db.head_reader().index().label_names_for(all_refs).unwrap();
        assert_eq!(names, ["__name__", "group", "id", "job", "opt"]);

        let (db, _) = lazy_database(make_series());
        let querier = db.querier(0..1).unwrap();
        let values = querier
            .label_values("id", &[Matcher::equal("job", "app")])
            .unwrap();
        assert_eq!(values.len(), count);
    }

    #[test]
    fn selection_bounds_preserve_head_source_windows_and_open_chunk_metadata() {
        let mut head = head_series("head", &[(0, 1.0), (10, 2.0), (20, 3.0), (30, 4.0)]);
        head.in_order_chunks = vec![
            crate::head::ReplayedChunk::new(0..2, 4, 0),
            crate::head::ReplayedChunk::new(2..4, 4, 0),
        ];
        let db = database(vec![head], false);
        let query = db.querier(5..6).unwrap();
        let hints = |range| crate::SelectHints {
            range: Some(range),
            ..Default::default()
        };
        let handle = query
            .select_with_hints(&[], hints(10..11))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            float_points(handle.samples().unwrap()),
            [(10, 2.0, Some(-5))]
        );
        assert!(
            query
                .select_with_hints(&[], hints(20..21))
                .unwrap()
                .next()
                .is_none()
        );

        let query = db.querier(20..21).unwrap();
        let handle = query
            .select_with_hints(&[], hints(1000..1001))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert!(handle.samples().unwrap().next().is_none());
        let handle = query
            .select_with_hints(
                &[],
                crate::SelectHints {
                    disable_trimming: true,
                    ..hints(1000..1001)
                },
            )
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            float_points(handle.samples().unwrap()),
            [(20, 3.0, Some(-5)), (30, 4.0, Some(-5))]
        );
        assert!(
            query
                .select_with_hints(&[], hints(0..1))
                .unwrap()
                .next()
                .is_none()
        );
    }

    // Exercise sample merging directly; replay guarantees unique head labels.
    fn merged_heads(heads: &[HeadSeries], range: Range<i64>) -> TsdbSeries<'_> {
        let context = QueryContext::new(QueryOptions::default());
        let labels = heads[0]
            .labels
            .iter()
            .map(|(name, value)| Label { name, value })
            .collect();
        let sources = heads
            .iter()
            .map(|head| {
                Source::SelectedHead(Arc::new(
                    HeadSelection::new(
                        head,
                        &HeadWindow {
                            range: range.clone(),
                            selection: range.clone(),
                            in_order_start: range.start,
                            include_ooo: true,
                        },
                        &context,
                    )
                    .unwrap(),
                ))
            })
            .collect();
        TsdbSeries {
            float_encoding: crate::FloatChunkEncoding::Xor2,
            disable_trimming: false,
            series_only: false,
            labels,
            sources,
            range,
            memory: Arc::new(context.reserve(0).unwrap()),
            context,
        }
    }

    fn fixture_chunk() -> HeadChunk {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
        let block = Block::open(&path).unwrap();
        let selected = block
            .querier(0..21)
            .unwrap()
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let chunk = &selected.chunks[0];
        let data = std::fs::read(path.join("chunks/000001")).unwrap();
        let mut cursor = crate::decode::Cursor::new(&data[chunk.reference.get() as u32 as usize..]);
        let length = cursor.uvarint().unwrap() as usize;
        let encoding = cursor.byte().unwrap();
        HeadChunk {
            encoding,
            out_of_order: false,
            data: cursor.take(length).unwrap().into(),
            min_time: chunk.min_time,
            max_time: chunk.max_time,
            min_valid_time: i64::MIN,
        }
    }

    fn single_sample_chunk(timestamp: i64, value: f64) -> HeadChunk {
        let mut data = vec![0, 1];
        let mut encoded = ((timestamp as u64) << 1) ^ ((timestamp >> 63) as u64);
        while encoded >= 128 {
            data.push(encoded as u8 | 0x80);
            encoded >>= 7;
        }
        data.push(encoded as u8);
        data.extend_from_slice(&value.to_bits().to_be_bytes());
        HeadChunk {
            encoding: 1,
            out_of_order: false,
            data: data.into(),
            min_time: timestamp,
            max_time: timestamp,
            min_valid_time: i64::MIN,
        }
    }

    fn float_points(
        samples: impl Iterator<Item = Result<Sample<SampleValue>>>,
    ) -> Vec<(i64, f64, Option<i64>)> {
        samples
            .map(|sample| {
                let sample = sample.unwrap();
                (
                    sample.timestamp,
                    sample.value.as_float().unwrap(),
                    sample.start_timestamp,
                )
            })
            .collect()
    }

    #[test]
    fn untrimmed_head_chunks_keep_selection_tombstones_and_seek_bounds() -> Result<()> {
        let mut head = head_series("empty", &[]);
        let mut excluded = single_sample_chunk(40, 400.0);
        excluded.data = vec![0].into();
        head.chunks = vec![fixture_chunk(), excluded];
        head.tombstones.push(10..=10);
        let db = database(vec![head], false);
        let query = db.querier(10..11)?;
        let series = query
            .select_with_hints(
                &[],
                crate::SelectHints {
                    disable_trimming: true,
                    ..Default::default()
                },
            )?
            .next()
            .unwrap()?;
        assert_eq!(
            float_points(series.samples()?)
                .iter()
                .map(|p| p.0)
                .collect::<Vec<_>>(),
            [0, 20]
        );
        let mut samples = series.samples()?;
        assert_eq!(samples.seek(11).unwrap()?.timestamp, 20);
        assert!(samples.next().is_none());
        let mut samples = series.samples()?;
        assert!(samples.seek(21).is_none());
        assert!(samples.seek(i64::MIN).is_none());
        let limited = query.with_options(QueryOptions {
            max_chunk_bytes: Some(0),
            ..Default::default()
        });
        let series = limited
            .select_with_hints(
                &[],
                crate::SelectHints {
                    disable_trimming: true,
                    ..Default::default()
                },
            )?
            .next()
            .unwrap()?;
        assert!(matches!(
            (series.samples()?.next().unwrap())
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn untrimmed_head_sample_bounds_include_i64_max_and_retained_chunk_prefix() -> Result<()> {
        let context = QueryContext::new(QueryOptions::default());
        let mut chunk = single_sample_chunk(i64::MAX, 42.0);
        chunk.min_time = i64::MAX - 1;
        let mut head = head_series("head", &[]);
        head.chunks.push(chunk);
        let mut samples = HeadSamples::new(&head, i64::MAX - 1..i64::MAX, context.clone(), true)?;
        assert_eq!(
            samples.advance(Some(i64::MAX))?.unwrap().0.timestamp,
            i64::MAX
        );
        assert!(samples.advance(None)?.is_none());
        let mut chunk = fixture_chunk();
        chunk.min_valid_time = 15;
        let mut head = head_series("head", &[]);
        head.chunks.push(chunk);
        let mut samples = HeadSamples::new(&head, 16..17, context, true)?;
        assert_eq!(samples.advance(None)?.unwrap().0.timestamp, 0);
        assert_eq!(samples.advance(None)?.unwrap().0.timestamp, 10);
        assert_eq!(samples.advance(None)?.unwrap().0.timestamp, 20);
        assert!(samples.advance(None)?.is_none());
        Ok(())
    }

    #[test]
    fn head_overrides_block_duplicates_and_handles_outlive_queries() {
        let db = database(
            vec![head_series("empty", &[(10, 999.0), (30, 300.0)])],
            true,
        );
        let series = db
            .querier(0..31)
            .unwrap()
            .select_selector("query_metric{id=\"empty\"}")
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(series.source_count(), 2);
        assert_eq!(
            float_points(series.samples().unwrap()),
            [
                (0, 100.0, None),
                (10, 999.0, Some(-5)),
                (20, 120.0, None),
                (30, 300.0, Some(-5))
            ]
        );
        assert_eq!(float_points(series.samples().unwrap()).len(), 4);
    }

    #[test]
    fn head_tombstones_do_not_delete_samples_from_persisted_blocks() {
        let mut head = head_series("empty", &[(10, 999.0), (30, 300.0)]);
        head.tombstones.push(10..=10);
        let db = database(vec![head], true);
        let selected = db
            .querier(0..31)
            .unwrap()
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            float_points(selected.samples().unwrap()),
            [
                (0, 100.0, None),
                (10, 110.0, None),
                (20, 120.0, None),
                (30, 300.0, Some(-5))
            ]
        );
    }

    #[test]
    fn composite_head_chunks_keep_prefix_samples_and_tombstones() {
        let mut head = head_series("head", &[(20, 999.0), (30, 300.0)]);
        let mut chunk = fixture_chunk();
        chunk.out_of_order = true;
        head.chunks.push(chunk);
        head.tombstones.push(10..=10);
        let db = database(vec![head], false);
        let query = db.querier(i64::MIN..i64::MAX).unwrap();
        let selected = query.select(&[]).unwrap().next().unwrap().unwrap();
        assert_eq!(selected.source_count(), 1);
        assert_eq!(
            float_points(selected.samples().unwrap()),
            [
                (0, 100.0, None),
                (20, 999.0, Some(-5)),
                (30, 300.0, Some(-5))
            ]
        );
        let narrow = db
            .querier(0..20)
            .unwrap()
            .select(&[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(float_points(narrow.samples().unwrap()), [(0, 100.0, None)]);
    }

    #[test]
    fn overlapping_head_chunks_and_replayed_series_have_deterministic_precedence() {
        let mut first = head_series("head", &[(10, 1.0)]);
        first.chunks = vec![fixture_chunk(), fixture_chunk()];
        let second = head_series("head", &[(10, 2.0)]);
        let heads = [first, second];
        let series = merged_heads(&heads, 0..21);
        assert_eq!(series.source_count(), 2);
        assert_eq!(
            float_points(series.samples().unwrap()),
            [(0, 100.0, None), (10, 2.0, Some(-5)), (20, 120.0, None)]
        );
    }

    #[test]
    fn mixed_tail_values_preserve_histograms_stale_bits_and_start_timestamps() {
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        let mut head = head_series("head", &[(0, stale)]);
        head.samples.push(HeadSample {
            timestamp: 1,
            start_timestamp: None,
            value: HeadValue::Histogram(Box::new(Histogram {
                count: 2,
                positive_buckets: vec![2],
                ..Default::default()
            })),
        });
        head.samples.push(HeadSample {
            timestamp: 2,
            start_timestamp: Some(-10),
            value: HeadValue::FloatHistogram(Box::new(FloatHistogram {
                count: 2.5,
                positive_buckets: vec![2.5],
                ..Default::default()
            })),
        });
        head.in_order_chunks
            .push(crate::head::ReplayedChunk::new(1..2, 5, 0));
        head.in_order_chunks
            .push(crate::head::ReplayedChunk::new(2..3, 6, 0));
        let db = database(vec![head], false);
        let series = db
            .querier(0..3)
            .unwrap()
            .select(&[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let mut samples = series.samples().unwrap();
        let first = samples.next().unwrap().unwrap();
        assert!(first.value.is_stale());
        assert_eq!(first.start_timestamp, Some(-5));
        let mut second = samples.next().unwrap().unwrap();
        let SampleValue::Histogram(ref mut histogram) = second.value else {
            panic!("integer histogram");
        };
        histogram.positive_buckets[0] = 99;
        let third = samples.next().unwrap().unwrap();
        assert!(
            matches!(third.value, SampleValue::FloatHistogram(ref value) if value.positive_buckets == [2.5])
        );
        assert_eq!(third.start_timestamp, Some(-10));
        assert!(
            matches!(series.samples().unwrap().nth(1).unwrap().unwrap().value, SampleValue::Histogram(ref value) if value.positive_buckets == [2])
        );
    }

    #[test]
    fn query_limits_count_grouped_series_and_deduplicated_samples_once() {
        let db = database(
            vec![head_series("empty", &[(10, 999.0), (30, 300.0)])],
            true,
        );
        let query = db.querier(0..31).unwrap().with_options(QueryOptions {
            max_series: Some(1),
            max_samples: Some(4),
            ..Default::default()
        });
        let series = query
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            series
                .samples()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            4
        );
        let mut again = series.samples().unwrap();
        assert!(matches!(
            again
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "samples",
                limit: 4
            }))
        ));
        assert!(again.next().is_none());
        let mut selected = query
            .clone()
            .select(&[Matcher::equal("id", "empty")])
            .unwrap();
        assert!(matches!(
            selected
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "series",
                limit: 1
            }))
        ));
        assert!(selected.next().is_none());
        assert_eq!(selected.size_hint(), (0, Some(0)));
    }

    #[test]
    fn discovery_uses_head_metadata_and_postings_missing_label_semantics() {
        let mut empty = head_series("empty", &[(10, 1.0)]);
        let mut labels = empty.labels.to_vec();
        labels.push(("region".into(), "東京".into()));
        empty.labels = labels.into();
        let mut missing = head_series("missing", &[(20, 2.0)]);
        let mut labels = missing.labels.to_vec();
        labels.pop();
        missing.labels = labels.into();
        let mut deleted = head_series("deleted", &[(10, 3.0)]);
        let mut labels = deleted.labels.to_vec();
        labels.push(("removed".into(), "yes".into()));
        deleted.labels = labels.into();
        deleted.tombstones.push(i64::MIN..=i64::MAX);
        let db = database(vec![missing, deleted, empty], false);
        let query = db.querier(0..30).unwrap();
        assert_eq!(
            query.label_names(&[]).unwrap(),
            ["__name__", "id", "opt", "region", "removed"]
        );
        assert_eq!(
            query
                .label_values("id", &[Matcher::equal("opt", "")])
                .unwrap(),
            ["missing"]
        );
        assert_eq!(query.label_values("opt", &[]).unwrap(), [""]);
        assert_eq!(query.label_values("removed", &[]).unwrap(), ["yes"]);
        assert_eq!(
            db.querier(11..20).unwrap().label_names(&[]).unwrap(),
            query.label_names(&[]).unwrap()
        );
        assert!(
            db.querier(11..20)
                .unwrap()
                .select(&[])
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[test]
    fn consuming_seek_reads_corrupt_earlier_head_chunks() {
        let mut head = head_series("head", &[(30, 300.0), (40, 400.0)]);
        let mut chunk = fixture_chunk();
        chunk.data = vec![0].into();
        head.chunks.push(chunk);
        let db = database(vec![head], false);
        let series = db
            .querier(0..50)
            .unwrap()
            .select(&[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let mut samples = series.samples().unwrap();
        assert!(samples.next().unwrap().is_err());
        assert!(samples.next().is_none());
        assert!(samples.seek(30).is_none());
        // Like Go, a seek decodes the earlier chunk instead of skipping it.
        let mut samples = series.samples().unwrap();
        assert!(samples.seek(30).unwrap().is_err());
        assert!(samples.seek(0).is_none());
        assert!(samples.next().is_none());
    }

    #[test]
    fn future_head_chunk_errors_arrive_only_after_earlier_samples() {
        let mut head = head_series("head", &[]);
        let mut corrupt = single_sample_chunk(40, 400.0);
        corrupt.data = vec![0].into();
        head.chunks = vec![corrupt, fixture_chunk()];
        let db = database(vec![head], false);
        let series = db
            .querier(0..50)
            .unwrap()
            .select(&[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let mut samples = series.samples().unwrap();
        for timestamp in [0, 10, 20] {
            assert_eq!(samples.next().unwrap().unwrap().timestamp, timestamp);
        }
        assert!(samples.next().unwrap().is_err());
        assert!(samples.next().is_none());
    }

    #[test]
    fn overlapping_disk_chunks_follow_composite_heap_order() {
        let mut head = head_series("head", &[]);
        head.chunks = vec![single_sample_chunk(10, 999.0), fixture_chunk()];
        for chunk in &mut head.chunks {
            chunk.out_of_order = true;
        }
        let db = database(vec![head], false);
        let series = db
            .querier(0..21)
            .unwrap()
            .select(&[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            float_points(series.samples().unwrap()),
            [(0, 100.0, None), (10, 999.0, None), (20, 120.0, None)]
        );
    }

    #[test]
    fn nonoverlapping_head_chunks_keep_only_one_decoder_active() {
        let mut head = head_series("head", &[]);
        head.chunks = (0..20)
            .rev()
            .map(|timestamp| single_sample_chunk(timestamp, timestamp as f64))
            .collect();
        let db = database(vec![head], false);
        let query = db.querier(0..20).unwrap().with_options(QueryOptions {
            max_memory_bytes: Some(30_000),
            ..Default::default()
        });
        let series = query.select(&[]).unwrap().next().unwrap().unwrap();
        let points = float_points(series.samples().unwrap());
        assert_eq!(
            points.iter().map(|point| point.0).collect::<Vec<_>>(),
            (0..20).collect::<Vec<_>>()
        );
        let mut samples = series.samples().unwrap();
        assert_eq!(samples.seek(15).unwrap().unwrap().timestamp, 15);
        assert_eq!(samples.seek(0).unwrap().unwrap().timestamp, 16);
    }

    #[test]
    fn all_chunk_orders_and_consuming_seeks_match_an_independent_time_map() {
        for first in 0..4 {
            for second in 0..4 {
                for third in 0..4 {
                    for fourth in 0..4 {
                        let order = [first, second, third, fourth];
                        if (0..4).any(|i| (i + 1..4).any(|j| order[i] == order[j])) {
                            continue;
                        }
                        let mut head = head_series("head", &[(3, 33.0), (30, 333.0)]);
                        head.tombstones.push(5..=5);
                        let mut expected = std::collections::BTreeMap::new();
                        for source in order {
                            let (mut chunk, points) = match source {
                                0 => {
                                    let mut chunk = fixture_chunk();
                                    chunk.min_valid_time = 10;
                                    (chunk, vec![(0, 100.0), (10, 110.0), (20, 120.0)])
                                }
                                1 => (single_sample_chunk(10, 110.0), vec![(10, 110.0)]),
                                2 => (single_sample_chunk(5, 55.0), vec![]),
                                _ => (single_sample_chunk(25, 255.0), vec![(25, 255.0)]),
                            };
                            chunk.out_of_order = true;
                            head.chunks.push(chunk);
                            for (timestamp, value) in points {
                                expected.insert(timestamp, (value, None));
                            }
                        }
                        expected.insert(3, (33.0, Some(-5)));
                        expected.insert(30, (333.0, Some(-5)));
                        let expected: Vec<_> = expected
                            .into_iter()
                            .map(|(timestamp, (value, start))| (timestamp, value, start))
                            .collect();
                        let db = database(vec![head], false);
                        let series = db
                            .querier(0..31)
                            .unwrap()
                            .select(&[])
                            .unwrap()
                            .next()
                            .unwrap()
                            .unwrap();
                        assert_eq!(
                            float_points(series.samples().unwrap()),
                            expected,
                            "{order:?}"
                        );
                        for targets in [
                            [i64::MIN, 10, 10, 0, 25, 100],
                            [5, 4, 19, 25, 30, 31],
                            [31, 0, 0, 0, 0, 0],
                        ] {
                            let mut samples = series.samples().unwrap();
                            let mut remaining = expected.as_slice();
                            for target in targets {
                                let next = remaining.iter().position(|sample| sample.0 >= target);
                                let wanted = next.map(|index| remaining[index]);
                                remaining = next.map_or(&[], |index| &remaining[index + 1..]);
                                let actual = samples.seek(target).map(|sample| {
                                    let sample = sample.unwrap();
                                    (
                                        sample.timestamp,
                                        sample.value.as_float().unwrap(),
                                        sample.start_timestamp,
                                    )
                                });
                                assert_eq!(actual, wanted, "{order:?}, seek {target}");
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn head_chunk_limits_apply_before_decoding_and_tail_only_queries_need_no_chunk_budget() {
        let mut head = head_series("head", &[]);
        head.chunks.push(fixture_chunk());
        let db = database(vec![head], false);
        let query = db.querier(0..21).unwrap().with_options(QueryOptions {
            max_chunk_bytes: Some(0),
            ..Default::default()
        });
        assert!(matches!(
            (query
                .select(&[])
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .samples()
                .unwrap()
                .next())
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                limit: 0
            }))
        ));
        let db = database(vec![head_series("head", &[(10, 1.0)])], false);
        let query = db.querier(0..21).unwrap().with_options(QueryOptions {
            max_chunk_bytes: Some(0),
            ..Default::default()
        });
        assert_eq!(
            query
                .select(&[])
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .samples()
                .unwrap()
                .count(),
            1
        );
    }

    #[test]
    fn projected_histogram_lookahead_respects_and_releases_memory_limits() {
        let mut head = head_series("histogram", &[]);
        head.samples.push(HeadSample {
            timestamp: 1,
            start_timestamp: None,
            value: HeadValue::Histogram(Box::new(Histogram {
                positive_spans: vec![crate::Span {
                    offset: 0,
                    length: 4096,
                }],
                positive_buckets: vec![1; 4096],
                ..Default::default()
            })),
        });
        head.in_order_chunks
            .push(crate::head::ReplayedChunk::new(0..1, 5, 0));
        let db = database(vec![head], false);
        const LIMIT: usize = 20_000;
        let query = db.querier(0..2).unwrap().with_options(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut samples = query
            .select(&[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .float_histogram_samples()
            .unwrap();
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                limit: LIMIT,
            }))
        ));
        assert!(samples.next().is_none());
        drop(query.context.reserve(LIMIT).unwrap());
    }

    #[test]
    fn head_selection_releases_candidate_positions() {
        let db = database(
            (0..64)
                .map(|i| head_series(&format!("s{i:02}"), &[(10, i as f64)]))
                .collect(),
            false,
        );
        const COUNT: u64 = 1024;
        let hashes = (0..db.head.series.len())
            .map(|position| {
                crate::shard::hash_pairs(
                    db.head.series[position]
                        .labels
                        .iter()
                        .map(|(name, value)| (name.as_str(), value.as_str())),
                ) % COUNT
            })
            .collect::<Vec<_>>();
        // A shard that none of the 64 series hashes to.
        let empty = (0..COUNT).find(|i| !hashes.contains(i)).unwrap();
        let query = db.querier(0..100).unwrap().with_options(QueryOptions {
            max_memory_bytes: Some(1 << 20),
            ..Default::default()
        });
        let charged = |matchers: &[Matcher], shard| {
            let selected = query
                .select_with_hints(
                    matchers,
                    crate::SelectHints {
                        shard,
                        ..Default::default()
                    },
                )
                .unwrap();
            let bytes = query.context.reserved();
            drop(selected);
            bytes
        };
        // All select nothing, but the shard filters 64 candidate positions
        // both for matcher-free streaming and matcher-selected positions.
        let unmatched = charged(&[Matcher::equal("id", "none")], None);
        let filtered = charged(&[], Some(crate::Shard::new(empty, COUNT).unwrap()));
        let filtered_matched = charged(
            &[Matcher::not_equal("id", "none")],
            Some(crate::Shard::new(empty, COUNT).unwrap()),
        );
        assert_eq!(filtered, unmatched);
        assert_eq!(filtered_matched, unmatched);
        assert_eq!(query.context.reserved(), 0);
    }

    #[test]
    fn head_value_discovery_checks_context_on_rejected_values() {
        let db = database(
            vec![
                head_series("a", &[(10, 1.0)]),
                head_series("b", &[(10, 2.0)]),
            ],
            false,
        );
        let cases = [
            // Only the requested label is matched.
            ("id", vec![Matcher::equal("id", "zzz")]),
            // Other labels are matched too.
            (
                "id",
                vec![
                    Matcher::equal("id", "zzz"),
                    Matcher::equal("__name__", "query_metric"),
                ],
            ),
            // Every series holds the empty value of the empty name.
            ("", vec![Matcher::equal("", "x")]),
            (
                "",
                vec![
                    Matcher::equal("", "x"),
                    Matcher::equal("__name__", "query_metric"),
                ],
            ),
        ];
        for (name, matchers) in &cases {
            let cancellation = CancellationToken::new();
            let query = db.querier(0..30).unwrap().with_options(QueryOptions {
                cancellation: cancellation.clone(),
                ..Default::default()
            });
            let mut output =
                crate::discovery::LabelSet::new(&query.context, crate::LabelHints::default())
                    .unwrap();
            query
                .collect_head_labels(Some(name), matchers, &mut output)
                .unwrap();
            // Cancel after the output reserved its workspace, so only the head
            // value scan can observe it.
            cancellation.cancel();
            let result = query.collect_head_labels(Some(name), matchers, &mut output);
            assert!(
                matches!(&result, Err(error) if matches!(error.kind(), ErrorKind::Cancelled)),
                "{name:?} {matchers:?}: {result:?}"
            );
            assert!(output.finish().is_empty());
        }
    }

    #[test]
    fn cancellation_and_exhaustion_release_query_workspace() {
        const LIMIT: usize = 1_000_000;
        let mut head = head_series("empty", &[(30, 300.0)]);
        head.chunks.push(fixture_chunk());
        let db = database(vec![head], true);
        let cancellation = CancellationToken::new();
        let query = db.querier(0..31).unwrap().with_options(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            cancellation: cancellation.clone(),
            ..Default::default()
        });
        let mut samples = query
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .samples()
            .unwrap();
        assert_eq!(samples.next().unwrap().unwrap().timestamp, 0);
        cancellation.cancel();
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::Cancelled))
        ));
        assert!(samples.seek(0).is_none());
        let query = db.querier(0..31).unwrap().with_options(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut selected = query.select(&[]).unwrap();
        for series in selected.by_ref() {
            drop(series.unwrap());
        }
        drop(query.context.reserve(LIMIT).unwrap());
        let mut samples = query
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .samples()
            .unwrap();
        for sample in samples.by_ref() {
            drop(sample.unwrap());
        }
        drop(query.context.reserve(LIMIT).unwrap());
        assert!(samples.next().is_none());
    }
    #[test]
    fn merged_histogram_hints_require_the_original_predecessor() {
        use crate::CounterResetHint::{Gauge, NotReset, Reset, Unknown};
        for floating in [false, true] {
            for hint in [NotReset, Reset, Gauge] {
                let make = |points: &[(i64, u64)]| {
                    let mut series = head_series("hints", &[]);
                    series.samples = points
                        .iter()
                        .map(|&(timestamp, count)| HeadSample {
                            timestamp,
                            start_timestamp: Some(50),
                            value: if floating {
                                HeadValue::FloatHistogram(Box::new(FloatHistogram {
                                    count: count as f64,
                                    counter_reset_hint: hint,
                                    ..Default::default()
                                }))
                            } else {
                                HeadValue::Histogram(Box::new(Histogram {
                                    count,
                                    counter_reset_hint: hint,
                                    ..Default::default()
                                }))
                            },
                        })
                        .collect();
                    series.in_order_chunks.push(crate::head::ReplayedChunk::new(
                        0..series.samples.len(),
                        if floating { 6 } else { 5 },
                        0,
                    ));
                    series
                };
                let hints = |samples: TsdbSamples<'_>| {
                    samples
                        .map(|sample| match sample.unwrap().value {
                            SampleValue::Histogram(h) => h.counter_reset_hint,
                            SampleValue::FloatHistogram(h) => h.counter_reset_hint,
                            _ => panic!("histogram expected"),
                        })
                        .collect::<Vec<_>>()
                };
                let unknown = if hint == Gauge { Gauge } else { Unknown };
                for duplicate in [false, true] {
                    let left = make(&[(100, 10), (300, 20), (310, 21), (320, 22)]);
                    let right = if duplicate {
                        make(&[(200, 100), (310, 500)])
                    } else {
                        make(&[(200, 100)])
                    };
                    let heads = [left, right];
                    let series = merged_heads(&heads, 0..500);
                    assert_eq!(
                        hints(series.samples().unwrap()),
                        if duplicate {
                            vec![unknown, unknown, unknown, unknown, unknown]
                        } else {
                            vec![unknown, unknown, unknown, hint, hint]
                        }
                    );
                }
                let mut tail = make(&[(100, 10), (200, 100), (300, 20), (310, 21)]);
                tail.tombstones.push(200..=200);
                let db = database(vec![tail], false);
                let series = db
                    .querier(0..500)
                    .unwrap()
                    .select(&[])
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap();
                assert_eq!(hints(series.samples().unwrap()), vec![hint, hint, hint]);
                let mut samples = series.samples().unwrap();
                samples.seek(300).unwrap().unwrap();
                assert_eq!(hints(samples), vec![hint]);
            }
        }
    }

    #[test]
    fn head_discovery_probes_small_candidate_sets_and_limits_without_buffering_refs() {
        let mut series = Vec::new();
        // Series 0 has zone="b" and series 1 has zone="a" so the second
        // candidate appears earlier in reference order than the first.
        for i in 0..40usize {
            let mut s = head_series(&format!("s{i:02}"), &[(10, 1.0)]);
            s.reference = i as u64;
            let zone = match i {
                0 => "b".to_owned(),
                1 => "a".to_owned(),
                2 => "c".to_owned(),
                _ => format!("z{:02}", i - 3),
            };
            let tier = format!("t{:02}", i % 10);
            let group = match i % 10 {
                2 => "partial",
                8 | 9 => "late",
                _ => "early",
            };
            s.labels = vec![
                ("__name__".into(), "m".into()),
                ("group".into(), group.into()),
                ("id".into(), format!("s{i:02}")),
                ("job".into(), "common".into()),
                ("region".into(), "us-east".into()),
                ("tier".into(), tier),
                ("zone".into(), zone),
            ]
            .into();
            series.push(s);
        }
        let db = database(series, false);
        let common = [Matcher::equal("job", "common")];
        let limit_one = crate::LabelHints {
            limit: 1,
            limit_smallest: true,
        };

        let index = db.head_reader().index();
        assert_eq!(
            index
                .label_values_with_matchers("region", &common, limit_one)
                .unwrap(),
            ["us-east"]
        );
        assert_eq!(
            index
                .label_values_with_matchers("region", &common, crate::LabelHints::default())
                .unwrap(),
            ["us-east"]
        );
        assert_eq!(
            index
                .label_values_with_matchers("zone", &common, limit_one)
                .unwrap(),
            ["a"]
        );
        let querier = db.querier(0..100).unwrap();
        assert_eq!(
            querier
                .label_values_with_hints("region", &common, limit_one)
                .unwrap(),
            ["us-east"]
        );
        assert_eq!(
            querier
                .label_values_with_hints("region", &common, crate::LabelHints::default())
                .unwrap(),
            ["us-east"]
        );
        assert_eq!(
            querier
                .label_values_with_hints("zone", &common, limit_one)
                .unwrap(),
            ["a"]
        );
        for order in [
            crate::SearchOrder::ValueAsc,
            crate::SearchOrder::ValueDesc,
            crate::SearchOrder::ScoreDesc,
        ] {
            let hints = crate::SearchHints {
                filter: None,
                limit: 1,
                order,
            };
            let found: Vec<_> = querier
                .search_label_values("region", &common, hints)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].value, "us-east");
        }
        let desc: Vec<_> = querier
            .search_label_values(
                "zone",
                &common,
                crate::SearchHints {
                    filter: None,
                    limit: 1,
                    order: crate::SearchOrder::ValueDesc,
                },
            )
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(desc.len(), 1);
        assert_eq!(desc[0].value, "z36");
        let skip_a = |v: &str| (v != "a").then_some(1.0);
        let skip_first: Vec<_> = querier
            .search_label_values(
                "zone",
                &common,
                crate::SearchHints {
                    filter: Some(&skip_a),
                    limit: 1,
                    order: crate::SearchOrder::ValueAsc,
                },
            )
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(skip_first.len(), 1);
        assert_eq!(skip_first[0].value, "b");

        // Small-limit fallback when all first 8 candidates miss (t00..t07)
        // or when only part of the limit matched in the first 8 (t02 + t08, t09)
        // must stream without buffering all matched references.
        let late = [Matcher::equal("group", "late")];
        let partial_or_late = [Matcher::not_equal("group", "early")];
        let limit_three = crate::LabelHints {
            limit: 3,
            limit_smallest: true,
        };
        assert_eq!(
            index
                .label_values_with_matchers("tier", &late, limit_one)
                .unwrap(),
            ["t08"]
        );
        assert_eq!(
            querier
                .label_values_with_hints("tier", &late, limit_one)
                .unwrap(),
            ["t08"]
        );
        assert_eq!(
            index
                .label_values_with_matchers("tier", &partial_or_late, limit_three)
                .unwrap(),
            ["t02", "t08", "t09"]
        );
        assert_eq!(
            querier
                .label_values_with_hints("tier", &partial_or_late, limit_three)
                .unwrap(),
            ["t02", "t08", "t09"]
        );

        // When a search filter rejects the entire probed prefix, fallback finds
        // later values without buffering references or scoring any value twice.
        let calls: std::sync::Mutex<std::collections::HashMap<String, usize>> =
            std::sync::Mutex::new(std::collections::HashMap::new());
        let only_z10 = |v: &str| {
            *calls.lock().unwrap().entry(v.to_owned()).or_default() += 1;
            (v == "z10").then_some(1.0)
        };
        let fallback: Vec<_> = querier
            .search_label_values(
                "zone",
                &common,
                crate::SearchHints {
                    filter: Some(&only_z10),
                    limit: 1,
                    order: crate::SearchOrder::ValueAsc,
                },
            )
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].value, "z10");
        let calls = calls.into_inner().unwrap();
        assert!(
            calls.values().all(|&count| count == 1),
            "each candidate should be scored at most once: {calls:?}"
        );
    }

    #[test]
    fn selected_series_handles_do_not_redecode_series_records() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
        let block = Block::open(&path).unwrap();
        let store = Store::from_blocks(vec![Block::open(&path).unwrap()]).unwrap();
        let db = database(vec![], true);

        // 1. Block SeriesHandle
        let handle = block
            .querier(0..21)
            .unwrap()
            .select_series(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let after_select = crate::index::series_decode_count();
        assert_eq!(
            handle
                .samples()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            handle
                .chunks()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(crate::index::series_decode_count(), after_select);

        // 2. StoreSeries
        let store_series = store
            .querier(0..21)
            .unwrap()
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let after_select = crate::index::series_decode_count();
        assert_eq!(
            store_series
                .samples()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            store_series
                .chunks()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(crate::index::series_decode_count(), after_select);

        // 3. TsdbSeries
        let tsdb_series = db
            .querier(0..21)
            .unwrap()
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let after_select = crate::index::series_decode_count();
        assert_eq!(
            tsdb_series
                .samples()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            tsdb_series
                .chunks()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(crate::index::series_decode_count(), after_select);

        // 4. MergeSeries combining Block, Store, and Tsdb queriers
        let merge = crate::MergeQuerier::new([
            block.querier(0..21).unwrap().into(),
            store.querier(0..21).unwrap().into(),
            db.querier(0..21).unwrap().into(),
        ]);
        let merge_series = merge
            .select(&[Matcher::equal("id", "empty")])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let after_select = crate::index::series_decode_count();
        assert_eq!(
            merge_series
                .samples()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            merge_series
                .chunks()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(crate::index::series_decode_count(), after_select);
    }
}
