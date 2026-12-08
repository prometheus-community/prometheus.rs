use crate::ErrorKind;
use std::{
    cmp::Ordering,
    collections::HashSet,
    fs,
    iter::FusedIterator,
    mem::size_of,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    Block, BlockMeta, BlockOpenError, Label, Matcher, Querier, QueryOptions, Result, Sample,
    SampleValue, Selector,
    block::ChunkIter,
    block_meta::is_ulid,
    control::{MemoryReservation, QueryContext},
    selection::{BlockCursor, BlockSeriesSource, MergeSelection},
};

/// An immutable collection of blocks, ordered by minimum timestamp.
///
/// Opening discovers immediate ULID-named directories, ignoring WAL, head and
/// temporary directories. Names accept either case; metadata identities can
/// differ from directory names or repeat across directories. By default, deletable blocks and parents replaced by loadable
/// children are excluded without changing files. Metadata failures and replaced
/// corrupt blocks are available through [`Self::open_warnings`].
/// Legacy metadata-v2 index headers are interpreted in memory. The filter
/// follows default Go DB startup without applying time/size retention.
/// [`Self::open_read_only`] instead retains healthy parents and deletable blocks.
/// Use a stable snapshot; this does not coordinate with
/// a running Prometheus process or refresh the block list after opening.
#[derive(Debug)]
pub struct Store {
    // Shared with other store versions of a writable database.
    blocks: Vec<std::sync::Arc<Block>>,
    // Shared by the store versions that replace this one in a writable
    // database: the directories they name are still on disk.
    open_warnings: Option<Arc<Vec<BlockOpenError>>>,
}

// A block directory that `Db::open` deletes, with the ULIDs that order it
// against the others: parents go first.
pub(crate) struct Unloaded {
    pub(crate) path: PathBuf,
    pub(crate) ulid: String,
    pub(crate) parents: Vec<String>,
}

fn parent_ulids(meta: &BlockMeta) -> Vec<String> {
    meta.compaction
        .parents
        .iter()
        .map(|parent| parent.ulid.clone())
        .collect()
}

impl Store {
    /// Discover and open block directories immediately inside `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::open_discovered(path.as_ref(), false, true, Block::open_with_meta)?.0)
    }

    // Like `open`, also returning the block directories Go's `reloadBlocks`
    // deletes: loadable parents and deletable blocks it leaves out, and
    // corrupt blocks a loadable child names as a parent. `sort_newest_first`
    // matches `Store::reload` (true for default retention, false for custom
    // `BlocksToDelete` so open and reload publish the same block order).
    pub(crate) fn open_with_excluded(
        path: &Path,
        sort_newest_first: bool,
    ) -> Result<(Self, Vec<Unloaded>)> {
        Self::open_discovered(path, false, sort_newest_first, Block::open_with_meta)
    }

    /// Discover blocks with memory-mapped index and chunk files.
    ///
    /// # Safety
    ///
    /// The caller must prevent all mapped index and segment files from changing
    /// or being truncated until the store and every borrower are dropped. The
    /// same requirements as [`Block::open_mmap`] apply to every discovered block.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_mmap(path: impl AsRef<Path>) -> Result<Self> {
        let (store, _) = Self::open_discovered(path.as_ref(), false, true, |path, meta, size| {
            // SAFETY: The caller guarantees immutability of every mapped file.
            unsafe { Block::open_mmap_with_meta(path, meta, size) }
        })?;
        Ok(store)
    }

    /// Discover blocks using Go DBReadOnly selection and minimum-time ordering.
    /// Healthy parents and deletable blocks remain visible. Files must stay immutable.
    /// Legacy metadata-v2 blocks are skipped, without default DB startup repair.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::open_discovered(path.as_ref(), true, true, Block::open_with_meta)?.0)
    }

    /// Map blocks using Go DBReadOnly selection without deleting or repairing files.
    ///
    /// # Safety
    /// The immutability requirements of [`Self::open_mmap`] apply to every block.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_read_only_mmap(path: impl AsRef<Path>) -> Result<Self> {
        let (store, _) = Self::open_discovered(path.as_ref(), true, true, |path, meta, size| {
            // SAFETY: The caller guarantees immutability of every mapped file.
            unsafe { Block::open_mmap_with_meta(path, meta, size) }
        })?;
        Ok(store)
    }

    fn open_discovered(
        path: &Path,
        read_only: bool,
        sort_newest_first: bool,
        open: impl Fn(&Path, BlockMeta, u64) -> Result<Block>,
    ) -> Result<(Self, Vec<Unloaded>)> {
        let mut blocks = Vec::new();
        let mut warnings = Vec::new();
        // Keep every corrupt directory separately so duplicate metadata ULIDs
        // do not overwrite earlier errors or warnings.
        let mut corrupted = Vec::new();
        // Every corrupt directory, also those whose metadata ULID repeats:
        // `Db::open` deletes each one that a loadable child replaces.
        let mut corrupt_dirs = Vec::new();
        for (_, path) in block_paths(path)? {
            let metadata = if read_only {
                Block::read_meta(&path)
            } else {
                Block::read_discovery_meta(&path)
            };
            let (meta, size) = match metadata {
                Ok(meta) => meta,
                Err(error) => {
                    warnings.push(BlockOpenError { path, error });
                    continue;
                }
            };
            // Go repairs legacy metadata-v2 index headers before loading any
            // block. An unreadable repair input fails even if a child exists.
            if meta.version == 2
                && let Err(error) = fs::File::open(path.join("index"))
            {
                return Err(ErrorKind::CorruptedBlocks(vec![BlockOpenError {
                    path,
                    error: error.into(),
                }])
                .into());
            }
            let id = meta.ulid.clone();
            let parents = parent_ulids(&meta);
            match open(&path, meta, size) {
                Ok(block) => blocks.push(std::sync::Arc::new(block)),
                Err(error) => {
                    corrupt_dirs.push(Unloaded {
                        path: path.clone(),
                        ulid: id.clone(),
                        parents,
                    });
                    corrupted.push((id, BlockOpenError { path, error }));
                }
            }
        }
        // Only successfully opened children can replace corrupt parents. Even
        // a child itself marked deletable supplies valid replacement ancestry.
        let mut failures = Vec::new();
        let mut unloaded = Vec::new();
        if !corrupted.is_empty() {
            let parents: HashSet<_> = blocks
                .iter()
                .flat_map(|b| &b.meta().compaction.parents)
                .map(|p| p.ulid.as_str())
                .collect();
            for (id, error) in corrupted {
                if parents.contains(id.as_str()) {
                    warnings.push(error);
                } else {
                    failures.push(error);
                }
            }
            unloaded.extend(
                corrupt_dirs
                    .into_iter()
                    .filter(|dir| parents.contains(dir.ulid.as_str())),
            );
        }
        if !failures.is_empty() {
            failures.sort_unstable_by(|a, b| a.path.cmp(&b.path));
            return Err(ErrorKind::CorruptedBlocks(failures).into());
        }
        let (mut store, excluded) = if read_only {
            crate::block_order::sort(&mut blocks, |block| block.meta().min_time);
            let store = Self {
                blocks,
                open_warnings: None,
            };
            (store, Vec::new())
        } else {
            Self::reload(blocks, sort_newest_first, |_| {
                std::collections::BTreeSet::new()
            })
        };
        unloaded.extend(excluded.iter().map(|block| Unloaded {
            path: block.path().to_path_buf(),
            ulid: block.meta().ulid.clone(),
            parents: parent_ulids(block.meta()),
        }));
        warnings.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        store.open_warnings = Some(Arc::new(warnings));
        Ok((store, unloaded))
    }

    /// Own previously opened blocks, rejecting invalid or duplicate ULIDs.
    ///
    /// Excludes deletable blocks and the recorded parents of every supplied
    /// block, including children that are themselves excluded. Source ancestry
    /// and failed-compaction markers alone do not exclude a block.
    pub fn from_blocks(blocks: Vec<Block>) -> Result<Self> {
        Self::from_shared(blocks.into_iter().map(std::sync::Arc::new).collect())
    }

    /// Like [`Self::from_blocks`], sharing already opened blocks.
    pub(crate) fn from_shared(mut blocks: Vec<std::sync::Arc<Block>>) -> Result<Self> {
        if blocks.iter().any(|block| !is_ulid(&block.meta().ulid)) {
            return Err(ErrorKind::InvalidData("invalid block ULID").into());
        }
        blocks.sort_unstable_by(|left, right| left.meta().ulid.cmp(&right.meta().ulid));
        if blocks
            .windows(2)
            .any(|pair| pair[0].meta().ulid == pair[1].meta().ulid)
        {
            return Err(ErrorKind::InvalidData("duplicate block ULID").into());
        }
        Ok(Self::from_ordered_blocks(blocks))
    }

    // Blocks already in store order, such as a published store's with some
    // replaced in place. Unlike `from_shared`, this keeps the order and the
    // repeated metadata ULIDs that discovery allows.
    pub(crate) fn in_order(blocks: Vec<Arc<Block>>) -> Self {
        Self {
            blocks,
            open_warnings: None,
        }
    }

    // Discovery retains directory order and permits repeated metadata ULIDs.
    // Explicit from_blocks supplies its documented canonical identity order.
    fn from_ordered_blocks(blocks: Vec<std::sync::Arc<Block>>) -> Self {
        Self::reload(blocks, true, |_| std::collections::BTreeSet::new()).0
    }

    /// Go `reloadBlocks` over `loadable`, the blocks on disk in directory
    /// order: when `sort_newest_first` is true (default retention), order them
    /// newest first by maximum time as Go's `DefaultBlocksToDelete` does;
    /// otherwise keep directory order for custom `BlocksToDelete` callbacks.
    /// Let `expired` pick positions in that order, then keep the blocks that
    /// are not expired, deletable or a parent of a loadable block, ordered by
    /// minimum time. Returns the store and the excluded blocks.
    ///
    /// `expired` sees the excluded blocks too: right after a compaction the
    /// parents are still on disk, and Go counts their bytes.
    pub(crate) fn reload(
        mut blocks: Vec<std::sync::Arc<Block>>,
        sort_newest_first: bool,
        expired: impl FnOnce(&[Arc<Block>]) -> std::collections::BTreeSet<usize>,
    ) -> (Self, Vec<Arc<Block>>) {
        // The default Go retention callback first orders by descending maximum
        // time, even when no block expires. Reload then orders by minimum time.
        // Both unstable permutations affect duplicate choices in the query heaps.
        if sort_newest_first {
            crate::block_order::sort(&mut blocks, |block| {
                std::cmp::Reverse(block.meta().max_time)
            });
        }
        let expired = expired(&blocks);
        // Parents and deletable markers name blocks by ULID; expired blocks
        // are positions, so a directory sharing an expired block's metadata
        // ULID stays.
        let excluded: HashSet<_> = blocks
            .iter()
            .flat_map(|b| &b.meta().compaction.parents)
            .map(|p| p.ulid.clone())
            .chain(
                blocks
                    .iter()
                    .filter(|b| b.meta().compaction.deletable)
                    .map(|b| b.meta().ulid.clone()),
            )
            .collect();
        // Filtering must occur between the two sorts: removing a block before
        // the maximum-time pass can change the surviving equal-key permutation.
        let (removed, kept): (Vec<_>, Vec<_>) = blocks
            .into_iter()
            .enumerate()
            .partition(|(i, b)| expired.contains(i) || excluded.contains(&b.meta().ulid));
        let removed: Vec<_> = removed.into_iter().map(|(_, b)| b).collect();
        let mut blocks: Vec<_> = kept.into_iter().map(|(_, b)| b).collect();
        crate::block_order::sort(&mut blocks, |block| block.meta().min_time);
        let store = Self {
            blocks,
            open_warnings: None,
        };
        (store, removed)
    }

    /// Inspect the blocks in increasing minimum-timestamp order.
    pub fn blocks(&self) -> &[std::sync::Arc<Block>] {
        &self.blocks
    }

    /// Metadata failures and replaced corrupt blocks skipped during discovery.
    ///
    /// Entries follow directory order and retain the underlying errors, one
    /// per directory even when several share a metadata ULID. No files are
    /// deleted. Unreplaced corruption instead fails opening with
    /// [`ErrorKind::CorruptedBlocks`]. Explicit [`Self::from_blocks`] has no warnings.
    pub fn open_warnings(&self) -> &[BlockOpenError] {
        match &self.open_warnings {
            Some(warnings) => warnings.as_slice(),
            None => &[],
        }
    }

    // This store with the discovery warnings of `previous`, which it
    // replaces: a skipped directory stays on disk and is still reported.
    pub(crate) fn with_warnings_of(mut self, previous: &Self) -> Self {
        self.open_warnings.clone_from(&previous.open_warnings);
        self
    }

    /// Query across blocks over a half-open observation-time interval.
    /// Empty and reversed ranges follow Go's closed-interval block selection.
    pub fn querier(&self, range: Range<i64>) -> Result<StoreQuerier<'_>> {
        Ok(StoreQuerier {
            store: self,
            range,
            context: QueryContext::new(QueryOptions::default()),
        })
    }
}

fn block_paths(path: &Path) -> Result<Vec<(String, PathBuf)>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if is_ulid(&name) && entry.file_type()?.is_dir() {
            paths.push((name, entry.path()));
        }
    }
    paths.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    Ok(paths)
}

/// Selects merged series from an immutable store.
///
/// Series with identical labels are joined using Prometheus's series-set heap.
/// Duplicate samples follow its timestamp-only chain ordering, retaining one
/// complete value and start timestamp. No source has fixed priority.
#[derive(Clone, Debug)]
pub struct StoreQuerier<'a> {
    store: &'a Store,
    range: Range<i64>,
    context: QueryContext,
}

impl<'a> StoreQuerier<'a> {
    pub(crate) fn with_context(store: &'a Store, range: Range<i64>, context: QueryContext) -> Self {
        Self {
            store,
            range,
            context,
        }
    }

    /// Replace options and start a fresh budget shared by this query's results.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.context = QueryContext::new(options);
        self
    }

    /// Select and group surviving series, in lexicographic label order.
    ///
    /// Candidate series metadata and samples are read lazily. Selection
    /// keeps one current series per source. Resource limits,
    /// cancellation and errors are propagated rather than silently truncating.
    pub fn select(&self, matchers: &[Matcher]) -> Result<StoreSelect<'a>> {
        self.select_with_hints(matchers, crate::SelectHints::default())
    }

    /// Apply stable-hash sharding and optional merged-output truncation.
    /// The result limit applies when at least two blocks overlap the query.
    pub fn select_with_hints(
        &self,
        matchers: &[Matcher],
        hints: crate::SelectHints,
    ) -> Result<StoreSelect<'a>> {
        self.select_internal(matchers, true, hints)
    }

    pub(crate) fn block_querier_count(&self) -> usize {
        self.participating_blocks().count()
    }

    pub(crate) fn participating_blocks(&self) -> impl Iterator<Item = &'a Block> + '_ {
        self.store
            .blocks
            .iter()
            .map(|block| &**block)
            .filter(|block| {
                block.meta().max_time > self.range.start && block.meta().min_time < self.range.end
            })
    }

    pub(crate) fn select_internal(
        &self,
        matchers: &[Matcher],
        count_series: bool,
        hints: crate::SelectHints,
    ) -> Result<StoreSelect<'a>> {
        self.context.check()?;
        let range = hints.query_range(&self.range);
        let limit = if hints.limit > 0 && count_series && self.block_querier_count() > 1 {
            hints.limit
        } else {
            0
        };
        let mut selected = MergeSelection::new(&self.context, limit)?;
        for block in self.participating_blocks() {
            let query = Querier::with_context(block, self.range.clone(), self.context.clone());
            selected.push(BlockCursor {
                block,
                selected: query.select_internal(matchers, false, hints.clone())?,
                context: self.context.clone(),
            })?;
        }
        Ok(StoreSelect {
            selected,
            range,
            context: self.context.clone(),
            count_series,
            disable_trimming: hints.disable_trimming,
            series_only: hints.series_only,
        })
    }

    /// Parse a metric selector and select merged series.
    pub fn select_selector(&self, selector: &str) -> Result<StoreSelect<'a>> {
        self.context.check()?;
        self.select(Selector::parse(selector)?.matchers())
    }

    /// Return sorted, unique indexed labels from blocks overlapping the query range.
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
        self.collect_discovery(name, matchers, hints, &mut output)?;
        Ok(output.finish())
    }

    pub(crate) fn collect_discovery(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: crate::LabelHints,
        output: &mut crate::discovery::LabelSet<'a>,
    ) -> Result<()> {
        self.context.check()?;
        for block in self.discovery_blocks() {
            output.collect_source(hints.for_label(name), |source| {
                crate::discovery::block_labels(block, name, matchers, &self.context, source)
            })?;
        }
        Ok(())
    }

    fn discovery_blocks(&self) -> impl Iterator<Item = &'a Block> + '_ {
        self.store
            .blocks
            .iter()
            .map(|block| &**block)
            .filter(|block| {
                block.meta().max_time > self.range.start && block.meta().min_time < self.range.end
            })
    }

    pub(crate) fn collect_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        output: &mut impl crate::discovery::LabelCollector<'a>,
    ) -> Result<()> {
        self.context.check()?;
        for block in self.discovery_blocks() {
            output.source(|output| {
                crate::discovery::block_labels(block, name, matchers, &self.context, output)
            })?;
        }
        Ok(())
    }
}

pub(crate) fn reserve_slot<T>(
    values: &mut Vec<T>,
    memory: &mut MemoryReservation,
    context: &QueryContext,
) -> Result<()> {
    if values.len() == values.capacity() {
        // Start at one for source lists, which commonly contain just one block.
        // Charge spare capacity too, before asking the allocator to grow.
        let capacity = values.capacity().saturating_mul(2).max(1);
        let additional = capacity - values.len();
        memory.grow(
            context,
            additional
                .checked_mul(size_of::<T>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        values
            .try_reserve_exact(additional)
            .map_err(|_| ErrorKind::AllocationFailed)?;
    }
    Ok(())
}

type Source<'a> = BlockSeriesSource<'a>;

pub(crate) fn compare_labels(left: &[Label<'_>], right: &[Label<'_>]) -> Ordering {
    left.iter()
        .map(|label| (label.name, label.value))
        .cmp(right.iter().map(|label| (label.name, label.value)))
}

/// Fallible iteration over merged series; terminates permanently on error.
pub struct StoreSelect<'a> {
    selected: MergeSelection<'a, BlockCursor<'a>>,
    range: Range<i64>,
    context: QueryContext,
    count_series: bool,
    disable_trimming: bool,
    series_only: bool,
}

impl<'a> Iterator for StoreSelect<'a> {
    type Item = Result<StoreSeries<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.selected.next().map(|group| {
            let group = group?;
            if self.count_series
                && let Err(error) = self.context.series()
            {
                self.selected.finish();
                return Err(error);
            }
            Ok(StoreSeries {
                labels: group.labels,
                sources: group.sources,
                range: self.range.clone(),
                disable_trimming: self.disable_trimming,
                series_only: self.series_only,
                context: self.context.clone(),
                memory: group.memory,
            })
        })
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.selected.size_hint()
    }
}

impl FusedIterator for StoreSelect<'_> {}

/// A merged series handle with borrowed labels and lazy sample access.
pub struct StoreSeries<'a> {
    labels: Vec<Label<'a>>,
    sources: crate::selection::Sources<Source<'a>>,
    range: Range<i64>,
    disable_trimming: bool,
    series_only: bool,
    context: QueryContext,
    memory: Arc<MemoryReservation>,
}

impl<'a> StoreSeries<'a> {
    /// Labels shared by all contributing block series.
    pub fn labels(&self) -> &[Label<'a>] {
        &self.labels
    }

    /// Number of source blocks with selected chunk metadata in this time range.
    pub fn source_count(&self) -> usize {
        self.sources.len()
    }

    /// Merge physical encoded chunks, compacting only overlapping groups.
    ///
    /// Untouched chunks preserve bytes. Compacted floats default to XOR;
    /// known start timestamps require XOR2. Series-only hints do not suppress
    /// chunks. Cursors share the query's quotas and cancellation scope.
    pub fn chunks(&self) -> Result<crate::MergedChunks<'a>> {
        self.chunks_with_float_encoding(crate::FloatChunkEncoding::Xor)
    }

    /// Choose the default float encoding for compacted overlap groups.
    /// Existing nonoverlapping chunks retain their original encoding.
    pub fn chunks_with_float_encoding(
        &self,
        encoding: crate::FloatChunkEncoding,
    ) -> Result<crate::MergedChunks<'a>> {
        let mut chunks =
            crate::MergedChunks::new(self.context.clone(), self.memory.clone(), encoding)?;
        for source in &self.sources {
            chunks.push(crate::chunk_merge::Source::Block(Box::new(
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
            )))?;
        }
        Ok(chunks)
    }

    /// Merge source samples in time order, deduplicating equal timestamps.
    ///
    /// Repeated calls create independent cursors but share the query budget.
    /// Series-only selections return empty iterators without reading payloads.
    pub fn samples(&self) -> Result<MergedSamples<'a>> {
        self.samples_internal(true, false)
    }

    /// Merge samples with integer histograms converted to floating counts.
    /// Scalars retain their types; trimming and shared query controls still apply.
    pub fn float_histogram_samples(&self) -> Result<MergedSamples<'a>> {
        self.samples_internal(true, true)
    }

    pub(crate) fn samples_internal(
        &self,
        count_samples: bool,
        float_histograms: bool,
    ) -> Result<MergedSamples<'a>> {
        self.context.check()?;
        let sources = if self.series_only {
            &[][..]
        } else {
            &self.sources[..]
        };
        let mut chain = crate::sample_merge::ChainSamples::new(
            self.context.clone(),
            self.memory.clone(),
            count_samples,
        )?;
        for source in sources {
            self.context.check()?;
            chain.push(crate::sample_merge::Source::Block(Box::new(
                source
                    .block
                    .samples_for_chunks(
                        source.reference,
                        ChunkIter::shared(Arc::clone(&source.chunks), None),
                        self.range.clone(),
                        Some(self.context.clone()),
                        false,
                        self.disable_trimming,
                    )?
                    .project_float_histograms(float_histograms),
            )))?;
        }
        Ok(MergedSamples { chain })
    }
}

/// Chronological samples using Prometheus's timestamp-only chain merge.
/// Duplicate choices depend on source ordering and iterator history.
/// Errors and exhaustion fuse the iterator.
pub struct MergedSamples<'a> {
    chain: crate::sample_merge::ChainSamples<'a>,
}
impl MergedSamples<'_> {
    /// Consume the first remaining sample at or after the target timestamp.
    /// Earlier targets do not rewind. A later `next` continues after the result.
    pub fn seek(&mut self, timestamp: i64) -> Option<Result<Sample<SampleValue>>> {
        self.chain.advance(Some(timestamp))
    }
}

impl Iterator for MergedSamples<'_> {
    type Item = Result<Sample<SampleValue>>;
    fn next(&mut self) -> Option<Self::Item> {
        self.chain.advance(None)
    }
}

impl FusedIterator for MergedSamples<'_> {}

impl Store {
    pub(crate) const fn empty() -> Self {
        Self {
            blocks: Vec::new(),
            open_warnings: None,
        }
    }
}

impl<'a> StoreSeries<'a> {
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
        let sources =
            MergeSource::collect(&self.sources, &self.context, |source| MergeSource::Block {
                block: source.block,
                reference: source.reference,
                chunks: Arc::clone(&source.chunks),
                memory: Arc::clone(&self.memory),
                params: params.clone(),
            })?;
        let source = MergeSource::group(
            sources,
            &self.context,
            crate::FloatChunkEncoding::Xor,
            self.memory,
        )?;
        Ok((self.labels, source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ulids_accept_boundaries_and_reject_ambiguous_or_overflowing_names() {
        for valid in [
            "00000000000000000000000000",
            "7ZZZZZZZZZZZZZZZZZZZZZZZZZ",
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "01arz3ndektsv4rrffq69g5fav",
            "01aRZ3NDEKTSv4RRFFQ69G5FaV",
        ] {
            assert!(is_ulid(valid), "{valid}");
        }
        for invalid in [
            "",
            "0000000000000000000000000",
            "000000000000000000000000000",
            "80000000000000000000000000",
            "000000000000000000000000é",
        ] {
            assert!(!is_ulid(invalid), "{invalid}");
        }
        for byte in b"ILOUilou-/" {
            for position in 0..26 {
                let mut name = [b'0'; 26];
                name[position] = *byte;
                assert!(!is_ulid(std::str::from_utf8(&name).unwrap()));
            }
        }
    }

    #[test]
    fn label_order_compares_names_then_values_and_preserves_prefix_order() {
        let a = [Label {
            name: "a",
            value: "z",
        }];
        let b = [Label {
            name: "b",
            value: "a",
        }];
        let value = [Label {
            name: "a",
            value: "東京",
        }];
        let longer = [
            a[0],
            Label {
                name: "b",
                value: "",
            },
        ];
        for (left, right) in [
            (&[][..], &a[..]),
            (&a[..], &b[..]),
            (&a[..], &value[..]),
            (&a[..], &longer[..]),
        ] {
            assert_eq!(compare_labels(left, right), Ordering::Less);
            assert_eq!(compare_labels(right, left), Ordering::Greater);
        }
        assert_eq!(compare_labels(&a, &a), Ordering::Equal);
        assert_eq!(compare_labels(&[], &[]), Ordering::Equal);
    }

    #[test]
    fn vector_growth_charges_spare_capacity_before_mutating() -> Result<()> {
        let slot = size_of::<u64>();
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(3 * slot),
            ..Default::default()
        });
        let mut memory = context.reserve(0)?;
        let mut values = Vec::new();
        for value in [7u64, 11] {
            reserve_slot(&mut values, &mut memory, &context)?;
            values.push(value);
        }
        let capacity = values.capacity();
        assert!(matches!(
            (reserve_slot(&mut values, &mut memory, &context))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        assert_eq!(values, [7, 11]);
        assert_eq!(values.capacity(), capacity);
        let remaining = context.reserve(slot)?;
        assert!(context.reserve(1).is_err());
        drop((remaining, values, memory));
        assert!(context.reserve(3 * slot).is_ok());
        Ok(())
    }

    #[test]
    fn exhausted_iterators_release_working_reservations() -> Result<()> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
        let store = Store::from_blocks(vec![Block::open(path)?])?;
        let query = store.querier(0..21)?.with_options(QueryOptions {
            max_memory_bytes: Some(1_000_000),
            ..Default::default()
        });
        let mut selected = query.select(&[])?;
        for series in selected.by_ref() {
            drop(series?);
        }
        let reservation = query.context.reserve(1_000_000)?;
        drop(reservation);
        let mut samples = query
            .select(&[Matcher::equal("id", "empty")])?
            .next()
            .unwrap()?
            .samples()?;
        for sample in samples.by_ref() {
            drop(sample?);
        }
        let reservation = query.context.reserve(1_000_000)?;
        drop(reservation);
        assert!(selected.next().is_none());
        assert!(samples.next().is_none());
        Ok(())
    }
    #[test]
    fn block_merge_clears_hints_on_source_changes_and_seek() -> Result<()> {
        use crate::CounterResetHint::{NotReset, Unknown};
        let block = Block::open(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/encodings"),
        )?;
        for encoding in ["5", "6"] {
            let series = block
                .querier(10000..10700)?
                .select(&[
                    Matcher::equal("__name__", "long_start_timestamps"),
                    Matcher::equal("encoding", encoding),
                    Matcher::equal("mode", "absent"),
                ])?
                .next()
                .unwrap()?;
            let context = QueryContext::new(QueryOptions::default());
            let mut chain = crate::sample_merge::ChainSamples::new(
                context.clone(),
                Arc::new(context.reserve(0)?),
                true,
            )?;
            for range in [10000..10700, 10200..10400] {
                chain.push(crate::sample_merge::Source::Block(Box::new(
                    block.samples(series.reference, range)?,
                )))?;
            }
            let mut samples = MergedSamples { chain };
            let hint = |sample: Sample<SampleValue>| match sample.value {
                SampleValue::Histogram(h) => h.counter_reset_hint,
                SampleValue::FloatHistogram(h) => h.counter_reset_hint,
                _ => panic!("histogram expected"),
            };
            for expected in [Unknown, NotReset, Unknown, Unknown, Unknown] {
                assert_eq!(hint(samples.next().unwrap()?), expected);
            }
            assert_eq!(hint(samples.seek(10500).unwrap()?), NotReset);
            assert_eq!(hint(samples.next().unwrap()?), NotReset);
        }
        Ok(())
    }
}
