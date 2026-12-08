use crate::ErrorKind;
use std::{
    collections::BTreeMap, hash::Hasher, iter::FusedIterator, mem::size_of, ops::Range, sync::Arc,
};

use crate::{
    Label, Matcher, QueryOptions, Result, WalExemplar, control::QueryContext, head::Workspace,
};

type Labels = Vec<(String, String)>;
// Series labels, shared with the head series that owns them.
type SeriesLabels = Arc<[(String, String)]>;

/// An exemplar retained from the WAL, independent of ordinary time-series samples.
#[derive(Clone, Debug, PartialEq)]
pub struct Exemplar {
    /// Exemplar labels, distinct from the labels of the associated series.
    pub labels: Vec<(String, String)>,
    /// Timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Observed value.
    pub value: f64,
    /// Whether the timestamp was explicitly supplied. WAL replay sets this false,
    /// matching Go: the WAL does not persist the original flag.
    pub has_timestamp: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct ExemplarSeries {
    labels: SeriesLabels,
    exemplars: Arc<Vec<Exemplar>>,
}

/// Queries retained head exemplars over a half-open millisecond time range.
///
/// Empty and reversed ranges return no results, like Go's `Select(start, end - 1)`.
/// Go's inclusive `end = MaxInt64` is not expressible; `i64::MAX` excludes it.
/// Blocks and tombstones do not contribute to exemplar queries. Retention must
/// be enabled with [`crate::ReplayOptions::max_exemplars`] when opening the TSDB.
#[derive(Clone, Debug)]
pub struct ExemplarQuerier<'a> {
    series: &'a [ExemplarSeries],
    range: Range<i64>,
    context: QueryContext,
}

impl<'a> ExemplarQuerier<'a> {
    pub(crate) fn new(series: &'a [ExemplarSeries], range: Range<i64>) -> Result<Self> {
        Ok(Self {
            series,
            range,
            context: QueryContext::new(QueryOptions::default()),
        })
    }

    /// Start fresh resource accounting. Clones share their originating budget.
    /// Each returned exemplar counts toward `max_samples`.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.context = QueryContext::new(options);
        self
    }

    /// Select in series-label order, with exemplars in timestamp order.
    ///
    /// Matcher groups are ORed; matchers within each group are ANDed. No groups
    /// select nothing; an empty group matches every series. Missing labels match
    /// the empty string. Results borrow the snapshot without allocating copies.
    pub fn select<'m>(
        &self,
        matcher_groups: &'m [&'m [Matcher]],
    ) -> Result<ExemplarSelect<'a, 'm>> {
        self.context.check()?;
        Ok(ExemplarSelect {
            series: self.series.iter(),
            range: self.range.clone(),
            matcher_groups,
            context: self.context.clone(),
            failed: false,
        })
    }
}

/// A borrowed series and its exemplars within the requested range.
#[derive(Clone, Copy, Debug)]
pub struct ExemplarQueryResult<'a> {
    labels: &'a [(String, String)],
    exemplars: &'a [Exemplar],
}

impl<'a> ExemplarQueryResult<'a> {
    /// The associated time-series labels, in lexicographic order.
    pub fn labels(&self) -> impl ExactSizeIterator<Item = Label<'a>> + DoubleEndedIterator {
        self.labels
            .iter()
            .map(|(name, value)| Label { name, value })
    }

    /// Retained exemplars in timestamp order. Equal timestamps retain ingestion order.
    pub fn exemplars(&self) -> &'a [Exemplar] {
        self.exemplars
    }
}

/// Lazy, fallible exemplar selection. An error permanently ends the iterator.
#[derive(Debug)]
pub struct ExemplarSelect<'a, 'm> {
    series: std::slice::Iter<'a, ExemplarSeries>,
    range: Range<i64>,
    matcher_groups: &'m [&'m [Matcher]],
    context: QueryContext,
    failed: bool,
}

impl<'a> ExemplarSelect<'a, '_> {
    fn next_result(&mut self) -> Result<Option<ExemplarQueryResult<'a>>> {
        self.context.check()?;
        if self.range.is_empty() || self.matcher_groups.is_empty() {
            return Ok(None);
        }
        for series in self.series.by_ref() {
            self.context.check()?;
            let start = series
                .exemplars
                .partition_point(|e| e.timestamp < self.range.start);
            let end = series
                .exemplars
                .partition_point(|e| e.timestamp < self.range.end);
            if start == end
                || !self.matcher_groups.iter().any(|group| {
                    group.iter().all(|matcher| {
                        let value = series
                            .labels
                            .binary_search_by(|(name, _)| name.as_str().cmp(matcher.name()))
                            .map_or("", |i| series.labels[i].1.as_str());
                        matcher.matches(value)
                    })
                })
            {
                continue;
            }
            self.context.series()?;
            self.context.samples(end - start)?;
            return Ok(Some(ExemplarQueryResult {
                labels: &series.labels,
                exemplars: &series.exemplars[start..end],
            }));
        }
        Ok(None)
    }
}

impl<'a> Iterator for ExemplarSelect<'a, '_> {
    type Item = Result<ExemplarQueryResult<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        match self.next_result() {
            Ok(Some(result)) => Some(Ok(result)),
            Ok(None) => {
                self.failed = true;
                None
            }
            Err(error) => {
                self.failed = true;
                Some(Err(error))
            }
        }
    }
}

impl FusedIterator for ExemplarSelect<'_, '_> {}

// Go `Exemplar.Equals`: timestamps count only when either exemplar has an
// explicit one, and values compare as floats, so -0.0 equals 0.0 and NaN
// equals nothing.
fn equals(stored: &Exemplar, entry: &WalExemplar, has_timestamp: bool) -> bool {
    stored.labels == entry.labels
        && (!(stored.has_timestamp || has_timestamp) || stored.timestamp == entry.timestamp)
        && stored.value == entry.value
}

// Go `stringlabels.HasDuplicateLabelNames` on sorted labels: the previous
// name starts empty, so an empty first name counts as a duplicate too.
fn duplicate_label_name(labels: &[(String, String)]) -> Option<&str> {
    let mut previous = "";
    for (name, _) in labels {
        if name == previous {
            return Some(name);
        }
        previous = name;
    }
    None
}

// Heap allocation for each retained `Arc<Exemplar>` node: the `Exemplar`
// struct plus the `ArcInner` strong/weak reference counts.
const ARC_EXEMPLAR_BYTES: usize = size_of::<Exemplar>() + 2 * size_of::<usize>();

struct Node {
    exemplar: Arc<Exemplar>,
    series: usize,
    hash: u64,
    previous: Option<usize>,
    next: Option<usize>,
    bytes: usize,
}

struct Ends {
    labels: SeriesLabels,
    oldest: usize,
    newest: usize,
    count: usize,
    bytes: usize,
    generation: u64,
    cached: Option<Arc<Vec<Exemplar>>>,
}

pub(crate) enum PreparedExemplars {
    Ready(Arc<Vec<ExemplarSeries>>),
    Pending(ExemplarSnapshotTask),
}

pub(crate) struct ExemplarSnapshotTask {
    replay_generation: u64,
    entries: Vec<ExemplarSnapshotEntry>,
}

enum ExemplarSnapshotEntry {
    Cached(ExemplarSeries),
    Pending {
        series_id: usize,
        series_generation: u64,
        labels: SeriesLabels,
        nodes: Vec<Arc<Exemplar>>,
    },
}

pub(crate) struct BuiltExemplars {
    replay_generation: u64,
    series: Arc<Vec<ExemplarSeries>>,
    built_series: Vec<(usize, u64, Arc<Vec<Exemplar>>)>,
}

impl BuiltExemplars {
    pub(crate) fn series(&self) -> &Arc<Vec<ExemplarSeries>> {
        &self.series
    }
}

impl ExemplarSnapshotTask {
    /// Materialize the uncached series exemplars outside the head lock.
    pub(crate) fn build(self) -> Result<BuiltExemplars> {
        let mut result = Vec::new();
        result
            .try_reserve_exact(self.entries.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        let mut built_series = Vec::new();
        for entry in self.entries {
            match entry {
                ExemplarSnapshotEntry::Cached(series) => result.push(series),
                ExemplarSnapshotEntry::Pending {
                    series_id,
                    series_generation,
                    labels,
                    nodes,
                } => {
                    let mut exemplars = Vec::new();
                    exemplars
                        .try_reserve_exact(nodes.len())
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    for node in nodes {
                        exemplars.push((*node).clone());
                    }
                    let exemplars = Arc::new(exemplars);
                    built_series
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    built_series.push((series_id, series_generation, Arc::clone(&exemplars)));
                    result.push(ExemplarSeries { labels, exemplars });
                }
            }
        }
        Ok(BuiltExemplars {
            replay_generation: self.replay_generation,
            series: Arc::new(result),
            built_series,
        })
    }
}

pub(crate) struct PreparedResize {
    new_capacity: usize,
    old_capacity: usize,
    new_table_bytes: usize,
    old_table_bytes: usize,
    new_slots: Vec<Option<Node>>,
    remap: Vec<Option<usize>>,
    new_series: Option<Vec<Option<Ends>>>,
}

pub(crate) struct ExemplarReplay {
    slots: Vec<Option<Node>>,
    next: usize,
    index: BTreeMap<SeriesLabels, usize>,
    series: Vec<Option<Ends>>,
    free_series: Vec<usize>,
    table_bytes: usize,
    window: i64,
    replay_generation: u64,
    next_series_generation: u64,
}

impl ExemplarReplay {
    pub(crate) fn new(workspace: &mut Workspace<'_>) -> Result<Self> {
        let capacity = workspace.options.max_exemplars;
        let mut table_bytes = 0;
        if capacity != 0 {
            table_bytes = capacity
                .checked_mul(size_of::<Option<Node>>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            workspace.charge(table_bytes)?;
        }
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(capacity)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        slots.resize_with(capacity, || None);
        Ok(Self {
            slots,
            next: 0,
            index: BTreeMap::new(),
            series: Vec::new(),
            free_series: Vec::new(),
            table_bytes,
            window: workspace.options.exemplar_out_of_order_window_ms.max(0),
            replay_generation: 0,
            next_series_generation: 0,
        })
    }

    fn node(&self, index: usize) -> &Node {
        self.slots[index].as_ref().expect("linked exemplar")
    }
    fn node_mut(&mut self, index: usize) -> &mut Node {
        self.slots[index].as_mut().expect("linked exemplar")
    }
    fn ends(&self, series: usize) -> &Ends {
        self.series[series].as_ref().expect("indexed exemplar")
    }
    fn ends_mut(&mut self, series: usize) -> &mut Ends {
        self.series[series].as_mut().expect("indexed exemplar")
    }

    pub(crate) fn set_window(&mut self, window: i64) {
        self.window = window.max(0);
    }

    fn evict_slot_for_resize(&mut self, idx: usize, workspace: &mut Workspace<'_>) {
        if let Some(old) = self.slots[idx].take() {
            workspace.used -= old.bytes;
            if let Some(prev) = old.previous {
                self.node_mut(prev).next = old.next;
            }
            if let Some(nxt) = old.next {
                self.node_mut(nxt).previous = old.previous;
            }
            if old.previous.is_none() && old.next.is_none() {
                let ends = self.series[old.series].take().expect("indexed exemplar");
                self.index.remove(&ends.labels).expect("indexed exemplar");
                workspace.used -= ends.bytes;
            } else {
                self.next_series_generation += 1;
                let generation = self.next_series_generation;
                let ends = self.ends_mut(old.series);
                if old.previous.is_none() {
                    ends.oldest = old.next.expect("remaining exemplar");
                }
                if old.next.is_none() {
                    ends.newest = old.previous.expect("remaining exemplar");
                }
                ends.count -= 1;
                ends.generation = generation;
                ends.cached = None;
            }
        }
    }

    /// Prepare buffers and check resource limits for resizing the circular
    /// buffer to `new_capacity` without mutating any state.
    pub(crate) fn prepare_resize(
        &self,
        new_capacity: usize,
        workspace: &Workspace<'_>,
    ) -> Result<PreparedResize> {
        let old_capacity = self.slots.len();
        let old_table_bytes = self.table_bytes;
        let mut new_slots = Vec::new();
        let mut remap = Vec::new();
        let mut new_series = None;
        let new_table_bytes = if new_capacity == old_capacity {
            old_table_bytes
        } else if new_capacity == 0 {
            new_series = Some(Vec::new());
            0
        } else {
            new_slots
                .try_reserve_exact(new_capacity)
                .map_err(|_| ErrorKind::AllocationFailed)?;
            let new_slot_bytes = new_slots
                .capacity()
                .checked_mul(size_of::<Option<Node>>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            if old_capacity > 0 {
                remap
                    .try_reserve_exact(old_capacity)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                remap.resize(old_capacity, None);
            }
            if new_capacity < old_capacity {
                let surviving_cap = self.index.len().min(new_capacity);
                let mut compacted = Vec::new();
                compacted
                    .try_reserve_exact(surviving_cap)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                let new_series_bytes = compacted
                    .capacity()
                    .checked_mul(size_of::<Option<Ends>>())
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
                new_series = Some(compacted);
                new_slot_bytes
                    .checked_add(new_series_bytes)
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?
            } else {
                let old_slot_bytes = self.slots.capacity() * size_of::<Option<Node>>();
                let retained_other = old_table_bytes - old_slot_bytes;
                retained_other
                    .checked_add(new_slot_bytes)
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?
            }
        };
        if new_table_bytes > old_table_bytes {
            workspace.check()?;
            let limit = workspace.options.max_head_bytes.unwrap_or(usize::MAX);
            workspace
                .used
                .checked_add(new_table_bytes - old_table_bytes)
                .filter(|used| *used <= limit)
                .ok_or_else(|| {
                    crate::Error::from(ErrorKind::LimitExceeded {
                        resource: "head bytes",
                        limit,
                    })
                })?;
        }
        Ok(PreparedResize {
            new_capacity,
            old_capacity,
            new_table_bytes,
            old_table_bytes,
            new_slots,
            remap,
            new_series,
        })
    }

    /// Apply a resize prepared by [`Self::prepare_resize`], infallibly.
    pub(crate) fn apply_resize(&mut self, prepared: PreparedResize, workspace: &mut Workspace<'_>) {
        let PreparedResize {
            new_capacity,
            old_capacity,
            new_table_bytes,
            old_table_bytes,
            mut new_slots,
            mut remap,
            new_series,
        } = prepared;
        debug_assert_eq!(old_capacity, self.slots.len());
        debug_assert_eq!(old_table_bytes, self.table_bytes);
        if new_capacity == old_capacity {
            return;
        }
        self.replay_generation += 1;
        if new_table_bytes > old_table_bytes {
            workspace.used += new_table_bytes - old_table_bytes;
        } else {
            workspace.used -= old_table_bytes - new_table_bytes;
        }
        self.table_bytes = new_table_bytes;
        if new_capacity == 0 {
            for idx in 0..old_capacity {
                self.evict_slot_for_resize(idx, workspace);
            }
            self.slots = new_slots;
            self.series = Vec::new();
            self.free_series = Vec::new();
            self.next = 0;
            debug_assert!(self.index.is_empty());
            return;
        }
        let occupied = self.slots.iter().filter(|slot| slot.is_some()).count();
        let mut to_drop = occupied.saturating_sub(new_capacity);
        let mut migrated = 0usize;
        for offset in 0..old_capacity {
            let idx = (self.next + offset) % old_capacity;
            if self.slots[idx].is_none() {
                continue;
            }
            if to_drop > 0 {
                self.evict_slot_for_resize(idx, workspace);
                to_drop -= 1;
            } else {
                remap[idx] = Some(migrated);
                migrated += 1;
            }
        }
        for offset in 0..old_capacity {
            let idx = (self.next + offset) % old_capacity;
            if let Some(mut node) = self.slots[idx].take() {
                node.previous = node
                    .previous
                    .map(|prev| remap[prev].expect("kept exemplar predecessor"));
                node.next = node
                    .next
                    .map(|next| remap[next].expect("kept exemplar successor"));
                new_slots.push(Some(node));
            }
        }
        debug_assert_eq!(new_slots.len(), migrated);
        new_slots.resize_with(new_capacity, || None);
        if let Some(mut compacted) = new_series {
            for series_id in self.index.values_mut() {
                let mut ends = self.series[*series_id].take().expect("indexed exemplar");
                ends.oldest = remap[ends.oldest].expect("kept oldest exemplar");
                ends.newest = remap[ends.newest].expect("kept newest exemplar");
                let new_id = compacted.len();
                let mut cursor = Some(ends.oldest);
                while let Some(slot_idx) = cursor {
                    let node = new_slots[slot_idx].as_mut().expect("linked exemplar");
                    node.series = new_id;
                    cursor = node.next;
                }
                compacted.push(Some(ends));
                *series_id = new_id;
            }
            self.series = compacted;
            self.free_series = Vec::new();
        } else {
            for &series_id in self.index.values() {
                let ends = self.series[series_id].as_mut().expect("indexed exemplar");
                ends.oldest = remap[ends.oldest].expect("kept oldest exemplar");
                ends.newest = remap[ends.newest].expect("kept newest exemplar");
            }
        }
        self.slots = new_slots;
        self.next = migrated % new_capacity;
        debug_assert_eq!(
            self.table_bytes,
            self.slots.capacity() * size_of::<Option<Node>>()
                + self.series.capacity() * size_of::<Option<Ends>>()
                + self.free_series.capacity() * size_of::<usize>()
        );
    }

    /// Resize the circular buffer to `new_capacity`, keeping the newest
    /// exemplars in ingestion order and trimming older ones when shrinking,
    /// like Go `CircularExemplarStorage.Resize`.
    #[cfg(test)]
    pub(crate) fn resize(
        &mut self,
        new_capacity: usize,
        workspace: &mut Workspace<'_>,
    ) -> Result<()> {
        let prepared = self.prepare_resize(new_capacity, workspace)?;
        self.apply_resize(prepared, workspace);
        Ok(())
    }

    fn predecessor(
        &self,
        newest: usize,
        timestamp: i64,
        workspace: &Workspace<'_>,
    ) -> Result<Option<usize>> {
        let mut cursor = Some(newest);
        while let Some(index) = cursor {
            workspace.check()?;
            let node = self.node(index);
            if node.exemplar.timestamp <= timestamp {
                return Ok(cursor);
            }
            cursor = node.previous;
        }
        Ok(None)
    }

    /// Returns true for accepted inserts and duplicate no-ops, like Go AddExemplar.
    ///
    /// `has_timestamp` is the appended exemplar's flag; WAL replay passes false.
    pub(crate) fn add(
        &mut self,
        labels: &SeriesLabels,
        entry: WalExemplar,
        has_timestamp: bool,
        workspace: &mut Workspace<'_>,
    ) -> Result<bool> {
        workspace.check()?;
        if self.slots.is_empty()
            || duplicate_label_name(&entry.labels).is_some()
            || entry
                .labels
                .iter()
                .map(|(n, v)| n.chars().count() + v.chars().count())
                .sum::<usize>()
                > 128
        {
            return Ok(false);
        }
        let hash = label_hash(&entry.labels);
        let existing = self.index.get(labels).copied();
        let (mut previous, mut next) = if let Some(series_id) = existing {
            let ends = self.ends(series_id);
            let newest = self.node(ends.newest);
            if equals(&newest.exemplar, &entry, has_timestamp) {
                return Ok(true);
            }
            let time = newest.exemplar.timestamp;
            if (entry.timestamp < time && entry.timestamp <= time.wrapping_sub(self.window))
                || (entry.timestamp == time
                    && (entry.value < newest.exemplar.value
                        || (entry.value == newest.exemplar.value && hash < newest.hash)))
            {
                return Ok(false);
            }
            if entry.timestamp >= time {
                (Some(ends.newest), None)
            } else if entry.timestamp < self.node(ends.oldest).exemplar.timestamp {
                (None, Some(ends.oldest))
            } else {
                let pred = self.predecessor(ends.newest, entry.timestamp, workspace)?;
                if pred.is_some_and(|i| self.node(i).exemplar.timestamp == entry.timestamp) {
                    return Ok(true);
                }
                let next = pred.map_or(Some(ends.oldest), |i| self.node(i).next);
                (pred, next)
            }
        } else {
            (None, None)
        };
        // Ingestion-order eviction is independent of each series's timestamp list.
        let mut evicted_own_last = false;
        let mut reused_series = None;
        if let Some(old) = self.slots[self.next].take() {
            workspace.used -= old.bytes;
            if let Some(prev) = old.previous {
                self.node_mut(prev).next = old.next;
            }
            if let Some(nxt) = old.next {
                self.node_mut(nxt).previous = old.previous;
            }
            if previous == Some(self.next) {
                previous = old.previous;
            }
            if next == Some(self.next) {
                next = old.next;
            }
            if old.previous.is_none() && old.next.is_none() {
                if existing == Some(old.series) {
                    // The same series receives the incoming exemplar below, so
                    // keep its index entry instead of removing and re-inserting.
                    self.next_series_generation += 1;
                    let generation = self.next_series_generation;
                    let ends = self.ends_mut(old.series);
                    ends.count = 0;
                    ends.generation = generation;
                    ends.cached = None;
                    evicted_own_last = true;
                } else {
                    let ends = self.series[old.series].take().expect("indexed exemplar");
                    self.index.remove(&ends.labels).expect("indexed exemplar");
                    workspace.used -= ends.bytes;
                    if existing.is_none() {
                        // Reuse the freed slot directly for the incoming new series.
                        reused_series = Some(old.series);
                    } else {
                        reserve_table(
                            &mut self.free_series,
                            self.slots.len(),
                            &mut self.table_bytes,
                            workspace,
                        )?;
                        self.free_series.push(old.series);
                    }
                }
            } else {
                self.next_series_generation += 1;
                let generation = self.next_series_generation;
                let ends = self.ends_mut(old.series);
                if old.previous.is_none() {
                    ends.oldest = old.next.expect("remaining exemplar");
                }
                if old.next.is_none() {
                    ends.newest = old.previous.expect("remaining exemplar");
                }
                ends.count -= 1;
                ends.generation = generation;
                ends.cached = None;
            }
        }
        let bytes = match label_bytes(&entry.labels)
            .and_then(|bytes| {
                bytes
                    .checked_add(ARC_EXEMPLAR_BYTES)
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
            })
            .and_then(|bytes| {
                workspace.charge(bytes)?;
                Ok(bytes)
            }) {
            Ok(bytes) => bytes,
            Err(error) => {
                if evicted_own_last {
                    let series_id = existing.expect("evicted own series");
                    let ends = self.series[series_id].take().expect("indexed exemplar");
                    self.index.remove(&ends.labels);
                    if self.free_series.len() < self.free_series.capacity() {
                        self.free_series.push(series_id);
                    }
                    workspace.used -= ends.bytes;
                } else if let Some(series_id) = reused_series
                    && self.free_series.len() < self.free_series.capacity()
                {
                    self.free_series.push(series_id);
                }
                return Err(error);
            }
        };
        let series_id = if let Some(series_id) = existing {
            series_id
        } else {
            let series_bytes = match slice_bytes(labels)
                .and_then(|bytes| {
                    bytes
                        .checked_add(128 + size_of::<Labels>())
                        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
                })
                .and_then(|bytes| {
                    workspace.charge(bytes)?;
                    Ok(bytes)
                }) {
                Ok(bytes) => bytes,
                Err(error) => {
                    workspace.used -= bytes;
                    if let Some(series_id) = reused_series
                        && self.free_series.len() < self.free_series.capacity()
                    {
                        self.free_series.push(series_id);
                    }
                    return Err(error);
                }
            };
            let series_id = if let Some(id) = reused_series.or_else(|| self.free_series.pop()) {
                id
            } else {
                if let Err(error) = reserve_table(
                    &mut self.series,
                    self.slots.len(),
                    &mut self.table_bytes,
                    workspace,
                ) {
                    workspace.used -= bytes + series_bytes;
                    return Err(error);
                }
                let id = self.series.len();
                self.series.push(None);
                id
            };
            let labels = Arc::clone(labels);
            self.next_series_generation += 1;
            self.series[series_id] = Some(Ends {
                labels: Arc::clone(&labels),
                oldest: self.next,
                newest: self.next,
                count: 0,
                bytes: series_bytes,
                generation: self.next_series_generation,
                cached: None,
            });
            self.index.insert(labels, series_id);
            series_id
        };
        if let Some(previous) = previous {
            self.node_mut(previous).next = Some(self.next);
        }
        if let Some(next) = next {
            self.node_mut(next).previous = Some(self.next);
        }
        let slot = self.next;
        self.next_series_generation += 1;
        let generation = self.next_series_generation;
        let ends = self.ends_mut(series_id);
        if previous.is_none() {
            ends.oldest = slot;
        }
        if next.is_none() {
            ends.newest = slot;
        }
        ends.count += 1;
        ends.generation = generation;
        ends.cached = None;
        self.slots[self.next] = Some(Node {
            exemplar: Arc::new(Exemplar {
                labels: entry.labels,
                timestamp: entry.timestamp,
                value: entry.value,
                has_timestamp,
            }),
            series: series_id,
            hash,
            previous,
            next,
            bytes,
        });
        self.next = (self.next + 1) % self.slots.len();
        Ok(true)
    }

    /// Check an exemplar against retained state like Go `ValidateExemplar`.
    ///
    /// Disabled storage accepts everything, as Go's appender does. Duplicates of
    /// the newest exemplar are reported so callers can ignore them.
    pub(crate) fn validate(
        &self,
        labels: &[(String, String)],
        entry: &WalExemplar,
        has_timestamp: bool,
    ) -> Result<()> {
        if self.slots.is_empty() {
            return Ok(());
        }
        if let Some(name) = duplicate_label_name(&entry.labels) {
            return Err(ErrorKind::DuplicateLabelName(name.to_owned()).into());
        }
        let length: usize = entry
            .labels
            .iter()
            .map(|(n, v)| n.chars().count() + v.chars().count())
            .sum();
        if length > 128 {
            return Err(ErrorKind::ExemplarLabelsTooLong.into());
        }
        let Some(&series_id) = self.index.get(labels) else {
            return Ok(());
        };
        let ends = self.ends(series_id);
        let newest = self.node(ends.newest);
        if equals(&newest.exemplar, entry, has_timestamp) {
            return Err(ErrorKind::DuplicateExemplar.into());
        }
        let time = newest.exemplar.timestamp;
        let hash = label_hash(&entry.labels);
        if (entry.timestamp < time && entry.timestamp <= time.wrapping_sub(self.window))
            || (entry.timestamp == time
                && (entry.value < newest.exemplar.value
                    || (entry.value == newest.exemplar.value && hash < newest.hash)))
        {
            return Err(ErrorKind::OutOfOrderExemplar.into());
        }
        Ok(())
    }

    /// Capture a lock-light snapshot task for views: unchanged series reuse
    /// their cached `Arc<Vec<Exemplar>>`, and changed series clone only
    /// `Arc<Exemplar>` pointers under the lock so label-string clones run
    /// outside it.
    pub(crate) fn prepare_collect(&self) -> Result<PreparedExemplars> {
        if self.index.is_empty() {
            return Ok(PreparedExemplars::Ready(Arc::new(Vec::new())));
        }
        let mut ready = Vec::new();
        let mut entries: Option<Vec<ExemplarSnapshotEntry>> = None;
        for &series_id in self.index.values() {
            let ends = self.ends(series_id);
            if let Some(cached) = &ends.cached {
                let series = ExemplarSeries {
                    labels: Arc::clone(&ends.labels),
                    exemplars: Arc::clone(cached),
                };
                if let Some(entries) = &mut entries {
                    entries.push(ExemplarSnapshotEntry::Cached(series));
                } else {
                    if ready.is_empty() {
                        ready
                            .try_reserve_exact(self.index.len())
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                    }
                    ready.push(series);
                }
                continue;
            }
            let entries = match &mut entries {
                Some(entries) => entries,
                None => {
                    let mut promoted = Vec::new();
                    promoted
                        .try_reserve_exact(self.index.len())
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    for series in std::mem::take(&mut ready) {
                        promoted.push(ExemplarSnapshotEntry::Cached(series));
                    }
                    entries.insert(promoted)
                }
            };
            let mut nodes = Vec::new();
            nodes
                .try_reserve_exact(ends.count)
                .map_err(|_| ErrorKind::AllocationFailed)?;
            let mut cursor = Some(ends.oldest);
            while let Some(index) = cursor {
                let node = self.node(index);
                cursor = node.next;
                nodes.push(Arc::clone(&node.exemplar));
            }
            entries.push(ExemplarSnapshotEntry::Pending {
                series_id,
                series_generation: ends.generation,
                labels: Arc::clone(&ends.labels),
                nodes,
            });
        }
        Ok(match entries {
            Some(entries) => PreparedExemplars::Pending(ExemplarSnapshotTask {
                replay_generation: self.replay_generation,
                entries,
            }),
            None => PreparedExemplars::Ready(Arc::new(ready)),
        })
    }

    /// Cache per-series exemplar slices built outside the lock for series that
    /// have not changed since [`Self::prepare_collect`].
    pub(crate) fn apply_collect(&mut self, built: &BuiltExemplars) {
        if self.replay_generation != built.replay_generation {
            return;
        }
        for (series_id, series_generation, exemplars) in &built.built_series {
            if let Some(Some(ends)) = self.series.get_mut(*series_id)
                && ends.generation == *series_generation
                && ends.cached.is_none()
            {
                ends.cached = Some(Arc::clone(exemplars));
            }
        }
    }

    /// Copy the retained exemplars in the form [`Self::finish`] returns,
    /// leaving this store unchanged for later additions.
    pub(crate) fn collect(&self) -> Result<Arc<Vec<ExemplarSeries>>> {
        match self.prepare_collect()? {
            PreparedExemplars::Ready(series) => Ok(series),
            PreparedExemplars::Pending(task) => Ok(task.build()?.series),
        }
    }

    /// Iterate retained exemplars from oldest to newest ingestion order, like
    /// Go's `CircularExemplarStorage.IterateExemplars`.
    pub(crate) fn iter_ingestion_order(&self) -> impl Iterator<Item = (&SeriesLabels, &Exemplar)> {
        let len = self.slots.len();
        let start = self.next;
        (0..len).filter_map(move |offset| {
            let idx = (start + offset) % len;
            self.slots[idx]
                .as_ref()
                .map(|node| (&self.ends(node.series).labels, &*node.exemplar))
        })
    }

    /// Check whether replaying all included retained exemplars into a fresh
    /// exemplar ring with `capacity` and `window` (and `has_timestamp = false`,
    /// as `chunk_snapshot::load` does) would accept and retain every exemplar
    /// without rejecting or collapsing any distinct retained exemplar as a
    /// duplicate no-op.
    ///
    /// Uses fallible allocation (`try_reserve`) for all scratch structures and
    /// returns `false` without allocating an error if a scratch allocation
    /// fails so shutdown never aborts under tight address-space limits.
    pub(crate) fn compatible_with_replay(
        &self,
        capacity: usize,
        window: i64,
        mut include: impl FnMut(&SeriesLabels) -> bool,
    ) -> bool {
        if capacity == 0 || self.slots.is_empty() {
            return true;
        }
        let window = window.max(0);
        let len = self.slots.len();
        let mut eligible = 0usize;
        for offset in 0..len {
            let idx = (self.next + offset) % len;
            if let Some(node) = &self.slots[idx]
                && include(&self.ends(node.series).labels)
            {
                eligible += 1;
                if eligible > capacity {
                    break;
                }
            }
        }
        if eligible == 0 {
            return true;
        }

        // Fast path: when `eligible <= capacity`, replaying into a fresh ring
        // never evicts an occupied slot, so each series's acceptance depends
        // solely on its current newest exemplar (zero ring allocation, one
        // map entry per series).
        if eligible <= capacity {
            let mut newest_by_series: std::collections::HashMap<usize, usize> =
                std::collections::HashMap::new();
            for offset in 0..len {
                let idx = (self.next + offset) % len;
                let Some(entry) = &self.slots[idx] else {
                    continue;
                };
                if !include(&self.ends(entry.series).labels) {
                    continue;
                }
                if duplicate_label_name(&entry.exemplar.labels).is_some()
                    || entry
                        .exemplar
                        .labels
                        .iter()
                        .map(|(n, v)| n.chars().count() + v.chars().count())
                        .sum::<usize>()
                        > 128
                {
                    return false;
                }
                if let Some(newest_idx) = newest_by_series.get_mut(&entry.series) {
                    let newest = self.node(*newest_idx);
                    if newest.exemplar.labels == entry.exemplar.labels
                        && newest.exemplar.value == entry.exemplar.value
                    {
                        // Replay runs with `has_timestamp = false`, so Go's
                        // `Exemplar.Equals` would treat this distinct retained
                        // exemplar as a duplicate no-op and drop it.
                        return false;
                    }
                    let time = newest.exemplar.timestamp;
                    if (entry.exemplar.timestamp < time
                        && entry.exemplar.timestamp <= time.wrapping_sub(window))
                        || (entry.exemplar.timestamp == time
                            && (entry.exemplar.value < newest.exemplar.value
                                || (entry.exemplar.value == newest.exemplar.value
                                    && entry.hash < newest.hash)))
                    {
                        return false;
                    }
                    if entry.exemplar.timestamp >= time {
                        *newest_idx = idx;
                    }
                } else {
                    if newest_by_series.try_reserve(1).is_err() {
                        return false;
                    }
                    newest_by_series.insert(entry.series, idx);
                }
            }
            return true;
        }

        // Eviction path (`eligible > capacity`): simulate the exact circular
        // buffer of size `capacity` referencing `self.slots` via slot indices.
        struct CheckNode {
            source: usize,
            previous: Option<usize>,
            next: Option<usize>,
        }
        struct CheckEnds {
            oldest: usize,
            newest: usize,
            count: usize,
        }
        let mut slots: Vec<Option<CheckNode>> = Vec::new();
        if slots.try_reserve_exact(capacity).is_err() {
            return false;
        }
        slots.resize_with(capacity, || None);
        let mut index: std::collections::HashMap<usize, CheckEnds> =
            std::collections::HashMap::new();
        let mut next_slot = 0usize;

        for offset in 0..len {
            let idx = (self.next + offset) % len;
            let Some(entry) = &self.slots[idx] else {
                continue;
            };
            if !include(&self.ends(entry.series).labels) {
                continue;
            }
            if duplicate_label_name(&entry.exemplar.labels).is_some()
                || entry
                    .exemplar
                    .labels
                    .iter()
                    .map(|(n, v)| n.chars().count() + v.chars().count())
                    .sum::<usize>()
                    > 128
            {
                return false;
            }
            if let Some(ends) = index.get(&entry.series) {
                let newest = self.node(slots[ends.newest].as_ref().expect("newest").source);
                if newest.exemplar.labels == entry.exemplar.labels
                    && newest.exemplar.value == entry.exemplar.value
                {
                    return false;
                }
                let time = newest.exemplar.timestamp;
                if (entry.exemplar.timestamp < time
                    && entry.exemplar.timestamp <= time.wrapping_sub(window))
                    || (entry.exemplar.timestamp == time
                        && (entry.exemplar.value < newest.exemplar.value
                            || (entry.exemplar.value == newest.exemplar.value
                                && entry.hash < newest.hash)))
                {
                    return false;
                }
                let oldest = self.node(slots[ends.oldest].as_ref().expect("oldest").source);
                if entry.exemplar.timestamp < time
                    && entry.exemplar.timestamp >= oldest.exemplar.timestamp
                {
                    let mut cursor = Some(ends.newest);
                    let mut found_same_ts = false;
                    while let Some(c) = cursor {
                        let cnode = slots[c].as_ref().expect("linked");
                        let ts = self.node(cnode.source).exemplar.timestamp;
                        if ts <= entry.exemplar.timestamp {
                            found_same_ts = ts == entry.exemplar.timestamp;
                            break;
                        }
                        cursor = cnode.previous;
                    }
                    if found_same_ts {
                        return false;
                    }
                }
            }
            if let Some(evicted) = slots[next_slot].take() {
                let evicted_series = self.node(evicted.source).series;
                if let Some(prev) = evicted.previous {
                    slots[prev].as_mut().expect("prev").next = evicted.next;
                }
                if let Some(nxt) = evicted.next {
                    slots[nxt].as_mut().expect("next").previous = evicted.previous;
                }
                let empty = if let Some(ends) = index.get_mut(&evicted_series) {
                    ends.count -= 1;
                    if ends.oldest == next_slot {
                        ends.oldest = evicted.next.unwrap_or(0);
                    }
                    if ends.newest == next_slot {
                        ends.newest = evicted.previous.unwrap_or(0);
                    }
                    ends.count == 0
                } else {
                    false
                };
                if empty {
                    index.remove(&evicted_series);
                }
            }
            let (previous, next) = if let Some(ends) = index.get(&entry.series) {
                let oldest_ts = self
                    .node(slots[ends.oldest].as_ref().expect("oldest").source)
                    .exemplar
                    .timestamp;
                let previous = if entry.exemplar.timestamp < oldest_ts {
                    None
                } else {
                    let mut cursor = Some(ends.newest);
                    let mut prev = None;
                    while let Some(c) = cursor {
                        let cnode = slots[c].as_ref().expect("linked");
                        if self.node(cnode.source).exemplar.timestamp <= entry.exemplar.timestamp {
                            prev = Some(c);
                            break;
                        }
                        cursor = cnode.previous;
                    }
                    prev
                };
                let next = match previous {
                    Some(prev) => slots[prev].as_ref().expect("prev").next,
                    None => Some(ends.oldest),
                };
                (previous, next)
            } else {
                (None, None)
            };
            if let Some(prev) = previous {
                slots[prev].as_mut().expect("prev").next = Some(next_slot);
            }
            if let Some(nxt) = next {
                slots[nxt].as_mut().expect("next").previous = Some(next_slot);
            }
            if let Some(ends) = index.get_mut(&entry.series) {
                if previous.is_none() {
                    ends.oldest = next_slot;
                }
                if next.is_none() {
                    ends.newest = next_slot;
                }
                ends.count += 1;
            } else {
                if index.try_reserve(1).is_err() {
                    return false;
                }
                index.insert(
                    entry.series,
                    CheckEnds {
                        oldest: next_slot,
                        newest: next_slot,
                        count: 1,
                    },
                );
            }
            slots[next_slot] = Some(CheckNode {
                source: idx,
                previous,
                next,
            });
            next_slot = (next_slot + 1) % capacity;
        }
        true
    }

    pub(crate) fn finish(mut self, workspace: &mut Workspace<'_>) -> Result<Vec<ExemplarSeries>> {
        let mut result = Vec::new();
        workspace.charge(
            self.index
                .len()
                .checked_mul(size_of::<ExemplarSeries>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        result
            .try_reserve_exact(self.index.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        for (_, series_id) in self.index {
            let ends = self.series[series_id].take().expect("indexed exemplar");
            workspace.charge(
                ends.count
                    .checked_mul(size_of::<Exemplar>())
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
            )?;
            let mut exemplars = Vec::new();
            exemplars
                .try_reserve_exact(ends.count)
                .map_err(|_| ErrorKind::AllocationFailed)?;
            let mut cursor = Some(ends.oldest);
            while let Some(index) = cursor {
                workspace.check()?;
                let node = self.slots[index].take().expect("linked exemplar");
                cursor = node.next;
                exemplars.push(Arc::try_unwrap(node.exemplar).unwrap_or_else(|arc| (*arc).clone()));
                // The `Arc<Exemplar>` allocation is gone; its label strings
                // moved into `exemplars`, whose `Exemplar` slots were charged above.
                workspace.used -= ARC_EXEMPLAR_BYTES;
            }
            result.push(ExemplarSeries {
                labels: ends.labels,
                exemplars: Arc::new(exemplars),
            });
            // The index entry is gone; its labels are shared with the output.
            workspace.used -= ends.bytes;
        }
        workspace.used -= self.table_bytes;
        Ok(result)
    }
}

fn reserve_table<T>(
    values: &mut Vec<T>,
    cap_limit: usize,
    table_bytes: &mut usize,
    workspace: &mut Workspace<'_>,
) -> Result<()> {
    workspace.check()?;
    if values.len() == values.capacity() {
        let additional = values
            .capacity()
            .max(4)
            .min(cap_limit.saturating_sub(values.capacity()))
            .max(1);
        let bytes = additional
            .checked_mul(size_of::<T>())
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
        workspace.charge(bytes)?;
        if values.try_reserve_exact(additional).is_err() {
            workspace.used -= bytes;
            return Err(ErrorKind::AllocationFailed.into());
        }
        *table_bytes += bytes;
    }
    Ok(())
}

fn label_bytes(labels: &Labels) -> Result<usize> {
    labels.iter().try_fold(
        labels
            .capacity()
            .checked_mul(size_of::<(String, String)>())
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        |total, (name, value)| {
            total
                .checked_add(name.capacity())
                .and_then(|n| n.checked_add(value.capacity()))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
        },
    )
}

fn slice_bytes(labels: &[(String, String)]) -> Result<usize> {
    labels.iter().try_fold(
        labels
            .len()
            .checked_mul(size_of::<(String, String)>())
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        |total, (name, value)| {
            total
                .checked_add(name.len())
                .and_then(|n| n.checked_add(value.len()))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
        },
    )
}

// Go's default stringlabels build hashes length-prefixed strings, not StableHash.
fn label_hash(labels: &[(String, String)]) -> u64 {
    let mut hash = twox_hash::XxHash64::with_seed(0);
    for (name, value) in labels {
        for value in [name, value] {
            let length = value.len();
            if length < 255 {
                hash.write(&[length as u8]);
            } else {
                hash.write(&[255, length as u8, (length >> 8) as u8, (length >> 16) as u8]);
            }
            hash.write(value.as_bytes());
        }
    }
    hash.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CancellationToken, ReplayOptions};

    #[test]
    fn eviction_releases_payload_and_series_accounting() -> Result<()> {
        let options = ReplayOptions {
            max_exemplars: 2,
            max_head_bytes: Some(8192),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        let mut steady = 0;
        for i in 0..10_000 {
            let labels: SeriesLabels = vec![("series".to_owned(), format!("{:02}", i % 16))].into();
            assert!(replay.add(
                &labels,
                WalExemplar {
                    reference: 0,
                    timestamp: i,
                    value: i as f64,
                    labels: vec![("trace".into(), "constant".into())]
                },
                false,
                &mut workspace
            )?);
            if i == 1 {
                steady = workspace.used;
            }
            if i > 1 {
                assert_eq!(workspace.used, steady);
            }
        }
        let series = replay.finish(&mut workspace)?;
        assert_eq!(series.len(), 2);
        assert_eq!(series.iter().map(|s| s.exemplars.len()).sum::<usize>(), 2);
        Ok(())
    }

    #[test]
    fn finish_releases_index_entries() -> Result<()> {
        let options = ReplayOptions {
            max_exemplars: 4,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        for i in 0..3 {
            let labels: SeriesLabels = vec![("series".to_owned(), format!("{}", i % 2))].into();
            assert!(replay.add(
                &labels,
                WalExemplar {
                    reference: 0,
                    timestamp: i,
                    value: i as f64,
                    labels: vec![("trace".into(), "constant".into())]
                },
                false,
                &mut workspace
            )?);
        }
        let entries = replay
            .index
            .values()
            .map(|&id| replay.ends(id).bytes)
            .sum::<usize>();
        assert!(entries > 0);
        let tables = replay.table_bytes;
        let output = 2 * size_of::<ExemplarSeries>() + 3 * size_of::<Exemplar>();
        let before = workspace.used;
        let series = replay.finish(&mut workspace)?;
        assert_eq!(series.len(), 2);
        assert_eq!(
            workspace.used,
            before + output - tables - entries - 3 * ARC_EXEMPLAR_BYTES
        );
        Ok(())
    }

    #[test]
    fn replay_checks_cancellation_before_mutation() -> Result<()> {
        let token = CancellationToken::new();
        let options = ReplayOptions {
            max_exemplars: 2,
            cancellation: token.clone(),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        token.cancel();
        assert!(matches!(
            (replay.add(
                &SeriesLabels::from([]),
                WalExemplar {
                    reference: 0,
                    timestamp: 0,
                    value: 0.0,
                    labels: Vec::new()
                },
                false,
                &mut workspace
            ))
            .as_ref()
            .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(replay.index.is_empty());
        Ok(())
    }

    #[test]
    fn ooo_insert_handles_evicting_predecessor_successor_and_own_last_node() -> Result<()> {
        let exemplar = |timestamp, value| WalExemplar {
            reference: 0,
            timestamp,
            value,
            labels: vec![("trace".into(), format!("{timestamp}-{value}"))],
        };
        let series: SeriesLabels = vec![("s".into(), "a".into())].into();
        let timestamps = |replay: &ExemplarReplay| -> Vec<i64> {
            replay
                .collect()
                .unwrap()
                .iter()
                .flat_map(|s| s.exemplars.iter().map(|e| e.timestamp))
                .collect()
        };

        // Capacity 2: slot 0 holds t=10 (oldest), slot 1 holds t=30 (newest).
        // Inserting t=20 finds predecessor=slot 0, next=slot 1, then evicts slot 0.
        let options = ReplayOptions {
            max_exemplars: 2,
            exemplar_out_of_order_window_ms: 100,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        assert!(replay.add(&series, exemplar(10, 1.0), false, &mut workspace)?);
        assert!(replay.add(&series, exemplar(30, 3.0), false, &mut workspace)?);
        // Duplicate OOO timestamp must be a no-op without evicting slot 0 (t=10).
        assert!(replay.add(&series, exemplar(10, 99.0), false, &mut workspace)?);
        assert_eq!(timestamps(&replay), [10, 30]);
        // Evicts predecessor (slot 0, t=10) while inserting t=20 before t=30.
        assert!(replay.add(&series, exemplar(20, 2.0), false, &mut workspace)?);
        assert_eq!(timestamps(&replay), [20, 30]);
        // Now slot 0 holds t=20, slot 1 holds t=30 (next=1).
        // Inserting t=25 finds predecessor=slot 0, next=slot 1, then evicts slot 1 (newest).
        assert!(replay.add(&series, exemplar(25, 2.5), false, &mut workspace)?);
        assert_eq!(timestamps(&replay), [20, 25]);
        // Now slot 0 holds t=20 (oldest, next=0), slot 1 holds t=25 (newest).
        // Inserting t=5 (< oldest) evicts slot 0 (next), leaving [5, 25].
        assert!(replay.add(&series, exemplar(5, 0.5), false, &mut workspace)?);
        assert_eq!(timestamps(&replay), [5, 25]);

        // Capacity 1: evicting the sole node of the same series keeps the series indexed
        // and maintains exact workspace accounting across in-order and OOO replacements.
        let options = ReplayOptions {
            max_exemplars: 1,
            exemplar_out_of_order_window_ms: 100,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        assert!(replay.add(&series, exemplar(50, 1.0), false, &mut workspace)?);
        let steady = workspace.used;
        assert!(replay.add(&series, exemplar(40, 2.0), false, &mut workspace)?);
        assert_eq!(timestamps(&replay), [40]);
        assert_eq!(workspace.used, steady);
        assert!(replay.add(&series, exemplar(60, 3.0), false, &mut workspace)?);
        assert_eq!(timestamps(&replay), [60]);
        assert_eq!(workspace.used, steady);
        Ok(())
    }

    #[test]
    fn series_churn_accounts_for_retained_slot_and_free_tables() -> Result<()> {
        let capacity = 256;
        let options = ReplayOptions {
            max_exemplars: capacity,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        let entry = |i: usize| WalExemplar {
            reference: 0,
            timestamp: i as i64,
            value: i as f64,
            labels: Vec::new(),
        };
        // Fill every slot with a distinct series, then replace all of them with one series.
        for i in 0..capacity {
            let labels: SeriesLabels = vec![("s".to_owned(), i.to_string())].into();
            assert!(replay.add(&labels, entry(i), false, &mut workspace)?);
        }
        let survivor: SeriesLabels = vec![("s".to_owned(), "0".to_owned())].into();
        for i in capacity..2 * capacity {
            assert!(replay.add(&survivor, entry(i), false, &mut workspace)?);
        }
        let retained_tables = replay.slots.capacity() * size_of::<Option<Node>>()
            + replay.series.capacity() * size_of::<Option<Ends>>()
            + replay.free_series.capacity() * size_of::<usize>();
        let entries: usize = replay.index.values().map(|&id| replay.ends(id).bytes).sum();
        assert_eq!(replay.table_bytes, retained_tables);
        assert!(workspace.used >= retained_tables + entries);
        let before_finish = workspace.used;
        let finished = replay.finish(&mut workspace)?;
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].exemplars.len(), capacity);
        // `finish` releases all table, index, and per-node Arc charges and
        // charges only the returned vectors.
        let output_charge = size_of::<ExemplarSeries>() + capacity * size_of::<Exemplar>();
        assert_eq!(
            workspace.used,
            before_finish - retained_tables - entries - capacity * ARC_EXEMPLAR_BYTES
                + output_charge
        );

        // A denied series-table reserve rolls back insertion charges so retry succeeds.
        let new_ring = || {
            let options = ReplayOptions {
                max_exemplars: 4,
                ..Default::default()
            };
            let mut ws = Workspace {
                options: std::borrow::Cow::Owned(options),
                used: 0,
            };
            let ring = ExemplarReplay::new(&mut ws).unwrap();
            (ws, ring)
        };
        let labels: SeriesLabels = vec![("s".to_owned(), "x".to_owned())].into();
        let exemplar = WalExemplar {
            reference: 1,
            timestamp: 1,
            value: 1.0,
            labels: vec![("trace".to_owned(), "a".to_owned())],
        };
        let (mut fresh_ws, mut fresh_ring) = new_ring();
        let initial = fresh_ws.used;
        assert!(fresh_ring.add(&labels, exemplar.clone(), false, &mut fresh_ws)?);
        let needed = fresh_ws.used - initial;
        let (mut limited_ws, mut ring) = new_ring();
        limited_ws.options.to_mut().max_head_bytes = Some(initial + needed - 1);
        assert!(matches!(
            ring.add(&labels, exemplar.clone(), false, &mut limited_ws)
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded { .. })
        ));
        assert_eq!(limited_ws.used, initial);
        assert!(ring.index.is_empty());
        assert!(ring.series.is_empty());
        limited_ws.options.to_mut().max_head_bytes = Some(initial + needed);
        assert!(ring.add(&labels, exemplar, false, &mut limited_ws)?);
        Ok(())
    }

    #[test]
    fn resize_trims_and_grows_without_losing_newest_exemplars() -> Result<()> {
        let options = ReplayOptions {
            max_exemplars: 4,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        let s1: SeriesLabels = Arc::from([("__name__".to_owned(), "a".to_owned())]);
        let s2: SeriesLabels = Arc::from([("__name__".to_owned(), "b".to_owned())]);
        let add_one = |replay: &mut ExemplarReplay,
                       labels: &SeriesLabels,
                       ts: i64,
                       val: f64,
                       ws: &mut Workspace<'_>| {
            replay.add(
                labels,
                WalExemplar {
                    reference: 1,
                    timestamp: ts,
                    value: val,
                    labels: vec![("t".to_owned(), ts.to_string())],
                },
                true,
                ws,
            )
        };
        assert!(add_one(&mut replay, &s1, 10, 1.0, &mut workspace)?);
        assert!(add_one(&mut replay, &s2, 20, 2.0, &mut workspace)?);
        assert!(add_one(&mut replay, &s1, 30, 3.0, &mut workspace)?);
        assert!(add_one(&mut replay, &s2, 40, 4.0, &mut workspace)?);
        // Add a 5th exemplar so the ring wraps around (evicting s1@10).
        assert!(add_one(&mut replay, &s2, 50, 5.0, &mut workspace)?);
        // Shrink from 4 to 3: drops oldest remaining (s2@20), keeps s1@30, s2@40, s2@50.
        replay.resize(3, &mut workspace)?;
        let collected = replay.collect()?;
        assert_eq!(collected.len(), 2);
        assert_eq!(
            collected[0]
                .exemplars
                .iter()
                .map(|e| e.timestamp)
                .collect::<Vec<_>>(),
            vec![30]
        );
        assert_eq!(
            collected[1]
                .exemplars
                .iter()
                .map(|e| e.timestamp)
                .collect::<Vec<_>>(),
            vec![40, 50]
        );
        // Grow from 3 to 5: preserves all 3 and accepts 2 more without eviction.
        replay.resize(5, &mut workspace)?;
        assert!(add_one(&mut replay, &s1, 60, 6.0, &mut workspace)?);
        assert!(add_one(&mut replay, &s2, 70, 7.0, &mut workspace)?);
        let collected = replay.collect()?;
        assert_eq!(
            collected[0]
                .exemplars
                .iter()
                .map(|e| e.timestamp)
                .collect::<Vec<_>>(),
            vec![30, 60]
        );
        assert_eq!(
            collected[1]
                .exemplars
                .iter()
                .map(|e| e.timestamp)
                .collect::<Vec<_>>(),
            vec![40, 50, 70]
        );
        // Shrink to 0 clears everything and releases accounting.
        replay.resize(0, &mut workspace)?;
        assert_eq!(workspace.used, 0);
        assert!(replay.collect()?.is_empty());
        // Grow from 0 to 2 works and accepts new exemplars, then finish releases all tables.
        replay.resize(2, &mut workspace)?;
        assert!(add_one(&mut replay, &s1, 80, 8.0, &mut workspace)?);
        let collected = replay.collect()?;
        assert_eq!(collected.len(), 1);
        assert_eq!(collected[0].exemplars[0].timestamp, 80);
        let finished = replay.finish(&mut workspace)?;
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].exemplars[0].timestamp, 80);
        Ok(())
    }

    #[test]
    fn compatible_with_replay_matches_add_on_fast_and_eviction_paths() -> Result<()> {
        let mut options = ReplayOptions {
            max_exemplars: 10,
            exemplar_out_of_order_window_ms: 100,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        let s1: SeriesLabels = Arc::from([("__name__".to_owned(), "a".to_owned())]);
        let s2: SeriesLabels = Arc::from([("__name__".to_owned(), "b".to_owned())]);
        let add_ex = |r: &mut ExemplarReplay,
                      series: &SeriesLabels,
                      ts: i64,
                      val: f64,
                      tag: &str,
                      ws: &mut Workspace<'_>| {
            r.add(
                series,
                WalExemplar {
                    reference: 1,
                    timestamp: ts,
                    value: val,
                    labels: vec![("t".to_owned(), tag.to_owned())],
                },
                true,
                ws,
            )
        };
        // Ingest s1@100, s2@200, s2@210, s1@50 (accepted under window=100).
        assert!(add_ex(&mut replay, &s1, 100, 1.0, "a1", &mut workspace)?);
        assert!(add_ex(&mut replay, &s2, 200, 2.0, "b1", &mut workspace)?);
        assert!(add_ex(&mut replay, &s2, 210, 3.0, "b2", &mut workspace)?);
        assert!(add_ex(&mut replay, &s1, 50, 4.0, "a2", &mut workspace)?);

        // Compare compatible_with_replay against a real ExemplarReplay::add
        // across capacities covering both eviction (1, 2, 3) and no-eviction (4, 10)
        // and windows covering rejection (0, 50) and acceptance (100).
        for capacity in [0, 1, 2, 3, 4, 10] {
            for window in [0, 50, 100] {
                let expected = if capacity == 0 {
                    true
                } else {
                    options.max_exemplars = capacity;
                    options.exemplar_out_of_order_window_ms = window;
                    let mut ws = Workspace {
                        options: std::borrow::Cow::Borrowed(&options),
                        used: 0,
                    };
                    let mut fresh = ExemplarReplay::new(&mut ws)?;
                    let mut ok = true;
                    for (labels, ex) in replay.iter_ingestion_order() {
                        let entry = WalExemplar {
                            reference: 1,
                            timestamp: ex.timestamp,
                            value: ex.value,
                            labels: ex.labels.clone(),
                        };
                        if !fresh.add(labels, entry, false, &mut ws)? {
                            ok = false;
                            break;
                        }
                    }
                    ok
                };
                assert_eq!(
                    replay.compatible_with_replay(capacity, window, |_| true),
                    expected,
                    "capacity={capacity} window={window}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn compatible_with_replay_rejects_duplicate_collapse_of_distinct_exemplars() -> Result<()> {
        let options = ReplayOptions {
            max_exemplars: 2,
            exemplar_out_of_order_window_ms: 100,
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut replay = ExemplarReplay::new(&mut workspace)?;
        let series: SeriesLabels = Arc::from([("__name__".to_owned(), "s".to_owned())]);
        let ex = |tag: &str, ts: i64| WalExemplar {
            reference: 1,
            timestamp: ts,
            value: 1.0,
            labels: vec![("k".to_owned(), tag.to_owned())],
        };
        // Ingest y@100, x@50, x@75 with equal values and explicit timestamps.
        // The ring retains [x@50, x@75], but snapshot replay (has_timestamp=false)
        // would treat x@75 as a duplicate of x@50 and drop it.
        assert!(replay.add(&series, ex("y", 100), true, &mut workspace)?);
        assert!(replay.add(&series, ex("x", 50), true, &mut workspace)?);
        assert!(replay.add(&series, ex("x", 75), true, &mut workspace)?);
        let retained: Vec<i64> = replay
            .collect()?
            .iter()
            .flat_map(|s| s.exemplars.iter().map(|e| e.timestamp))
            .collect();
        assert_eq!(retained, vec![50, 75]);
        assert!(!replay.compatible_with_replay(2, 100, |_| true));
        assert!(!replay.compatible_with_replay(1, 100, |_| true));
        Ok(())
    }
}
