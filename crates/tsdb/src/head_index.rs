//! Borrowed indexes over an immutable, replayed head.
use crate::ErrorKind;
use crate::postings::AllPostingsKey;
use crate::{
    LabelHints, Matcher, Result, Shard,
    head::{HeadSeries, HeadSnapshot, Workspace},
    head_reader::HeadSeriesView,
};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, binary_heap::PeekMut},
    iter::FusedIterator,
    ops::Range,
};

/// A canonical series identity within one head snapshot.
///
/// This is independent of label order and is not a persisted-block SeriesRef.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct HeadSeriesRef(u64);
impl HeadSeriesRef {
    /// Wrap a raw head series reference; lookup determines whether it exists.
    pub fn from_raw(reference: u64) -> Self {
        Self(reference)
    }
    /// Return the canonical reference retained by Go's head replay.
    pub fn get(self) -> u64 {
        self.0
    }
}
/// A packed head reference with a 40-bit series ID and a 24-bit chunk ID.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct HeadChunkRef(u64);
impl HeadChunkRef {
    /// Wrap a packed head reference without looking up the underlying chunk.
    pub fn from_raw(reference: u64) -> Self {
        Self(reference)
    }
    /// Return the packed reference, independent of disk segment references.
    pub fn get(self) -> u64 {
        self.0
    }
    /// Return the series part of this reference.
    pub fn series(self) -> HeadSeriesRef {
        HeadSeriesRef(self.0 >> 24)
    }
    /// Return the 23-bit chunk ID within the in-order or out-of-order space.
    pub fn chunk_id(self) -> u32 {
        (self.0 & ((1 << 23) - 1)) as u32
    }
    /// Whether the reference belongs to out-of-order head storage.
    pub fn is_out_of_order(self) -> bool {
        self.0 & (1 << 23) != 0
    }
    pub(crate) fn in_order(series: u64, position: usize) -> Result<Self> {
        if series >= 1 << 40 {
            return Err(ErrorKind::InvalidData("head series reference exceeds 40 bits").into());
        }
        Ok(Self((series << 24) | (position as u64 & ((1 << 23) - 1))))
    }
}
/// An in-order head chunk's reference and inclusive index bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeadChunkMeta {
    /// First timestamp in the physical chunk, before tombstones.
    pub min_time: i64,
    /// Last timestamp, or i64::MAX for the newest in-memory chunk.
    pub max_time: i64,
    /// Identity within the originating head snapshot.
    pub reference: HeadChunkRef,
}

#[derive(Debug, Default)]
pub(crate) struct HeadIndex {
    by_ref: Vec<usize>,
    // References aligned with `by_ref` and `postings`, so searches skip `series`.
    refs: Vec<u64>,
    postings: Vec<(usize, usize)>,
    post_refs: Vec<u64>,
    // Start of each distinct label pair's run in `postings`.
    runs: Vec<usize>,
    symbols: Vec<(usize, bool)>,
}
/// What the postings index reads of each series, in label order.
pub(crate) trait IndexedSeries {
    fn count(&self) -> usize;
    fn labels(&self, i: usize) -> &[(String, String)];
    fn reference(&self, i: usize) -> u64;
}

impl IndexedSeries for crate::head::SeriesSet {
    fn count(&self) -> usize {
        self.len()
    }
    fn labels(&self, i: usize) -> &[(String, String)] {
        &self[i].labels
    }
    fn reference(&self, i: usize) -> u64 {
        self[i].reference
    }
}

// References and labels of series not built yet.
impl IndexedSeries for [crate::head::SeriesLabels] {
    fn count(&self) -> usize {
        self.len()
    }
    fn labels(&self, i: usize) -> &[(String, String)] {
        &self[i].1
    }
    fn reference(&self, i: usize) -> u64 {
        self[i].0
    }
}

impl HeadIndex {
    /// Series in reference order, built incrementally so fallible or
    /// early-stopping walks never materialize unread lazy series.
    pub(crate) fn series_by_ref<'a>(
        &'a self,
        series: &'a crate::head::SeriesSet,
    ) -> impl Iterator<Item = &'a HeadSeries> {
        self.by_ref.iter().map(|&i| &series[i])
    }
    /// Distinct retained label pairs with their posting counts, sorted by name
    /// and value, prefetching representative lazy series in batches.
    pub(crate) fn label_pair_runs<'a>(
        &'a self,
        series: &'a crate::head::SeriesSet,
    ) -> impl Iterator<Item = (&'a (String, String), u64)> + 'a {
        let postings = &self.postings;
        let runs = &self.runs;
        let mut next = 0usize;
        let mut prefetched = 0usize;
        std::iter::from_fn(move || {
            if next >= runs.len() {
                return None;
            }
            if series.is_lazy() && next >= prefetched {
                let end = (next + crate::head::LAZY_BATCH).min(runs.len());
                let mut batch = [0usize; crate::head::LAZY_BATCH];
                for (slot, &start) in batch.iter_mut().zip(&runs[next..end]) {
                    *slot = postings[start].0;
                }
                series.prefetch(&batch[..end - next]);
                prefetched = end;
            }
            let start = runs[next];
            next += 1;
            let end = runs.get(next).copied().unwrap_or(postings.len());
            let (s, l) = postings[start];
            Some((&series[s].labels[l], (end - start) as u64))
        })
    }
    pub(crate) fn build<S: IndexedSeries + ?Sized>(
        series: &S,
        workspace: &mut Workspace<'_>,
    ) -> Result<Self> {
        let mut result = Self::default();
        for i in 0..series.count() {
            workspace.check()?;
            workspace.slot(&mut result.by_ref)?;
            result.by_ref.push(i);
            for label in 0..series.labels(i).len() {
                workspace.slot(&mut result.postings)?;
                result.postings.push((i, label));
            }
        }
        // The index breaks reference ties so postings keep the old order.
        result
            .by_ref
            .sort_unstable_by_key(|&i| (series.reference(i), i));
        for &i in &result.by_ref {
            workspace.slot(&mut result.refs)?;
            result.refs.push(series.reference(i));
        }
        // Postings sort by label pair, then reference. Label pairs repeat across
        // series, so number the distinct pairs, sort only those, and place each
        // posting by a counting sort over series in reference order. The
        // transient numbering is charged while it lives.
        result.runs = sort_postings(series, &result.by_ref, &mut result.postings, workspace)?;
        for &(i, _) in &result.postings {
            workspace.slot(&mut result.post_refs)?;
            result.post_refs.push(series.reference(i));
        }
        // Each distinct pair yields its name and value symbols.
        for &i in &result.runs {
            for value in [false, true] {
                workspace.slot(&mut result.symbols)?;
                result.symbols.push((i, value));
            }
        }
        if !result.by_ref.is_empty() {
            workspace.slot(&mut result.symbols)?;
            result.symbols.push((usize::MAX, false));
        }
        let text = |(i, value): (usize, bool)| {
            if i == usize::MAX {
                return "";
            }
            let (s, l) = result.postings[i];
            let pair = &series.labels(s)[l];
            if value {
                pair.1.as_str()
            } else {
                pair.0.as_str()
            }
        };
        result
            .symbols
            .sort_unstable_by(|&a, &b| text(a).cmp(text(b)));
        result.symbols.dedup_by(|a, b| text(*a) == text(*b));
        Ok(result)
    }
}
/// Sorts `postings`, which hold every label of every series, by label name,
/// value and series reference, and returns the start of each label pair's run.
fn sort_postings<S: IndexedSeries + ?Sized>(
    series: &S,
    by_ref: &[usize],
    postings: &mut [(usize, usize)],
    workspace: &mut Workspace<'_>,
) -> Result<Vec<usize>> {
    type Pair<'s> = (&'s str, &'s str);
    let bytes = |count: usize, size: usize| {
        count
            .checked_mul(size)
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
    };
    let mut charged = bytes(postings.len(), size_of::<u32>())?;
    workspace.charge(charged)?;
    // Pair numbers of the postings, visiting series in reference order.
    let mut numbered: Vec<u32> = Vec::new();
    numbered
        .try_reserve_exact(postings.len())
        .map_err(|_| ErrorKind::AllocationFailed)?;
    let mut numbers: HashMap<Pair<'_>, u32> = HashMap::new();
    let mut numbers_charged = 0usize;
    let mut pairs: Vec<Pair<'_>> = Vec::new();
    for &i in by_ref {
        workspace.check()?;
        for (name, value) in series.labels(i).iter() {
            let pair = (name.as_str(), value.as_str());
            let number = match numbers.get(&pair) {
                Some(&number) => number,
                None => {
                    if numbers.len() == numbers.capacity() {
                        let additional = numbers.capacity().max(4);
                        let growth = bytes(additional, 2 * size_of::<(Pair<'_>, u32)>())?;
                        workspace.charge(growth)?;
                        numbers_charged += growth;
                        numbers
                            .try_reserve(additional)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                    }
                    let number = u32::try_from(pairs.len())
                        .map_err(|_| ErrorKind::InvalidData("too many head label pairs"))?;
                    if pairs.len() == pairs.capacity() {
                        let additional = pairs.capacity().max(4);
                        let growth = bytes(additional, size_of::<Pair<'_>>())?;
                        workspace.charge(growth)?;
                        charged += growth;
                        pairs
                            .try_reserve_exact(additional)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                    }
                    pairs.push(pair);
                    numbers.insert(pair, number);
                    number
                }
            };
            numbered.push(number);
        }
    }
    drop(numbers);
    workspace.used -= numbers_charged;
    // The rank of each pair number, and each rank's next posting position.
    let growth = bytes(pairs.len(), 2 * size_of::<u32>() + size_of::<usize>())?;
    workspace.charge(growth)?;
    charged += growth;
    let mut order: Vec<u32> = Vec::new();
    order
        .try_reserve_exact(pairs.len())
        .map_err(|_| ErrorKind::AllocationFailed)?;
    order.extend(0..pairs.len() as u32);
    workspace.check()?;
    order.sort_unstable_by(|&a, &b| pairs[a as usize].cmp(&pairs[b as usize]));
    let mut rank = Vec::new();
    rank.try_reserve_exact(pairs.len())
        .map_err(|_| ErrorKind::AllocationFailed)?;
    rank.resize(pairs.len(), 0u32);
    for (position, &number) in order.iter().enumerate() {
        rank[number as usize] = position as u32;
    }
    drop(order);
    let mut next = Vec::new();
    next.try_reserve_exact(pairs.len())
        .map_err(|_| ErrorKind::AllocationFailed)?;
    next.resize(pairs.len(), 0usize);
    for &number in &numbered {
        next[rank[number as usize] as usize] += 1;
    }
    let mut runs = Vec::new();
    let mut start = 0;
    for slot in &mut next {
        workspace.slot(&mut runs)?;
        runs.push(start);
        start += std::mem::replace(slot, start);
    }
    // Series in reference order fill each run in reference order.
    let mut numbered = numbered.iter();
    for &i in by_ref {
        for label in 0..series.labels(i).len() {
            let number = *numbered.next().expect("one number per posting");
            let slot = &mut next[rank[number as usize] as usize];
            postings[*slot] = (i, label);
            *slot += 1;
        }
    }
    workspace.used -= charged;
    Ok(runs)
}

/// An immutable head IndexReader with borrowed labels and reference-ordered postings.
///
/// Postings and symbols cover every retained series, including OOO-only series.
/// Time windows affect label discovery and in-order chunk metadata, not postings.
/// Tombstones do not remove index entries. Query controls belong to the querier.
#[derive(Clone, Copy, Debug)]
pub struct HeadIndexReader<'a> {
    pub(crate) head: &'a HeadSnapshot,
    range: Option<(i64, i64)>,
}
impl<'a> HeadIndexReader<'a> {
    pub(crate) fn new(head: &'a HeadSnapshot) -> Self {
        Self { head, range: None }
    }
    /// Restrict label discovery and chunk metadata to a half-open time window.
    /// Empty and reversed windows use Go's closed-interval comparisons.
    pub fn with_range(self, range: Range<i64>) -> Result<Self> {
        Ok(Self {
            head: self.head,
            range: Some((range.start, range.end)),
        })
    }
    /// Number of retained canonical series.
    pub fn len(self) -> usize {
        self.head.series.len()
    }
    /// Whether the snapshot has no retained series.
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }
    fn pair(self, position: usize) -> (&'a str, &'a str) {
        let (s, l) = self.head.index.postings[position];
        let pair = &self.head.series[s].labels[l];
        (&pair.0, &pair.1)
    }
    fn symbol(self, (position, value): (usize, bool)) -> &'a str {
        if position == usize::MAX {
            return "";
        }
        let (name, v) = self.pair(position);
        if value { v } else { name }
    }
    /// Iterate sorted unique retained label names and values without allocating.
    pub fn symbols(
        self,
    ) -> impl ExactSizeIterator<Item = &'a str> + DoubleEndedIterator + FusedIterator + 'a {
        self.head
            .index
            .symbols
            .iter()
            .map(move |&symbol| self.symbol(symbol))
    }
    fn positions(self, name: &str, value: Option<&str>) -> Range<usize> {
        let entries = &self.head.index.postings;
        let cmp = |&(s, l): &(usize, usize)| {
            let pair = &self.head.series[s].labels[l];
            pair.0
                .as_str()
                .cmp(name)
                .then_with(|| value.map_or(std::cmp::Ordering::Equal, |v| pair.1.as_str().cmp(v)))
        };
        entries.partition_point(|p| cmp(p).is_lt())..entries.partition_point(|p| !cmp(p).is_gt())
    }
    /// Iterate all retained references in increasing numeric order.
    pub fn all_postings(self) -> HeadPostings<'a> {
        HeadPostings {
            head: self.head,
            source: Source::All { position: 0 },
            previous: None,
        }
    }
    /// Iterate exact-match postings in numeric reference order without allocating.
    /// The reserved empty name/value pair selects all series.
    pub fn postings(self, name: &str, value: &str) -> HeadPostings<'a> {
        if name.is_empty() && value.is_empty() {
            return self.all_postings();
        }
        HeadPostings {
            head: self.head,
            source: Source::Entries(self.positions(name, Some(value))),
            previous: None,
        }
    }
    fn union(self, ranges: impl IntoIterator<Item = Range<usize>>) -> Result<HeadPostings<'a>> {
        let mut cursors = Vec::new();
        for range in ranges {
            if !range.is_empty() {
                cursors
                    .try_reserve(1)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                let reference = self.head.index.post_refs[range.start];
                cursors.push(Reverse((reference, range.start, range.end)));
            }
        }
        cursors.sort_unstable();
        cursors.dedup();
        Ok(HeadPostings {
            head: self.head,
            source: Source::Union(BinaryHeap::from(cursors)),
            previous: None,
        })
    }
    /// Lazily union and deduplicate postings for multiple values of one label.
    pub fn postings_for_values<'v>(
        self,
        name: &str,
        values: impl IntoIterator<Item = &'v str>,
    ) -> Result<HeadPostings<'a>> {
        let values = values.into_iter();
        if name.is_empty() {
            let all = values.into_iter().any(|v| v.is_empty());
            return Ok(if all {
                self.all_postings()
            } else {
                self.postings("", "\0")
            });
        }
        self.union(values.map(|v| self.positions(name, Some(v))))
    }
    /// Union postings whose label value passes a predicate, called once per value.
    pub fn postings_for_label_matching(
        self,
        name: &str,
        predicate: impl FnMut(&str) -> bool,
    ) -> Result<HeadPostings<'a>> {
        self.postings_for_prefix_matching(name, b"", predicate)
    }
    /// Like [`Self::postings_for_label_matching`], skipping values that do not
    /// start with `prefix`, which the predicate must reject.
    pub(crate) fn postings_for_prefix_matching(
        self,
        name: &str,
        prefix: &[u8],
        mut predicate: impl FnMut(&str) -> bool,
    ) -> Result<HeadPostings<'a>> {
        if name.is_empty() {
            return Ok(if !self.is_empty() && predicate("") {
                self.all_postings()
            } else {
                self.postings("", "\0")
            });
        }
        // Each distinct value is one precomputed run; no search per value.
        let mut range = self.positions(name, None);
        if !prefix.is_empty() {
            // Values are sorted bytewise, so those with the prefix are contiguous.
            let value = |position: usize| self.pair(position).1.as_bytes();
            let start = range.start + partition(range.len(), |p| value(range.start + p) < prefix);
            let end =
                start + partition(range.end - start, |p| value(start + p).starts_with(prefix));
            range = start..end;
        }
        let runs = &self.head.index.runs;
        let mut run = runs.partition_point(|&start| start < range.start);
        let ranges = std::iter::from_fn(move || {
            while let Some(&start) = runs.get(run).filter(|&&start| start < range.end) {
                run += 1;
                let end = runs.get(run).map_or(range.end, |&next| next.min(range.end));
                if predicate(self.pair(start).1) {
                    return Some(start..end);
                }
            }
            None
        });
        self.union(ranges)
    }
    /// Union postings for every value present under this label name.
    pub fn postings_for_all_label_values(self, name: &str) -> Result<HeadPostings<'a>> {
        self.postings_for_label_matching(name, |_| true)
    }
    /// Position of a canonical reference in the label-sorted head series,
    /// galloping forward from `hint`, the previous lookup, instead of
    /// searching every reference again. Any order stays correct.
    pub(crate) fn position_from(self, reference: HeadSeriesRef, hint: &mut usize) -> Option<usize> {
        let position = find_from(&self.head.index.refs, reference.0, hint)?;
        Some(self.head.index.by_ref[position])
    }
    /// Look up one canonical reference. Replay aliases are not public index entries.
    pub fn series(self, reference: HeadSeriesRef) -> Option<HeadIndexSeries<'a>> {
        let position = self.head.index.refs.binary_search(&reference.0).ok()?;
        Some(HeadIndexSeries {
            reader: self,
            series: &self.head.series[self.head.index.by_ref[position]],
        })
    }
    /// Sort caller references by labels, retaining duplicates and skipping missing refs.
    pub fn sorted_postings(
        self,
        refs: impl IntoIterator<Item = HeadSeriesRef>,
    ) -> Result<Vec<HeadSeriesRef>> {
        self.try_sorted_postings(refs.into_iter().map(Ok))
    }
    /// Sort a fallible reference stream, propagating errors before returning output.
    pub fn try_sorted_postings(
        self,
        refs: impl IntoIterator<Item = Result<HeadSeriesRef>>,
    ) -> Result<Vec<HeadSeriesRef>> {
        // Store one `usize` index into `index.refs`/`index.by_ref` per entry
        // so the sort buffer stays one word per candidate without building lazy series.
        let mut indices = Vec::new();
        let mut hint = 0;
        for reference in refs {
            let reference = reference?;
            if let Some(p) = find_from(&self.head.index.refs, reference.0, &mut hint) {
                if indices.try_reserve(1).is_err() {
                    indices
                        .try_reserve_exact(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                }
                indices.push(p);
            }
        }
        indices.sort_unstable_by_key(|&p| self.head.index.by_ref[p]);
        if std::mem::size_of::<usize>() == std::mem::size_of::<HeadSeriesRef>()
            && std::mem::align_of::<usize>() == std::mem::align_of::<HeadSeriesRef>()
        {
            // Collecting from `Vec<usize>::into_iter` reuses `indices`'s allocation
            // in place when `usize` and `HeadSeriesRef` share layout.
            return Ok(indices
                .into_iter()
                .map(|p| HeadSeriesRef(self.head.index.refs[p]))
                .collect());
        }
        let mut out = Vec::new();
        out.try_reserve_exact(indices.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        out.extend(
            indices
                .into_iter()
                .map(|p| HeadSeriesRef(self.head.index.refs[p])),
        );
        Ok(out)
    }
    /// Filter caller references by stable label hash, preserving order and duplicates.
    pub fn sharded_postings(
        self,
        refs: impl IntoIterator<Item = HeadSeriesRef>,
        shard: Shard,
    ) -> impl Iterator<Item = HeadSeriesRef> {
        refs.into_iter().filter(move |&reference| {
            self.series(reference).is_some_and(|s| {
                shard.contains_hash(crate::shard::hash_pairs(
                    s.series
                        .labels
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str())),
                ))
            })
        })
    }
    /// Sorted unique label names for supplied refs, ignoring unknown references.
    pub fn label_names_for(
        self,
        refs: impl IntoIterator<Item = HeadSeriesRef>,
    ) -> Result<Vec<&'a str>> {
        self.try_label_names_for(refs.into_iter().map(Ok))
    }
    /// Discover names from a fallible stream, propagating its errors.
    pub fn try_label_names_for(
        self,
        refs: impl IntoIterator<Item = Result<HeadSeriesRef>>,
    ) -> Result<Vec<&'a str>> {
        // Deduplicate directly in the sorted output vector so no scratch set
        // competes with the result under tight heap caps, and stream one series
        // at a time so fallible result reservations fail before materializing
        // later lazy series.
        let mut names: Vec<&'a str> = Vec::new();
        let mut position = 0;
        for reference in refs {
            let Some(series) = self.series_after(&mut position, reference?) else {
                continue;
            };
            for (name, _) in series.labels.iter() {
                let name = name.as_str();
                if let Err(slot) = names.binary_search(&name) {
                    if names.try_reserve(1).is_err() {
                        names
                            .try_reserve_exact(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                    }
                    names.insert(slot, name);
                }
            }
        }
        Ok(names)
    }
    /// The series of `reference`, searching forward from `position`, the
    /// result of the previous lookup: postings come in reference order, so
    /// each lookup gallops over the references between two matches.
    pub(crate) fn series_after(
        self,
        position: &mut usize,
        reference: HeadSeriesRef,
    ) -> Option<&'a HeadSeries> {
        self.position_from(reference, position)
            .map(|p| &self.head.series[p])
    }
    /// References of the series holding `name="value"`, in increasing order.
    pub(crate) fn value_refs(self, name: &str, value: &str) -> &'a [u64] {
        &self.head.index.post_refs[self.positions(name, Some(value))]
    }
    /// Borrowed reference slice anchoring `matchers` without heap setup.
    fn match_anchor(self, matchers: &[Matcher]) -> HeadAnchor<'a> {
        match crate::postings::all_postings_key(matchers) {
            AllPostingsKey::Lone => return HeadAnchor::Exact(&self.head.index.refs),
            AllPostingsKey::Mixed => return HeadAnchor::None,
            AllPostingsKey::Absent => {}
        }
        if let [matcher] = matchers
            && matcher.kind() == crate::query::MatchKind::Equal
            && !matcher.name().is_empty()
            && !matcher.value_text().is_empty()
        {
            return HeadAnchor::Exact(self.value_refs(matcher.name(), matcher.value_text()));
        }
        match matchers
            .iter()
            .filter(|m| {
                m.kind() == crate::query::MatchKind::Equal
                    && !m.name().is_empty()
                    && !m.value_text().is_empty()
            })
            .map(|m| self.value_refs(m.name(), m.value_text()))
            .min_by_key(|refs| refs.len())
        {
            Some(refs) => HeadAnchor::Subset(refs),
            None => HeadAnchor::None,
        }
    }
    fn intersects_matching(self, left: &[u64], right: &[u64], filter: &SeriesFilter<'_>) -> bool {
        let (mut i, mut j, mut position) = (0, 0, 0);
        while i < left.len() && j < right.len() {
            let (a, b) = (left[i], right[j]);
            match a.cmp(&b) {
                std::cmp::Ordering::Equal => {
                    if self
                        .series_after(&mut position, HeadSeriesRef(a))
                        .is_some_and(|series| filter.matches(series))
                    {
                        return true;
                    }
                    i += 1;
                    j += 1;
                }
                std::cmp::Ordering::Less => i += crate::query::gallop(&left[i..], |&r| r < b),
                std::cmp::Ordering::Greater => j += crate::query::gallop(&right[j..], |&r| r < a),
            }
        }
        false
    }
    fn discovery_visible(self, combined: bool) -> bool {
        self.head
            .time_range
            .iter()
            .chain(
                self.head
                    .out_of_order_time_range
                    .iter()
                    .filter(|_| combined),
            )
            .map(|r| (*r.start(), *r.end()))
            .reduce(|(a, b), (c, d)| (a.min(c), b.max(d)))
            .is_some_and(|(min, max)| match self.range {
                None => true,
                Some((start, end)) => start <= max && end > min,
            })
    }
    /// Sorted unique label names when the reader window intersects the in-order head.
    pub fn label_names(self) -> Vec<&'a str> {
        if !self.discovery_visible(false) {
            return Vec::new();
        }
        self.distinct_names().collect()
    }
    /// Distinct indexed names in order, jumping over each name's postings
    /// instead of visiting every series label.
    pub(crate) fn distinct_names(self) -> impl Iterator<Item = &'a str> + 'a {
        let mut position = 0;
        std::iter::from_fn(move || {
            let len = self.head.index.postings.len();
            (position < len).then(|| {
                let name = self.pair(position).0;
                position = self.run_end(position, len, |(n, _)| n == name);
                name
            })
        })
    }
    // End of the run starting at `start` whose entries satisfy `same`, before `end`.
    // Galloping costs O(log k) for a run of k entries instead of a full search.
    fn run_end(self, start: usize, end: usize, same: impl Fn((&str, &str)) -> bool) -> usize {
        // Entries in start..known satisfy `same`; the first that does not is in known..=probe.
        let mut known = start + 1;
        let mut probe = start + 1;
        let mut step = 1usize;
        while probe < end && same(self.pair(probe)) {
            known = probe + 1;
            probe = probe.saturating_add(step);
            step = step.saturating_mul(2);
        }
        let (mut low, mut high) = (known, probe.min(end));
        while low < high {
            let middle = low + (high - low) / 2;
            if same(self.pair(middle)) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
    /// Distinct indexed names in reverse order, jumping over each name's
    /// postings with one search.
    pub(crate) fn distinct_names_rev(self) -> impl Iterator<Item = &'a str> + 'a {
        let mut end = self.head.index.postings.len();
        std::iter::from_fn(move || {
            (end > 0).then(|| {
                let name = self.pair(end - 1).0;
                end = self.positions(name, None).start;
                name
            })
        })
    }
    /// Distinct values of one name in order, jumping over each value's postings.
    pub(crate) fn distinct_values(
        self,
        name: &str,
    ) -> impl DoubleEndedIterator<Item = &'a str> + ExactSizeIterator + 'a {
        let range = self.positions(name, None);
        let runs = &self.head.index.runs;
        let first = runs.partition_point(|&start| start < range.start);
        let last = runs.partition_point(|&start| start < range.end);
        runs[first..last]
            .iter()
            .map(move |&start| self.pair(start).1)
    }
    /// Sorted unique values when the reader window intersects the in-order head.
    pub fn label_values(self, name: &str) -> Vec<&'a str> {
        self.values(name, false)
    }
    /// Sorted unique values using the combined in-order and OOO time bounds.
    ///
    /// This matches Go's combined head `LabelValues`, with deterministic sorting.
    /// Its time gate spans the gap between the two sources and then considers all
    /// retained series. It does not inspect individual samples or tombstones.
    /// Go's inherited `SortedLabelValues` still uses the in-order gate, exposed
    /// here by `label_values`; `label_names` also keeps that in-order gate.
    pub fn combined_label_values(self, name: &str) -> Vec<&'a str> {
        self.values(name, true)
    }
    fn values(self, name: &str, combined: bool) -> Vec<&'a str> {
        if !self.discovery_visible(combined) {
            return Vec::new();
        }
        if name.is_empty() {
            return if self.is_empty() {
                Vec::new()
            } else {
                vec![""]
            };
        }
        self.distinct_values(name).collect()
    }

    /// Discover sorted names with Prometheus indexed matcher semantics.
    ///
    /// Like Go, the names come from the series that the matchers' postings
    /// select, and no matchers select every name.
    pub fn label_names_with_matchers(self, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        if !self.discovery_visible(false) {
            return Ok(Vec::new());
        }
        if matchers.is_empty() {
            let mut names = Vec::new();
            for name in self.distinct_names() {
                names
                    .try_reserve(1)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                names.push(name);
            }
            return Ok(names);
        }
        match self.match_anchor(matchers) {
            HeadAnchor::Exact(refs) => {
                self.try_label_names_for(refs.iter().map(|&r| Ok(HeadSeriesRef(r))))
            }
            HeadAnchor::Subset(refs) => {
                let filter = self.series_filter(matchers)?;
                let mut position = 0;
                self.try_label_names_for(refs.iter().filter_map(|&r| {
                    self.series_after(&mut position, HeadSeriesRef(r))
                        .filter(|series| filter.matches(series))
                        .map(|_| Ok(HeadSeriesRef(r)))
                }))
            }
            HeadAnchor::None => {
                let filter = self.series_filter(matchers)?;
                self.try_label_names_for(
                    self.head
                        .index
                        .series_by_ref(&self.head.series)
                        .filter(|series| filter.matches(series))
                        .map(|series| Ok(HeadSeriesRef(series.reference))),
                )
            }
        }
    }

    /// Discover sorted values with smallest-value or arbitrary-subset limits.
    /// Same-name matchers filter values directly, including indexed empty values.
    pub fn label_values_with_matchers(
        self,
        name: &str,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.values_with_matchers(name, matchers, hints, false)
    }

    /// Discover combined head values with indexed matchers and optional value limits.
    ///
    /// Uses the same combined time gate as `combined_label_values`, independently
    /// of the in-order minimum used to select combined physical chunks.
    pub fn combined_label_values_with_matchers(
        self,
        name: &str,
        matchers: &[Matcher],
        hints: LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.values_with_matchers(name, matchers, hints, true)
    }

    fn values_with_matchers(
        self,
        name: &str,
        matchers: &[Matcher],
        hints: LabelHints,
        combined: bool,
    ) -> Result<Vec<&'a str>> {
        let accepts = |value: &str| {
            matchers
                .iter()
                .filter(|m| m.name() == name)
                .all(|m| m.matches(value))
        };
        let other_names = matchers.iter().any(|m| m.name() != name);
        if hints.allows_early_stop() && !name.is_empty() {
            if !self.discovery_visible(combined) {
                return Ok(Vec::new());
            }
            // Go reads postings only when a value passes the same-name matchers.
            if other_names && !self.distinct_values(name).any(&accepts) {
                return Ok(Vec::new());
            }
            use crate::discovery::LabelCollector;
            let context = crate::control::QueryContext::new(crate::QueryOptions::default());
            let mut values = crate::discovery::LabelSet::new(&context, hints)?;
            // Values follow their first selected series, like Go's
            // FindIntersectingPostings, so the walk over the selected series
            // stops as soon as the limit is reached. Check for an acceptable
            // requested-label value before running the per-series filter.
            let value_of = |series: &'a HeadSeries| {
                series
                    .labels
                    .binary_search_by(|(n, _)| n.as_str().cmp(name))
                    .ok()
                    .map(|i| series.labels[i].1.as_str())
                    .filter(|&value| accepts(value))
            };
            if other_names {
                match self.match_anchor(matchers) {
                    HeadAnchor::Exact(refs) => {
                        let mut position = 0;
                        for &reference in refs {
                            if let Some(series) =
                                self.series_after(&mut position, HeadSeriesRef(reference))
                                && let Some(value) = value_of(series)
                            {
                                values.insert(value)?;
                                if values.is_full() {
                                    break;
                                }
                            }
                        }
                    }
                    HeadAnchor::Subset(refs) => {
                        let filter = self.series_filter(matchers)?;
                        let mut position = 0;
                        for &reference in refs {
                            if let Some(series) =
                                self.series_after(&mut position, HeadSeriesRef(reference))
                                && let Some(value) = value_of(series)
                                && filter.matches(series)
                            {
                                values.insert(value)?;
                                if values.is_full() {
                                    break;
                                }
                            }
                        }
                    }
                    HeadAnchor::None => {
                        let filter = self.series_filter(matchers)?;
                        for series in self.head.index.series_by_ref(&self.head.series) {
                            if let Some(value) = value_of(series)
                                && filter.matches(series)
                            {
                                values.insert(value)?;
                                if values.is_full() {
                                    break;
                                }
                            }
                        }
                    }
                }
            } else {
                for series in self.head.index.series_by_ref(&self.head.series) {
                    if let Some(value) = value_of(series) {
                        values.insert(value)?;
                        if values.is_full() {
                            break;
                        }
                    }
                }
            }
            return Ok(values.finish());
        }
        let mut values = self.values(name, combined);
        values.retain(|&value| accepts(value));
        // As in Go's labelValuesWithMatchers, postings are read only when
        // values remain and other labels are matched.
        if !values.is_empty() && other_names {
            let limit = if hints.limit > 0 {
                hints.limit
            } else {
                usize::MAX
            };
            match self.match_anchor(matchers) {
                HeadAnchor::Exact(refs) => {
                    if refs.is_empty() {
                        values.clear();
                    } else if name.is_empty() {
                        // Every series holds the empty value of the empty name.
                    } else if refs.len() <= values.len() / 100 {
                        // Like Go, read the values of a few matched series
                        // rather than intersecting every candidate value.
                        let mut found: Vec<&'a str> = Vec::new();
                        let mut position = 0;
                        let mut reserved = true;
                        for &reference in refs {
                            let Some(series) =
                                self.series_after(&mut position, HeadSeriesRef(reference))
                            else {
                                continue;
                            };
                            if let Ok(i) = series
                                .labels
                                .binary_search_by(|(n, _)| n.as_str().cmp(name))
                            {
                                let value = series.labels[i].1.as_str();
                                if accepts(value) {
                                    if found.try_reserve(1).is_err() {
                                        reserved = false;
                                        break;
                                    }
                                    found.push(value);
                                }
                            }
                        }
                        if reserved {
                            found.sort_unstable();
                            found.dedup();
                            values = found;
                        } else {
                            let mut found = 0usize;
                            values.retain(|value| {
                                let keep =
                                    found < limit && intersects(refs, self.value_refs(name, value));
                                found += usize::from(keep);
                                keep
                            });
                        }
                    } else {
                        let mut found = 0usize;
                        values.retain(|value| {
                            let keep =
                                found < limit && intersects(refs, self.value_refs(name, value));
                            found += usize::from(keep);
                            keep
                        });
                    }
                }
                HeadAnchor::Subset(refs) => {
                    let filter = self.series_filter(matchers)?;
                    if refs.is_empty() {
                        values.clear();
                    } else if name.is_empty() {
                        let mut position = 0;
                        if !refs.iter().any(|&r| {
                            self.series_after(&mut position, HeadSeriesRef(r))
                                .is_some_and(|s| filter.matches(s))
                        }) {
                            values.clear();
                        }
                    } else if refs.len() <= values.len() / 100 {
                        let mut found: Vec<&'a str> = Vec::new();
                        let mut position = 0;
                        let mut reserved = true;
                        for &reference in refs {
                            let Some(series) =
                                self.series_after(&mut position, HeadSeriesRef(reference))
                            else {
                                continue;
                            };
                            if !filter.matches(series) {
                                continue;
                            }
                            if let Ok(i) = series
                                .labels
                                .binary_search_by(|(n, _)| n.as_str().cmp(name))
                            {
                                let value = series.labels[i].1.as_str();
                                if accepts(value) {
                                    if found.try_reserve(1).is_err() {
                                        reserved = false;
                                        break;
                                    }
                                    found.push(value);
                                }
                            }
                        }
                        if reserved {
                            found.sort_unstable();
                            found.dedup();
                            values = found;
                        } else {
                            let mut found = 0usize;
                            values.retain(|value| {
                                let keep = found < limit
                                    && self.intersects_matching(
                                        refs,
                                        self.value_refs(name, value),
                                        &filter,
                                    );
                                found += usize::from(keep);
                                keep
                            });
                        }
                    } else {
                        let mut found = 0usize;
                        values.retain(|value| {
                            let keep = found < limit
                                && self.intersects_matching(
                                    refs,
                                    self.value_refs(name, value),
                                    &filter,
                                );
                            found += usize::from(keep);
                            keep
                        });
                    }
                }
                HeadAnchor::None => {
                    let filter = self.series_filter(matchers)?;
                    let mut found = 0usize;
                    values.retain(|value| {
                        if found >= limit {
                            return false;
                        }
                        let mut hint = 0;
                        let keep = self.postings(name, value).any(|reference| {
                            self.series_after(&mut hint, reference)
                                .is_some_and(|series| filter.matches(series))
                        });
                        found += usize::from(keep);
                        keep
                    });
                }
            }
        }
        if hints.limit > 0 {
            values.truncate(hints.limit);
        }
        Ok(values)
    }

    /// Prepare Go `PostingsForMatchers` selection of individual series.
    ///
    /// Fails like Go for an all-postings matcher combined with others; see
    /// [`crate::postings::AllPostingsKey`]. Time windows do not filter series.
    pub(crate) fn series_filter<'m>(self, matchers: &'m [Matcher]) -> Result<SeriesFilter<'m>> {
        Ok(match crate::postings::all_postings_key(matchers) {
            AllPostingsKey::Absent => {
                SeriesFilter::Matching(matchers, crate::postings::must_be_set(matchers))
            }
            AllPostingsKey::Lone => SeriesFilter::All,
            AllPostingsKey::Mixed => SeriesFilter::Listed(
                self.postings_for_matchers(matchers)?
                    .collect::<Result<_>>()?,
            ),
        })
    }
}

/// Head series selection with Go `PostingsForMatchers` semantics.
pub(crate) enum SeriesFilter<'m> {
    /// The all-postings matcher alone.
    All,
    /// Sorted references selected by Go's algorithm.
    Listed(Vec<HeadSeriesRef>),
    /// Per-series indexed matching, equivalent to Go's postings for lists
    /// without the all-postings matcher, with whether each matcher's label
    /// must be set, computed once rather than per series.
    Matching(&'m [Matcher], Vec<bool>),
}

impl SeriesFilter<'_> {
    pub(crate) fn matches(&self, series: &HeadSeries) -> bool {
        match self {
            Self::All => true,
            Self::Listed(references) => references
                .binary_search(&HeadSeriesRef(series.reference))
                .is_ok(),
            Self::Matching(matchers, must_be_set) => matches_series(series, matchers, must_be_set),
        }
    }
}

fn matches_series(series: &HeadSeries, matchers: &[Matcher], must_be_set: &[bool]) -> bool {
    matchers
        .iter()
        .zip(must_be_set)
        .all(|(matcher, &must_be_set)| {
            let value = series
                .labels
                .binary_search_by(|(name, _)| name.as_str().cmp(matcher.name()))
                .ok()
                .map(|i| series.labels[i].1.as_str());
            matcher.matches_indexed(value, must_be_set)
        })
}
/// Labels and in-order chunk metadata for a canonical head series.
#[derive(Clone, Copy, Debug)]
pub struct HeadIndexSeries<'a> {
    reader: HeadIndexReader<'a>,
    series: &'a HeadSeries,
}
impl<'a> HeadIndexSeries<'a> {
    /// Canonical series identity, preserved through WAL alias resolution.
    pub fn reference(self) -> HeadSeriesRef {
        HeadSeriesRef(self.series.reference)
    }
    /// Borrow the canonical series labels in name order.
    pub fn labels(
        self,
    ) -> impl ExactSizeIterator<Item = crate::Label<'a>> + DoubleEndedIterator + 'a {
        self.physical().labels()
    }
    /// Borrow labels and all raw physical storage, including OOO chunks.
    pub fn physical(self) -> HeadSeriesView<'a> {
        HeadSeriesView {
            series: self.series,
        }
    }
    /// Iterate in-order index metadata without encoding samples or applying tombstones.
    /// The newest replay chunk advertises an open maximum, as Go's head index does.
    pub fn chunks(self) -> impl Iterator<Item = Result<HeadChunkMeta>> + 'a {
        let head_min = self
            .reader
            .head
            .time_range
            .as_ref()
            .map_or(i64::MAX, |r| *r.start());
        // Go's closed-interval overlap with maxt = end - 1, also for empty windows.
        let (start, end) = self
            .reader
            .range
            .map_or((head_min, None), |(a, b)| (a.max(head_min), Some(b)));
        let persisted = self.series.chunks.iter().filter(|c| !c.out_of_order);
        let count = persisted.clone().count();
        let open = self.series.open_snapshot_chunk;
        let disk = persisted.enumerate().map(move |(i, c)| {
            // A restored snapshot head chunk without a tail is still open.
            let index_max = if open && i + 1 == count {
                i64::MAX
            } else {
                c.max_time
            };
            (c.min_time, c.max_time, index_max)
        });
        let replay = self
            .series
            .in_order_chunks
            .iter()
            .enumerate()
            .map(move |(i, c)| {
                let (min, max) = c.bounds(&self.series.samples);
                (
                    min,
                    max,
                    if i + 1 == self.series.in_order_chunks.len() {
                        i64::MAX
                    } else {
                        max
                    },
                )
            });
        disk.chain(replay)
            .enumerate()
            .filter_map(move |(position, (min, max, index_max))| {
                if max < start || end.is_some_and(|end| min >= end) {
                    return None;
                }
                Some(
                    HeadChunkRef::in_order(self.series.reference, position).map(|reference| {
                        HeadChunkMeta {
                            min_time: min,
                            max_time: index_max,
                            reference,
                        }
                    }),
                )
            })
    }
}
enum HeadAnchor<'a> {
    Exact(&'a [u64]),
    Subset(&'a [u64]),
    None,
}

/// Maximum candidate values probed lazily against one streaming postings pass.
pub(crate) const HEAD_PROBE_LIMIT: usize = 8;

/// Intersect up to `slices.len()` sorted posting slices with one streaming
/// `MatcherPostings` pass without heap allocation, stopping once every
/// candidate is decided or the earliest `limit` candidates have matched.
pub(crate) fn probe_values<'a>(
    postings: &mut crate::postings::MatcherPostings<'a, HeadSeriesRef>,
    slices: &mut [&'a [u64]],
    matched: &mut [bool],
    limit: usize,
    context: Option<&crate::control::QueryContext>,
) -> Result<()> {
    let mut steps = 0usize;
    let mut active_end = slices.len();
    loop {
        if let Some(context) = context
            && steps.is_multiple_of(1024)
        {
            context.check()?;
        }
        steps += 1;
        let mut found = 0usize;
        let mut undecided_before = false;
        let mut target: Option<u64> = None;
        let end = active_end;
        for i in 0..end {
            if matched[i] {
                found += 1;
                if found == limit {
                    active_end = i + 1;
                    if !undecided_before {
                        return Ok(());
                    }
                    break;
                }
            } else if let Some(&first) = slices[i].first() {
                undecided_before = true;
                target = Some(target.map_or(first, |current| current.min(first)));
            }
        }
        let Some(target) = target else {
            return Ok(());
        };
        let Some(reference) = postings.seek(HeadSeriesRef(target)) else {
            return Ok(());
        };
        let reference = reference?.get();
        for i in 0..active_end {
            if matched[i] || slices[i].is_empty() {
                continue;
            }
            let skip = crate::query::gallop(slices[i], |&r| r < reference);
            slices[i] = &slices[i][skip..];
            if slices[i].first() == Some(&reference) {
                matched[i] = true;
                slices[i] = &[];
            }
        }
    }
}

/// Whether two increasing reference lists share a reference, galloping over
/// the longer gaps.
pub(crate) fn intersects(left: &[u64], right: &[u64]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < left.len() && j < right.len() {
        let (a, b) = (left[i], right[j]);
        match a.cmp(&b) {
            std::cmp::Ordering::Equal => return true,
            std::cmp::Ordering::Less => i += crate::query::gallop(&left[i..], |&r| r < b),
            std::cmp::Ordering::Greater => j += crate::query::gallop(&right[j..], |&r| r < a),
        }
    }
    false
}
// First index in `0..len` where `before` is false, for a predicate that holds
// for a prefix of the indexes only.
fn partition(len: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, len);
    while low < high {
        let middle = low + (high - low) / 2;
        if before(middle) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}
#[derive(Debug)]
enum Source {
    All { position: usize },
    Entries(Range<usize>),
    Union(BinaryHeap<Reverse<(u64, usize, usize)>>),
}
/// Fused reference-ordered postings with consuming forward seek.
#[derive(Debug)]
pub struct HeadPostings<'a> {
    head: &'a HeadSnapshot,
    source: Source,
    previous: Option<u64>,
}
impl HeadPostings<'_> {
    /// Consume the next reference at or after the target; never rewind.
    pub fn seek(&mut self, target: HeadSeriesRef) -> Option<HeadSeriesRef> {
        let head = self.head;
        match &mut self.source {
            Source::All { position } => {
                *position += crate::query::gallop(&head.index.refs[*position..], |&r| r < target.0)
            }
            Source::Entries(range) => {
                range.start +=
                    crate::query::gallop(&head.index.post_refs[range.clone()], |&r| r < target.0)
            }
            Source::Union(heap) => {
                // Like Go's merged postings, only cursors behind the target
                // move; the others already sit at or after it.
                while let Some(mut first) = heap.peek_mut() {
                    let Reverse((reference, start, end)) = *first;
                    if reference >= target.0 {
                        break;
                    }
                    let next = start
                        + crate::query::gallop(&head.index.post_refs[start..end], |&r| {
                            r < target.0
                        });
                    if next == end {
                        PeekMut::pop(first);
                    } else {
                        *first = Reverse((head.index.post_refs[next], next, end));
                    }
                }
            }
        };
        self.next()
    }
}
impl Iterator for HeadPostings<'_> {
    type Item = HeadSeriesRef;
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let reference = match &mut self.source {
                Source::All { position } => {
                    let &reference = self.head.index.refs.get(*position)?;
                    *position += 1;
                    reference
                }
                Source::Entries(range) => {
                    let p = range.next()?;
                    self.head.index.post_refs[p]
                }
                Source::Union(heap) => {
                    let mut first = heap.peek_mut()?;
                    let Reverse((reference, start, end)) = *first;
                    let next = start + 1;
                    if next == end {
                        PeekMut::pop(first);
                    } else {
                        *first = Reverse((self.head.index.post_refs[next], next, end));
                    }
                    reference
                }
            };
            if self.previous != Some(reference) {
                self.previous = Some(reference);
                return Some(HeadSeriesRef(reference));
            }
        }
    }
}
impl FusedIterator for HeadPostings<'_> {}

// The index of `target` in sorted unique `refs`, galloping from `hint` when
// `target` is not below it; `hint` becomes the position searched last.
fn find_from(refs: &[u64], target: u64, hint: &mut usize) -> Option<usize> {
    let start = if refs.get(*hint).is_some_and(|&r| r <= target) {
        *hint
    } else {
        0
    };
    let position = start + crate::query::gallop(&refs[start..], |&r| r < target);
    *hint = position;
    (refs.get(position) == Some(&target)).then_some(position)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn find_from_matches_binary_search_in_any_order() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..200 {
            let mut refs = Vec::new();
            let mut value = 0;
            for _ in 0..next() % 300 {
                let gap = if next() % 8 == 0 { 1000 } else { 3 };
                value += 1 + next() % gap;
                refs.push(value);
            }
            let top = value + 5;
            let mut targets: Vec<u64> = (0..next() % 400).map(|_| next() % top).collect();
            // Postings order first, then repeats and arbitrary order.
            targets.sort_unstable();
            let unsorted: Vec<u64> = (0..50).map(|_| next() % top).collect();
            targets.extend(unsorted);
            let mut hint = 0;
            for target in targets {
                assert_eq!(
                    find_from(&refs, target, &mut hint),
                    refs.binary_search(&target).ok(),
                    "{target} in {refs:?}"
                );
            }
        }
        let mut hint = 7;
        assert_eq!(find_from(&[], 1, &mut hint), None);
    }

    #[test]
    fn packed_references_preserve_unsigned_high_bits_and_chunk_space() -> Result<()> {
        let reference = HeadChunkRef::in_order((1 << 40) - 1, (1 << 23) - 1)?;
        assert_eq!(reference.series().get(), (1 << 40) - 1);
        assert_eq!(reference.chunk_id(), (1 << 23) - 1);
        assert!(!reference.is_out_of_order());
        let ooo = HeadChunkRef::from_raw(reference.get() | (1 << 23));
        assert!(ooo.is_out_of_order());
        assert_eq!(ooo.series(), reference.series());
        assert_eq!(ooo.chunk_id(), reference.chunk_id());
        assert_eq!(HeadChunkRef::in_order(7, (1 << 23) + 3)?.chunk_id(), 3);
        assert!(HeadChunkRef::in_order(1 << 40, 0).is_err());
        Ok(())
    }

    #[test]
    fn sort_postings_releases_numbers_charge_before_phase_two() -> Result<()> {
        const COUNT: usize = 256;
        let series: Vec<crate::head::SeriesLabels> = (0..COUNT)
            .map(|i| {
                (
                    i as u64 + 1,
                    std::sync::Arc::from(vec![("v".to_owned(), format!("{i:04}"))]),
                )
            })
            .collect();
        let by_ref: Vec<usize> = (0..COUNT).collect();
        // Measure the exact phase-1 peak (numbered + numbers + pairs).
        let mut numbers: HashMap<(&str, &str), u32> = HashMap::new();
        let mut pairs_cap = 0usize;
        let mut phase1 = COUNT * size_of::<u32>();
        for s in &series {
            let pair = (s.1[0].0.as_str(), s.1[0].1.as_str());
            if numbers.len() == numbers.capacity() {
                let additional = numbers.capacity().max(4);
                phase1 += additional * 2 * size_of::<((&str, &str), u32)>();
                numbers.try_reserve(additional).unwrap();
            }
            if numbers.len() == pairs_cap {
                let additional = pairs_cap.max(4);
                phase1 += additional * size_of::<(&str, &str)>();
                pairs_cap += additional;
            }
            numbers.insert(pair, numbers.len() as u32);
        }
        drop(numbers);

        // With `numbers` released before phase 2, phase 1's budget suffices for
        // the whole sort; keeping `numbers` charged would exceed it in phase 2.
        let options = crate::ReplayOptions {
            max_head_bytes: Some(phase1),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut postings = vec![(0, 0); COUNT];
        let runs = sort_postings(series.as_slice(), &by_ref, &mut postings, &mut workspace)?;
        assert_eq!(runs.len(), COUNT);
        assert_eq!(workspace.used, runs.capacity() * size_of::<usize>());
        Ok(())
    }
}
