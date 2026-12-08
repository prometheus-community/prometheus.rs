use crate::ErrorKind;
use std::{
    collections::BTreeMap,
    iter::FusedIterator,
    ops::{Range, RangeInclusive},
};

use crate::{
    ChunkMeta, Result, SeriesRef,
    control::{MemoryReservation, QueryContext},
    decode::{Cursor, verify_crc},
};

/// Immutable deletion intervals, grouped by block-local series reference.
///
/// Intervals include both endpoints and merge overlapping or adjacent ranges.
/// Lookups and iteration borrow the stored intervals without allocation.
/// Reversed records preserve Go's order-sensitive normalization and queries,
/// including differences between clipping during iteration and seeking.
#[derive(Clone, Debug, Default)]
pub struct Tombstones(BTreeMap<u64, IntervalSet>);

/// Normalized deletion intervals of one series.
///
/// Canonical sets are sorted and disjoint, using binary lookups. Other sets keep
/// Go's insertion-order result and its ordered query cursor semantics.
#[derive(Debug, Clone)]
pub(crate) struct IntervalSet {
    ranges: Vec<RangeInclusive<i64>>,
    canonical: bool,
}

impl Default for IntervalSet {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl IntervalSet {
    pub(crate) const EMPTY: Self = Self {
        ranges: Vec::new(),
        canonical: true,
    };

    /// Normalize intervals supplied in encoded or replay order.
    pub(crate) fn from_encoded(mut ranges: Vec<RangeInclusive<i64>>) -> Self {
        normalize(&mut ranges);
        let canonical = is_canonical(&ranges);
        Self { ranges, canonical }
    }

    pub(crate) fn as_slice(&self) -> &[RangeInclusive<i64>] {
        &self.ranges
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// Append an unnormalized interval; tests call `normalize` afterwards.
    #[cfg(test)]
    pub(crate) fn push(&mut self, interval: RangeInclusive<i64>) {
        self.ranges.push(interval);
    }

    #[cfg(test)]
    pub(crate) fn normalize(&mut self) {
        *self = Self::from_encoded(std::mem::take(&mut self.ranges));
    }

    /// Apply Go's `MemTombstones.TruncateBefore`.
    ///
    /// Go scans backwards to the last interval ending before the cutoff and
    /// keeps the following suffix. Earlier intervals are dropped even when
    /// unsorted malformed input lets them reach the cutoff.
    pub(crate) fn truncate_before(&mut self, before: i64) {
        let kept = self
            .ranges
            .iter()
            .rposition(|interval| before > *interval.end())
            .map_or(0, |index| index + 1);
        self.ranges.drain(..kept);
        self.canonical = is_canonical(&self.ranges);
    }

    /// Go's `IsSubrange`: one interval contains both endpoints.
    pub(crate) fn covers(&self, start: i64, end: i64) -> bool {
        if self.canonical {
            covers(&self.ranges, start, end)
        } else {
            self.ranges
                .iter()
                .any(|r| r.contains(&start) && r.contains(&end))
        }
    }

    /// Build Go's clipped per-series interval sequence for noncanonical sets.
    ///
    /// `chunks` are the selected chunk or composite bounds, in query order.
    /// Canonical sets return `None` and keep the stateless lookup path.
    pub(crate) fn query_intervals(
        &self,
        chunks: impl IntoIterator<Item = (i64, i64)>,
        range: &Range<i64>,
        disable_trimming: bool,
        context: Option<&QueryContext>,
    ) -> Result<Option<Box<QueryIntervals>>> {
        if self.canonical {
            return Ok(None);
        }
        let capacity = self
            .ranges
            .len()
            .checked_add(2)
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
        #[cfg(target_pointer_width = "64")]
        if u32::try_from(capacity).is_err() {
            return Err(ErrorKind::AllocationFailed.into());
        }
        let state = std::mem::size_of::<QueryIntervals>();
        let bytes = capacity
            .checked_mul(2 * std::mem::size_of::<RangeInclusive<i64>>())
            .and_then(|n| n.checked_add(state))
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
        let memory = context.map(|c| c.reserve(bytes)).transpose()?;
        let mut ranges = Vec::new();
        ranges
            .try_reserve_exact(capacity)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        let mut current = Vec::new();
        current
            .try_reserve_exact(capacity)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        ranges.extend_from_slice(&self.ranges);
        let (mut front, mut back) = (false, false);
        if !disable_trimming {
            for (min_time, max_time) in chunks {
                if let Some(context) = context {
                    context.check()?;
                }
                if max_time < range.start
                    || min_time >= range.end
                    || self.covers(min_time, max_time)
                {
                    continue;
                }
                front |= min_time < range.start;
                back |= max_time >= range.end;
            }
        }
        if front {
            add(&mut ranges, i64::MIN..=range.start - 1);
        }
        if back {
            add(&mut ranges, range.end..=i64::MAX);
        }
        #[cfg(target_pointer_width = "64")]
        {
            let ranges_len = ranges.len() as u32;
            // Pad to full capacity so `into_boxed_slice` transfers ownership
            // without reallocating; only `..ranges_len` are live.
            ranges.resize(ranges.capacity(), 0..=0);
            debug_assert_eq!(ranges.len(), ranges.capacity());
            let ranges = ranges.into_boxed_slice();
            let extra = if context.is_some_and(QueryContext::memory_limited) {
                match memory {
                    Some(_memory) => QueryExtra::Limited { _memory },
                    None => QueryExtra::None,
                }
            } else {
                drop(memory);
                QueryExtra::None
            };
            Ok(Some(Box::new(QueryIntervals {
                ranges,
                current,
                ranges_len,
                position: 0,
                extra,
            })))
        }
        #[cfg(not(target_pointer_width = "64"))]
        Ok(Some(Box::new(QueryIntervals {
            ranges,
            current,
            position: 0,
            _memory: memory,
        })))
    }
}

impl Tombstones {
    /// Borrow intervals for a reference; unknown references have an empty slice.
    /// References need not belong to a currently indexed series.
    pub fn get(&self, reference: SeriesRef) -> &[RangeInclusive<i64>] {
        self.0
            .get(&reference.get())
            .map_or(&[], IntervalSet::as_slice)
    }

    /// Iterate groups in ascending reference order.
    /// Valid input yields sorted, disjoint intervals. Reversed records retain
    /// Go's insertion-order behavior and can produce unsorted intervals.
    pub fn iter(
        &self,
    ) -> impl DoubleEndedIterator<Item = (SeriesRef, &[RangeInclusive<i64>])>
    + ExactSizeIterator
    + FusedIterator {
        self.0
            .iter()
            .map(|(&reference, intervals)| (SeriesRef(reference), intervals.ranges.as_slice()))
    }

    /// Count normalized intervals across all series, rather than encoded records.
    pub fn total(&self) -> u64 {
        self.0
            .values()
            .map(|intervals| intervals.ranges.len() as u64)
            .sum()
    }

    /// Go `Block.Delete`'s new tombstones: each new interval first, then the
    /// existing intervals of its series added in order with `Intervals.Add`.
    pub(crate) fn with_added(&self, added: &BTreeMap<u64, RangeInclusive<i64>>) -> Self {
        let mut out: BTreeMap<u64, Vec<RangeInclusive<i64>>> = added
            .iter()
            .map(|(&reference, interval)| (reference, vec![interval.clone()]))
            .collect();
        for (&reference, intervals) in &self.0 {
            let target = out.entry(reference).or_default();
            for interval in intervals.as_slice() {
                add(target, interval.clone());
            }
        }
        Self(
            out.into_iter()
                .map(|(reference, ranges)| {
                    let canonical = is_canonical(&ranges);
                    (reference, IntervalSet { ranges, canonical })
                })
                .collect(),
        )
    }

    /// The `tombstones` file: magic, format 1, one record per interval in
    /// reference order, and a CRC32C of the records. Go writes references in
    /// map order, so only single-series files are byte-comparable.
    pub(crate) fn to_file(&self) -> Vec<u8> {
        file_bytes(
            self.0
                .iter()
                .map(|(&reference, set)| (reference, set.as_slice())),
        )
    }

    /// Decode a complete tombstone file, validating its header, CRC and records.
    /// Reversed intervals are accepted and merged in encoded order, like Go.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut cursor = Cursor::new(bytes);
        if cursor.be_u32()? != 0x0130_ba30 {
            return Err(ErrorKind::InvalidData("tombstones magic").into());
        }
        let version = cursor.byte()?;
        let length = cursor
            .remaining()
            .checked_sub(4)
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
        let payload = cursor.take(length)?;
        verify_crc(payload, cursor.be_u32()?)?;
        if version != 1 {
            return Err(ErrorKind::UnsupportedVersion {
                format: "tombstones",
                version: i64::from(version),
            }
            .into());
        }
        let mut cursor = Cursor::new(payload);
        let mut records: BTreeMap<u64, Vec<RangeInclusive<i64>>> = BTreeMap::new();
        while cursor.remaining() > 0 {
            let reference = cursor.uvarint()?;
            let start = cursor.varint()?;
            let end = cursor.varint()?;
            records.entry(reference).or_default().push(start..=end);
        }
        Ok(Self(
            records
                .into_iter()
                .map(|(reference, ranges)| (reference, IntervalSet::from_encoded(ranges)))
                .collect(),
        ))
    }

    pub(crate) fn query_intervals(
        &self,
        reference: SeriesRef,
        chunks: &[ChunkMeta],
        range: &Range<i64>,
        disable_trimming: bool,
        context: Option<&QueryContext>,
    ) -> Result<Option<Box<QueryIntervals>>> {
        let Some(intervals) = self.0.get(&reference.get()) else {
            return Ok(None);
        };
        intervals.query_intervals(
            chunks.iter().map(|c| (c.min_time, c.max_time)),
            range,
            disable_trimming,
            context,
        )
    }

    /// Borrow a series' intervals once, so per-sample checks need no map lookup.
    pub(crate) fn intervals(&self, reference: SeriesRef) -> Option<&IntervalSet> {
        self.0
            .get(&reference.get())
            .filter(|intervals| !intervals.as_slice().is_empty())
    }

    pub(crate) fn covers(&self, reference: u64, start: i64, end: i64) -> bool {
        self.0
            .get(&reference)
            .is_some_and(|intervals| intervals.covers(start, end))
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, reference: u64, timestamp: i64) -> bool {
        self.covers(reference, timestamp, timestamp)
    }
}

// Malformed intervals require Go's clipping, per-chunk insertion and cursor order.
// Canonical intervals keep the allocation-free binary-lookup query path.
// On 64-bit targets, memory-limited queries hold their reservation while
// unrestricted queries remember the previous chunk's bounds inline (zero heap
// scratch, preserving the exact 72-byte layout) so consecutive chunks
// overlapping the exact same subset of intervals reuse `current`. On 32-bit
// targets, keep the original 36-byte layout without inline 64-bit bounds.
#[cfg(target_pointer_width = "64")]
enum QueryExtra {
    None,
    Limited { _memory: MemoryReservation },
    Bounds { min: i64, max: i64 },
}

#[cfg(target_pointer_width = "64")]
pub(crate) struct QueryIntervals {
    ranges: Box<[RangeInclusive<i64>]>,
    current: Vec<RangeInclusive<i64>>,
    ranges_len: u32,
    position: u32,
    extra: QueryExtra,
}

#[cfg(not(target_pointer_width = "64"))]
pub(crate) struct QueryIntervals {
    ranges: Vec<RangeInclusive<i64>>,
    current: Vec<RangeInclusive<i64>>,
    position: usize,
    _memory: Option<MemoryReservation>,
}
impl QueryIntervals {
    #[cfg(test)]
    fn live_ranges(&self) -> &[RangeInclusive<i64>] {
        #[cfg(target_pointer_width = "64")]
        {
            &self.ranges[..self.ranges_len as usize]
        }
        #[cfg(not(target_pointer_width = "64"))]
        {
            &self.ranges
        }
    }

    pub(crate) fn set_chunk(
        &mut self,
        chunk: &ChunkMeta,
        context: Option<&QueryContext>,
    ) -> Result<()> {
        self.set_bounds(chunk.min_time, chunk.max_time, context)
    }

    /// Rebuild the intervals overlapping one selected chunk or composite.
    ///
    /// Go adds them one by one with `Intervals.Add` for every chunk, which
    /// moves the intervals of a reversed set around and costs up to the
    /// square of their number. The result depends only on which intervals
    /// overlap, so consecutive chunks overlapping the same ones reuse it
    /// without allocating scratch memory.
    pub(crate) fn set_bounds(
        &mut self,
        min_time: i64,
        max_time: i64,
        context: Option<&QueryContext>,
    ) -> Result<()> {
        self.position = 0;
        let overlaps = |interval: &RangeInclusive<i64>, min: i64, max: i64| {
            *interval.start() <= max && *interval.end() >= min
        };
        #[cfg(not(target_pointer_width = "64"))]
        {
            #[cfg(test)]
            REBUILDS.with(|rebuilds| rebuilds.set(rebuilds.get() + 1));
            self.current.clear();
            for interval in &self.ranges {
                if let Some(context) = context {
                    context.check()?;
                }
                if overlaps(interval, min_time, max_time) {
                    add(&mut self.current, interval.clone());
                }
            }
            return Ok(());
        }
        #[cfg(target_pointer_width = "64")]
        {
            let ranges = &self.ranges[..self.ranges_len as usize];
            match self.extra {
                QueryExtra::Limited { .. } => {
                    self.current.clear();
                    for interval in ranges {
                        if let Some(context) = context {
                            context.check()?;
                        }
                        if overlaps(interval, min_time, max_time) {
                            add(&mut self.current, interval.clone());
                        }
                    }
                    Ok(())
                }
                QueryExtra::None => {
                    #[cfg(test)]
                    REBUILDS.with(|rebuilds| rebuilds.set(rebuilds.get() + 1));
                    self.current.clear();
                    for interval in ranges {
                        if let Some(context) = context {
                            context.check()?;
                        }
                        if overlaps(interval, min_time, max_time) {
                            add(&mut self.current, interval.clone());
                        }
                    }
                    self.extra = QueryExtra::Bounds {
                        min: min_time,
                        max: max_time,
                    };
                    Ok(())
                }
                QueryExtra::Bounds {
                    min: prev_min,
                    max: prev_max,
                } => {
                    let mut first_overlap: Option<usize> = None;
                    let mut mismatch: Option<usize> = None;
                    for (index, interval) in ranges.iter().enumerate() {
                        if let Some(context) = context {
                            context.check()?;
                        }
                        let cur = overlaps(interval, min_time, max_time);
                        if cur && first_overlap.is_none() {
                            first_overlap = Some(index);
                        }
                        if cur != overlaps(interval, prev_min, prev_max) {
                            mismatch = Some(index);
                            break;
                        }
                    }
                    let Some(mismatch) = mismatch else {
                        return Ok(());
                    };
                    #[cfg(test)]
                    REBUILDS.with(|rebuilds| rebuilds.set(rebuilds.get() + 1));
                    // Not built until the intervals are, should a check fail on the way.
                    self.extra = QueryExtra::None;
                    self.current.clear();
                    if let Some(start) = first_overlap {
                        for interval in &ranges[start..mismatch] {
                            if let Some(context) = context {
                                context.check()?;
                            }
                            if overlaps(interval, min_time, max_time) {
                                add(&mut self.current, interval.clone());
                            }
                        }
                    }
                    for interval in &ranges[mismatch..] {
                        if let Some(context) = context {
                            context.check()?;
                        }
                        if overlaps(interval, min_time, max_time) {
                            add(&mut self.current, interval.clone());
                        }
                    }
                    self.extra = QueryExtra::Bounds {
                        min: min_time,
                        max: max_time,
                    };
                    Ok(())
                }
            }
        }
    }

    pub(crate) fn affected(&self) -> bool {
        !self.current.is_empty()
    }

    pub(crate) fn deleted(&mut self, timestamp: i64) -> bool {
        while let Some(interval) = self.current.get(self.position as usize) {
            if interval.contains(&timestamp) {
                return true;
            }
            if timestamp <= *interval.end() {
                return false;
            }
            self.position += 1;
        }
        false
    }

    // Go checks the lower endpoint first during Seek, unlike Next.
    pub(crate) fn deleted_after_seek(&mut self, timestamp: i64) -> bool {
        while let Some(interval) = self.current.get(self.position as usize) {
            if timestamp < *interval.start() {
                return false;
            }
            if timestamp <= *interval.end() {
                return true;
            }
            self.position += 1;
        }
        false
    }
}

/// Encode a tombstone file from `(reference, intervals)` groups, like Go's
/// `tombstones.WriteFile`.
pub(crate) fn file_bytes<'a>(
    groups: impl IntoIterator<Item = (u64, &'a [RangeInclusive<i64>])>,
) -> Vec<u8> {
    let mut entries = Vec::new();
    for (reference, intervals) in groups {
        for interval in intervals {
            put_uvarint(&mut entries, reference);
            put_uvarint(
                &mut entries,
                ((*interval.start() as u64) << 1) ^ ((*interval.start() >> 63) as u64),
            );
            put_uvarint(
                &mut entries,
                ((*interval.end() as u64) << 1) ^ ((*interval.end() >> 63) as u64),
            );
        }
    }
    let mut file = Vec::with_capacity(entries.len() + 9);
    file.extend_from_slice(&TOMBSTONE_MAGIC.to_be_bytes());
    file.push(1);
    file.extend_from_slice(&entries);
    // The CRC excludes the magic and the format byte.
    file.extend_from_slice(&crate::decode::crc32c(&entries).to_be_bytes());
    file
}

const TOMBSTONE_MAGIC: u32 = 0x0130_ba30;

fn put_uvarint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push(value as u8 | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

pub(crate) fn normalize(intervals: &mut Vec<RangeInclusive<i64>>) {
    if intervals.iter().any(|r| r.start() > r.end()) {
        let mut ordered = Vec::with_capacity(intervals.len());
        for interval in intervals.drain(..) {
            add(&mut ordered, interval);
        }
        *intervals = ordered;
        return;
    }
    intervals.sort_unstable_by_key(|interval| (*interval.start(), *interval.end()));
    let mut count = 0;
    for index in 0..intervals.len() {
        let next = intervals[index].clone();
        if count > 0 && *next.start() <= intervals[count - 1].end().saturating_add(1) {
            let previous = &mut intervals[count - 1];
            *previous = *previous.start()..=(*previous.end()).max(*next.end());
        } else {
            intervals[count] = next;
            count += 1;
        }
    }
    intervals.truncate(count);
}

#[cfg(test)]
thread_local! {
    // Rebuilt chunk intervals on this thread, for tests of reversed sets.
    static REBUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    // Full canonicality scans on this thread, for tests of head inserts.
    static CANONICAL_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn is_canonical(intervals: &[RangeInclusive<i64>]) -> bool {
    #[cfg(test)]
    CANONICAL_SCANS.with(|scans| scans.set(scans.get() + 1));
    intervals.iter().all(|r| r.start() <= r.end())
        && intervals.windows(2).all(|w| w[0].end() < w[1].start())
}

// Go's sort.Search decisions matter when reversed intervals break ordering.
fn search(len: usize, mut predicate: impl FnMut(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, len);
    while low < high {
        let mid = low + (high - low) / 2;
        if predicate(mid) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    low
}

// Adapted from Prometheus tsdb/tombstones/tombstones.go (Apache-2.0).
// Preserve Intervals.Add operations even when reversed input breaks ordering.
pub(crate) fn add(intervals: &mut Vec<RangeInclusive<i64>>, next: RangeInclusive<i64>) {
    if intervals.is_empty() {
        intervals.push(next);
        return;
    }
    let start = *next.start();
    let end = *next.end();
    let first = if start == i64::MIN {
        0
    } else {
        search(intervals.len(), |i| *intervals[i].end() >= start - 1)
    };
    if first == intervals.len() {
        intervals.push(next);
        return;
    }
    let count = if end == i64::MAX {
        intervals.len() - first
    } else {
        search(intervals.len() - first, |i| {
            *intervals[first + i].start() > end + 1
        })
    };
    if count == 0 {
        intervals.insert(first, next);
        return;
    }
    intervals[first] =
        start.min(*intervals[first].start())..=end.max(*intervals[first + count - 1].end());
    intervals.drain(first + 1..first + count);
}

/// Add one interval to a head series, like Go's `MemTombstones.AddInterval`:
/// overlapping and adjacent intervals merge, so repeated deletions keep the
/// distinct intervals only. A reversed interval, or one added to noncanonical
/// intervals, keeps arrival order instead: [`IntervalSet::from_encoded`]
/// replays it like Go.
///
/// `canonical` must be [`is_canonical`] of `intervals` and is kept up to date,
/// so an insert costs no scan: `add` keeps canonical intervals canonical, and
/// a push leaves noncanonical intervals noncanonical.
pub(crate) fn add_head(
    intervals: &mut Vec<RangeInclusive<i64>>,
    canonical: &mut bool,
    next: RangeInclusive<i64>,
) {
    if *canonical && next.start() <= next.end() {
        add(intervals, next);
    } else {
        intervals.push(next);
        *canonical = false;
    }
}

pub(crate) fn covers(intervals: &[RangeInclusive<i64>], start: i64, end: i64) -> bool {
    let position = intervals.partition_point(|interval| *interval.end() < start);
    intervals
        .get(position)
        .is_some_and(|interval| *interval.start() <= start && *interval.end() >= end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::crc32c;

    fn file(payload: &[u8]) -> Vec<u8> {
        let mut bytes = vec![1, 0x30, 0xba, 0x30, 1];
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&crc32c(payload).to_be_bytes());
        bytes
    }

    #[test]
    fn block_deletion_adds_new_intervals_before_existing_ones() -> Result<()> {
        // Reference 1 holds reversed records [21, 6] then [13, 23]. Go's
        // `Block.Delete` starts from the new interval and adds those, which
        // keeps three intervals; adding the new one last would merge them.
        let records = [
            &[1u8, 42, 12][..], // ref 1, zigzag 21, 6
            &[1, 26, 46],       // ref 1, zigzag 13, 23
            &[2, 2, 4],         // ref 2, [1, 2], untouched
        ]
        .concat();
        let stones = Tombstones::from_bytes(&file(&records))?;
        let added = BTreeMap::from([(1, 0..=16), (3, 5..=7)]);
        let merged = stones.with_added(&added);
        let range = RangeInclusive::new;
        assert_eq!(
            merged.get(SeriesRef(1)),
            [range(0, 16), range(21, 6), range(13, 23)]
        );
        assert_eq!(merged.get(SeriesRef(2)), [range(1, 2)]);
        assert_eq!(merged.get(SeriesRef(3)), [range(5, 7)]);
        assert_eq!(merged.total(), 5);
        // The file round-trips in reference and interval order.
        let file = merged.to_file();
        let decoded = Tombstones::from_bytes(&file)?;
        let groups: Vec<_> = decoded.iter().map(|(r, i)| (r.get(), i.to_vec())).collect();
        assert_eq!(
            groups,
            [
                (1, vec![range(0, 16), range(21, 6), range(13, 23)]),
                (2, vec![range(1, 2)]),
                (3, vec![range(5, 7)]),
            ]
        );
        Ok(())
    }

    #[test]
    fn normalization_covers_adjacent_ranges_without_overflow() {
        let mut intervals = vec![
            i64::MAX..=i64::MAX,
            3..=5,
            0..=2,
            2..=4,
            i64::MIN..=i64::MIN,
            (i64::MAX - 1)..=(i64::MAX - 1),
            10..=12,
        ];
        normalize(&mut intervals);
        assert_eq!(
            intervals,
            [
                i64::MIN..=i64::MIN,
                0..=5,
                10..=12,
                (i64::MAX - 1)..=i64::MAX
            ]
        );
        for (start, end, expected) in [
            (0, 5, true),
            (0, 6, false),
            (2, 11, false),
            (10, 12, true),
            (i64::MIN, i64::MIN, true),
            (i64::MIN, 0, false),
            (i64::MAX - 1, i64::MAX, true),
        ] {
            assert_eq!(covers(&intervals, start, end), expected, "{start}..={end}");
        }
    }

    #[test]
    fn empty_file_has_no_deleted_samples() {
        let stones = Tombstones::from_bytes(&file(&[])).unwrap();
        for reference in [0, 1, u64::MAX] {
            for timestamp in [i64::MIN, 0, i64::MAX] {
                assert!(!stones.contains(reference, timestamp));
            }
        }
    }

    #[test]
    fn unordered_overlapping_records_stay_local_to_their_series() {
        // Series 7: [10, 20], [-5, -1], [15, 25], [30, 30]; series 8: [0, 0].
        let stones =
            Tombstones::from_bytes(&file(&[7, 20, 40, 8, 0, 0, 7, 9, 1, 7, 30, 50, 7, 60, 60]))
                .unwrap();
        for timestamp in -10..=35 {
            assert_eq!(
                stones.contains(7, timestamp),
                (-5..=-1).contains(&timestamp) || (10..=25).contains(&timestamp) || timestamp == 30,
                "timestamp {timestamp}"
            );
            assert_eq!(stones.contains(8, timestamp), timestamp == 0);
            assert!(!stones.contains(9, timestamp));
        }
    }

    #[test]
    fn full_timestamp_range_and_maximum_reference_are_valid() {
        // u64::MAX reference, zigzag i64::MIN start, zigzag i64::MAX end.
        let payload = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 1, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1,
        ];
        let stones = Tombstones::from_bytes(&file(&payload)).unwrap();
        for timestamp in [i64::MIN, -1, 0, 1, i64::MAX] {
            assert!(stones.contains(u64::MAX, timestamp));
            assert!(!stones.contains(u64::MAX - 1, timestamp));
        }
    }

    #[test]
    fn checksummed_reversed_interval_is_preserved() {
        let stones = Tombstones::from_bytes(&file(&[7, 2, 1])).unwrap();
        assert_eq!(stones.get(SeriesRef(7)), &[RangeInclusive::new(1, -1)]);
        assert_eq!(stones.total(), 1);
        assert!(!stones.contains(7, 0));
    }

    #[test]
    fn reversed_intervals_are_rebuilt_only_when_the_overlap_changes() -> Result<()> {
        use crate::ChunkRef;
        // Reference 7 holds [20, 6], [1, 3] and [30, 40], zigzag encoded.
        let stones = Tombstones::from_bytes(&file(&[7, 40, 12, 7, 2, 6, 7, 60, 80]))?;
        let chunk = |min_time, max_time| ChunkMeta {
            min_time,
            max_time,
            reference: ChunkRef(8),
        };
        let chunks = [chunk(0, 10), chunk(11, 19), chunk(30, 35), chunk(36, 40)];
        let mut state = stones
            .query_intervals(SeriesRef(7), &chunks, &(0..100), false, None)?
            .expect("reversed intervals use the ordered cursor");
        let rebuilds = || REBUILDS.with(std::cell::Cell::get);
        let before = rebuilds();
        let mut deleted = Vec::new();
        for meta in &chunks {
            state.set_chunk(meta, None)?;
            let current = state.current.clone();
            deleted.push(
                (meta.min_time..=meta.max_time)
                    .filter(|&t| state.deleted(t))
                    .count(),
            );
            // A reused selection is the rebuilt one, read from its start.
            let mut fresh = Vec::new();
            for interval in state.live_ranges() {
                if *interval.start() <= meta.max_time && *interval.end() >= meta.min_time {
                    add(&mut fresh, interval.clone());
                }
            }
            assert_eq!(current, fresh);
        }
        // The normalized order is [1, 3], [20, 6], [30, 40]: [0, 10]
        // overlaps the first, [11, 19] none, and [30, 35] and [36, 40] both
        // overlap the last, so on 64-bit the fourth chunk reuses the third's
        // intervals.
        let expected_rebuilds = if cfg!(target_pointer_width = "64") {
            3
        } else {
            4
        };
        assert_eq!(rebuilds() - before, expected_rebuilds);
        assert_eq!(deleted, [3, 0, 6, 5]);
        Ok(())
    }

    #[test]
    fn malformed_query_workspace_is_charged_and_released() {
        use crate::{ChunkRef, QueryOptions};
        let stones = Tombstones::from_bytes(&file(&[7, 2, 1])).unwrap();
        let chunks = [ChunkMeta {
            min_time: 0,
            max_time: 20,
            reference: ChunkRef(8),
        }];
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(8192),
            ..Default::default()
        });
        let state = stones
            .query_intervals(SeriesRef(7), &chunks, &(0..21), false, Some(&context))
            .unwrap();
        assert!(state.is_some());
        assert!(matches!(
            (context.reserve(8192)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        drop(state);
        let full = context.reserve(8192).unwrap();
        assert!(matches!(
            (stones.query_intervals(SeriesRef(7), &chunks, &(0..21), false, Some(&context)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        drop(full);
        assert!(context.reserve(8192).is_ok());
    }

    #[test]
    fn checksummed_incomplete_records_are_rejected() {
        for payload in [&[7][..], &[7, 0], &[7, 0, 0x80], &[7, 0, 0, 8]] {
            assert!(matches!(
                (Tombstones::from_bytes(&file(payload)))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
    }

    #[test]
    fn checksummed_overflowing_fields_are_rejected() {
        for prefix in [&[][..], &[7], &[7, 0]] {
            let mut payload = prefix.to_vec();
            payload.extend_from_slice(&[0xff; 10]);
            assert!(matches!(
                (Tombstones::from_bytes(&file(&payload)))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData("varint overflows u64"))
            ));
        }
    }

    #[test]
    fn header_errors_are_distinct_from_checksum_errors() {
        let mut bytes = file(&[]);
        bytes[0] = 0;
        assert!(matches!(
            (Tombstones::from_bytes(&bytes))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData("tombstones magic"))
        ));
        bytes[0] = 1;
        bytes[4] = 2;
        assert!(matches!(
            (Tombstones::from_bytes(&bytes))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::UnsupportedVersion {
                format: "tombstones",
                version: 2
            })
        ));
    }

    #[test]
    fn intervals_include_both_endpoints() {
        let payload = [7, 1, 2];
        let mut data = vec![1, 0x30, 0xba, 0x30, 1];
        data.extend(payload);
        data.extend(crc32c(&payload).to_be_bytes());
        let stones = Tombstones::from_bytes(&data).unwrap();
        for t in -1..=1 {
            assert!(stones.contains(7, t));
        }
        assert!(!stones.contains(7, 2));
        assert!(!stones.contains(8, 0));
        for length in 0..data.len() {
            assert!(Tombstones::from_bytes(&data[..length]).is_err());
        }
        data[6] ^= 1;
        assert!(matches!(
            (Tombstones::from_bytes(&data))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::ChecksumMismatch)
        ));
    }

    #[test]
    fn head_inserts_track_canonicality_without_rescanning() {
        // Increasing disjoint deletions of one series, as a WAL replay of
        // periodic deletes sees them. Rescanning the intervals per insert is
        // quadratic: no insert may scan them.
        let scans = || CANONICAL_SCANS.with(std::cell::Cell::get);
        let before = scans();
        let (mut intervals, mut canonical) = (Vec::new(), true);
        for i in 0..10_000i64 {
            add_head(&mut intervals, &mut canonical, 3 * i..=3 * i + 1);
        }
        assert_eq!(scans(), before, "canonicality scans");
        assert!(canonical);
        assert_eq!(intervals.len(), 10_000);
        assert_eq!(intervals.last(), Some(&(29_997..=29_998)));
    }

    #[test]
    fn head_inserts_match_a_full_canonicality_scan() {
        // The scanning version this replaces, as the reference behavior.
        fn scanned(intervals: &mut Vec<RangeInclusive<i64>>, next: RangeInclusive<i64>) {
            if next.start() <= next.end() && is_canonical(intervals) {
                add(intervals, next);
            } else {
                intervals.push(next);
            }
        }
        let inserts = [
            10..=20,
            30..=40,
            21..=29,
            5..=7,
            // Reversed: later inserts keep arrival order.
            RangeInclusive::new(50, 45),
            0..=100,
            60..=70,
            i64::MIN..=i64::MAX,
        ];
        let (mut tracked, mut canonical, mut expected) = (Vec::new(), true, Vec::new());
        for next in inserts {
            add_head(&mut tracked, &mut canonical, next.clone());
            scanned(&mut expected, next);
            assert_eq!(tracked, expected);
            assert_eq!(canonical, is_canonical(&tracked));
        }
        assert!(!canonical);
        // Starting from noncanonical intervals, valid inserts keep pushing.
        let (mut tracked, mut canonical) = (vec![5..=6, 1..=2], false);
        add_head(&mut tracked, &mut canonical, 3..=4);
        assert_eq!(tracked, [5..=6, 1..=2, 3..=4]);
        assert!(!canonical);
    }

    #[test]
    fn query_intervals_preserves_pointer_sized_cursor_field_and_state_size() {
        assert_eq!(
            std::mem::size_of::<Option<Box<QueryIntervals>>>(),
            std::mem::size_of::<usize>()
        );
        let base_size = 2 * std::mem::size_of::<Vec<RangeInclusive<i64>>>()
            + std::mem::size_of::<usize>()
            + std::mem::size_of::<Option<MemoryReservation>>();
        assert!(std::mem::size_of::<QueryIntervals>() <= base_size);
        #[cfg(target_pointer_width = "64")]
        assert_eq!(std::mem::size_of::<QueryIntervals>(), 72);
    }
}
