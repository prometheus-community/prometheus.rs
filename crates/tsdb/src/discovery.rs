//! Metadata-only label discovery shared by block, store and head queries.

use crate::{
    Block, Matcher, Result, SeriesRef,
    control::{MemoryReservation, QueryContext},
};

/// Optional limits for label-name and label-value discovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LabelHints {
    /// Maximum number of results; zero is unlimited.
    /// This truncates label output and is independent of query resource limits.
    pub limit: usize,
    /// Require the lexicographically smallest values (the default).
    /// False permits each source to stop after collecting any `limit` values.
    /// Results remain sorted. Label-name discovery always selects the smallest.
    pub limit_smallest: bool,
}

impl Default for LabelHints {
    fn default() -> Self {
        Self {
            limit: 0,
            limit_smallest: true,
        }
    }
}

impl LabelHints {
    /// Whether a source may stop once it has collected the requested value count.
    pub fn allows_early_stop(self) -> bool {
        self.limit > 0 && !self.limit_smallest
    }

    pub(crate) fn for_label(self, name: Option<&str>) -> Self {
        Self {
            limit_smallest: name.is_none() || self.limit_smallest,
            ..self
        }
    }
}

pub(crate) trait LabelCollector<'a> {
    // False means this and all later values in traversal order cannot improve.
    fn can_improve(&self, value: &str) -> bool;
    fn insert(&mut self, value: &'a str) -> Result<()>;
    fn descending(&self) -> bool {
        false
    }
    fn is_full(&self) -> bool {
        false
    }
    // True when the collector may stop once full, keeping any values rather
    // than the smallest; sources then keep Go's series reference order.
    fn stops_early(&self) -> bool {
        false
    }
    // Result limit in traversal order when later values cannot improve the
    // collector once full; None for unlimited or score-ranked collectors.
    fn ordered_limit(&self) -> Option<usize> {
        None
    }
    // Same as `ordered_limit` when every inserted value is accepted (no filter).
    fn unfiltered_ordered_limit(&self) -> Option<usize> {
        None
    }
    // Collect one block or head source; search defers its read failures.
    fn source(&mut self, collect: impl FnOnce(&mut Self) -> Result<()>) -> Result<()>
    where
        Self: Sized,
    {
        collect(self)
    }
}

pub(crate) struct LabelSet<'a> {
    values: Vec<&'a str>,
    // Unlimited sets keep values[..sorted] sorted and append new values in
    // order after it, merging when a source restarts; all values are unique.
    sorted: usize,
    // Prefix position of the previous lookup; sorted sources search forward.
    hint: usize,
    memory: MemoryReservation,
    context: QueryContext,
    limit: usize,
    limit_smallest: bool,
}

impl<'a> LabelSet<'a> {
    pub(crate) fn new(context: &QueryContext, hints: LabelHints) -> Result<Self> {
        Ok(Self {
            values: Vec::new(),
            sorted: 0,
            hint: 0,
            memory: context.reserve(0)?,
            context: context.clone(),
            limit: hints.limit,
            limit_smallest: hints.limit_smallest,
        })
    }

    pub(crate) fn can_improve(&self, value: &str) -> bool {
        self.limit == 0
            || self.values.len() < self.limit
            || (self.limit_smallest && self.values.last().is_none_or(|last| value < *last))
    }

    pub(crate) fn insert(&mut self, value: &'a str) -> Result<()> {
        self.context.check()?;
        if !self.can_improve(value) {
            return Ok(());
        }
        if self.limit == 0 {
            return self.append(value);
        }
        if let Err(position) = self.values.binary_search(&value) {
            if self.limit > 0 && self.values.len() == self.limit {
                self.values.pop();
            } else if self.values.len() == self.values.capacity() {
                let mut capacity = self.values.capacity().saturating_mul(2).max(4);
                if self.limit > 0 {
                    capacity = capacity.min(self.limit);
                }
                let additional = capacity - self.values.len();
                self.memory.grow(
                    &self.context,
                    additional
                        .checked_mul(size_of::<&str>())
                        .ok_or(crate::ErrorKind::AllocationFailed)?,
                )?;
                self.values
                    .try_reserve_exact(additional)
                    .map_err(|_| crate::ErrorKind::AllocationFailed)?;
            }
            self.values.insert(position, value);
        }
        Ok(())
    }

    // Inserting each new value into the middle moves the tail every time.
    // Every stored value stays unique, so capacity grows exactly as before.
    fn append(&mut self, value: &'a str) -> Result<()> {
        if self.find_sorted(value) {
            return Ok(());
        }
        match self.values.last() {
            Some(last) if self.values.len() > self.sorted && *last == value => return Ok(()),
            Some(last) if self.values.len() > self.sorted && *last > value => {
                self.compact();
                if self.values.binary_search(&value).is_ok() {
                    return Ok(());
                }
            }
            _ => {}
        }
        if self.values.len() == self.values.capacity() {
            let capacity = self.values.capacity().saturating_mul(2).max(4);
            let additional = capacity - self.values.len();
            self.memory.grow(
                &self.context,
                additional
                    .checked_mul(size_of::<&str>())
                    .ok_or(crate::ErrorKind::AllocationFailed)?,
            )?;
            self.values
                .try_reserve_exact(additional)
                .map_err(|_| crate::ErrorKind::AllocationFailed)?;
        }
        self.values.push(value);
        Ok(())
    }

    // Gallop from the previous position, which a sorted source passes in order.
    fn find_sorted(&mut self, value: &str) -> bool {
        let prefix = &self.values[..self.sorted];
        let mut low = if prefix.get(self.hint).is_some_and(|v| *v <= value) {
            self.hint
        } else {
            0
        };
        let mut high = low + 1;
        let mut step = 1usize;
        while high < prefix.len() && prefix[high] < value {
            low = high;
            high = high.saturating_add(step);
            step = step.saturating_mul(2);
        }
        let high = high.saturating_add(1).min(prefix.len());
        let found = prefix[low..high].binary_search(&value);
        self.hint = low + found.unwrap_or_else(|position| position);
        found.is_ok()
    }

    // Sort in place so merging runs does not allocate an uncharged buffer.
    fn compact(&mut self) {
        if self.sorted < self.values.len() {
            self.values.sort_unstable();
            self.sorted = self.values.len();
            self.hint = 0;
        }
    }

    pub(crate) fn finish(mut self) -> Vec<&'a str> {
        self.compact();
        self.values
    }

    pub(crate) fn collect_source(
        &mut self,
        hints: LabelHints,
        collect: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<()> {
        if !hints.allows_early_stop() {
            return collect(self);
        }
        let mut source = Self::new(&self.context, hints)?;
        collect(&mut source)?;
        for value in source.values.iter().copied() {
            self.insert(value)?;
        }
        Ok(())
    }
}

impl<'a> LabelCollector<'a> for LabelSet<'a> {
    fn can_improve(&self, value: &str) -> bool {
        self.can_improve(value)
    }
    fn insert(&mut self, value: &'a str) -> Result<()> {
        self.insert(value)
    }
    fn is_full(&self) -> bool {
        self.stops_early() && self.values.len() == self.limit
    }
    fn stops_early(&self) -> bool {
        !self.limit_smallest && self.limit > 0
    }
    fn ordered_limit(&self) -> Option<usize> {
        (self.limit > 0 && self.limit_smallest).then_some(self.limit)
    }
    fn unfiltered_ordered_limit(&self) -> Option<usize> {
        self.ordered_limit()
    }
}

pub(crate) fn block_labels<'a>(
    block: &'a Block,
    name: Option<&str>,
    matchers: &[Matcher],
    context: &QueryContext,
    output: &mut impl LabelCollector<'a>,
) -> Result<()> {
    context.check()?;
    let index = block.index();
    if let Some(name) = name {
        // A matcher on the requested label can be evaluated directly on values.
        if matchers.iter().all(|matcher| matcher.name() == name) {
            let values = index.label_values_iter(name);
            return if output.descending() {
                collect_sorted(values.rev(), matchers, context, output)
            } else {
                collect_sorted(values, matchers, context, output)
            };
        }
        // Like Go, filter candidates before evaluating any postings.
        let is_candidate = |value: &str| {
            matchers
                .iter()
                .filter(|m| m.name() == name)
                .all(|m| m.matches(value))
        };
        // One pass evaluates the matchers on every value and bounds the
        // candidates, so the passes below visit only the accepted range.
        let span = index.label_values_span(name, b"");
        let mut bounds: Option<(usize, usize)> = None;
        for (pos, (_, value)) in index.label_value_entries_in(span).enumerate() {
            if pos % 1024 == 0 {
                context.check()?;
            }
            if is_candidate(value) {
                bounds = Some((bounds.map_or(pos, |(first, _)| first), pos));
            }
        }
        let Some((first, last)) = bounds else {
            return Ok(());
        };
        let subspan = span.slice(first..last + 1);
        let candidates = || {
            index
                .label_value_entries_in(subspan)
                .filter(move |(_, value)| is_candidate(value))
        };
        let references = crate::query::matching_references(block, matchers, context)?;
        if name.is_empty() {
            // Go intersects the all-postings key ("", "") with the matched series;
            // no series stores a label with the empty name.
            if !references.values.is_empty() {
                output.insert("")?;
            }
            return Ok(());
        }
        // Go intersects each candidate's postings with the matched series and
        // never reads series records here.
        let references = &references.values[..];
        if !output.stops_early() {
            // Like Go, read every candidate's postings before collecting any
            // value: a corrupt list fails this block before a limit could skip
            // it, and before search scores values of a block it then drops.
            // Validated lists are cached, so the second read is cheap.
            for (entry, _) in candidates() {
                context.check()?;
                index.postings_at(entry)?;
            }
            // Go orders values by their first match only to stop at an
            // arbitrary limit. Otherwise its result is sorted, so visit values
            // in order: collectors append without re-sorting and stop at the
            // first value that cannot improve a limited result.
            return if output.descending() {
                collect_intersecting(index, candidates().rev(), references, context, output)
            } else {
                collect_intersecting(index, candidates(), references, context, output)
            };
        }
        // Values follow their first match, like Go's FindIntersectingPostings.
        let mut memory = context.reserve(0)?;
        let mut found = Vec::new();
        for (entry, value) in candidates() {
            context.check()?;
            let first = first_common(references, index.postings_at(entry)?.as_bytes());
            if let Some(first) = first {
                crate::store::reserve_slot(&mut found, &mut memory, context)?;
                found.push((first, value));
            }
        }
        found.sort_unstable_by_key(|&(first, _)| first);
        for (_, value) in found {
            output.insert(value)?;
            if output.is_full() {
                break;
            }
        }
        return Ok(());
    } else if matchers.is_empty() {
        let names = index.label_names_iter();
        return if output.descending() {
            collect_sorted(names.rev(), &[], context, output)
        } else {
            collect_sorted(names, &[], context, output)
        };
    }
    // Label names, like Go's LabelNamesFor, come from the matched series
    // records: deduplicate up to 32 distinct symbol positions on the stack
    // (zero heap scratch, skipping label values), and stream directly into
    // `output` if more distinct names appear.
    let references = crate::query::matching_references(block, matchers, context)?;
    let mut small = [0usize; 32];
    let mut small_len = 0usize;
    let mut overflow = false;
    for &reference in &references.values {
        context.check()?;
        index.visit_label_name_positions(reference, |position| {
            if overflow {
                return Ok(());
            }
            if let Err(slot) = small[..small_len].binary_search(&position) {
                if small_len < small.len() {
                    small.copy_within(slot..small_len, slot + 1);
                    small[slot] = position;
                    small_len += 1;
                } else {
                    overflow = true;
                }
            }
            Ok(())
        })?;
        if overflow {
            break;
        }
    }
    if overflow {
        for &reference in &references.values {
            context.check()?;
            index.visit_label_name_positions(reference, |position| {
                output.insert(index.symbol_at(position))
            })?;
            if output.is_full() {
                break;
            }
        }
        return Ok(());
    }
    // Symbols are sorted and unique, so positions order like the names.
    let names = small[..small_len]
        .iter()
        .map(|&position| index.symbol_at(position));
    if output.descending() {
        collect_sorted(names.rev(), &[], context, output)
    } else {
        collect_sorted(names, &[], context, output)
    }
}

fn collect_intersecting<'a>(
    index: &'a crate::Index,
    candidates: impl Iterator<Item = (crate::index::PostingsOffset, &'a str)>,
    references: &[SeriesRef],
    context: &QueryContext,
    output: &mut impl LabelCollector<'a>,
) -> Result<()> {
    for (entry, value) in candidates {
        context.check()?;
        if !output.can_improve(value) {
            break;
        }
        if first_common(references, index.postings_at(entry)?.as_bytes()).is_some() {
            output.insert(value)?;
        }
    }
    // The candidate filter can skip a long tail of values between checks.
    context.check()
}

// The first reference in both sorted lists, galloping over the longer gaps.
fn first_common(references: &[SeriesRef], list: &[[u8; 4]]) -> Option<SeriesRef> {
    let reference = |bytes: &[u8; 4]| SeriesRef(u64::from(u32::from_be_bytes(*bytes)));
    let (mut left, mut right) = (0, 0);
    while left < references.len() && right < list.len() {
        let current = reference(&list[right]);
        match references[left].cmp(&current) {
            std::cmp::Ordering::Equal => return Some(current),
            std::cmp::Ordering::Less => {
                left += gallop(&references[left..], |r| *r < current);
            }
            std::cmp::Ordering::Greater => {
                let target = references[left];
                right += gallop(&list[right..], |bytes| reference(bytes) < target);
            }
        }
    }
    None
}

// The first position of `items` whose `before` is false, for a predicate that
// holds for a prefix only.
fn gallop<T>(items: &[T], before: impl Fn(&T) -> bool) -> usize {
    let mut step = 1;
    while step < items.len() && before(&items[step]) {
        step *= 2;
    }
    let end = items.len().min(step + 1);
    step / 2 + items[step / 2..end].partition_point(before)
}

fn collect_sorted<'a>(
    values: impl Iterator<Item = &'a str>,
    matchers: &[Matcher],
    context: &QueryContext,
    output: &mut impl LabelCollector<'a>,
) -> Result<()> {
    for value in values {
        context.check()?;
        if !output.can_improve(value) {
            break;
        }
        if matchers.iter().all(|matcher| matcher.matches(value)) {
            output.insert(value)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;
    use crate::QueryOptions;

    #[test]
    fn sorted_unique_values_survive_growth_failure_and_release_memory() {
        let limit = 4 * size_of::<&str>();
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(limit),
            ..Default::default()
        });
        let mut values = LabelSet::new(&context, LabelHints::default()).unwrap();
        for value in ["東京", "", "z", "a", "a", "東京", ""] {
            values.insert(value).unwrap();
        }
        values.compact();
        assert_eq!(values.values, ["", "a", "z", "東京"]);
        assert!(matches!(
            (values.insert("b")).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        values.compact();
        assert_eq!(values.values, ["", "a", "z", "東京"]);
        assert!(context.reserve(1).is_err());
        drop(values);
        assert!(context.reserve(limit).is_ok());
    }

    #[test]
    fn limited_collection_replaces_larger_values_without_growing() {
        let limit = 2 * size_of::<&str>();
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(limit),
            ..Default::default()
        });
        let mut values = LabelSet::new(
            &context,
            LabelHints {
                limit: 2,
                ..Default::default()
            },
        )
        .unwrap();
        for value in ["東京", "z", "z", "b", "a", "b", "", "東京"] {
            values.insert(value).unwrap();
        }
        assert_eq!(values.values, ["", "a"]);
        assert_eq!(values.values.capacity(), 2);
        assert!(context.reserve(1).is_err());
    }

    #[test]
    fn arbitrary_limits_keep_first_unique_values_and_merge_each_source() {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(4 * size_of::<&str>()),
            ..Default::default()
        });
        let hints = LabelHints {
            limit: 2,
            limit_smallest: false,
        };
        let mut merged = LabelSet::new(
            &context,
            LabelHints {
                limit_smallest: true,
                ..hints
            },
        )
        .unwrap();
        for input in [["z", "z", "y", "a"], ["x", "b", "a", "a"]] {
            merged
                .collect_source(hints, |source| {
                    for value in input {
                        source.insert(value)?;
                        if source.is_full() {
                            break;
                        }
                    }
                    assert_eq!(source.values.len(), 2);
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(merged.values, ["b", "x"]);
        // Failed source collection releases its reservation without publishing values.
        assert!(
            merged
                .collect_source(hints, |source| {
                    source.insert("a")?;
                    Err(ErrorKind::InvalidData("source failure").into())
                })
                .is_err()
        );
        assert_eq!(merged.values, ["b", "x"]);
        assert!(context.reserve(2 * size_of::<&str>()).is_ok());
        drop(merged);
        assert!(context.reserve(4 * size_of::<&str>()).is_ok());
    }

    #[test]
    fn first_common_matches_a_linear_scan() {
        // Deterministic sorted lists with dense runs and long gaps.
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..500 {
            let mut lists = [Vec::new(), Vec::new()];
            for list in &mut lists {
                let mut value = next() % 8;
                for _ in 0..next() % 40 {
                    value += 1 + if next() % 4 == 0 { next() % 100 } else { 0 };
                    list.push(value as u32);
                }
            }
            let references: Vec<SeriesRef> =
                lists[0].iter().map(|&r| SeriesRef(u64::from(r))).collect();
            let bytes: Vec<[u8; 4]> = lists[1].iter().map(|r| r.to_be_bytes()).collect();
            let expected = lists[1]
                .iter()
                .find(|r| lists[0].contains(r))
                .map(|&r| SeriesRef(u64::from(r)));
            assert_eq!(first_common(&references, &bytes), expected, "{lists:?}");
        }
        assert_eq!(first_common(&[], &[1u32.to_be_bytes()]), None);
        assert_eq!(first_common(&[SeriesRef(1)], &[]), None);
    }

    #[test]
    fn only_arbitrary_limits_stop_early() {
        let context = QueryContext::new(QueryOptions::default());
        for (limit, limit_smallest, expected) in [
            (0, true, false),
            (0, false, false),
            (2, true, false),
            (2, false, true),
        ] {
            let values = LabelSet::new(
                &context,
                LabelHints {
                    limit,
                    limit_smallest,
                },
            )
            .unwrap();
            assert_eq!(LabelCollector::stops_early(&values), expected);
        }
    }

    #[test]
    fn cancellation_applies_to_duplicates_and_values_beyond_the_limit() {
        let options = QueryOptions::default();
        let token = options.cancellation.clone();
        let context = QueryContext::new(options);
        let mut values = LabelSet::new(
            &context,
            LabelHints {
                limit: 1,
                ..Default::default()
            },
        )
        .unwrap();
        values.insert("a").unwrap();
        token.cancel();
        assert!(matches!(
            (values.insert("a")).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(matches!(
            (values.insert("z")).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert_eq!(values.values, ["a"]);
    }
}
