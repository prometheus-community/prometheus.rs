//! Metadata search with deterministic relevance scoring and bounded output.
use crate::ErrorKind;
use std::{cmp::Ordering, fmt, iter::FusedIterator};

use crate::{
    Error, Result,
    control::{MemoryReservation, QueryContext},
    discovery::LabelCollector,
};

/// Ordering for scored label-name or label-value search results.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SearchOrder {
    /// Ascending label text, independent of score.
    #[default]
    ValueAsc,
    /// Descending label text, independent of score.
    ValueDesc,
    /// Descending score, with ascending label text breaking equal-score ties.
    ScoreDesc,
}

/// A borrowed scoring callback; `None` rejects a value.
pub type SearchFilter<'f> = dyn Fn(&str) -> Option<f64> + Sync + 'f;

/// Filtering, ranking and output limits for metadata search.
///
/// A filter returns `None` to reject a value, or a finite score in `[0, 1]`.
/// Other accepted scores fail the search; Go documents the range but does not
/// check it. Scores must be the same for a value across calls and sources.
/// Search does not promise a particular number or order of filter calls.
#[derive(Clone, Copy, Default)]
pub struct SearchHints<'f> {
    /// Relevance function; absent means accept every value with score 1.
    pub filter: Option<&'f SearchFilter<'f>>,
    /// Maximum unique results after ranking; zero is unlimited.
    pub limit: usize,
    /// Requested order, defaulting to ascending label text.
    pub order: SearchOrder,
}
impl fmt::Debug for SearchHints<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchHints")
            .field("filter", &self.filter.is_some())
            .field("limit", &self.limit)
            .field("order", &self.order)
            .finish()
    }
}

/// One borrowed label name or value and its relevance score.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SearchResult<'a> {
    /// Label name or value, borrowing the opened database.
    pub value: &'a str,
    /// Finite relevance score in `[0, 1]`.
    pub score: f64,
}

/// Ranked, unique metadata results followed by any deferred source failure.
///
/// Collection and ranking happen when search is called. Results borrow the
/// database, but not the scoring function or querier. Query working-memory
/// reservations remain held until this iterator is dropped or its results are
/// exhausted. Drop replaces Go's explicit `Close`; no file handles are opened.
/// Series/sample quotas and chunk-byte limits do not apply to metadata output.
///
/// Like Go's merged search, a source (a block or the head) whose index read
/// fails contributes no results. Surviving results are ranked and limited as
/// if that source were absent; the failure is then reported once, as the last
/// item. Several failures use [`ErrorKind::SearchSources`] in source order.
/// Cancellation, deadlines, query limits, allocation failures and invalid
/// filter scores fail the call instead. Like Go's materialized result sets,
/// iteration does not observe cancellation: no work remains after collection.
pub struct SearchResults<'a> {
    values: std::vec::IntoIter<SearchResult<'a>>,
    memory: Option<MemoryReservation>,
    error: Option<Error>,
    // The deferred errors' charge, released when the error is taken.
    error_memory: Option<MemoryReservation>,
}
impl SearchResults<'_> {
    fn release(&mut self) {
        self.values = Vec::new().into_iter();
        self.memory = None;
    }
}
impl<'a> Iterator for SearchResults<'a> {
    type Item = Result<SearchResult<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(value) = self.values.next() {
            if self.values.len() == 0 {
                self.release();
            }
            return Some(Ok(value));
        }
        self.release();
        self.error_memory = None;
        self.error.take().map(Err)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.values.len() + usize::from(self.error.is_some());
        (len, Some(len))
    }
}
impl FusedIterator for SearchResults<'_> {}

pub(crate) struct SearchCollector<'a, 'f> {
    values: Vec<SearchResult<'a>>,
    // Results of the current source, merged into `values` once it succeeds.
    pending: Vec<SearchResult<'a>>,
    // Values in `values` and `pending` when unlimited: deduplicating there by
    // a sorted insert is quadratic, and `finish` sorts once anyway.
    seen: std::collections::HashSet<&'a str>,
    pending_seen: std::collections::HashSet<&'a str>,
    staging: bool,
    // A collector-side failure, such as an invalid score, is never deferred.
    fatal: bool,
    errors: Vec<Error>,
    // Retained results, handed to `SearchResults`.
    memory: MemoryReservation,
    // Working space released by `finish`: `pending` and both `seen` sets.
    pending_memory: MemoryReservation,
    seen_memory: MemoryReservation,
    // `errors`, kept by `SearchResults` while it holds the deferred error.
    errors_memory: MemoryReservation,
    context: QueryContext,
    hints: SearchHints<'f>,
    value_order: Option<Ordering>,
}
impl<'a, 'f> SearchCollector<'a, 'f> {
    pub(crate) fn new(context: &QueryContext, hints: SearchHints<'f>) -> Result<Self> {
        Ok(Self {
            values: Vec::new(),
            pending: Vec::new(),
            seen: std::collections::HashSet::new(),
            pending_seen: std::collections::HashSet::new(),
            staging: false,
            fatal: false,
            errors: Vec::new(),
            memory: context.reserve(0)?,
            pending_memory: context.reserve(0)?,
            seen_memory: context.reserve(0)?,
            errors_memory: context.reserve(0)?,
            context: context.clone(),
            hints,
            value_order: match hints.order {
                SearchOrder::ValueAsc => Some(Ordering::Less),
                SearchOrder::ValueDesc => Some(Ordering::Greater),
                SearchOrder::ScoreDesc if hints.filter.is_none() => Some(Ordering::Less),
                SearchOrder::ScoreDesc => None,
            },
        })
    }
    // Report a merge member's trailing failure after the surviving results,
    // as Go joins it once every input is drained. Nested joins are flattened,
    // keeping source order.
    pub(crate) fn defer_error(&mut self, error: Error) -> Result<()> {
        match error.into_kind() {
            ErrorKind::SearchSources(errors) => {
                for error in errors {
                    self.defer_error(error)?;
                }
                Ok(())
            }
            kind => {
                crate::store::reserve_slot(
                    &mut self.errors,
                    &mut self.errors_memory,
                    &self.context,
                )?;
                self.errors.push(kind.into());
                Ok(())
            }
        }
    }
    pub(crate) fn finish(mut self) -> Result<SearchResults<'a>> {
        self.context.check()?;
        // Unlimited collection deduplicates in value order; rank it once here.
        if self.hints.limit == 0 {
            self.values
                .sort_unstable_by(|a, b| compare(self.hints.order, a, b));
        }
        self.context.check()?;
        // The deferred error, lone or joined, keeps the errors' charge.
        let error_memory = (!self.errors.is_empty()).then_some(self.errors_memory);
        let error = match self.errors.len() {
            0 | 1 => self.errors.pop(),
            _ => Some(ErrorKind::SearchSources(self.errors).into()),
        };
        Ok(SearchResults {
            values: self.values.into_iter(),
            memory: Some(self.memory),
            error,
            error_memory,
        })
    }
    fn improves(&self, values: &[SearchResult<'_>], value: &str) -> bool {
        let Some(order) = self.value_order else {
            return true;
        };
        self.hints.limit == 0
            || values.len() < self.hints.limit
            || values
                .last()
                .is_none_or(|last| value.cmp(last.value) == order)
    }
    fn score(&mut self, value: &'a str) -> Result<()> {
        self.context.check()?;
        if !self.can_improve(value) {
            return Ok(());
        }
        // Score each value once, not once per series or block that has it.
        if self.kept(value) {
            return Ok(());
        }
        let Some(score) = self.hints.filter.map_or(Some(1.0), |filter| filter(value)) else {
            self.context.check()?;
            return Ok(());
        };
        self.context.check()?;
        if !score.is_finite() || !(0.0..=1.0).contains(&score) {
            return Err(ErrorKind::InvalidData(
                "search filter score must be finite and between zero and one",
            )
            .into());
        }
        let (target, memory, seen) = if self.staging {
            (
                &mut self.pending,
                &mut self.pending_memory,
                &mut self.pending_seen,
            )
        } else {
            (&mut self.values, &mut self.memory, &mut self.seen)
        };
        store(
            target,
            memory,
            seen,
            &mut self.seen_memory,
            self.hints,
            SearchResult { value, score },
            &self.context,
        )
    }
}

impl<'a> SearchCollector<'a, '_> {
    /// Whether a result for `value` is already kept. An unlimited search keeps
    /// the first result per value; a limited one at most `limit` results,
    /// found by binary search when sorted by value. Results ranked by score
    /// cannot be searched by value, and scanning them for every candidate
    /// costs more than scoring it, so those are scored and the sorted insert
    /// drops the duplicate. A value kept from an earlier source needs no
    /// staged copy: merging keeps the same best results.
    fn kept(&self, value: &str) -> bool {
        if self.hints.limit == 0 {
            return self.seen.contains(value) || self.staging && self.pending_seen.contains(value);
        }
        let held = |values: &[SearchResult<'_>]| match self.hints.order {
            SearchOrder::ValueAsc => values
                .binary_search_by(|item| item.value.cmp(value))
                .is_ok(),
            SearchOrder::ValueDesc => values
                .binary_search_by(|item| value.cmp(item.value))
                .is_ok(),
            SearchOrder::ScoreDesc => false,
        };
        held(&self.values) || self.staging && held(&self.pending)
    }

    /// Keep a result that another collector scored with the same hints,
    /// without calling the filter again: a filter returns the same score
    /// for a value in every source, so merged searches score each value once.
    pub(crate) fn insert_scored(&mut self, result: SearchResult<'a>) -> Result<()> {
        let stored = (|| {
            self.context.check()?;
            if !self.can_improve(result.value) || self.kept(result.value) {
                return Ok(());
            }
            let (target, memory, seen) = if self.staging {
                (
                    &mut self.pending,
                    &mut self.pending_memory,
                    &mut self.pending_seen,
                )
            } else {
                (&mut self.values, &mut self.memory, &mut self.seen)
            };
            store(
                target,
                memory,
                seen,
                &mut self.seen_memory,
                self.hints,
                result,
                &self.context,
            )
        })();
        self.fatal |= stored.is_err();
        stored
    }
}

// Errors that stop the whole search, as opposed to one source's read failure.
fn fatal(error: &Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::Cancelled
            | ErrorKind::DeadlineExceeded
            | ErrorKind::LimitExceeded { .. }
            | ErrorKind::AllocationFailed
    )
}

fn store<'a>(
    values: &mut Vec<SearchResult<'a>>,
    memory: &mut MemoryReservation,
    seen: &mut std::collections::HashSet<&'a str>,
    seen_memory: &mut MemoryReservation,
    hints: SearchHints<'_>,
    result: SearchResult<'a>,
    context: &QueryContext,
) -> Result<()> {
    if hints.limit == 0 {
        if seen.contains(result.value) {
            return Ok(());
        }
        reserve_seen(seen, seen_memory, context)?;
        reserve_result(values, memory, hints, context)?;
        seen.insert(result.value);
        values.push(result);
        return Ok(());
    }
    let Err(position) = values.binary_search_by(|item| compare(hints.order, item, &result)) else {
        return Ok(());
    };
    if hints.limit > 0 && values.len() == hints.limit {
        if position == values.len() {
            return Ok(());
        }
        values.pop();
    } else {
        reserve_result(values, memory, hints, context)?;
    }
    values.insert(position, result);
    Ok(())
}

// Room for one more unique value, charged before the table grows.
//
// Growing a full table for one more value at most doubles its capacity:
// the standard set rounds `capacity + 1` up to a power-of-two bucket count at
// a 7/8 load factor, or to at most 7 slots for small tables. Charging
// `2 * (capacity + 1) + 4` slots therefore covers the new table, slightly
// over-charging when the allocator grows it less.
fn reserve_seen(
    seen: &mut std::collections::HashSet<&str>,
    memory: &mut MemoryReservation,
    context: &QueryContext,
) -> Result<()> {
    let capacity = seen.capacity();
    if seen.len() < capacity {
        return Ok(());
    }
    let bound = capacity
        .checked_add(1)
        .and_then(|n| n.checked_mul(2))
        .and_then(|n| n.checked_add(4))
        .ok_or_else(crate::error::allocation_failed)?;
    // A hash set slot holds the reference and one control byte.
    memory.grow(
        context,
        (bound - capacity)
            .checked_mul(size_of::<&str>() + 1)
            .ok_or_else(crate::error::allocation_failed)?,
    )?;
    seen.try_reserve(1)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    Ok(())
}

// Room for one more result, growing and charging capacity geometrically.
fn reserve_result(
    values: &mut Vec<SearchResult<'_>>,
    memory: &mut MemoryReservation,
    hints: SearchHints<'_>,
    context: &QueryContext,
) -> Result<()> {
    if values.len() < values.capacity() {
        return Ok(());
    }
    let mut capacity = values.capacity().saturating_mul(2).max(4);
    if hints.limit > 0 {
        capacity = capacity.min(hints.limit);
    }
    let additional = capacity - values.len();
    memory.grow(
        context,
        additional
            .checked_mul(size_of::<SearchResult<'_>>())
            .ok_or_else(crate::error::allocation_failed)?,
    )?;
    values
        .try_reserve_exact(additional)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    Ok(())
}

fn compare(order: SearchOrder, a: &SearchResult<'_>, b: &SearchResult<'_>) -> Ordering {
    match order {
        SearchOrder::ValueAsc => a.value.cmp(b.value),
        SearchOrder::ValueDesc => b.value.cmp(a.value),
        SearchOrder::ScoreDesc => b
            .score
            .partial_cmp(&a.score)
            .expect("validated finite scores")
            .then_with(|| a.value.cmp(b.value)),
    }
}
impl<'a> LabelCollector<'a> for SearchCollector<'a, '_> {
    fn descending(&self) -> bool {
        self.hints.limit > 0 && self.hints.order == SearchOrder::ValueDesc
    }
    fn ordered_limit(&self) -> Option<usize> {
        (self.hints.limit > 0 && self.hints.order != SearchOrder::ScoreDesc)
            .then_some(self.hints.limit)
    }
    fn can_improve(&self, value: &str) -> bool {
        // A staged value must also beat the results kept from earlier sources.
        self.improves(&self.values, value) && (!self.staging || self.improves(&self.pending, value))
    }
    fn insert(&mut self, value: &'a str) -> Result<()> {
        let result = self.score(value);
        self.fatal |= result.is_err();
        result
    }
    fn source(&mut self, collect: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        // The first contributing source writes directly; a failure then clears it.
        self.staging = !self.values.is_empty();
        self.fatal = false;
        let result = collect(self);
        let staged = std::mem::replace(&mut self.staging, false);
        match result {
            Ok(()) if staged => {
                let mut pending = std::mem::take(&mut self.pending);
                for result in pending.drain(..) {
                    store(
                        &mut self.values,
                        &mut self.memory,
                        &mut self.seen,
                        &mut self.seen_memory,
                        self.hints,
                        result,
                        &self.context,
                    )?;
                }
                self.pending = pending;
                self.pending_seen.clear();
                Ok(())
            }
            Ok(()) => Ok(()),
            Err(error) if self.fatal || fatal(&error) => Err(error),
            Err(error) => {
                if staged {
                    self.pending.clear();
                    self.pending_seen.clear();
                } else {
                    self.values.clear();
                    self.seen.clear();
                }
                crate::store::reserve_slot(
                    &mut self.errors,
                    &mut self.errors_memory,
                    &self.context,
                )?;
                self.errors.push(error);
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CancellationToken, QueryOptions};

    #[test]
    fn ranked_limit_replaces_candidates_within_a_fixed_budget() -> Result<()> {
        let limit = 3 * size_of::<SearchResult<'_>>();
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(limit),
            ..Default::default()
        });
        let score = |value: &str| Some(value.len() as f64 / 6.0);
        let mut output = SearchCollector::new(
            &context,
            SearchHints {
                filter: Some(&score),
                limit: 3,
                order: SearchOrder::ScoreDesc,
            },
        )?;
        for value in ["zz", "a", "bb", "東京", "c", "bb", ""] {
            output.insert(value)?;
        }
        let mut results = output.finish()?;
        assert!(context.reserve(1).is_err());
        assert_eq!(results.next().unwrap()?.value, "東京");
        assert_eq!(results.next().unwrap()?.value, "bb");
        assert_eq!(results.next().unwrap()?.value, "zz");
        let _reused = context.reserve(limit)?;
        assert!(results.next().is_none());
        Ok(())
    }

    #[test]
    fn invalid_accepted_scores_fail_without_retaining_output() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(0),
            ..Default::default()
        });
        for score in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 1.1] {
            let filter = |_: &str| Some(score);
            let mut output = SearchCollector::new(
                &context,
                SearchHints {
                    filter: Some(&filter),
                    ..Default::default()
                },
            )?;
            assert!(matches!(
                (output.insert("x")).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData(
                    "search filter score must be finite and between zero and one"
                ))
            ));
        }
        let filter = |_: &str| None;
        let mut output = SearchCollector::new(
            &context,
            SearchHints {
                filter: Some(&filter),
                ..Default::default()
            },
        )?;
        output.insert("rejected")?;
        assert!(output.finish()?.next().is_none());
        Ok(())
    }

    #[test]
    fn cancellation_inside_filter_is_checked_before_retaining_or_rejecting() -> Result<()> {
        for accepted in [false, true] {
            let cancellation = CancellationToken::new();
            let context = QueryContext::new(QueryOptions {
                cancellation: cancellation.clone(),
                ..Default::default()
            });
            let filter = |_: &str| {
                cancellation.cancel();
                accepted.then_some(0.5)
            };
            let mut output = SearchCollector::new(
                &context,
                SearchHints {
                    filter: Some(&filter),
                    ..Default::default()
                },
            )?;
            assert!(matches!(
                (output.insert("x")).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::Cancelled)
            ));
        }
        Ok(())
    }

    #[test]
    fn failed_sources_contribute_nothing_and_report_in_order() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(4 * size_of::<SearchResult<'_>>() + 2 * size_of::<Error>()),
            ..Default::default()
        });
        let hints = SearchHints {
            limit: 2,
            ..Default::default()
        };
        let mut output = SearchCollector::new(&context, hints)?;
        // A failing first source writes directly and is cleared.
        output.source(|o| {
            o.insert("a")?;
            Err(ErrorKind::UnexpectedEof.into())
        })?;
        output.source(|o| o.insert("c").and_then(|()| o.insert("b")))?;
        // A staged failure cannot evict retained values.
        output.source(|o| {
            o.insert("a")?;
            Err(ErrorKind::ChecksumMismatch.into())
        })?;
        output.source(|o| o.insert("d").and_then(|()| o.insert("b")))?;
        assert!(matches!(
            (output.source(|_| Err(ErrorKind::Cancelled.into())))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        let results = output.finish()?;
        assert_eq!(results.size_hint(), (3, Some(3)));
        let items = results.collect::<Vec<_>>();
        assert_eq!(items[0].as_ref().unwrap().value, "b");
        assert_eq!(items[1].as_ref().unwrap().value, "c");
        assert!(matches!(
            (items[2].as_ref().unwrap_err()).kind(),
            ErrorKind::SearchSources(errors)
                if matches!(errors.iter().map(crate::Error::kind).collect::<Vec<_>>().as_slice(), [ErrorKind::UnexpectedEof, ErrorKind::ChecksumMismatch])
        ));
        assert!(context.reserve(4 * size_of::<SearchResult<'_>>()).is_ok());
        Ok(())
    }

    #[test]
    fn unlimited_search_charges_seen_values_before_allocating() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(0),
            ..Default::default()
        });
        let mut output = SearchCollector::new(&context, SearchHints::default())?;
        assert!(matches!(
            output.insert("a").as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            })
        ));
        assert_eq!(output.seen.capacity(), 0);
        assert_eq!(context.reserved(), 0);
        Ok(())
    }

    #[test]
    fn finish_releases_working_sets_and_keeps_only_results() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(1 << 20),
            ..Default::default()
        });
        let mut output = SearchCollector::new(&context, SearchHints::default())?;
        output.source(|o| o.insert("a").and_then(|()| o.insert("b")))?;
        // A staged second source fills `pending` and `pending_seen`.
        output.source(|o| o.insert("c").and_then(|()| o.insert("a")))?;
        output.source(|o| {
            o.insert("d")?;
            Err(ErrorKind::UnexpectedEof.into())
        })?;
        let kept = 4 * size_of::<SearchResult<'_>>() + size_of::<Error>();
        assert!(context.reserved() > kept);
        let mut results = output.finish()?;
        // Only the four result slots and the deferred error stay charged.
        assert_eq!(context.reserved(), kept);
        assert_eq!(results.next().unwrap()?.value, "a");
        assert_eq!(results.by_ref().count(), 3);
        assert_eq!(context.reserved(), 0);
        Ok(())
    }

    #[test]
    fn joined_errors_stay_charged_until_they_are_taken() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(1 << 20),
            ..Default::default()
        });
        let mut output = SearchCollector::new(&context, SearchHints::default())?;
        output.source(|o| o.insert("a"))?;
        for _ in 0..2 {
            output.source(|o| {
                o.insert("b")?;
                Err(ErrorKind::UnexpectedEof.into())
            })?;
        }
        let mut results = output.finish()?;
        let values = 4 * size_of::<SearchResult<'_>>();
        let errors = 2 * size_of::<Error>();
        assert_eq!(context.reserved(), values + errors);
        assert_eq!(results.next().unwrap()?.value, "a");
        // The values are released; the joined error is still held.
        assert_eq!(context.reserved(), errors);
        assert!(results.next().unwrap().is_err());
        assert_eq!(context.reserved(), 0);
        Ok(())
    }

    #[test]
    fn limited_search_scores_a_kept_value_once() -> Result<()> {
        let context = QueryContext::new(QueryOptions::default());
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let filter = |value: &str| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Some(value.len() as f64 / 4.0)
        };
        for (order, expected) in [
            (SearchOrder::ValueAsc, 3),
            (SearchOrder::ValueDesc, 3),
            // Score-ranked results are not searched by value.
            (SearchOrder::ScoreDesc, 7),
        ] {
            calls.store(0, std::sync::atomic::Ordering::Relaxed);
            let mut output = SearchCollector::new(
                &context,
                SearchHints {
                    filter: Some(&filter),
                    limit: 3,
                    order,
                },
            )?;
            for value in ["bb", "a", "ccc", "bb", "a", "ccc", "bb"] {
                output.insert(value)?;
            }
            assert_eq!(
                calls.load(std::sync::atomic::Ordering::Relaxed),
                expected,
                "{order:?}"
            );
            let mut values: Vec<_> = output.finish()?.map(|r| r.unwrap().value).collect();
            values.sort_unstable();
            assert_eq!(values, ["a", "bb", "ccc"], "{order:?}");
        }
        Ok(())
    }

    #[test]
    fn scored_results_keep_their_score_without_the_filter() -> Result<()> {
        let context = QueryContext::new(QueryOptions::default());
        let filter = |_: &str| -> Option<f64> { panic!("scored results are not filtered again") };
        for limit in [0, 2] {
            let mut output = SearchCollector::new(
                &context,
                SearchHints {
                    filter: Some(&filter),
                    limit,
                    order: SearchOrder::ScoreDesc,
                },
            )?;
            for (value, score) in [("a", 0.25), ("b", 0.75), ("a", 0.25), ("c", 0.5)] {
                output.insert_scored(SearchResult { value, score })?;
            }
            let results: Vec<_> = output.finish()?.map(|r| r.unwrap()).collect();
            let expected = [("b", 0.75), ("c", 0.5), ("a", 0.25)];
            assert_eq!(results.len(), if limit == 0 { 3 } else { 2 });
            for (result, (value, score)) in results.iter().zip(expected) {
                assert_eq!((result.value, result.score), (value, score));
            }
        }
        Ok(())
    }

    #[test]
    fn signed_zero_scores_tie_by_value_and_preserve_bits() -> Result<()> {
        let context = QueryContext::new(QueryOptions::default());
        let filter = |value: &str| Some(if value == "a" { -0.0 } else { 0.0 });
        for limit in [0, 1, 2] {
            let mut output = SearchCollector::new(
                &context,
                SearchHints {
                    filter: Some(&filter),
                    limit,
                    order: SearchOrder::ScoreDesc,
                },
            )?;
            for value in ["b", "a", "b"] {
                output.insert(value)?;
            }
            let values = output.finish()?.collect::<Result<Vec<_>>>()?;
            assert_eq!(values[0].value, "a");
            assert_eq!(values[0].score.to_bits(), (-0.0f64).to_bits());
            assert_eq!(values.len(), if limit == 1 { 1 } else { 2 });
        }
        Ok(())
    }
}
