//! Lazy merging of sorted series metadata with owned output reservations.

use std::{cmp::Ordering, sync::Arc};

use crate::{
    Block, ChunkMeta, Label, Result, SeriesRef,
    control::{MemoryReservation, QueryContext},
    query::Select,
    store::{compare_labels, reserve_slot},
};

#[derive(Clone)]
pub(crate) struct BlockSeriesSource<'a> {
    pub(crate) block: &'a Block,
    pub(crate) reference: SeriesRef,
    pub(crate) chunks: Arc<Vec<ChunkMeta>>,
}

pub(crate) struct Candidate<'a, S> {
    pub labels: Vec<Label<'a>>,
    pub source: S,
    pub memory: MemoryReservation,
}

/// A source yields unique label sets in ascending lexicographic order.
pub(crate) trait Cursor<'a> {
    type Source;
    fn advance(&mut self) -> Result<Option<Candidate<'a, Self::Source>>>;
}

pub(crate) struct BlockCursor<'a> {
    pub block: &'a Block,
    pub selected: Select<'a>,
    pub context: QueryContext,
}

impl<'a> Cursor<'a> for BlockCursor<'a> {
    type Source = BlockSeriesSource<'a>;
    fn advance(&mut self) -> Result<Option<Candidate<'a, Self::Source>>> {
        self.selected
            .next()
            .map(|series| {
                let series = series?;
                let bytes = series
                    .labels
                    .capacity()
                    .checked_mul(size_of::<Label<'_>>())
                    .and_then(|n| {
                        n.checked_add(
                            series
                                .chunks
                                .capacity()
                                .checked_mul(size_of::<ChunkMeta>())?,
                        )
                    })
                    .ok_or_else(crate::error::allocation_failed)?;
                let memory = self.context.reserve(bytes)?;
                Ok(Candidate {
                    labels: series.labels,
                    source: BlockSeriesSource {
                        block: self.block,
                        reference: series.reference,
                        chunks: Arc::new(series.chunks),
                    },
                    memory,
                })
            })
            .transpose()
    }
}

pub(crate) struct Group<'a, S> {
    pub labels: Vec<Label<'a>>,
    pub sources: Sources<S>,
    pub memory: Arc<MemoryReservation>,
}

/// The sources of one series, inline when there is one, the common case.
pub(crate) enum Sources<S> {
    One([S; 1]),
    Many(Vec<S>),
}

impl<S> std::ops::Deref for Sources<S> {
    type Target = [S];

    fn deref(&self) -> &[S] {
        match self {
            Self::One(source) => source,
            Self::Many(sources) => sources,
        }
    }
}

impl<'s, S> IntoIterator for &'s Sources<S> {
    type Item = &'s S;
    type IntoIter = std::slice::Iter<'s, S>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<S> FromIterator<S> for Sources<S> {
    fn from_iter<I: IntoIterator<Item = S>>(iter: I) -> Self {
        Self::Many(iter.into_iter().collect())
    }
}

struct Entry<'a, C: Cursor<'a>> {
    cursor: C,
    current: Option<Candidate<'a, C::Source>>,
}

pub(crate) struct MergeSelection<'a, C: Cursor<'a>> {
    entries: Vec<Entry<'a, C>>,
    heap: Vec<usize>,
    pending: Vec<usize>,
    context: QueryContext,
    memory: Option<MemoryReservation>,
    limit: usize,
    emitted: usize,
}

impl<'a, C: Cursor<'a>> MergeSelection<'a, C> {
    pub(crate) fn new(context: &QueryContext, limit: usize) -> Result<Self> {
        Ok(Self {
            entries: Vec::new(),
            heap: Vec::new(),
            pending: Vec::new(),
            context: context.clone(),
            memory: Some(context.reserve(0)?),
            limit,
            emitted: 0,
        })
    }

    pub(crate) fn push(&mut self, cursor: C) -> Result<()> {
        let memory = self.memory.as_mut().expect("selection being constructed");
        reserve_slot(&mut self.entries, memory, &self.context)?;
        reserve_slot(&mut self.pending, memory, &self.context)?;
        self.pending.push(self.entries.len());
        self.entries.push(Entry {
            cursor,
            current: None,
        });
        Ok(())
    }

    pub(crate) fn finish(&mut self) {
        self.entries = Vec::new();
        self.heap = Vec::new();
        self.pending = Vec::new();
        self.memory = None;
    }

    fn compare(&self, left: usize, right: usize) -> Ordering {
        compare_labels(
            &self.entries[left]
                .current
                .as_ref()
                .expect("heap candidate")
                .labels,
            &self.entries[right]
                .current
                .as_ref()
                .expect("heap candidate")
                .labels,
        )
    }

    fn push_heap(&mut self, entry: usize) -> Result<()> {
        reserve_slot(
            &mut self.heap,
            self.memory.as_mut().expect("live selection"),
            &self.context,
        )?;
        let mut at = self.heap.len();
        self.heap.push(entry);
        while at > 0 {
            let parent = (at - 1) / 2;
            if self.compare(self.heap[parent], entry) != Ordering::Greater {
                break;
            }
            self.heap[at] = self.heap[parent];
            at = parent;
        }
        self.heap[at] = entry;
        Ok(())
    }

    fn pop_heap(&mut self) -> usize {
        let first = self.heap[0];
        let last = self.heap.pop().expect("nonempty heap");
        if self.heap.is_empty() {
            return first;
        }
        let mut at = 0;
        while at < self.heap.len() / 2 {
            let mut child = at * 2 + 1;
            if child + 1 < self.heap.len()
                && self.compare(self.heap[child + 1], self.heap[child]) == Ordering::Less
            {
                child += 1;
            }
            if self.compare(last, self.heap[child]) != Ordering::Greater {
                break;
            }
            self.heap[at] = self.heap[child];
            at = child;
        }
        self.heap[at] = last;
        first
    }

    fn advance(&mut self) -> Result<Option<Group<'a, C::Source>>> {
        self.context.check()?;
        // Preserve source order when initializing or advancing an equal-label group.
        for position in 0..self.pending.len() {
            let index = self.pending[position];
            self.entries[index].current = self.entries[index].cursor.advance()?;
            if self.entries[index].current.is_some() {
                self.push_heap(index)?;
            }
        }
        self.pending.clear();
        if self.heap.is_empty() {
            return Ok(None);
        }
        let index = self.pop_heap();
        // Pending has enough capacity for every cursor, reserved at construction.
        self.pending.push(index);
        // Gather the equal-label group first, so its source list is sized once.
        while let Some(&next) = self.heap.first() {
            self.context.check()?;
            if self.compare(next, index) != Ordering::Equal {
                break;
            }
            self.pop_heap();
            self.pending.push(next);
        }
        let Candidate {
            labels,
            source,
            mut memory,
        } = self.entries[index].current.take().expect("heap candidate");
        let count = self.pending.len();
        memory.grow(
            &self.context,
            count
                .checked_mul(size_of::<C::Source>())
                .ok_or_else(crate::error::allocation_failed)?,
        )?;
        let sources = if count == 1 {
            Sources::One([source])
        } else {
            let mut sources = Vec::new();
            sources
                .try_reserve_exact(count)
                .map_err(|_| crate::ErrorKind::AllocationFailed)?;
            sources.push(source);
            for &other in &self.pending[1..] {
                let candidate = self.entries[other].current.take().expect("heap candidate");
                sources.push(candidate.source);
            }
            Sources::Many(sources)
        };
        self.emitted += 1;
        Ok(Some(Group {
            labels,
            sources,
            memory: Arc::new(memory),
        }))
    }

    pub(crate) fn next(&mut self) -> Option<Result<Group<'a, C::Source>>> {
        self.memory.as_ref()?;
        match self.advance() {
            Ok(Some(group)) => {
                if self.limit > 0 && self.emitted == self.limit {
                    self.finish();
                }
                Some(Ok(group))
            }
            Ok(None) => {
                self.finish();
                None
            }
            Err(error) => {
                self.finish();
                Some(Err(error))
            }
        }
    }

    pub(crate) fn size_hint(&self) -> (usize, Option<usize>) {
        (
            0,
            if self.memory.is_none() {
                Some(0)
            } else if self.limit > 0 {
                Some(self.limit - self.emitted)
            } else {
                None
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;
    use crate::QueryOptions;

    struct Mock {
        values: std::vec::IntoIter<&'static str>,
        context: QueryContext,
        error_at_end: bool,
        source: usize,
    }
    impl Cursor<'static> for Mock {
        type Source = usize;
        fn advance(&mut self) -> Result<Option<Candidate<'static, usize>>> {
            let Some(value) = self.values.next() else {
                return if self.error_at_end {
                    Err(ErrorKind::InvalidData("late metadata").into())
                } else {
                    Ok(None)
                };
            };
            Ok(Some(Candidate {
                labels: vec![Label { name: "id", value }],
                source: self.source,
                memory: self.context.reserve(size_of::<Label<'_>>())?,
            }))
        }
    }

    #[test]
    fn limits_release_cursors_without_advancing_later_errors() -> Result<()> {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(4096),
            ..Default::default()
        });
        let mut selected = MergeSelection::new(&context, 1)?;
        for source in 0..3 {
            selected.push(Mock {
                values: vec!["a"].into_iter(),
                context: context.clone(),
                error_at_end: true,
                source,
            })?;
        }
        let group = selected.next().unwrap()?;
        assert_eq!(group.sources[..], [0, 2, 1]);
        assert!(selected.next().is_none());
        assert!(context.reserve(4096).is_err());
        drop(group);
        drop(context.reserve(4096)?);
        assert!(selected.next().is_none());
        Ok(())
    }

    #[test]
    fn late_errors_and_cancellation_fuse_and_release_all_workspace() -> Result<()> {
        let options = QueryOptions {
            max_memory_bytes: Some(4096),
            ..Default::default()
        };
        let token = options.cancellation.clone();
        let context = QueryContext::new(options);
        let mut selected = MergeSelection::new(&context, 0)?;
        selected.push(Mock {
            values: vec!["a"].into_iter(),
            context: context.clone(),
            error_at_end: true,
            source: 0,
        })?;
        drop(selected.next().unwrap()?);
        assert!(matches!(
            selected
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData("late metadata")))
        ));
        assert!(selected.next().is_none());
        drop(context.reserve(4096)?);
        let mut selected = MergeSelection::new(&context, 0)?;
        selected.push(Mock {
            values: vec!["a", "b"].into_iter(),
            context: context.clone(),
            error_at_end: false,
            source: 0,
        })?;
        token.cancel();
        assert!(matches!(
            selected
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::Cancelled))
        ));
        assert!(selected.next().is_none());
        assert!(selected.memory.is_none());
        assert!(selected.entries.is_empty());
        Ok(())
    }

    #[test]
    fn heap_merges_sorted_sources_without_losing_members() -> Result<()> {
        let context = QueryContext::new(QueryOptions::default());
        let values = ["", "a", "b", "c", "d", "e", "f", "東京"];
        for count in 0..17 {
            let mut selected = MergeSelection::new(&context, 0)?;
            let mut expected = std::collections::BTreeMap::<&str, Vec<usize>>::new();
            for source in 0..count {
                let chosen: Vec<_> = values
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| (i + source) % 3 != 0)
                    .map(|(_, v)| *v)
                    .collect();
                for value in &chosen {
                    expected.entry(value).or_default().push(source);
                }
                selected.push(Mock {
                    values: chosen.into_iter(),
                    context: context.clone(),
                    error_at_end: false,
                    source,
                })?;
            }
            for (value, sources) in expected {
                let group = selected.next().unwrap()?;
                assert_eq!(group.labels[0].value, value);
                let mut actual = group.sources.to_vec();
                actual.sort_unstable();
                assert_eq!(actual, sources);
            }
            assert!(selected.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn candidate_memory_failure_releases_cursor_reservations() -> Result<()> {
        let limit = size_of::<Entry<'_, Mock>>() + size_of::<usize>();
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(limit),
            ..Default::default()
        });
        let mut selected = MergeSelection::new(&context, 0)?;
        selected.push(Mock {
            values: vec!["a"].into_iter(),
            context: context.clone(),
            error_at_end: false,
            source: 0,
        })?;
        assert!(matches!(
            selected
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                ..
            }))
        ));
        assert!(selected.next().is_none());
        drop(context.reserve(limit)?);
        Ok(())
    }
}
