//! Seek-aware postings combinators and matcher postings following Go `tsdb/index`.
//!
//! Combinators port Go's `Intersect`, `Merge` (loser tree), `Without`,
//! `NewListPostings`, `EmptyPostings`, `ErrPostings` and `ExpandPostings`
//! algorithms. Rust exposes them as fused iterators with consuming seek.

use crate::ErrorKind;
use std::fmt;
use std::iter::FusedIterator;
use std::marker::PhantomData;

use crate::query::MatchKind;
use crate::{
    Error, HeadIndexReader, HeadPostings, HeadSeriesRef, Index, Matcher, MergedPostings, Postings,
    Result, SeriesRef, ShardedPostings,
};

/// Sorted references with consuming forward seek, like Go `index.Postings`.
///
/// Unlike Go's `Seek`, which keeps a current item that satisfies the target,
/// [`Self::seek_ref`] consumes and returns the first *remaining* reference at
/// or above the target. Smaller targets never rewind. After `None` or an
/// `Err`, implementations must keep returning `None`.
pub trait SeekPostings {
    /// Reference type, e.g. [`SeriesRef`], [`HeadSeriesRef`] or `u64`.
    type Ref: Copy + Ord;

    /// Consumes the next reference.
    fn next_ref(&mut self) -> Option<Result<Self::Ref>>;

    /// Consumes the first remaining reference at or above `target`.
    fn seek_ref(&mut self, target: Self::Ref) -> Option<Result<Self::Ref>>;

    /// Takes an error recorded but not yet yielded, like Go `Postings.Err`.
    ///
    /// Combinators poll it in Go's input order when they stop early, so an
    /// input's failure is reported even if it never reached its end.
    fn take_error(&mut self) -> Option<Error> {
        None
    }

    /// Whether this is Go's `EmptyPostings()` sentinel.
    ///
    /// Go combinators short-circuit on the sentinel without advancing other
    /// inputs, which changes which input errors are observed.
    fn is_empty_postings(&self) -> bool {
        false
    }
}

impl<P: SeekPostings + ?Sized> SeekPostings for Box<P> {
    type Ref = P::Ref;
    fn next_ref(&mut self) -> Option<Result<Self::Ref>> {
        (**self).next_ref()
    }
    fn seek_ref(&mut self, target: Self::Ref) -> Option<Result<Self::Ref>> {
        (**self).seek_ref(target)
    }
    fn take_error(&mut self) -> Option<Error> {
        (**self).take_error()
    }
    fn is_empty_postings(&self) -> bool {
        (**self).is_empty_postings()
    }
}

impl<P: SeekPostings + ?Sized> SeekPostings for &mut P {
    type Ref = P::Ref;
    fn next_ref(&mut self) -> Option<Result<Self::Ref>> {
        (**self).next_ref()
    }
    fn seek_ref(&mut self, target: Self::Ref) -> Option<Result<Self::Ref>> {
        (**self).seek_ref(target)
    }
    fn take_error(&mut self) -> Option<Error> {
        (**self).take_error()
    }
    fn is_empty_postings(&self) -> bool {
        (**self).is_empty_postings()
    }
}

impl SeekPostings for Postings<'_> {
    type Ref = SeriesRef;
    fn next_ref(&mut self) -> Option<Result<SeriesRef>> {
        self.next().map(Ok)
    }
    fn seek_ref(&mut self, target: SeriesRef) -> Option<Result<SeriesRef>> {
        self.seek(target).map(Ok)
    }
}

impl SeekPostings for MergedPostings<'_> {
    type Ref = SeriesRef;
    fn next_ref(&mut self) -> Option<Result<SeriesRef>> {
        self.next().map(Ok)
    }
    fn seek_ref(&mut self, target: SeriesRef) -> Option<Result<SeriesRef>> {
        self.seek(target).map(Ok)
    }
}

impl SeekPostings for HeadPostings<'_> {
    type Ref = HeadSeriesRef;
    fn next_ref(&mut self) -> Option<Result<HeadSeriesRef>> {
        self.next().map(Ok)
    }
    fn seek_ref(&mut self, target: HeadSeriesRef) -> Option<Result<HeadSeriesRef>> {
        self.seek(target).map(Ok)
    }
}

impl<P: Iterator<Item = SeriesRef>> SeekPostings for ShardedPostings<'_, P> {
    type Ref = SeriesRef;
    fn next_ref(&mut self) -> Option<Result<SeriesRef>> {
        self.next()
    }
    fn seek_ref(&mut self, target: SeriesRef) -> Option<Result<SeriesRef>> {
        self.seek(target)
    }
}

/// Collects remaining references, like Go `index.ExpandPostings`.
///
/// Go returns the references read before an error together with the error;
/// Rust returns only the error.
pub fn expand_postings<P: SeekPostings>(mut postings: P) -> Result<Vec<P::Ref>> {
    let mut references = Vec::new();
    loop {
        match postings.next_ref() {
            Some(Ok(reference)) => {
                references
                    .try_reserve(1)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                references.push(reference);
            }
            Some(Err(error)) => return Err(error),
            None => {
                return match postings.take_error() {
                    Some(error) => Err(error),
                    None => Ok(references),
                };
            }
        }
    }
}

macro_rules! postings_iterator {
    ($type:ident < $($param:ident),+ >) => {
        impl<$($param: SeekPostings),+> Iterator for $type<$($param),+> {
            type Item = Result<<Self as SeekPostings>::Ref>;
            fn next(&mut self) -> Option<Self::Item> {
                self.next_ref()
            }
        }
        impl<$($param: SeekPostings),+> FusedIterator for $type<$($param),+> {}
    };
}

/// Owned sorted references, like Go `index.NewListPostings`.
///
/// Input must be in non-decreasing order; duplicates are yielded as given.
#[derive(Clone, Debug)]
pub struct ListPostings<R> {
    references: Vec<R>,
    position: usize,
}

impl<R: Copy + Ord> ListPostings<R> {
    /// Wraps references that are already sorted.
    pub fn new(references: Vec<R>) -> Self {
        Self {
            references,
            position: 0,
        }
    }

    /// Number of remaining references, like Go `listPostings.Len`.
    pub fn len(&self) -> usize {
        self.references.len() - self.position
    }

    /// Whether no references remain.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Consumes the first remaining reference at or above the target.
    pub fn seek(&mut self, target: R) -> Option<Result<R>> {
        self.seek_ref(target)
    }
}

impl<R: Copy + Ord> SeekPostings for ListPostings<R> {
    type Ref = R;
    fn next_ref(&mut self) -> Option<Result<R>> {
        let reference = *self.references.get(self.position)?;
        self.position += 1;
        Some(Ok(reference))
    }
    fn seek_ref(&mut self, target: R) -> Option<Result<R>> {
        self.position += crate::query::gallop(&self.references[self.position..], |&r| r < target);
        self.next_ref()
    }
}

impl<R: Copy + Ord> Iterator for ListPostings<R> {
    type Item = Result<R>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_ref()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len(), Some(self.len()))
    }
}

impl<R: Copy + Ord> FusedIterator for ListPostings<R> {}

/// Go's `index.EmptyPostings()` sentinel.
pub struct EmptyPostings<R>(PhantomData<fn() -> R>);

impl<R> EmptyPostings<R> {
    /// Creates the empty sentinel.
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<R> Default for EmptyPostings<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R> fmt::Debug for EmptyPostings<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmptyPostings")
    }
}

impl<R: Copy + Ord> SeekPostings for EmptyPostings<R> {
    type Ref = R;
    fn next_ref(&mut self) -> Option<Result<R>> {
        None
    }
    fn seek_ref(&mut self, _: R) -> Option<Result<R>> {
        None
    }
    fn is_empty_postings(&self) -> bool {
        true
    }
}

impl<R: Copy + Ord> Iterator for EmptyPostings<R> {
    type Item = Result<R>;
    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

impl<R: Copy + Ord> FusedIterator for EmptyPostings<R> {}

/// Postings that fail immediately, like Go `index.ErrPostings`.
///
/// The error is yielded by the first `next` or `seek`, or taken by a combinator
/// through [`SeekPostings::take_error`] even if never advanced, as in Go.
pub struct ErrorPostings<R> {
    error: Option<Error>,
    marker: PhantomData<fn() -> R>,
}

impl<R> ErrorPostings<R> {
    /// Wraps the error to report.
    pub fn new(error: Error) -> Self {
        Self {
            error: Some(error),
            marker: PhantomData,
        }
    }
}

impl<R> fmt::Debug for ErrorPostings<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ErrorPostings").field(&self.error).finish()
    }
}

impl<R: Copy + Ord> SeekPostings for ErrorPostings<R> {
    type Ref = R;
    fn next_ref(&mut self) -> Option<Result<R>> {
        self.error.take().map(Err)
    }
    fn seek_ref(&mut self, _: R) -> Option<Result<R>> {
        self.error.take().map(Err)
    }
    fn take_error(&mut self) -> Option<Error> {
        self.error.take()
    }
}

impl<R: Copy + Ord> Iterator for ErrorPostings<R> {
    type Item = Result<R>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_ref()
    }
}

impl<R: Copy + Ord> FusedIterator for ErrorPostings<R> {}

/// Go cursor semantics over consuming postings: `Seek` keeps a satisfying item.
struct Cursor<P: SeekPostings> {
    inner: P,
    current: Option<P::Ref>,
    error: Option<Error>,
    done: bool,
}

impl<P: SeekPostings> Cursor<P> {
    fn new(inner: P) -> Self {
        Self {
            inner,
            current: None,
            error: None,
            done: false,
        }
    }

    fn accept(&mut self, item: Option<Result<P::Ref>>) -> bool {
        match item {
            Some(Ok(reference)) => {
                self.current = Some(reference);
                true
            }
            Some(Err(error)) => {
                self.error = Some(error);
                self.done = true;
                false
            }
            None => {
                self.done = true;
                false
            }
        }
    }

    fn next(&mut self) -> bool {
        if self.done {
            return false;
        }
        let item = self.inner.next_ref();
        self.accept(item)
    }

    fn seek(&mut self, target: P::Ref) -> bool {
        if self.done {
            return false;
        }
        if self.current.is_some_and(|current| current >= target) {
            return true;
        }
        let item = self.inner.seek_ref(target);
        self.accept(item)
    }

    fn at(&self) -> P::Ref {
        self.current.expect("postings cursor is positioned")
    }

    fn take_error(&mut self) -> Option<Error> {
        self.error.take().or_else(|| self.inner.take_error())
    }
}

/// Go-style postings algorithm: `next`/`seek` return whether `at` is valid.
trait Core {
    type Ref: Copy + Ord;
    fn next(&mut self) -> bool;
    fn seek(&mut self, target: Self::Ref) -> bool;
    fn at(&self) -> Self::Ref;
    fn take_error(&mut self) -> Option<Error>;
}

/// Exposes a Go-style core with consuming seek and end-of-stream errors.
struct Adapter<C: Core> {
    core: C,
    returned: Option<C::Ref>,
    done: bool,
}

impl<C: Core> Adapter<C> {
    fn new(core: C) -> Self {
        Self {
            core,
            returned: None,
            done: false,
        }
    }

    fn finish(&mut self, found: bool) -> Option<Result<C::Ref>> {
        if found {
            let reference = self.core.at();
            self.returned = Some(reference);
            return Some(Ok(reference));
        }
        self.done = true;
        self.core.take_error().map(Err)
    }

    fn next_ref(&mut self) -> Option<Result<C::Ref>> {
        if self.done {
            return None;
        }
        let found = self.core.next();
        self.finish(found)
    }

    fn seek_ref(&mut self, target: C::Ref) -> Option<Result<C::Ref>> {
        if self.done {
            return None;
        }
        // A returned item at or past the target was consumed; take the next one.
        let found = if self.returned.is_some_and(|returned| returned >= target) {
            self.core.next()
        } else {
            self.core.seek(target)
        };
        self.finish(found)
    }

    fn take_error(&mut self) -> Option<Error> {
        if self.done {
            None
        } else {
            self.core.take_error()
        }
    }
}

fn collect<P>(postings: impl IntoIterator<Item = P>) -> Result<Vec<P>> {
    let mut values = Vec::new();
    for postings in postings {
        values
            .try_reserve(1)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        values.push(postings);
    }
    Ok(values)
}

fn first_error<P: SeekPostings>(cursors: &mut [Cursor<P>]) -> Option<Error> {
    cursors.iter_mut().find_map(Cursor::take_error)
}

enum Shape<C: Core, P> {
    Empty,
    Single(P),
    Many(Adapter<C>),
}

impl<C: Core, P: SeekPostings<Ref = C::Ref>> Shape<C, P> {
    fn next_ref(&mut self) -> Option<Result<C::Ref>> {
        match self {
            Self::Empty => None,
            Self::Single(postings) => postings.next_ref(),
            Self::Many(adapter) => adapter.next_ref(),
        }
    }
    fn seek_ref(&mut self, target: C::Ref) -> Option<Result<C::Ref>> {
        match self {
            Self::Empty => None,
            Self::Single(postings) => postings.seek_ref(target),
            Self::Many(adapter) => adapter.seek_ref(target),
        }
    }
    fn take_error(&mut self) -> Option<Error> {
        match self {
            Self::Empty => None,
            Self::Single(postings) => postings.take_error(),
            Self::Many(adapter) => adapter.take_error(),
        }
    }
    fn is_empty_postings(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Single(postings) => postings.is_empty_postings(),
            Self::Many(_) => false,
        }
    }
}

struct IntersectCore<P: SeekPostings> {
    postings: Vec<Cursor<P>>,
    current: Option<P::Ref>,
}

impl<P: SeekPostings> Core for IntersectCore<P> {
    type Ref = P::Ref;

    fn seek(&mut self, mut target: P::Ref) -> bool {
        loop {
            let mut all_equal = true;
            for postings in &mut self.postings {
                if !postings.seek(target) {
                    return false;
                }
                let at = postings.at();
                if at > target {
                    target = at;
                    all_equal = false;
                }
            }
            if all_equal {
                self.current = Some(target);
                return true;
            }
        }
    }

    fn next(&mut self) -> bool {
        let Some((first, rest)) = self.postings.split_first_mut() else {
            return false;
        };
        if !first.next() {
            return false;
        }
        let mut target = first.at();
        let mut all_equal = true;
        for postings in rest {
            if !postings.next() {
                return false;
            }
            let at = postings.at();
            if at > target {
                target = at;
                all_equal = false;
            } else if at < target {
                all_equal = false;
            }
        }
        if all_equal {
            self.current = Some(target);
            return true;
        }
        self.seek(target)
    }

    fn at(&self) -> P::Ref {
        self.current.expect("intersection is positioned")
    }

    fn take_error(&mut self) -> Option<Error> {
        first_error(&mut self.postings)
    }
}

/// Intersection of postings, like Go `index.Intersect`.
pub struct IntersectPostings<P: SeekPostings> {
    shape: Shape<IntersectCore<P>, P>,
}

/// Intersects postings with Go's algorithm and shortcuts.
///
/// No inputs give the empty sentinel; one input is returned unchanged; any
/// [`SeekPostings::is_empty_postings`] input gives the sentinel without
/// advancing the others. Errors are reported when the intersection ends, from
/// the first input in order that recorded one.
pub fn intersect<P: SeekPostings>(
    postings: impl IntoIterator<Item = P>,
) -> Result<IntersectPostings<P>> {
    let mut postings = collect(postings)?;
    let shape = if postings.is_empty() || postings.iter().any(P::is_empty_postings) {
        Shape::Empty
    } else if postings.len() == 1 {
        Shape::Single(postings.pop().expect("one input"))
    } else {
        Shape::Many(Adapter::new(IntersectCore {
            postings: postings.into_iter().map(Cursor::new).collect(),
            current: None,
        }))
    };
    Ok(IntersectPostings { shape })
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key<R> {
    Value(R),
    Max,
}

#[derive(Clone, Copy)]
struct Node<R> {
    index: isize,
    value: Key<R>,
}

/// Port of `github.com/bboreham/go-loser` used by Go `mergedPostings`.
struct LoserTree<P: SeekPostings> {
    nodes: Vec<Node<P::Ref>>,
    items: Vec<Cursor<P>>,
}

impl<P: SeekPostings> LoserTree<P> {
    fn new(items: Vec<Cursor<P>>) -> Result<Self> {
        let count = items.len();
        let mut nodes = Vec::new();
        nodes
            .try_reserve_exact(count * 2)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        nodes.resize(
            count * 2,
            Node {
                index: 0,
                value: Key::Max,
            },
        );
        let mut tree = Self { nodes, items };
        for i in 0..count {
            tree.move_next(i + count);
        }
        if count > 0 {
            tree.nodes[0].index = -1;
        }
        Ok(tree)
    }

    fn leaves(&self) -> usize {
        self.items.len()
    }

    fn move_next(&mut self, index: usize) -> bool {
        let leaves = self.leaves();
        let item = &mut self.items[index - leaves];
        if item.next() {
            self.nodes[index].value = Key::Value(item.at());
            true
        } else {
            self.nodes[index].value = Key::Max;
            self.nodes[index].index = -1;
            false
        }
    }

    fn winner(&self) -> usize {
        self.nodes[0].index as usize
    }

    fn at(&self) -> Key<P::Ref> {
        self.nodes[0].value
    }

    fn next(&mut self) -> bool {
        if self.nodes.is_empty() {
            return false;
        }
        if self.nodes[0].index == -1 {
            self.initialize();
            return self.nodes[self.winner()].index != -1;
        }
        if self.nodes[self.winner()].index == -1 {
            return false;
        }
        let winner = self.winner();
        self.move_next(winner);
        self.replay_games(winner);
        self.nodes[self.winner()].index != -1
    }

    fn fix(&mut self, closed: bool) {
        let winner = self.winner();
        if closed {
            self.nodes[winner].value = Key::Max;
            self.nodes[winner].index = -1;
        } else {
            self.nodes[winner].value = Key::Value(self.items[winner - self.leaves()].at());
        }
        self.replay_games(winner);
    }

    fn is_empty(&mut self) -> bool {
        if self.nodes[0].index == -1 {
            self.initialize();
        }
        self.nodes[self.winner()].index == -1
    }

    fn initialize(&mut self) {
        let winner = self.play_game(1);
        self.nodes[0].index = winner as isize;
        self.nodes[0].value = self.nodes[winner].value;
    }

    fn play_game(&mut self, position: usize) -> usize {
        if position >= self.nodes.len() / 2 {
            return position;
        }
        let left = self.play_game(position * 2);
        let right = self.play_game(position * 2 + 1);
        let (loser, winner) = if self.nodes[left].value < self.nodes[right].value {
            (right, left)
        } else {
            (left, right)
        };
        self.nodes[position].index = loser as isize;
        self.nodes[position].value = self.nodes[loser].value;
        winner
    }

    fn replay_games(&mut self, mut position: usize) {
        let mut winning = self.nodes[position].value;
        let mut node = position >> 1;
        while node != 0 {
            if self.nodes[node].value < winning {
                let loser = self.nodes[node].index as usize;
                self.nodes[node].index = position as isize;
                position = loser;
                std::mem::swap(&mut self.nodes[node].value, &mut winning);
            }
            node >>= 1;
        }
        self.nodes[0].index = position as isize;
        self.nodes[0].value = winning;
    }
}

struct MergeCore<P: SeekPostings> {
    tree: LoserTree<P>,
    current: Option<P::Ref>,
}

impl<P: SeekPostings> Core for MergeCore<P> {
    type Ref = P::Ref;

    fn next(&mut self) -> bool {
        loop {
            if !self.tree.next() {
                return false;
            }
            let Key::Value(item) = self.tree.at() else {
                return false;
            };
            if self.current != Some(item) {
                self.current = Some(item);
                return true;
            }
        }
    }

    fn seek(&mut self, target: P::Ref) -> bool {
        while !self.tree.is_empty() && self.tree.at() < Key::Value(target) {
            let winner = self.tree.winner() - self.tree.leaves();
            let finished = !self.tree.items[winner].seek(target);
            self.tree.fix(finished);
        }
        if self.tree.is_empty() {
            return false;
        }
        let Key::Value(item) = self.tree.at() else {
            return false;
        };
        self.current = Some(item);
        true
    }

    fn at(&self) -> P::Ref {
        self.current.expect("merge is positioned")
    }

    fn take_error(&mut self) -> Option<Error> {
        first_error(&mut self.tree.items)
    }
}

/// Union of postings, like Go `index.Merge`.
pub struct MergePostings<P: SeekPostings> {
    shape: Shape<MergeCore<P>, P>,
}

/// Merges postings into a deduplicated sorted union with Go's loser tree.
///
/// No inputs give the empty sentinel and one input is returned unchanged.
/// Like Go, construction advances every input once. Failed inputs count as
/// exhausted; the first recorded error in input order ends the union after
/// the remaining inputs. Go also drops a leading reference 0; Rust keeps it.
pub fn merge<P: SeekPostings>(postings: impl IntoIterator<Item = P>) -> Result<MergePostings<P>> {
    let mut postings = collect(postings)?;
    let shape = match postings.len() {
        0 => Shape::Empty,
        1 => Shape::Single(postings.pop().expect("one input")),
        _ => Shape::Many(Adapter::new(MergeCore {
            tree: LoserTree::new(postings.into_iter().map(Cursor::new).collect())?,
            current: None,
        })),
    };
    Ok(MergePostings { shape })
}

struct WithoutCore<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> {
    full: Cursor<F>,
    remove: Cursor<D>,
    current: Option<F::Ref>,
    initialized: bool,
    full_ok: bool,
    remove_ok: bool,
}

impl<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> Core for WithoutCore<F, D> {
    type Ref = F::Ref;

    fn next(&mut self) -> bool {
        if !self.initialized {
            self.full_ok = self.full.next();
            self.remove_ok = self.remove.next();
            self.initialized = true;
        }
        loop {
            if !self.full_ok {
                return false;
            }
            if !self.remove_ok {
                self.current = Some(self.full.at());
                self.full_ok = self.full.next();
                return true;
            }
            let (full, remove) = (self.full.at(), self.remove.at());
            if full < remove {
                self.current = Some(full);
                self.full_ok = self.full.next();
                return true;
            } else if remove < full {
                self.remove_ok = self.remove.seek(full);
            } else {
                self.full_ok = self.full.next();
            }
        }
    }

    fn seek(&mut self, target: F::Ref) -> bool {
        if self.current.is_some_and(|current| current >= target) {
            return true;
        }
        self.full_ok = self.full.seek(target);
        self.remove_ok = self.remove.seek(target);
        self.initialized = true;
        self.next()
    }

    fn at(&self) -> F::Ref {
        self.current.expect("difference is positioned")
    }

    fn take_error(&mut self) -> Option<Error> {
        self.full.take_error().or_else(|| self.remove.take_error())
    }
}

enum WithoutShape<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> {
    Empty,
    Full(F),
    Many(Adapter<WithoutCore<F, D>>),
}

/// Difference of two postings, like Go `index.Without`.
pub struct WithoutPostings<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> {
    shape: WithoutShape<F, D>,
}

/// Removes `drop` from `full` with Go's algorithm and sentinel shortcuts.
///
/// An empty-sentinel `full` gives the sentinel and an empty-sentinel `drop`
/// returns `full` unchanged. Otherwise the first `next` advances both inputs.
/// A failed `drop` counts as exhausted: `full` is yielded before the error.
pub fn without<F: SeekPostings, D: SeekPostings<Ref = F::Ref>>(
    full: F,
    drop: D,
) -> WithoutPostings<F, D> {
    let shape = if full.is_empty_postings() {
        WithoutShape::Empty
    } else if drop.is_empty_postings() {
        WithoutShape::Full(full)
    } else {
        WithoutShape::Many(Adapter::new(WithoutCore {
            full: Cursor::new(full),
            remove: Cursor::new(drop),
            current: None,
            initialized: false,
            full_ok: false,
            remove_ok: false,
        }))
    };
    WithoutPostings { shape }
}

impl<P: SeekPostings> SeekPostings for IntersectPostings<P> {
    type Ref = P::Ref;
    fn next_ref(&mut self) -> Option<Result<P::Ref>> {
        self.shape.next_ref()
    }
    fn seek_ref(&mut self, target: P::Ref) -> Option<Result<P::Ref>> {
        self.shape.seek_ref(target)
    }
    fn take_error(&mut self) -> Option<Error> {
        self.shape.take_error()
    }
    fn is_empty_postings(&self) -> bool {
        self.shape.is_empty_postings()
    }
}

impl<P: SeekPostings> SeekPostings for MergePostings<P> {
    type Ref = P::Ref;
    fn next_ref(&mut self) -> Option<Result<P::Ref>> {
        self.shape.next_ref()
    }
    fn seek_ref(&mut self, target: P::Ref) -> Option<Result<P::Ref>> {
        self.shape.seek_ref(target)
    }
    fn take_error(&mut self) -> Option<Error> {
        self.shape.take_error()
    }
    fn is_empty_postings(&self) -> bool {
        self.shape.is_empty_postings()
    }
}

impl<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> SeekPostings for WithoutPostings<F, D> {
    type Ref = F::Ref;
    fn next_ref(&mut self) -> Option<Result<F::Ref>> {
        match &mut self.shape {
            WithoutShape::Empty => None,
            WithoutShape::Full(full) => full.next_ref(),
            WithoutShape::Many(adapter) => adapter.next_ref(),
        }
    }
    fn seek_ref(&mut self, target: F::Ref) -> Option<Result<F::Ref>> {
        match &mut self.shape {
            WithoutShape::Empty => None,
            WithoutShape::Full(full) => full.seek_ref(target),
            WithoutShape::Many(adapter) => adapter.seek_ref(target),
        }
    }
    fn take_error(&mut self) -> Option<Error> {
        match &mut self.shape {
            WithoutShape::Empty => None,
            WithoutShape::Full(full) => full.take_error(),
            WithoutShape::Many(adapter) => adapter.take_error(),
        }
    }
    fn is_empty_postings(&self) -> bool {
        match &self.shape {
            WithoutShape::Empty => true,
            WithoutShape::Full(full) => full.is_empty_postings(),
            WithoutShape::Many(_) => false,
        }
    }
}

postings_iterator!(IntersectPostings<P>);
postings_iterator!(MergePostings<P>);

impl<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> Iterator for WithoutPostings<F, D> {
    type Item = Result<F::Ref>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_ref()
    }
}

impl<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> FusedIterator for WithoutPostings<F, D> {}

impl<P: SeekPostings> IntersectPostings<P> {
    /// Consumes the first remaining reference at or above the target.
    pub fn seek(&mut self, target: P::Ref) -> Option<Result<P::Ref>> {
        self.seek_ref(target)
    }
}

impl<P: SeekPostings> MergePostings<P> {
    /// Consumes the first remaining reference at or above the target.
    pub fn seek(&mut self, target: P::Ref) -> Option<Result<P::Ref>> {
        self.seek_ref(target)
    }
}

impl<F: SeekPostings, D: SeekPostings<Ref = F::Ref>> WithoutPostings<F, D> {
    /// Consumes the first remaining reference at or above the target.
    pub fn seek(&mut self, target: F::Ref) -> Option<Result<F::Ref>> {
        self.seek_ref(target)
    }
}

macro_rules! opaque_debug {
    ($name:literal, $type:ty, $($bound:tt)*) => {
        impl<$($bound)*> fmt::Debug for $type {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str($name)
            }
        }
    };
}

opaque_debug!("IntersectPostings", IntersectPostings<P>, P: SeekPostings);
opaque_debug!("MergePostings", MergePostings<P>, P: SeekPostings);
opaque_debug!("WithoutPostings", WithoutPostings<F, D>, F: SeekPostings, D: SeekPostings<Ref = F::Ref>);

type Dynamic<'a, R> = Box<dyn SeekPostings<Ref = R> + 'a>;

/// Lazy postings selected by matchers, like Go `tsdb.PostingsForMatchers`.
///
/// Combines borrowed index or head postings with [`intersect`] and
/// [`without`]; references are ordered by number, not by labels.
pub struct MatcherPostings<'a, R> {
    inner: Dynamic<'a, R>,
}

impl<R> fmt::Debug for MatcherPostings<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MatcherPostings")
    }
}

impl<R: Copy + Ord> MatcherPostings<'_, R> {
    /// Consumes the first remaining reference at or above the target.
    pub fn seek(&mut self, target: R) -> Option<Result<R>> {
        self.inner.seek_ref(target)
    }
}

impl<R: Copy + Ord> SeekPostings for MatcherPostings<'_, R> {
    type Ref = R;
    fn next_ref(&mut self) -> Option<Result<R>> {
        self.inner.next_ref()
    }
    fn seek_ref(&mut self, target: R) -> Option<Result<R>> {
        self.inner.seek_ref(target)
    }
    fn take_error(&mut self) -> Option<Error> {
        self.inner.take_error()
    }
    fn is_empty_postings(&self) -> bool {
        self.inner.is_empty_postings()
    }
}

impl<R: Copy + Ord> Iterator for MatcherPostings<'_, R> {
    type Item = Result<R>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_ref()
    }
}

impl<R: Copy + Ord> FusedIterator for MatcherPostings<'_, R> {}

/// An index lookup that reports Go's empty sentinel when nothing was selected.
///
/// Go index and head lookups return `EmptyPostings()` exactly when no
/// non-empty list matches, so one prefetched item decides it.
struct Lookup<'a, R> {
    first: Option<R>,
    inner: Dynamic<'a, R>,
    // Fixed at construction: Go's sentinel is a type, not what remains.
    empty: bool,
}

impl<'a, R: Copy + Ord + 'a> Lookup<'a, R> {
    fn new(mut inner: Dynamic<'a, R>) -> Result<Self> {
        let first = inner.next_ref().transpose()?;
        Ok(Self {
            empty: first.is_none(),
            first,
            inner,
        })
    }
}

impl<R: Copy + Ord> SeekPostings for Lookup<'_, R> {
    type Ref = R;
    fn next_ref(&mut self) -> Option<Result<R>> {
        match self.first.take() {
            Some(first) => Some(Ok(first)),
            None => self.inner.next_ref(),
        }
    }
    fn seek_ref(&mut self, target: R) -> Option<Result<R>> {
        match self.first.take() {
            Some(first) if first >= target => Some(Ok(first)),
            _ => self.inner.seek_ref(target),
        }
    }
    fn take_error(&mut self) -> Option<Error> {
        self.inner.take_error()
    }
    fn is_empty_postings(&self) -> bool {
        self.empty
    }
}

/// Index operations used by Go `PostingsForMatchers`.
trait MatcherSource<'a> {
    type Ref: Copy + Ord + 'a;
    fn all(&self) -> Result<Lookup<'a, Self::Ref>>;
    fn value(&self, name: &str, value: &str) -> Result<Lookup<'a, Self::Ref>>;
    /// The union of the postings of several exact values.
    fn values(&self, name: &str, values: &[Box<str>]) -> Result<Lookup<'a, Self::Ref>>;
    /// Values outside `prefix` must not satisfy `matches`.
    fn matching(
        &self,
        name: &str,
        prefix: &[u8],
        matches: &dyn Fn(&str) -> bool,
    ) -> Result<Lookup<'a, Self::Ref>>;
    fn all_values(&self, name: &str) -> Result<Lookup<'a, Self::Ref>>;
}

struct IndexSource<'a>(&'a Index);

impl<'a> MatcherSource<'a> for IndexSource<'a> {
    type Ref = SeriesRef;
    fn all(&self) -> Result<Lookup<'a, SeriesRef>> {
        self.value("", "")
    }
    fn value(&self, name: &str, value: &str) -> Result<Lookup<'a, SeriesRef>> {
        Lookup::new(Box::new(self.0.postings(name, value)?))
    }
    fn values(&self, name: &str, values: &[Box<str>]) -> Result<Lookup<'a, SeriesRef>> {
        Lookup::new(Box::new(self.0.postings_for_values(name, values)?))
    }
    fn matching(
        &self,
        name: &str,
        prefix: &[u8],
        matches: &dyn Fn(&str) -> bool,
    ) -> Result<Lookup<'a, SeriesRef>> {
        Lookup::new(Box::new(
            self.0.postings_for_prefix_matching(name, prefix, matches)?,
        ))
    }
    fn all_values(&self, name: &str) -> Result<Lookup<'a, SeriesRef>> {
        Lookup::new(Box::new(self.0.postings_for_all_label_values(name)?))
    }
}

struct HeadSource<'a>(HeadIndexReader<'a>);

impl<'a> MatcherSource<'a> for HeadSource<'a> {
    type Ref = HeadSeriesRef;
    fn all(&self) -> Result<Lookup<'a, HeadSeriesRef>> {
        self.value("", "")
    }
    fn value(&self, name: &str, value: &str) -> Result<Lookup<'a, HeadSeriesRef>> {
        Lookup::new(Box::new(self.0.postings(name, value)))
    }
    fn values(&self, name: &str, values: &[Box<str>]) -> Result<Lookup<'a, HeadSeriesRef>> {
        Lookup::new(Box::new(
            self.0
                .postings_for_values(name, values.iter().map(|value| &**value))?,
        ))
    }
    fn matching(
        &self,
        name: &str,
        prefix: &[u8],
        matches: &dyn Fn(&str) -> bool,
    ) -> Result<Lookup<'a, HeadSeriesRef>> {
        Lookup::new(Box::new(
            self.0.postings_for_prefix_matching(name, prefix, matches)?,
        ))
    }
    fn all_values(&self, name: &str) -> Result<Lookup<'a, HeadSeriesRef>> {
        Lookup::new(Box::new(self.0.postings_for_all_label_values(name)?))
    }
}

impl Index {
    /// Selects postings for matchers with Go `tsdb.PostingsForMatchers` semantics.
    ///
    /// A single matcher with an empty name and value selects all postings.
    /// No matchers select nothing. Matchers whose empty-string match makes them
    /// subtracting (missing labels count as empty) are removed from the
    /// intersection of the others, or from all postings when only subtracting
    /// matchers are given. Indexed empty values count as set for `=~".+"`,
    /// `!~".+"` and `=""`, as in Go. Another empty-name, empty-value matcher
    /// fails with "unexpected all postings" unless an earlier matcher already
    /// selected nothing. Selected lists are validated while building; the
    /// result merges lazily and uses consuming seek.
    pub fn postings_for_matchers(
        &self,
        matchers: &[Matcher],
    ) -> Result<MatcherPostings<'_, SeriesRef>> {
        postings_for_matchers(&IndexSource(self), matchers)
    }
}

impl<'a> HeadIndexReader<'a> {
    /// Selects head postings with Go `tsdb.PostingsForMatchers` semantics.
    ///
    /// See [`Index::postings_for_matchers`]; time windows do not filter postings.
    pub fn postings_for_matchers(
        self,
        matchers: &[Matcher],
    ) -> Result<MatcherPostings<'a, HeadSeriesRef>> {
        postings_for_matchers(&HeadSource(self), matchers)
    }
}

fn empty<'a, R: Copy + Ord + 'a>() -> MatcherPostings<'a, R> {
    MatcherPostings {
        inner: Box::new(EmptyPostings::new()),
    }
}

fn is_negative(matcher: &Matcher) -> bool {
    matches!(matcher.kind(), MatchKind::NotEqual | MatchKind::NotRegex)
}

/// Where a matcher list holds Go's all-postings key: a matcher whose name and
/// value are both empty, whatever its type.
///
/// Every engine resolves these lists the same way when it needs postings
/// (block and head selection, label names, and label values when other
/// labels are matched): alone the key selects all postings; with other
/// matchers, the result is that of [`postings_for_matchers`], which fails with
/// "unexpected all postings" unless an earlier matcher selected nothing.
/// Other lists keep per-series matching, where the empty name always holds
/// the empty value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AllPostingsKey {
    /// No matcher is the key.
    Absent,
    /// The key is the only matcher: select all postings.
    Lone,
    /// The key is combined with other matchers.
    Mixed,
}

pub(crate) fn all_postings_key(matchers: &[Matcher]) -> AllPostingsKey {
    let is_key = |matcher: &Matcher| matcher.name().is_empty() && matcher.value_text().is_empty();
    match matchers {
        [matcher] if is_key(matcher) => AllPostingsKey::Lone,
        _ if matchers.iter().any(is_key) => AllPostingsKey::Mixed,
        _ => AllPostingsKey::Absent,
    }
}

fn postings_for_matchers<'a, S: MatcherSource<'a>>(
    source: &S,
    matchers: &[Matcher],
) -> Result<MatcherPostings<'a, S::Ref>> {
    if all_postings_key(matchers) == AllPostingsKey::Lone {
        return Ok(MatcherPostings {
            inner: Box::new(source.all()?),
        });
    }
    // Each matcher's empty-value match, computed once like Go's map of
    // labels that must be set.
    let matches_empty: Vec<bool> = matchers.iter().map(|matcher| matcher.matches("")).collect();
    let must_be_set = must_be_set_from(matchers, &matches_empty);
    let subtracting: Vec<bool> = matchers
        .iter()
        .enumerate()
        .map(|(i, matcher)| !must_be_set[i] || (is_negative(matcher) && matches_empty[i]))
        .collect();
    let mut intersecting = Vec::new();
    let mut subtracted = Vec::new();
    let has_subtracting = subtracting.iter().any(|&s| s);
    let has_intersecting = !subtracting.iter().all(|&s| s);
    if has_subtracting && !has_intersecting {
        intersecting.push(source.all()?);
    }
    // Go stable-sorts intersecting matchers first.
    let ordered = (0..matchers.len())
        .filter(|&i| !subtracting[i])
        .chain((0..matchers.len()).filter(|&i| subtracting[i]));
    for i in ordered {
        let matcher = &matchers[i];
        let name = matcher.name();
        let value = matcher.value_text();
        if name.is_empty() && value.is_empty() {
            return Err(ErrorKind::InvalidData("unexpected all postings").into());
        }
        match (matcher.kind(), value) {
            (MatchKind::Regex, ".*") => {}
            (MatchKind::NotRegex, ".*") => return Ok(empty()),
            (MatchKind::Regex, ".+") => {
                let postings = source.all_values(name)?;
                if postings.is_empty_postings() {
                    return Ok(empty());
                }
                intersecting.push(postings);
            }
            (MatchKind::NotRegex, ".+") => subtracted.push(source.all_values(name)?),
            _ if must_be_set[i] => {
                if is_negative(matcher) && matches_empty[i] {
                    subtracted.push(postings_for_matcher(source, &matcher.inverse())?);
                } else {
                    let postings = if is_negative(matcher) {
                        inverse_postings_for_matcher(source, &matcher.inverse())?
                    } else {
                        postings_for_matcher(source, matcher)?
                    };
                    if postings.is_empty_postings() {
                        return Ok(empty());
                    }
                    intersecting.push(postings);
                }
            }
            _ => subtracted.push(inverse_postings_for_matcher(source, matcher)?),
        }
    }
    // Go nests one `index.Without` per subtracted list. Removing their union
    // once selects the same references with one level of nesting; empty
    // lists are left out like Go's `Without` ignores them.
    subtracted.retain(|postings| !postings.is_empty_postings());
    Ok(MatcherPostings {
        inner: Box::new(without(intersect(intersecting)?, merge(subtracted)?)),
    })
}

fn postings_for_matcher<'a, S: MatcherSource<'a>>(
    source: &S,
    matcher: &Matcher,
) -> Result<Lookup<'a, S::Ref>> {
    if matcher.kind() == MatchKind::Equal {
        return source.value(matcher.name(), matcher.value_text());
    }
    // Go's regex set-match fast path: look the values up instead of
    // matching every value of the label.
    if matcher.kind() == MatchKind::Regex
        && let Some(set) = matcher.set_matches()
    {
        return source.values(matcher.name(), set);
    }
    // Only Equal and Regex matchers reach here, so values outside a regex's
    // literal prefix cannot match.
    source.matching(matcher.name(), matcher.literal_prefix(), &|value| {
        matcher.matches(value)
    })
}

fn inverse_postings_for_matcher<'a, S: MatcherSource<'a>>(
    source: &S,
    matcher: &Matcher,
) -> Result<Lookup<'a, S::Ref>> {
    // Go's set-match fast path: a `NotRegex` matcher rejects exactly its set.
    if matcher.kind() == MatchKind::NotRegex
        && let Some(set) = matcher.set_matches()
    {
        return source.values(matcher.name(), set);
    }
    match (matcher.kind(), matcher.value_text()) {
        (MatchKind::NotEqual, value) => source.value(matcher.name(), value),
        (MatchKind::Regex | MatchKind::Equal, "") => source.all_values(matcher.name()),
        // The values a `NotRegex` matcher rejects match its regex, so they
        // start with its literal prefix; other kinds reject values outside it.
        (MatchKind::NotRegex, _) => {
            source.matching(matcher.name(), matcher.literal_prefix(), &|value| {
                !matcher.matches(value)
            })
        }
        _ => source.matching(matcher.name(), b"", &|value| !matcher.matches(value)),
    }
}

/// For each matcher, whether some matcher on the same label rejects the
/// empty value, so that the label must be set. Go keeps these names in a map;
/// each matcher's empty-value match is computed once.
pub(crate) fn must_be_set(matchers: &[Matcher]) -> Vec<bool> {
    let matches_empty: Vec<bool> = matchers.iter().map(|matcher| matcher.matches("")).collect();
    must_be_set_from(matchers, &matches_empty)
}

fn must_be_set_from(matchers: &[Matcher], matches_empty: &[bool]) -> Vec<bool> {
    let names: std::collections::HashSet<&str> = matchers
        .iter()
        .zip(matches_empty)
        .filter(|&(_, &empty)| !empty)
        .map(|(matcher, _)| matcher.name())
        .collect();
    matchers
        .iter()
        .map(|matcher| names.contains(matcher.name()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(values: &[u64]) -> ListPostings<u64> {
        ListPostings::new(values.to_vec())
    }

    #[test]
    fn combinators_follow_go_shapes() -> Result<()> {
        let empty: Vec<ListPostings<u64>> = Vec::new();
        assert!(intersect(empty)?.is_empty_postings());
        assert!(merge(Vec::<ListPostings<u64>>::new())?.is_empty_postings());
        assert_eq!(
            expand_postings(merge([list(&[1, 3]), list(&[2, 3])])?)?,
            [1, 2, 3]
        );
        assert_eq!(
            expand_postings(intersect([list(&[1, 2, 3]), list(&[2, 3, 4])])?)?,
            [2, 3]
        );
        assert_eq!(
            expand_postings(without(list(&[1, 2, 3]), list(&[2])))?,
            [1, 3]
        );
        let mut merged = merge([list(&[1, 5, 9]), list(&[5, 7])])?;
        assert_eq!(merged.seek(5).transpose()?, Some(5));
        assert_eq!(merged.seek(5).transpose()?, Some(7));
        assert_eq!(merged.seek(1).transpose()?, Some(9));
        assert!(merged.seek(10).is_none());
        Ok(())
    }

    #[test]
    fn errors_surface_after_go_visible_items() {
        let error = || ErrorPostings::<u64>::new(ErrorKind::InvalidData("boom").into());
        let boxed = |p: Dynamic<'static, u64>| p;
        let merged = merge([boxed(Box::new(list(&[1, 2]))), boxed(Box::new(error()))]).unwrap();
        let items: Vec<_> = merged.collect();
        assert!(matches!(
            items
                .iter()
                .map(|r| r.as_ref().map_err(crate::Error::kind))
                .collect::<Vec<_>>()[..],
            [Ok(1), Ok(2), Err(ErrorKind::InvalidData("boom"))]
        ));
        let difference = without(list(&[1, 2]), error());
        let items: Vec<_> = difference.collect();
        assert!(matches!(items[..], [Ok(1), Ok(2), Err(_)]));
        let intersection =
            intersect([boxed(Box::new(list(&[]))), boxed(Box::new(error()))]).unwrap();
        assert!(expand_postings(intersection).is_err());
        let sentinel = intersect([
            boxed(Box::<EmptyPostings<u64>>::default()),
            boxed(Box::new(error())),
        ])
        .unwrap();
        assert!(expand_postings(sentinel).unwrap().is_empty());
    }

    #[test]
    fn partially_consumed_lookup_is_not_the_sentinel() -> Result<()> {
        let mut lookup = Lookup::new(Box::new(list(&[1, 2])))?;
        assert_eq!(lookup.next_ref().transpose()?, Some(1));
        assert!(!lookup.is_empty_postings());
        let rest = intersect([
            Box::new(lookup) as Dynamic<'_, u64>,
            Box::new(list(&[2, 3])),
        ])?;
        assert_eq!(expand_postings(rest)?, [2]);
        assert!(Lookup::new(Box::new(list(&[])))?.is_empty_postings());
        Ok(())
    }
}
