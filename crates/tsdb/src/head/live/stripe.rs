//! Striped live-head storage: 512 hash-partitioned [`SeriesStripe`]s,
//! 512 reference-partitioned [`RefStripe`]s, compact [`SlotId`] addressing,
//! and decoupled label-order tracking ([`OrderState`]).
//!
//! All code here is 100% safe Rust (`#![forbid(unsafe_code)]`). Every per-stripe
//! collection starts at capacity 0 so an empty `Db` allocates no per-stripe
//! heap buffers until series actually land in a stripe.

use super::{LabelSet, Truncated};
use crate::head::{
    BuiltSeries, Finished, IdentityBuildHasher, PendingSeries, Workspace, labels_eq,
};
use crate::{ErrorKind, Result};
use std::{
    collections::{HashMap, HashSet},
    hash::{BuildHasher, Hasher},
    ops::{Deref, DerefMut},
    sync::{
        Condvar, Mutex, PoisonError, RwLock,
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering},
    },
};

/// Cache-line padded wrapper (100% safe Rust) preventing false sharing between
/// adjacent stripe locks and atomic summary counters.
#[repr(align(64))]
pub(crate) struct CachePadded<T>(pub(crate) T);

impl<T> CachePadded<T> {
    #[inline]
    pub(crate) fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for CachePadded<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// Number of live series and reference stripes (power of two).
pub(crate) const NUM_STRIPES: usize = 512;

/// Bits of [`SlotId`] dedicated to the stripe index (`1 << 9 == 512`).
pub(crate) const STRIPE_SHIFT: u32 = 9;

/// Bits of [`SlotId`] dedicated to the per-stripe local slot index (8,388,608 slots/stripe).
pub(crate) const LOCAL_BITS: u32 = u32::BITS - STRIPE_SHIFT;

/// Bitmask for the per-stripe local slot index (`0..=8_388_607`).
pub(crate) const LOCAL_MASK: u32 = (1 << LOCAL_BITS) - 1;

/// Sentinel used inside per-stripe compaction maps for deleted local slots.
pub(super) const DEAD_LOCAL: u32 = u32::MAX;

/// Compact 32-bit address of a live head series slot:
/// `[31..23]` = stripe (`0..511`), `[22..0]` = local index (`0..8_388_607`).
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct SlotId(u32);

impl SlotId {
    /// Pack `(stripe, local)` into a [`SlotId`], returning an error if either
    /// component exceeds its bit budget.
    #[inline]
    pub(crate) fn new(stripe: usize, local: usize) -> Result<Self> {
        if stripe >= NUM_STRIPES || local > LOCAL_MASK as usize {
            return Err(ErrorKind::InvalidData("head series slot overflow").into());
        }
        Ok(Self(((stripe as u32) << LOCAL_BITS) | (local as u32)))
    }

    /// Pack `(stripe, local)` without runtime bounds checks (debug-asserted).
    #[inline]
    pub(crate) fn new_unchecked(stripe: usize, local: usize) -> Self {
        debug_assert!(stripe < NUM_STRIPES);
        debug_assert!(local <= LOCAL_MASK as usize);
        Self(((stripe as u32) << LOCAL_BITS) | (local as u32))
    }

    /// Stripe index in `0..NUM_STRIPES`.
    #[inline]
    pub(crate) fn stripe(self) -> usize {
        (self.0 >> LOCAL_BITS) as usize
    }

    /// Local slot index within the stripe (`0..=LOCAL_MASK`).
    #[inline]
    pub(crate) fn local(self) -> usize {
        (self.0 & LOCAL_MASK) as usize
    }

    /// Local slot index as `u32`.
    #[inline]
    pub(crate) fn local_u32(self) -> u32 {
        self.0 & LOCAL_MASK
    }

    /// Construct from a raw packed `u32`.
    #[inline]
    pub(crate) fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    /// Return the raw packed `u32`.
    #[inline]
    pub(crate) fn to_raw(self) -> u32 {
        self.0
    }
}

/// Partition a series label hash into one of [`NUM_STRIPES`] series stripes.
#[inline]
pub(crate) fn series_stripe_idx(label_hash: u64) -> usize {
    ((label_hash >> 32) as usize) & (NUM_STRIPES - 1)
}

/// Partition a series reference into one of [`NUM_STRIPES`] reference stripes.
///
/// Groups blocks of 64 sequential references per stripe so a scraper iterating
/// its series hits L1-hot stripes while disjoint scrapers land on distinct stripes.
#[inline]
pub(crate) fn ref_stripe_idx(reference: u64) -> usize {
    ((reference >> 6) as usize) & (NUM_STRIPES - 1)
}

/// Fast non-cryptographic Fibonacci hasher for monotonic `u64`/`u32` IDs
/// (`HeadSeriesRef`, per-stripe `local_idx`, [`SlotId`]).
#[derive(Default)]
pub(crate) struct RefHasher(u64);

impl Hasher for RefHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ u64::from(b);
        }
    }

    #[inline]
    fn write_u32(&mut self, value: u32) {
        let h = u64::from(value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 = h ^ (h >> 32);
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        // Fold high product bits into the low bits so `ref_stripe_idx` fixing
        // bits 6..14 does not cluster home buckets while keeping the top H2 bits
        // independent.
        let h = value.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 = h ^ (h >> 32);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        let h = (value as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 = h ^ (h >> 32);
    }
}

/// [`BuildHasher`] for [`RefHasher`].
#[derive(Clone, Default)]
pub(crate) struct RefBuildHasher;

impl BuildHasher for RefBuildHasher {
    type Hasher = RefHasher;

    #[inline]
    fn build_hasher(&self) -> RefHasher {
        RefHasher(0)
    }
}

/// One of 512 reference-to-slot partitions (`ref -> SlotId`).
pub(crate) struct RefStripe {
    by_ref: HashMap<u64, SlotId, RefBuildHasher>,
}

impl Default for RefStripe {
    fn default() -> Self {
        Self::new()
    }
}

impl RefStripe {
    pub(crate) fn new() -> Self {
        Self {
            by_ref: HashMap::with_hasher(RefBuildHasher),
        }
    }

    #[inline]
    pub(crate) fn get(&self, reference: u64) -> Option<SlotId> {
        self.by_ref.get(&reference).copied()
    }

    #[inline]
    pub(crate) fn insert(&mut self, reference: u64, slot: SlotId) {
        self.by_ref.insert(reference, slot);
    }

    /// Remove `reference` only if it still maps to `expected`, using a single
    /// hash probe. Returns whether the entry was removed.
    #[inline]
    pub(crate) fn remove_for(&mut self, reference: u64, expected: SlotId) -> bool {
        if let std::collections::hash_map::Entry::Occupied(entry) = self.by_ref.entry(reference)
            && *entry.get() == expected
        {
            entry.remove();
            return true;
        }
        false
    }

    pub(crate) fn shrink_if_oversized(&mut self) {
        if self.by_ref.capacity() > 64
            && self.by_ref.len().saturating_mul(4) < self.by_ref.capacity()
        {
            let target = self.by_ref.len().saturating_mul(2);
            self.by_ref.shrink_to(target);
        }
    }

    pub(crate) fn clear_and_shrink(&mut self) {
        self.by_ref.clear();
        if self.by_ref.capacity() > 64 {
            self.by_ref.shrink_to(0);
        }
    }

    #[cfg(any(test, debug_assertions))]
    #[inline]
    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&u64, &SlotId)> {
        self.by_ref.iter()
    }

    #[inline]
    pub(crate) fn retain(&mut self, f: impl FnMut(&u64, &mut SlotId) -> bool) {
        self.by_ref.retain(f);
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.by_ref.len()
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn capacity(&self) -> usize {
        self.by_ref.capacity()
    }
}

/// One of 512 label-hash partitions owning authoritative live series storage,
/// its single label index, per-series publication cache, kept versions, OOO
/// tracking, and GC hints.
///
/// All backing collections start at capacity 0.
pub(crate) struct SeriesStripe {
    pub(super) series: Vec<PendingSeries>,
    pub(super) alive: Vec<bool>,
    pub(super) free_slots: Vec<u32>,
    // Authoritative live label index for this stripe: maps cached `label_hash`
    // to `local_idx` in `series`, with `label_colliding` holding rare same-hash
    // collisions without duplicating `LabelSet` or `reference`.
    pub(super) label_hashed: HashMap<u64, u32, IdentityBuildHasher>,
    pub(super) label_colliding: Vec<u32>,
    // Published form of each local slot: `None` before its first publication,
    // `Some(None)` while startup GC would drop it.
    pub(super) cache: Vec<Option<Option<Finished>>>,
    pub(super) is_dirty: Vec<bool>,
    pub(super) in_dirty: Vec<bool>,
    pub(super) dirty: Vec<u32>,
    // Newest committed in-order timestamp per local slot.
    pub(super) newest: Vec<Option<i64>>,
    // Highest open appender generation that touched each local slot; atomic so
    // `Appender::append_sample` marks usage under a shared read lock.
    pub(super) used: Vec<AtomicU64>,
    // View epoch of each local slot's last change.
    pub(super) changed: Vec<u64>,
    // Whether each local slot was published in the last visibility scan;
    // atomic so off-lock `Db::view()` scans can update it under `.read()`.
    pub(super) visible: Vec<AtomicBool>,
    // Kept historical versions for live views: `local_idx -> [(from, until, built)]`.
    pub(super) kept: HashMap<u32, Vec<(u64, u64, BuiltSeries)>, RefBuildHasher>,
    // Local slots currently holding (or recently holding) out-of-order data.
    pub(super) ooo_series: Vec<u32>,
    pub(super) in_ooo: Vec<bool>,
    // Live local slots currently without in-order data (empty, exemplar-only,
    // OOO-only, or pending-commit), used by OOO-scoped GC.
    pub(super) empty_candidates: HashSet<u32, RefBuildHasher>,
    // Go's `lastExemplarTs` as `AppendExemplar` sets it before commit, protected
    // by a leaf mutex so `append_exemplar` can run under a shared read lock.
    pub(super) appended_exemplar_times: Mutex<HashMap<u32, i64, RefBuildHasher>>,
    pub(super) live_count: u32,
    // Exact count of live series in this stripe where `series.is_mmap_ready()`.
    pub(super) mmap_ready: u32,
    // Exact count of live persisted non-OOO `DiskChunk`s in this stripe.
    pub(super) in_order_disk_chunk_count: usize,
    // Cached minimum `chunks_head` file sequence among live non-OOO disk chunks
    // in this stripe (`None` when invalidated by stale eviction, `Some(None)`
    // when none exist).
    pub(super) oldest_in_order_chunk_file: Option<Option<u64>>,
    // Cached minimum `in_order_min(series)` across live series in this stripe
    // (`None` when invalidated by stale eviction, `Some(None)` when none have
    // in-order data).
    pub(super) actual_in_order_min: Option<Option<i64>>,
    // Highest head GC `mint` already completed on this stripe.
    pub(super) truncated_to: i64,
    // Conservative hints avoiding scanning this stripe when false.
    pub(super) any_minimum_sensitive: bool,
    pub(super) any_disk_chunks: bool,
}

impl Default for SeriesStripe {
    fn default() -> Self {
        Self::new()
    }
}

impl SeriesStripe {
    pub(crate) fn new() -> Self {
        Self {
            series: Vec::new(),
            alive: Vec::new(),
            free_slots: Vec::new(),
            label_hashed: HashMap::with_hasher(IdentityBuildHasher),
            label_colliding: Vec::new(),
            cache: Vec::new(),
            is_dirty: Vec::new(),
            in_dirty: Vec::new(),
            dirty: Vec::new(),
            newest: Vec::new(),
            used: Vec::new(),
            changed: Vec::new(),
            visible: Vec::new(),
            kept: HashMap::with_hasher(RefBuildHasher),
            ooo_series: Vec::new(),
            in_ooo: Vec::new(),
            empty_candidates: HashSet::with_hasher(RefBuildHasher),
            appended_exemplar_times: Mutex::new(HashMap::with_hasher(RefBuildHasher)),
            live_count: 0,
            mmap_ready: 0,
            in_order_disk_chunk_count: 0,
            oldest_in_order_chunk_file: Some(None),
            actual_in_order_min: Some(None),
            truncated_to: i64::MIN,
            any_minimum_sensitive: false,
            any_disk_chunks: false,
        }
    }

    /// Look up a live series in this stripe by pre-computed `label_hash` and
    /// borrowed sorted `(name, value)` pairs.
    #[inline]
    pub(crate) fn lookup_borrowed<'a, I>(&self, hash: u64, len: usize, pairs: I) -> Option<u32>
    where
        I: Iterator<Item = (&'a str, &'a str)> + Clone,
    {
        match self.label_hashed.get(&hash) {
            Some(&local)
                if self.alive[local as usize]
                    && labels_eq(&self.series[local as usize].labels, len, pairs.clone()) =>
            {
                Some(local)
            }
            _ if self.label_colliding.is_empty() => None,
            _ => self.label_colliding.iter().copied().find(|&local| {
                self.alive[local as usize]
                    && labels_eq(&self.series[local as usize].labels, len, pairs.clone())
            }),
        }
    }

    /// Insert `local` under `hash` using a single hash probe, handling rare
    /// hash collisions in `label_colliding`.
    pub(crate) fn insert_label(&mut self, hash: u64, local: u32) {
        let labels = &self.series[local as usize].labels;
        match self.label_hashed.entry(hash) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                if !self.label_colliding.is_empty() {
                    let series = &self.series;
                    let alive = &self.alive;
                    self.label_colliding.retain(|&other| {
                        other != local
                            && (!alive[other as usize] || series[other as usize].labels != *labels)
                    });
                }
                slot.insert(local);
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                let existing = *slot.get();
                if !self.alive[existing as usize]
                    || self.series[existing as usize].labels == *labels
                {
                    slot.insert(local);
                    if !self.label_colliding.is_empty() {
                        let series = &self.series;
                        let alive = &self.alive;
                        self.label_colliding.retain(|&other| {
                            other != local
                                && (!alive[other as usize]
                                    || series[other as usize].labels != *labels)
                        });
                    }
                } else if let Some(existing_slot) =
                    self.label_colliding.iter_mut().find(|&&mut other| {
                        self.alive[other as usize] && self.series[other as usize].labels == *labels
                    })
                {
                    *existing_slot = local;
                } else {
                    self.label_colliding.push(local);
                }
            }
        }
    }

    /// Remove `local` from this stripe's label index using its cached `hash`
    /// with a single hash probe, promoting any same-hash colliding survivor
    /// without dereferencing label strings.
    pub(crate) fn remove_label(&mut self, hash: u64, local: u32) {
        if let std::collections::hash_map::Entry::Occupied(mut slot) = self.label_hashed.entry(hash)
            && *slot.get() == local
        {
            if !self.label_colliding.is_empty()
                && let Some(pos) = self
                    .label_colliding
                    .iter()
                    .position(|&other| self.series[other as usize].label_hash == hash)
            {
                let promoted = self.label_colliding.swap_remove(pos);
                slot.insert(promoted);
                return;
            }
            slot.remove();
            return;
        }
        if !self.label_colliding.is_empty()
            && let Some(pos) = self
                .label_colliding
                .iter()
                .position(|&other| other == local)
        {
            self.label_colliding.swap_remove(pos);
        }
    }

    pub(crate) fn shrink_label_index_if_oversized(&mut self) {
        if self.label_hashed.capacity() > 64
            && self.label_hashed.len().saturating_mul(4) < self.label_hashed.capacity()
        {
            let target = self.label_hashed.len().saturating_mul(2);
            self.label_hashed.shrink_to(target);
        }
        if self.label_colliding.is_empty() && self.label_colliding.capacity() > 16 {
            self.label_colliding.shrink_to(0);
        }
    }

    #[inline]
    pub(crate) fn mark_used(&self, local: usize, id: u64) {
        let slot = &self.used[local];
        if slot.load(Ordering::Relaxed) < id {
            slot.fetch_max(id, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn used_at(&self, local: usize) -> u64 {
        self.used[local].load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn mark_ooo(&mut self, local: u32) {
        let idx = local as usize;
        if !self.in_ooo[idx] {
            self.in_ooo[idx] = true;
            self.ooo_series.push(local);
        }
    }

    #[inline]
    pub(crate) fn mark_dirty(&mut self, local: u32) {
        let idx = local as usize;
        self.is_dirty[idx] = true;
        if !self.in_dirty[idx] {
            self.in_dirty[idx] = true;
            self.dirty.push(local);
        }
    }

    #[inline]
    pub(crate) fn update_mmap_ready(&mut self, was_ready: bool, now_ready: bool) {
        if now_ready && !was_ready {
            self.mmap_ready += 1;
        } else if was_ready && !now_ready {
            self.mmap_ready = self.mmap_ready.saturating_sub(1);
        }
    }

    pub(crate) fn protect_exemplar(&self, local: u32, timestamp: i64) {
        let mut times = self
            .appended_exemplar_times
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let time = times.entry(local).or_insert(timestamp);
        *time = (*time).max(timestamp);
    }

    #[inline]
    pub(crate) fn kept_at(&self, local: u32, epoch: u64) -> Option<BuiltSeries> {
        self.kept
            .get(&local)
            .and_then(|versions| {
                let position = versions.partition_point(|(_, until, _)| *until <= epoch);
                versions.get(position).filter(|(from, _, _)| *from <= epoch)
            })
            .map(|(_, _, built)| built.clone())
    }

    /// Clear all per-slot storage of a stripe that already has `live_count == 0`,
    /// preserving `self.kept` (for any open views) and deferring backing vector
    /// deallocations into `garbage`.
    pub(super) fn clear_empty(&mut self, workspace: &mut Workspace<'_>, garbage: &mut Truncated) {
        debug_assert_eq!(self.live_count, 0);
        let series_cap = self.series.capacity();
        if series_cap > 0 {
            let old = std::mem::take(&mut self.series);
            workspace.used = workspace
                .used
                .saturating_sub(series_cap.saturating_mul(size_of::<PendingSeries>()));
            garbage.old_series.push(old);
        }
        if self.cache.capacity() > 0 {
            garbage.old_cache.push(std::mem::take(&mut self.cache));
        }
        self.alive.clear();
        self.alive.shrink_to(0);
        self.free_slots.clear();
        self.free_slots.shrink_to(0);
        self.label_hashed.clear();
        if self.label_hashed.capacity() > 64 {
            self.label_hashed.shrink_to(0);
        }
        self.label_colliding.clear();
        if self.label_colliding.capacity() > 16 {
            self.label_colliding.shrink_to(0);
        }
        self.is_dirty.clear();
        self.is_dirty.shrink_to(0);
        self.in_dirty.clear();
        self.in_dirty.shrink_to(0);
        self.dirty.clear();
        self.dirty.shrink_to(0);
        self.newest.clear();
        self.newest.shrink_to(0);
        self.used.clear();
        self.used.shrink_to(0);
        self.changed.clear();
        self.changed.shrink_to(0);
        self.visible.clear();
        self.visible.shrink_to(0);
        self.ooo_series.clear();
        self.ooo_series.shrink_to(0);
        self.in_ooo.clear();
        self.in_ooo.shrink_to(0);
        self.empty_candidates.clear();
        if self.empty_candidates.capacity() > 64 {
            self.empty_candidates.shrink_to(0);
        }
        let appended = self
            .appended_exemplar_times
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        appended.clear();
        if appended.capacity() > 64 {
            appended.shrink_to(0);
        }
        self.mmap_ready = 0;
        self.any_minimum_sensitive = false;
        self.any_disk_chunks = false;
        self.in_order_disk_chunk_count = 0;
        self.oldest_in_order_chunk_file = Some(None);
        self.actual_in_order_min = Some(None);
    }

    /// Compact deleted slots out of this stripe, returning `Some(map)` (mapping
    /// old local index -> new local index or [`DEAD_LOCAL`]) when any slots were
    /// removed, or `None` when the stripe had no deleted slots.
    ///
    /// Caller must have already preserved live views in `self.kept` and updated
    /// `ref_stripes` for any references whose `SlotId` moves.
    pub(super) fn compact_slots(
        &mut self,
        epoch: u64,
        workspace: &mut Workspace<'_>,
        garbage: &mut Truncated,
    ) -> Option<Vec<u32>> {
        let count = self.series.len();
        let first_deleted = self.series.iter().position(|series| series.deleted)?;
        let mut map = Vec::with_capacity(count);
        for index in 0..first_deleted {
            map.push(index as u32);
        }
        let mut live = first_deleted;
        for index in first_deleted..count {
            let series = &mut self.series[index];
            if series.deleted {
                if let Some(metadata) = series.metadata.take() {
                    let bytes = size_of::<(u8, String, String)>()
                        .saturating_add(metadata.1.capacity())
                        .saturating_add(metadata.2.capacity());
                    workspace.used = workspace.used.saturating_sub(bytes);
                    garbage.metadata.push(metadata);
                }
                self.alive[index] = false;
                map.push(DEAD_LOCAL);
            } else {
                map.push(live as u32);
                live += 1;
            }
        }
        self.live_count = live as u32;
        if live == 0 {
            for series in &mut self.series {
                garbage.clear_series(series);
            }
            for entry in &mut self.cache {
                if let Some(Some(finished)) = entry.take() {
                    garbage.push_finished(finished, self.any_disk_chunks);
                }
            }
            self.clear_empty(workspace, garbage);
            return Some(map);
        }

        fn compact_copy<T: Copy>(values: &mut Vec<T>, map: &[u32], first_deleted: usize) {
            if first_deleted >= values.len() {
                return;
            }
            let mut write = first_deleted;
            for read in (first_deleted + 1)..values.len() {
                if map[read] != DEAD_LOCAL {
                    values[write] = values[read];
                    write += 1;
                }
            }
            values.truncate(write);
        }

        fn renumber_u32(positions: &mut Vec<u32>, map: &[u32]) {
            positions.retain_mut(|position| {
                *position = map[*position as usize];
                *position != DEAD_LOCAL
            });
        }

        let shrink_threshold = live.max(1).saturating_mul(2);
        if self.series.capacity() > shrink_threshold {
            let old_cap = self.series.capacity();
            let mut compact = Vec::with_capacity(live);
            for series in self.series.drain(..) {
                if series.deleted {
                    garbage.push_series(series);
                } else {
                    compact.push(series);
                }
            }
            let new_cap = compact.capacity();
            if old_cap > new_cap {
                workspace.used = workspace
                    .used
                    .saturating_sub((old_cap - new_cap).saturating_mul(size_of::<PendingSeries>()));
            }
            garbage
                .old_series
                .push(std::mem::replace(&mut self.series, compact));
        } else {
            for series in self
                .series
                .extract_if(first_deleted.., |series| series.deleted)
            {
                garbage.push_series(series);
            }
        }
        if self.cache.capacity() > shrink_threshold {
            let mut compact = Vec::with_capacity(live);
            for (pos, entry) in self.cache.drain(..).enumerate() {
                if map[pos] == DEAD_LOCAL {
                    if let Some(Some(finished)) = entry {
                        garbage.push_finished(finished, self.any_disk_chunks);
                    }
                } else {
                    compact.push(entry);
                }
            }
            garbage
                .old_cache
                .push(std::mem::replace(&mut self.cache, compact));
        } else if first_deleted < self.cache.len() {
            let mut pos = first_deleted;
            for entry in self.cache.extract_if(first_deleted.., |_| {
                let dead = map[pos] == DEAD_LOCAL;
                pos += 1;
                dead
            }) {
                if let Some(Some(finished)) = entry {
                    garbage.push_finished(finished, self.any_disk_chunks);
                }
            }
        }
        // Compact atomic `used` and `visible` slots in place.
        {
            let mut write = first_deleted;
            for read in (first_deleted + 1)..self.used.len() {
                if map[read] != DEAD_LOCAL {
                    let val = self.used[read].load(Ordering::Relaxed);
                    self.used[write].store(val, Ordering::Relaxed);
                    let vis = self.visible[read].load(Ordering::Relaxed);
                    self.visible[write].store(vis, Ordering::Relaxed);
                    write += 1;
                }
            }
            self.used.truncate(write);
            self.visible.truncate(write);
        }
        compact_copy(&mut self.is_dirty, &map, first_deleted);
        compact_copy(&mut self.in_dirty, &map, first_deleted);
        compact_copy(&mut self.newest, &map, first_deleted);
        compact_copy(&mut self.in_ooo, &map, first_deleted);
        self.alive.truncate(live);
        self.alive.fill(true);
        self.changed.truncate(live);
        self.changed.fill(epoch);
        self.free_slots.clear();
        if self.free_slots.capacity() > shrink_threshold {
            self.free_slots.shrink_to_fit();
        }
        renumber_u32(&mut self.dirty, &map);
        renumber_u32(&mut self.ooo_series, &map);
        if !self.empty_candidates.is_empty() {
            let mut renumbered =
                HashSet::with_capacity_and_hasher(self.empty_candidates.len(), RefBuildHasher);
            for local in self.empty_candidates.drain() {
                let next = map[local as usize];
                if next != DEAD_LOCAL {
                    renumbered.insert(next);
                }
            }
            self.empty_candidates = renumbered;
        }
        // Renumber label index entries and promote any surviving colliding
        // entries whose hash bucket became vacant.
        self.label_hashed.retain(|_, local| {
            let next = map[*local as usize];
            if next == DEAD_LOCAL {
                false
            } else {
                *local = next;
                true
            }
        });
        if !self.label_colliding.is_empty() {
            let old_colliding = std::mem::take(&mut self.label_colliding);
            for local in old_colliding {
                let next = map[local as usize];
                if next == DEAD_LOCAL {
                    continue;
                }
                let hash = self.series[next as usize].label_hash;
                match self.label_hashed.entry(hash) {
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        slot.insert(next);
                    }
                    std::collections::hash_map::Entry::Occupied(_) => {
                        self.label_colliding.push(next);
                    }
                }
            }
        }
        self.shrink_label_index_if_oversized();
        let appended = self
            .appended_exemplar_times
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if !appended.is_empty() {
            *appended = std::mem::take(appended)
                .into_iter()
                .filter(|(local, _)| map[*local as usize] != DEAD_LOCAL)
                .map(|(local, time)| (map[local as usize], time))
                .collect();
        }
        Some(map)
    }

    /// Release all retained state on final shutdown (`release_closed`).
    pub(super) fn release_closed(&mut self) {
        self.series.clear();
        self.alive.clear();
        self.free_slots.clear();
        self.label_hashed.clear();
        self.label_colliding.clear();
        self.cache.clear();
        self.is_dirty.clear();
        self.in_dirty.clear();
        self.dirty.clear();
        self.newest.clear();
        self.used.clear();
        self.changed.clear();
        self.visible.clear();
        self.kept.clear();
        self.ooo_series.clear();
        self.in_ooo.clear();
        self.empty_candidates.clear();
        self.appended_exemplar_times
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.live_count = 0;
        self.mmap_ready = 0;
        self.any_minimum_sensitive = false;
        self.any_disk_chunks = false;
        self.in_order_disk_chunk_count = 0;
        self.oldest_in_order_chunk_file = Some(None);
        self.actual_in_order_min = Some(None);
    }

    #[cfg(test)]
    pub(super) fn label_len(&self) -> usize {
        self.label_hashed.len() + self.label_colliding.len()
    }

    #[cfg(test)]
    pub(super) fn colliding_len(&self) -> usize {
        self.label_colliding.len()
    }

    /// Move `occupier_local` from `occupier_old_hash` into `victim_hash` and
    /// push `victim_local` into `label_colliding` (updating `occupier`'s cached
    /// `label_hash` to `victim_hash`) so tests exercise real same-hash
    /// collision lookup, promotion, and deletion within a single stripe.
    #[cfg(test)]
    pub(super) fn force_same_hash_collision_for_test(
        &mut self,
        occupier_old_hash: u64,
        occupier_local: u32,
        victim_hash: u64,
        victim_local: u32,
    ) {
        let occupier = self
            .label_hashed
            .remove(&occupier_old_hash)
            .expect("occupier in label_hashed");
        assert_eq!(occupier, occupier_local);
        let victim = self
            .label_hashed
            .remove(&victim_hash)
            .expect("victim in label_hashed");
        assert_eq!(victim, victim_local);
        self.series[occupier_local as usize].label_hash = victim_hash;
        self.label_hashed.insert(victim_hash, occupier);
        self.label_colliding.push(victim);
    }

    #[cfg(test)]
    pub(super) fn move_to_colliding_for_test(&mut self, label_hash: u64, local: u32) {
        let entry = self
            .label_hashed
            .remove(&label_hash)
            .expect("entry in label_hashed");
        assert_eq!(entry, local);
        self.label_colliding.push(entry);
    }
}

/// Concurrency handle wrapping one [`SeriesStripe`] with its `RwLock` (Rank 6),
/// leaf commit-ticket condvar (Rank 16, never held while locking `data`), and
/// lock-free atomic summary flags for ~1 ns stripe skips.
pub(crate) struct SeriesStripeHandle {
    pub(crate) data: RwLock<SeriesStripe>,
    // Leaf commit ordering ticket (Rank 16): fast uncontended path uses
    // lock-free `applied_ticket` / `ticket_waiters` with SeqCst pairing so
    // uncontended commits pay zero mutex or condvar overhead, falling back to
    // `ticket_mtx` / `ticket_cv` only when another commit is ahead on this stripe.
    applied_ticket: AtomicU64,
    ticket_waiters: AtomicU32,
    ticket_mtx: Mutex<()>,
    ticket_cv: Condvar,
    // Lock-free summary atomics mirroring `SeriesStripe` fields for ~1 ns skips.
    pub(crate) mmap_ready: AtomicU32,
    pub(crate) has_ooo: AtomicBool,
    pub(crate) has_empty_candidates: AtomicBool,
    pub(crate) has_kept: AtomicBool,
    pub(crate) any_minimum_sensitive: AtomicBool,
    pub(crate) truncated_to: AtomicI64,
    pub(crate) live_count: AtomicU32,
}

impl SeriesStripeHandle {
    pub(crate) fn new(stripe: SeriesStripe) -> Self {
        let mmap_ready = AtomicU32::new(stripe.mmap_ready);
        let has_ooo = AtomicBool::new(!stripe.ooo_series.is_empty());
        let has_empty_candidates = AtomicBool::new(!stripe.empty_candidates.is_empty());
        let has_kept = AtomicBool::new(!stripe.kept.is_empty());
        let any_minimum_sensitive = AtomicBool::new(stripe.any_minimum_sensitive);
        let truncated_to = AtomicI64::new(stripe.truncated_to);
        let live_count = AtomicU32::new(stripe.live_count);
        Self {
            data: RwLock::new(stripe),
            applied_ticket: AtomicU64::new(0),
            ticket_waiters: AtomicU32::new(0),
            ticket_mtx: Mutex::new(()),
            ticket_cv: Condvar::new(),
            mmap_ready,
            has_ooo,
            has_empty_candidates,
            has_kept,
            any_minimum_sensitive,
            truncated_to,
            live_count,
        }
    }

    /// Refresh all lock-free summary atomics from `stripe` while holding
    /// `self.data.write()`.
    #[inline]
    pub(crate) fn sync_atomics(&self, stripe: &SeriesStripe) {
        self.mmap_ready.store(stripe.mmap_ready, Ordering::Release);
        self.has_ooo
            .store(!stripe.ooo_series.is_empty(), Ordering::Release);
        self.has_empty_candidates
            .store(!stripe.empty_candidates.is_empty(), Ordering::Release);
        self.has_kept
            .store(!stripe.kept.is_empty(), Ordering::Release);
        self.any_minimum_sensitive
            .store(stripe.any_minimum_sensitive, Ordering::Release);
        self.truncated_to
            .store(stripe.truncated_to, Ordering::Release);
        self.live_count.store(stripe.live_count, Ordering::Release);
    }

    /// Wait until the applied commit ticket on this stripe reaches `target`.
    /// Must NOT be called while holding `self.data` or any Rank 6..15 lock!
    #[inline]
    pub(crate) fn wait_ticket(&self, target: u64) {
        if self.applied_ticket.load(Ordering::Acquire) >= target {
            return;
        }
        self.wait_ticket_slow(target);
    }

    #[cold]
    fn wait_ticket_slow(&self, target: u64) {
        self.ticket_waiters.fetch_add(1, Ordering::SeqCst);
        let mut guard = self
            .ticket_mtx
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while self.applied_ticket.load(Ordering::SeqCst) < target {
            guard = self
                .ticket_cv
                .wait(guard)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(guard);
        self.ticket_waiters.fetch_sub(1, Ordering::Relaxed);
    }

    /// Wait until the applied commit ticket equals `expected` (for exact
    /// ascending ticket execution).
    #[inline]
    pub(crate) fn wait_exact_ticket(&self, expected: u64) {
        if self.applied_ticket.load(Ordering::Acquire) == expected {
            return;
        }
        self.wait_exact_ticket_slow(expected);
    }

    #[cold]
    fn wait_exact_ticket_slow(&self, expected: u64) {
        self.ticket_waiters.fetch_add(1, Ordering::SeqCst);
        let mut guard = self
            .ticket_mtx
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while self.applied_ticket.load(Ordering::SeqCst) != expected {
            guard = self
                .ticket_cv
                .wait(guard)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(guard);
        self.ticket_waiters.fetch_sub(1, Ordering::Relaxed);
    }

    /// Advance the applied commit ticket from `expected` to `expected + 1` and
    /// wake waiters if any are parked. Must NOT be called while holding `self.data`.
    #[inline]
    pub(crate) fn complete_ticket(&self, expected: u64) {
        let prev = self.applied_ticket.swap(expected + 1, Ordering::SeqCst);
        debug_assert_eq!(prev, expected);
        if self.ticket_waiters.load(Ordering::SeqCst) > 0 {
            self.notify_ticket_waiters();
        }
    }

    #[cold]
    fn notify_ticket_waiters(&self) {
        let _guard = self
            .ticket_mtx
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.ticket_cv.notify_all();
    }
}

/// One entry in [`OrderState`], holding the slot, primary reference, and shared
/// label set so sorting, merging, and view index preparation avoid random
/// stripe lookups.
#[derive(Clone)]
pub(crate) struct OrderEntry {
    pub(crate) slot: SlotId,
    pub(crate) reference: u64,
    pub(crate) labels: LabelSet,
}

/// Global label-sorted order of live series across all 512 stripes.
#[derive(Default)]
pub(crate) struct OrderState {
    pub(super) sorted: Vec<OrderEntry>,
    pub(super) unsorted: Vec<OrderEntry>,
    pub(super) order_generation: u64,
}

impl OrderState {
    pub(super) fn push_unsorted(&mut self, entry: OrderEntry) {
        self.unsorted.push(entry);
    }

    pub(super) fn merge_unsorted(&mut self) {
        if self.unsorted.is_empty() {
            return;
        }
        let new = std::mem::take(&mut self.unsorted);
        let old = std::mem::take(&mut self.sorted);
        self.sorted = merge_order_entries(old, new);
        self.order_generation += 1;
    }

    pub(super) fn label_order(&self) -> Option<LabelOrder> {
        if self.unsorted.is_empty() {
            return None;
        }
        Some(LabelOrder {
            generation: self.order_generation,
            sorted: self.sorted.clone(),
            unsorted: self.unsorted.clone(),
        })
    }

    pub(super) fn apply_label_order(&mut self, order: MergedOrder) {
        if order.generation != self.order_generation {
            return;
        }
        debug_assert!(self.unsorted.len() >= order.unsorted);
        self.sorted = order.sorted;
        self.unsorted.drain(..order.unsorted);
        self.order_generation += 1;
    }

    /// Remove entries whose slot is no longer alive, deferring dropped
    /// [`LabelSet`] `Arc`s into `deferred_labels`.
    #[cfg(test)]
    pub(super) fn prune_dead(
        &mut self,
        is_alive: impl Fn(SlotId) -> bool,
        deferred_labels: &mut Vec<LabelSet>,
    ) {
        for entry in self.sorted.extract_if(.., |entry| !is_alive(entry.slot)) {
            deferred_labels.push(entry.labels);
        }
        for entry in self.unsorted.extract_if(.., |entry| !is_alive(entry.slot)) {
            deferred_labels.push(entry.labels);
        }
        self.order_generation += 1;
    }

    /// Remove entries whose primary reference is in `deleted_refs`, deferring
    /// dropped [`LabelSet`] `Arc`s into `deferred_labels`.
    ///
    /// Filtering by monotonic `reference` rather than `SlotId` ensures a newly
    /// created series that reused a freed slot during concurrent GC or eviction
    /// is never accidentally pruned.
    pub(super) fn prune_dead_refs(
        &mut self,
        deleted_refs: &HashSet<u64, RefBuildHasher>,
        deferred_labels: &mut Vec<LabelSet>,
    ) {
        if deleted_refs.is_empty() {
            return;
        }
        for entry in self
            .sorted
            .extract_if(.., |entry| deleted_refs.contains(&entry.reference))
        {
            deferred_labels.push(entry.labels);
        }
        for entry in self
            .unsorted
            .extract_if(.., |entry| deleted_refs.contains(&entry.reference))
        {
            deferred_labels.push(entry.labels);
        }
        self.order_generation += 1;
    }

    /// Update `SlotId`s for entries belonging to compacted stripes in `maps`,
    /// removing any mapped to [`DEAD_LOCAL`] into `deferred_labels`.
    pub(super) fn renumber_stripes(
        &mut self,
        maps: &[Option<Vec<u32>>; NUM_STRIPES],
        deferred_labels: &mut Vec<LabelSet>,
    ) {
        for vec in [&mut self.sorted, &mut self.unsorted] {
            for entry in vec.extract_if(.., |entry| {
                let s = entry.slot.stripe();
                if let Some(map) = &maps[s] {
                    let next = map[entry.slot.local()];
                    if next == DEAD_LOCAL {
                        true
                    } else {
                        entry.slot = SlotId::new_unchecked(s, next as usize);
                        false
                    }
                } else {
                    false
                }
            }) {
                deferred_labels.push(entry.labels);
            }
        }
        self.order_generation += 1;
    }

    pub(super) fn clear(&mut self, deferred_labels: Option<&mut Vec<LabelSet>>) {
        if let Some(deferred) = deferred_labels {
            deferred.extend(self.sorted.drain(..).map(|e| e.labels));
            deferred.extend(self.unsorted.drain(..).map(|e| e.labels));
        } else {
            self.sorted.clear();
            self.unsorted.clear();
        }
        self.order_generation += 1;
    }

    #[cfg(test)]
    pub(super) fn listed_len(&self) -> usize {
        self.sorted.len() + self.unsorted.len()
    }
}

/// The label order and new series to merge into it, from [`super::LiveHead::label_order`].
pub(crate) struct LabelOrder {
    generation: u64,
    sorted: Vec<OrderEntry>,
    unsorted: Vec<OrderEntry>,
}

impl LabelOrder {
    /// Sort the new series and merge them into the label order outside the lock.
    pub(crate) fn merge(self) -> MergedOrder {
        let unsorted = self.unsorted.len();
        let sorted = merge_order_entries(self.sorted, self.unsorted);
        MergedOrder {
            generation: self.generation,
            sorted,
            unsorted,
        }
    }
}

/// A merged label order for [`super::LiveHead::apply_label_order`].
pub(crate) struct MergedOrder {
    generation: u64,
    sorted: Vec<OrderEntry>,
    unsorted: usize,
}

fn merge_order_entries(old: Vec<OrderEntry>, mut new: Vec<OrderEntry>) -> Vec<OrderEntry> {
    new.sort_unstable_by(|a, b| a.labels.cmp(&b.labels));
    if old.is_empty() {
        return new;
    }
    let mut merged = Vec::with_capacity(old.len() + new.len());
    if !new.is_empty() && new.len().saturating_mul(16) < old.len() {
        let mut old_iter = old.into_iter();
        let mut old_peek = old_iter.next();
        for item in new {
            while let Some(existing) = old_peek.take() {
                if existing.labels <= item.labels {
                    merged.push(existing);
                    old_peek = old_iter.next();
                } else {
                    old_peek = Some(existing);
                    break;
                }
            }
            merged.push(item);
        }
        if let Some(existing) = old_peek {
            merged.push(existing);
        }
        merged.extend(old_iter);
        return merged;
    }
    let mut old_iter = old.into_iter().peekable();
    let mut new_iter = new.into_iter().peekable();
    while let (Some(a), Some(b)) = (old_iter.peek(), new_iter.peek()) {
        if b.labels < a.labels {
            merged.push(new_iter.next().expect("peeked"));
        } else {
            merged.push(old_iter.next().expect("peeked"));
        }
    }
    merged.extend(old_iter);
    merged.extend(new_iter);
    merged
}

/// Allocate a boxed array of [`NUM_STRIPES`] elements directly on the heap
/// without constructing a large array on the stack.
pub(super) fn boxed_stripes<T>(mut init: impl FnMut(usize) -> T) -> Box<[T; NUM_STRIPES]> {
    let vec: Vec<T> = (0..NUM_STRIPES).map(&mut init).collect();
    vec.into_boxed_slice()
        .try_into()
        .ok()
        .expect("NUM_STRIPES elements")
}

/// Helper for checking whether a series's committed or uncommitted exemplar
/// timestamp protects it from GC at `mint`.
pub(super) fn exemplar_keeps(
    appended: &HashMap<u32, i64, RefBuildHasher>,
    local: u32,
    series: &PendingSeries,
    mint: i64,
) -> bool {
    series
        .last_exemplar_timestamp
        .is_some_and(|timestamp| timestamp >= mint)
        || (!appended.is_empty()
            && appended
                .get(&local)
                .is_some_and(|&timestamp| timestamp >= mint))
}

/// Helper to create a `LabelSet` from borrowed label pairs in tests.
#[cfg(test)]
pub(super) fn make_labels(pairs: &[(&str, &str)]) -> LabelSet {
    pairs
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect::<Vec<_>>()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::head::hash_label_pairs;
    use std::hash::RandomState;
    use std::sync::Arc;

    fn dummy_series(reference: u64, hash: u64, labels: LabelSet) -> PendingSeries {
        PendingSeries::new_live(reference, hash, labels, Vec::new(), i64::MIN)
    }

    #[test]
    fn slot_id_packing_round_trip_and_overflow_checks() {
        assert_eq!(NUM_STRIPES, 512);
        assert_eq!(STRIPE_SHIFT, 9);
        assert_eq!(LOCAL_BITS, 23);
        assert_eq!(LOCAL_MASK, (1 << 23) - 1);

        for (stripe, local) in [
            (0usize, 0usize),
            (0, LOCAL_MASK as usize),
            (1, 42),
            (255, 123_456),
            (NUM_STRIPES - 1, 0),
            (NUM_STRIPES - 1, LOCAL_MASK as usize),
        ] {
            let slot = SlotId::new(stripe, local).expect("valid slot");
            assert_eq!(slot.stripe(), stripe);
            assert_eq!(slot.local(), local);
            assert_eq!(slot.local_u32(), local as u32);
            assert_eq!(SlotId::from_raw(slot.to_raw()), slot);
            assert_eq!(SlotId::new_unchecked(stripe, local), slot);
        }

        // Stripe overflow (>= 512)
        assert!(SlotId::new(NUM_STRIPES, 0).is_err());
        assert!(SlotId::new(usize::MAX, 0).is_err());

        // Local index overflow (> LOCAL_MASK = 8_388_607)
        assert!(SlotId::new(0, (LOCAL_MASK as usize) + 1).is_err());
        assert!(SlotId::new(511, 1 << 23).is_err());
        assert!(SlotId::new(0, usize::MAX).is_err());
    }

    #[test]
    fn empty_stripes_have_zero_heap_capacity() {
        let stripes = boxed_stripes(|_| SeriesStripe::new());
        let refs = boxed_stripes(|_| RefStripe::new());
        for s in 0..NUM_STRIPES {
            assert_eq!(stripes[s].series.capacity(), 0);
            assert_eq!(stripes[s].alive.capacity(), 0);
            assert_eq!(stripes[s].free_slots.capacity(), 0);
            assert_eq!(stripes[s].label_hashed.capacity(), 0);
            assert_eq!(stripes[s].label_colliding.capacity(), 0);
            assert_eq!(stripes[s].cache.capacity(), 0);
            assert_eq!(stripes[s].dirty.capacity(), 0);
            assert_eq!(stripes[s].newest.capacity(), 0);
            assert_eq!(stripes[s].used.capacity(), 0);
            assert_eq!(stripes[s].changed.capacity(), 0);
            assert_eq!(stripes[s].kept.capacity(), 0);
            assert_eq!(stripes[s].ooo_series.capacity(), 0);
            assert_eq!(stripes[s].empty_candidates.capacity(), 0);
            assert_eq!(refs[s].capacity(), 0);
        }
    }

    #[test]
    fn ref_stripe_single_probe_remove_and_shrink() {
        let mut stripe = RefStripe::new();
        let slot_a = SlotId::new(3, 1).unwrap();
        let slot_b = SlotId::new(7, 2).unwrap();

        stripe.insert(10, slot_a);
        assert_eq!(stripe.get(10), Some(slot_a));
        // Wrong expected slot must not remove entry.
        assert!(!stripe.remove_for(10, slot_b));
        assert_eq!(stripe.get(10), Some(slot_a));
        // Exact expected slot removes entry.
        assert!(stripe.remove_for(10, slot_a));
        assert_eq!(stripe.get(10), None);
        assert!(!stripe.remove_for(10, slot_a));

        // Populate past shrink threshold, remove most entries, shrink.
        for r in 0..200u64 {
            stripe.insert(r, SlotId::new(0, r as usize).unwrap());
        }
        let peak_cap = stripe.capacity();
        assert!(peak_cap >= 200);
        for r in 10..200u64 {
            assert!(stripe.remove_for(r, SlotId::new(0, r as usize).unwrap()));
        }
        stripe.shrink_if_oversized();
        assert!(stripe.capacity() < peak_cap);
        assert_eq!(stripe.len(), 10);
        for r in 0..10u64 {
            assert_eq!(stripe.get(r), Some(SlotId::new(0, r as usize).unwrap()));
        }

        stripe.clear_and_shrink();
        assert_eq!(stripe.len(), 0);
    }

    #[test]
    fn series_stripe_collisions_promotion_slot_reuse_reclaim_and_clear() {
        let hasher = RandomState::new();
        let mut stripe = SeriesStripe::new();
        let labels_a = make_labels(&[("__name__", "a")]);
        let labels_b = make_labels(&[("__name__", "b")]);
        let labels_c = make_labels(&[("__name__", "c")]);

        // Force all three to share the exact same label_hash in one stripe.
        let forced_hash = hash_label_pairs(&hasher, 1, [("__name__", "a")].into_iter());

        for (local, (reference, labels)) in [
            (1u64, labels_a.clone()),
            (2u64, labels_b.clone()),
            (3u64, labels_c.clone()),
        ]
        .into_iter()
        .enumerate()
        {
            stripe
                .series
                .push(dummy_series(reference, forced_hash, labels));
            stripe.alive.push(true);
            stripe.cache.push(None);
            stripe.is_dirty.push(false);
            stripe.in_dirty.push(false);
            stripe.newest.push(Some(100 + local as i64));
            stripe.used.push(AtomicU64::new(0));
            stripe.changed.push(1);
            stripe.visible.push(AtomicBool::new(false));
            stripe.in_ooo.push(false);
            stripe.live_count += 1;
            stripe.insert_label(forced_hash, local as u32);
        }

        assert_eq!(stripe.label_hashed.len(), 1);
        assert_eq!(stripe.label_colliding.len(), 2);
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "a")].into_iter()),
            Some(0)
        );
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "b")].into_iter()),
            Some(1)
        );
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "c")].into_iter()),
            Some(2)
        );

        // Removing primary bucket occupant (0) promotes one same-hash survivor from `colliding`.
        stripe.remove_label(forced_hash, 0);
        stripe.alive[0] = false;
        stripe.series[0].deleted = true;
        stripe.free_slots.push(0);
        stripe.live_count -= 1;

        assert_eq!(stripe.label_hashed.len(), 1);
        assert_eq!(stripe.label_colliding.len(), 1);
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "a")].into_iter()),
            None
        );
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "b")].into_iter()),
            Some(1)
        );
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "c")].into_iter()),
            Some(2)
        );

        // Compact slots: removes slot 0, renumbers 1 -> 0 and 2 -> 1.
        let options = crate::ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: stripe.series.capacity() * size_of::<PendingSeries>(),
        };
        let mut garbage = Truncated::default();
        let map = stripe
            .compact_slots(2, &mut workspace, &mut garbage)
            .expect("compacted");
        assert_eq!(map, vec![DEAD_LOCAL, 0, 1]);
        assert_eq!(stripe.series.len(), 2);
        assert_eq!(stripe.live_count, 2);
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "b")].into_iter()),
            Some(0)
        );
        assert_eq!(
            stripe.lookup_borrowed(forced_hash, 1, [("__name__", "c")].into_iter()),
            Some(1)
        );

        // Mark all dead and compact -> clears stripe completely.
        stripe.remove_label(forced_hash, 0);
        stripe.remove_label(forced_hash, 1);
        stripe.series[0].deleted = true;
        stripe.series[1].deleted = true;
        stripe.alive[0] = false;
        stripe.alive[1] = false;
        stripe.live_count = 0;
        let map = stripe
            .compact_slots(3, &mut workspace, &mut garbage)
            .expect("cleared");
        assert_eq!(map, vec![DEAD_LOCAL, DEAD_LOCAL]);
        assert_eq!(stripe.series.len(), 0);
        assert_eq!(stripe.series.capacity(), 0);
        assert_eq!(stripe.label_len(), 0);
        drop(garbage);
    }

    #[test]
    fn order_state_merge_prune_and_renumber() {
        let mut order = OrderState::default();
        let mk = |stripe, local, reference, name| OrderEntry {
            slot: SlotId::new(stripe, local).unwrap(),
            reference,
            labels: make_labels(&[("__name__", name)]),
        };
        order.push_unsorted(mk(1, 0, 1, "zebra"));
        order.push_unsorted(mk(2, 0, 2, "alpha"));
        order.push_unsorted(mk(1, 1, 3, "middle"));
        order.merge_unsorted();
        let names: Vec<&str> = order
            .sorted
            .iter()
            .map(|e| e.labels[0].1.as_str())
            .collect();
        assert_eq!(names, vec!["alpha", "middle", "zebra"]);

        // Out-of-lock merge path via LabelOrder / MergedOrder.
        order.push_unsorted(mk(3, 0, 4, "beta"));
        let merged = order.label_order().expect("unsorted present").merge();
        order.apply_label_order(merged);
        let names: Vec<&str> = order
            .sorted
            .iter()
            .map(|e| e.labels[0].1.as_str())
            .collect();
        assert_eq!(names, vec!["alpha", "beta", "middle", "zebra"]);

        // Prune dead slot (1, 0) ("zebra") with deferred label drops.
        let dead = SlotId::new(1, 0).unwrap();
        let weak_dead = Arc::downgrade(&order.sorted[3].labels);
        let mut deferred = Vec::new();
        order.prune_dead(|slot| slot != dead, &mut deferred);
        assert_eq!(order.sorted.len(), 3);
        assert_eq!(weak_dead.strong_count(), 1);
        drop(deferred);
        assert_eq!(weak_dead.strong_count(), 0);

        // Renumber stripe 1: local 1 -> local 0.
        let mut maps: Box<[Option<Vec<u32>>; NUM_STRIPES]> = boxed_stripes(|_| None);
        maps[1] = Some(vec![DEAD_LOCAL, 0]);
        let mut deferred = Vec::new();
        order.renumber_stripes(&maps, &mut deferred);
        assert_eq!(order.sorted[2].slot, SlotId::new(1, 0).unwrap());
        assert_eq!(order.sorted[2].labels[0].1, "middle");
    }

    #[test]
    fn ref_hasher_avoids_bucket_clustering_within_a_stripe() {
        use std::collections::HashSet;
        let hasher = RefBuildHasher;
        let mut ref_buckets = HashSet::new();
        let mut ref_h2 = HashSet::new();
        for block in 0u64..64 {
            for off in 0u64..64 {
                let reference = (block << 15) | off;
                assert_eq!(ref_stripe_idx(reference), 0);
                let h = hasher.hash_one(reference);
                ref_buckets.insert(h & 4095);
                ref_h2.insert(h >> 57);
            }
        }
        // Without rotating high product bits into the low bucket bits, all
        // 4096 references in a single stripe collapse onto just 64 home buckets.
        assert!(
            ref_buckets.len() > 2000,
            "expected well-distributed buckets, got {}",
            ref_buckets.len()
        );
        assert_eq!(ref_h2.len(), 128);

        let mut local_buckets = HashSet::new();
        let mut local_h2 = HashSet::new();
        for local in 0u32..4096 {
            let h = hasher.hash_one(local);
            local_buckets.insert(h & 4095);
            local_h2.insert(h >> 57);
        }
        assert!(
            local_buckets.len() > 2000,
            "expected well-distributed local buckets, got {}",
            local_buckets.len()
        );
        assert_eq!(local_h2.len(), 128);
    }
}
