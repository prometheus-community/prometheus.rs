//! The writable head: the replay state kept after opening, fed by commits.
//!
//! Commits apply the same WAL/WBL sample rules that replay uses, so a published
//! version equals what reopening the directory reconstructs from those files.
//! Publication builds an immutable [`HeadSnapshot`] that shares unchanged series,
//! their sealed chunk payloads and, while the visible series stay the same, the
//! postings index with the previous version.

mod memory;
mod stripe;

pub use memory::MemoryStats;
use stripe::{CachePadded, DEAD_LOCAL, SeriesStripeHandle, boxed_stripes, exemplar_keeps};
pub(crate) use stripe::{
    LabelOrder, MergedOrder, NUM_STRIPES, OrderEntry, OrderState, RefBuildHasher, RefStripe,
    SeriesStripe, SlotId, ref_stripe_idx, series_stripe_idx,
};

use super::*;
use crate::exemplar::ExemplarSeries;
use crate::head_index::HeadIndex;
use crate::{WalExemplar, WalTombstone};
use std::{
    borrow::Cow,
    collections::HashSet,
    hash::RandomState,
    sync::{
        Arc, Condvar, Mutex, PoisonError, RwLock,
        atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
};

#[derive(Default)]
struct AppenderSet {
    // Ids of open appenders that have touched at least one series, not yet
    // committed or rolled back. Idle appenders stay out so they do not block
    // unrelated GC or stale-series eviction.
    open_appenders: std::collections::BTreeSet<u64>,
    // Go isolation's open appenders with their minimum valid time, set once
    // the appender has bounds (an empty head's appender has none yet).
    append_min_times: HashMap<u64, i64>,
    // Threads waiting in `wait_if_overlapping`.
    waiters: usize,
}

/// Outcome of [`AppenderTracker::wait_if_overlapping`].
pub(crate) enum AppenderWaitOutcome {
    /// No open appender overlaps `maxt`; caller still holds the state lock.
    Clear,
    /// Shutdown/stop was requested while checking overlapping appenders.
    Stopping,
    /// Released the state lock and waited for an appender notification; caller
    /// must re-acquire the state lock and re-check.
    Waited,
}

/// Shared registry of open appenders, decoupled from [`LiveHead`]'s main lock
/// so concurrent appenders can track liveness under a shared state read lock
/// and close without reacquiring the state write lock.
pub(crate) struct AppenderTracker {
    inner: Mutex<AppenderSet>,
    closed: Condvar,
    // Smallest id in `open_appenders`, or `u64::MAX` when empty.
    oldest_open: AtomicU64,
}

impl Default for AppenderTracker {
    fn default() -> Self {
        Self {
            inner: Mutex::default(),
            closed: Condvar::new(),
            oldest_open: AtomicU64::new(u64::MAX),
        }
    }
}

impl AppenderTracker {
    pub(crate) fn mark_open(&self, id: u64) {
        let mut set = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        set.open_appenders.insert(id);
        self.oldest_open.store(
            set.open_appenders.first().copied().unwrap_or(u64::MAX),
            Ordering::Release,
        );
    }

    pub(crate) fn register_append_time(&self, id: u64, min_valid: i64) {
        let mut set = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        set.append_min_times.insert(id, min_valid);
    }

    /// Remove `id` and return whether a waiter needs notification.
    pub(crate) fn close_deferred(&self, id: u64) -> bool {
        let mut set = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        set.open_appenders.remove(&id);
        set.append_min_times.remove(&id);
        self.oldest_open.store(
            set.open_appenders.first().copied().unwrap_or(u64::MAX),
            Ordering::Release,
        );
        set.waiters > 0
    }

    pub(crate) fn notify_all(&self) {
        self.closed.notify_all();
    }

    pub(crate) fn close(&self, id: u64) {
        if self.close_deferred(id) {
            self.closed.notify_all();
        }
    }

    /// Order a preceding `stop.store(true, Release)` before any overlapping
    /// compaction wait and wake any waiting compactor.
    pub(crate) fn notify_stop(&self) {
        let should_notify = {
            let set = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            set.waiters > 0
        };
        if should_notify {
            self.closed.notify_all();
        }
    }

    pub(crate) fn oldest_open(&self) -> Option<u64> {
        let set = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        set.open_appenders.first().copied()
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn oldest_open_atomic(&self) -> Option<u64> {
        let oldest = self.oldest_open.load(Ordering::Acquire);
        (oldest != u64::MAX).then_some(oldest)
    }

    pub(crate) fn snapshot_bounds(&self) -> (Option<u64>, Option<i64>) {
        let set = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        (
            set.open_appenders.first().copied(),
            set.append_min_times.values().copied().min(),
        )
    }

    /// Check whether any open appender has `min_valid < maxt`. When one does
    /// and `stop` is not set, invokes `on_wait`, calls `release_state` while
    /// holding the tracker mutex (preventing lost wakeups), and waits on the
    /// condvar before returning [`AppenderWaitOutcome::Waited`].
    pub(crate) fn wait_if_overlapping(
        &self,
        maxt: i64,
        stop: &AtomicBool,
        on_wait: impl FnOnce(),
        release_state: impl FnOnce(),
    ) -> Result<AppenderWaitOutcome> {
        let mut set = self
            .inner
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        if !set
            .append_min_times
            .values()
            .copied()
            .min()
            .is_some_and(|lowest| maxt > lowest)
        {
            return Ok(AppenderWaitOutcome::Clear);
        }
        if stop.load(Ordering::Acquire) {
            return Ok(AppenderWaitOutcome::Stopping);
        }
        on_wait();
        release_state();
        set.waiters += 1;
        let waited = self.closed.wait(set);
        match waited {
            Ok(mut set) => {
                set.waiters -= 1;
                Ok(AppenderWaitOutcome::Waited)
            }
            Err(poisoned) => {
                let mut set = poisoned.into_inner();
                set.waiters -= 1;
                Err(ErrorKind::WritesDisabled.into())
            }
        }
    }
}

/// Shared sorted `(name, value)` label set of a head series.
pub(crate) type LabelSet = Arc<[(String, String)]>;

/// Where an accepted sample goes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Placement {
    /// After the newest in-order sample of its series.
    InOrder,
    /// Into the out-of-order head and the WBL.
    OutOfOrder,
    /// Repeats the newest in-order sample exactly; committing drops it.
    Duplicate,
}

/// One committed sample or metadata entry grouped into its owning stripe for
/// ticket-ordered per-stripe commit application.
pub(crate) enum StripeCommitItem {
    Metadata {
        slot: SlotId,
        entry: Option<crate::WalMetadata>,
    },
    Sample {
        slot: SlotId,
        entry: Option<crate::WalSample>,
        synthetic_st_zero: bool,
        seq: u32,
    },
}

/// Classification of a sample dropped at commit time for [`crate::CommitStats`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommitDropKind {
    SameValue,
    DifferentValue,
    OutOfOrder,
    OutOfBounds,
    TooOld,
}

/// Callback invoked for samples dropped at commit time.
pub(crate) type CommitDropFn<'a> = &'a mut dyn FnMut(u64, &LabelSet, CommitDropKind);

/// Snapshot of generation/cutoff counters used by Hazard-8 off-lock deletion matching.
pub(crate) type DeletionGenerations = (u64, u64, u64, i64, Option<i64>);

/// Head bounds captured when an appender starts, like Go's `headAppender`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Bounds {
    pub head_max: i64,
    pub min_valid: i64,
    pub window: i64,
}

/// Metadata for one chunk appended to `chunks_head` via [`HeadChunkWriter`].
pub(crate) struct WrittenHeadChunk {
    pub reference: u64,
    pub file: Arc<HeadChunkFile>,
    pub payload_offset: u64,
    pub payload_len: u32,
}

impl WrittenHeadChunk {
    fn into_disk_chunk(
        self,
        min_time: i64,
        max_time: i64,
        encoding: u8,
        out_of_order: bool,
    ) -> DiskChunk {
        DiskChunk {
            reference: self.reference,
            out_of_order,
            order_rank: 2,
            chunk: HeadChunk {
                out_of_order,
                encoding,
                data: HeadChunkData::Disk {
                    file: self.file,
                    offset: self.payload_offset,
                    len: self.payload_len,
                },
                min_time,
                max_time,
                min_valid_time: i64::MIN,
            },
        }
    }
}

// Baseline used for stack-local `Workspace` deltas so subtractions never
// underflow and additions never hit the unlimited `usize::MAX` cap.
const WORKSPACE_BASELINE: usize = 1usize << (usize::BITS - 2);

struct WorkspaceScope<'a> {
    target: &'a AtomicUsize,
    ws: Workspace<'a>,
}

/// Stack-allocated per-commit aggregate across all touched stripes so global
/// `workspace_used`, `ReplayStats`, and `head_min`/`head_max`/`gc_cutoff`
/// atomics are updated ONCE per commit instead of once per stripe.
pub(crate) struct CommitBatchState<'a> {
    ws: WorkspaceScope<'a>,
    options: &'a ReplayOptions,
    stats: ReplayStats,
    time_range: Option<RangeInclusive<i64>>,
    ooo_range: Option<RangeInclusive<i64>>,
}

impl<'a> WorkspaceScope<'a> {
    #[inline]
    fn new(target: &'a AtomicUsize, options: &'a ReplayOptions) -> Self {
        Self {
            target,
            ws: Workspace {
                options: Cow::Borrowed(options),
                used: WORKSPACE_BASELINE,
            },
        }
    }
}

impl Drop for WorkspaceScope<'_> {
    #[inline]
    fn drop(&mut self) {
        let used = self.ws.used;
        if used > WORKSPACE_BASELINE {
            self.target
                .fetch_add(used - WORKSPACE_BASELINE, Ordering::Relaxed);
        } else if used < WORKSPACE_BASELINE {
            let sub = WORKSPACE_BASELINE - used;
            let _ = self
                .target
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(sub))
                });
        }
    }
}

// Rank 10: Head exemplar ring buffer and cached published snapshot.
struct ExemplarState {
    store: crate::exemplar::ExemplarReplay,
    cached: Option<Arc<Vec<ExemplarSeries>>>,
    generation: u64,
}

// Rank 11: Live view epochs, weak caches, visibility index, and in-flight
// off-lock view scan tracking.
struct ViewState {
    epoch: u64,
    bump: bool,
    views: std::collections::BTreeMap<u64, usize>,
    view_cells: Vec<std::sync::Weak<crate::head::LazyCells>>,
    visible_positions: Option<(Arc<Vec<SlotId>>, Arc<HeadIndex>)>,
    index: Option<(Vec<SlotId>, Arc<HeadIndex>)>,
    published: Option<Arc<HeadSnapshot>>,
    last_view: std::sync::Weak<HeadSnapshot>,
    visible_generation: u64,
    view_generation: u64,
    minimum_preserved_epoch: u64,
    pending_scan_epochs: Vec<u64>,
    closed: bool,
}

// Rank 12: Head statistics, runtime options, orphan tombstones, and synced
// minimum cutoffs.
struct HeadBounds {
    options: ReplayOptions,
    stats: ReplayStats,
    orphan_tombstones: Vec<(u64, crate::tombstones::IntervalSet)>,
    built_min: Option<i64>,
    built_gc_cutoff: Option<i64>,
}

// Rank 13: Deleted series WAL checkpoint expiries (Go's `walExpiries`).
struct WalExpiriesState {
    expiries: HashMap<u64, i64, U64BuildHasher>,
    stale_wal_expiry: Option<i64>,
}

#[inline]
fn encode_float_encoding(encoding: FloatChunkEncoding) -> u8 {
    match encoding {
        FloatChunkEncoding::Xor => 0,
        FloatChunkEncoding::Xor2 => 1,
    }
}

#[inline]
fn decode_float_encoding(raw: u8) -> FloatChunkEncoding {
    match raw {
        1 => FloatChunkEncoding::Xor2,
        _ => FloatChunkEncoding::Xor,
    }
}

pub(crate) struct LiveHead {
    // Rank 6: 512 hash-partitioned series stripes — the sole authoritative live
    // storage and label index (each with leaf Rank 16 `ticket_mtx`/`ticket_cv`).
    stripes: Box<[CachePadded<SeriesStripeHandle>; NUM_STRIPES]>,
    // Rank 7: 512 reference-partitioned maps (`ref -> SlotId`).
    ref_stripes: Box<[CachePadded<RwLock<RefStripe>>; NUM_STRIPES]>,
    // Shared SipHash seed used to hash label sets into `SeriesStripe`s.
    label_hasher: RandomState,
    // Immutable pre-built live options sharing the live `CancellationToken`
    // for zero-lock, zero-clone `Workspace` creation on hot paths.
    options_xor: ReplayOptions,
    options_xor2: ReplayOptions,
    chunk_range_ms: i64,
    out_of_order_cap_max: u8,
    sharding: bool,
    stale_series_drift: u64,
    // Startup `ReplayOptions` (with cancellation and deadline cleared) used by
    // `write_chunk_snapshot` verification.
    startup_options: ReplayOptions,
    // Rank 10: Head exemplar ring buffer and snapshot cache.
    exemplar: Mutex<ExemplarState>,
    // Rank 11: Lazy view epochs, caches, and off-lock scan coordination.
    view: Mutex<ViewState>,
    view_scan_cv: Condvar,
    // Lock-free mirrors of hot `ViewState` fields.
    newest_view_epoch: AtomicU64,
    current_epoch: AtomicU64,
    bump_needed: AtomicBool,
    has_last_view: AtomicBool,
    slot_epoch: AtomicU64,
    cache_generation: AtomicU64,
    closed: AtomicBool,
    // Rank 12: Head statistics, runtime options, orphan tombstones, cutoffs.
    bounds: RwLock<HeadBounds>,
    // Lock-free mirrors of hot `HeadBounds` / range / counter fields.
    has_time_range: AtomicBool,
    head_min: AtomicI64,
    head_max: AtomicI64,
    has_ooo_time_range: AtomicBool,
    ooo_min: AtomicI64,
    ooo_max: AtomicI64,
    min_valid_time: AtomicI64,
    has_gc_cutoff: AtomicBool,
    gc_cutoff: AtomicI64,
    has_built_min: AtomicBool,
    built_min: AtomicI64,
    has_built_gc_cutoff: AtomicBool,
    built_gc_cutoff: AtomicI64,
    float_encoding: AtomicU8,
    max_exemplars: AtomicUsize,
    max_record_bytes: AtomicUsize,
    next_series_id: AtomicU64,
    total_live: AtomicUsize,
    workspace_used: AtomicUsize,
    // Lock-free commit-path counters folded into `ReplayStats` on view/snapshot.
    stat_samples_before_cutoff: AtomicU64,
    stat_unknown_schema_samples: AtomicU64,
    stat_samples_in_chunks: AtomicU64,
    stat_non_increasing_wal_samples: AtomicU64,
    stat_exemplars: AtomicU64,
    stat_metadata: AtomicU64,
    // Rank 13: WAL checkpoint expiries for deleted series.
    wal_expiries: Mutex<WalExpiriesState>,
    // Rank 14: Global label-sorted order across all 512 stripes.
    order: Mutex<OrderState>,
    // Rank 15: Open appenders and their captured `min_valid` times.
    appenders: Arc<AppenderTracker>,
    // Unlocked 3-phase `truncate_memory` / `truncate_out_of_order` coordination
    // (published under `gc_mtx` + `epoch_gate.write()` in Phase 1, cleared in Phase 3).
    gc_in_progress: AtomicBool,
    gc_truncation_mint: AtomicI64,
    gc_epoch: AtomicU64,
    gc_pre_min_valid: AtomicI64,
    gc_pre_has_gc_cutoff: AtomicBool,
    gc_pre_gc_cutoff: AtomicI64,
    gc_pre_newest_view_epoch: AtomicU64,
    gc_new_has_gc_cutoff: AtomicBool,
    gc_new_gc_cutoff: AtomicI64,
    gc_cutoff_raised: AtomicBool,
    // Concurrent GC accumulators (Hazards 5 & 6): reset in Phase 1, updated by
    // concurrent commits/creates/OOO writes during Phase 2, folded in Phase 3.
    gc_concurrent_min: AtomicI64,
    gc_concurrent_without_in_order: AtomicBool,
    gc_min_new_chunk_file: AtomicU64,
    ooo_concurrent_min: AtomicI64,
    ooo_concurrent_max: AtomicI64,
    // Rank 16 leaf mutex: references eagerly evicted by Hazard 4 (doomed-slot
    // append during Phase 2), drained into `wal_expiries` and `OrderState` in Phase 3.
    gc_eager_deleted: Mutex<Vec<u64>>,
}

impl Replay<'_> {
    fn into_owned(self, options: ReplayOptions) -> Replay<'static> {
        Replay {
            workspace: Workspace {
                options: Cow::Owned(options),
                used: self.workspace.used,
            },
            exemplars: self.exemplars,
            stats: self.stats,
            references: self.references,
            last_series_id: self.last_series_id,
            labels: self.labels,
            series: self.series,
            unattached_chunks: self.unattached_chunks,
            last_chunk_reference: self.last_chunk_reference,
            time_range: self.time_range,
            out_of_order_time_range: self.out_of_order_time_range,
            orphan_tombstones: self.orphan_tombstones,
            wal_expiries: self.wal_expiries,
            wbl_unknown_reference: self.wbl_unknown_reference,
        }
    }
}

/// The opened writable head and the segments its WAL and WBL writers create.
pub(crate) struct OpenedLive {
    pub head: LiveHead,
    pub wal_segment: i64,
    pub wbl_segment: Option<i64>,
    /// Corruption the caller repairs before writing, like Go `DB.Open`.
    pub repair: Option<WalRepair>,
    /// Where replay started reading the repaired segment (the chunk snapshot
    /// position, or 0); repair preserves bytes before it unchanged.
    pub repair_start: u64,
    /// The sequence of the first head chunk file replay discarded, with
    /// every later one; they are still on disk.
    pub discarded_head_from: Option<u64>,
    /// Whether a chunk-order error discarded every file, rather than damage.
    pub head_files_unordered: bool,
    /// A WAL segment with legacy snapshot-relative framing after an unaligned
    /// chunk snapshot offset, to migrate in place without deleting later segments.
    pub legacy_snapshot_segment: Option<(i64, u64)>,
}

impl LiveHead {
    /// Replay the head like Go `DB.Open`, up to any corruption it repairs.
    ///
    /// Nothing is written: the caller performs the returned repair.
    pub(crate) fn open(
        root: &Path,
        store: &Store,
        options: &ReplayOptions,
        min_out_of_order_reference: u64,
    ) -> Result<OpenedLive> {
        let opened = replay_files(
            root,
            block_cutoff(store),
            options,
            None,
            min_out_of_order_reference,
            #[cfg(feature = "mmap")]
            false,
        )?;
        // Go repairs a corrupt checkpoint in the WAL directory, leaving the
        // checkpoint corrupt: every later opening repairs again and deletes the
        // segments written since, losing committed writes. Refuse instead.
        if opened.checkpoint_repair {
            return Err(ErrorKind::UnsupportedFeature(
                "writing after WAL checkpoint corruption requires manual repair",
            )
            .into());
        }
        let repair = opened.replay.stats.wal_repair;
        // Replay limits and deadlines bound opening only; commits must not fail
        // halfway because of them after their records reached the WAL.
        let live_options = ReplayOptions {
            max_head_bytes: None,
            cancellation: crate::CancellationToken::new(),
            deadline: None,
            ..options.clone()
        };
        let mut replay = opened.replay.into_owned(live_options);
        // Go's mmappedChunks maps are local to Head.Init: chunks of series the
        // replay never defined are dropped, so a series created later with
        // the same reference does not inherit them.
        replay.stats.unknown_series_chunks = replay.unattached_chunks.values().map(Vec::len).sum();
        // Their frames stay in chunks_head until truncation, so a later open
        // would attach them to a new series that reused the reference. Like
        // Go does for tombstone references, treat them as allocated.
        if let Some(&reference) = replay.unattached_chunks.keys().next_back() {
            replay.last_series_id = replay.last_series_id.max(reference);
        }
        // Likewise for WBL samples without a series, for example after a WAL
        // repair lost its definition: the next open would replay them into a
        // new series that reused the reference. Go reuses it.
        replay.last_series_id = replay.last_series_id.max(replay.wbl_unknown_reference);
        // Snapshot tombstones without a series stay for head stats, like Go's
        // Head.tombstones: treat their references as allocated so a series
        // created later cannot inherit them here or on a later open, and apply
        // Go's startup TruncateBefore so expired intervals do not revive later.
        if let Some(&reference) = replay.orphan_tombstones.keys().next_back() {
            replay.last_series_id = replay.last_series_id.max(reference);
        }
        let gc_cutoff = replay
            .time_range
            .as_ref()
            .map(|range| (*range.start()).max(replay.stats.min_valid_time));
        let startup_min = gc_cutoff.unwrap_or(i64::MAX);
        let orphan_tombstones = std::mem::take(&mut replay.orphan_tombstones)
            .into_iter()
            .filter_map(|(reference, intervals)| {
                let mut set = crate::tombstones::IntervalSet::from_encoded(intervals);
                set.truncate_before(startup_min);
                (!set.as_slice().is_empty()).then_some((reference, set))
            })
            .collect();
        replay.unattached_chunks = BTreeMap::new();

        // Convert monolithic `Replay` into 512-stripe live storage, releasing
        // `replay.series`, `replay.labels`, and `replay.references` so zero
        // duplicate live indices remain.
        let label_hasher = replay.labels.hasher().clone();
        let wal_expiries = std::mem::take(&mut replay.wal_expiries);
        let stale_wal_expiry = wal_expiries.values().copied().max();
        let initial_truncated_to = replay.stats.min_valid_time;

        let mut stripes = boxed_stripes(|_| {
            let mut stripe = SeriesStripe::new();
            stripe.truncated_to = initial_truncated_to;
            stripe
        });
        let mut ref_stripes = boxed_stripes(|_| RefStripe::new());

        let old_series_cap = replay.series.capacity();
        let old_ref_charged = replay.references.charged_bytes();
        let mut stripe_counts = [0usize; NUM_STRIPES];
        let mut total_live = 0usize;
        for series in &replay.series {
            if !series.deleted {
                stripe_counts[series_stripe_idx(series.label_hash)] += 1;
                total_live += 1;
            }
        }
        for (s, &cnt) in stripe_counts.iter().enumerate() {
            if cnt > 0 {
                let stripe = &mut stripes[s];
                stripe.series.reserve_exact(cnt);
                stripe.alive.reserve_exact(cnt);
                stripe.in_ooo.reserve_exact(cnt);
                stripe.changed.reserve_exact(cnt);
                stripe.visible.reserve_exact(cnt);
                stripe.cache.reserve_exact(cnt);
                stripe.is_dirty.reserve_exact(cnt);
                stripe.in_dirty.reserve_exact(cnt);
                stripe.newest.reserve_exact(cnt);
                stripe.used.reserve_exact(cnt);
                stripe.label_hashed.reserve(cnt);
            }
        }

        let mut old_to_slot: Vec<Option<SlotId>> = if replay.series.is_empty() {
            Vec::new()
        } else {
            vec![None; replay.series.len()]
        };
        let mut sorted = Vec::with_capacity(total_live);
        for (old_idx, mut series) in replay.series.drain(..).enumerate() {
            if series.deleted {
                if let Some(metadata) = series.metadata.take() {
                    let bytes = size_of::<(u8, String, String)>()
                        .saturating_add(metadata.1.capacity())
                        .saturating_add(metadata.2.capacity());
                    replay.workspace.used = replay.workspace.used.saturating_sub(bytes);
                }
                if let Some(aliases) = series.aliases.take() {
                    let bytes = size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
                    replay.workspace.used = replay.workspace.used.saturating_sub(bytes);
                }
                continue;
            }
            series.truncated_to = initial_truncated_to;
            let s = series_stripe_idx(series.label_hash);
            let stripe = &mut stripes[s];
            let local = stripe.series.len();
            let slot = SlotId::new(s, local)?;
            old_to_slot[old_idx] = Some(slot);

            let local_u32 = local as u32;
            let newest = Self::in_order_max(&series);
            if let Some(series_min) = Self::in_order_min(&series) {
                stripe.actual_in_order_min = Some(match stripe.actual_in_order_min.flatten() {
                    Some(min) => Some(min.min(series_min)),
                    None => Some(series_min),
                });
            } else {
                stripe.empty_candidates.insert(local_u32);
            }
            let is_ooo = series.has_out_of_order() || series.ooo_compacted > 0;
            if is_ooo {
                stripe.ooo_series.push(local_u32);
            }
            if Self::affected_by_minimum(&series) {
                stripe.any_minimum_sensitive = true;
            }
            if !series.chunks.is_empty() {
                stripe.any_disk_chunks = true;
                for chunk in &series.chunks {
                    if !chunk.out_of_order {
                        stripe.in_order_disk_chunk_count += 1;
                        let sequence = chunk.reference >> 32;
                        if sequence > 0 && sequence < u64::from(u32::MAX) {
                            let next = match stripe.oldest_in_order_chunk_file.flatten() {
                                Some(old) => old.min(sequence),
                                None => sequence,
                            };
                            stripe.oldest_in_order_chunk_file = Some(Some(next));
                        }
                    }
                }
            }
            if series.is_mmap_ready() {
                stripe.mmap_ready += 1;
            }
            let reference = series.reference;
            let label_hash = series.label_hash;
            let labels = Arc::clone(&series.labels);
            stripe.series.push(series);
            stripe.alive.push(true);
            stripe.in_ooo.push(is_ooo);
            stripe.changed.push(1);
            stripe.visible.push(AtomicBool::new(false));
            stripe.cache.push(None);
            stripe.is_dirty.push(false);
            stripe.in_dirty.push(false);
            stripe.newest.push(newest);
            stripe.used.push(AtomicU64::new(0));
            stripe.live_count += 1;
            stripe.insert_label(label_hash, local_u32);
            sorted.push(OrderEntry {
                slot,
                reference,
                labels,
            });
        }
        sorted.sort_by(|a, b| a.labels.cmp(&b.labels));

        // Transfer every live primary and alias reference (including active ref 0).
        replay.references.for_each(|reference, old_idx| {
            if let Some(slot) = old_to_slot[old_idx] {
                ref_stripes[ref_stripe_idx(reference)].insert(reference, slot);
            }
        });

        let mut workspace = replay.workspace;
        workspace.used = workspace
            .used
            .saturating_sub(old_series_cap.saturating_mul(size_of::<PendingSeries>()))
            .saturating_sub(old_ref_charged);
        let new_series_cap: usize = stripes.iter().map(|s| s.series.capacity()).sum();
        workspace.used = workspace
            .used
            .saturating_add(new_series_cap.saturating_mul(size_of::<PendingSeries>()));

        let live_options = workspace.options.into_owned();
        let workspace_used = workspace.used;
        let mut options_xor = live_options.clone();
        options_xor.float_chunk_encoding = FloatChunkEncoding::Xor;
        let mut options_xor2 = live_options.clone();
        options_xor2.float_chunk_encoding = FloatChunkEncoding::Xor2;
        let chunk_range_ms = live_options.chunk_range_ms;
        let out_of_order_cap_max = live_options.out_of_order_cap_max;
        let float_encoding_raw = encode_float_encoding(live_options.float_chunk_encoding);
        let max_exemplars = live_options.max_exemplars;
        let max_record_bytes = live_options.max_record_bytes;

        let exemplars_store = replay.exemplars;
        let mut stats = replay.stats;
        let min_valid_time = stats.min_valid_time;
        let stat_samples_before_cutoff = std::mem::take(&mut stats.samples_before_cutoff);
        let stat_unknown_schema_samples = std::mem::take(&mut stats.unknown_schema_samples);
        let stat_samples_in_chunks = std::mem::take(&mut stats.samples_in_chunks);
        let stat_non_increasing_wal_samples = std::mem::take(&mut stats.non_increasing_wal_samples);
        let stat_exemplars = std::mem::take(&mut stats.exemplars);
        let stat_metadata = std::mem::take(&mut stats.metadata);
        let last_series_id = replay.last_series_id;
        let (has_time_range, head_min, head_max) = match &replay.time_range {
            Some(range) => (true, *range.start(), *range.end()),
            None => (false, i64::MAX, i64::MIN),
        };
        let (has_ooo_time_range, ooo_min, ooo_max) = match &replay.out_of_order_time_range {
            Some(range) => (true, *range.start(), *range.end()),
            None => (false, i64::MAX, i64::MIN),
        };
        let (has_gc_cutoff, gc_cutoff_val) = match gc_cutoff {
            Some(v) => (true, v),
            None => (false, i64::MAX),
        };
        let stripes_slice: Box<[SeriesStripe]> = stripes;
        let mut stripes_iter = stripes_slice.into_vec().into_iter();
        let stripe_handles = boxed_stripes(|_| {
            CachePadded::new(SeriesStripeHandle::new(
                stripes_iter.next().expect("NUM_STRIPES"),
            ))
        });
        let ref_stripes_slice: Box<[RefStripe]> = ref_stripes;
        let mut ref_stripes_iter = ref_stripes_slice.into_vec().into_iter();
        let ref_stripe_locks = boxed_stripes(|_| {
            CachePadded::new(RwLock::new(ref_stripes_iter.next().expect("NUM_STRIPES")))
        });
        // `replay.series`, `replay.labels`, `replay.references`, and
        // `replay.unattached_chunks` drop here.

        let head = LiveHead {
            stripes: stripe_handles,
            ref_stripes: ref_stripe_locks,
            label_hasher,
            options_xor,
            options_xor2,
            chunk_range_ms,
            out_of_order_cap_max,
            sharding: options.enable_head_sharding,
            stale_series_drift: opened.stale_series_drift,
            startup_options: ReplayOptions {
                cancellation: crate::CancellationToken::new(),
                deadline: None,
                ..options.clone()
            },
            exemplar: Mutex::new(ExemplarState {
                store: exemplars_store,
                cached: None,
                generation: 0,
            }),
            view: Mutex::new(ViewState {
                epoch: 1,
                bump: false,
                views: std::collections::BTreeMap::new(),
                view_cells: Vec::new(),
                visible_positions: None,
                index: None,
                published: None,
                last_view: std::sync::Weak::new(),
                visible_generation: 0,
                view_generation: 0,
                minimum_preserved_epoch: 0,
                pending_scan_epochs: Vec::new(),
                closed: false,
            }),
            view_scan_cv: Condvar::new(),
            newest_view_epoch: AtomicU64::new(0),
            current_epoch: AtomicU64::new(1),
            bump_needed: AtomicBool::new(false),
            has_last_view: AtomicBool::new(false),
            slot_epoch: AtomicU64::new(0),
            cache_generation: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            bounds: RwLock::new(HeadBounds {
                options: live_options,
                stats,
                orphan_tombstones,
                built_min: None,
                built_gc_cutoff: None,
            }),
            has_time_range: AtomicBool::new(has_time_range),
            head_min: AtomicI64::new(head_min),
            head_max: AtomicI64::new(head_max),
            has_ooo_time_range: AtomicBool::new(has_ooo_time_range),
            ooo_min: AtomicI64::new(ooo_min),
            ooo_max: AtomicI64::new(ooo_max),
            min_valid_time: AtomicI64::new(min_valid_time),
            has_gc_cutoff: AtomicBool::new(has_gc_cutoff),
            gc_cutoff: AtomicI64::new(gc_cutoff_val),
            has_built_min: AtomicBool::new(false),
            built_min: AtomicI64::new(0),
            has_built_gc_cutoff: AtomicBool::new(false),
            built_gc_cutoff: AtomicI64::new(0),
            float_encoding: AtomicU8::new(float_encoding_raw),
            max_exemplars: AtomicUsize::new(max_exemplars),
            max_record_bytes: AtomicUsize::new(max_record_bytes),
            next_series_id: AtomicU64::new(last_series_id),
            total_live: AtomicUsize::new(total_live),
            workspace_used: AtomicUsize::new(workspace_used),
            stat_samples_before_cutoff: AtomicU64::new(stat_samples_before_cutoff),
            stat_unknown_schema_samples: AtomicU64::new(stat_unknown_schema_samples),
            stat_samples_in_chunks: AtomicU64::new(stat_samples_in_chunks),
            stat_non_increasing_wal_samples: AtomicU64::new(stat_non_increasing_wal_samples),
            stat_exemplars: AtomicU64::new(stat_exemplars),
            stat_metadata: AtomicU64::new(stat_metadata),
            wal_expiries: Mutex::new(WalExpiriesState {
                expiries: wal_expiries,
                stale_wal_expiry,
            }),
            order: Mutex::new(OrderState {
                sorted,
                unsorted: Vec::new(),
                order_generation: 0,
            }),
            appenders: Arc::new(AppenderTracker::default()),
            gc_in_progress: AtomicBool::new(false),
            gc_truncation_mint: AtomicI64::new(i64::MIN),
            gc_epoch: AtomicU64::new(0),
            gc_pre_min_valid: AtomicI64::new(i64::MIN),
            gc_pre_has_gc_cutoff: AtomicBool::new(false),
            gc_pre_gc_cutoff: AtomicI64::new(i64::MAX),
            gc_pre_newest_view_epoch: AtomicU64::new(0),
            gc_new_has_gc_cutoff: AtomicBool::new(false),
            gc_new_gc_cutoff: AtomicI64::new(i64::MAX),
            gc_cutoff_raised: AtomicBool::new(false),
            gc_concurrent_min: AtomicI64::new(i64::MAX),
            gc_concurrent_without_in_order: AtomicBool::new(false),
            gc_min_new_chunk_file: AtomicU64::new(u64::MAX),
            ooo_concurrent_min: AtomicI64::new(i64::MAX),
            ooo_concurrent_max: AtomicI64::new(i64::MIN),
            gc_eager_deleted: Mutex::new(Vec::new()),
        };
        let wal_segment = opened.wal_created.ok_or(ErrorKind::InvalidData(
            "writable head without a WAL segment",
        ))?;
        Ok(OpenedLive {
            head,
            wal_segment,
            wbl_segment: opened.wbl_created,
            repair,
            repair_start: opened.repair_start,
            discarded_head_from: opened.discarded_head_files.0,
            head_files_unordered: opened.discarded_head_files.1,
            legacy_snapshot_segment: opened.legacy_snapshot_segment,
        })
    }

    pub(crate) fn appender_tracker(&self) -> Arc<AppenderTracker> {
        Arc::clone(&self.appenders)
    }

    #[inline]
    pub(crate) fn stripe_handle(&self, stripe: usize) -> &SeriesStripeHandle {
        &self.stripes[stripe]
    }

    #[inline]
    pub(crate) fn slot_epoch(&self) -> u64 {
        self.slot_epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn options_for_encoding(&self) -> &ReplayOptions {
        match decode_float_encoding(self.float_encoding.load(Ordering::Acquire)) {
            FloatChunkEncoding::Xor => &self.options_xor,
            FloatChunkEncoding::Xor2 => &self.options_xor2,
        }
    }

    #[cfg(test)]
    pub(crate) fn options_snapshot(&self) -> ReplayOptions {
        self.bounds
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .options
            .clone()
    }

    #[inline]
    pub(crate) fn max_record_bytes(&self) -> usize {
        self.max_record_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn workspace_used(&self) -> usize {
        self.workspace_used.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn min_valid_time(&self) -> i64 {
        self.min_valid_time.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn newest_view_epoch(&self) -> u64 {
        self.newest_view_epoch.load(Ordering::Acquire)
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn current_epoch(&self) -> u64 {
        self.current_epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn current_gc_cutoff(&self) -> Option<i64> {
        self.has_gc_cutoff
            .load(Ordering::Acquire)
            .then(|| self.gc_cutoff.load(Ordering::Acquire))
    }

    #[inline]
    pub(crate) fn current_built_min(&self) -> Option<i64> {
        self.has_built_min
            .load(Ordering::Acquire)
            .then(|| self.built_min.load(Ordering::Acquire))
    }

    #[inline]
    pub(crate) fn current_built_gc_cutoff(&self) -> Option<i64> {
        self.has_built_gc_cutoff
            .load(Ordering::Acquire)
            .then(|| self.built_gc_cutoff.load(Ordering::Acquire))
    }

    #[inline]
    fn set_built_cutoffs(&self, built_min: Option<i64>, built_gc_cutoff: Option<i64>) {
        match built_min {
            Some(v) => {
                self.built_min.store(v, Ordering::Release);
                self.has_built_min.store(true, Ordering::Release);
            }
            None => self.has_built_min.store(false, Ordering::Release),
        }
        match built_gc_cutoff {
            Some(v) => {
                self.built_gc_cutoff.store(v, Ordering::Release);
                self.has_built_gc_cutoff.store(true, Ordering::Release);
            }
            None => self.has_built_gc_cutoff.store(false, Ordering::Release),
        }
    }

    #[inline]
    fn set_gc_cutoff(&self, cutoff: Option<i64>) {
        match cutoff {
            Some(v) => {
                self.gc_cutoff.store(v, Ordering::Release);
                self.has_gc_cutoff.store(true, Ordering::Release);
            }
            None => {
                self.has_gc_cutoff.store(false, Ordering::Release);
                self.gc_cutoff.store(i64::MAX, Ordering::Release);
            }
        }
    }

    #[inline]
    fn set_in_order_time_range(&self, range: Option<RangeInclusive<i64>>) {
        match range {
            Some(r) => {
                self.head_min.store(*r.start(), Ordering::Release);
                self.head_max.store(*r.end(), Ordering::Release);
                self.has_time_range.store(true, Ordering::Release);
            }
            None => {
                self.has_time_range.store(false, Ordering::Release);
                self.head_min.store(i64::MAX, Ordering::Release);
                self.head_max.store(i64::MIN, Ordering::Release);
            }
        }
    }

    #[inline]
    fn set_ooo_time_range(&self, range: Option<RangeInclusive<i64>>) {
        match range {
            Some(r) => {
                self.ooo_min.store(*r.start(), Ordering::Release);
                self.ooo_max.store(*r.end(), Ordering::Release);
                self.has_ooo_time_range.store(true, Ordering::Release);
            }
            None => {
                self.has_ooo_time_range.store(false, Ordering::Release);
                self.ooo_min.store(i64::MAX, Ordering::Release);
                self.ooo_max.store(i64::MIN, Ordering::Release);
            }
        }
    }

    #[inline]
    fn would_lower_minimum(&self, lo: i64) -> bool {
        let min_valid = self.min_valid_time.load(Ordering::Acquire);
        let effective_min = lo.max(min_valid);
        (self.has_time_range.load(Ordering::Acquire) && lo < self.head_min.load(Ordering::Acquire))
            || (self.has_gc_cutoff.load(Ordering::Acquire)
                && effective_min < self.gc_cutoff.load(Ordering::Acquire))
    }

    #[inline]
    pub(crate) fn extend_in_order_time_range(&self, lo: i64, hi: i64) {
        self.head_min.fetch_min(lo, Ordering::Release);
        self.head_max.fetch_max(hi, Ordering::Release);
        let min_valid = self.min_valid_time.load(Ordering::Acquire);
        let effective_min = lo.max(min_valid);
        self.gc_cutoff.fetch_min(effective_min, Ordering::Release);
        if !self.has_gc_cutoff.load(Ordering::Acquire) {
            self.has_gc_cutoff.store(true, Ordering::Release);
        }
        if !self.has_time_range.load(Ordering::Acquire) {
            self.has_time_range.store(true, Ordering::Release);
        }
        if lo < self.gc_concurrent_min.load(Ordering::Relaxed) {
            self.gc_concurrent_min.fetch_min(lo, Ordering::Release);
        }
    }

    #[inline]
    fn extend_ooo_time_range(&self, lo: i64, hi: i64) {
        self.ooo_min.fetch_min(lo, Ordering::Release);
        self.ooo_max.fetch_max(hi, Ordering::Release);
        self.ooo_concurrent_min.fetch_min(lo, Ordering::Release);
        self.ooo_concurrent_max.fetch_max(hi, Ordering::Release);
        if !self.has_ooo_time_range.load(Ordering::Acquire) {
            self.has_ooo_time_range.store(true, Ordering::Release);
        }
    }

    /// Record a newly written `chunks_head` file sequence so unlocked GC
    /// never unlinks a live chunk file written concurrently during Phase 2
    /// or between Phase 3a and `prepare_truncate_chunk_files` (Hazard 6).
    #[inline]
    pub(crate) fn record_new_chunk_file(&self, sequence: u64) {
        if sequence > 0 && sequence < u64::from(u32::MAX) {
            self.gc_min_new_chunk_file
                .fetch_min(sequence, Ordering::Release);
        }
    }

    /// Minimum `chunks_head` file sequence written since the last GC Phase 1
    /// reset, or `u64::MAX` if none.
    #[inline]
    pub(crate) fn gc_min_new_chunk_file(&self) -> u64 {
        self.gc_min_new_chunk_file.load(Ordering::Acquire)
    }

    /// Active unlocked `truncate_memory` cutoff, or `None` when no head GC is
    /// in flight.
    #[inline]
    pub(crate) fn active_gc_mint(&self) -> Option<i64> {
        self.gc_in_progress
            .load(Ordering::Acquire)
            .then(|| self.gc_truncation_mint.load(Ordering::Acquire))
    }

    /// 1-cycle check: whether `stripe` has not yet been visited by an active
    /// unlocked `truncate_memory` pass (Hazards 3 & 4).
    #[inline]
    pub(crate) fn active_gc_mint_for_stripe(&self, stripe: &SeriesStripe) -> Option<i64> {
        if !self.gc_in_progress.load(Ordering::Acquire) {
            return None;
        }
        let mint = self.gc_truncation_mint.load(Ordering::Acquire);
        (stripe.truncated_to < mint).then_some(mint)
    }

    /// Hazard 4 predicate: whether live slot `local` in an unvisited `stripe`
    /// will be deleted by the active `truncate_memory(mint)` pass.
    ///
    /// Must be checked BEFORE `mark_used_in_stripe` so an append never marks
    /// `used[local]` on a doomed slot and resurrects a zombie reference.
    pub(crate) fn is_doomed_by_gc(&self, stripe: &SeriesStripe, local: usize, mint: i64) -> bool {
        let series = &stripe.series[local];
        if series.deleted || series.truncated_to >= mint {
            return false;
        }
        if Self::in_order_max(series).is_some_and(|max| max >= mint) {
            return false;
        }
        if !series.out_of_order.is_empty() || series.chunks.iter().any(|chunk| chunk.out_of_order) {
            return false;
        }
        let oldest_open = self.appenders.oldest_open_atomic();
        if Self::pending_commit_in_stripe(stripe, local, oldest_open) {
            return false;
        }
        let appended = stripe
            .appended_exemplar_times
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        !exemplar_keeps(&appended, local as u32, series, mint)
    }

    #[inline]
    fn fold_replay_stats(&self, local: &ReplayStats) {
        if local.samples_before_cutoff > 0 {
            self.stat_samples_before_cutoff
                .fetch_add(local.samples_before_cutoff, Ordering::Relaxed);
        }
        if local.unknown_schema_samples > 0 {
            self.stat_unknown_schema_samples
                .fetch_add(local.unknown_schema_samples, Ordering::Relaxed);
        }
        if local.samples_in_chunks > 0 {
            self.stat_samples_in_chunks
                .fetch_add(local.samples_in_chunks, Ordering::Relaxed);
        }
        if local.non_increasing_wal_samples > 0 {
            self.stat_non_increasing_wal_samples
                .fetch_add(local.non_increasing_wal_samples, Ordering::Relaxed);
        }
    }

    fn snapshot_stats_locked(&self, bounds: &HeadBounds) -> ReplayStats {
        let mut stats = bounds.stats.clone();
        stats.min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        stats.samples_before_cutoff += self.stat_samples_before_cutoff.load(Ordering::Relaxed);
        stats.unknown_schema_samples += self.stat_unknown_schema_samples.load(Ordering::Relaxed);
        stats.samples_in_chunks += self.stat_samples_in_chunks.load(Ordering::Relaxed);
        stats.non_increasing_wal_samples +=
            self.stat_non_increasing_wal_samples.load(Ordering::Relaxed);
        stats.exemplars += self.stat_exemplars.load(Ordering::Relaxed);
        stats.metadata += self.stat_metadata.load(Ordering::Relaxed);
        stats
    }

    fn allocate_series_id(&self) -> Result<u64> {
        let prev = self
            .next_series_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                cur.checked_add(1)
            })
            .map_err(|_| ErrorKind::InvalidData("head series reference overflow"))?;
        Ok(prev + 1)
    }

    /// Ensure the view epoch is bumped if any view registered since the last
    /// mutation, and invalidate `last_view`. Lock-free in steady state when no
    /// view was registered since the previous mutation.
    #[inline]
    pub(crate) fn ensure_mutating_epoch(&self) -> u64 {
        if !self.bump_needed.load(Ordering::Acquire) && !self.has_last_view.load(Ordering::Acquire)
        {
            return self.current_epoch.load(Ordering::Acquire);
        }
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        if view.bump {
            view.epoch += 1;
            view.bump = false;
            self.current_epoch.store(view.epoch, Ordering::Release);
            self.bump_needed.store(false, Ordering::Release);
        }
        view.last_view = std::sync::Weak::new();
        view.view_generation += 1;
        let dropped_published = view.published.take();
        self.has_last_view.store(false, Ordering::Release);
        let epoch = view.epoch;
        drop(view);
        drop(dropped_published);
        epoch
    }

    /// The newest live lazy view if nothing has changed since it was created.
    pub(crate) fn current_view(&self) -> Option<Arc<HeadSnapshot>> {
        if !self.has_last_view.load(Ordering::Acquire) {
            return None;
        }
        let view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        if view.closed {
            return None;
        }
        view.last_view.upgrade()
    }

    pub(crate) fn invalidate_visible(&self) -> Option<(Arc<Vec<SlotId>>, Arc<HeadIndex>)> {
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        view.visible_generation += 1;
        view.visible_positions.take()
    }

    fn invalidate_exemplars(&self) {
        let mut ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
        ex.cached = None;
        ex.generation += 1;
    }

    pub(crate) fn invalidate_view(&self) {
        let dropped_published = {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.last_view = std::sync::Weak::new();
            view.view_generation += 1;
            self.has_last_view.store(false, Ordering::Release);
            view.published.take()
        };
        drop(dropped_published);
    }

    /// The compact [`SlotId`] of a live series (Rank 7 `.read()`).
    #[inline]
    pub(crate) fn position(&self, reference: u64) -> Option<SlotId> {
        self.ref_stripes[ref_stripe_idx(reference)]
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(reference)
    }

    /// Cycle-breaker (a): look up `reference` under `RefStripe.read()`, drop
    /// `RefStripe`, then acquire `SeriesStripe[s].read()` and verify
    /// `alive && owns_ref(reference)` before running `f`.
    #[inline]
    pub(crate) fn with_resolved_read<R>(
        &self,
        reference: u64,
        f: impl FnOnce(&SeriesStripe, SlotId) -> R,
    ) -> Option<R> {
        let slot = self.position(reference)?;
        let stripe = self.stripes[slot.stripe()]
            .data
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let local = slot.local();
        if local < stripe.series.len()
            && stripe.alive[local]
            && stripe.series[local].owns_ref(reference)
        {
            Some(f(&stripe, slot))
        } else {
            None
        }
    }

    /// Hash borrowed sorted label pairs and return `(label_hash, stripe_idx)`.
    #[inline]
    pub(crate) fn hash_labels<'a, I>(&self, len: usize, labels: I) -> (u64, usize)
    where
        I: Iterator<Item = (&'a str, &'a str)>,
    {
        let hash = hash_label_pairs(&self.label_hasher, len, labels);
        (hash, series_stripe_idx(hash))
    }

    /// Look up borrowed sorted labels under a single `SeriesStripe[s].read()`
    /// and invoke `f(&stripe, reference, slot)` while holding the read lock.
    #[inline]
    pub(crate) fn with_resolved_label_read<'a, I, R>(
        &self,
        hash: u64,
        s: usize,
        len: usize,
        labels: I,
        f: impl FnOnce(&SeriesStripe, u64, SlotId) -> R,
    ) -> Option<R>
    where
        I: Iterator<Item = (&'a str, &'a str)> + Clone,
    {
        let stripe = self.stripes[s]
            .data
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let local = stripe.lookup_borrowed(hash, len, labels)?;
        let reference = stripe.series[local as usize].reference;
        Some(f(
            &stripe,
            reference,
            SlotId::new_unchecked(s, local as usize),
        ))
    }

    /// The reference of the live series with these sorted labels.
    pub(crate) fn lookup(&self, labels: &[(String, String)]) -> Option<u64> {
        self.lookup_borrowed_with_position(
            labels.len(),
            labels.iter().map(|(n, v)| (n.as_str(), v.as_str())),
        )
        .map(|(reference, _)| reference)
    }

    /// The reference and [`SlotId`] of the live series with these borrowed
    /// sorted labels.
    pub(crate) fn lookup_borrowed_with_position<'a, I>(
        &self,
        len: usize,
        labels: I,
    ) -> Option<(u64, SlotId)>
    where
        I: Iterator<Item = (&'a str, &'a str)> + Clone,
    {
        let (hash, s) = self.hash_labels(len, labels.clone());
        self.with_resolved_label_read(hash, s, len, labels, |_, reference, slot| (reference, slot))
    }

    /// Whether a live series has this reference (~15 ns `RefStripe.read()`).
    #[inline]
    pub(crate) fn contains(&self, reference: u64) -> bool {
        self.position(reference).is_some()
    }

    /// One-shot per-series truncation on an unvisited stripe while unlocked
    /// `truncate_memory` is in progress (Hazard 3): preserves pre-GC views at
    /// `gc_epoch`, drops chunks/samples `< mint`, updates `histogram_seed`,
    /// clears `histogram_reset_header` and `last_in_order < mint`, trims
    /// tombstones, and sets `series.truncated_to = mint`.
    ///
    /// Caller holds `SeriesStripe[s].write()` (Rank 6) and drops `garbage`
    /// after releasing the stripe lock.
    #[allow(clippy::too_many_arguments)]
    fn truncate_single_series_in_stripe(
        &self,
        handle: &SeriesStripeHandle,
        stripe: &mut SeriesStripe,
        local: usize,
        mint: i64,
        options: &ReplayOptions,
        ws: &mut Workspace<'_>,
        garbage: &mut Truncated,
    ) -> Result<()> {
        if stripe.series[local].truncated_to >= mint {
            return Ok(());
        }
        let gc_epoch = self.gc_epoch.load(Ordering::Acquire);
        let pre_gc_newest = self.gc_pre_newest_view_epoch.load(Ordering::Acquire);
        let pre_min_valid = self.gc_pre_min_valid.load(Ordering::Acquire);
        let pre_gc_cutoff = self
            .gc_pre_has_gc_cutoff
            .load(Ordering::Acquire)
            .then(|| self.gc_pre_gc_cutoff.load(Ordering::Acquire));
        let new_gc_cutoff = self
            .gc_new_has_gc_cutoff
            .load(Ordering::Acquire)
            .then(|| self.gc_new_gc_cutoff.load(Ordering::Acquire));
        let gc_cutoff_raised = self.gc_cutoff_raised.load(Ordering::Acquire);
        let base_tombstone_cutoff = new_gc_cutoff.unwrap_or(i64::MAX);

        if pre_gc_newest > 0 && stripe.changed[local] <= pre_gc_newest {
            Self::before_change_in_stripe(
                handle,
                stripe,
                local,
                gc_epoch,
                pre_gc_newest,
                pre_min_valid,
                pre_gc_cutoff,
                options,
                ws,
            )?;
        }

        let local_u32 = local as u32;
        let series = &mut stripe.series[local];
        let was_ready = series.is_mmap_ready();
        let mut changed = false;

        let dropped = if series.in_order.is_empty() {
            0
        } else {
            series
                .in_order
                .partition_point(|sample| sample.timestamp < mint)
        };
        if dropped > 0 {
            series.histogram_reset_header = None;
            if dropped < series.in_order.len() {
                let last = &series.in_order[dropped - 1];
                let gauge = match &last.value {
                    HeadValue::Histogram(h) => {
                        h.counter_reset_hint == crate::CounterResetHint::Gauge
                    }
                    HeadValue::FloatHistogram(h) => {
                        h.counter_reset_hint == crate::CounterResetHint::Gauge
                    }
                    HeadValue::Float(_) => false,
                };
                if !matches!(last.value, HeadValue::Float(_)) {
                    series.histogram_seed = Some(Box::new((last.value.clone(), gauge)));
                }
            } else {
                series.histogram_seed = None;
            }
            for sample in series.in_order.drain(..dropped) {
                let bytes = head_value_bytes(&sample.value)?;
                ws.used = ws.used.saturating_sub(bytes);
                if !matches!(sample.value, HeadValue::Float(_)) {
                    garbage.samples.push(sample);
                }
            }
            changed = true;
        }
        let open = series.scalar_chunk.is_some();
        let chunk_count = series.in_order_chunks.len();
        if chunk_count > 0 {
            let open_max = series
                .scalar_chunk
                .as_ref()
                .map_or(i64::MIN, |c| c.max_time());
            let mut pos = 0;
            for chunk in series.in_order_chunks.extract_if(.., |chunk| {
                let is_open = open && pos == chunk_count - 1;
                pos += 1;
                let max = if is_open { open_max } else { chunk.max_time };
                if (chunk.is_encoded() || is_open) && max < mint {
                    if is_open {
                        if let Some(scalar) = series.scalar_chunk.take() {
                            garbage.scalars.push(scalar);
                        }
                        ws.used = ws
                            .used
                            .saturating_sub(std::mem::take(&mut series.scalar_charged));
                    } else {
                        ws.used = ws.used.saturating_sub(chunk.data.len());
                    }
                    changed = true;
                    true
                } else {
                    if dropped > 0 {
                        chunk.start = chunk.start.saturating_sub(dropped);
                        chunk.end = chunk.end.saturating_sub(dropped);
                    }
                    false
                }
            }) {
                if !chunk.data.is_empty() {
                    garbage.chunk_bytes.push(chunk.data.into_bytes());
                }
            }
        }
        if !series.chunks.is_empty() {
            let persisted = series.chunks.len();
            let mut dropped_in_order_disk = 0usize;
            for chunk in series.chunks.extract_if(.., |chunk| {
                !chunk.out_of_order && chunk.chunk.max_time < mint
            }) {
                dropped_in_order_disk += 1;
                ws.used = ws.used.saturating_sub(chunk.chunk.data.heap_bytes());
                if let HeadChunkData::Owned(bytes) = chunk.chunk.data {
                    garbage.chunk_bytes.push(bytes);
                }
            }
            if series.chunks.len() != persisted {
                series.refresh_persisted_max();
                stripe.in_order_disk_chunk_count = stripe
                    .in_order_disk_chunk_count
                    .saturating_sub(dropped_in_order_disk);
                stripe.oldest_in_order_chunk_file = if stripe.in_order_disk_chunk_count == 0 {
                    Some(None)
                } else {
                    None
                };
                if let Some(Some(finished)) = stripe.cache[local].take() {
                    garbage.push_finished(finished, true);
                }
                self.cache_generation.fetch_add(1, Ordering::Release);
                changed = true;
            }
        }
        let series = &mut stripe.series[local];
        if series
            .snapshot_head
            .as_ref()
            .is_some_and(|head| head.max_time < mint)
        {
            let head = series.snapshot_head.take().expect("snapshot head");
            ws.used = ws.used.saturating_sub(head.charged_bytes());
            garbage.snapshot_heads.push(head);
            changed = true;
        }
        if series.last_in_order.is_some_and(|(ts, _)| ts < mint) {
            series.last_in_order = None;
            changed = true;
        }
        if !series.tombstones.is_empty() {
            let tombstone_cutoff = Self::series_tombstone_cutoff(series, base_tombstone_cutoff);
            let stones = series.tombstones.len();
            series
                .tombstones
                .retain(|stone| *stone.end() >= tombstone_cutoff);
            if series.tombstones.len() != stones {
                changed = true;
                if !series.tombstones_canonical {
                    series.tombstones_canonical =
                        crate::tombstones::is_canonical(&series.tombstones);
                }
            }
        }
        let now_ready = series.is_mmap_ready();
        series.truncated_to = mint;
        let in_order_max = Self::in_order_max(series);
        let has_in_order = Self::in_order_min(series).is_some();
        let min_sensitive = Self::affected_by_minimum(series);
        stripe.update_mmap_ready(was_ready, now_ready);
        handle
            .mmap_ready
            .store(stripe.mmap_ready, Ordering::Release);
        stripe.newest[local] = in_order_max;
        if !has_in_order {
            stripe.empty_candidates.insert(local_u32);
            handle.has_empty_candidates.store(true, Ordering::Release);
        }
        if changed || (gc_cutoff_raised && min_sensitive) {
            stripe.actual_in_order_min = None;
            stripe.changed[local] = stripe.changed[local].max(gc_epoch);
            stripe.visible[local].store(false, Ordering::Relaxed);
            stripe.mark_dirty(local_u32);
        } else if pre_gc_newest > 0 {
            stripe.changed[local] = stripe.changed[local].max(gc_epoch);
        }
        Ok(())
    }

    /// Hazard 4: eagerly evict a doomed slot on an unvisited stripe under
    /// `SeriesStripe[s].write()` so an append to the same labels allocates a
    /// fresh reference instead of resurrecting the doomed slot.
    #[allow(clippy::too_many_arguments)]
    fn eager_evict_doomed_in_stripe(
        &self,
        handle: &SeriesStripeHandle,
        stripe: &mut SeriesStripe,
        slot: SlotId,
        mint: i64,
        options: &ReplayOptions,
        ws: &mut Workspace<'_>,
        garbage: &mut Truncated,
        deleted_refs: &mut Vec<u64>,
    ) -> Result<()> {
        let local = slot.local();
        let gc_epoch = self.gc_epoch.load(Ordering::Acquire);
        let had_disk_chunks = stripe.any_disk_chunks;
        // First preserve pre-GC views and subtract all chunk/sample workspace charges.
        self.truncate_single_series_in_stripe(handle, stripe, local, mint, options, ws, garbage)?;
        let was_ready = stripe.series[local].is_mmap_ready();
        stripe.update_mmap_ready(was_ready, false);
        let series = &mut stripe.series[local];
        if let Some(metadata) = series.metadata.take() {
            let bytes = size_of::<(u8, String, String)>()
                .saturating_add(metadata.1.capacity())
                .saturating_add(metadata.2.capacity());
            ws.used = ws.used.saturating_sub(bytes);
            garbage.metadata.push(metadata);
        }
        let primary = series.reference;
        let aliases = series.aliases.take();
        let zero_alias = std::mem::take(&mut series.zero_alias);
        deleted_refs.push(primary);
        // Rank 6 -> Rank 7 strictly ascending!
        self.ref_stripes[ref_stripe_idx(primary)]
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove_for(primary, slot);
        if zero_alias
            && self.ref_stripes[ref_stripe_idx(0)]
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove_for(0, slot)
        {
            deleted_refs.push(0);
        }
        if let Some(aliases) = aliases {
            let bytes = size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
            ws.used = ws.used.saturating_sub(bytes);
            for alias in &*aliases {
                if self.ref_stripes[ref_stripe_idx(*alias)]
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove_for(*alias, slot)
                {
                    deleted_refs.push(*alias);
                }
            }
            garbage.aliases.push(aliases);
        }
        self.delete_series_slot_in_stripe(stripe, slot, gc_epoch, had_disk_chunks, garbage);
        stripe.actual_in_order_min = None;
        handle.sync_atomics(stripe);
        Ok(())
    }

    /// Look up or create a series for an appender under `SeriesStripe[s].write()`
    /// (Rank 6), pushing `WalSeries` via `on_created` (Rank 9 `pending_series_mtx`)
    /// BEFORE releasing `SeriesStripe[s].write()` (`#20553`), running `check_and_mark`
    /// while holding the stripe lock, and then pushing into `order_mtx` (Rank 14)
    /// and invalidating visibility outside `SeriesStripe[s]`. Caller must hold
    /// `epoch_gate.read()` (Rank 3).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn get_or_create_with_pending<'a, I, R>(
        &self,
        hash: u64,
        s: usize,
        len: usize,
        pairs: I,
        build_labels: impl FnOnce() -> Vec<(String, String)>,
        on_created: impl FnOnce(WalSeries),
        check_and_mark: impl FnOnce(&SeriesStripe, u64, SlotId) -> Result<R>,
    ) -> Result<R>
    where
        I: Iterator<Item = (&'a str, &'a str)> + Clone,
    {
        let handle = &self.stripes[s];
        let mut created_order: Option<OrderEntry> = None;
        let mut eager_garbage = Truncated::default();
        let mut eager_deleted_refs: Vec<u64> = Vec::new();
        let result = {
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let existing = if let Some(local) = stripe.lookup_borrowed(hash, len, pairs) {
                if let Some(gc_mint) = self.active_gc_mint_for_stripe(&stripe)
                    && self.is_doomed_by_gc(&stripe, local as usize, gc_mint)
                {
                    // Hazard 4: eagerly evict doomed slot and fall through to
                    // allocate a fresh reference so no zombie ref is resurrected.
                    let options = self.options_for_encoding();
                    let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                    self.eager_evict_doomed_in_stripe(
                        handle,
                        &mut stripe,
                        SlotId::new_unchecked(s, local as usize),
                        gc_mint,
                        options,
                        &mut ws.ws,
                        &mut eager_garbage,
                        &mut eager_deleted_refs,
                    )?;
                    None
                } else {
                    Some(local)
                }
            } else {
                None
            };
            if let Some(local) = existing {
                let reference = stripe.series[local as usize].reference;
                let slot = SlotId::new_unchecked(s, local as usize);
                check_and_mark(&stripe, reference, slot)
            } else {
                let mut labels = build_labels();
                validate_series_labels(&mut labels)?;
                let series_charge = new_series_charge(&labels)?;
                let reuse = stripe.free_slots.pop();
                let local = match reuse {
                    Some(local) => local as usize,
                    None => stripe.series.len(),
                };
                let slot = match SlotId::new(s, local) {
                    Ok(slot) => slot,
                    Err(error) => {
                        if let Some(local) = reuse {
                            stripe.free_slots.push(local);
                        }
                        return Err(error);
                    }
                };
                {
                    let mut ws =
                        WorkspaceScope::new(&self.workspace_used, self.options_for_encoding());
                    if let Err(error) = ws.ws.charge(series_charge) {
                        if let Some(local) = reuse {
                            stripe.free_slots.push(local);
                        }
                        return Err(error);
                    }
                    if reuse.is_none()
                        && let Err(error) = ws.ws.slot(&mut stripe.series)
                    {
                        ws.ws.used -= series_charge;
                        return Err(error);
                    }
                }
                let reference = match self.allocate_series_id() {
                    Ok(reference) => reference,
                    Err(error) => {
                        if let Some(local) = reuse {
                            stripe.free_slots.push(local);
                        }
                        return Err(error);
                    }
                };
                let epoch = self.ensure_mutating_epoch();
                let definition = WalSeries { reference, labels };
                let labels_arc: LabelSet = definition.labels.clone().into();
                let series_truncated_to = stripe
                    .truncated_to
                    .max(self.active_gc_mint().unwrap_or(i64::MIN));
                let pending = PendingSeries::new_live(
                    reference,
                    hash,
                    Arc::clone(&labels_arc),
                    Vec::new(),
                    series_truncated_to,
                );
                if reuse.is_some() {
                    debug_assert!(stripe.series[local].deleted);
                    stripe.series[local] = pending;
                    stripe.alive[local] = true;
                    stripe.changed[local] = epoch;
                    stripe.visible[local].store(false, Ordering::Relaxed);
                    stripe.cache[local] = None;
                    stripe.is_dirty[local] = false;
                    stripe.newest[local] = None;
                    stripe.used[local].store(0, Ordering::Relaxed);
                } else {
                    stripe.series.push(pending);
                    stripe.alive.push(true);
                    stripe.in_ooo.push(false);
                    stripe.changed.push(epoch);
                    stripe.visible.push(AtomicBool::new(false));
                    stripe.cache.push(None);
                    stripe.is_dirty.push(false);
                    stripe.in_dirty.push(false);
                    stripe.newest.push(None);
                    stripe.used.push(AtomicU64::new(0));
                }
                stripe.live_count += 1;
                handle
                    .live_count
                    .store(stripe.live_count, Ordering::Release);
                self.total_live.fetch_add(1, Ordering::Relaxed);
                stripe.empty_candidates.insert(local as u32);
                handle.has_empty_candidates.store(true, Ordering::Release);
                stripe.insert_label(hash, local as u32);
                stripe.mark_dirty(local as u32);
                // Rank 6 -> Rank 7 (publish reference)
                self.ref_stripes[ref_stripe_idx(reference)]
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(reference, slot);
                // Rank 6 -> Rank 9 (push pending WalSeries before dropping stripe!)
                on_created(definition);
                created_order = Some(OrderEntry {
                    slot,
                    reference,
                    labels: labels_arc,
                });
                check_and_mark(&stripe, reference, slot)
            }
        };
        if !eager_deleted_refs.is_empty() {
            self.gc_eager_deleted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(eager_deleted_refs);
        }
        drop(eager_garbage);
        if let Some(entry) = created_order {
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_unsorted(entry);
            self.invalidate_visible();
        }
        result
    }

    /// Define a new series with sorted, validated labels; returns its record entry.
    /// Supports duplicate-label aliasing (matching `Replay::series`) for tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn create(&self, mut labels: Vec<(String, String)>) -> Result<WalSeries> {
        validate_series_labels(&mut labels)?;
        let label_hash = hash_label_pairs(
            &self.label_hasher,
            labels.len(),
            labels.iter().map(|(n, v)| (n.as_str(), v.as_str())),
        );
        let s = series_stripe_idx(label_hash);
        let handle = &self.stripes[s];
        let mut created_order: Option<OrderEntry> = None;
        let mut invalidate_vis = false;
        let definition = {
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let existing_local = stripe.lookup_borrowed(
                label_hash,
                labels.len(),
                labels.iter().map(|(n, v)| (n.as_str(), v.as_str())),
            );
            if let Some(local) = existing_local {
                let slot = SlotId::new_unchecked(s, local as usize);
                let series_charge = 64usize;
                let mut ws = WorkspaceScope::new(&self.workspace_used, self.options_for_encoding());
                ws.ws.charge(series_charge)?;
                let reference = self.allocate_series_id()?;
                let series = &mut stripe.series[local as usize];
                if reference != series.reference {
                    let aliases = match &mut series.aliases {
                        Some(aliases) => aliases,
                        None => {
                            if let Err(error) = ws.ws.charge(size_of::<Vec<u64>>()) {
                                ws.ws.used -= series_charge;
                                return Err(error);
                            }
                            series.aliases.insert(Box::new(Vec::new()))
                        }
                    };
                    if let Err(error) = ws.ws.slot(aliases) {
                        ws.ws.used -= series_charge;
                        return Err(error);
                    }
                    aliases.push(reference);
                }
                self.ref_stripes[ref_stripe_idx(reference)]
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(reference, slot);
                let was_ready = series.is_mmap_ready();
                series.reset_tail(&mut ws.ws)?;
                let now_ready = series.is_mmap_ready();
                let newest = Self::in_order_max(series);
                let has_in_order = Self::in_order_min(series).is_some();
                stripe.update_mmap_ready(was_ready, now_ready);
                handle
                    .mmap_ready
                    .store(stripe.mmap_ready, Ordering::Release);
                stripe.newest[local as usize] = newest;
                stripe.actual_in_order_min = None;
                if !has_in_order {
                    stripe.empty_candidates.insert(local);
                    handle.has_empty_candidates.store(true, Ordering::Release);
                }
                stripe.mark_dirty(local);
                if !stripe.visible[local as usize].load(Ordering::Relaxed) {
                    invalidate_vis = true;
                }
                WalSeries { reference, labels }
            } else {
                let series_charge = new_series_charge(&labels)?;
                let reuse = stripe.free_slots.pop();
                let local = match reuse {
                    Some(local) => local as usize,
                    None => stripe.series.len(),
                };
                let slot = match SlotId::new(s, local) {
                    Ok(slot) => slot,
                    Err(error) => {
                        if let Some(local) = reuse {
                            stripe.free_slots.push(local);
                        }
                        return Err(error);
                    }
                };
                {
                    let mut ws =
                        WorkspaceScope::new(&self.workspace_used, self.options_for_encoding());
                    if let Err(error) = ws.ws.charge(series_charge) {
                        if let Some(local) = reuse {
                            stripe.free_slots.push(local);
                        }
                        return Err(error);
                    }
                    if reuse.is_none()
                        && let Err(error) = ws.ws.slot(&mut stripe.series)
                    {
                        ws.ws.used -= series_charge;
                        return Err(error);
                    }
                }
                let reference = match self.allocate_series_id() {
                    Ok(reference) => reference,
                    Err(error) => {
                        if let Some(local) = reuse {
                            stripe.free_slots.push(local);
                        }
                        return Err(error);
                    }
                };
                let epoch = self.ensure_mutating_epoch();
                let definition = WalSeries { reference, labels };
                let labels_arc: LabelSet = definition.labels.clone().into();
                let pending = PendingSeries::new_live(
                    reference,
                    label_hash,
                    Arc::clone(&labels_arc),
                    Vec::new(),
                    stripe.truncated_to,
                );
                if reuse.is_some() {
                    debug_assert!(stripe.series[local].deleted);
                    stripe.series[local] = pending;
                    stripe.alive[local] = true;
                    stripe.changed[local] = epoch;
                    stripe.visible[local].store(false, Ordering::Relaxed);
                    stripe.cache[local] = None;
                    stripe.is_dirty[local] = false;
                    stripe.newest[local] = None;
                    stripe.used[local].store(0, Ordering::Relaxed);
                } else {
                    stripe.series.push(pending);
                    stripe.alive.push(true);
                    stripe.in_ooo.push(false);
                    stripe.changed.push(epoch);
                    stripe.visible.push(AtomicBool::new(false));
                    stripe.cache.push(None);
                    stripe.is_dirty.push(false);
                    stripe.in_dirty.push(false);
                    stripe.newest.push(None);
                    stripe.used.push(AtomicU64::new(0));
                }
                stripe.live_count += 1;
                handle
                    .live_count
                    .store(stripe.live_count, Ordering::Release);
                self.total_live.fetch_add(1, Ordering::Relaxed);
                stripe.empty_candidates.insert(local as u32);
                handle.has_empty_candidates.store(true, Ordering::Release);
                stripe.insert_label(label_hash, local as u32);
                stripe.mark_dirty(local as u32);
                invalidate_vis = true;
                self.ref_stripes[ref_stripe_idx(reference)]
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(reference, slot);
                created_order = Some(OrderEntry {
                    slot,
                    reference,
                    labels: labels_arc,
                });
                definition
            }
        };
        if let Some(entry) = created_order {
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_unsorted(entry);
        }
        if invalidate_vis {
            self.invalidate_visible();
        }
        self.invalidate_view();
        Ok(definition)
    }

    #[inline]
    pub(crate) fn live_count(&self) -> usize {
        self.total_live.load(Ordering::Relaxed)
    }

    /// Bounds for a new appender, or None before the head has any time range.
    /// Completely lock-free!
    #[inline]
    pub(crate) fn bounds(&self, window: i64) -> Option<Bounds> {
        if !self.has_time_range.load(Ordering::Acquire) {
            return None;
        }
        let head_max = self.head_max.load(Ordering::Acquire);
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        // Go's appendableMinValidTime: the compaction window and prior blocks.
        let min_valid = head_max
            .saturating_sub(self.chunk_range_ms / 2)
            .max(min_valid_time);
        Some(Bounds {
            head_max,
            min_valid,
            window,
        })
    }

    /// Go `initTime`: the first appended timestamp starts the head range.
    /// Caller must hold `epoch_gate.write()` (Rank 3).
    pub(crate) fn init_time(&self, timestamp: i64) -> Result<()> {
        if !self.has_time_range.load(Ordering::Acquire) {
            // Setting `time_range` lowers the effective head minimum from
            // `i64::MAX`, which can change tombstone truncation and
            // exemplar-only visibility for live views, and exposes the new
            // range to later views consistently whether a prior view lives.
            self.before_minimum_change()?;
            let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
            self.set_in_order_time_range(Some(timestamp..=timestamp));
            self.set_gc_cutoff(Some(timestamp.max(min_valid_time)));
        }
        Ok(())
    }

    // The newest in-order timestamp replay would compare against.
    fn in_order_max(series: &PendingSeries) -> Option<i64> {
        [
            series.persisted_max,
            series.snapshot_head.as_ref().map(|head| head.max_time),
            series.last_in_order.map(|(timestamp, _)| timestamp),
        ]
        .into_iter()
        .flatten()
        .max()
    }

    // The oldest in-order timestamp of a series, like Go's `memSeries.minTime`:
    // in-order samples, encoded or open in-order chunks, persisted non-OOO
    // chunks, and restored snapshot head. Out-of-order data is excluded.
    fn in_order_min(series: &PendingSeries) -> Option<i64> {
        if series.in_order.is_empty()
            && series.chunks.is_empty()
            && series.snapshot_head.is_none()
            && series.in_order_chunks.len() == 1
            && let Some(scalar) = &series.scalar_chunk
        {
            return Some(scalar.min_time());
        }
        [
            series.in_order.first().map(|sample| sample.timestamp),
            series
                .in_order_chunks
                .iter()
                .filter(|chunk| chunk.is_encoded())
                .map(|chunk| chunk.min_time)
                .min(),
            series.scalar_chunk.as_ref().map(|chunk| chunk.min_time()),
            series
                .chunks
                .iter()
                .filter(|chunk| !chunk.out_of_order)
                .map(|chunk| chunk.chunk.min_time)
                .min(),
            series.snapshot_head.as_ref().map(|head| head.min_time),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    // The in-order sample at `max`, decoded from wherever it lives.
    fn last_in_order(series: &PendingSeries, max: i64) -> Option<SampleValue> {
        let last_of = |encoding: u8, data: &[u8]| {
            crate::ChunkSamples::new(encoding, data)
                .ok()?
                .filter_map(|sample| sample.ok())
                .last()
                .filter(|sample| sample.timestamp == max)
                .map(|sample| sample.value)
        };
        if let Some((timestamp, encoding)) = series.last_in_order
            && timestamp == max
        {
            return match (encoding, &series.scalar_chunk) {
                (1, Some(_)) => Some(SampleValue::Float(f64::from_bits(series.scalar_last))),
                _ => series
                    .in_order
                    .last()
                    .map(|sample| sample.to_sample().value),
            };
        }
        if let Some(head) = &series.snapshot_head
            && head.max_time == max
        {
            return last_of(head.encoding, &head.data);
        }
        series
            .chunks
            .iter()
            .filter(|chunk| !chunk.out_of_order && chunk.chunk.max_time == max)
            .max_by_key(|chunk| chunk.reference)
            .and_then(|chunk| {
                let data = chunk.chunk.data.read(None).ok()?;
                last_of(chunk.chunk.encoding, &data)
            })
    }

    /// Classify a sample like Go `appendable`, against committed state.
    pub(crate) fn check(
        &self,
        reference: u64,
        sample: &Sample<SampleValue>,
        bounds: &Bounds,
    ) -> Result<Placement> {
        self.with_resolved_read(reference, |stripe, slot| {
            Self::check_in_stripe(stripe, slot.local(), sample, bounds)
        })
        .ok_or_else(series_not_found)?
    }

    /// Classify a sample for an already-locked stripe slot.
    #[inline]
    pub(crate) fn check_in_stripe(
        stripe: &SeriesStripe,
        local: usize,
        sample: &Sample<SampleValue>,
        bounds: &Bounds,
    ) -> Result<Placement> {
        Ok(Self::place(
            &stripe.series[local],
            sample,
            bounds,
            stripe.newest[local],
        )?)
    }

    fn place(
        series: &PendingSeries,
        sample: &Sample<SampleValue>,
        bounds: &Bounds,
        max: Option<i64>,
    ) -> std::result::Result<Placement, ErrorKind> {
        let timestamp = sample.timestamp;
        if timestamp >= bounds.min_valid {
            match max {
                None => return Ok(Placement::InOrder),
                Some(max) if timestamp > max => return Ok(Placement::InOrder),
                Some(max) if timestamp == max => {
                    // An unreadable newest sample falls through, like Go.
                    if let Some(last) = Self::last_in_order(series, max) {
                        return match crate::append::same_value(&last, &sample.value) {
                            true => Ok(Placement::Duplicate),
                            false => Err(ErrorKind::DuplicateSampleForTimestamp),
                        };
                    }
                }
                Some(_) => {}
            }
        }
        if bounds.window > 0 && timestamp >= bounds.head_max.saturating_sub(bounds.window) {
            return Ok(Placement::OutOfOrder);
        }
        Err(if bounds.window > 0 {
            ErrorKind::TooOldSample
        } else if timestamp < bounds.min_valid {
            ErrorKind::OutOfBounds
        } else {
            ErrorKind::OutOfOrderSample
        })
    }

    /// Resolve `reference` inside an already-locked `SeriesStripe[s]`, using
    /// `hint_local` first (O(1), zero `RefStripe` lock!) and falling back to
    /// `RefStripe.read()` (Rank 6 -> Rank 7, ascending) only if `reclaim` moved
    /// the slot.
    #[inline]
    fn resolve_local_in_stripe(
        &self,
        stripe: &SeriesStripe,
        s: usize,
        reference: u64,
        hint_local: usize,
    ) -> Option<usize> {
        if hint_local < stripe.series.len()
            && stripe.alive[hint_local]
            && stripe.series[hint_local].owns_ref(reference)
        {
            return Some(hint_local);
        }
        let slot = self.position(reference)?;
        if slot.stripe() == s {
            let local = slot.local();
            if local < stripe.series.len()
                && stripe.alive[local]
                && stripe.series[local].owns_ref(reference)
            {
                return Some(local);
            }
        }
        None
    }

    /// Apply one accepted sample (used by direct `LiveHead` unit tests and OOO
    /// single-sample paths).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn apply(
        &self,
        reference: u64,
        sample: Sample<SampleValue>,
        out_of_order: bool,
    ) -> Result<()> {
        let timestamp = sample.timestamp;
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        if !out_of_order
            && timestamp >= min_valid_time
            && self.time_range().is_none_or(|(min, _)| timestamp < min)
        {
            self.before_minimum_change()?;
        }
        let slot = self.position(reference).ok_or_else(series_not_found)?;
        let s = slot.stripe();
        let epoch = self.ensure_mutating_epoch();
        let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
        let built_gc_cutoff = self
            .current_built_gc_cutoff()
            .or_else(|| self.current_gc_cutoff());
        let handle = &self.stripes[s];
        let mut local_stats = ReplayStats {
            min_valid_time,
            ..Default::default()
        };
        let mut local_time_range = None;
        let mut local_ooo_range = None;
        let mut made_newly_visible = false;
        let mut deferred_gc_garbage = Truncated::default();
        {
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            let local = self
                .resolve_local_in_stripe(stripe, s, reference, slot.local())
                .ok_or_else(series_not_found)?;
            let local_u32 = local as u32;
            let options = self.options_for_encoding();
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            if let Some(gc_mint) = self.active_gc_mint_for_stripe(stripe)
                && stripe.series[local].truncated_to < gc_mint
            {
                self.truncate_single_series_in_stripe(
                    handle,
                    stripe,
                    local,
                    gc_mint,
                    options,
                    &mut ws.ws,
                    &mut deferred_gc_garbage,
                )?;
            }
            Self::before_change_in_stripe(
                handle,
                stripe,
                local,
                epoch,
                newest_view_epoch,
                min_valid_time,
                built_gc_cutoff,
                options,
                &mut ws.ws,
            )?;
            let series = &mut stripe.series[local];
            let was_ready = series.is_mmap_ready();
            series.apply_sample(
                sample,
                out_of_order,
                &mut ws.ws,
                &mut local_stats,
                &mut local_time_range,
                &mut local_ooo_range,
            )?;
            let now_ready = series.is_mmap_ready();
            stripe.update_mmap_ready(was_ready, now_ready);
            handle
                .mmap_ready
                .store(stripe.mmap_ready, Ordering::Release);
            if !out_of_order {
                let series = &stripe.series[local];
                stripe.newest[local] = Self::in_order_max(series);
                if !stripe.empty_candidates.is_empty()
                    && stripe.empty_candidates.contains(&local_u32)
                    && Self::in_order_min(series).is_some()
                {
                    stripe.empty_candidates.remove(&local_u32);
                    handle
                        .has_empty_candidates
                        .store(!stripe.empty_candidates.is_empty(), Ordering::Release);
                }
                if let Some(cached) = &mut stripe.actual_in_order_min
                    && cached.is_none_or(|min| timestamp < min)
                    && let Some(series_min) = Self::in_order_min(series)
                {
                    *cached = Some(cached.map_or(series_min, |min| min.min(series_min)));
                }
                debug_assert!(stripe.newest[local] >= Some(timestamp));
            } else if stripe.series[local].has_out_of_order() {
                stripe.mark_ooo(local_u32);
                handle.has_ooo.store(true, Ordering::Release);
                if Self::in_order_min(&stripe.series[local]).is_none()
                    && !self.gc_concurrent_without_in_order.load(Ordering::Relaxed)
                {
                    self.gc_concurrent_without_in_order
                        .store(true, Ordering::Release);
                }
            }
            stripe.mark_dirty(local_u32);
            if !stripe.visible[local].load(Ordering::Relaxed) {
                made_newly_visible = true;
            }
        }
        drop(deferred_gc_garbage);
        self.fold_replay_stats(&local_stats);
        if let Some(range) = local_time_range {
            if self.would_lower_minimum(*range.start()) {
                self.before_minimum_change()?;
            }
            self.extend_in_order_time_range(*range.start(), *range.end());
        }
        if let Some(range) = local_ooo_range {
            self.extend_ooo_time_range(*range.start(), *range.end());
        }
        if made_newly_visible {
            self.invalidate_visible();
        }
        Ok(())
    }

    /// Initialize stack-local per-commit aggregates for striped commit application.
    #[inline]
    pub(crate) fn begin_commit_batch(&self, min_valid_time: i64) -> CommitBatchState<'_> {
        let options = self.options_for_encoding();
        CommitBatchState {
            ws: WorkspaceScope::new(&self.workspace_used, options),
            options,
            stats: ReplayStats {
                min_valid_time,
                ..Default::default()
            },
            time_range: None,
            ooo_range: None,
        }
    }

    /// Flush per-commit aggregates (`workspace_used`, `ReplayStats`, and
    /// `head_min`/`head_max`/`gc_cutoff`) ONCE after all touched stripes finish.
    pub(crate) fn finish_commit_batch(
        &self,
        batch: CommitBatchState<'_>,
        check_min_change: bool,
    ) -> Result<()> {
        let CommitBatchState {
            ws,
            stats,
            time_range,
            ..
        } = batch;
        drop(ws);
        self.fold_replay_stats(&stats);
        if let Some(range) = time_range {
            if check_min_change && self.would_lower_minimum(*range.start()) {
                self.before_minimum_change()?;
            }
            self.extend_in_order_time_range(*range.start(), *range.end());
        }
        Ok(())
    }

    /// Apply all committed metadata and in-order sample operations belonging to
    /// stripe `s` under a SINGLE `SeriesStripe[s].write()` acquisition (Rank 6),
    /// collecting any accepted OOO samples (with staleness markers already typed)
    /// into `ooo_out`. Caller must hold `epoch_gate.read()` (Rank 3) and own the
    /// active commit ticket for stripe `s`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_stripe_commit_items(
        &self,
        s: usize,
        items: &mut [StripeCommitItem],
        batch: &mut CommitBatchState<'_>,
        epoch: u64,
        newest_view_epoch: u64,
        min_valid_time: i64,
        built_gc_cutoff: Option<i64>,
        bounds: Option<&Bounds>,
        ooo_out: &mut Vec<(u32, SlotId, WalSample)>,
        made_newly_visible: &mut bool,
        mut on_drop: Option<CommitDropFn<'_>>,
    ) -> Result<()> {
        let handle = &self.stripes[s];
        let options = batch.options;
        // Declare before `stripe_guard` so any freed Hazard-3 payloads drop
        // strictly outside `SeriesStripe[s].write()`.
        let mut deferred_gc_garbage = Truncated::default();
        let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
        let stripe = &mut *stripe_guard;
        let gc_mint = self.active_gc_mint_for_stripe(stripe);
        for item in items.iter_mut() {
            match item {
                StripeCommitItem::Metadata { slot, entry } => {
                    batch.ws.ws.check()?;
                    let Some(entry) = entry.take() else {
                        continue;
                    };
                    let Some(local) =
                        self.resolve_local_in_stripe(stripe, s, entry.reference, slot.local())
                    else {
                        continue;
                    };
                    stripe.series[local].apply_metadata(
                        entry.metric_type,
                        entry.unit,
                        entry.help,
                        &mut batch.ws.ws,
                    )?;
                }
                StripeCommitItem::Sample {
                    slot,
                    entry,
                    synthetic_st_zero,
                    seq,
                } => {
                    let Some(mut entry) = entry.take() else {
                        continue;
                    };
                    let Some(bounds) = bounds else {
                        continue;
                    };
                    let Some(local) =
                        self.resolve_local_in_stripe(stripe, s, entry.reference, slot.local())
                    else {
                        return Err(series_not_found().into());
                    };
                    let local_u32 = local as u32;
                    // Hazard 3: one-shot per-series truncation before checking,
                    // typing staleness markers, or updating histogram seeds on
                    // an unvisited stripe while unlocked GC is in progress.
                    if let Some(mint) = gc_mint
                        && stripe.series[local].truncated_to < mint
                    {
                        self.truncate_single_series_in_stripe(
                            handle,
                            stripe,
                            local,
                            mint,
                            options,
                            &mut batch.ws.ws,
                            &mut deferred_gc_garbage,
                        )?;
                    }
                    if *synthetic_st_zero {
                        if matches!(
                            Self::check_in_stripe(stripe, local, &entry.sample, bounds),
                            Ok(Placement::InOrder)
                        ) {
                            Self::before_change_in_stripe(
                                handle,
                                stripe,
                                local,
                                epoch,
                                newest_view_epoch,
                                min_valid_time,
                                built_gc_cutoff,
                                options,
                                &mut batch.ws.ws,
                            )?;
                            let timestamp = entry.sample.timestamp;
                            let series = &mut stripe.series[local];
                            let was_ready = series.is_mmap_ready();
                            series.apply_sample(
                                entry.sample,
                                false,
                                &mut batch.ws.ws,
                                &mut batch.stats,
                                &mut batch.time_range,
                                &mut batch.ooo_range,
                            )?;
                            let now_ready = series.is_mmap_ready();
                            stripe.update_mmap_ready(was_ready, now_ready);
                            let in_order_max = Self::in_order_max(&stripe.series[local]);
                            let in_order_min = Self::in_order_min(&stripe.series[local]);
                            stripe.newest[local] = in_order_max;
                            if !stripe.empty_candidates.is_empty()
                                && stripe.empty_candidates.contains(&local_u32)
                                && in_order_min.is_some()
                            {
                                stripe.empty_candidates.remove(&local_u32);
                            }
                            if let Some(cached) = &mut stripe.actual_in_order_min
                                && cached.is_none_or(|min| timestamp < min)
                                && let Some(series_min) = in_order_min
                            {
                                *cached =
                                    Some(cached.map_or(series_min, |min| min.min(series_min)));
                            }
                            stripe.mark_dirty(local_u32);
                            if !stripe.visible[local].load(Ordering::Relaxed) {
                                *made_newly_visible = true;
                            }
                        }
                        continue;
                    }
                    let typed_check = if let SampleValue::Float(value) = entry.sample.value
                        && value.to_bits() == crate::histogram_common::STALE_NAN
                    {
                        Some(Sample {
                            timestamp: entry.sample.timestamp,
                            start_timestamp: entry.sample.start_timestamp,
                            value: stripe.series[local].typed_stale_marker(value, true),
                        })
                    } else {
                        None
                    };
                    let sample_for_check = typed_check.as_ref().unwrap_or(&entry.sample);
                    match Self::check_in_stripe(stripe, local, sample_for_check, bounds) {
                        Ok(Placement::InOrder) => {
                            Self::before_change_in_stripe(
                                handle,
                                stripe,
                                local,
                                epoch,
                                newest_view_epoch,
                                min_valid_time,
                                built_gc_cutoff,
                                options,
                                &mut batch.ws.ws,
                            )?;
                            let timestamp = entry.sample.timestamp;
                            let series = &mut stripe.series[local];
                            let was_ready = series.is_mmap_ready();
                            series.apply_sample(
                                entry.sample,
                                false,
                                &mut batch.ws.ws,
                                &mut batch.stats,
                                &mut batch.time_range,
                                &mut batch.ooo_range,
                            )?;
                            let now_ready = series.is_mmap_ready();
                            stripe.update_mmap_ready(was_ready, now_ready);
                            let in_order_max = Self::in_order_max(&stripe.series[local]);
                            let in_order_min = Self::in_order_min(&stripe.series[local]);
                            stripe.newest[local] = in_order_max;
                            if !stripe.empty_candidates.is_empty()
                                && stripe.empty_candidates.contains(&local_u32)
                                && in_order_min.is_some()
                            {
                                stripe.empty_candidates.remove(&local_u32);
                            }
                            if let Some(cached) = &mut stripe.actual_in_order_min
                                && cached.is_none_or(|min| timestamp < min)
                                && let Some(series_min) = in_order_min
                            {
                                *cached =
                                    Some(cached.map_or(series_min, |min| min.min(series_min)));
                            }
                            stripe.mark_dirty(local_u32);
                            if !stripe.visible[local].load(Ordering::Relaxed) {
                                *made_newly_visible = true;
                            }
                        }
                        Ok(Placement::OutOfOrder) => {
                            if let SampleValue::Float(value) = entry.sample.value
                                && value.to_bits() == crate::histogram_common::STALE_NAN
                            {
                                entry.sample.value =
                                    stripe.series[local].typed_stale_marker(value, false);
                            }
                            ooo_out.push((*seq, SlotId::new_unchecked(s, local), entry));
                        }
                        Ok(Placement::Duplicate) => {
                            if let Some(cb) = on_drop.as_deref_mut() {
                                cb(
                                    entry.reference,
                                    &stripe.series[local].labels,
                                    CommitDropKind::SameValue,
                                );
                            }
                        }
                        Err(error) => {
                            if let Some(cb) = on_drop.as_deref_mut() {
                                let kind = match error.kind() {
                                    ErrorKind::DuplicateSampleForTimestamp => {
                                        Some(CommitDropKind::DifferentValue)
                                    }
                                    ErrorKind::OutOfOrderSample => Some(CommitDropKind::OutOfOrder),
                                    ErrorKind::OutOfBounds => Some(CommitDropKind::OutOfBounds),
                                    ErrorKind::TooOldSample => Some(CommitDropKind::TooOld),
                                    _ => None,
                                };
                                if let Some(kind) = kind {
                                    cb(entry.reference, &stripe.series[local].labels, kind);
                                }
                            }
                        }
                    }
                }
            }
        }
        handle
            .mmap_ready
            .store(stripe.mmap_ready, Ordering::Release);
        handle
            .has_empty_candidates
            .store(!stripe.empty_candidates.is_empty(), Ordering::Release);
        drop(stripe_guard);
        drop(deferred_gc_garbage);
        Ok(())
    }

    /// Record total metadata entries applied by a commit (Rank-free atomic + view invalidation).
    pub(crate) fn record_metadata_commit(&self, count: u64) -> Result<()> {
        if count > 0 {
            let ws = WorkspaceScope::new(&self.workspace_used, self.options_for_encoding());
            ws.ws.check()?;
            self.stat_metadata.fetch_add(count, Ordering::Relaxed);
            self.invalidate_view();
        }
        Ok(())
    }

    /// Check an exemplar like Go `ValidateExemplar` for an already-locked stripe slot.
    /// Lock order: Rank 6 (`SeriesStripe.read()`) -> Rank 10 (`exemplar_mtx`).
    pub(crate) fn check_exemplar_in_stripe(
        &self,
        stripe: &SeriesStripe,
        local: usize,
        exemplar: &WalExemplar,
        has_timestamp: bool,
    ) -> Result<()> {
        let ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
        ex.store
            .validate(&stripe.series[local].labels, exemplar, has_timestamp)
    }

    /// Check whether metadata differs from committed metadata for an already-locked stripe slot.
    #[inline]
    pub(crate) fn metadata_changed_in_stripe(
        stripe: &SeriesStripe,
        local: usize,
        metadata: &crate::WalMetadata,
    ) -> bool {
        stripe.series[local]
            .metadata
            .as_deref()
            .is_none_or(|(kind, unit, help)| {
                (*kind, unit.as_str(), help.as_str())
                    != (metadata.metric_type, &*metadata.unit, &*metadata.help)
            })
    }

    /// Apply committed exemplars, obeying strict lock order:
    /// 1) Per touched stripe (ascending Rank 6): `before_change` + clone `LabelSet`.
    /// 2) Rank 10 (`exemplar_mtx`): add exemplars + invalidate cache.
    /// 3) Per accepted stripe (ascending Rank 6): update `last_exemplar_timestamp` & `any_minimum_sensitive`.
    pub(crate) fn apply_exemplars(
        &self,
        exemplars: Vec<WalExemplar>,
        has_timestamps: &[bool],
    ) -> Result<()> {
        debug_assert_eq!(exemplars.len(), has_timestamps.len());
        if exemplars.is_empty() {
            return Ok(());
        }
        let epoch = self.ensure_mutating_epoch();
        let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let built_gc_cutoff = self
            .current_built_gc_cutoff()
            .or_else(|| self.current_gc_cutoff());
        let options = self.options_for_encoding();

        // Resolve slots (Cycle-breaker (a): RefStripe dropped before SeriesStripe).
        let mut resolved: Vec<Option<SlotId>> = Vec::with_capacity(exemplars.len());
        let mut by_stripe: Vec<(usize, usize)> = Vec::with_capacity(exemplars.len());
        for (idx, ex) in exemplars.iter().enumerate() {
            let slot = self.position(ex.reference);
            if let Some(slot) = slot {
                by_stripe.push((slot.stripe(), idx));
            }
            resolved.push(slot);
        }
        by_stripe.sort_unstable();

        // Phase 1: Under each touched SeriesStripe[s].write() (ascending Rank 6),
        // preserve views (`before_change`), mark dirty, and clone `LabelSet`.
        let mut labels_by_idx: Vec<Option<(SlotId, LabelSet)>> = vec![None; exemplars.len()];
        let mut made_newly_visible = false;
        let mut deferred_gc_garbage = Truncated::default();
        let mut i = 0;
        while i < by_stripe.len() {
            let s = by_stripe[i].0;
            let handle = &self.stripes[s];
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            let gc_mint = self.active_gc_mint_for_stripe(stripe);
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            while i < by_stripe.len() && by_stripe[i].0 == s {
                let idx = by_stripe[i].1;
                i += 1;
                let hint = resolved[idx].expect("slot");
                let Some(local) =
                    self.resolve_local_in_stripe(stripe, s, exemplars[idx].reference, hint.local())
                else {
                    continue;
                };
                if let Some(mint) = gc_mint
                    && stripe.series[local].truncated_to < mint
                {
                    self.truncate_single_series_in_stripe(
                        handle,
                        stripe,
                        local,
                        mint,
                        options,
                        &mut ws.ws,
                        &mut deferred_gc_garbage,
                    )?;
                }
                Self::before_change_in_stripe(
                    handle,
                    stripe,
                    local,
                    epoch,
                    newest_view_epoch,
                    min_valid_time,
                    built_gc_cutoff,
                    options,
                    &mut ws.ws,
                )?;
                stripe.mark_dirty(local as u32);
                if !stripe.visible[local].load(Ordering::Relaxed) {
                    made_newly_visible = true;
                }
                labels_by_idx[idx] = Some((
                    SlotId::new_unchecked(s, local),
                    Arc::clone(&stripe.series[local].labels),
                ));
            }
        }
        drop(deferred_gc_garbage);

        // Phase 2: Under Rank 10 (`exemplar_mtx`), add exemplars and invalidate cache.
        let mut accepted: Vec<(SlotId, i64)> = Vec::new();
        let total = exemplars.len() as u64;
        {
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            ws.ws.check()?;
            let mut ex_state = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            self.stat_exemplars.fetch_add(total, Ordering::Relaxed);
            for (idx, exemplar) in exemplars.into_iter().enumerate() {
                let has_timestamp = has_timestamps[idx];
                let Some((slot, labels)) = &labels_by_idx[idx] else {
                    continue;
                };
                let timestamp = exemplar.timestamp;
                if ex_state
                    .store
                    .add(labels, exemplar, has_timestamp, &mut ws.ws)?
                {
                    accepted.push((*slot, timestamp));
                }
            }
            ex_state.cached = None;
            ex_state.generation += 1;
        }

        // Phase 3: Update `last_exemplar_timestamp` & `any_minimum_sensitive` per
        // touched stripe (ascending Rank 6, no Rank 10 held).
        if !accepted.is_empty() {
            accepted.sort_unstable_by_key(|(slot, _)| *slot);
            let mut j = 0;
            while j < accepted.len() {
                let s = accepted[j].0.stripe();
                let handle = &self.stripes[s];
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                while j < accepted.len() && accepted[j].0.stripe() == s {
                    let (slot, timestamp) = accepted[j];
                    j += 1;
                    let local = slot.local();
                    if local < stripe.series.len() && stripe.alive[local] {
                        let series = &mut stripe.series[local];
                        series.last_exemplar_timestamp = Some(
                            series
                                .last_exemplar_timestamp
                                .map_or(timestamp, |old| old.max(timestamp)),
                        );
                        stripe.any_minimum_sensitive = true;
                        handle.any_minimum_sensitive.store(true, Ordering::Release);
                        if !stripe.visible[local].load(Ordering::Relaxed) {
                            made_newly_visible = true;
                        }
                    }
                }
            }
        }
        if made_newly_visible {
            self.invalidate_visible();
        }
        // The exemplar count changed even when no target series is left.
        self.invalidate_view();
        Ok(())
    }

    /// Apply accepted out-of-order samples under `wbl_mtx` (Rank 5) + `epoch_gate.read()` (Rank 3).
    /// Lock order: Rank 5 -> Rank 6 (`SeriesStripe.write()`) -> Rank 8 (`chunks_mtx`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_out_of_order_batch(
        &self,
        out_of_order: Vec<(SlotId, WalSample)>,
        chunks_mtx: &Mutex<HeadChunkWriter>,
        last_ooo_ref: &mut Option<u64>,
        store_st: bool,
        epoch: u64,
        newest_view_epoch: u64,
        min_valid_time: i64,
        built_gc_cutoff: Option<i64>,
        made_newly_visible: &mut bool,
        mut on_drop: Option<CommitDropFn<'_>>,
    ) -> Result<(Vec<Vec<u8>>, PendingChunkSync)> {
        let mut records = Vec::new();
        let mut markers: Vec<crate::WalMmapMarker> = Vec::new();
        let mut pending = crate::wal_encode::WblSampleBatch::new(store_st);
        let mut flushed_ooo: Vec<(SlotId, u64, i64, i64, u8, WrittenHeadChunk)> = Vec::new();
        let options = self.options_for_encoding();
        let cap = usize::from(self.out_of_order_cap_max);
        let mut local_stats = ReplayStats {
            min_valid_time,
            ..Default::default()
        };
        let mut local_time_range = None;
        let mut local_ooo_range: Option<RangeInclusive<i64>> = None;
        let mut deferred_gc_garbage = Truncated::default();

        for (hint_slot, entry) in out_of_order {
            let reference = entry.reference;
            let s = hint_slot.stripe();
            let handle = &self.stripes[s];
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let local = self
                .resolve_local_in_stripe(&stripe, s, reference, hint_slot.local())
                .ok_or(ErrorKind::SeriesNotFound)?;
            let slot = SlotId::new_unchecked(s, local);
            let active =
                stripe.series[local].out_of_order.len() - stripe.series[local].ooo_chunk_start;
            let created = active == 0 || active == cap;
            if created {
                let mut refs = Vec::new();
                if active == cap {
                    let runs = Self::encode_active_ooo_series(&stripe.series[local], options)?;
                    let mut chunks = chunks_mtx.lock().unwrap_or_else(PoisonError::into_inner);
                    for run in runs {
                        let written = chunks.write_out_of_order(reference, &run)?;
                        let chunk = written.reference;
                        // Hazard 6: record newly written `chunks_head` file sequence
                        // while holding `chunks_mtx` so unlocked GC never unlinks it.
                        self.record_new_chunk_file(chunk >> 32);
                        flushed_ooo.push((slot, reference, run.0, run.1, run.2, written));
                        *last_ooo_ref = Some(chunk);
                        refs.push(chunk);
                    }
                }
                if !markers.is_empty() {
                    records.push(crate::wal_encode::mmap_markers(&markers));
                    markers.clear();
                }
                pending.flush(&mut records);
                if refs.is_empty() {
                    refs.push(0);
                }
                markers.extend(
                    refs.into_iter()
                        .map(|chunk_reference| crate::WalMmapMarker {
                            reference,
                            chunk_reference,
                        }),
                );
            }
            let duplicate = if created {
                false
            } else {
                let series = &stripe.series[local];
                let active_slice = &series.out_of_order[series.ooo_chunk_start..];
                let offset = active_slice
                    .partition_point(|sample| sample.timestamp < entry.sample.timestamp);
                match active_slice
                    .get(offset)
                    .filter(|sample| sample.timestamp == entry.sample.timestamp)
                {
                    Some(existing) => {
                        if let Some(cb) = on_drop.as_deref_mut() {
                            let kind = if crate::append::same_value(
                                &existing.to_sample().value,
                                &entry.sample.value,
                            ) {
                                CommitDropKind::SameValue
                            } else {
                                CommitDropKind::DifferentValue
                            };
                            cb(reference, &series.labels, kind);
                        }
                        true
                    }
                    None => false,
                }
            };
            if !duplicate {
                pending.push(&entry);
            }
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            if let Some(gc_mint) = self.active_gc_mint_for_stripe(&stripe)
                && stripe.series[local].truncated_to < gc_mint
            {
                self.truncate_single_series_in_stripe(
                    handle,
                    &mut stripe,
                    local,
                    gc_mint,
                    options,
                    &mut ws.ws,
                    &mut deferred_gc_garbage,
                )?;
            }
            Self::before_change_in_stripe(
                handle,
                &mut stripe,
                local,
                epoch,
                newest_view_epoch,
                min_valid_time,
                built_gc_cutoff,
                options,
                &mut ws.ws,
            )?;
            let series = &mut stripe.series[local];
            let was_ready = series.is_mmap_ready();
            series.apply_sample(
                entry.sample,
                true,
                &mut ws.ws,
                &mut local_stats,
                &mut local_time_range,
                &mut local_ooo_range,
            )?;
            let now_ready = series.is_mmap_ready();
            stripe.update_mmap_ready(was_ready, now_ready);
            handle
                .mmap_ready
                .store(stripe.mmap_ready, Ordering::Release);
            if stripe.series[local].has_out_of_order() {
                stripe.mark_ooo(local as u32);
                handle.has_ooo.store(true, Ordering::Release);
                if Self::in_order_min(&stripe.series[local]).is_none()
                    && !self.gc_concurrent_without_in_order.load(Ordering::Relaxed)
                {
                    self.gc_concurrent_without_in_order
                        .store(true, Ordering::Release);
                }
            }
            stripe.mark_dirty(local as u32);
            if !stripe.visible[local].load(Ordering::Relaxed) {
                *made_newly_visible = true;
            }
        }
        drop(deferred_gc_garbage);
        if !markers.is_empty() {
            records.push(crate::wal_encode::mmap_markers(&markers));
            markers.clear();
        }
        pending.flush(&mut records);

        self.fold_replay_stats(&local_stats);
        if let Some(range) = local_ooo_range {
            self.extend_ooo_time_range(*range.start(), *range.end());
        }

        // Flush chunks_head before publishing disk-backed chunks & WBL markers.
        let pending_chunks = {
            let mut chunks = chunks_mtx.lock().unwrap_or_else(PoisonError::into_inner);
            chunks.flush()?;
            chunks.take_pending_sync()
        };
        if !flushed_ooo.is_empty() {
            self.commit_flushed_out_of_order_slots(flushed_ooo, made_newly_visible)?;
        }
        Ok((records, pending_chunks))
    }

    /// Whether exemplar storage is enabled; disabled storage drops exemplars
    /// before logging them, like Go's no-op exemplar storage.
    #[inline]
    pub(crate) fn exemplars_enabled(&self) -> bool {
        self.max_exemplars.load(Ordering::Acquire) > 0
    }

    pub(crate) fn set_exemplar_out_of_order_window(&self, window: i64) {
        let window = window.max(0);
        {
            let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
            bounds.options.exemplar_out_of_order_window_ms = window;
        }
        self.exemplar
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .store
            .set_window(window);
    }

    pub(crate) fn prepare_max_exemplars(
        &self,
        max_exemplars: usize,
    ) -> Result<crate::exemplar::PreparedResize> {
        let ws = WorkspaceScope::new(&self.workspace_used, self.options_for_encoding());
        self.exemplar
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .store
            .prepare_resize(max_exemplars, &ws.ws)
    }

    pub(crate) fn apply_max_exemplars(
        &self,
        max_exemplars: usize,
        prepared: crate::exemplar::PreparedResize,
    ) {
        {
            let mut ws = WorkspaceScope::new(&self.workspace_used, self.options_for_encoding());
            let mut ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            ex.store.apply_resize(prepared, &mut ws.ws);
            ex.cached = None;
            ex.generation += 1;
        }
        {
            let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
            bounds.options.max_exemplars = max_exemplars;
        }
        self.max_exemplars.store(max_exemplars, Ordering::Release);
        self.invalidate_view();
    }

    /// Preserve live views' current encoding for series with active OOO samples
    /// before switching float encoding. Caller must hold `epoch_gate.write()`.
    pub(crate) fn prepare_float_chunk_encoding(
        &self,
        encoding: FloatChunkEncoding,
    ) -> Result<Option<Vec<SlotId>>> {
        if decode_float_encoding(self.float_encoding.load(Ordering::Acquire)) == encoding {
            return Ok(None);
        }
        let epoch = self.ensure_mutating_epoch();
        let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let built_gc_cutoff = self
            .current_built_gc_cutoff()
            .or_else(|| self.current_gc_cutoff());
        let options = self.options_for_encoding();
        let mut affected = Vec::new();
        for (s, handle) in self.stripes.iter().enumerate() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            if stripe.ooo_series.is_empty() {
                continue;
            }
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            let ooo_len = stripe.ooo_series.len();
            for pos in 0..ooo_len {
                let local = stripe.ooo_series[pos] as usize;
                if stripe.alive[local] && !stripe.series[local].out_of_order.is_empty() {
                    Self::before_change_in_stripe(
                        handle,
                        &mut stripe,
                        local,
                        epoch,
                        newest_view_epoch,
                        min_valid_time,
                        built_gc_cutoff,
                        options,
                        &mut ws.ws,
                    )?;
                    affected.push(SlotId::new_unchecked(s, local));
                }
            }
        }
        Ok(Some(affected))
    }

    pub(crate) fn apply_float_chunk_encoding(
        &self,
        encoding: FloatChunkEncoding,
        affected: Option<Vec<SlotId>>,
    ) {
        let Some(affected) = affected else {
            return;
        };
        {
            let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
            bounds.options.float_chunk_encoding = encoding;
        }
        self.float_encoding
            .store(encode_float_encoding(encoding), Ordering::Release);
        let mut invalidate_vis = false;
        let mut i = 0;
        while i < affected.len() {
            let s = affected[i].stripe();
            let mut stripe = self.stripes[s]
                .data
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            while i < affected.len() && affected[i].stripe() == s {
                let local = affected[i].local();
                i += 1;
                stripe.mark_dirty(local as u32);
                if !stripe.visible[local].load(Ordering::Relaxed) {
                    invalidate_vis = true;
                }
            }
        }
        if invalidate_vis {
            self.invalidate_visible();
        }
        self.invalidate_view();
    }

    // Whether changing the head minimum can change this series' published form:
    // tombstones are truncated before it, exemplar-only series are kept at
    // or after it, and restored snapshot head chunks clamp to `min_valid_time`.
    fn affected_by_minimum(series: &PendingSeries) -> bool {
        !series.tombstones.is_empty()
            || series.last_exemplar_timestamp.is_some()
            || series.snapshot_head.is_some()
    }

    /// Return `(min_valid_time, gc_cutoff)` when `built_min` and
    /// `built_gc_cutoff` already match the current head range (lock-free!).
    #[inline]
    pub(crate) fn synced_minimum(&self) -> Option<(i64, Option<i64>)> {
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let min_time = self
            .has_time_range
            .load(Ordering::Acquire)
            .then(|| self.head_min.load(Ordering::Acquire).max(min_valid_time));
        let gc_cutoff = min_time.and_then(|_| self.current_gc_cutoff());
        (min_time == self.current_built_min() && gc_cutoff == self.current_built_gc_cutoff())
            .then_some((min_valid_time, gc_cutoff))
    }

    pub(crate) fn sync_minimum(&self) -> (i64, Option<RangeInclusive<i64>>, Option<i64>) {
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let time_range = self.has_time_range.load(Ordering::Acquire).then(|| {
            let start = self.head_min.load(Ordering::Acquire).max(min_valid_time);
            let end = self.head_max.load(Ordering::Acquire);
            start..=end
        });
        let min_time = time_range.as_ref().map(|range| *range.start());
        let gc_cutoff = time_range.as_ref().and_then(|_| self.current_gc_cutoff());
        if min_time != self.current_built_min() || gc_cutoff != self.current_built_gc_cutoff() {
            for handle in self.stripes.iter() {
                if !handle.any_minimum_sensitive.load(Ordering::Acquire) {
                    continue;
                }
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                if !stripe.any_minimum_sensitive {
                    handle.any_minimum_sensitive.store(false, Ordering::Release);
                    continue;
                }
                let mut any_sensitive = false;
                for local in 0..stripe.series.len() {
                    if stripe.alive[local] && Self::affected_by_minimum(&stripe.series[local]) {
                        any_sensitive = true;
                        stripe.mark_dirty(local as u32);
                    }
                }
                stripe.any_minimum_sensitive = any_sensitive;
                handle
                    .any_minimum_sensitive
                    .store(any_sensitive, Ordering::Release);
            }
            {
                let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
                bounds.built_min = min_time;
                bounds.built_gc_cutoff = gc_cutoff;
            }
            self.set_built_cutoffs(min_time, gc_cutoff);
            self.invalidate_visible();
        }
        (min_valid_time, time_range, gc_cutoff)
    }

    /// The series created since the last merge into the label order, to merge
    /// them without the lock. None if there are none.
    pub(crate) fn label_order(&self) -> Option<LabelOrder> {
        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .label_order()
    }

    /// Use the label order merged from [`Self::label_order`], unless the
    /// order changed since. Series created since stay for the next merge.
    pub(crate) fn apply_label_order(&self, order: MergedOrder) {
        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .apply_label_order(order);
    }

    // Whether `finish_series` publishes a series, without building it.
    fn publishes(series: &PendingSeries, min_valid_time: i64, min_time: i64) -> bool {
        !series.deleted
            && (series.last_in_order.is_some()
                || !series.chunks.is_empty()
                || !series.out_of_order.is_empty()
                || series
                    .snapshot_head
                    .as_ref()
                    .is_some_and(|head| head.max_time >= min_valid_time)
                || series
                    .last_exemplar_timestamp
                    .is_some_and(|timestamp| timestamp >= min_time))
    }

    // Hazard 1: whether `finish_series` would publish `series` after clamping
    // in-order data `< gc_mint` on an unvisited stripe while unlocked
    // `truncate_memory(gc_mint)` is in flight.
    fn publishes_at(series: &PendingSeries, gc_mint: i64, min_time: i64) -> bool {
        !series.deleted
            && (Self::in_order_max(series).is_some_and(|max| max >= gc_mint)
                || !series.out_of_order.is_empty()
                || series.chunks.iter().any(|chunk| chunk.out_of_order)
                || series
                    .last_exemplar_timestamp
                    .is_some_and(|timestamp| timestamp >= min_time))
    }

    // Effective tombstone cutoff for a live series: the actual GC cutoff,
    // lowered to the oldest surviving OOO timestamp when OOO data is present.
    fn series_tombstone_cutoff(series: &PendingSeries, cutoff: i64) -> i64 {
        let ooo_min = series
            .out_of_order
            .iter()
            .map(|sample| sample.timestamp)
            .chain(
                series
                    .chunks
                    .iter()
                    .filter(|chunk| chunk.out_of_order)
                    .map(|chunk| chunk.chunk.min_time),
            )
            .min();
        ooo_min.map_or(cutoff, |ooo| cutoff.min(ooo))
    }

    // The current published form of one series inside an already-locked stripe.
    fn build_current_in_stripe(
        stripe: &mut SeriesStripe,
        local: usize,
        min_valid_time: i64,
        gc_cutoff: Option<i64>,
        options: &ReplayOptions,
        workspace_used: usize,
    ) -> Result<Option<crate::head::BuiltSeries>> {
        if stripe.is_dirty[local] || stripe.cache[local].is_none() {
            let mut workspace = Workspace {
                options: Cow::Borrowed(options),
                used: workspace_used,
            };
            let pending = &stripe.series[local];
            let mut previous = stripe.cache[local].take().flatten();
            let refreshed = previous
                .as_mut()
                .is_some_and(|finished| refresh(finished, pending));
            let finished = match refreshed {
                true => previous,
                false => {
                    let tombstone_cutoff = gc_cutoff.map_or(i64::MAX, |cutoff| {
                        Self::series_tombstone_cutoff(pending, cutoff)
                    });
                    let exemplar_cutoff = gc_cutoff.unwrap_or(i64::MAX);
                    finish_series(
                        pending.publication_copy(),
                        &mut workspace,
                        min_valid_time,
                        tombstone_cutoff,
                        exemplar_cutoff,
                    )?
                }
            };
            stripe.cache[local] = Some(finished);
            stripe.is_dirty[local] = false;
        }
        Ok(stripe.cache[local]
            .as_ref()
            .and_then(Option::as_ref)
            .map(|finished| {
                (
                    Arc::clone(&finished.series),
                    finished.samples,
                    finished.chunks,
                )
            }))
    }

    // The current published form of one series, built at most once per change.
    fn build_current(&self, slot: SlotId) -> Result<Option<crate::head::BuiltSeries>> {
        let (min_valid_time, _, gc_cutoff) = self.sync_minimum();
        let options = self.options_for_encoding();
        let workspace_used = self.workspace_used();
        let mut stripe = self.stripes[slot.stripe()]
            .data
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        Self::build_current_in_stripe(
            &mut stripe,
            slot.local(),
            min_valid_time,
            gc_cutoff,
            options,
            workspace_used,
        )
    }

    /// Preserve a series' pre-change version into `stripe.kept` when a live
    /// view can still observe `stripe.changed[local]`. Caller holds
    /// `handle.data.write()` (Rank 6); acquires NO other locks.
    #[allow(clippy::too_many_arguments)]
    fn before_change_in_stripe(
        handle: &SeriesStripeHandle,
        stripe: &mut SeriesStripe,
        local: usize,
        epoch: u64,
        newest_view_epoch: u64,
        min_valid_time: i64,
        gc_cutoff: Option<i64>,
        options: &ReplayOptions,
        workspace: &mut Workspace<'_>,
    ) -> Result<()> {
        let changed = stripe.changed[local];
        if changed == epoch {
            return Ok(());
        }
        if newest_view_epoch >= changed
            && let Some(built) = Self::build_current_in_stripe(
                stripe,
                local,
                min_valid_time,
                gc_cutoff,
                options,
                workspace.used,
            )?
        {
            stripe
                .kept
                .entry(local as u32)
                .or_default()
                .push((changed, epoch, built));
            handle.has_kept.store(true, Ordering::Release);
        }
        stripe.changed[local] = epoch;
        Ok(())
    }

    /// Per-stripe read-first series lookup for [`ViewSource::series`]: locks
    /// ONLY `SeriesStripe[slot.stripe()]` (read first, write only for in-place
    /// float refresh). Never acquires global locks.
    pub(crate) fn prepare_series_for_view(
        &self,
        slot: SlotId,
        epoch: u64,
        view_min_valid: i64,
        view_gc_cutoff: Option<i64>,
        gc_active_mint: Option<i64>,
    ) -> Result<Option<PreparedSeries>> {
        if self.is_closed() {
            return Ok(None);
        }
        let s = slot.stripe();
        let local = slot.local();
        let handle = &self.stripes[s];
        let cache_synced = self.synced_minimum() == Some((view_min_valid, view_gc_cutoff));
        // Fast path: shared read lock on this single stripe.
        let need_write = {
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if self.is_closed() {
                return Ok(None);
            }
            if stripe
                .changed
                .get(local)
                .is_some_and(|&changed| epoch >= changed)
            {
                let pending = &stripe.series[local];
                // Hazard 1: mid-GC views reading an unvisited stripe bypass
                // `stripe.cache` and clamp `< gc_mint` off-lock (zero condvar wait).
                let clamp_min_valid = gc_active_mint
                    .filter(|&mint| stripe.truncated_to < mint && pending.truncated_to < mint);
                let cache_valid = clamp_min_valid.is_none()
                    && (cache_synced || !Self::affected_by_minimum(pending));
                if cache_valid
                    && !stripe.is_dirty[local]
                    && let Some(cached) = &stripe.cache[local]
                {
                    return cached
                        .as_ref()
                        .map(|finished| {
                            Some(PreparedSeries::Ready((
                                Arc::clone(&finished.series),
                                finished.samples,
                                finished.chunks,
                            )))
                        })
                        .ok_or_else(|| {
                            ErrorKind::InvalidData("a view's series is not published").into()
                        });
                }
                if clamp_min_valid.is_none()
                    && cache_synced
                    && matches!(stripe.cache[local], Some(Some(_)))
                {
                    true
                } else {
                    let tombstone_cutoff = view_gc_cutoff.map_or(i64::MAX, |cutoff| {
                        Self::series_tombstone_cutoff(pending, cutoff)
                    });
                    let exemplar_cutoff = view_gc_cutoff.unwrap_or(i64::MAX);
                    return Ok(Some(PreparedSeries::Build(Box::new(SeriesBuildTask {
                        meta: SeriesBuildMeta {
                            position: slot,
                            changed: stripe.changed[local],
                            cache_generation: self.cache_generation.load(Ordering::Acquire),
                            built_min: self.current_built_min(),
                            built_gc_cutoff: self.current_built_gc_cutoff(),
                            cacheable: cache_synced && clamp_min_valid.is_none(),
                        },
                        min_valid_time: view_min_valid,
                        tombstone_cutoff,
                        exemplar_cutoff,
                        clamp_min_valid,
                        pending: pending.publication_copy(),
                    }))));
                }
            } else {
                return stripe
                    .kept_at(slot.local_u32(), epoch)
                    .map(|built| Some(PreparedSeries::Ready(built)))
                    .ok_or_else(|| {
                        ErrorKind::InvalidData("a view's series version was not kept").into()
                    });
            }
        };
        debug_assert!(need_write);
        let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
        let stripe = &mut *stripe_guard;
        if self.is_closed() {
            return Ok(None);
        }
        if stripe
            .changed
            .get(local)
            .is_some_and(|&changed| epoch >= changed)
        {
            let pending = &stripe.series[local];
            let clamp_min_valid = gc_active_mint
                .filter(|&mint| stripe.truncated_to < mint && pending.truncated_to < mint);
            if clamp_min_valid.is_none()
                && !stripe.is_dirty[local]
                && let Some(cached) = &stripe.cache[local]
            {
                return cached
                    .as_ref()
                    .map(|finished| {
                        Some(PreparedSeries::Ready((
                            Arc::clone(&finished.series),
                            finished.samples,
                            finished.chunks,
                        )))
                    })
                    .ok_or_else(|| {
                        ErrorKind::InvalidData("a view's series is not published").into()
                    });
            }
            if clamp_min_valid.is_none()
                && let Some(Some(finished)) = &mut stripe.cache[local]
                && refresh(finished, pending)
            {
                let built = (
                    Arc::clone(&finished.series),
                    finished.samples,
                    finished.chunks,
                );
                stripe.is_dirty[local] = false;
                return Ok(Some(PreparedSeries::Ready(built)));
            }
            let tombstone_cutoff = view_gc_cutoff.map_or(i64::MAX, |cutoff| {
                Self::series_tombstone_cutoff(pending, cutoff)
            });
            let exemplar_cutoff = view_gc_cutoff.unwrap_or(i64::MAX);
            return Ok(Some(PreparedSeries::Build(Box::new(SeriesBuildTask {
                meta: SeriesBuildMeta {
                    position: slot,
                    changed: stripe.changed[local],
                    cache_generation: self.cache_generation.load(Ordering::Acquire),
                    built_min: self.current_built_min(),
                    built_gc_cutoff: self.current_built_gc_cutoff(),
                    cacheable: clamp_min_valid.is_none()
                        && self.synced_minimum() == Some((view_min_valid, view_gc_cutoff)),
                },
                min_valid_time: view_min_valid,
                tombstone_cutoff,
                exemplar_cutoff,
                clamp_min_valid,
                pending: pending.publication_copy(),
            }))));
        }
        stripe
            .kept_at(slot.local_u32(), epoch)
            .map(|built| Some(PreparedSeries::Ready(built)))
            .ok_or_else(|| ErrorKind::InvalidData("a view's series version was not kept").into())
    }

    /// Install a series finished outside the stripe lock into `stripe.cache`
    /// under `SeriesStripe[s].write()` (Rank 6) if its state has not moved.
    pub(crate) fn install_built_series(
        &self,
        task: BuiltSeriesTask,
        epoch: u64,
    ) -> (crate::head::BuiltSeries, Option<Finished>) {
        if self.is_closed() || !task.meta.cacheable {
            return (task.into_built(), None);
        }
        let meta = task.meta;
        let finished = task.finished;
        let slot = meta.position;
        let handle = &self.stripes[slot.stripe()];
        let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
        if self.is_closed() {
            return ((finished.series, finished.samples, finished.chunks), None);
        }
        let local = slot.local();
        let still_current = self.cache_generation.load(Ordering::Acquire) == meta.cache_generation
            && self.current_built_min() == meta.built_min
            && self.current_built_gc_cutoff() == meta.built_gc_cutoff
            && stripe.changed.get(local) == Some(&meta.changed);
        if still_current {
            if stripe.is_dirty[local] || stripe.cache[local].is_none() {
                let built = (
                    Arc::clone(&finished.series),
                    finished.samples,
                    finished.chunks,
                );
                let replaced = stripe.cache[local].replace(Some(finished)).flatten();
                stripe.is_dirty[local] = false;
                return (built, replaced);
            }
            if let Some(Some(existing)) = &stripe.cache[local] {
                let built = (
                    Arc::clone(&existing.series),
                    existing.samples,
                    existing.chunks,
                );
                return (built, Some(finished));
            }
        }
        if let Some(kept) = stripe.kept_at(slot.local_u32(), epoch) {
            return (kept, Some(finished));
        }
        ((finished.series, finished.samples, finished.chunks), None)
    }

    /// The series at `slot` as of a view's `epoch` (used by `fill_views` and tests).
    pub(crate) fn series_at(&self, slot: SlotId, epoch: u64) -> Result<crate::head::BuiltSeries> {
        let s = slot.stripe();
        let local = slot.local();
        let is_current = {
            let stripe = self.stripes[s]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if stripe
                .changed
                .get(local)
                .is_some_and(|&changed| epoch >= changed)
            {
                true
            } else {
                return stripe.kept_at(slot.local_u32(), epoch).ok_or_else(|| {
                    ErrorKind::InvalidData("a view's series version was not kept").into()
                });
            }
        };
        debug_assert!(is_current);
        self.build_current(slot)?
            .ok_or_else(|| ErrorKind::InvalidData("a view's series is not published").into())
    }

    /// Before the effective head minimum decreases: live views keep the current
    /// state of any series whose publication depends on that minimum, and cached
    /// views are dropped so the next view sees the new range.
    ///
    /// Lock order: Rank 3 (`epoch_gate.read()` or `.write()`) -> Rank 6
    /// (`SeriesStripe[s].write()` ascending) -> Rank 11 (`view_mtx`, never nested
    /// with Rank 6).
    pub(crate) fn before_minimum_change(&self) -> Result<()> {
        let epoch = self.ensure_mutating_epoch();
        self.invalidate_visible();
        let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
        if newest_view_epoch == 0 {
            return Ok(());
        }
        if !self
            .stripes
            .iter()
            .any(|handle| handle.any_minimum_sensitive.load(Ordering::Acquire))
        {
            return Ok(());
        }
        {
            let view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if view.minimum_preserved_epoch == epoch {
                return Ok(());
            }
        }
        record_minimum_preservation_scan();
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let built_gc_cutoff = self
            .current_built_gc_cutoff()
            .or_else(|| self.current_gc_cutoff());
        let options = self.options_for_encoding();
        for handle in self.stripes.iter() {
            if !handle.any_minimum_sensitive.load(Ordering::Acquire) {
                continue;
            }
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            if !stripe.any_minimum_sensitive {
                handle.any_minimum_sensitive.store(false, Ordering::Release);
                continue;
            }
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            let len = stripe.series.len();
            let mut any_sensitive = false;
            for local in 0..len {
                if stripe.alive[local] && Self::affected_by_minimum(&stripe.series[local]) {
                    any_sensitive = true;
                    Self::before_change_in_stripe(
                        handle,
                        &mut stripe,
                        local,
                        epoch,
                        newest_view_epoch,
                        min_valid_time,
                        built_gc_cutoff,
                        options,
                        &mut ws.ws,
                    )?;
                }
            }
            stripe.any_minimum_sensitive = any_sensitive;
            handle
                .any_minimum_sensitive
                .store(any_sensitive, Ordering::Release);
        }
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.minimum_preserved_epoch = view.minimum_preserved_epoch.max(epoch);
        }
        Ok(())
    }

    /// Block until all in-flight off-lock `Db::view()` / compaction scans have
    /// registered their `LazyCells`. Used before operations that renumber or
    /// wipe slots (`reclaim`, `clear_empty_head`, `fill_views`) under
    /// `epoch_gate.write()` (Rank 3) with NO Rank 4..16 locks held.
    pub(crate) fn wait_for_view_scans(&self) {
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        while !view.pending_scan_epochs.is_empty() {
            view = self
                .view_scan_cv
                .wait(view)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Block outside `epoch_gate.write()` (under `gc_mtx` only) until every
    /// in-flight view/compaction scan started before `cutoff_epoch` has
    /// finished scanning `order.sorted`, so `order.prune_dead_refs` never
    /// removes an `OrderEntry` still needed by a pre-GC scan while never
    /// starving on newer views (`epoch >= cutoff_epoch`) or stalling writers!
    pub(crate) fn wait_for_view_scans_before(&self, cutoff_epoch: u64) {
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        while view.pending_scan_epochs.iter().any(|&e| e < cutoff_epoch) {
            view = self
                .view_scan_cv
                .wait(view)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn finish_pending_scan(view: &mut ViewState, view_epoch: u64, cv: &Condvar) {
        if let Some(pos) = view
            .pending_scan_epochs
            .iter()
            .position(|&e| e == view_epoch)
        {
            view.pending_scan_epochs.swap_remove(pos);
        }
        cv.notify_all();
    }

    /// Phase 1 of `Db::view()`, called under `epoch_gate.write()` (~2 µs):
    /// fences commits, syncs minimum if needed, snapshots bounds/stats/exemplars,
    /// registers `view_epoch`, and returns either:
    /// - `PreparedView::Ready` (cache hit — zero stripe scan!),
    /// - `PreparedView::Pending` (cached positions, pending exemplars), or
    /// - `PreparedView::NeedsScan` (caller drops `epoch_gate.write()` immediately
    ///   and calls [`Self::complete_view_scan`] off-lock!).
    pub(crate) fn prepare_view_fenced(
        &self,
        source: impl FnOnce(u64, i64, Option<i64>, Option<i64>) -> Arc<dyn crate::head::SeriesSource>,
    ) -> Result<PreparedView> {
        // Fast check under `view_mtx` before doing any work.
        if let Some(view) = self.current_view() {
            return Ok(PreparedView::Ready(view));
        }
        let gc_active_mint = self.active_gc_mint();
        let (min_valid_time, time_range, gc_cutoff) = self.sync_minimum();
        let exemplars = {
            let mut ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            match &ex.cached {
                Some(cached) => PendingViewExemplars::Ready(Arc::clone(cached)),
                None => match ex.store.prepare_collect()? {
                    crate::exemplar::PreparedExemplars::Ready(cached) => {
                        ex.cached = Some(Arc::clone(&cached));
                        PendingViewExemplars::Ready(cached)
                    }
                    crate::exemplar::PreparedExemplars::Pending(task) => {
                        PendingViewExemplars::Build {
                            task,
                            exemplar_generation: ex.generation,
                        }
                    }
                },
            }
        };
        let (stats, orphan_tombstones, options_snapshot) = {
            let bounds = self.bounds.read().unwrap_or_else(PoisonError::into_inner);
            let mut stats = self.snapshot_stats_locked(&bounds);
            stats.samples = 0;
            stats.head_chunks = 0;
            let orphan_tombstones = bounds
                .orphan_tombstones
                .iter()
                .map(|(_, set)| set.as_slice().len() as u64)
                .sum();
            (stats, orphan_tombstones, bounds.options.clone())
        };
        let workspace_used = self.workspace_used();
        let out_of_order_time_range = self.out_of_order_range().map(|(lo, hi)| lo..=hi);
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        if view.closed {
            return Err(ErrorKind::Closed.into());
        }
        if let Some(existing) = view.last_view.upgrade() {
            return Ok(PreparedView::Ready(existing));
        }
        let view_epoch = view.epoch;
        let visible_generation = view.visible_generation;
        let view_generation = view.view_generation;
        let cached_visible = view.visible_positions.clone();
        *view.views.entry(view_epoch).or_insert(0) += 1;
        view.bump = true;
        self.bump_needed.store(true, Ordering::Release);
        self.has_last_view.store(true, Ordering::Release);
        self.newest_view_epoch.store(
            *view.views.keys().next_back().unwrap_or(&0),
            Ordering::Release,
        );
        if let Some((positions, index)) = cached_visible {
            let mut stats = stats;
            stats.series = positions.len();
            let cells = Arc::new(crate::head::LazyCells::new(
                view_epoch,
                Arc::clone(&positions),
            ));
            view.view_cells.retain(|c| c.strong_count() > 0);
            view.view_cells.push(Arc::downgrade(&cells));
            let series = crate::head::SeriesSet::lazy(
                source(view_epoch, min_valid_time, gc_cutoff, gc_active_mint),
                cells,
            );
            match exemplars {
                PendingViewExemplars::Ready(exemplars) => {
                    let snapshot = Arc::new(HeadSnapshot {
                        index,
                        series,
                        exemplars,
                        stats,
                        lazy_stats: std::sync::OnceLock::new(),
                        time_range,
                        out_of_order_time_range,
                        sharding: self.sharding,
                        stale_series_drift: self.stale_series_drift,
                        orphan_tombstones,
                    });
                    view.last_view = Arc::downgrade(&snapshot);
                    return Ok(PreparedView::Ready(snapshot));
                }
                exemplars => {
                    return Ok(PreparedView::Pending(Box::new(PendingView {
                        series,
                        positions,
                        index: PendingViewIndex::Ready(index),
                        exemplars,
                        stats,
                        time_range,
                        out_of_order_time_range,
                        sharding: self.sharding,
                        stale_series_drift: self.stale_series_drift,
                        orphan_tombstones,
                        view_generation,
                    })));
                }
            }
        }
        // Cold visibility scan: record `view_epoch` in `pending_scan_epochs` so
        // GC waits (off `epoch_gate.write()`) before pruning `order`, and close
        // / reclaim wait before moving slots or calling `fill_views`.
        view.pending_scan_epochs.push(view_epoch);
        Ok(PreparedView::NeedsScan(Box::new(FencedViewScan {
            view_epoch,
            min_valid_time,
            gc_cutoff,
            gc_active_mint,
            visible_generation,
            view_generation,
            exemplars,
            stats,
            time_range,
            out_of_order_time_range,
            orphan_tombstones,
            options: options_snapshot,
            workspace_used,
        })))
    }

    /// Phase 2 of cold `Db::view()`, called AFTER dropping `epoch_gate.write()`:
    /// merges `order_mtx`, scans `SeriesStripe[0..512]` under `.read()`,
    /// registers `LazyCells` + decrements `pending_scans`, and hands off
    /// `HeadIndex::build` / exemplar build off-lock.
    pub(crate) fn complete_view_scan(
        &self,
        scan: FencedViewScan,
        source: impl FnOnce(u64, i64, Option<i64>, Option<i64>) -> Arc<dyn crate::head::SeriesSource>,
    ) -> Result<PreparedView> {
        struct ScanGuard<'a> {
            head: &'a LiveHead,
            view_epoch: u64,
            scan_active: bool,
            epoch_owned: bool,
        }
        impl Drop for ScanGuard<'_> {
            fn drop(&mut self) {
                if self.scan_active {
                    let mut view = self
                        .head
                        .view
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    LiveHead::finish_pending_scan(
                        &mut view,
                        self.view_epoch,
                        &self.head.view_scan_cv,
                    );
                }
                if self.epoch_owned {
                    drop(self.head.release_view(self.view_epoch));
                }
            }
        }
        let mut guard = ScanGuard {
            head: self,
            view_epoch: scan.view_epoch,
            scan_active: true,
            epoch_owned: true,
        };
        let view_epoch = scan.view_epoch;
        let min_valid_time = scan.min_valid_time;
        let min_time = scan.gc_cutoff.unwrap_or(i64::MAX);
        let gc_active_mint = scan.gc_active_mint;

        // Merge & clone `order.sorted` under `order_mtx` (Rank 14).
        let entries: Vec<OrderEntry> = {
            let mut order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            order.merge_unsorted();
            order.sorted.clone()
        };

        // Scan stripes 0..512 one at a time under `.read()` (Rank 6), skipping
        // completely empty stripes with zero kept versions in ~1 ns. Store the
        // exact visible `reference` per slot so temporarily unpruned dead
        // `OrderEntry` rows sharing a reused `SlotId` are never duplicated.
        let mut stripe_vis: Vec<Vec<Option<u64>>> = Vec::with_capacity(NUM_STRIPES);
        let mut visible_count = 0usize;
        for handle in self.stripes.iter() {
            if handle.live_count.load(Ordering::Acquire) == 0
                && !handle.has_kept.load(Ordering::Acquire)
            {
                stripe_vis.push(Vec::new());
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            let len = stripe.series.len();
            let mut refs = vec![None; len];
            let unvisited_gc = gc_active_mint.filter(|&mint| stripe.truncated_to < mint);
            for local in 0..len {
                let vis_ref = if stripe.changed[local] <= view_epoch {
                    let series = &stripe.series[local];
                    let v = stripe.alive[local]
                        && match unvisited_gc {
                            Some(gc_mint) if series.truncated_to < gc_mint => {
                                Self::publishes_at(series, gc_mint, min_time)
                            }
                            _ => Self::publishes(series, min_valid_time, min_time),
                        };
                    if unvisited_gc.is_none() {
                        stripe.visible[local].store(v, Ordering::Relaxed);
                    }
                    v.then_some(series.reference)
                } else {
                    stripe
                        .kept_at(local as u32, view_epoch)
                        .map(|(kept, _, _)| kept.reference)
                };
                if vis_ref.is_some() {
                    refs[local] = vis_ref;
                    visible_count += 1;
                }
            }
            stripe_vis.push(refs);
        }

        let mut positions = Vec::with_capacity(visible_count);
        let mut labels: Vec<crate::head::SeriesLabels> = Vec::new();
        if visible_count > 0 {
            labels
                .try_reserve_exact(visible_count)
                .map_err(|_| ErrorKind::AllocationFailed)?;
        }
        for entry in &entries {
            let s = entry.slot.stripe();
            let local = entry.slot.local();
            if stripe_vis[s].get(local).copied().flatten() == Some(entry.reference) {
                positions.push(entry.slot);
                labels.push((entry.reference, Arc::clone(&entry.labels)));
            }
        }
        let positions = Arc::new(positions);
        let index = if positions.is_empty() {
            PendingViewIndex::Ready(Arc::new(HeadIndex::default()))
        } else {
            PendingViewIndex::Build {
                labels,
                // Never cache `visible_positions` from a mid-GC scan: unvisited
                // stripes skip `stripe.visible` updates and are actively
                // transitioning during Phase 2.
                visible_generation: gc_active_mint.is_none().then_some(scan.visible_generation),
                options: scan.options,
                workspace_used: scan.workspace_used,
            }
        };

        let mut stats = scan.stats;
        stats.series = positions.len();
        let cells = Arc::new(crate::head::LazyCells::new(
            view_epoch,
            Arc::clone(&positions),
        ));
        // Register `cells` and end our pending scan atomically under `view_mtx`.
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.view_cells.retain(|c| c.strong_count() > 0);
            view.view_cells.push(Arc::downgrade(&cells));
            if gc_active_mint.is_none()
                && let PendingViewIndex::Ready(ref empty_index) = index
                && view.visible_generation == scan.visible_generation
                && view.visible_positions.is_none()
            {
                view.visible_positions = Some((Arc::clone(&positions), Arc::clone(empty_index)));
            }
            Self::finish_pending_scan(&mut view, view_epoch, &self.view_scan_cv);
            guard.scan_active = false;
        }
        // Transfer view_epoch ownership to `ViewSource`.
        let src = source(view_epoch, min_valid_time, scan.gc_cutoff, gc_active_mint);
        guard.epoch_owned = false;
        let series = crate::head::SeriesSet::lazy(src, cells);

        match (index, scan.exemplars) {
            (PendingViewIndex::Ready(index), PendingViewExemplars::Ready(exemplars)) => {
                let snapshot = Arc::new(HeadSnapshot {
                    index,
                    series,
                    exemplars,
                    stats,
                    lazy_stats: std::sync::OnceLock::new(),
                    time_range: scan.time_range,
                    out_of_order_time_range: scan.out_of_order_time_range,
                    sharding: self.sharding,
                    stale_series_drift: self.stale_series_drift,
                    orphan_tombstones: scan.orphan_tombstones,
                });
                {
                    let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                    if !view.closed
                        && view.view_generation == scan.view_generation
                        && view.last_view.strong_count() == 0
                    {
                        view.last_view = Arc::downgrade(&snapshot);
                        self.has_last_view.store(true, Ordering::Release);
                    }
                }
                Ok(PreparedView::Ready(snapshot))
            }
            (index, exemplars) => Ok(PreparedView::Pending(Box::new(PendingView {
                series,
                positions,
                index,
                exemplars,
                stats,
                time_range: scan.time_range,
                out_of_order_time_range: scan.out_of_order_time_range,
                sharding: self.sharding,
                stale_series_drift: self.stale_series_drift,
                orphan_tombstones: scan.orphan_tombstones,
                view_generation: scan.view_generation,
            }))),
        }
    }

    /// Install caches built outside the head lock for a view, unless their
    /// generations moved since [`Self::prepare_view_fenced`].
    /// Lock order: Rank 10 (`exemplar_mtx`, drop) -> Rank 11 (`view_mtx`, drop).
    pub(crate) fn finish_view(&self, finished: &FinishedView) {
        if self.is_closed() {
            return;
        }
        if let Some((exemplar_generation, built)) = &finished.built_exemplars {
            let mut ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            ex.store.apply_collect(built);
            if ex.generation == *exemplar_generation && ex.cached.is_none() {
                ex.cached = Some(Arc::clone(built.series()));
            }
        }
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        if view.closed {
            return;
        }
        if let Some((visible_generation, index)) = &finished.built_index
            && view.visible_generation == *visible_generation
            && view.visible_positions.is_none()
        {
            view.visible_positions = Some((Arc::clone(&finished.positions), Arc::clone(index)));
        }
        // Check `strong_count() == 0` instead of `upgrade().is_none()`:
        // upgrading under `view_mtx` creates a temporary `Arc<HeadSnapshot>`
        // that could become the last reference and drop `ViewSource` here,
        // deadlocking on `view_mtx`.
        if view.view_generation == finished.view_generation && view.last_view.strong_count() == 0 {
            view.last_view = Arc::downgrade(&finished.snapshot);
            self.has_last_view.store(true, Ordering::Release);
        }
    }

    /// Convenience helper for direct `LiveHead` unit tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn view(
        &self,
        source: impl FnOnce(u64) -> Arc<dyn crate::head::SeriesSource>,
    ) -> Result<Arc<HeadSnapshot>> {
        let mut source = Some(source);
        let prepared = self.prepare_view_fenced(|epoch, _, _, _| {
            (source.take().expect("source called once"))(epoch)
        })?;
        let prepared = match prepared {
            PreparedView::NeedsScan(scan) => self.complete_view_scan(*scan, |epoch, _, _, _| {
                (source.take().expect("source called once"))(epoch)
            })?,
            other => other,
        };
        match prepared {
            PreparedView::Ready(view) => Ok(view),
            PreparedView::Pending(pending) => {
                let finished = pending.build()?;
                self.finish_view(&finished);
                Ok(finished.snapshot)
            }
            PreparedView::NeedsScan(_) => unreachable!(),
        }
    }

    // The published slots in label order and their postings index,
    // rebuilt when the published series changed. Call `sync_minimum` and
    // `merge_unsorted` first. It builds no series.
    fn visible_index(
        &self,
        min_valid_time: i64,
        min_time: i64,
    ) -> Result<(Arc<Vec<SlotId>>, Arc<HeadIndex>)> {
        {
            let view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(visible) = &view.visible_positions {
                return Ok(visible.clone());
            }
        }
        let mut stripe_vis: Vec<Vec<bool>> = Vec::with_capacity(NUM_STRIPES);
        for handle in self.stripes.iter() {
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            let mut flags = vec![false; stripe.series.len()];
            for local in 0..stripe.series.len() {
                let vis = stripe.alive[local]
                    && Self::publishes(&stripe.series[local], min_valid_time, min_time);
                stripe.visible[local].store(vis, Ordering::Relaxed);
                flags[local] = vis;
            }
            stripe_vis.push(flags);
        }
        let entries: Vec<OrderEntry> = {
            let order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            order.sorted.clone()
        };
        let mut positions = Vec::new();
        let mut labels: Vec<crate::head::SeriesLabels> = Vec::new();
        for entry in &entries {
            if stripe_vis[entry.slot.stripe()]
                .get(entry.slot.local())
                .copied()
                .unwrap_or(false)
            {
                positions.push(entry.slot);
                labels.push((entry.reference, Arc::clone(&entry.labels)));
            }
        }
        let options = self.options_for_encoding();
        let mut workspace = Workspace {
            options: Cow::Borrowed(options),
            used: self.workspace_used(),
        };
        let index = HeadIndex::build(labels.as_slice(), &mut workspace)?;
        let visible = (Arc::new(positions), Arc::new(index));
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.visible_positions = Some(visible.clone());
        }
        Ok(visible)
    }

    // Register a lazy view of `positions` at the current epoch (used under
    // `epoch_gate.write()` for OOO compaction views).
    fn register_view(
        &self,
        positions: Arc<Vec<SlotId>>,
        min_valid_time: i64,
        gc_cutoff: Option<i64>,
        source: impl FnOnce(u64, i64, Option<i64>, Option<i64>) -> Arc<dyn crate::head::SeriesSource>,
    ) -> crate::head::SeriesSet {
        let gc_active_mint = self.active_gc_mint();
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        let epoch = view.epoch;
        *view.views.entry(epoch).or_insert(0) += 1;
        view.bump = true;
        self.bump_needed.store(true, Ordering::Release);
        self.has_last_view.store(true, Ordering::Release);
        self.newest_view_epoch.store(
            *view.views.keys().next_back().unwrap_or(&0),
            Ordering::Release,
        );
        let cells = Arc::new(crate::head::LazyCells::new(epoch, positions));
        view.view_cells.retain(|cells| cells.strong_count() > 0);
        view.view_cells.push(Arc::downgrade(&cells));
        let src = source(epoch, min_valid_time, gc_cutoff, gc_active_mint);
        drop(view);
        crate::head::SeriesSet::lazy(src, cells)
    }

    /// Phase 1 of `lazy_series_with_symbols`, called under `epoch_gate.write()`
    /// (~2 µs): registers the view epoch and increments `pending_scans` so the
    /// stripe scan runs off `epoch_gate.write()`.
    pub(crate) fn begin_lazy_series_scan(&self) -> FencedLazySeriesScan {
        let gc_active_mint = self.active_gc_mint();
        let (min_valid_time, _, gc_cutoff) = self.sync_minimum();
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        let view_epoch = view.epoch;
        let cached_positions = view
            .visible_positions
            .as_ref()
            .map(|(positions, _)| Arc::clone(positions));
        *view.views.entry(view_epoch).or_insert(0) += 1;
        view.bump = true;
        view.pending_scan_epochs.push(view_epoch);
        self.bump_needed.store(true, Ordering::Release);
        self.has_last_view.store(true, Ordering::Release);
        self.newest_view_epoch.store(
            *view.views.keys().next_back().unwrap_or(&0),
            Ordering::Release,
        );
        FencedLazySeriesScan {
            view_epoch,
            min_valid_time,
            gc_cutoff,
            gc_active_mint,
            cached_positions,
        }
    }

    /// Phase 2 of `lazy_series_with_symbols`, called AFTER dropping
    /// `epoch_gate.write()`: scans stripes under `.read()` off-lock and registers
    /// `LazyCells`.
    pub(crate) fn complete_lazy_series_scan(
        &self,
        scan: FencedLazySeriesScan,
        source: impl FnOnce(u64, i64, Option<i64>, Option<i64>) -> Arc<dyn crate::head::SeriesSource>,
    ) -> (crate::head::SeriesSet, Vec<LabelSet>) {
        struct Guard<'a> {
            head: &'a LiveHead,
            view_epoch: u64,
            scan_active: bool,
            epoch_owned: bool,
        }
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                if self.scan_active {
                    let mut view = self
                        .head
                        .view
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    LiveHead::finish_pending_scan(
                        &mut view,
                        self.view_epoch,
                        &self.head.view_scan_cv,
                    );
                }
                if self.epoch_owned {
                    drop(self.head.release_view(self.view_epoch));
                }
            }
        }
        let mut guard = Guard {
            head: self,
            view_epoch: scan.view_epoch,
            scan_active: true,
            epoch_owned: true,
        };
        let view_epoch = scan.view_epoch;
        let min_valid_time = scan.min_valid_time;
        let exemplar_cutoff = scan.gc_cutoff.unwrap_or(i64::MAX);
        let gc_active_mint = scan.gc_active_mint;
        let oldest_open = self.appenders.oldest_open();
        let mut symbols = Vec::with_capacity(self.live_count());

        let positions = match scan.cached_positions {
            Some(positions) => {
                for handle in self.stripes.iter() {
                    if handle.live_count.load(Ordering::Acquire) == 0
                        && !handle.has_kept.load(Ordering::Acquire)
                    {
                        continue;
                    }
                    let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
                    let appended = stripe
                        .appended_exemplar_times
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    for (local, series) in stripe.series.iter().enumerate() {
                        if stripe.changed[local] <= view_epoch {
                            if stripe.alive[local]
                                && (stripe.newest[local].is_some()
                                    || !series.out_of_order.is_empty()
                                    || !series.chunks.is_empty()
                                    || Self::pending_commit_in_stripe(&stripe, local, oldest_open)
                                    || exemplar_keeps(
                                        &appended,
                                        local as u32,
                                        series,
                                        exemplar_cutoff,
                                    ))
                            {
                                symbols.push(Arc::clone(&series.labels));
                            }
                        } else if let Some((kept, _, _)) = stripe.kept_at(local as u32, view_epoch)
                        {
                            symbols.push(Arc::clone(&kept.labels));
                        }
                    }
                }
                positions
            }
            None => {
                let entries: Vec<OrderEntry> = {
                    let mut order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
                    order.merge_unsorted();
                    order.sorted.clone()
                };
                let mut published_count = 0usize;
                let mut pub_refs: Vec<Vec<Option<u64>>> = Vec::with_capacity(NUM_STRIPES);
                for handle in self.stripes.iter() {
                    if handle.live_count.load(Ordering::Acquire) == 0
                        && !handle.has_kept.load(Ordering::Acquire)
                    {
                        pub_refs.push(Vec::new());
                        continue;
                    }
                    let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
                    let mut refs = vec![None; stripe.series.len()];
                    let unvisited_gc = gc_active_mint.filter(|&mint| stripe.truncated_to < mint);
                    let appended = stripe
                        .appended_exemplar_times
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    for (local, series) in stripe.series.iter().enumerate() {
                        if stripe.changed[local] <= view_epoch {
                            if !stripe.alive[local] {
                                continue;
                            }
                            let publishes = match unvisited_gc {
                                Some(gc_mint) if series.truncated_to < gc_mint => {
                                    Self::publishes_at(series, gc_mint, exemplar_cutoff)
                                }
                                _ => Self::publishes(series, min_valid_time, exemplar_cutoff),
                            };
                            if publishes
                                || (unvisited_gc.is_none()
                                    && (stripe.newest[local].is_some()
                                        || !series.out_of_order.is_empty()
                                        || !series.chunks.is_empty()
                                        || Self::pending_commit_in_stripe(
                                            &stripe,
                                            local,
                                            oldest_open,
                                        )
                                        || exemplar_keeps(
                                            &appended,
                                            local as u32,
                                            series,
                                            exemplar_cutoff,
                                        )))
                            {
                                symbols.push(Arc::clone(&series.labels));
                            }
                            if publishes {
                                refs[local] = Some(series.reference);
                                published_count += 1;
                            }
                        } else if let Some((kept, _, _)) = stripe.kept_at(local as u32, view_epoch)
                        {
                            symbols.push(Arc::clone(&kept.labels));
                            refs[local] = Some(kept.reference);
                            published_count += 1;
                        }
                    }
                    pub_refs.push(refs);
                }
                let mut positions = Vec::with_capacity(published_count);
                for entry in &entries {
                    let s = entry.slot.stripe();
                    let local = entry.slot.local();
                    if pub_refs[s].get(local).copied().flatten() == Some(entry.reference) {
                        positions.push(entry.slot);
                    }
                }
                Arc::new(positions)
            }
        };
        let cells = Arc::new(crate::head::LazyCells::new(view_epoch, positions));
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.view_cells.retain(|c| c.strong_count() > 0);
            view.view_cells.push(Arc::downgrade(&cells));
            Self::finish_pending_scan(&mut view, view_epoch, &self.view_scan_cv);
            guard.scan_active = false;
        }
        let src = source(view_epoch, min_valid_time, scan.gc_cutoff, gc_active_mint);
        guard.epoch_owned = false;
        let series = crate::head::SeriesSet::lazy(src, cells);
        (series, symbols)
    }

    /// A lazy view restricted to live series that currently hold out-of-order
    /// data, in label order, together with those series' labels for building
    /// the out-of-order block's symbol table without scanning non-OOO series.
    /// Caller holds `epoch_gate.write()`.
    pub(crate) fn out_of_order_lazy_series_with_symbols(
        &self,
        source: impl FnOnce(u64, i64, Option<i64>, Option<i64>) -> Arc<dyn crate::head::SeriesSource>,
    ) -> (crate::head::SeriesSet, Vec<LabelSet>) {
        let (min_valid_time, _, gc_cutoff) = self.sync_minimum();
        let exemplar_cutoff = gc_cutoff.unwrap_or(i64::MAX);
        let mut items: Vec<(SlotId, LabelSet)> = Vec::new();
        for (s, handle) in self.stripes.iter().enumerate() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if stripe.ooo_series.is_empty() {
                continue;
            }
            for &local in &stripe.ooo_series {
                let idx = local as usize;
                if stripe.alive[idx]
                    && stripe.series[idx].has_out_of_order()
                    && Self::publishes(&stripe.series[idx], min_valid_time, exemplar_cutoff)
                {
                    items.push((
                        SlotId::new_unchecked(s, idx),
                        Arc::clone(&stripe.series[idx].labels),
                    ));
                }
            }
        }
        items.sort_unstable_by(|a, b| a.1.cmp(&b.1));
        let mut positions = Vec::with_capacity(items.len());
        let mut symbols = Vec::with_capacity(items.len());
        for (slot, labels) in items {
            positions.push(slot);
            symbols.push(labels);
        }
        let series = self.register_view(Arc::new(positions), min_valid_time, gc_cutoff, source);
        (series, symbols)
    }

    /// `(num_stale_series, num_series)` across retained head series, matching
    /// Go `Head.NumStaleSeries` and `Head.NumSeries` in O(N) without decoding
    /// chunks or building snapshots.
    pub(crate) fn stale_series_counts(&self) -> (u64, u64) {
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let exemplar_cutoff = self.current_gc_cutoff().unwrap_or(i64::MAX);
        let mut total = 0u64;
        let mut stale = self.stale_series_drift;
        for handle in self.stripes.iter() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            for series in &stripe.series {
                if Self::publishes(series, min_valid_time, exemplar_cutoff) {
                    total += 1;
                    if series.is_stale() {
                        stale += 1;
                    }
                }
            }
        }
        (stale, total)
    }
}

/// Selected stale head series ready for compaction outside the write lock.
pub(crate) struct StaleSelection {
    pub(crate) series: crate::head::SeriesSet,
    pub(crate) labels: Vec<Arc<[(String, String)]>>,
    pub(crate) fingerprints: Vec<(SlotId, SeriesFingerprint)>,
}

impl LiveHead {
    /// Phase 2 of unlocked stale-series selection, called AFTER dropping
    /// `epoch_gate.write()`: merges `order_mtx`, scans stripes under `.read()`
    /// off-lock, and registers `LazyCells` (releasing the view epoch if empty).
    pub(crate) fn complete_stale_lazy_series_scan(
        &self,
        scan: FencedLazySeriesScan,
        source: impl FnOnce(u64, i64, Option<i64>, Option<i64>) -> Arc<dyn crate::head::SeriesSource>,
    ) -> Option<StaleSelection> {
        struct Guard<'a> {
            head: &'a LiveHead,
            view_epoch: u64,
            scan_active: bool,
            epoch_owned: bool,
        }
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                if self.scan_active {
                    let mut view = self
                        .head
                        .view
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    LiveHead::finish_pending_scan(
                        &mut view,
                        self.view_epoch,
                        &self.head.view_scan_cv,
                    );
                }
                if self.epoch_owned {
                    drop(self.head.release_view(self.view_epoch));
                }
            }
        }
        let mut guard = Guard {
            head: self,
            view_epoch: scan.view_epoch,
            scan_active: true,
            epoch_owned: true,
        };
        let view_epoch = scan.view_epoch;
        let min_valid_time = scan.min_valid_time;
        let exemplar_cutoff = scan.gc_cutoff.unwrap_or(i64::MAX);
        let gc_active_mint = scan.gc_active_mint;

        let entries: Vec<OrderEntry> = {
            let mut order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            order.merge_unsorted();
            order.sorted.clone()
        };
        let mut stale_by_stripe: Vec<HashMap<u32, SeriesFingerprint, RefBuildHasher>> =
            Vec::with_capacity(NUM_STRIPES);
        for handle in self.stripes.iter() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                stale_by_stripe.push(HashMap::with_hasher(RefBuildHasher));
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            let oldest_open = self.appenders.oldest_open_atomic();
            let mut map = HashMap::with_hasher(RefBuildHasher);
            for (local, series) in stripe.series.iter().enumerate() {
                if stripe.alive[local]
                    && stripe.changed[local] <= view_epoch
                    && Self::publishes(series, min_valid_time, exemplar_cutoff)
                    && !Self::pending_commit_in_stripe(&stripe, local, oldest_open)
                    && !series.has_out_of_order()
                    && series.is_stale()
                {
                    map.insert(local as u32, series.fingerprint());
                }
            }
            stale_by_stripe.push(map);
        }
        let mut positions = Vec::new();
        let mut labels = Vec::new();
        let mut fingerprints = Vec::new();
        for entry in &entries {
            let s = entry.slot.stripe();
            let local_u32 = entry.slot.local_u32();
            if let Some(fp) = stale_by_stripe[s].get(&local_u32)
                && fp.reference == entry.reference
            {
                positions.push(entry.slot);
                labels.push(Arc::clone(&entry.labels));
                fingerprints.push((entry.slot, *fp));
            }
        }
        if positions.is_empty() {
            return None;
        }
        let cells = Arc::new(crate::head::LazyCells::new(view_epoch, Arc::new(positions)));
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.view_cells.retain(|c| c.strong_count() > 0);
            view.view_cells.push(Arc::downgrade(&cells));
            Self::finish_pending_scan(&mut view, view_epoch, &self.view_scan_cv);
            guard.scan_active = false;
        }
        let src = source(view_epoch, min_valid_time, scan.gc_cutoff, gc_active_mint);
        guard.epoch_owned = false;
        let series = crate::head::SeriesSet::lazy(src, cells);
        Some(StaleSelection {
            series,
            labels,
            fingerprints,
        })
    }

    /// Cycle-breaker (b): a view at `epoch` was dropped. Update `views` under
    /// `view_mtx` (Rank 11), copy active epochs and `current_epoch`, **DROP
    /// `view_mtx`**, and only then lock `has_kept` `SeriesStripe`s (Rank 6) to
    /// prune kept versions with `until <= current_epoch` not covered by any
    /// remaining active view!
    pub(crate) fn release_view(&self, epoch: u64) -> ReleasedVersions {
        let (active_epochs, cur_epoch) = {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(count) = view.views.get_mut(&epoch) {
                *count -= 1;
                if *count > 0 {
                    return ReleasedVersions::default();
                }
                view.views.remove(&epoch);
            } else {
                return ReleasedVersions::default();
            }
            self.newest_view_epoch.store(
                *view.views.keys().next_back().unwrap_or(&0),
                Ordering::Release,
            );
            let active: Vec<u64> = view.views.keys().copied().collect();
            (active, view.epoch)
        };
        // `view_mtx` (Rank 11) is now dropped; safe to lock Rank 6 stripes!
        // Any view registered after we dropped `view_mtx` has
        // `new_epoch >= cur_epoch`, so it can never need any kept version with
        // `until <= cur_epoch`.
        let mut entries = Vec::new();
        for handle in self.stripes.iter() {
            if !handle.has_kept.load(Ordering::Acquire) {
                continue;
            }
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            if stripe.kept.is_empty() {
                handle.has_kept.store(false, Ordering::Release);
                continue;
            }
            stripe.kept.retain(|_, versions| {
                entries.extend(versions.extract_if(.., |(from, until, _)| {
                    if *until > cur_epoch {
                        return false;
                    }
                    let pos = active_epochs.partition_point(|&e| e < *from);
                    !active_epochs.get(pos).is_some_and(|&e| e < *until)
                }));
                !versions.is_empty()
            });
            if stripe.kept.is_empty() {
                handle.has_kept.store(false, Ordering::Release);
            }
        }
        ReleasedVersions {
            _maps: Vec::new(),
            _entries: entries,
        }
    }

    /// Build every series outstanding views have not read yet, before the
    /// head goes away. Caller holds `epoch_gate.write()` and already ran
    /// [`Self::wait_for_view_scans`].
    pub(crate) fn fill_views(&self) {
        let view_cells = {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut view.view_cells)
        };
        for cells in view_cells {
            let Some(cells) = cells.upgrade() else {
                continue;
            };
            for (slot, &position) in cells.positions.iter().enumerate() {
                let cell = cells.cell(slot);
                if cell.get().is_none()
                    && let Ok(built) = self.series_at(position, cells.epoch)
                {
                    let _ = cell.set(built);
                }
            }
            cells.close();
        }
    }

    /// Whether shutdown has finished and dropped retained head data.
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Drop retained series, caches, and disk-backed `chunks_head` file handles
    /// once shutdown has filled every live view and written any shutdown
    /// snapshot, so `chunks_head` FDs close immediately even if a closed `Db`
    /// clone stays alive. Caller holds `epoch_gate.write()`.
    pub(crate) fn release_closed(&self) {
        self.closed.store(true, Ordering::Release);
        self.cache_generation.fetch_add(1, Ordering::Release);
        for handle in self.stripes.iter() {
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            stripe.release_closed();
            handle.sync_atomics(&stripe);
        }
        for ref_stripe in self.ref_stripes.iter() {
            ref_stripe
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .clear_and_shrink();
        }
        self.total_live.store(0, Ordering::Release);
        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear(None);
        self.invalidate_exemplars();
        let dropped = {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.closed = true;
            view.last_view = std::sync::Weak::new();
            view.view_generation += 1;
            view.visible_generation += 1;
            self.has_last_view.store(false, Ordering::Release);
            (
                view.published.take(),
                view.visible_positions.take(),
                view.index.take(),
            )
        };
        drop(dropped);
    }

    /// The current committed version, building only what changed since the last.
    /// Only tests build eager snapshots now; views and compaction read lazily.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn snapshot(&self) -> Result<Arc<HeadSnapshot>> {
        {
            let view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(published) = &view.published {
                return Ok(Arc::clone(published));
            }
        }
        let (min_valid_time, time_range, gc_cutoff) = self.sync_minimum();
        let exemplar_cutoff = gc_cutoff.unwrap_or(i64::MAX);
        let entries: Vec<OrderEntry> = {
            let mut order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            order.merge_unsorted();
            order.sorted.clone()
        };
        let options = self.options_for_encoding();
        let mut workspace = Workspace {
            options: Cow::Borrowed(options),
            used: self.workspace_used(),
        };
        let (mut stats, orphan_tombstones) = {
            let bounds = self.bounds.read().unwrap_or_else(PoisonError::into_inner);
            let mut stats = self.snapshot_stats_locked(&bounds);
            stats.samples = 0;
            stats.head_chunks = 0;
            let orphan_tombstones = bounds
                .orphan_tombstones
                .iter()
                .map(|(_, set)| set.as_slice().len() as u64)
                .sum();
            (stats, orphan_tombstones)
        };
        // Rebuild changed series first; a failure keeps them dirty.
        for handle in self.stripes.iter() {
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            while let Some(&local_u32) = stripe.dirty.last() {
                let local = local_u32 as usize;
                if !stripe.is_dirty[local] {
                    stripe.in_dirty[local] = false;
                    stripe.dirty.pop();
                    continue;
                }
                let pending = &stripe.series[local];
                let mut previous = stripe.cache[local].take().flatten();
                let refreshed = previous
                    .as_mut()
                    .is_some_and(|finished| refresh(finished, pending));
                let finished = match refreshed {
                    true => previous,
                    false => {
                        let tombstone_cutoff = gc_cutoff.map_or(i64::MAX, |cutoff| {
                            Self::series_tombstone_cutoff(pending, cutoff)
                        });
                        finish_series(
                            pending.publication_copy(),
                            &mut workspace,
                            min_valid_time,
                            tombstone_cutoff,
                            exemplar_cutoff,
                        )?
                    }
                };
                stripe.cache[local] = Some(finished);
                stripe.is_dirty[local] = false;
                stripe.in_dirty[local] = false;
                stripe.dirty.pop();
            }
        }
        let mut visible = Vec::new();
        let mut series = Vec::new();
        for entry in &entries {
            let slot = entry.slot;
            let mut stripe = self.stripes[slot.stripe()]
                .data
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let local = slot.local();
            if stripe.cache[local].is_none() {
                let pending = &stripe.series[local];
                let tombstone_cutoff = gc_cutoff.map_or(i64::MAX, |cutoff| {
                    Self::series_tombstone_cutoff(pending, cutoff)
                });
                let finished = finish_series(
                    pending.publication_copy(),
                    &mut workspace,
                    min_valid_time,
                    tombstone_cutoff,
                    exemplar_cutoff,
                )?;
                stripe.cache[local] = Some(finished);
            }
            if let Some(Some(finished)) = &stripe.cache[local] {
                stats.samples += finished.samples;
                stats.head_chunks += finished.chunks;
                visible.push(slot);
                series.push(Arc::clone(&finished.series));
            }
        }
        stats.series = series.len();
        let series = crate::head::SeriesSet::new(series);
        let cached_index = {
            let view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            match &view.index {
                Some((covered, index)) if *covered == visible => Some(Arc::clone(index)),
                _ => None,
            }
        };
        let index = match cached_index {
            Some(index) => index,
            None => {
                let index = Arc::new(HeadIndex::build(&series, &mut workspace)?);
                let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                view.index = Some((visible, Arc::clone(&index)));
                index
            }
        };
        let exemplars = {
            let mut ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            match &ex.cached {
                Some(exemplars) => Arc::clone(exemplars),
                None => {
                    let exemplars = ex.store.collect()?;
                    ex.cached = Some(Arc::clone(&exemplars));
                    exemplars
                }
            }
        };
        let snapshot = Arc::new(HeadSnapshot {
            index,
            series,
            exemplars,
            stats,
            lazy_stats: std::sync::OnceLock::new(),
            time_range,
            out_of_order_time_range: self.out_of_order_range().map(|(lo, hi)| lo..=hi),
            sharding: self.sharding,
            stale_series_drift: self.stale_series_drift,
            orphan_tombstones,
        });
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.published = Some(Arc::clone(&snapshot));
        }
        Ok(snapshot)
    }
}

// Update an unshared published float series in place, as `finish_series`
// would rebuild it, when only in-order float chunks changed. Returns false,
// changing nothing, when the series needs a full rebuild.
fn refresh(finished: &mut Finished, pending: &PendingSeries) -> bool {
    let Some(published) = Arc::get_mut(&mut finished.series) else {
        return false;
    };
    let plain = !pending.deleted
        && pending.in_order.is_empty()
        && pending.out_of_order.is_empty()
        && pending.tombstones.is_empty()
        && pending.snapshot_head.is_none()
        && pending
            .last_in_order
            .is_some_and(|(_, encoding)| encoding == 1)
        && published.samples.is_empty()
        && published.out_of_order.is_empty()
        && published.tombstones.as_slice().is_empty()
        && !published.open_snapshot_chunk
        && published.chunks.len() == pending.chunks.len()
        && published.restored_state == pending.restored_state;
    let Some(open) = pending.scalar_chunk.as_ref().filter(|_| plain) else {
        return false;
    };
    // Sealed chunks are shared; copy their metadata only when they changed.
    let sealed = pending.in_order_chunks.len().saturating_sub(1);
    let unchanged = published.in_order_chunks.len() == pending.in_order_chunks.len()
        && published.in_order_chunks[..sealed]
            .iter()
            .zip(&pending.in_order_chunks[..sealed])
            .all(|(a, b)| a.start == b.start && a.end == b.end && a.data.same_bytes(&b.data));
    // The open chunk's buffer survives copying the metadata.
    let payload = published
        .in_order_chunks
        .last_mut()
        .map(|chunk| std::mem::take(&mut chunk.data));
    if !unchanged {
        published
            .in_order_chunks
            .clone_from(&pending.in_order_chunks);
    }
    let position = published.in_order_chunks.len() - 1;
    let last = &mut published.in_order_chunks[position];
    if let Some(payload) = payload {
        last.data = payload;
    }
    let bytes = open.bytes();
    let chunk = (position, open.min_time());
    // The open chunk's payload is the only handle on its buffer besides other
    // published versions of this series: rewrite it in place when none holds
    // it, otherwise copy it, as copy on write.
    let mirrored = finished
        .open
        .as_ref()
        .filter(|mirror| mirror.chunk == chunk)
        .map(|mirror| mirror.mirrored);
    if !mirrored.is_some_and(|mirrored| last.data.rewrite(bytes, mirrored)) {
        // A new chunk, a full buffer, or one a view still reads: a new
        // buffer with room to grow, which earlier views keep unchanged.
        let mut shared = vec![0; (bytes.len() * 2).max(64)];
        shared[..bytes.len()].copy_from_slice(bytes);
        last.data = ChunkPayload::prefix(Arc::from(shared), bytes.len());
    }
    finished.open = Some(OpenMirror {
        mirrored: bytes.len(),
        chunk,
    });
    last.min_time = open.min_time();
    last.max_time = open.max_time();
    last.count = open.count();
    debug_assert!(open.count() > 0);
    last.last_stale = Some(pending.scalar_last == crate::histogram_common::STALE_NAN);
    finished.samples = published
        .in_order_chunks
        .iter()
        .map(ReplayedChunk::sample_count)
        .sum();
    true
}

const HEAD_CHUNKS_MAGIC: u32 = 0x0130_BC91;
const HEAD_CHUNK_FILE_SIZE: u64 = 128 * 1024 * 1024;
const OUT_OF_ORDER_MASK: u8 = 0x80;
// Go's HeadChunkFilePreallocationSize: new files start zero-filled to this
// size, the whole maximum file on Windows.
#[cfg(not(windows))]
const HEAD_CHUNK_PREALLOCATION: u64 = 128 * 1024;
#[cfg(windows)]
const HEAD_CHUNK_PREALLOCATION: u64 = HEAD_CHUNK_FILE_SIZE;

/// An encoded chunk: inclusive bounds, encoding and payload.
pub(crate) type EncodedRun = (i64, i64, u8, Vec<u8>);

impl LiveHead {
    /// Striped `mmap_head_chunks` serialized by caller under `gc_mtx` (Rank 2):
    /// - Skips stripes with `mmap_ready == 0` in ~1 ns without locking.
    /// - Clones `ChunkPayload` `Arc<[u8]>` / histogram `publication_copy` under
    ///   per-stripe `.read()` locks (Rank 6).
    /// - Writes & flushes all chunks under `chunks_mtx` (Rank 8) with NO stripe
    ///   lock held.
    /// - Swaps in flushed `DiskChunk`s under per-stripe `.write()` locks (Rank 6).
    pub(crate) fn mmap_head_chunks_locked(
        &self,
        chunks_mtx: &Mutex<HeadChunkWriter>,
    ) -> Result<(usize, PendingChunkSync)> {
        enum MmapCandidate {
            Scalar {
                reference: u64,
                slot: SlotId,
                snapshot_head: Option<(i64, i64, u8, Vec<u8>)>,
                older_chunks: Vec<(i64, i64, u8, ChunkPayload)>,
            },
            Histogram {
                reference: u64,
                slot: SlotId,
                snapshot_head: Option<(i64, i64, u8, Vec<u8>)>,
                pending: Box<PendingSeries>,
                tombstone_cutoff: i64,
                exemplar_cutoff: i64,
            },
        }
        impl MmapCandidate {
            fn reference(&self) -> u64 {
                match self {
                    Self::Scalar { reference, .. } | Self::Histogram { reference, .. } => {
                        *reference
                    }
                }
            }
        }
        struct PreparedMmap {
            slot: SlotId,
            reference: u64,
            chunks: Vec<(i64, i64, u8, Vec<u8>)>,
            scalar_payloads: Vec<(i64, i64, u8, ChunkPayload)>,
            dropped_samples: usize,
            dropped_scalar_chunks: usize,
            drop_snapshot_head: bool,
            new_reset_header: Option<u8>,
            clear_histogram_seed: bool,
        }
        struct MmapUpdate {
            slot: SlotId,
            chunks: Vec<DiskChunk>,
            dropped_samples: usize,
            dropped_scalar_chunks: usize,
            drop_snapshot_head: bool,
            new_reset_header: Option<u8>,
            clear_histogram_seed: bool,
        }

        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let gc_cutoff = self.current_gc_cutoff();
        let exemplar_cutoff = gc_cutoff.unwrap_or(i64::MAX);
        let options = self.options_for_encoding();
        let workspace_used = self.workspace_used();

        // Phase 1: Collect candidates per stripe under `.read()` (Rank 6),
        // skipping `mmap_ready == 0` stripes in ~1 ns without locking.
        let mut candidates: Vec<MmapCandidate> = Vec::new();
        for (s, handle) in self.stripes.iter().enumerate() {
            if handle.mmap_ready.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if stripe.mmap_ready == 0 {
                continue;
            }
            for (local, series) in stripe.series.iter().enumerate() {
                if !stripe.alive[local] || !series.is_mmap_ready() {
                    continue;
                }
                let slot = SlotId::new_unchecked(s, local);
                let reference = series.reference;
                let snapshot_head = series
                    .snapshot_head
                    .as_ref()
                    .filter(|head| head.max_time >= min_valid_time)
                    .map(|head| {
                        (
                            head.min_time,
                            head.max_time,
                            head.encoding,
                            head.data.clone(),
                        )
                    });
                if series.in_order.is_empty() {
                    if series.in_order_chunks.is_empty() {
                        continue;
                    }
                    let older_count = series.in_order_chunks.len() - 1;
                    if snapshot_head.is_none() && older_count == 0 {
                        continue;
                    }
                    let older_chunks: Vec<_> = series.in_order_chunks[..older_count]
                        .iter()
                        .map(|chunk| {
                            debug_assert!(chunk.is_encoded());
                            (
                                chunk.min_time,
                                chunk.max_time,
                                chunk.encoding,
                                chunk.data.clone(),
                            )
                        })
                        .collect();
                    candidates.push(MmapCandidate::Scalar {
                        reference,
                        slot,
                        snapshot_head,
                        older_chunks,
                    });
                } else {
                    let tombstone_cutoff = gc_cutoff.map_or(i64::MAX, |cutoff| {
                        Self::series_tombstone_cutoff(series, cutoff)
                    });
                    candidates.push(MmapCandidate::Histogram {
                        reference,
                        slot,
                        snapshot_head,
                        pending: Box::new(series.publication_copy()),
                        tombstone_cutoff,
                        exemplar_cutoff,
                    });
                }
            }
        }
        if candidates.is_empty() {
            let pending_sync = chunks_mtx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take_pending_sync();
            return Ok((0, pending_sync));
        }

        // Go visits series stripe by stripe (DefaultStripeSize 16384).
        candidates.sort_by_key(|c| {
            let r = c.reference();
            (r % 16384, r)
        });

        // Phase 2: Encode histogram candidates completely outside all locks.
        let mut prepared: Vec<PreparedMmap> = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            match candidate {
                MmapCandidate::Scalar {
                    reference,
                    slot,
                    snapshot_head,
                    older_chunks,
                } => {
                    let drop_snapshot_head = snapshot_head.is_some();
                    let dropped_scalar_chunks = older_chunks.len();
                    let mut owned = Vec::new();
                    if let Some(head) = snapshot_head {
                        owned.push(head);
                    }
                    prepared.push(PreparedMmap {
                        slot,
                        reference,
                        chunks: owned,
                        scalar_payloads: older_chunks,
                        dropped_samples: 0,
                        dropped_scalar_chunks,
                        drop_snapshot_head,
                        new_reset_header: None,
                        clear_histogram_seed: false,
                    });
                }
                MmapCandidate::Histogram {
                    reference,
                    slot,
                    snapshot_head,
                    pending,
                    tombstone_cutoff,
                    exemplar_cutoff,
                } => {
                    let mut workspace = Workspace {
                        options: Cow::Borrowed(options),
                        used: workspace_used,
                    };
                    let Some(finished) = finish_series(
                        *pending,
                        &mut workspace,
                        min_valid_time,
                        tombstone_cutoff,
                        exemplar_cutoff,
                    )?
                    else {
                        continue;
                    };
                    let built = finished.series;
                    let Some((newest, older)) = built.in_order_chunks.split_last() else {
                        continue;
                    };
                    if snapshot_head.is_none() && older.is_empty() {
                        continue;
                    }
                    let drop_snapshot_head = snapshot_head.is_some();
                    let mut chunks =
                        Vec::with_capacity(older.len() + usize::from(drop_snapshot_head));
                    if let Some(head) = snapshot_head {
                        chunks.push(head);
                    }
                    for chunk in older {
                        let (min_t, max_t) = chunk.bounds(&built.samples);
                        let bytes = if chunk.is_encoded() {
                            chunk.data.to_vec()
                        } else {
                            chunk
                                .encode(&built.samples[chunk.range()], None)?
                                .bytes()
                                .to_vec()
                        };
                        chunks.push((min_t, max_t, chunk.encoding, bytes));
                    }
                    let dropped_scalar_chunks = older.iter().filter(|c| c.is_encoded()).count();
                    let dropped_samples = if newest.is_encoded() {
                        built.samples.len()
                    } else {
                        newest.start
                    };
                    let new_reset_header = (!newest.is_encoded()).then_some(newest.reset_header);
                    prepared.push(PreparedMmap {
                        slot,
                        reference,
                        chunks,
                        scalar_payloads: Vec::new(),
                        dropped_samples,
                        dropped_scalar_chunks,
                        drop_snapshot_head,
                        new_reset_header,
                        clear_histogram_seed: true,
                    });
                }
            }
        }

        // Phase 3: Write and flush all chunks under `chunks_mtx` (Rank 8), NO
        // `SeriesStripe` lock held!
        let mut written = 0usize;
        let mut updates: Vec<MmapUpdate> = Vec::with_capacity(prepared.len());
        let pending_sync = {
            let mut writer = chunks_mtx.lock().unwrap_or_else(PoisonError::into_inner);
            for item in prepared {
                let mut disk_chunks =
                    Vec::with_capacity(item.chunks.len() + item.scalar_payloads.len());
                for (min_t, max_t, encoding, bytes) in &item.chunks {
                    let written_chunk =
                        writer.write(item.reference, *min_t, *max_t, *encoding, bytes)?;
                    disk_chunks
                        .push(written_chunk.into_disk_chunk(*min_t, *max_t, *encoding, false));
                    written += 1;
                }
                for (min_t, max_t, encoding, payload) in &item.scalar_payloads {
                    let written_chunk =
                        writer.write(item.reference, *min_t, *max_t, *encoding, payload)?;
                    disk_chunks
                        .push(written_chunk.into_disk_chunk(*min_t, *max_t, *encoding, false));
                    written += 1;
                }
                updates.push(MmapUpdate {
                    slot: item.slot,
                    chunks: disk_chunks,
                    dropped_samples: item.dropped_samples,
                    dropped_scalar_chunks: item.dropped_scalar_chunks,
                    drop_snapshot_head: item.drop_snapshot_head,
                    new_reset_header: item.new_reset_header,
                    clear_histogram_seed: item.clear_histogram_seed,
                });
            }
            writer.flush()?;
            writer.take_pending_sync()
        };

        if updates.is_empty() {
            return Ok((written, pending_sync));
        }

        // Phase 4: Swap flushed `DiskChunk`s into stripes in ascending stripe
        // order under `SeriesStripe[s].write()` (Rank 6).
        updates.sort_unstable_by_key(|u| u.slot);
        let mut i = 0;
        while i < updates.len() {
            let s = updates[i].slot.stripe();
            let handle = &self.stripes[s];
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            while i < updates.len() && updates[i].slot.stripe() == s {
                let update = &mut updates[i];
                i += 1;
                let slot = update.slot;
                let local = slot.local();
                let disk_chunks = std::mem::take(&mut update.chunks);
                let series = &mut stripe.series[local];
                let was_ready = series.is_mmap_ready();
                if update.drop_snapshot_head
                    && let Some(head) = series.snapshot_head.take()
                {
                    ws.ws.used = ws.ws.used.saturating_sub(head.charged_bytes());
                }
                if update.dropped_samples > 0 {
                    for sample in series.in_order.drain(..update.dropped_samples) {
                        ws.ws.used = ws.ws.used.saturating_sub(head_value_bytes(&sample.value)?);
                    }
                    if series.in_order.is_empty() {
                        series.in_order = Vec::new();
                    } else if series.in_order.capacity() > series.in_order.len() * 2 {
                        series.in_order.shrink_to_fit();
                    }
                }
                if update.dropped_scalar_chunks > 0 {
                    for chunk in series.in_order_chunks.drain(..update.dropped_scalar_chunks) {
                        ws.ws.used = ws.ws.used.saturating_sub(chunk.data.len());
                    }
                    if series.in_order_chunks.capacity() > series.in_order_chunks.len().max(4) * 2 {
                        series.in_order_chunks.shrink_to_fit();
                    }
                }
                if update.dropped_samples > 0 {
                    for chunk in &mut series.in_order_chunks {
                        chunk.start = chunk.start.saturating_sub(update.dropped_samples);
                        chunk.end = chunk.end.saturating_sub(update.dropped_samples);
                    }
                }
                if update.clear_histogram_seed {
                    series.histogram_seed = None;
                    series.histogram_reset_header = update.new_reset_header;
                }
                stripe.in_order_disk_chunk_count += disk_chunks.len();
                if let Some(cached) = &mut stripe.oldest_in_order_chunk_file {
                    for chunk in &disk_chunks {
                        let sequence = chunk.reference >> 32;
                        if sequence > 0 && sequence < u64::from(u32::MAX) {
                            *cached = Some(cached.map_or(sequence, |old| old.min(sequence)));
                        }
                    }
                }
                series.chunks.extend(disk_chunks);
                series.refresh_persisted_max();
                let now_ready = series.is_mmap_ready();
                stripe.update_mmap_ready(was_ready, now_ready);
                stripe.any_disk_chunks = true;
                // Intentionally skips `before_change`: swapping sealed chunks to
                // their flushed disk-backed form is semantically invisible to
                // queries, so live views reading either form see identical bytes.
                stripe.cache[local] = None;
                stripe.mark_dirty(slot.local_u32());
            }
            handle
                .mmap_ready
                .store(stripe.mmap_ready, Ordering::Release);
            // Bump `cache_generation` while still holding this stripe's write
            // lock so no concurrent `install_built_series` can cache a pre-mmap
            // `Finished` holding dropped in-memory chunk payloads.
            self.cache_generation.fetch_add(1, Ordering::Release);
        }
        self.invalidate_view();
        Ok((written, pending_sync))
    }

    /// Direct-writer convenience helper for unit tests in `src/head/live.rs`.
    #[cfg(test)]
    pub(crate) fn mmap_head_chunks(&self, writer: &mut HeadChunkWriter) -> Result<usize> {
        let taken = std::mem::replace(writer, HeadChunkWriter::new(&writer.dir));
        let mtx = Mutex::new(taken);
        let result = self.mmap_head_chunks_locked(&mtx);
        *writer = mtx.into_inner().unwrap_or_else(PoisonError::into_inner);
        result.map(|(written, _)| written)
    }

    /// Whether any live series has an extra WAL reference alias that a chunk
    /// snapshot (which stores only one canonical reference per label set)
    /// cannot represent. Obeys strict Rank 6 -> Rank 7 lock order.
    fn has_wal_aliases(&self) -> bool {
        for (s, handle) in self.stripes.iter().enumerate() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            for (local, series) in stripe.series.iter().enumerate() {
                if !stripe.alive[local] || series.deleted {
                    continue;
                }
                let slot = SlotId::new_unchecked(s, local);
                if series.zero_alias && series.reference != 0 && self.position(0) == Some(slot) {
                    return true;
                }
                if let Some(aliases) = &series.aliases {
                    for &alias in aliases.iter() {
                        if alias != series.reference && self.position(alias) == Some(slot) {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    /// Status of chunk snapshot selection at startup, if enabled.
    pub(crate) fn chunk_snapshot_status(&self) -> Option<crate::ChunkSnapshotStatus> {
        self.bounds
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .stats
            .chunk_snapshot
            .as_ref()
            .map(|stats| stats.status)
    }

    /// Whether every exemplar written into a shutdown snapshot will be accepted
    /// by `chunk_snapshot::load` under the original startup replay options.
    /// Avoids Rank 10 -> Rank 6 lock inversion by resolving series labels outside
    /// `exemplar_mtx`.
    fn exemplars_compatible_with_startup(&self) -> bool {
        let label_sets: Vec<Vec<(String, String)>> = {
            let ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            ex.store
                .iter_ingestion_order()
                .map(|(labels, _)| labels.to_vec())
                .collect()
        };
        let live_labels: HashSet<Vec<(String, String)>> = label_sets
            .into_iter()
            .filter(|labels| self.lookup(labels).is_some())
            .collect();
        let ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
        ex.store.compatible_with_replay(
            self.startup_options.max_exemplars,
            self.startup_options.exemplar_out_of_order_window_ms,
            |series_labels| live_labels.contains(series_labels.as_ref()),
        )
    }

    /// Write a Go-compatible `chunk_snapshot.<wal_segment>.<wal_offset>`
    /// directory capturing every live series's active in-order head chunk,
    /// head tombstones, and retained exemplars, like Go `Head.ChunkSnapshot`.
    /// Caller holds `epoch_gate.write()` during shutdown.
    pub(crate) fn write_chunk_snapshot(
        &self,
        root: &Path,
        wal_segment: i64,
        wal_offset: i64,
        compression: crate::WalCompression,
    ) -> Result<()> {
        if self.has_wal_aliases() {
            if self.chunk_snapshot_status() != Some(crate::ChunkSnapshotStatus::Loaded) {
                crate::chunk_snapshot::delete_all(root)?;
            }
            return Ok(());
        }
        let mut order: Vec<(u64, SlotId)> = Vec::with_capacity(self.live_count());
        for (s, handle) in self.stripes.iter().enumerate() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            for (local, series) in stripe.series.iter().enumerate() {
                if !series.deleted {
                    order.push((series.reference, SlotId::new_unchecked(s, local)));
                }
            }
        }
        let max_live_ref = order
            .iter()
            .map(|&(reference, _)| reference)
            .max()
            .unwrap_or(0);
        if self.next_series_id.load(Ordering::Acquire) > max_live_ref {
            if self.chunk_snapshot_status() != Some(crate::ChunkSnapshotStatus::Loaded) {
                crate::chunk_snapshot::delete_all(root)?;
            }
            return Ok(());
        }
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let min_checkpoint_mint =
            min_valid_time.min(self.time_range().map_or(i64::MAX, |(min, _)| min));
        let stale_wal_expiry = self
            .wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stale_wal_expiry;
        if stale_wal_expiry.is_some_and(|keep_until| keep_until >= min_checkpoint_mint) {
            if self.chunk_snapshot_status() != Some(crate::ChunkSnapshotStatus::Loaded) {
                crate::chunk_snapshot::delete_all(root)?;
            }
            return Ok(());
        }
        if !self.exemplars_compatible_with_startup() {
            return Ok(());
        }
        use crate::chunk_snapshot::{SnapshotActiveChunk, SnapshotLastValue, encode_series_record};
        let max_record_bytes = self.startup_options.max_record_bytes;
        let verify_options = self
            .startup_options
            .max_head_bytes
            .is_some()
            .then(|| self.startup_options.clone());
        order.sort_by_key(|&(reference, _)| (reference % 16384, reference));
        // Snapshot exemplar entries outside `SeriesStripe` locks (obeying rank order).
        type SnapshotExemplarRow = (Vec<(String, String)>, i64, f64, Vec<(String, String)>);
        let raw_exemplars: Vec<SnapshotExemplarRow> = {
            let ex = self.exemplar.lock().unwrap_or_else(PoisonError::into_inner);
            ex.store
                .iter_ingestion_order()
                .map(|(series_labels, exemplar)| {
                    (
                        series_labels.to_vec(),
                        exemplar.timestamp,
                        exemplar.value,
                        exemplar.labels.clone(),
                    )
                })
                .collect()
        };
        let wal_exemplars: Vec<WalExemplar> = raw_exemplars
            .into_iter()
            .filter_map(|(series_labels, timestamp, value, labels)| {
                let reference = self.lookup(&series_labels)?;
                Some(WalExemplar {
                    reference,
                    timestamp,
                    value,
                    labels,
                })
            })
            .collect();
        let mut all_tombstones: Vec<(u64, Vec<RangeInclusive<i64>>)> = Vec::new();
        for handle in self.stripes.iter() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            for series in &stripe.series {
                if !series.deleted && !series.tombstones.is_empty() {
                    all_tombstones.push((series.reference, series.tombstones.clone()));
                }
            }
        }
        {
            let bounds = self.bounds.read().unwrap_or_else(PoisonError::into_inner);
            for (reference, set) in &bounds.orphan_tombstones {
                if !set.as_slice().is_empty() {
                    all_tombstones.push((*reference, set.as_slice().to_vec()));
                }
            }
        }
        crate::chunk_snapshot::write(
            root,
            wal_segment,
            wal_offset,
            compression,
            max_record_bytes,
            |writer| {
                for &(reference, slot) in &order {
                    let built = self.build_current(slot)?;
                    let stripe = self.stripes[slot.stripe()]
                        .data
                        .read()
                        .unwrap_or_else(PoisonError::into_inner);
                    let pending = &stripe.series[slot.local()];
                    let newest_replayed = built.as_ref().and_then(|(built, _, _)| {
                        crate::HeadSeriesView { series: built }
                            .chunks()
                            .rfind(|chunk| !chunk.is_out_of_order() && !chunk.is_persisted())
                            .map(|chunk| (chunk.time_range(), chunk.encoded()))
                    });
                    let record = if let Some((range, encoded)) = newest_replayed {
                        let encoded = encoded?;
                        let encoding = encoded.encoding();
                        let data = encoded.bytes();
                        let decoded_last;
                        let last = match encoding {
                            1 | 4 => {
                                if pending.scalar_chunk.is_some()
                                    && pending
                                        .last_in_order
                                        .is_some_and(|(t, e)| e == 1 && t == *range.end())
                                {
                                    SnapshotLastValue::Float(pending.scalar_last)
                                } else {
                                    decoded_last = decode_last_sample(encoding, data)?;
                                    snapshot_last_from_sample(&decoded_last)?
                                }
                            }
                            2 | 5 => {
                                if let Some(sample) = pending.in_order.last()
                                    && sample.timestamp == *range.end()
                                    && let HeadValue::Histogram(h) = &sample.value
                                {
                                    SnapshotLastValue::Histogram(h)
                                } else {
                                    decoded_last = decode_last_sample(encoding, data)?;
                                    snapshot_last_from_sample(&decoded_last)?
                                }
                            }
                            3 | 6 => {
                                if let Some(sample) = pending.in_order.last()
                                    && sample.timestamp == *range.end()
                                    && let HeadValue::FloatHistogram(h) = &sample.value
                                {
                                    SnapshotLastValue::FloatHistogram(h)
                                } else {
                                    decoded_last = decode_last_sample(encoding, data)?;
                                    snapshot_last_from_sample(&decoded_last)?
                                }
                            }
                            _ => {
                                return Err(crate::Error::from(ErrorKind::UnsupportedEncoding(
                                    encoding,
                                ))
                                .into());
                            }
                        };
                        let active = SnapshotActiveChunk {
                            min_time: *range.start(),
                            max_time: *range.end(),
                            encoding,
                            data,
                            last,
                        };
                        encode_series_record(reference, &pending.labels, Some(&active))
                    } else if let Some(head) = pending
                        .snapshot_head
                        .as_ref()
                        .filter(|head| head.max_time >= min_valid_time)
                    {
                        let decoded_last;
                        let last = match (head.encoding, &head.last) {
                            (2 | 5, Some(HeadValue::Histogram(h))) => {
                                SnapshotLastValue::Histogram(h)
                            }
                            (3 | 6, Some(HeadValue::FloatHistogram(h))) => {
                                SnapshotLastValue::FloatHistogram(h)
                            }
                            (1..=6, _) => {
                                decoded_last = decode_last_sample(head.encoding, &head.data)?;
                                snapshot_last_from_sample(&decoded_last)?
                            }
                            (encoding, _) => {
                                return Err(crate::Error::from(ErrorKind::UnsupportedEncoding(
                                    encoding,
                                ))
                                .into());
                            }
                        };
                        let active = SnapshotActiveChunk {
                            min_time: head.min_time,
                            max_time: head.max_time,
                            encoding: head.encoding,
                            data: &head.data,
                            last,
                        };
                        encode_series_record(reference, &pending.labels, Some(&active))
                    } else {
                        encode_series_record(reference, &pending.labels, None)
                    };
                    drop(stripe);
                    writer.push_series(record)?;
                }
                let tombstones = all_tombstones
                    .iter()
                    .map(|(reference, intervals)| (*reference, intervals.as_slice()));
                writer.push_tombstones(tombstones)?;
                writer.push_exemplars(wal_exemplars)?;
                Ok(())
            },
            |staged| {
                if let Some(options) = &verify_options {
                    crate::head::verify_snapshot_workspace(root, staged, options)?;
                }
                Ok(())
            },
        )
    }

    fn encode_active_ooo_series(
        series: &PendingSeries,
        options: &ReplayOptions,
    ) -> Result<Vec<EncodedRun>> {
        let mut samples = series.out_of_order[series.ooo_chunk_start..].to_vec();
        let mut ranges = Vec::new();
        let mut workspace = Workspace {
            options: Cow::Borrowed(options),
            used: usize::MAX / 2,
        };
        crate::histogram_replay::reconstruct_ooo(&mut samples, &mut ranges, 0, &mut workspace)?;
        let mut runs = Vec::with_capacity(ranges.len());
        for range in &ranges {
            let (min, max) = range.bounds(&samples);
            let encoded = range.encode(&samples[range.range()], None)?;
            runs.push((min, max, range.encoding, encoded.bytes().to_vec()));
        }
        Ok(runs)
    }
}

struct OpenHeadChunkFile {
    sequence: u64,
    writer: std::io::BufWriter<File>,
    offset: u64,
    reader: Arc<HeadChunkFile>,
}

/// Finished `chunks_head` files a writer keeps open for its caller to sync
/// outside the state lock; one more syncs them inline so open FDs stay bounded.
const MAX_DEFERRED_HEAD_FILES: usize = 2;

/// Finished `chunks_head` files and directory sync deferred outside
/// `State::write()`. Holding the flushed `BufWriter<File>` here also defers
/// dropping its 4 MiB buffer outside the lock.
#[derive(Default)]
pub(crate) struct PendingChunkSync {
    files: Vec<(u64, std::io::BufWriter<File>)>,
    sync_dir: Option<std::path::PathBuf>,
}

impl PendingChunkSync {
    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty() && self.sync_dir.is_none()
    }

    pub(crate) fn sync(self) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        crate::compact::fail_point("sync head chunk")?;
        for (sequence, writer) in &self.files {
            writer.get_ref().sync_all()?;
            record_head_file_sync(*sequence);
        }
        if let Some(dir) = &self.sync_dir {
            sync_dir(dir)?;
        }
        Ok(())
    }
}

/// Result of preparing `chunks_head` truncation under `State::write()`: the
/// caller syncs `pending_sync` and deletes files `< delete_below` outside the
/// lock.
pub(crate) struct TruncateChunkPlan {
    pub(crate) dir: std::path::PathBuf,
    pub(crate) delete_below: u64,
    pub(crate) pending_sync: PendingChunkSync,
}

/// Go's `ChunkDiskMapper` file format: an 8-byte header, then per chunk the
/// series reference, minimum and maximum time, encoding (out-of-order chunks
/// set the high bit), uvarint payload length, payload and a CRC32C over all
/// of them. Like Go, a writer starts a new file after the largest existing one.
pub(crate) struct HeadChunkWriter {
    dir: std::path::PathBuf,
    file: Option<OpenHeadChunkFile>,
    // Go's CutNewFile: the next chunk starts a new file.
    cut_pending: bool,
    // Go's evtlPos.seq: the newest file sequence, which never goes back even
    // when every file is deleted, so chunk references stay monotonic.
    sequence: u64,
    // When true, `cut()` queues finished files and `sync_dir` into
    // `pending_sync` for the caller to sync outside `State::write()`.
    defer_sync: bool,
    pending_sync: PendingChunkSync,
}

impl HeadChunkWriter {
    pub(crate) fn new(root: &Path) -> Self {
        let dir = root.join("chunks_head");
        let sequence = fs::read_dir(&dir)
            .ok()
            .and_then(|entries| {
                entries
                    .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u64>().ok())
                    .max()
            })
            .unwrap_or(0);
        Self {
            dir,
            file: None,
            cut_pending: false,
            sequence,
            defer_sync: false,
            pending_sync: PendingChunkSync::default(),
        }
    }

    pub(crate) fn set_defer_sync(&mut self, defer: bool) {
        self.defer_sync = defer;
    }

    pub(crate) fn take_pending_sync(&mut self) -> PendingChunkSync {
        std::mem::take(&mut self.pending_sync)
    }

    #[cfg(test)]
    pub(crate) fn set_cut_pending_for_test(&mut self) {
        self.cut_pending = true;
    }

    fn cut(&mut self) -> Result<()> {
        // Like Go's finalizeCurFile, the finished file is flushed (and synced
        // before the next one is created, or deferred for the caller to sync
        // outside `State::write()` in sequence order before `sync_dir`).
        if self.defer_sync {
            if let Some(mut open) = self.file.take() {
                std::io::Write::flush(&mut open.writer)?;
                if self.pending_sync.files.len() >= MAX_DEFERRED_HEAD_FILES {
                    self.take_pending_sync().sync()?;
                }
                self.pending_sync.files.push((open.sequence, open.writer));
            }
        } else {
            self.close()?;
        }
        fs::create_dir_all(&self.dir)?;
        let sequence = self.sequence + 1;
        if sequence > u64::from(u32::MAX) {
            return Err(ErrorKind::InvalidData("head chunk file sequence exceeds u32").into());
        }
        let path = self.dir.join(format!("{sequence:06}"));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.set_len(HEAD_CHUNK_PREALLOCATION)?;
        // Like Go, the new name is durable before chunks reference it (synced
        // immediately in synchronous mode, or via `pending_sync` before the
        // caller publishes / returns in deferred mode).
        if self.defer_sync {
            self.pending_sync.sync_dir = Some(self.dir.clone());
        } else {
            sync_dir(&self.dir)?;
        }
        let reader = Arc::new(HeadChunkFile::from_file(File::open(&path)?));
        let mut writer = std::io::BufWriter::with_capacity(4 << 20, file);
        let mut header = [0; 8];
        header[..4].copy_from_slice(&HEAD_CHUNKS_MAGIC.to_be_bytes());
        header[4] = 1;
        std::io::Write::write_all(&mut writer, &header)?;
        self.file = Some(OpenHeadChunkFile {
            sequence,
            writer,
            offset: 8,
            reader,
        });
        self.sequence = sequence;
        Ok(())
    }

    /// Append one chunk and return its Go `ChunkDiskMapperRef` plus its
    /// disk-backing location. Callers must invoke [`Self::flush`] before
    /// exposing the returned handle to readers.
    pub(crate) fn write(
        &mut self,
        series: u64,
        min: i64,
        max: i64,
        encoding: u8,
        data: &[u8],
    ) -> Result<WrittenHeadChunk> {
        let payload_len = u32::try_from(data.len())
            .map_err(|_| ErrorKind::InvalidData("head chunk payload exceeds u32"))?;
        let mut meta = Vec::with_capacity(35);
        meta.extend_from_slice(&series.to_be_bytes());
        meta.extend_from_slice(&min.to_be_bytes());
        meta.extend_from_slice(&max.to_be_bytes());
        meta.push(encoding);
        let mut length = data.len() as u64;
        while length >= 0x80 {
            meta.push(length as u8 | 0x80);
            length >>= 7;
        }
        meta.push(length as u8);
        let size = (meta.len() + data.len() + 4) as u64;
        if self.cut_pending
            || self
                .file
                .as_ref()
                .is_none_or(|open| open.offset + size > HEAD_CHUNK_FILE_SIZE)
        {
            self.cut_pending = false;
            self.cut()?;
        }
        let open = self.file.as_mut().expect("head chunk file");
        let reference = open.sequence << 32 | open.offset;
        let payload_offset = open.offset + meta.len() as u64;
        let crc = crc32c::crc32c_append(crc32c::crc32c(&meta), data);
        for part in [&meta[..], data, &crc.to_be_bytes()] {
            std::io::Write::write_all(&mut open.writer, part)?;
        }
        open.offset += size;
        Ok(WrittenHeadChunk {
            reference,
            file: Arc::clone(&open.reader),
            payload_offset,
            payload_len,
        })
    }

    /// Write an out-of-order chunk; the encoding carries Go's OOO flag.
    pub(crate) fn write_out_of_order(
        &mut self,
        series: u64,
        run: &EncodedRun,
    ) -> Result<WrittenHeadChunk> {
        self.write(series, run.0, run.1, run.2 | OUT_OF_ORDER_MASK, &run.3)
    }

    /// Hand buffered chunks to the operating system.
    pub(crate) fn flush(&mut self) -> Result<()> {
        if let Some(open) = &mut self.file {
            std::io::Write::flush(&mut open.writer)?;
        }
        Ok(())
    }

    /// Flush and sync any deferred head chunk files/directory and the current
    /// file, like Go's `ChunkDiskMapper.Close`. Always drops all file handles
    /// even if an earlier sync fails.
    pub(crate) fn close(&mut self) -> Result<()> {
        let pending = self.take_pending_sync();
        let current = self.file.take();
        let mut first_error = pending.sync().err();
        if let Some(mut open) = current {
            let res = std::io::Write::flush(&mut open.writer)
                .and_then(|()| open.writer.get_ref().sync_all())
                .map_err(crate::Error::from);
            match res {
                Ok(()) => record_head_file_sync(open.sequence),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
thread_local! {
    // Sequences of the head chunk files this thread synced, in order.
    static SYNCED_HEAD_FILES: std::cell::RefCell<Vec<u64>> =
        const { std::cell::RefCell::new(Vec::new()) };
    // Number of full minimum-change scans performed on this thread.
    static MINIMUM_PRESERVATION_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Lets tests observe head chunk file syncs; otherwise a no-op.
#[inline]
fn record_head_file_sync(_sequence: u64) {
    #[cfg(test)]
    SYNCED_HEAD_FILES.with(|synced| synced.borrow_mut().push(_sequence));
}

// Lets tests observe `before_minimum_change` full scans; otherwise a no-op.
#[inline]
fn record_minimum_preservation_scan() {
    #[cfg(test)]
    MINIMUM_PRESERVATION_SCANS.with(|scans| scans.set(scans.get() + 1));
}

#[cfg(test)]
pub(crate) fn take_minimum_preservation_scans() -> usize {
    MINIMUM_PRESERVATION_SCANS.with(|scans| scans.replace(0))
}

/// Delete the head chunk files replay discarded, like Go's
/// `removeCorruptedMmappedChunks`: kept, they made every later opening
/// discard the files written after them too. Those are the sequences from
/// `first`, the damaged file, on, with every numeric alias of them, so a
/// shadowed alias cannot come back. Headers are not read again: removing
/// the unwritten newest file can expose a shadowed alias. They go newest first, the damaged file
/// last: a crash halfway leaves contiguous files, and the next opening
/// discards the rest again. Unlike Go's `DeleteCorrupted`, the directory is
/// synced afterwards.
pub(crate) fn delete_head_files(root: &Path, first: u64) -> Result<()> {
    let dir = root.join("chunks_head");
    let mut names = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let name = entry?.file_name();
        let Some(text) = name.to_str() else { continue };
        if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if let Ok(sequence) = text.parse::<u64>()
            && sequence >= first
        {
            names.push((sequence, name));
        }
    }
    // Within a sequence, the alias replay reads, the last name, goes last,
    // so a crash cannot expose a shadowed one.
    names.sort_unstable_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
    for (_, name) in &names {
        let path = dir.join(name);
        // Go's os.Remove: files, or empty directories.
        match fs::symlink_metadata(&path)?.is_dir() {
            true => fs::remove_dir(&path)?,
            false => fs::remove_file(&path)?,
        }
    }
    sync_dir(&dir)
}

// Sync a directory entry, as Go's fileutil does; Windows has no equivalent.
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

impl LiveHead {
    /// The in-order head range, Go's `Head.MinTime` and `MaxTime` (lock-free).
    #[inline]
    pub(crate) fn time_range(&self) -> Option<(i64, i64)> {
        if !self.has_time_range.load(Ordering::Acquire) {
            return None;
        }
        let min = self.head_min.load(Ordering::Acquire);
        let max = self.head_max.load(Ordering::Acquire);
        let min_valid = self.min_valid_time.load(Ordering::Acquire);
        Some((min.max(min_valid), max))
    }

    /// Go `Head.compactable`: the head spans more than one and a half ranges.
    #[inline]
    pub(crate) fn compactable(&self, chunk_range: i64) -> bool {
        self.time_range()
            .is_some_and(|(min, max)| crate::compact::compactable(min, max, chunk_range))
    }

    /// The out-of-order head range, Go's `MinOOOTime` and `MaxOOOTime` (lock-free).
    #[inline]
    pub(crate) fn out_of_order_range(&self) -> Option<(i64, i64)> {
        if !self.has_ooo_time_range.load(Ordering::Acquire) {
            return None;
        }
        Some((
            self.ooo_min.load(Ordering::Acquire),
            self.ooo_max.load(Ordering::Acquire),
        ))
    }

    /// M-map every active out-of-order chunk and cut it, like Go's
    /// `NewOOOCompactionHead`. Returns the markers to log in the WBL.
    /// Caller holds `gc_mtx` (2) -> `epoch_gate.write()` (3) -> `wbl_mtx` (5).
    pub(crate) fn cut_out_of_order(
        &self,
        chunks_mtx: &Mutex<HeadChunkWriter>,
    ) -> Result<(Vec<crate::WalMmapMarker>, PendingChunkSync)> {
        let options = self.options_for_encoding();
        let mut encoded_items: Vec<(u64, SlotId, Vec<EncodedRun>)> = Vec::new();
        for (s, handle) in self.stripes.iter().enumerate() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if stripe.ooo_series.is_empty() {
                continue;
            }
            for &local in &stripe.ooo_series {
                let idx = local as usize;
                if !stripe.alive[idx] {
                    continue;
                }
                let series = &stripe.series[idx];
                if series.deleted || series.out_of_order.len() == series.ooo_chunk_start {
                    continue;
                }
                let runs = Self::encode_active_ooo_series(series, options)?;
                encoded_items.push((series.reference, SlotId::new_unchecked(s, idx), runs));
            }
        }
        encoded_items.sort_by_key(|&(reference, _, _)| (reference % 16384, reference));
        let mut markers = Vec::new();
        let mut updates: Vec<(SlotId, Vec<DiskChunk>)> = Vec::with_capacity(encoded_items.len());
        let pending_sync = {
            let mut writer = chunks_mtx.lock().unwrap_or_else(PoisonError::into_inner);
            for (reference, slot, runs) in encoded_items {
                let mut disk_chunks = Vec::with_capacity(runs.len());
                for run in runs {
                    let written = writer.write_out_of_order(reference, &run)?;
                    let chunk_reference = written.reference;
                    self.record_new_chunk_file(chunk_reference >> 32);
                    disk_chunks.push(written.into_disk_chunk(run.0, run.1, run.2, true));
                    markers.push(crate::WalMmapMarker {
                        reference,
                        chunk_reference,
                    });
                }
                updates.push((slot, disk_chunks));
            }
            writer.flush()?;
            writer.take_pending_sync()
        };
        if !updates.is_empty() {
            let epoch = self.ensure_mutating_epoch();
            let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
            let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
            let built_gc_cutoff = self
                .current_built_gc_cutoff()
                .or_else(|| self.current_gc_cutoff());
            let mut made_newly_visible = false;
            updates.sort_unstable_by_key(|(slot, _)| *slot);
            let mut i = 0;
            while i < updates.len() {
                let s = updates[i].0.stripe();
                let handle = &self.stripes[s];
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                while i < updates.len() && updates[i].0.stripe() == s {
                    let slot = updates[i].0;
                    let disk_chunks = std::mem::take(&mut updates[i].1);
                    i += 1;
                    let local = slot.local();
                    Self::before_change_in_stripe(
                        handle,
                        &mut stripe,
                        local,
                        epoch,
                        newest_view_epoch,
                        min_valid_time,
                        built_gc_cutoff,
                        options,
                        &mut ws.ws,
                    )?;
                    let series = &mut stripe.series[local];
                    let start = series.ooo_chunk_start;
                    for sample in series.out_of_order.drain(start..) {
                        ws.ws.used = ws.ws.used.saturating_sub(head_value_bytes(&sample.value)?);
                    }
                    if series.out_of_order.is_empty() {
                        series.out_of_order = Vec::new();
                    }
                    series.chunks.extend(disk_chunks);
                    stripe.any_disk_chunks = true;
                    stripe.cache[local] = None;
                    stripe.mark_dirty(slot.local_u32());
                    if !stripe.visible[local].load(Ordering::Relaxed) {
                        made_newly_visible = true;
                    }
                }
            }
            self.cache_generation.fetch_add(1, Ordering::Release);
            if made_newly_visible {
                self.invalidate_visible();
            }
        }
        // Go truncates only chunks up to the newest m-mapped one: those cut
        // here or sealed by earlier commits, not by commits during compaction.
        for handle in self.stripes.iter() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            if stripe.ooo_series.is_empty() {
                continue;
            }
            let ooo_len = stripe.ooo_series.len();
            for pos in 0..ooo_len {
                let idx = stripe.ooo_series[pos] as usize;
                if stripe.alive[idx] {
                    let series = &mut stripe.series[idx];
                    series.ooo_compacted = series.ooo_chunk_start;
                }
            }
        }
        Ok((markers, pending_sync))
    }

    /// Direct-writer convenience helper for unit tests in `src/head/live.rs`.
    #[cfg(test)]
    pub(crate) fn cut_out_of_order_with_writer(
        &self,
        writer: &mut HeadChunkWriter,
    ) -> Result<Vec<crate::WalMmapMarker>> {
        let taken = std::mem::replace(writer, HeadChunkWriter::new(&writer.dir));
        let mtx = Mutex::new(taken);
        let result = self.cut_out_of_order(&mtx);
        *writer = mtx.into_inner().unwrap_or_else(PoisonError::into_inner);
        result.map(|(markers, _)| markers)
    }

    /// Write the out-of-order chunks replay sealed in memory to `writer` on startup.
    pub(crate) fn mmap_sealed_out_of_order(
        &self,
        writer: &mut HeadChunkWriter,
    ) -> Result<Option<u64>> {
        let mut newest = None;
        let mut ooo_runs: Vec<(u64, SlotId, Vec<EncodedRun>)> = Vec::new();
        for (s, handle) in self.stripes.iter().enumerate() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if stripe.ooo_series.is_empty() {
                continue;
            }
            for &local in &stripe.ooo_series {
                let idx = local as usize;
                let series = &stripe.series[idx];
                if series.deleted || series.out_of_order_chunks.is_empty() {
                    continue;
                }
                let mut runs: Vec<EncodedRun> =
                    Vec::with_capacity(series.out_of_order_chunks.len());
                for chunk in &series.out_of_order_chunks {
                    let (min, max) = chunk.bounds(&series.out_of_order);
                    let bytes = match chunk.is_encoded() {
                        true => chunk.data.to_vec(),
                        false => chunk
                            .encode(&series.out_of_order[chunk.range()], None)?
                            .bytes()
                            .to_vec(),
                    };
                    runs.push((min, max, chunk.encoding, bytes));
                }
                ooo_runs.push((series.reference, SlotId::new_unchecked(s, idx), runs));
            }
        }
        ooo_runs.sort_by_key(|&(reference, _, _)| (reference % 16384, reference));
        let mut updates: Vec<(SlotId, Vec<DiskChunk>)> = Vec::with_capacity(ooo_runs.len());
        for (reference, slot, runs) in ooo_runs {
            let mut disk_chunks = Vec::with_capacity(runs.len());
            for run in &runs {
                let written = writer.write_out_of_order(reference, run)?;
                newest = Some(written.reference);
                disk_chunks.push(written.into_disk_chunk(run.0, run.1, run.2, true));
            }
            updates.push((slot, disk_chunks));
        }
        writer.flush()?;
        if !updates.is_empty() {
            let options = self.options_for_encoding();
            let mut made_newly_visible = false;
            updates.sort_unstable_by_key(|(slot, _)| *slot);
            let mut i = 0;
            while i < updates.len() {
                let s = updates[i].0.stripe();
                let mut stripe = self.stripes[s]
                    .data
                    .write()
                    .unwrap_or_else(PoisonError::into_inner);
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                while i < updates.len() && updates[i].0.stripe() == s {
                    let slot = updates[i].0;
                    let disk_chunks = std::mem::take(&mut updates[i].1);
                    i += 1;
                    let local = slot.local();
                    let series = &mut stripe.series[local];
                    let start = series.ooo_chunk_start;
                    for sample in series.out_of_order.drain(..start) {
                        ws.ws.used = ws.ws.used.saturating_sub(head_value_bytes(&sample.value)?);
                    }
                    if series.out_of_order.is_empty() {
                        series.out_of_order = Vec::new();
                    } else if series.out_of_order.capacity() > series.out_of_order.len() * 2 {
                        series.out_of_order.shrink_to_fit();
                    }
                    series.out_of_order_chunks = Vec::new();
                    series.ooo_chunk_start = 0;
                    series.ooo_compacted = 0;
                    series.chunks.extend(disk_chunks);
                    stripe.any_disk_chunks = true;
                    stripe.cache[local] = None;
                    stripe.mark_dirty(slot.local_u32());
                    if !stripe.visible[local].load(Ordering::Relaxed) {
                        made_newly_visible = true;
                    }
                }
            }
            self.cache_generation.fetch_add(1, Ordering::Release);
            if made_newly_visible {
                self.invalidate_visible();
            }
        }
        Ok(newest)
    }

    /// The newest out-of-order chunk reference loaded from `chunks_head`.
    pub(crate) fn newest_out_of_order_chunk(&self) -> Option<u64> {
        let mut newest: Option<u64> = None;
        for handle in self.stripes.iter() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            for &local in &stripe.ooo_series {
                let idx = local as usize;
                if !stripe.alive[idx] {
                    continue;
                }
                for chunk in &stripe.series[idx].chunks {
                    if chunk.out_of_order {
                        newest =
                            Some(newest.map_or(chunk.reference, |old| old.max(chunk.reference)));
                    }
                }
            }
        }
        newest
    }

    /// Replace out-of-order chunks sealed during a commit with their flushed
    /// disk-backed `DiskChunk` entries, freeing their decoded samples from RAM.
    /// Must be called only after `HeadChunkWriter::flush` succeeds.
    fn commit_flushed_out_of_order_slots(
        &self,
        mut chunks: Vec<(SlotId, u64, i64, i64, u8, WrittenHeadChunk)>,
        made_newly_visible: &mut bool,
    ) -> Result<()> {
        if chunks.is_empty() {
            return Ok(());
        }
        chunks.sort_unstable_by_key(|(slot, ..)| *slot);
        let options = self.options_for_encoding();
        // Group owned entries by stripe in ascending stripe order.
        let mut iter = chunks.into_iter().peekable();
        while let Some(&(first_slot, ..)) = iter.peek() {
            let s = first_slot.stripe();
            let handle = &self.stripes[s];
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            let mut touched_locals: Vec<u32> = Vec::new();
            while iter.peek().is_some_and(|(slot, ..)| slot.stripe() == s) {
                let (hint_slot, reference, min_time, max_time, encoding, written) =
                    iter.next().expect("peeked");
                let Some(local) =
                    self.resolve_local_in_stripe(stripe, s, reference, hint_slot.local())
                else {
                    continue;
                };
                stripe.series[local]
                    .chunks
                    .push(written.into_disk_chunk(min_time, max_time, encoding, true));
                touched_locals.push(local as u32);
            }
            touched_locals.sort_unstable();
            touched_locals.dedup();
            for local_u32 in touched_locals {
                let local = local_u32 as usize;
                let series = &mut stripe.series[local];
                let start = series.ooo_chunk_start;
                if start > 0 {
                    for sample in series.out_of_order.drain(..start) {
                        ws.ws.used = ws.ws.used.saturating_sub(head_value_bytes(&sample.value)?);
                    }
                    if series.out_of_order.capacity() > series.out_of_order.len().max(16) * 2 {
                        series.out_of_order.shrink_to_fit();
                    }
                    series.out_of_order_chunks = Vec::new();
                    series.ooo_chunk_start = 0;
                    series.ooo_compacted = 0;
                }
                stripe.any_disk_chunks = true;
                stripe.cache[local] = None;
                stripe.mark_ooo(local_u32);
                handle.has_ooo.store(true, Ordering::Release);
                stripe.mark_dirty(local_u32);
                if !stripe.visible[local].load(Ordering::Relaxed) {
                    *made_newly_visible = true;
                }
            }
        }
        self.cache_generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// The oldest `chunks_head` file sequence still referenced by the head:
    /// chunks loaded at open and chunks written since, like the minimum
    /// m-mapped file in Go's `Head.gc`.
    pub(crate) fn oldest_chunk_file(&self) -> Option<u64> {
        let mut oldest: Option<u64> = None;
        for handle in self.stripes.iter() {
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if !stripe.any_disk_chunks {
                continue;
            }
            for series in &stripe.series {
                for chunk in &series.chunks {
                    let sequence = chunk.reference >> 32;
                    if sequence > 0 && sequence < u64::from(u32::MAX) {
                        oldest = Some(oldest.map_or(sequence, |old| old.min(sequence)));
                    }
                }
            }
        }
        oldest
    }
}

impl HeadChunkWriter {
    /// The sequence of the file being written, like Go's `curFileSequence`,
    /// which is unset until this session writes a chunk.
    pub(crate) fn current_sequence(&self) -> Option<u64> {
        self.file.as_ref().map(|open| open.sequence)
    }

    /// Prepare Go `ChunkDiskMapper.Truncate(fileNo)` without running
    /// `sync_all()`, `sync_dir()`, `read_dir()`, or `remove_file()` under the lock.
    pub(crate) fn prepare_truncate(&mut self, sequence: u64) -> Result<TruncateChunkPlan> {
        let delete_below = match self.current_sequence() {
            Some(current) => sequence.min(current),
            None => sequence.min(self.sequence.saturating_add(1)),
        };
        if self.file.as_ref().is_some_and(|open| open.offset > 8) {
            let mut open = self.file.take().expect("checked above");
            std::io::Write::flush(&mut open.writer)?;
            // `open.reader` drops here while `open.writer` (and its 4 MiB
            // buffer) moves to `pending_sync` to sync and drop outside the lock.
            self.pending_sync.files.push((open.sequence, open.writer));
            self.cut_pending = true;
        }
        let pending_sync = self.take_pending_sync();
        Ok(TruncateChunkPlan {
            dir: self.dir.clone(),
            delete_below,
            pending_sync,
        })
    }
}

/// Delete `chunks_head` segment files strictly below `delete_below` in
/// ascending sequence order, outside locks. On Windows, if an external opener
/// without `FILE_SHARE_DELETE` prevents deleting a file, stop deleting and
/// defer that file and every newer candidate into `retired` in sequence order
/// so `chunks_head` never develops a sequence gap.
pub(crate) fn remove_head_chunk_files(
    dir: &Path,
    delete_below: u64,
    retired: &mut Vec<std::path::PathBuf>,
) -> Result<()> {
    if delete_below == 0 {
        return Ok(());
    }
    let mut files: Vec<(u64, std::path::PathBuf)> = match fs::read_dir(dir) {
        Ok(entries) => entries
            .filter_map(|entry| {
                let entry = entry.ok()?;
                let number = entry.file_name().to_str()?.parse::<u64>().ok()?;
                Some((number, entry.path()))
            })
            .collect(),
        Err(_) => Vec::new(),
    };
    files.sort();
    #[cfg(windows)]
    let mut defer = false;
    for (number, path) in files {
        if number >= delete_below {
            break;
        }
        #[cfg(windows)]
        if defer {
            if !retired.contains(&path) {
                retired.push(path);
            }
            continue;
        }
        #[cfg(windows)]
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::PermissionDenied
                    || error.raw_os_error() == Some(32) =>
            {
                defer = true;
                if !retired.contains(&path) {
                    retired.push(path);
                }
            }
            Err(error) => return Err(error.into()),
        }
        #[cfg(not(windows))]
        {
            let _ = &retired;
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

impl LiveHead {
    /// Snapshot `wal_expiries` entries with `keep_until >= mint` under Rank 13
    /// (`wal_expiries_mtx`) for streaming `truncate_wal` (~0 ms global hold!).
    pub(crate) fn snapshot_wal_expiries_keep(
        &self,
        mint: i64,
    ) -> std::collections::HashSet<u64, RefBuildHasher> {
        let state = self
            .wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut keep = std::collections::HashSet::with_hasher(RefBuildHasher);
        for (&reference, &keep_until) in &state.expiries {
            if keep_until >= mint {
                keep.insert(reference);
            }
        }
        keep
    }

    #[cfg(test)]
    pub(crate) fn checkpoint_keep_refs(&self, mint: i64) -> Vec<u64> {
        let mut keep = Vec::with_capacity(self.live_count());
        {
            let state = self
                .wal_expiries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (&reference, &keep_until) in &state.expiries {
                if keep_until >= mint {
                    keep.push(reference);
                }
            }
        }
        let oldest_open = self.appenders.oldest_open();
        let zero_owner = self.position(0);
        for (s, handle) in self.stripes.iter().enumerate() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            let appended = stripe
                .appended_exemplar_times
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (local, series) in stripe.series.iter().enumerate() {
                if !stripe.alive[local] {
                    continue;
                }
                let kept = Self::pending_commit_in_stripe(&stripe, local, oldest_open)
                    || stripe.newest[local].is_none_or(|newest| newest >= mint)
                    || exemplar_keeps(&appended, local as u32, series, mint)
                    || !series.out_of_order.is_empty()
                    || series.chunks.iter().any(|chunk| chunk.out_of_order);
                if !kept {
                    continue;
                }
                keep.push(series.reference);
                if series.zero_alias && zero_owner == Some(SlotId::new_unchecked(s, local)) {
                    keep.push(0);
                }
                if let Some(aliases) = &series.aliases {
                    keep.extend(aliases.iter().copied());
                }
            }
        }
        keep
    }

    #[cfg(test)]
    pub(crate) fn checkpoint_keep(&self, mint: i64) -> std::collections::HashSet<u64> {
        self.checkpoint_keep_refs(mint).into_iter().collect()
    }
}

impl LiveHead {
    /// Mark `local` in an already-locked stripe as used by appender `id`.
    /// Lock order: Rank 6 (`SeriesStripe.read()`) -> Rank 15 (`appenders`, only on `first_touch`).
    #[inline]
    pub(crate) fn mark_used_in_stripe(
        &self,
        stripe: &SeriesStripe,
        local: usize,
        id: u64,
        first_touch: bool,
    ) {
        if first_touch {
            self.appenders.mark_open(id);
        }
        stripe.mark_used(local, id);
    }

    /// Go `isolation.newAppendID(minValidTime)`.
    pub(crate) fn register_append_time(&self, id: u64, min_valid: i64) {
        self.appenders.register_append_time(id, min_valid);
    }

    // Whether an active open appender may hold samples for this series: one at
    // or before the newest appender that touched it. Never misses one.
    #[inline]
    fn pending_commit_in_stripe(
        stripe: &SeriesStripe,
        local: usize,
        oldest_open: Option<u64>,
    ) -> bool {
        let last = stripe.used_at(local);
        last != 0 && oldest_open.is_some_and(|oldest| oldest <= last)
    }
}

type KeptVersionMap = HashMap<u32, Vec<(u64, u64, crate::head::BuiltSeries)>, RefBuildHasher>;

/// Kept series versions released when a live view drops, dropped outside the
/// state lock.
#[derive(Default)]
pub(crate) struct ReleasedVersions {
    _maps: Vec<KeptVersionMap>,
    _entries: Vec<(u64, u64, crate::head::BuiltSeries)>,
}

/// Freed head payloads moved out of [`LiveHead`] during truncation and
/// slot reclamation so callers drop them after releasing locks.
#[derive(Default)]
pub(crate) struct Truncated {
    labels: Vec<Arc<[(String, String)]>>,
    finished: Vec<Finished>,
    chunk_bytes: Vec<Arc<[u8]>>,
    empty_in_order_chunks: Vec<Vec<ReplayedChunk>>,
    disk_chunk_vecs: Vec<Vec<DiskChunk>>,
    scalars: Vec<crate::scalar_chunk::ScalarChunk<crate::encode::BitBytes>>,
    snapshot_heads: Vec<crate::chunk_snapshot::SnapshotHead>,
    samples: Vec<HeadSample>,
    sample_vecs: Vec<Vec<HeadSample>>,
    tombstone_vecs: Vec<Vec<RangeInclusive<i64>>>,
    // Keep existing `Box` allocations intact instead of unboxing under the lock.
    #[allow(clippy::vec_box)]
    pub(super) metadata: Vec<Box<(u8, String, String)>>,
    #[allow(clippy::box_collection, clippy::vec_box)]
    aliases: Vec<Box<Vec<u64>>>,
    #[allow(clippy::vec_box)]
    histogram_seeds: Vec<Box<(HeadValue, bool)>>,
    index: Option<(Vec<SlotId>, Arc<HeadIndex>)>,
    visible_positions: Option<(Arc<Vec<SlotId>>, Arc<HeadIndex>)>,
    pub(super) old_series: Vec<Vec<PendingSeries>>,
    pub(super) old_cache: Vec<Vec<Option<Option<Finished>>>>,
    // Computed during `truncate_memory_into` so `truncate_chunk_files` does
    // not rescan every series under the lock (`None` when not scanned).
    oldest_chunk_file: Option<Option<u64>>,
    // Primary and alias references deleted during this GC/eviction pass so
    // `forget_deleted_series` prunes `pending_series_mtx` (Rank 9) without
    // acquiring `RefStripe` (Rank 7).
    deleted_refs: Vec<u64>,
}

// Minimum number of free slots across stripes before automatic collapse-reclaim
// compacts stripes and shrinks oversized backing allocations.
const RECLAIM_MIN_FREE: usize = 64;

impl Truncated {
    pub(crate) fn oldest_chunk_file(&self) -> Option<Option<u64>> {
        self.oldest_chunk_file
    }

    pub(crate) fn deleted_refs(&self) -> &[u64] {
        &self.deleted_refs
    }
    // Release disk-backed `chunks_head` file handles before
    // `truncate_chunk_files` runs while keeping heap deallocations deferred
    // outside the state lock.
    pub(super) fn push_finished(&mut self, mut finished: Finished, release_disk_handles: bool) {
        if release_disk_handles && let Some(series) = Arc::get_mut(&mut finished.series) {
            for chunk in series.chunks.drain(..) {
                if let HeadChunkData::Owned(bytes) = chunk.data {
                    self.chunk_bytes.push(bytes);
                }
            }
        }
        self.finished.push(finished);
    }

    // Move every heap-owning field out of a deleted `PendingSeries` in place
    // so the slot holds zero heap allocations while waiting in `free_slots`,
    // releasing disk-backed `HeadChunkFile` handles immediately and deferring
    // heap deallocations until `Truncated` drops outside the state lock.
    pub(super) fn clear_series(&mut self, series: &mut PendingSeries) {
        series.deleted = true;
        series.reference = 0;
        series.zero_alias = false;
        series.last_exemplar_timestamp = None;
        let labels = std::mem::replace(&mut series.labels, empty_labels_arc());
        if !labels.is_empty() {
            self.labels.push(labels);
        }
        let in_order_chunks = std::mem::take(&mut series.in_order_chunks);
        if in_order_chunks.capacity() > 0 {
            self.empty_in_order_chunks.push(in_order_chunks);
        }
        let mut chunks = std::mem::take(&mut series.chunks);
        if chunks.capacity() > 0 {
            for chunk in chunks.drain(..) {
                if let HeadChunkData::Owned(bytes) = chunk.chunk.data {
                    self.chunk_bytes.push(bytes);
                }
            }
            self.disk_chunk_vecs.push(chunks);
        }
        let in_order = std::mem::take(&mut series.in_order);
        if in_order.capacity() > 0 {
            self.sample_vecs.push(in_order);
        }
        if let Some(scalar) = series.scalar_chunk.take() {
            self.scalars.push(scalar);
        }
        series.scalar_charged = 0;
        series.scalar_last = 0;
        series.last_in_order = None;
        let out_of_order = std::mem::take(&mut series.out_of_order);
        if out_of_order.capacity() > 0 {
            self.sample_vecs.push(out_of_order);
        }
        series.ooo_chunk_start = 0;
        series.ooo_compacted = 0;
        let out_of_order_chunks = std::mem::take(&mut series.out_of_order_chunks);
        if out_of_order_chunks.capacity() > 0 {
            self.empty_in_order_chunks.push(out_of_order_chunks);
        }
        let tombstones = std::mem::take(&mut series.tombstones);
        if tombstones.capacity() > 0 {
            self.tombstone_vecs.push(tombstones);
        }
        series.tombstones_canonical = true;
        if let Some(head) = series.snapshot_head.take() {
            self.snapshot_heads.push(head);
        }
        series.from_snapshot = false;
        series.restored_state = None;
        series.persisted_max = None;
        if let Some(metadata) = series.metadata.take() {
            self.metadata.push(metadata);
        }
        if let Some(aliases) = series.aliases.take() {
            self.aliases.push(aliases);
        }
        if let Some(seed) = series.histogram_seed.take() {
            self.histogram_seeds.push(seed);
        }
        series.histogram_reset_header = None;
    }

    // Move every heap-owning field out of an owned deleted `PendingSeries` so
    // dropping the stack shell performs no deallocations under the state lock.
    pub(super) fn push_series(&mut self, mut series: PendingSeries) {
        self.clear_series(&mut series);
    }
}

/// State carried across the 3 phases of unlocked `truncate_memory`:
/// Phase 1 (~2 µs under `epoch_gate.write()`) -> Phase 2 (stripe-by-stripe
/// under `gc_mtx` only) -> Phase 3a (~2 µs under `epoch_gate.write()`) ->
/// Phase 3b (order prune / expiries / shrink under `gc_mtx` only).
pub(crate) struct TruncateMemoryPlan {
    mint: i64,
    gc_epoch: u64,
    pre_min_valid_time: i64,
    pre_built_gc_cutoff: Option<i64>,
    pre_gc_newest_view_epoch: u64,
    gc_cutoff_raised: bool,
    base_tombstone_cutoff: i64,
    deleted_refs: Vec<u64>,
    actual_min: Option<i64>,
    surviving_without_in_order: bool,
    oldest_chunk_file: Option<u64>,
}

/// Finalized post-GC metadata returned by Phase 3a (`finish_truncate_memory_fenced`)
/// for Phase 3b (`finish_truncate_memory_unlocked`) to apply outside `epoch_gate`.
pub(crate) struct TruncateMemoryPost {
    pub(crate) deleted_refs: Vec<u64>,
    pub(crate) keep_until: i64,
    pub(crate) oldest_chunk_file: Option<u64>,
    pub(crate) raised_to: Option<i64>,
    pub(crate) prune_cutoff_epoch: u64,
}

/// Output of one per-stripe stale-series eviction pass (Hazard 7, `#140`).
#[derive(Default)]
pub(crate) struct StripeStaleEviction {
    pub(crate) deleted_refs: Vec<u64>,
    pub(crate) expiries: Vec<(u64, i64)>,
    pub(crate) max_stale_expiry: Option<i64>,
    pub(crate) garbage: Truncated,
}

/// State carried across the 3 phases of unlocked `truncate_out_of_order`.
pub(crate) struct TruncateOooPlan {
    last: u64,
    mint: i64,
    new_gc_cutoff: Option<i64>,
    gc_cutoff_raised: bool,
    base_tombstone_cutoff: i64,
    any_changed: bool,
    range: Option<RangeInclusive<i64>>,
    ooo_candidates: Vec<Vec<u32>>,
    deleted_count: usize,
    deleted_refs: Vec<u64>,
    oldest_ooo_chunk_file: Option<u64>,
    oldest_in_order: Option<Option<u64>>,
    oldest_chunk_file: Option<Option<u64>>,
    actual_in_order_min: Option<i64>,
    surviving_without_in_order: bool,
}

/// Finalized post-OOO-GC metadata returned by Phase 3a
/// (`finish_truncate_out_of_order_fenced`) for Phase 3b
/// (`finish_truncate_out_of_order_unlocked`) to apply outside `epoch_gate`.
pub(crate) struct TruncateOooPost {
    pub(crate) any_changed: bool,
    pub(crate) deleted_refs: Vec<u64>,
    pub(crate) keep_until: i64,
    pub(crate) oldest_chunk_file: Option<Option<u64>>,
    pub(crate) raised_to: Option<i64>,
    pub(crate) prune_cutoff_epoch: u64,
}

impl LiveHead {
    /// Go `Head.truncateMemory(mint)` followed by its `gc`: drop in-order data
    /// before `mint`, which a block now holds, and delete series left without
    /// data. Head chunks never cross a block range boundary, so dropping the
    /// samples before an aligned `mint` drops whole chunks, as Go does.
    ///
    /// Deleted series keep their WAL records in checkpoints until a later
    /// truncation passes the head minimum they were deleted at, like Go's
    /// `walExpiries`. Appends with their labels create new series. Returns
    /// whether series slots changed (which appenders must notice) and
    /// freed payloads to drop after releasing locks.
    ///
    /// Direct sequential wrapper for unit tests; [`crate::Db::compact`] runs
    /// the 3 phases with `epoch_gate.write()` dropped across Phase 2 and 3b.
    #[cfg(test)]
    pub(crate) fn truncate_memory(&self, mint: i64) -> Result<(bool, Truncated)> {
        let mut garbage = Truncated::default();
        let mut plan = self.begin_truncate_memory(mint, &mut garbage)?;
        if let Err(error) = self.truncate_memory_stripes(&mut plan, Some(&mut garbage)) {
            let post = self.abort_truncate_memory_fenced(plan, &mut garbage);
            self.abort_truncate_memory_unlocked(post, &mut garbage);
            return Err(error);
        }
        let post = self.finish_truncate_memory_fenced(plan, &mut garbage);
        self.finish_truncate_memory_unlocked(post, &mut garbage);
        let moved = if self.needs_reclaim_or_empty() {
            self.reclaim_or_clear_empty_fenced(&mut garbage)?
        } else {
            if !self.has_active_views() {
                self.clear_empty_stripes_unlocked(&mut garbage);
            }
            false
        };
        Ok((moved, garbage))
    }

    fn series_affected_by_truncation(
        stripe: &SeriesStripe,
        local: usize,
        mint: i64,
        base_tombstone_cutoff: i64,
        gc_cutoff_raised: bool,
        oldest_open: Option<u64>,
    ) -> bool {
        let series = &stripe.series[local];
        if !series.in_order.is_empty() && series.in_order[0].timestamp < mint {
            return true;
        }
        let open = series.scalar_chunk.is_some();
        let count = series.in_order_chunks.len();
        if count > 0 {
            let open_max = series
                .scalar_chunk
                .as_ref()
                .map_or(i64::MIN, |c| c.max_time());
            for (pos, chunk) in series.in_order_chunks.iter().enumerate() {
                let is_open = open && pos == count - 1;
                let max = if is_open { open_max } else { chunk.max_time };
                if (chunk.is_encoded() || is_open) && max < mint {
                    return true;
                }
            }
        }
        if !series.chunks.is_empty()
            && series
                .chunks
                .iter()
                .any(|chunk| !chunk.out_of_order && chunk.chunk.max_time < mint)
        {
            return true;
        }
        if series.snapshot_head.is_some() {
            return true;
        }
        if !series.tombstones.is_empty() {
            let tombstone_cutoff = Self::series_tombstone_cutoff(series, base_tombstone_cutoff);
            if gc_cutoff_raised
                || series
                    .tombstones
                    .iter()
                    .any(|stone| *stone.end() < tombstone_cutoff)
            {
                return true;
            }
        }
        if gc_cutoff_raised && series.last_exemplar_timestamp.is_some() {
            return true;
        }
        let is_pending = Self::pending_commit_in_stripe(stripe, local, oldest_open);
        let has_data = !series.in_order.is_empty()
            || series.scalar_chunk.is_some()
            || series
                .in_order_chunks
                .iter()
                .any(|chunk| chunk.is_encoded())
            || !series.chunks.is_empty()
            || !series.out_of_order.is_empty()
            || is_pending;
        if !has_data {
            let appended = stripe
                .appended_exemplar_times
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !exemplar_keeps(&appended, local as u32, series, mint) {
                return true;
            }
        }
        false
    }

    fn delete_series_slot_in_stripe(
        &self,
        stripe: &mut SeriesStripe,
        slot: SlotId,
        epoch: u64,
        release_disk_handles: bool,
        garbage: &mut Truncated,
    ) {
        let local = slot.local();
        let local_u32 = slot.local_u32();
        let hash = stripe.series[local].label_hash;
        stripe.remove_label(hash, local_u32);
        stripe.used[local].store(0, Ordering::Relaxed);
        garbage.clear_series(&mut stripe.series[local]);
        if let Some(Some(finished)) = stripe.cache[local].take() {
            garbage.push_finished(finished, release_disk_handles);
        }
        stripe.alive[local] = false;
        stripe.live_count -= 1;
        self.total_live.fetch_sub(1, Ordering::Release);
        if !stripe.empty_candidates.is_empty() {
            stripe.empty_candidates.remove(&local_u32);
        }
        stripe.newest[local] = None;
        stripe.is_dirty[local] = false;
        stripe.visible[local].store(false, Ordering::Relaxed);
        stripe.changed[local] = epoch;
        let appended = stripe
            .appended_exemplar_times
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if !appended.is_empty() {
            appended.remove(&local_u32);
        }
        stripe.free_slots.push(local_u32);
    }

    fn total_free_slots(&self) -> usize {
        self.stripes
            .iter()
            .map(|handle| {
                handle
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .free_slots
                    .len()
            })
            .sum()
    }

    fn should_reclaim(&self) -> bool {
        let free = self.total_free_slots();
        let live = self.live_count();
        free >= RECLAIM_MIN_FREE && free > live.saturating_mul(2)
    }

    pub(crate) fn has_active_views(&self) -> bool {
        !self
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .views
            .is_empty()
    }

    fn clear_empty_head(&self, garbage: &mut Truncated) {
        debug_assert_eq!(self.live_count(), 0);
        let _ = self.ensure_mutating_epoch();
        let options = self.options_for_encoding();
        for handle in self.stripes.iter() {
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            if !stripe.series.is_empty() || stripe.series.capacity() > 0 {
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                stripe.clear_empty(&mut ws.ws, garbage);
                handle.sync_atomics(&stripe);
            }
        }
        for ref_stripe in self.ref_stripes.iter() {
            ref_stripe
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .clear_and_shrink();
        }
        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear(Some(&mut garbage.labels));
        self.slot_epoch.fetch_add(1, Ordering::Release);
        self.cache_generation.fetch_add(1, Ordering::Release);
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(index) = view.index.take() {
                garbage.index = Some(index);
            }
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                garbage.visible_positions = Some(visible);
            }
            view.published = None;
            view.view_generation += 1;
            view.last_view = std::sync::Weak::new();
            self.has_last_view.store(false, Ordering::Release);
        }
    }

    fn shrink_oversized_tables(&self) {
        for ref_stripe in self.ref_stripes.iter() {
            ref_stripe
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .shrink_if_oversized();
        }
        for handle in self.stripes.iter() {
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            stripe.shrink_label_index_if_oversized();
        }
    }

    // Free backing vectors of completely empty stripes without moving any
    // surviving series or bumping `slot_epoch`, once `should_reclaim()` has
    // already had a chance to run on collapse. Safe outside `epoch_gate.write()`
    // because we re-check `stripe.live_count == 0 && stripe.kept.is_empty()`
    // inside `SeriesStripe[s].write()`.
    pub(crate) fn clear_empty_stripes_unlocked(&self, garbage: &mut Truncated) {
        let options = self.options_for_encoding();
        for handle in self.stripes.iter() {
            if handle.live_count.load(Ordering::Acquire) != 0
                || handle.has_kept.load(Ordering::Acquire)
            {
                continue;
            }
            let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            if stripe.live_count == 0 && stripe.kept.is_empty() && !stripe.series.is_empty() {
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                stripe.clear_empty(&mut ws.ws, garbage);
                handle.sync_atomics(&stripe);
            }
        }
    }

    /// Whether the head collapsed completely or has enough dead slots to
    /// warrant a brief fenced `reclaim` / `clear_empty_head`.
    pub(crate) fn needs_reclaim_or_empty(&self) -> bool {
        if self.live_count() == 0 {
            return self.stripes.iter().any(|handle| {
                let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
                !stripe.series.is_empty() || stripe.series.capacity() > 0
            });
        }
        !self.has_active_views() && self.should_reclaim()
    }

    /// Run `clear_empty_head` or `reclaim` under `epoch_gate.write()` after
    /// `wait_for_view_scans()`, re-checking conditions in case concurrent
    /// commits or views arrived before acquiring `epoch_gate.write()`.
    pub(crate) fn reclaim_or_clear_empty_fenced(&self, garbage: &mut Truncated) -> Result<bool> {
        if self.live_count() == 0 {
            if self.stripes.iter().any(|handle| {
                let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
                !stripe.series.is_empty() || stripe.series.capacity() > 0
            }) {
                self.clear_empty_head(garbage);
                return Ok(true);
            }
            return Ok(false);
        }
        if !self.has_active_views() {
            if self.should_reclaim() {
                return self.reclaim(garbage);
            }
            self.clear_empty_stripes_unlocked(garbage);
        }
        Ok(false)
    }

    fn record_wal_expiries(&self, refs: &[u64], keep_until: i64) {
        if refs.is_empty() {
            return;
        }
        let mut state = self
            .wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.expiries.reserve(refs.len());
        for &reference in refs {
            state.expiries.insert(reference, keep_until);
        }
    }

    /// Phase 1 of unlocked `truncate_memory` (~2 µs under `gc_mtx` +
    /// `epoch_gate.write()`): bumps the view epoch if needed, raises
    /// `min_valid_time` / `gc_cutoff` / `time_range.start` to `mint`, publishes
    /// GC atomics, resets concurrent accumulators, and sets `gc_in_progress = true`.
    /// Caller drops `epoch_gate.write()` immediately after this returns!
    pub(crate) fn begin_truncate_memory(
        &self,
        mint: i64,
        garbage: &mut Truncated,
    ) -> Result<TruncateMemoryPlan> {
        let has_views = self.has_active_views();
        if has_views && self.synced_minimum().is_none() {
            // Ensure `built_min` and `built_gc_cutoff` reflect pre-truncation
            // state before per-series `before_change` builds kept versions.
            let _ = self.sync_minimum();
        }
        let pre_min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let pre_built_gc_cutoff = self
            .current_built_gc_cutoff()
            .or_else(|| self.current_gc_cutoff());
        let old_gc_cutoff = self.current_gc_cutoff();
        let new_gc_cutoff = old_gc_cutoff.map(|cutoff| cutoff.max(mint));
        let gc_cutoff_raised = new_gc_cutoff != old_gc_cutoff;
        let base_tombstone_cutoff = new_gc_cutoff.unwrap_or(i64::MAX);

        let (gc_epoch, pre_gc_newest_view_epoch, dropped_published) = {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            let pre_newest = *view.views.keys().next_back().unwrap_or(&0);
            if view.bump {
                view.epoch += 1;
                view.bump = false;
                self.current_epoch.store(view.epoch, Ordering::Release);
                self.bump_needed.store(false, Ordering::Release);
            }
            let gc_epoch = view.epoch;
            let dropped_published = view.published.take();
            view.last_view = std::sync::Weak::new();
            view.view_generation += 1;
            self.has_last_view.store(false, Ordering::Release);
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                garbage.visible_positions = Some(visible);
            }
            (gc_epoch, pre_newest, dropped_published)
        };
        drop(dropped_published);

        // Publish pre-GC and target cutoffs for Hazards 1, 3, and 4.
        self.gc_truncation_mint.store(mint, Ordering::Release);
        self.gc_epoch.store(gc_epoch, Ordering::Release);
        self.gc_pre_min_valid
            .store(pre_min_valid_time, Ordering::Release);
        match pre_built_gc_cutoff {
            Some(v) => {
                self.gc_pre_gc_cutoff.store(v, Ordering::Release);
                self.gc_pre_has_gc_cutoff.store(true, Ordering::Release);
            }
            None => self.gc_pre_has_gc_cutoff.store(false, Ordering::Release),
        }
        self.gc_pre_newest_view_epoch
            .store(pre_gc_newest_view_epoch, Ordering::Release);
        match new_gc_cutoff {
            Some(v) => {
                self.gc_new_gc_cutoff.store(v, Ordering::Release);
                self.gc_new_has_gc_cutoff.store(true, Ordering::Release);
            }
            None => self.gc_new_has_gc_cutoff.store(false, Ordering::Release),
        }
        self.gc_cutoff_raised
            .store(gc_cutoff_raised, Ordering::Release);

        // Reset concurrent accumulators (Hazards 4, 5, 6).
        self.gc_concurrent_min.store(i64::MAX, Ordering::Release);
        self.gc_concurrent_without_in_order
            .store(false, Ordering::Release);
        self.gc_min_new_chunk_file
            .store(u64::MAX, Ordering::Release);
        self.gc_eager_deleted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();

        // Raise `min_valid_time`, `gc_cutoff`, and `time_range.start` to `mint`
        // atomically before releasing `epoch_gate.write()` so mid-GC views see
        // the exact post-compaction boundary (`>= mint`).
        self.set_gc_cutoff(new_gc_cutoff);
        let raw_time_range = self.has_time_range.load(Ordering::Acquire).then(|| {
            (
                self.head_min.load(Ordering::Acquire),
                self.head_max.load(Ordering::Acquire),
            )
        });
        let cur_min_valid = pre_min_valid_time.max(mint);
        self.min_valid_time.store(cur_min_valid, Ordering::Release);
        let cur_time_range = raw_time_range.map(|(lo, hi)| {
            if lo < mint {
                mint..=hi.max(mint)
            } else {
                lo..=hi
            }
        });
        if let Some(ref r) = cur_time_range {
            self.set_in_order_time_range(Some(r.clone()));
        }
        let next_built_min = cur_time_range
            .as_ref()
            .map(|r| (*r.start()).max(cur_min_valid));
        let next_built_gc_cutoff = next_built_min.and(new_gc_cutoff);
        let orphan_cutoff = next_built_min.unwrap_or(i64::MAX);
        {
            let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
            bounds.built_min = next_built_min;
            bounds.built_gc_cutoff = next_built_gc_cutoff;
            if !bounds.orphan_tombstones.is_empty() {
                bounds.orphan_tombstones.retain_mut(|(_, set)| {
                    set.truncate_before(orphan_cutoff);
                    !set.as_slice().is_empty()
                });
            }
        }
        self.set_built_cutoffs(next_built_min, next_built_gc_cutoff);

        // Publish `gc_in_progress = true` last with Release ordering.
        self.gc_in_progress.store(true, Ordering::Release);

        Ok(TruncateMemoryPlan {
            mint,
            gc_epoch,
            pre_min_valid_time,
            pre_built_gc_cutoff,
            pre_gc_newest_view_epoch,
            gc_cutoff_raised,
            base_tombstone_cutoff,
            deleted_refs: Vec::new(),
            actual_min: None,
            surviving_without_in_order: false,
            oldest_chunk_file: None,
        })
    }

    /// Phase 2 of unlocked `truncate_memory`: walks stripes `0..512` one at a
    /// time under `gc_mtx` ONLY (NO `epoch_gate` held!).
    ///
    /// Reads `appenders.oldest_open_atomic()` *inside* each `SeriesStripe[s].write()`
    /// so a series opened concurrently after Phase 1 is never evicted, and drops
    /// per-stripe `Truncated` payloads strictly outside all locks (or moves them
    /// into `defer_garbage` when the caller wants deferred-drop verification).
    pub(crate) fn truncate_memory_stripes(
        &self,
        plan: &mut TruncateMemoryPlan,
        mut defer_garbage: Option<&mut Truncated>,
    ) -> Result<()> {
        let mint = plan.mint;
        let gc_epoch = plan.gc_epoch;
        let pre_min_valid_time = plan.pre_min_valid_time;
        let pre_built_gc_cutoff = plan.pre_built_gc_cutoff;
        let pre_gc_newest = plan.pre_gc_newest_view_epoch;
        let gc_cutoff_raised = plan.gc_cutoff_raised;
        let base_tombstone_cutoff = plan.base_tombstone_cutoff;
        let options = self.options_for_encoding();

        for s in 0..NUM_STRIPES {
            if s == NUM_STRIPES / 2 {
                crate::compact::crash_point("head truncate_memory mid phase 2");
            }
            let handle = &self.stripes[s];
            let mut local_garbage = Truncated::default();
            let stripe_garbage: &mut Truncated = match defer_garbage.as_deref_mut() {
                Some(outer) => outer,
                None => &mut local_garbage,
            };
            let mut stripe_err: Option<Error> = None;
            let mut stripe_actual_min: Option<i64> = None;
            {
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                let count = stripe.series.len();
                if count == 0 {
                    stripe.truncated_to = stripe.truncated_to.max(mint);
                    handle
                        .truncated_to
                        .store(stripe.truncated_to, Ordering::Release);
                    continue;
                }
                // CRITICAL: read `oldest_open_atomic()` *inside* `SeriesStripe[s].write()`
                // so a series opened concurrently after Phase 1 is never evicted!
                let oldest_open = self.appenders.oldest_open_atomic();
                let has_pre_gc_views =
                    pre_gc_newest > 0 && self.newest_view_epoch.load(Ordering::Acquire) > 0;
                let had_disk_chunks = stripe.any_disk_chunks;
                let mut stripe_any_disk_chunks = false;
                let mut stripe_in_order_disk_chunk_count = 0usize;
                let mut stripe_oldest_in_order_chunk_file: Option<u64> = None;
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);

                for local in 0..count {
                    if !stripe.alive[local] {
                        continue;
                    }
                    let slot = SlotId::new_unchecked(s, local);
                    let local_u32 = local as u32;
                    // Fast path for the common surviving 1- or 2-chunk open float
                    // series with no histograms, persisted chunks, snapshot head, or
                    // tombstones.
                    {
                        let series = &stripe.series[local];
                        if series.in_order.is_empty()
                            && series.chunks.is_empty()
                            && series.snapshot_head.is_none()
                            && series.tombstones.is_empty()
                            && let Some(scalar) = &series.scalar_chunk
                        {
                            let len = series.in_order_chunks.len();
                            if len == 1 && scalar.max_time() >= mint {
                                let series_min = scalar.min_time();
                                stripe_actual_min = Some(
                                    stripe_actual_min.map_or(series_min, |min| min.min(series_min)),
                                );
                                stripe.series[local].truncated_to =
                                    stripe.series[local].truncated_to.max(mint);
                                continue;
                            }
                            if len == 2
                                && scalar.max_time() >= mint
                                && series.in_order_chunks[0].is_encoded()
                            {
                                if series.in_order_chunks[0].max_time >= mint {
                                    let series_min =
                                        series.in_order_chunks[0].min_time.min(scalar.min_time());
                                    stripe_actual_min = Some(
                                        stripe_actual_min
                                            .map_or(series_min, |min| min.min(series_min)),
                                    );
                                    stripe.series[local].truncated_to =
                                        stripe.series[local].truncated_to.max(mint);
                                    continue;
                                }
                                if has_pre_gc_views
                                    && stripe.changed[local] <= pre_gc_newest
                                    && let Err(error) = Self::before_change_in_stripe(
                                        handle,
                                        &mut stripe,
                                        local,
                                        gc_epoch,
                                        pre_gc_newest,
                                        pre_min_valid_time,
                                        pre_built_gc_cutoff,
                                        options,
                                        &mut ws.ws,
                                    )
                                {
                                    stripe_err = Some(error);
                                    break;
                                }
                                let series = &mut stripe.series[local];
                                let was_ready = series.is_mmap_ready();
                                let old = series.in_order_chunks.swap_remove(0);
                                ws.ws.used = ws.ws.used.saturating_sub(old.data.len());
                                if !old.data.is_empty() {
                                    stripe_garbage.chunk_bytes.push(old.data.into_bytes());
                                }
                                let now_ready = series.is_mmap_ready();
                                series.truncated_to = series.truncated_to.max(mint);
                                let series_min = series
                                    .scalar_chunk
                                    .as_ref()
                                    .expect("scalar chunk")
                                    .min_time();
                                stripe_actual_min = Some(
                                    stripe_actual_min.map_or(series_min, |min| min.min(series_min)),
                                );
                                stripe.update_mmap_ready(was_ready, now_ready);
                                stripe.changed[local] = stripe.changed[local].max(gc_epoch);
                                stripe.mark_dirty(local_u32);
                                continue;
                            }
                        }
                    }

                    let already_truncated = stripe.series[local].truncated_to >= mint;
                    if !already_truncated
                        && has_pre_gc_views
                        && stripe.changed[local] <= pre_gc_newest
                        && Self::series_affected_by_truncation(
                            &stripe,
                            local,
                            mint,
                            base_tombstone_cutoff,
                            gc_cutoff_raised,
                            oldest_open,
                        )
                        && let Err(error) = Self::before_change_in_stripe(
                            handle,
                            &mut stripe,
                            local,
                            gc_epoch,
                            pre_gc_newest,
                            pre_min_valid_time,
                            pre_built_gc_cutoff,
                            options,
                            &mut ws.ws,
                        )
                    {
                        stripe_err = Some(error);
                        break;
                    }
                    let series = &mut stripe.series[local];
                    let was_ready = series.is_mmap_ready();
                    let mut changed = false;
                    if !already_truncated {
                        let dropped = if series.in_order.is_empty() {
                            0
                        } else {
                            series
                                .in_order
                                .partition_point(|sample| sample.timestamp < mint)
                        };
                        if dropped > 0 {
                            // Go's appender keeps the last dropped histogram as its state.
                            series.histogram_reset_header = None;
                            if dropped < series.in_order.len() {
                                let last = &series.in_order[dropped - 1];
                                let gauge = match &last.value {
                                    HeadValue::Histogram(h) => {
                                        h.counter_reset_hint == crate::CounterResetHint::Gauge
                                    }
                                    HeadValue::FloatHistogram(h) => {
                                        h.counter_reset_hint == crate::CounterResetHint::Gauge
                                    }
                                    HeadValue::Float(_) => false,
                                };
                                if !matches!(last.value, HeadValue::Float(_)) {
                                    series.histogram_seed =
                                        Some(Box::new((last.value.clone(), gauge)));
                                }
                            } else {
                                series.histogram_seed = None;
                            }
                            for sample in series.in_order.drain(..dropped) {
                                let bytes = match head_value_bytes(&sample.value) {
                                    Ok(b) => b,
                                    Err(err) => {
                                        stripe_err = Some(err);
                                        break;
                                    }
                                };
                                ws.ws.used = ws.ws.used.saturating_sub(bytes);
                                if !matches!(sample.value, HeadValue::Float(_)) {
                                    stripe_garbage.samples.push(sample);
                                }
                            }
                            if stripe_err.is_some() {
                                break;
                            }
                            changed = true;
                        }
                        let open = series.scalar_chunk.is_some();
                        let chunk_count = series.in_order_chunks.len();
                        if chunk_count > 0 {
                            let open_max = series
                                .scalar_chunk
                                .as_ref()
                                .map_or(i64::MIN, |c| c.max_time());
                            let mut pos = 0;
                            for chunk in series.in_order_chunks.extract_if(.., |chunk| {
                                let is_open = open && pos == chunk_count - 1;
                                pos += 1;
                                let max = if is_open { open_max } else { chunk.max_time };
                                if (chunk.is_encoded() || is_open) && max < mint {
                                    if is_open {
                                        if let Some(scalar) = series.scalar_chunk.take() {
                                            stripe_garbage.scalars.push(scalar);
                                        }
                                        ws.ws.used = ws.ws.used.saturating_sub(std::mem::take(
                                            &mut series.scalar_charged,
                                        ));
                                    } else {
                                        ws.ws.used = ws.ws.used.saturating_sub(chunk.data.len());
                                    }
                                    changed = true;
                                    true
                                } else {
                                    if dropped > 0 {
                                        chunk.start = chunk.start.saturating_sub(dropped);
                                        chunk.end = chunk.end.saturating_sub(dropped);
                                    }
                                    false
                                }
                            }) {
                                if !chunk.data.is_empty() {
                                    stripe_garbage.chunk_bytes.push(chunk.data.into_bytes());
                                }
                            }
                        }
                        if !series.chunks.is_empty() {
                            let persisted = series.chunks.len();
                            for chunk in series.chunks.extract_if(.., |chunk| {
                                !chunk.out_of_order && chunk.chunk.max_time < mint
                            }) {
                                ws.ws.used =
                                    ws.ws.used.saturating_sub(chunk.chunk.data.heap_bytes());
                                if let HeadChunkData::Owned(bytes) = chunk.chunk.data {
                                    stripe_garbage.chunk_bytes.push(bytes);
                                }
                            }
                            if series.chunks.len() != persisted {
                                series.refresh_persisted_max();
                                // Release stale handles to truncated `chunks_head` files
                                // before `truncate_chunk_files`, deferring `Finished` heap drops.
                                if let Some(Some(finished)) = stripe.cache[local].take() {
                                    stripe_garbage.push_finished(finished, true);
                                }
                                self.cache_generation.fetch_add(1, Ordering::Release);
                                changed = true;
                            }
                        }
                        let series = &mut stripe.series[local];
                        if series
                            .snapshot_head
                            .as_ref()
                            .is_some_and(|head| head.max_time < mint)
                        {
                            let head = series.snapshot_head.take().expect("snapshot head");
                            ws.ws.used = ws.ws.used.saturating_sub(head.charged_bytes());
                            stripe_garbage.snapshot_heads.push(head);
                            changed = true;
                        }
                        if series.last_in_order.is_some_and(|(ts, _)| ts < mint) {
                            series.last_in_order = None;
                            changed = true;
                        }
                        // Go `MemTombstones.TruncateBefore` at the actual GC cutoff,
                        // preserving tombstones that still cover surviving out-of-order data.
                        if !series.tombstones.is_empty() {
                            let tombstone_cutoff =
                                Self::series_tombstone_cutoff(series, base_tombstone_cutoff);
                            let stones = series.tombstones.len();
                            series
                                .tombstones
                                .retain(|stone| *stone.end() >= tombstone_cutoff);
                            if series.tombstones.len() != stones {
                                changed = true;
                                if !series.tombstones_canonical {
                                    series.tombstones_canonical =
                                        crate::tombstones::is_canonical(&series.tombstones);
                                }
                            }
                        }
                        if changed {
                            stripe.newest[local] = Self::in_order_max(&stripe.series[local]);
                        }
                    }
                    let is_pending = Self::pending_commit_in_stripe(&stripe, local, oldest_open);
                    let series = &stripe.series[local];
                    let has_data = !series.in_order.is_empty()
                        || series.scalar_chunk.is_some()
                        || series
                            .in_order_chunks
                            .iter()
                            .any(|chunk| chunk.is_encoded())
                        || !series.chunks.is_empty()
                        || series.snapshot_head.is_some()
                        || !series.out_of_order.is_empty()
                        || is_pending;
                    let empty = !has_data
                        && !exemplar_keeps(
                            &stripe
                                .appended_exemplar_times
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner),
                            local_u32,
                            series,
                            mint,
                        );
                    if empty {
                        stripe.update_mmap_ready(was_ready, false);
                        let series = &mut stripe.series[local];
                        if let Some(metadata) = series.metadata.take() {
                            let bytes = size_of::<(u8, String, String)>()
                                .saturating_add(metadata.1.capacity())
                                .saturating_add(metadata.2.capacity());
                            ws.ws.used = ws.ws.used.saturating_sub(bytes);
                            stripe_garbage.metadata.push(metadata);
                        }
                        let primary = series.reference;
                        let aliases = series.aliases.take();
                        let zero_alias = std::mem::take(&mut series.zero_alias);
                        plan.deleted_refs.push(primary);
                        // Rank 6 -> Rank 7 strictly ascending!
                        self.ref_stripes[ref_stripe_idx(primary)]
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove_for(primary, slot);
                        if zero_alias
                            && self.ref_stripes[ref_stripe_idx(0)]
                                .write()
                                .unwrap_or_else(PoisonError::into_inner)
                                .remove_for(0, slot)
                        {
                            plan.deleted_refs.push(0);
                        }
                        if let Some(aliases) = aliases {
                            let bytes =
                                size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
                            ws.ws.used = ws.ws.used.saturating_sub(bytes);
                            for alias in &*aliases {
                                if self.ref_stripes[ref_stripe_idx(*alias)]
                                    .write()
                                    .unwrap_or_else(PoisonError::into_inner)
                                    .remove_for(*alias, slot)
                                {
                                    plan.deleted_refs.push(*alias);
                                }
                            }
                            stripe_garbage.aliases.push(aliases);
                        }
                        let del_epoch = stripe.changed[local].max(gc_epoch);
                        self.delete_series_slot_in_stripe(
                            &mut stripe,
                            slot,
                            del_epoch,
                            had_disk_chunks,
                            stripe_garbage,
                        );
                    } else {
                        let series = &mut stripe.series[local];
                        let now_ready = series.is_mmap_ready();
                        series.truncated_to = series.truncated_to.max(mint);
                        if !series.chunks.is_empty() {
                            stripe_any_disk_chunks = true;
                            for chunk in &series.chunks {
                                let sequence = chunk.reference >> 32;
                                let valid_seq = sequence > 0 && sequence < u64::from(u32::MAX);
                                if valid_seq {
                                    plan.oldest_chunk_file = Some(
                                        plan.oldest_chunk_file
                                            .map_or(sequence, |old| old.min(sequence)),
                                    );
                                }
                                if !chunk.out_of_order {
                                    stripe_in_order_disk_chunk_count += 1;
                                    if valid_seq {
                                        stripe_oldest_in_order_chunk_file = Some(
                                            stripe_oldest_in_order_chunk_file
                                                .map_or(sequence, |old| old.min(sequence)),
                                        );
                                    }
                                }
                            }
                        }
                        let series_in_order_min = if has_data {
                            Self::in_order_min(series)
                        } else {
                            None
                        };
                        let min_sensitive = Self::affected_by_minimum(series);
                        stripe.update_mmap_ready(was_ready, now_ready);
                        if has_data {
                            if let Some(series_min) = series_in_order_min {
                                stripe_actual_min = Some(
                                    stripe_actual_min.map_or(series_min, |min| min.min(series_min)),
                                );
                                if !stripe.empty_candidates.is_empty() {
                                    stripe.empty_candidates.remove(&local_u32);
                                }
                            } else {
                                plan.surviving_without_in_order = true;
                                stripe.empty_candidates.insert(local_u32);
                            }
                        } else {
                            stripe.empty_candidates.insert(local_u32);
                        }
                        if changed || (!already_truncated && gc_cutoff_raised && min_sensitive) {
                            stripe.changed[local] = stripe.changed[local].max(gc_epoch);
                            stripe.mark_dirty(local_u32);
                        }
                    }
                }

                if stripe_err.is_none() {
                    stripe.any_disk_chunks = stripe_any_disk_chunks;
                    stripe.in_order_disk_chunk_count = stripe_in_order_disk_chunk_count;
                    stripe.oldest_in_order_chunk_file = Some(stripe_oldest_in_order_chunk_file);
                    stripe.actual_in_order_min = Some(stripe_actual_min);
                    stripe.truncated_to = stripe.truncated_to.max(mint);
                    handle.sync_atomics(&stripe);
                } else {
                    stripe.actual_in_order_min = None;
                    stripe.oldest_in_order_chunk_file = None;
                    stripe.in_order_disk_chunk_count = stripe
                        .series
                        .iter()
                        .zip(&stripe.alive)
                        .filter(|(_, alive)| **alive)
                        .flat_map(|(series, _)| &series.chunks)
                        .filter(|chunk| !chunk.out_of_order)
                        .count();
                    handle.sync_atomics(&stripe);
                }
            }
            // Drop freed per-stripe payloads outside all locks!
            drop(local_garbage);
            if let Some(error) = stripe_err {
                if let Some(s_min) = stripe_actual_min {
                    plan.actual_min = Some(plan.actual_min.map_or(s_min, |min| min.min(s_min)));
                }
                return Err(error);
            }
            if let Some(s_min) = stripe_actual_min {
                plan.actual_min = Some(plan.actual_min.map_or(s_min, |min| min.min(s_min)));
            }
        }
        Ok(())
    }

    /// Error-recovery Phase 3a under `epoch_gate.write()`: clears
    /// `gc_in_progress`, folds any eagerly evicted references, and returns
    /// cleanup metadata for [`Self::abort_truncate_memory_unlocked`].
    pub(crate) fn abort_truncate_memory_fenced(
        &self,
        mut plan: TruncateMemoryPlan,
        garbage: &mut Truncated,
    ) -> TruncateMemoryPost {
        let mut eager = self
            .gc_eager_deleted
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        plan.deleted_refs.extend(eager.drain(..));
        drop(eager);
        self.gc_in_progress.store(false, Ordering::Release);
        if !plan.deleted_refs.is_empty() {
            self.cache_generation.fetch_add(1, Ordering::Release);
        }
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(index) = view.index.take() {
                garbage.index = Some(index);
            }
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                garbage.visible_positions = Some(visible);
            }
            view.published = None;
            view.view_generation += 1;
            view.last_view = std::sync::Weak::new();
            self.has_last_view.store(false, Ordering::Release);
        }
        TruncateMemoryPost {
            deleted_refs: plan.deleted_refs,
            keep_until: plan.actual_min.unwrap_or(plan.mint),
            oldest_chunk_file: plan.oldest_chunk_file,
            raised_to: None,
            prune_cutoff_epoch: plan.gc_epoch,
        }
    }

    /// Error-recovery Phase 3b outside `epoch_gate`: records partial deletes
    /// in `wal_expiries` and prunes them from `OrderState`.
    pub(crate) fn abort_truncate_memory_unlocked(
        &self,
        post: TruncateMemoryPost,
        garbage: &mut Truncated,
    ) {
        if !post.deleted_refs.is_empty() {
            self.record_wal_expiries(&post.deleted_refs, post.keep_until);
            self.wait_for_view_scans_before(post.prune_cutoff_epoch);
            let deleted_set: HashSet<u64, RefBuildHasher> =
                post.deleted_refs.iter().copied().collect();
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .prune_dead_refs(&deleted_set, &mut garbage.labels);
            garbage.deleted_refs.extend(post.deleted_refs);
            self.shrink_oversized_tables();
        }
    }

    /// Phase 3a of unlocked `truncate_memory` (~2 µs under `gc_mtx` +
    /// `epoch_gate.write()`): folds concurrent atomics (Hazards 4, 5, 6), raises
    /// `min_valid_time` / `time_range.start` to `actual_min` without raising
    /// `gc_cutoff` (`#59`), clears `gc_in_progress`, and invalidates view caches.
    /// Caller drops `epoch_gate.write()` immediately after this returns!
    pub(crate) fn finish_truncate_memory_fenced(
        &self,
        mut plan: TruncateMemoryPlan,
        garbage: &mut Truncated,
    ) -> TruncateMemoryPost {
        // Fold concurrent in-order minimum, OOO-without-in-order, newly written
        // chunk file sequences, and eagerly evicted references (Hazards 4, 5, 6).
        let conc_min = self.gc_concurrent_min.load(Ordering::Acquire);
        if conc_min != i64::MAX {
            plan.actual_min = Some(plan.actual_min.map_or(conc_min, |m| m.min(conc_min)));
        }
        if self.gc_concurrent_without_in_order.load(Ordering::Acquire) {
            plan.surviving_without_in_order = true;
        }
        let min_new_file = self.gc_min_new_chunk_file.load(Ordering::Acquire);
        if min_new_file > 0 && min_new_file < u64::from(u32::MAX) {
            plan.oldest_chunk_file = Some(
                plan.oldest_chunk_file
                    .map_or(min_new_file, |old| old.min(min_new_file)),
            );
        }
        {
            let mut eager = self
                .gc_eager_deleted
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            plan.deleted_refs.extend(eager.drain(..));
        }
        let (_, lowest_append) = self.appenders.snapshot_bounds();

        let mut cur_min_valid = self.min_valid_time.load(Ordering::Acquire);
        let mut cur_time_range = self
            .has_time_range
            .load(Ordering::Acquire)
            .then(|| self.head_min.load(Ordering::Acquire)..=self.head_max.load(Ordering::Acquire));
        let actual_min = plan.actual_min.unwrap_or(plan.mint);
        let mut raised_to = None;

        // Go `truncateSeriesAndChunkDiskMapper`: raise the head minimum and
        // minimum valid time to `min(actualMint, appendableMinValidTime)` when
        // surviving series start higher than the current head minimum.
        // `#59`: do NOT raise `gc_cutoff` here!
        if !plan.surviving_without_in_order
            && let Some(ref range) = cur_time_range
        {
            let current_min = (*range.start()).max(cur_min_valid);
            if actual_min > current_min {
                let head_max = *range.end();
                let chunk_range = self.chunk_range_ms;
                let appendable_min = head_max.saturating_sub(chunk_range / 2).max(cur_min_valid);
                let mut raised = actual_min.min(appendable_min);
                if let Some(lowest) = lowest_append {
                    raised = raised.min(lowest);
                }
                if raised > current_min {
                    cur_min_valid = raised;
                    self.min_valid_time.store(raised, Ordering::Release);
                    let next_range = raised..=head_max.max(raised);
                    self.set_in_order_time_range(Some(next_range.clone()));
                    cur_time_range = Some(next_range);
                    raised_to = Some(raised);
                    {
                        let mut bounds =
                            self.bounds.write().unwrap_or_else(PoisonError::into_inner);
                        if !bounds.orphan_tombstones.is_empty() {
                            bounds.orphan_tombstones.retain_mut(|(_, set)| {
                                set.truncate_before(raised);
                                !set.as_slice().is_empty()
                            });
                        }
                    }
                }
            }
        }

        // Clear `gc_in_progress` before releasing `epoch_gate.write()`.
        self.gc_in_progress.store(false, Ordering::Release);

        if !plan.deleted_refs.is_empty() {
            self.cache_generation.fetch_add(1, Ordering::Release);
        }
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(index) = view.index.take() {
                garbage.index = Some(index);
            }
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                garbage.visible_positions = Some(visible);
            }
            view.published = None;
            view.view_generation += 1;
            view.last_view = std::sync::Weak::new();
            self.has_last_view.store(false, Ordering::Release);
        }

        // Go `Head.gc` (`walExpiries`): keep deleted series records in
        // checkpoints through `actualInOrderMint`, or the current head minimum
        // when a surviving series without in-order data held back raising it.
        let keep_until = match plan.surviving_without_in_order {
            true => cur_time_range
                .as_ref()
                .map_or(plan.mint, |r| (*r.start()).max(cur_min_valid)),
            false => cur_time_range.as_ref().map_or(actual_min, |r| {
                actual_min.max((*r.start()).max(cur_min_valid))
            }),
        };
        TruncateMemoryPost {
            deleted_refs: plan.deleted_refs,
            keep_until,
            oldest_chunk_file: plan.oldest_chunk_file,
            raised_to,
            prune_cutoff_epoch: plan.gc_epoch,
        }
    }

    /// Phase 3b of unlocked `truncate_memory` (under `gc_mtx` ONLY — NEVER
    /// under `epoch_gate.write()`!): updates stripe `truncated_to` if raised,
    /// records `wal_expiries` (`#17`), waits off-gate for pre-GC view scans,
    /// prunes `OrderState` under `order_mtx`, and shrinks oversized hash tables.
    pub(crate) fn finish_truncate_memory_unlocked(
        &self,
        post: TruncateMemoryPost,
        garbage: &mut Truncated,
    ) {
        if let Some(raised) = post.raised_to {
            for handle in self.stripes.iter() {
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                stripe.truncated_to = stripe.truncated_to.max(raised);
                handle
                    .truncated_to
                    .store(stripe.truncated_to, Ordering::Release);
            }
        }
        garbage.oldest_chunk_file = Some(post.oldest_chunk_file);
        if !post.deleted_refs.is_empty() {
            self.record_wal_expiries(&post.deleted_refs, post.keep_until);
            self.wait_for_view_scans_before(post.prune_cutoff_epoch);
            let deleted_set: HashSet<u64, RefBuildHasher> =
                post.deleted_refs.iter().copied().collect();
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .prune_dead_refs(&deleted_set, &mut garbage.labels);
            garbage.deleted_refs.extend(post.deleted_refs);
            self.shrink_oversized_tables();
        }
    }

    // Compact deleted slots out of stripes and shrink oversized backing buffers
    // when active series collapse dramatically (or when forced in tests).
    // Surviving series keep their references but may move to new local indices
    // within their stripe; returns whether any slots moved or cleared.
    fn reclaim(&self, garbage: &mut Truncated) -> Result<bool> {
        let mut has_deleted = false;
        for handle in self.stripes.iter() {
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if stripe.series.iter().any(|series| series.deleted) {
                has_deleted = true;
                break;
            }
        }
        if !has_deleted {
            return Ok(false);
        }
        let has_views = self.has_active_views();
        let options = self.options_for_encoding();
        let epoch = if has_views {
            let _ = self.sync_minimum();
            let epoch = self.ensure_mutating_epoch();
            let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
            let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
            let built_gc_cutoff = self
                .current_built_gc_cutoff()
                .or_else(|| self.current_gc_cutoff());
            for handle in self.stripes.iter() {
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                if !stripe.series.iter().any(|series| series.deleted) {
                    continue;
                }
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                let len = stripe.series.len();
                for local in 0..len {
                    if !stripe.series[local].deleted {
                        Self::before_change_in_stripe(
                            handle,
                            &mut stripe,
                            local,
                            epoch,
                            newest_view_epoch,
                            min_valid_time,
                            built_gc_cutoff,
                            options,
                            &mut ws.ws,
                        )?;
                    }
                }
            }
            {
                let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                view.minimum_preserved_epoch = epoch;
            }
            epoch
        } else {
            self.ensure_mutating_epoch()
        };
        #[cfg(debug_assertions)]
        {
            let view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            debug_assert!(
                view.views
                    .keys()
                    .next_back()
                    .is_none_or(|&newest| newest < view.epoch && !view.bump)
            );
        }

        let mut maps: Box<[Option<Vec<u32>>; NUM_STRIPES]> = boxed_stripes(|_| None);
        let mut total_live = 0usize;
        for (s, handle) in self.stripes.iter().enumerate() {
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            if let Some(map) = stripe.compact_slots(epoch, &mut ws.ws, garbage) {
                maps[s] = Some(map);
            }
            handle.sync_atomics(stripe);
            total_live += stripe.live_count as usize;
        }
        self.total_live.store(total_live, Ordering::Release);

        if total_live == 0 {
            self.clear_empty_head(garbage);
            return Ok(true);
        }

        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .renumber_stripes(&maps, &mut garbage.labels);
        for ref_stripe in self.ref_stripes.iter() {
            let mut table = ref_stripe.write().unwrap_or_else(PoisonError::into_inner);
            table.retain(|_, slot| {
                let s = slot.stripe();
                if let Some(map) = &maps[s] {
                    let next = map.get(slot.local()).copied().unwrap_or(DEAD_LOCAL);
                    if next == DEAD_LOCAL {
                        false
                    } else {
                        *slot = SlotId::new_unchecked(s, next as usize);
                        true
                    }
                } else {
                    true
                }
            });
            table.shrink_if_oversized();
        }
        self.slot_epoch.fetch_add(1, Ordering::Release);
        self.cache_generation.fetch_add(1, Ordering::Release);
        {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(index) = view.index.take() {
                garbage.index = Some(index);
            }
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                garbage.visible_positions = Some(visible);
            }
            view.published = None;
            view.view_generation += 1;
            view.last_view = std::sync::Weak::new();
            self.has_last_view.store(false, Ordering::Release);
        }
        Ok(true)
    }

    /// Prepare live views before per-stripe stale-series eviction (~2 µs under
    /// `gc_mtx` + `epoch_gate.write()`): ensures `built_min` / `built_gc_cutoff`
    /// are synced so per-stripe `before_change_in_stripe` preserves accurate
    /// pre-eviction snapshots.
    pub(crate) fn begin_stale_eviction_fenced(&self) {
        if self.has_active_views() && self.synced_minimum().is_none() {
            let _ = self.sync_minimum();
        }
    }

    /// Hazard 7 (`#140`): per-stripe stale-series eviction under `gc_mtx` (2) ->
    /// `epoch_gate.read()` (3) -> `wal_mtx` (4, held by caller) ->
    /// `SeriesStripe[s].write()` (6) -> `RefStripe[r].write()` (7).
    ///
    /// Caller must have drained `stripe_handle(s).wait_exact_ticket(next_ticket)`
    /// under `wal_mtx` before calling this method so every earlier WAL-logged
    /// commit touching stripe `s` has already been applied in memory.
    ///
    /// Atomically under `SeriesStripe[s].write()`:
    /// 1. Reads `appenders.oldest_open_atomic()` and re-verifies every candidate
    ///    fingerprint (not deleted, no pending commit, no OOO, still stale, no
    ///    sample `> maxt`).
    /// 2. Preserves pre-eviction snapshots for live views via
    ///    `before_change_in_stripe` BEFORE logging any WAL tombstones.
    /// 3. Calls `log_tombstones(&evictable)` (which writes full-range WAL
    ///    tombstones under the caller's held `wal_mtx`).
    /// 4. Fires `crash_point("stale head WAL tombstones logged")`.
    /// 5. Evicts the series from `SeriesStripe[s]` and `RefStripe`, moving freed
    ///    payloads into `StripeStaleEviction::garbage` to drop outside all locks.
    ///
    /// Closes both the new-sample race and the replacement-series race without
    /// holding `epoch_gate.write()` or needing a global `fast_append_fenced`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn evict_stale_stripe(
        &self,
        s: usize,
        candidates: &[(SlotId, SeriesFingerprint)],
        maxt: i64,
        epoch: u64,
        newest_view_epoch: u64,
        min_valid_time: i64,
        built_gc_cutoff: Option<i64>,
        log_tombstones: impl FnOnce(&[(SlotId, u64)]) -> Result<()>,
    ) -> Result<StripeStaleEviction> {
        let mut out = StripeStaleEviction::default();
        if candidates.is_empty() {
            return Ok(out);
        }
        let handle = &self.stripes[s];
        let options = self.options_for_encoding();
        let has_views = newest_view_epoch > 0;
        let evicted_any = {
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            // Read `oldest_open_atomic()` *inside* `SeriesStripe[s].write()` so
            // any fast-path or slow-path appender that touched a series before
            // we acquired this lock is guaranteed visible!
            let oldest_open = self.appenders.oldest_open_atomic();
            let mut evictable: Vec<(SlotId, u64)> = Vec::new();
            for &(slot, fp) in candidates {
                debug_assert_eq!(slot.stripe(), s);
                let local = slot.local();
                if local >= stripe.series.len() || !stripe.alive[local] {
                    continue;
                }
                let series = &stripe.series[local];
                if series.deleted || series.reference != fp.reference {
                    continue;
                }
                if Self::pending_commit_in_stripe(stripe, local, oldest_open) {
                    continue;
                }
                if stripe.newest[local].is_some_and(|newest| newest > maxt) {
                    continue;
                }
                if !series.has_out_of_order() && series.is_stale() && series.fingerprint() == fp {
                    evictable.push((slot, fp.reference));
                }
            }
            if evictable.is_empty() {
                false
            } else {
                let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                // Preserve live views BEFORE logging WAL tombstones so an error
                // here leaves both WAL and memory untouched.
                if has_views {
                    for &(slot, _) in &evictable {
                        Self::before_change_in_stripe(
                            handle,
                            stripe,
                            slot.local(),
                            epoch,
                            newest_view_epoch,
                            min_valid_time,
                            built_gc_cutoff,
                            options,
                            &mut ws.ws,
                        )?;
                    }
                }
                // Log this stripe's full-range WAL tombstones atomically while
                // still holding `SeriesStripe[s].write()` and `wal_mtx`!
                log_tombstones(&evictable)?;
                crate::compact::crash_point("stale head WAL tombstones logged");

                out.garbage
                    .labels
                    .reserve(evictable.len().saturating_mul(2));
                out.expiries.reserve(evictable.len());
                out.deleted_refs.reserve(evictable.len());
                for &(slot, _) in &evictable {
                    let local = slot.local();
                    let local_u32 = slot.local_u32();
                    let keep_until = {
                        let series = &stripe.series[local];
                        let appended_exemplar_times = stripe
                            .appended_exemplar_times
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        maxt.max(series.last_exemplar_timestamp.unwrap_or(i64::MIN))
                            .max(
                                appended_exemplar_times
                                    .get(&local_u32)
                                    .copied()
                                    .unwrap_or(i64::MIN),
                            )
                    };
                    let was_ready = stripe.series[local].is_mmap_ready();
                    stripe.series[local].reset_tail(&mut ws.ws)?;
                    stripe.update_mmap_ready(was_ready, false);
                    for chunk in &stripe.series[local].chunks {
                        if !chunk.out_of_order {
                            stripe.in_order_disk_chunk_count =
                                stripe.in_order_disk_chunk_count.saturating_sub(1);
                            let sequence = chunk.reference >> 32;
                            if stripe
                                .oldest_in_order_chunk_file
                                .flatten()
                                .is_some_and(|oldest| sequence == oldest)
                            {
                                stripe.oldest_in_order_chunk_file = None;
                            }
                        }
                    }
                    if stripe.in_order_disk_chunk_count == 0 {
                        stripe.oldest_in_order_chunk_file = Some(None);
                    }
                    retain_disk_chunks(&mut stripe.series[local].chunks, &mut ws.ws, |_| false);
                    stripe.actual_in_order_min = None;
                    let release_disk_handles = stripe.any_disk_chunks;
                    let series = &mut stripe.series[local];
                    if let Some(metadata) = series.metadata.take() {
                        let bytes = size_of::<(u8, String, String)>()
                            .saturating_add(metadata.1.capacity())
                            .saturating_add(metadata.2.capacity());
                        ws.ws.used = ws.ws.used.saturating_sub(bytes);
                        out.garbage.metadata.push(metadata);
                    }
                    let primary = series.reference;
                    let aliases = series.aliases.take();
                    let zero_alias = std::mem::take(&mut series.zero_alias);
                    out.expiries.push((primary, keep_until));
                    out.deleted_refs.push(primary);
                    out.max_stale_expiry = Some(
                        out.max_stale_expiry
                            .map_or(keep_until, |old| old.max(keep_until)),
                    );
                    self.ref_stripes[ref_stripe_idx(primary)]
                        .write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove_for(primary, slot);
                    if zero_alias
                        && self.ref_stripes[ref_stripe_idx(0)]
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove_for(0, slot)
                    {
                        out.expiries.push((0, keep_until));
                        out.deleted_refs.push(0);
                    }
                    if let Some(aliases) = aliases {
                        let bytes = size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
                        ws.ws.used = ws.ws.used.saturating_sub(bytes);
                        for alias in &*aliases {
                            if self.ref_stripes[ref_stripe_idx(*alias)]
                                .write()
                                .unwrap_or_else(PoisonError::into_inner)
                                .remove_for(*alias, slot)
                            {
                                out.expiries.push((*alias, keep_until));
                                out.deleted_refs.push(*alias);
                            }
                        }
                        out.garbage.aliases.push(aliases);
                    }
                    self.delete_series_slot_in_stripe(
                        stripe,
                        slot,
                        epoch,
                        release_disk_handles,
                        &mut out.garbage,
                    );
                }
                handle.sync_atomics(stripe);
                true
            }
        };
        if evicted_any {
            // Invalidate view caches while still holding `epoch_gate.read()`
            // (after dropping `SeriesStripe[s].write()`) so any `Db::view()`
            // between stripes never reuses a pre-eviction `visible_positions`
            // or `last_view`.
            self.cache_generation.fetch_add(1, Ordering::Release);
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(index) = view.index.take() {
                out.garbage.index = Some(index);
            }
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                out.garbage.visible_positions = Some(visible);
            }
            view.published = None;
            view.view_generation += 1;
            view.last_view = std::sync::Weak::new();
            self.has_last_view.store(false, Ordering::Release);
        }
        Ok(out)
    }

    /// Post-loop cleanup for unlocked stale-series eviction (under `gc_mtx`
    /// ONLY — NEVER under `epoch_gate.write()`!): records `wal_expiries` and
    /// `stale_wal_expiry`, waits off-gate for pre-eviction view scans, prunes
    /// `OrderState` by monotonic reference, and shrinks oversized tables.
    pub(crate) fn finish_stale_eviction_unlocked(
        &self,
        deleted_refs: Vec<u64>,
        expiries_batch: Vec<(u64, i64)>,
        max_stale_expiry: Option<i64>,
        prune_cutoff_epoch: u64,
        garbage: &mut Truncated,
    ) {
        if deleted_refs.is_empty() {
            return;
        }
        {
            let mut state = self
                .wal_expiries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (reference, keep_until) in expiries_batch {
                state
                    .expiries
                    .entry(reference)
                    .and_modify(|existing| *existing = (*existing).max(keep_until))
                    .or_insert(keep_until);
            }
            if let Some(keep_until) = max_stale_expiry {
                state.stale_wal_expiry = Some(
                    state
                        .stale_wal_expiry
                        .map_or(keep_until, |existing| existing.max(keep_until)),
                );
            }
        }
        self.wait_for_view_scans_before(prune_cutoff_epoch);
        let deleted_set: HashSet<u64, RefBuildHasher> = deleted_refs.iter().copied().collect();
        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .prune_dead_refs(&deleted_set, &mut garbage.labels);
        garbage.deleted_refs.extend(deleted_refs);
        self.shrink_oversized_tables();
    }

    #[cfg(test)]
    pub(crate) fn wal_expiry(&self, reference: u64) -> Option<i64> {
        self.wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .expiries
            .get(&reference)
            .copied()
    }

    #[cfg(test)]
    pub(crate) fn set_max_record_bytes_for_test(&self, limit: usize) {
        self.max_record_bytes.store(limit, Ordering::Release);
        self.bounds
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .options
            .max_record_bytes = limit;
    }

    // Make every later workspace check fail, as a cancelled replay does.
    #[cfg(test)]
    pub(crate) fn cancel_commits(&self) {
        self.options_xor.cancellation.cancel();
    }

    #[cfg(test)]
    pub(crate) fn published(&self) -> bool {
        self.view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .published
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn listed_series(&self) -> usize {
        self.order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .listed_len()
    }

    #[cfg(test)]
    pub(crate) fn dirty_queue_len(&self) -> usize {
        self.stripes
            .iter()
            .map(|handle| {
                handle
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .dirty
                    .len()
            })
            .sum()
    }

    // Series slots, deleted or not, and the per-stripe / global invariants.
    #[cfg(test)]
    pub(crate) fn slots(&self) -> usize {
        let mut total_slots = 0usize;
        let mut total_live = 0usize;
        for (s, handle) in self.stripes.iter().enumerate() {
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            let count = stripe.series.len();
            total_slots += count;
            for len in [
                stripe.alive.len(),
                stripe.in_ooo.len(),
                stripe.cache.len(),
                stripe.is_dirty.len(),
                stripe.in_dirty.len(),
                stripe.newest.len(),
                stripe.changed.len(),
                stripe.visible.len(),
                stripe.used.len(),
            ] {
                assert_eq!(len, count, "stripe {s} parallel vec length mismatch");
            }
            assert!(
                stripe
                    .appended_exemplar_times
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .keys()
                    .all(|&local| (local as usize) < count),
                "stripe {s} appended_exemplar_times out of range"
            );
            let live = stripe.live_count as usize;
            total_live += live;
            assert_eq!(
                handle.live_count.load(Ordering::Acquire) as usize,
                live,
                "stripe {s} atomic live_count mismatch"
            );
            assert_eq!(
                stripe.alive.iter().filter(|&&alive| alive).count(),
                live,
                "stripe {s} live_count mismatch"
            );
            assert!(
                stripe.free_slots.iter().all(|&local| {
                    let local = local as usize;
                    local < count && !stripe.alive[local] && stripe.series[local].deleted
                }),
                "stripe {s} free_slots invariant violated"
            );
            assert_eq!(
                stripe.label_len(),
                live,
                "stripe {s} label index count mismatch"
            );
            assert_eq!(
                stripe.in_ooo.iter().filter(|&&marked| marked).count(),
                stripe.ooo_series.len(),
                "stripe {s} ooo_series count mismatch"
            );
            for (local, series) in stripe.series.iter().enumerate() {
                if stripe.alive[local] {
                    assert!(
                        !series.deleted,
                        "stripe {s} slot {local} marked alive but series.deleted is true"
                    );
                    assert_eq!(
                        self.position(series.reference),
                        Some(SlotId::new_unchecked(s, local)),
                        "stripe {s} slot {local} primary reference {} missing from ref_stripes",
                        series.reference
                    );
                    if series.has_out_of_order() {
                        assert!(
                            stripe.in_ooo[local],
                            "stripe {s} slot {local} has OOO data but is not in ooo_series"
                        );
                    }
                }
            }
            let any_min_sensitive = stripe
                .series
                .iter()
                .zip(&stripe.alive)
                .any(|(series, &alive)| alive && Self::affected_by_minimum(series));
            assert!(
                !any_min_sensitive || stripe.any_minimum_sensitive,
                "stripe {s} any_minimum_sensitive hint missed a minimum-sensitive live series"
            );
            let any_disk = stripe
                .series
                .iter()
                .zip(&stripe.alive)
                .any(|(series, &alive)| alive && !series.chunks.is_empty());
            assert!(
                !any_disk || stripe.any_disk_chunks,
                "stripe {s} any_disk_chunks hint missed a live series with persisted chunks"
            );
            let in_order_disk_count = stripe
                .series
                .iter()
                .zip(&stripe.alive)
                .filter(|(_, alive)| **alive)
                .flat_map(|(series, _)| &series.chunks)
                .filter(|chunk| !chunk.out_of_order)
                .count();
            assert_eq!(
                stripe.in_order_disk_chunk_count, in_order_disk_count,
                "stripe {s} in_order_disk_chunk_count drifted from live series"
            );
            if let Some(cached_oldest) = stripe.oldest_in_order_chunk_file {
                let actual_oldest = stripe
                    .series
                    .iter()
                    .zip(&stripe.alive)
                    .filter(|(_, alive)| **alive)
                    .flat_map(|(series, _)| &series.chunks)
                    .filter(|chunk| !chunk.out_of_order)
                    .map(|chunk| chunk.reference >> 32)
                    .filter(|&seq| seq > 0 && seq < u64::from(u32::MAX))
                    .min();
                assert_eq!(
                    cached_oldest, actual_oldest,
                    "stripe {s} oldest_in_order_chunk_file drifted from live series"
                );
            }
            if let Some(cached_min) = stripe.actual_in_order_min {
                let actual_min = stripe
                    .series
                    .iter()
                    .zip(&stripe.alive)
                    .filter(|(_, alive)| **alive)
                    .filter_map(|(series, _)| Self::in_order_min(series))
                    .min();
                assert_eq!(
                    cached_min, actual_min,
                    "stripe {s} actual_in_order_min drifted from live series"
                );
            }
            let actual_mmap_ready = stripe
                .series
                .iter()
                .zip(&stripe.alive)
                .filter(|(series, alive)| **alive && series.is_mmap_ready())
                .count();
            assert_eq!(
                stripe.mmap_ready as usize, actual_mmap_ready,
                "stripe {s} mmap_ready drifted from live series"
            );
            for (local, series) in stripe.series.iter().enumerate() {
                if stripe.alive[local] && Self::in_order_min(series).is_none() {
                    let local_u32 = local as u32;
                    assert!(
                        stripe.empty_candidates.contains(&local_u32),
                        "stripe {s} live series {local} without in-order data missing from empty_candidates"
                    );
                }
            }
        }
        assert_eq!(self.live_count(), total_live, "total_live mismatch");
        for (r, ref_stripe) in self.ref_stripes.iter().enumerate() {
            let entries: Vec<(u64, SlotId)> = ref_stripe
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(&ref_id, &slot)| (ref_id, slot))
                .collect();
            for (reference, slot) in entries {
                assert_eq!(
                    ref_stripe_idx(reference),
                    r,
                    "reference {reference} in wrong ref_stripe {r}"
                );
                let stripe = self.stripes[slot.stripe()]
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                assert!(
                    slot.local() < stripe.series.len()
                        && stripe.alive[slot.local()]
                        && !stripe.series[slot.local()].deleted,
                    "ref_stripe {r} reference {reference} points to dead slot {slot:?}"
                );
            }
        }
        let entries: Vec<OrderEntry> = {
            let order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            assert_eq!(
                order.listed_len(),
                total_live,
                "order state listed_len mismatch"
            );
            for pair in order.sorted.windows(2) {
                assert!(
                    pair[0].labels <= pair[1].labels,
                    "order.sorted out of label order"
                );
            }
            order
                .sorted
                .iter()
                .chain(&order.unsorted)
                .cloned()
                .collect()
        };
        for entry in entries {
            let stripe = self.stripes[entry.slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            let local = entry.slot.local();
            assert!(
                local < stripe.series.len() && stripe.alive[local],
                "order entry points to dead slot {:?}",
                entry.slot
            );
            assert_eq!(stripe.series[local].reference, entry.reference);
            assert_eq!(stripe.series[local].labels, entry.labels);
        }
        total_slots
    }

    #[cfg(test)]
    pub(crate) fn live_slots(&self) -> usize {
        let _ = self.slots();
        self.live_count()
    }

    #[cfg(test)]
    pub(crate) fn free_slot_count(&self) -> usize {
        let _ = self.slots();
        self.total_free_slots()
    }

    #[cfg(test)]
    pub(crate) fn force_reclaim(&self) -> Result<(bool, Truncated)> {
        let mut garbage = Truncated::default();
        let moved = self.reclaim(&mut garbage)?;
        Ok((moved, garbage))
    }

    // Total capacity of the sharded reference index tables.
    #[cfg(test)]
    pub(crate) fn reference_footprint(&self) -> usize {
        self.ref_stripes
            .iter()
            .map(|r| r.read().unwrap_or_else(PoisonError::into_inner).capacity())
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn stripe_for_labels(&self, labels: &[(&str, &str)]) -> usize {
        let hash = hash_label_pairs(&self.label_hasher, labels.len(), labels.iter().copied());
        series_stripe_idx(hash)
    }

    /// Go `truncateWAL`'s cleanup: forget expiries older than `mint`.
    pub(crate) fn expire_wal_records(&self, mint: i64) {
        let mut state = self
            .wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.expiries.retain(|_, keep_until| *keep_until >= mint);
        if state
            .stale_wal_expiry
            .is_some_and(|keep_until| keep_until < mint)
        {
            state.stale_wal_expiry = None;
        }
    }

    /// Go `truncateOOO` after out-of-order compaction: drop out-of-order data
    /// that was m-mapped up to `last`, the newest compacted chunk reference,
    /// then delete series left without data.
    ///
    /// Direct sequential wrapper for unit tests; [`crate::Db::compact`] runs
    /// the 3 phases with `epoch_gate.write()` dropped across Phase 2 and 3b.
    #[cfg(test)]
    pub(crate) fn truncate_out_of_order(&self, last: u64) -> Result<(bool, Truncated)> {
        let mut garbage = Truncated::default();
        let mut plan = self.begin_truncate_out_of_order(last, &mut garbage);
        if let Err(error) = self.truncate_out_of_order_stripes(&mut plan, None) {
            self.abort_truncate_out_of_order_unlocked(plan, &mut garbage);
            return Err(error);
        }
        let post = match self.finish_truncate_out_of_order_fenced(plan, &mut garbage) {
            Ok(post) => post,
            Err((error, partial)) => {
                self.abort_truncate_out_of_order_post(partial, &mut garbage);
                return Err(error);
            }
        };
        self.finish_truncate_out_of_order_unlocked(post, &mut garbage);
        let moved = self.reclaim_or_clear_empty_fenced(&mut garbage)?;
        Ok((moved, garbage))
    }

    /// Phase 1 of unlocked `truncate_out_of_order` (~2 µs under `gc_mtx` +
    /// `epoch_gate.write()`): syncs pre-truncation cutoffs for live views,
    /// invalidates cached view positions/last_view when OOO data exists, and
    /// resets concurrent OOO/GC accumulators. Caller drops `epoch_gate.write()`
    /// immediately after this returns!
    pub(crate) fn begin_truncate_out_of_order(
        &self,
        last: u64,
        garbage: &mut Truncated,
    ) -> TruncateOooPlan {
        let has_views = self.has_active_views();
        let any_ooo = self
            .stripes
            .iter()
            .any(|handle| handle.has_ooo.load(Ordering::Acquire));
        if has_views && any_ooo && self.synced_minimum().is_none() {
            let _ = self.sync_minimum();
        }
        if any_ooo {
            let dropped_published = {
                let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                let dropped_published = view.published.take();
                view.last_view = std::sync::Weak::new();
                view.view_generation += 1;
                self.has_last_view.store(false, Ordering::Release);
                view.visible_generation += 1;
                if let Some(visible) = view.visible_positions.take() {
                    garbage.visible_positions = Some(visible);
                }
                dropped_published
            };
            drop(dropped_published);
        }
        let mint = self.min_valid_time.load(Ordering::Acquire);
        let old_gc_cutoff = self.current_gc_cutoff();
        let new_gc_cutoff = old_gc_cutoff.map(|cutoff| cutoff.max(mint));
        let gc_cutoff_raised = new_gc_cutoff != old_gc_cutoff;
        let base_tombstone_cutoff = new_gc_cutoff.unwrap_or(i64::MAX);

        self.ooo_concurrent_min.store(i64::MAX, Ordering::Release);
        self.ooo_concurrent_max.store(i64::MIN, Ordering::Release);
        self.gc_concurrent_min.store(i64::MAX, Ordering::Release);
        self.gc_concurrent_without_in_order
            .store(false, Ordering::Release);
        self.gc_min_new_chunk_file
            .store(u64::MAX, Ordering::Release);

        TruncateOooPlan {
            last,
            mint,
            new_gc_cutoff,
            gc_cutoff_raised,
            base_tombstone_cutoff,
            any_changed: false,
            range: None,
            ooo_candidates: vec![Vec::new(); NUM_STRIPES],
            deleted_count: 0,
            deleted_refs: Vec::new(),
            oldest_ooo_chunk_file: None,
            oldest_in_order: Some(None),
            oldest_chunk_file: None,
            actual_in_order_min: None,
            surviving_without_in_order: false,
        }
    }

    /// Phase 2 of unlocked `truncate_out_of_order`: walks only touched stripes
    /// (`has_ooo` / `has_empty_candidates` / `any_minimum_sensitive`) one stripe
    /// at a time under `gc_mtx` + per-stripe `epoch_gate.read()` (NEVER holding
    /// `epoch_gate.write()`!), dropping per-stripe `Truncated` payloads outside
    /// all locks.
    pub(crate) fn truncate_out_of_order_stripes(
        &self,
        plan: &mut TruncateOooPlan,
        epoch_gate: Option<&RwLock<()>>,
    ) -> Result<()> {
        let last = plan.last;
        let mint = plan.mint;
        let base_tombstone_cutoff = plan.base_tombstone_cutoff;
        let options = self.options_for_encoding();

        // Pass 1: Drop compacted OOO data only on stripes with `has_ooo`.
        for (s, handle) in self.stripes.iter().enumerate() {
            if !handle.has_ooo.load(Ordering::Acquire) {
                continue;
            }
            let mut stripe_garbage = Truncated::default();
            let mut stripe_err: Option<Error> = None;
            {
                let _gate =
                    epoch_gate.map(|gate| gate.read().unwrap_or_else(PoisonError::into_inner));
                let epoch = self.ensure_mutating_epoch();
                let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
                let pre_min_valid_time = self.min_valid_time.load(Ordering::Acquire);
                let pre_built_gc_cutoff = self
                    .current_built_gc_cutoff()
                    .or_else(|| self.current_gc_cutoff());
                let mut stripe_changed = false;
                {
                    let mut stripe_guard =
                        handle.data.write().unwrap_or_else(PoisonError::into_inner);
                    let stripe = &mut *stripe_guard;
                    let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                    if !stripe.ooo_series.is_empty() {
                        for pos in 0..stripe.ooo_series.len() {
                            let local_u32 = stripe.ooo_series[pos];
                            let local = local_u32 as usize;
                            if !stripe.alive[local] {
                                continue;
                            }
                            plan.ooo_candidates[s].push(local_u32);
                            let series = &stripe.series[local];
                            let start = series.ooo_compacted.min(series.ooo_chunk_start);
                            let drops_persisted = series
                                .chunks
                                .iter()
                                .any(|chunk| chunk.out_of_order && chunk.reference <= last);
                            if (start > 0 || drops_persisted)
                                && let Err(error) = Self::before_change_in_stripe(
                                    handle,
                                    stripe,
                                    local,
                                    epoch,
                                    newest_view_epoch,
                                    pre_min_valid_time,
                                    pre_built_gc_cutoff,
                                    options,
                                    &mut ws.ws,
                                )
                            {
                                stripe_err = Some(error);
                                break;
                            }
                            let series = &mut stripe.series[local];
                            series.ooo_compacted = 0;
                            let mut changed = false;
                            if start > 0 {
                                for sample in series.out_of_order.drain(..start) {
                                    let bytes = match head_value_bytes(&sample.value) {
                                        Ok(b) => b,
                                        Err(err) => {
                                            stripe_err = Some(err);
                                            break;
                                        }
                                    };
                                    ws.ws.used = ws.ws.used.saturating_sub(bytes);
                                    if !matches!(sample.value, HeadValue::Float(_)) {
                                        stripe_garbage.samples.push(sample);
                                    }
                                }
                                if stripe_err.is_some() {
                                    break;
                                }
                                series
                                    .out_of_order_chunks
                                    .retain(|chunk| chunk.start >= start);
                                for chunk in &mut series.out_of_order_chunks {
                                    chunk.start -= start;
                                    chunk.end -= start;
                                }
                                series.ooo_chunk_start -= start;
                                changed = true;
                            }
                            if drops_persisted {
                                for chunk in series.chunks.extract_if(.., |chunk| {
                                    chunk.out_of_order && chunk.reference <= last
                                }) {
                                    ws.ws.used =
                                        ws.ws.used.saturating_sub(chunk.chunk.data.heap_bytes());
                                    if let HeadChunkData::Owned(bytes) = chunk.chunk.data {
                                        stripe_garbage.chunk_bytes.push(bytes);
                                    }
                                }
                                if let Some(Some(finished)) = stripe.cache[local].take() {
                                    stripe_garbage.push_finished(finished, true);
                                }
                                self.cache_generation.fetch_add(1, Ordering::Release);
                                changed = true;
                            }
                            let series = &stripe.series[local];
                            for sample in &series.out_of_order {
                                extend_time_range(
                                    &mut plan.range,
                                    sample.timestamp,
                                    sample.timestamp,
                                );
                            }
                            for chunk in series.chunks.iter().filter(|chunk| chunk.out_of_order) {
                                extend_time_range(
                                    &mut plan.range,
                                    chunk.chunk.min_time,
                                    chunk.chunk.max_time,
                                );
                            }
                            if changed {
                                plan.any_changed = true;
                                stripe_changed = true;
                                stripe.changed[local] = stripe.changed[local].max(epoch);
                                stripe.visible[local].store(false, Ordering::Relaxed);
                                stripe.mark_dirty(local_u32);
                            }
                        }
                        if stripe_err.is_none() {
                            let alive = &stripe.alive;
                            let all_series = &stripe.series;
                            let in_ooo = &mut stripe.in_ooo;
                            stripe.ooo_series.retain(|&local_u32| {
                                let local = local_u32 as usize;
                                let keep = alive[local]
                                    && (all_series[local].has_out_of_order()
                                        || all_series[local].ooo_compacted > 0);
                                if !keep {
                                    in_ooo[local] = false;
                                }
                                keep
                            });
                        }
                    }
                    handle.sync_atomics(stripe);
                }
                if stripe_changed {
                    // Invalidate `visible_positions` and `last_view` while still
                    // holding `_gate` (`epoch_gate.read()`) so any `Db::view()`
                    // between stripes never reuses positions that still include
                    // an OOO-only series whose OOO data was just dropped.
                    let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(visible) = view.visible_positions.take() {
                        stripe_garbage.visible_positions = Some(visible);
                    }
                    view.visible_generation += 1;
                    view.published = None;
                    view.view_generation += 1;
                    view.last_view = std::sync::Weak::new();
                    self.has_last_view.store(false, Ordering::Release);
                }
            }
            drop(stripe_garbage);
            if let Some(error) = stripe_err {
                return Err(error);
            }
        }
        if !plan.any_changed {
            return Ok(());
        }

        // Pass 2: Delete empty candidates and trim tombstones per touched stripe.
        for (s, handle) in self.stripes.iter().enumerate() {
            let has_ooo_cands = !plan.ooo_candidates[s].is_empty();
            if !has_ooo_cands && !handle.has_empty_candidates.load(Ordering::Acquire) {
                continue;
            }
            let mut stripe_garbage = Truncated::default();
            let mut stripe_err: Option<Error> = None;
            {
                let _gate =
                    epoch_gate.map(|gate| gate.read().unwrap_or_else(PoisonError::into_inner));
                let epoch = self.ensure_mutating_epoch();
                let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
                let has_views = newest_view_epoch > 0;
                let pre_min_valid_time = self.min_valid_time.load(Ordering::Acquire);
                let pre_built_gc_cutoff = self
                    .current_built_gc_cutoff()
                    .or_else(|| self.current_gc_cutoff());
                let mut stripe_deleted = false;
                let mut stripe_trimmed = false;
                {
                    let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                    let oldest_open = self.appenders.oldest_open_atomic();
                    let mut candidates = std::mem::take(&mut plan.ooo_candidates[s]);
                    if !stripe.empty_candidates.is_empty() {
                        candidates.extend(stripe.empty_candidates.iter().copied());
                    }
                    candidates.sort_unstable();
                    candidates.dedup();
                    let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                    for local_u32 in candidates {
                        let local = local_u32 as usize;
                        if local >= stripe.series.len() || !stripe.alive[local] {
                            continue;
                        }
                        let slot = SlotId::new_unchecked(s, local);
                        let needs_tombstone_trim = {
                            let series = &stripe.series[local];
                            if !series.tombstones.is_empty() {
                                let tombstone_cutoff =
                                    Self::series_tombstone_cutoff(series, base_tombstone_cutoff);
                                series
                                    .tombstones
                                    .iter()
                                    .any(|stone| *stone.end() < tombstone_cutoff)
                            } else {
                                false
                            }
                        };
                        let is_pending =
                            Self::pending_commit_in_stripe(&stripe, local, oldest_open);
                        let (has_data, empty) = {
                            let series = &stripe.series[local];
                            let has_data = !series.in_order.is_empty()
                                || series.scalar_chunk.is_some()
                                || series
                                    .in_order_chunks
                                    .iter()
                                    .any(|chunk| chunk.is_encoded())
                                || !series.chunks.is_empty()
                                || series.snapshot_head.is_some()
                                || !series.out_of_order.is_empty()
                                || is_pending;
                            let empty = !has_data
                                && !exemplar_keeps(
                                    &stripe
                                        .appended_exemplar_times
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner),
                                    local_u32,
                                    series,
                                    mint,
                                );
                            (has_data, empty)
                        };
                        if has_views
                            && (empty || needs_tombstone_trim)
                            && let Err(error) = Self::before_change_in_stripe(
                                handle,
                                &mut stripe,
                                local,
                                epoch,
                                newest_view_epoch,
                                pre_min_valid_time,
                                pre_built_gc_cutoff,
                                options,
                                &mut ws.ws,
                            )
                        {
                            stripe_err = Some(error);
                            break;
                        }
                        if empty {
                            plan.deleted_count += 1;
                            stripe_deleted = true;
                            let had_disk_chunks = stripe.any_disk_chunks;
                            let series = &mut stripe.series[local];
                            debug_assert!(!series.is_mmap_ready());
                            if let Some(metadata) = series.metadata.take() {
                                let bytes = size_of::<(u8, String, String)>()
                                    .saturating_add(metadata.1.capacity())
                                    .saturating_add(metadata.2.capacity());
                                ws.ws.used = ws.ws.used.saturating_sub(bytes);
                                stripe_garbage.metadata.push(metadata);
                            }
                            let primary = series.reference;
                            let aliases = series.aliases.take();
                            let zero_alias = std::mem::take(&mut series.zero_alias);
                            plan.deleted_refs.push(primary);
                            self.ref_stripes[ref_stripe_idx(primary)]
                                .write()
                                .unwrap_or_else(PoisonError::into_inner)
                                .remove_for(primary, slot);
                            if zero_alias
                                && self.ref_stripes[ref_stripe_idx(0)]
                                    .write()
                                    .unwrap_or_else(PoisonError::into_inner)
                                    .remove_for(0, slot)
                            {
                                plan.deleted_refs.push(0);
                            }
                            if let Some(aliases) = aliases {
                                let bytes =
                                    size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
                                ws.ws.used = ws.ws.used.saturating_sub(bytes);
                                for alias in &*aliases {
                                    if self.ref_stripes[ref_stripe_idx(*alias)]
                                        .write()
                                        .unwrap_or_else(PoisonError::into_inner)
                                        .remove_for(*alias, slot)
                                    {
                                        plan.deleted_refs.push(*alias);
                                    }
                                }
                                stripe_garbage.aliases.push(aliases);
                            }
                            let del_epoch = stripe.changed[local].max(epoch);
                            self.delete_series_slot_in_stripe(
                                &mut stripe,
                                slot,
                                del_epoch,
                                had_disk_chunks,
                                &mut stripe_garbage,
                            );
                        } else {
                            if needs_tombstone_trim {
                                let series = &mut stripe.series[local];
                                let tombstone_cutoff =
                                    Self::series_tombstone_cutoff(series, base_tombstone_cutoff);
                                series
                                    .tombstones
                                    .retain(|stone| *stone.end() >= tombstone_cutoff);
                                if !series.tombstones_canonical {
                                    series.tombstones_canonical =
                                        crate::tombstones::is_canonical(&series.tombstones);
                                }
                                stripe.changed[local] = stripe.changed[local].max(epoch);
                                stripe.mark_dirty(local_u32);
                                stripe_trimmed = true;
                            }
                            let series = &stripe.series[local];
                            if Self::in_order_min(series).is_none() {
                                stripe.empty_candidates.insert(local_u32);
                                if has_data {
                                    plan.surviving_without_in_order = true;
                                }
                            } else if !stripe.empty_candidates.is_empty() {
                                stripe.empty_candidates.remove(&local_u32);
                            }
                        }
                    }
                    if stripe_err.is_none() {
                        let mut stripe_any_ooo_disk = false;
                        for &local_u32 in &stripe.ooo_series {
                            let local = local_u32 as usize;
                            if !stripe.alive[local] {
                                continue;
                            }
                            for chunk in stripe.series[local]
                                .chunks
                                .iter()
                                .filter(|chunk| chunk.out_of_order)
                            {
                                stripe_any_ooo_disk = true;
                                let sequence = chunk.reference >> 32;
                                if sequence > 0 && sequence < u64::from(u32::MAX) {
                                    plan.oldest_ooo_chunk_file = Some(
                                        plan.oldest_ooo_chunk_file
                                            .map_or(sequence, |old| old.min(sequence)),
                                    );
                                }
                            }
                        }
                        stripe.any_disk_chunks =
                            stripe.in_order_disk_chunk_count > 0 || stripe_any_ooo_disk;
                    }
                    handle.sync_atomics(&stripe);
                }
                if stripe_deleted || stripe_trimmed {
                    // Invalidate view caches while still holding `_gate`
                    // (`epoch_gate.read()`) so any `Db::view()` taken between
                    // stripes or between Pass 2 and Phase 3a never reuses stale
                    // `visible_positions` naming deleted slots!
                    if stripe_deleted {
                        self.cache_generation.fetch_add(1, Ordering::Release);
                    }
                    let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                    if stripe_deleted && let Some(index) = view.index.take() {
                        stripe_garbage.index = Some(index);
                    }
                    view.visible_generation += 1;
                    if let Some(visible) = view.visible_positions.take() {
                        stripe_garbage.visible_positions = Some(visible);
                    }
                    view.published = None;
                    view.view_generation += 1;
                    view.last_view = std::sync::Weak::new();
                    self.has_last_view.store(false, Ordering::Release);
                }
            }
            drop(stripe_garbage);
            if let Some(error) = stripe_err {
                return Err(error);
            }
        }
        crate::compact::crash_point("head truncate_out_of_order after pass 2");

        // Pass 3: If `gc_cutoff_raised`, trim tombstones on `any_minimum_sensitive`
        // stripes one stripe at a time under `epoch_gate.read()`.
        if plan.gc_cutoff_raised {
            for handle in self.stripes.iter() {
                if !handle.any_minimum_sensitive.load(Ordering::Acquire) {
                    continue;
                }
                let _gate =
                    epoch_gate.map(|gate| gate.read().unwrap_or_else(PoisonError::into_inner));
                let epoch = self.ensure_mutating_epoch();
                let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
                let has_views = newest_view_epoch > 0;
                let pre_min_valid_time = self.min_valid_time.load(Ordering::Acquire);
                let pre_built_gc_cutoff = self
                    .current_built_gc_cutoff()
                    .or_else(|| self.current_gc_cutoff());
                let mut stripe_trimmed = false;
                {
                    let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                    if !stripe.any_minimum_sensitive {
                        handle.any_minimum_sensitive.store(false, Ordering::Release);
                        continue;
                    }
                    let mut ws = WorkspaceScope::new(&self.workspace_used, options);
                    for local in 0..stripe.series.len() {
                        if !stripe.alive[local] {
                            continue;
                        }
                        if has_views && Self::affected_by_minimum(&stripe.series[local]) {
                            Self::before_change_in_stripe(
                                handle,
                                &mut stripe,
                                local,
                                epoch,
                                newest_view_epoch,
                                pre_min_valid_time,
                                pre_built_gc_cutoff,
                                options,
                                &mut ws.ws,
                            )?;
                        }
                        if stripe.series[local].tombstones.is_empty() {
                            continue;
                        }
                        let series = &mut stripe.series[local];
                        let tombstone_cutoff =
                            Self::series_tombstone_cutoff(series, base_tombstone_cutoff);
                        let stones = series.tombstones.len();
                        series
                            .tombstones
                            .retain(|stone| *stone.end() >= tombstone_cutoff);
                        if series.tombstones.len() != stones {
                            if !series.tombstones_canonical {
                                series.tombstones_canonical =
                                    crate::tombstones::is_canonical(&series.tombstones);
                            }
                            stripe.changed[local] = stripe.changed[local].max(epoch);
                            stripe.mark_dirty(local as u32);
                            stripe_trimmed = true;
                        }
                    }
                }
                if stripe_trimmed {
                    let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                    view.published = None;
                    view.view_generation += 1;
                    view.last_view = std::sync::Weak::new();
                    self.has_last_view.store(false, Ordering::Release);
                }
            }
        }

        // Pass 4: Read-only collection of cached `oldest_in_order_chunk_file`
        // and `actual_in_order_min` (zero `.write()` locks on untouched stripes!).
        for handle in self.stripes.iter() {
            if handle.live_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(cur) = &mut plan.oldest_in_order {
                match stripe.oldest_in_order_chunk_file {
                    Some(Some(seq)) => *cur = Some(cur.map_or(seq, |old| old.min(seq))),
                    Some(None) => {}
                    None => plan.oldest_in_order = None,
                }
            }
            let stripe_min = match stripe.actual_in_order_min {
                Some(cached) => cached,
                None => {
                    let mut scanned: Option<i64> = None;
                    for (local, series) in stripe.series.iter().enumerate() {
                        if stripe.alive[local]
                            && let Some(series_min) = Self::in_order_min(series)
                        {
                            scanned = Some(scanned.map_or(series_min, |min| min.min(series_min)));
                        }
                    }
                    scanned
                }
            };
            if let Some(s_min) = stripe_min {
                plan.actual_in_order_min =
                    Some(plan.actual_in_order_min.map_or(s_min, |min| min.min(s_min)));
            }
        }
        plan.oldest_chunk_file =
            plan.oldest_in_order
                .map(|in_order| match (in_order, plan.oldest_ooo_chunk_file) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                });
        Ok(())
    }

    /// Error-recovery cleanup for unlocked `truncate_out_of_order` (outside
    /// `epoch_gate.write()`).
    pub(crate) fn abort_truncate_out_of_order_unlocked(
        &self,
        plan: TruncateOooPlan,
        garbage: &mut Truncated,
    ) {
        if plan.deleted_count > 0 {
            let keep_until = self.time_range().map_or(plan.mint, |(min, _)| min);
            self.record_wal_expiries(&plan.deleted_refs, keep_until);
            let cutoff = self.ensure_mutating_epoch();
            self.wait_for_view_scans_before(cutoff);
            let deleted_set: HashSet<u64, RefBuildHasher> =
                plan.deleted_refs.iter().copied().collect();
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .prune_dead_refs(&deleted_set, &mut garbage.labels);
            garbage.deleted_refs.extend(plan.deleted_refs);
            self.cache_generation.fetch_add(1, Ordering::Release);
            {
                let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(index) = view.index.take() {
                    garbage.index = Some(index);
                }
                view.visible_generation += 1;
                if let Some(visible) = view.visible_positions.take() {
                    garbage.visible_positions = Some(visible);
                }
                view.published = None;
                view.view_generation += 1;
                view.last_view = std::sync::Weak::new();
                self.has_last_view.store(false, Ordering::Release);
            }
            self.shrink_oversized_tables();
        }
    }

    pub(crate) fn abort_truncate_out_of_order_post(
        &self,
        post: TruncateOooPost,
        garbage: &mut Truncated,
    ) {
        if !post.deleted_refs.is_empty() {
            self.record_wal_expiries(&post.deleted_refs, post.keep_until);
            self.wait_for_view_scans_before(post.prune_cutoff_epoch);
            let deleted_set: HashSet<u64, RefBuildHasher> =
                post.deleted_refs.iter().copied().collect();
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .prune_dead_refs(&deleted_set, &mut garbage.labels);
            garbage.deleted_refs.extend(post.deleted_refs);
            self.shrink_oversized_tables();
        }
    }

    /// Phase 3a of unlocked `truncate_out_of_order` (~2 µs under `gc_mtx` +
    /// `epoch_gate.write()`): folds concurrent OOO/GC atomics, updates
    /// `ooo_time_range` / `gc_cutoff` / `min_valid_time` (without raising
    /// `gc_cutoff` for `#59`), and invalidates view caches.
    pub(crate) fn finish_truncate_out_of_order_fenced(
        &self,
        mut plan: TruncateOooPlan,
        garbage: &mut Truncated,
    ) -> std::result::Result<TruncateOooPost, (Error, TruncateOooPost)> {
        let conc_ooo_min = self.ooo_concurrent_min.load(Ordering::Acquire);
        let conc_ooo_max = self.ooo_concurrent_max.load(Ordering::Acquire);
        if conc_ooo_min != i64::MAX && conc_ooo_max != i64::MIN {
            extend_time_range(&mut plan.range, conc_ooo_min, conc_ooo_max);
        }
        let prev_ooo_range = self.out_of_order_range().map(|(lo, hi)| lo..=hi);
        let range_changed = prev_ooo_range != plan.range;
        self.set_ooo_time_range(plan.range.clone());
        if range_changed || plan.any_changed {
            self.invalidate_view();
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            view.published = None;
        }
        if !plan.any_changed {
            return Ok(TruncateOooPost {
                any_changed: false,
                deleted_refs: Vec::new(),
                keep_until: plan.mint,
                oldest_chunk_file: None,
                raised_to: None,
                prune_cutoff_epoch: 0,
            });
        }

        // Fold concurrent in-order minimum, OOO-without-in-order, and new chunk
        // file sequences written during Phase 2.
        let conc_min = self.gc_concurrent_min.load(Ordering::Acquire);
        if conc_min != i64::MAX {
            plan.actual_in_order_min = Some(
                plan.actual_in_order_min
                    .map_or(conc_min, |m| m.min(conc_min)),
            );
        }
        if self.gc_concurrent_without_in_order.load(Ordering::Acquire) {
            plan.surviving_without_in_order = true;
        }
        let min_new_file = self.gc_min_new_chunk_file.load(Ordering::Acquire);
        if min_new_file > 0
            && min_new_file < u64::from(u32::MAX)
            && let Some(oldest) = &mut plan.oldest_chunk_file
        {
            *oldest = Some(oldest.map_or(min_new_file, |old| old.min(min_new_file)));
        }

        if plan.gc_cutoff_raised {
            self.set_gc_cutoff(plan.new_gc_cutoff);
        }
        let cur_mint = self.min_valid_time.load(Ordering::Acquire);
        let actual_min = plan.actual_in_order_min.unwrap_or(cur_mint);
        {
            let cur_time_range = self.time_range();
            let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
            if !bounds.orphan_tombstones.is_empty() {
                let orphan_cutoff = cur_time_range.map_or(i64::MAX, |(lo, _)| lo.max(cur_mint));
                bounds.orphan_tombstones.retain_mut(|(_, set)| {
                    set.truncate_before(orphan_cutoff);
                    !set.as_slice().is_empty()
                });
            }
        }
        let (_, lowest_append) = self.appenders.snapshot_bounds();
        let mut raised_to = None;
        if !plan.surviving_without_in_order
            && let Some((range_start, head_max)) = self.time_range()
        {
            let cur = range_start.max(cur_mint);
            if actual_min > cur {
                let chunk_range = self.chunk_range_ms;
                let appendable_min = head_max.saturating_sub(chunk_range / 2).max(cur_mint);
                let mut raised = actual_min.min(appendable_min);
                if let Some(lowest) = lowest_append {
                    raised = raised.min(lowest);
                }
                if raised > cur {
                    if let Err(error) = self.before_minimum_change() {
                        let keep_until = self
                            .time_range()
                            .map_or(actual_min, |(min, _)| actual_min.max(min));
                        let prune_cutoff_epoch = if plan.deleted_count > 0 {
                            self.cache_generation.fetch_add(1, Ordering::Release);
                            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                            if let Some(index) = view.index.take() {
                                garbage.index = Some(index);
                            }
                            view.visible_generation += 1;
                            if let Some(visible) = view.visible_positions.take() {
                                garbage.visible_positions = Some(visible);
                            }
                            if view.bump {
                                view.epoch += 1;
                                view.bump = false;
                                self.current_epoch.store(view.epoch, Ordering::Release);
                                self.bump_needed.store(false, Ordering::Release);
                            }
                            view.epoch
                        } else {
                            0
                        };
                        return Err((
                            error,
                            TruncateOooPost {
                                any_changed: true,
                                deleted_refs: plan.deleted_refs,
                                keep_until,
                                oldest_chunk_file: plan.oldest_chunk_file,
                                raised_to: None,
                                prune_cutoff_epoch,
                            },
                        ));
                    }
                    self.min_valid_time.store(raised, Ordering::Release);
                    self.set_in_order_time_range(Some(raised..=head_max.max(raised)));
                    raised_to = Some(raised);
                    let mut bounds = self.bounds.write().unwrap_or_else(PoisonError::into_inner);
                    if !bounds.orphan_tombstones.is_empty() {
                        bounds.orphan_tombstones.retain_mut(|(_, set)| {
                            set.truncate_before(raised);
                            !set.as_slice().is_empty()
                        });
                    }
                }
            }
        }
        if plan.deleted_count > 0 {
            self.cache_generation.fetch_add(1, Ordering::Release);
        }
        let prune_cutoff_epoch = {
            let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
            if plan.deleted_count > 0
                && let Some(index) = view.index.take()
            {
                garbage.index = Some(index);
            }
            view.visible_generation += 1;
            if let Some(visible) = view.visible_positions.take() {
                garbage.visible_positions = Some(visible);
            }
            view.published = None;
            view.view_generation += 1;
            view.last_view = std::sync::Weak::new();
            self.has_last_view.store(false, Ordering::Release);
            if plan.deleted_count > 0 && view.bump {
                view.epoch += 1;
                view.bump = false;
                self.current_epoch.store(view.epoch, Ordering::Release);
                self.bump_needed.store(false, Ordering::Release);
            }
            view.epoch
        };
        let keep_until = match plan.surviving_without_in_order {
            true => self.time_range().map_or(cur_mint, |(min, _)| min),
            false => self
                .time_range()
                .map_or(actual_min, |(min, _)| actual_min.max(min)),
        };
        Ok(TruncateOooPost {
            any_changed: true,
            deleted_refs: plan.deleted_refs,
            keep_until,
            oldest_chunk_file: plan.oldest_chunk_file,
            raised_to,
            prune_cutoff_epoch,
        })
    }

    /// Phase 3b of unlocked `truncate_out_of_order` (under `gc_mtx` ONLY — NEVER
    /// under `epoch_gate.write()`!): updates stripe `truncated_to` if raised,
    /// records `wal_expiries`, waits off-gate for pre-truncation view scans,
    /// prunes `OrderState` by reference, and shrinks oversized tables.
    pub(crate) fn finish_truncate_out_of_order_unlocked(
        &self,
        post: TruncateOooPost,
        garbage: &mut Truncated,
    ) {
        if !post.any_changed {
            return;
        }
        if let Some(raised) = post.raised_to {
            for handle in self.stripes.iter() {
                let mut stripe = handle.data.write().unwrap_or_else(PoisonError::into_inner);
                stripe.truncated_to = stripe.truncated_to.max(raised);
                handle
                    .truncated_to
                    .store(stripe.truncated_to, Ordering::Release);
            }
        }
        garbage.oldest_chunk_file = post.oldest_chunk_file;
        if !post.deleted_refs.is_empty() {
            self.record_wal_expiries(&post.deleted_refs, post.keep_until);
            self.wait_for_view_scans_before(post.prune_cutoff_epoch);
            let deleted_set: HashSet<u64, RefBuildHasher> =
                post.deleted_refs.iter().copied().collect();
            self.order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .prune_dead_refs(&deleted_set, &mut garbage.labels);
            garbage.deleted_refs.extend(post.deleted_refs);
            self.shrink_oversized_tables();
        }
    }
}

/// Prepared series lookup for a lazy view: either ready immediately or a
/// snapshot to finish outside the write mutex.
pub(crate) enum PreparedSeries {
    Ready(crate::head::BuiltSeries),
    Build(Box<SeriesBuildTask>),
}

#[derive(Clone, Copy)]
struct SeriesBuildMeta {
    position: SlotId,
    changed: u64,
    cache_generation: u64,
    built_min: Option<i64>,
    built_gc_cutoff: Option<i64>,
    cacheable: bool,
}

/// A pending series copy to finish outside the head lock.
pub(crate) struct SeriesBuildTask {
    meta: SeriesBuildMeta,
    min_valid_time: i64,
    tombstone_cutoff: i64,
    exemplar_cutoff: i64,
    clamp_min_valid: Option<i64>,
    pending: PendingSeries,
}

impl SeriesBuildTask {
    /// Run `finish_series` outside the head lock.
    pub(crate) fn build(
        mut self,
        options: &ReplayOptions,
        workspace_used: usize,
    ) -> Result<BuiltSeriesTask> {
        // Hazard 1: mid-GC view reading an unvisited stripe clamps its private
        // `publication_copy` to `mint` off-lock (zero condvar wait).
        if let Some(mint) = self.clamp_min_valid {
            let series = &mut self.pending;
            let dropped = if series.in_order.is_empty() {
                0
            } else {
                series
                    .in_order
                    .partition_point(|sample| sample.timestamp < mint)
            };
            if dropped > 0 {
                series.histogram_reset_header = None;
                if dropped < series.in_order.len() {
                    let last = &series.in_order[dropped - 1];
                    let gauge = match &last.value {
                        HeadValue::Histogram(h) => {
                            h.counter_reset_hint == crate::CounterResetHint::Gauge
                        }
                        HeadValue::FloatHistogram(h) => {
                            h.counter_reset_hint == crate::CounterResetHint::Gauge
                        }
                        HeadValue::Float(_) => false,
                    };
                    if !matches!(last.value, HeadValue::Float(_)) {
                        series.histogram_seed = Some(Box::new((last.value.clone(), gauge)));
                    }
                } else {
                    series.histogram_seed = None;
                }
                series.in_order.drain(..dropped);
            }
            if !series.in_order_chunks.is_empty() {
                series.in_order_chunks.retain_mut(|chunk| {
                    if chunk.is_encoded() && chunk.max_time < mint {
                        false
                    } else {
                        if dropped > 0 {
                            chunk.start = chunk.start.saturating_sub(dropped);
                            chunk.end = chunk.end.saturating_sub(dropped);
                        }
                        true
                    }
                });
            }
            if !series.chunks.is_empty() {
                series
                    .chunks
                    .retain(|chunk| chunk.out_of_order || chunk.chunk.max_time >= mint);
                series.refresh_persisted_max();
            }
            if series
                .snapshot_head
                .as_ref()
                .is_some_and(|head| head.max_time < mint)
            {
                series.snapshot_head = None;
            }
            if series.last_in_order.is_some_and(|(ts, _)| ts < mint) {
                series.last_in_order = None;
            }
        }
        let mut workspace = Workspace {
            options: Cow::Borrowed(options),
            used: workspace_used,
        };
        let finished = finish_series(
            self.pending,
            &mut workspace,
            self.min_valid_time,
            self.tombstone_cutoff,
            self.exemplar_cutoff,
        )?
        .ok_or(ErrorKind::InvalidData("a view's series is not published"))?;
        Ok(BuiltSeriesTask {
            meta: self.meta,
            finished,
        })
    }
}

/// A series finished outside the head lock, ready for
/// [`LiveHead::install_built_series`].
pub(crate) struct BuiltSeriesTask {
    meta: SeriesBuildMeta,
    finished: Finished,
}

impl BuiltSeriesTask {
    pub(crate) fn into_built(self) -> crate::head::BuiltSeries {
        (
            self.finished.series,
            self.finished.samples,
            self.finished.chunks,
        )
    }
}

/// Prepared lazy view from [`LiveHead::prepare_view_fenced`].
pub(crate) enum PreparedView {
    Ready(Arc<HeadSnapshot>),
    NeedsScan(Box<FencedViewScan>),
    Pending(Box<PendingView>),
}

/// State captured under the ~2 µs `epoch_gate.write()` fence for a cold
/// `Db::view()` scan that runs off-lock in [`LiveHead::complete_view_scan`].
pub(crate) struct FencedViewScan {
    view_epoch: u64,
    min_valid_time: i64,
    gc_cutoff: Option<i64>,
    gc_active_mint: Option<i64>,
    visible_generation: u64,
    view_generation: u64,
    exemplars: PendingViewExemplars,
    stats: ReplayStats,
    time_range: Option<RangeInclusive<i64>>,
    out_of_order_time_range: Option<RangeInclusive<i64>>,
    orphan_tombstones: u64,
    options: ReplayOptions,
    workspace_used: usize,
}

/// State captured under the ~2 µs `epoch_gate.write()` fence for a lazy
/// compaction/snapshot series scan that runs off-lock in
/// [`LiveHead::complete_lazy_series_scan`] or [`LiveHead::complete_stale_lazy_series_scan`].
pub(crate) struct FencedLazySeriesScan {
    view_epoch: u64,
    min_valid_time: i64,
    gc_cutoff: Option<i64>,
    gc_active_mint: Option<i64>,
    cached_positions: Option<Arc<Vec<SlotId>>>,
}

enum PendingViewIndex {
    Ready(Arc<HeadIndex>),
    Build {
        labels: Vec<crate::head::SeriesLabels>,
        visible_generation: Option<u64>,
        options: ReplayOptions,
        workspace_used: usize,
    },
}

enum PendingViewExemplars {
    Ready(Arc<Vec<ExemplarSeries>>),
    Build {
        task: crate::exemplar::ExemplarSnapshotTask,
        exemplar_generation: u64,
    },
}

/// A registered lazy view whose postings index and/or exemplar snapshot are
/// built outside the head lock.
pub(crate) struct PendingView {
    series: crate::head::SeriesSet,
    positions: Arc<Vec<SlotId>>,
    index: PendingViewIndex,
    exemplars: PendingViewExemplars,
    stats: ReplayStats,
    time_range: Option<RangeInclusive<i64>>,
    out_of_order_time_range: Option<RangeInclusive<i64>>,
    sharding: bool,
    stale_series_drift: u64,
    orphan_tombstones: u64,
    view_generation: u64,
}

impl PendingView {
    /// Build any uncached postings index and exemplar snapshot outside the
    /// head lock.
    pub(crate) fn build(self) -> Result<FinishedView> {
        let (index, built_index) = match self.index {
            PendingViewIndex::Ready(index) => (index, None),
            PendingViewIndex::Build {
                labels,
                visible_generation,
                options,
                workspace_used,
            } => {
                let mut workspace = Workspace {
                    options: Cow::Borrowed(&options),
                    used: workspace_used,
                };
                let index = Arc::new(HeadIndex::build(labels.as_slice(), &mut workspace)?);
                let built = visible_generation.map(|generation| (generation, Arc::clone(&index)));
                (index, built)
            }
        };
        let (exemplars, built_exemplars) = match self.exemplars {
            PendingViewExemplars::Ready(exemplars) => (exemplars, None),
            PendingViewExemplars::Build {
                task,
                exemplar_generation,
            } => {
                let built = task.build()?;
                (
                    Arc::clone(built.series()),
                    Some((exemplar_generation, built)),
                )
            }
        };
        let snapshot = Arc::new(HeadSnapshot {
            index,
            series: self.series,
            exemplars,
            stats: self.stats,
            lazy_stats: std::sync::OnceLock::new(),
            time_range: self.time_range,
            out_of_order_time_range: self.out_of_order_time_range,
            sharding: self.sharding,
            stale_series_drift: self.stale_series_drift,
            orphan_tombstones: self.orphan_tombstones,
        });
        Ok(FinishedView {
            snapshot,
            positions: self.positions,
            built_index,
            built_exemplars,
            view_generation: self.view_generation,
        })
    }
}

/// Completed out-of-lock view work for [`LiveHead::finish_view`].
pub(crate) struct FinishedView {
    pub(crate) snapshot: Arc<HeadSnapshot>,
    positions: Arc<Vec<SlotId>>,
    built_index: Option<(u64, Arc<HeadIndex>)>,
    built_exemplars: Option<(u64, crate::exemplar::BuiltExemplars)>,
    view_generation: u64,
}

fn decode_last_sample(encoding: u8, data: &[u8]) -> Result<SampleValue> {
    let mut last = None;
    for sample in crate::ChunkSamples::new(encoding, data)? {
        last = Some(sample?.value);
    }
    last.ok_or_else(|| ErrorKind::InvalidData("empty active head chunk").into())
}

fn snapshot_last_from_sample(
    value: &SampleValue,
) -> Result<crate::chunk_snapshot::SnapshotLastValue<'_>> {
    Ok(match value {
        SampleValue::Float(v) => crate::chunk_snapshot::SnapshotLastValue::Float(v.to_bits()),
        SampleValue::Histogram(h) => crate::chunk_snapshot::SnapshotLastValue::Histogram(h),
        SampleValue::FloatHistogram(h) => {
            crate::chunk_snapshot::SnapshotLastValue::FloatHistogram(h)
        }
    })
}

// Lazily: building an `ErrorKind` eagerly with `ok_or` runs its drop glue on
// every successful lookup, which shows in commit and query profiles.
fn series_not_found() -> ErrorKind {
    ErrorKind::SeriesNotFound
}

/// The names and values of `labels`, sorted and without duplicates.
pub(crate) fn symbol_table(
    labels: &[Arc<[(String, String)]>],
) -> std::collections::BTreeSet<String> {
    let mut symbols = std::collections::BTreeSet::new();
    for (name, value) in labels.iter().flat_map(|labels| labels.iter()) {
        for symbol in [name, value] {
            if !symbols.contains(symbol.as_str()) {
                symbols.insert(symbol.clone());
            }
        }
    }
    symbols
}

// Series with labels only, in label order, for resolving postings without
// building the series.
struct LabelSource(Vec<crate::head::SeriesLabels>);

impl crate::head::SeriesSource for LabelSource {
    fn series(&self, position: SlotId, _epoch: u64) -> Option<crate::head::BuiltSeries> {
        let (reference, labels) = &self.0[position.to_raw() as usize];
        let series = crate::head::HeadSeries {
            reference: *reference,
            labels: Arc::clone(labels),
            chunks: Vec::new(),
            samples: Vec::new(),
            in_order_chunks: Vec::new(),
            out_of_order: Vec::new(),
            out_of_order_chunks: Vec::new(),
            out_of_order_active_start: 0,
            tombstones: Default::default(),
            open_snapshot_chunk: false,
            restored_state: None,
        };
        Some((Arc::new(series), 0, 0))
    }
}

impl LiveHead {
    /// Snapshot `(order_generation, visible_generation, slot_epoch, min_valid_time,
    /// gc_cutoff)` for Hazard-8 optimistic off-lock deletion matching.
    pub(crate) fn deletion_generations(&self) -> DeletionGenerations {
        let vis_gen = self
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .visible_generation;
        let order_gen = self
            .order
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .order_generation;
        (
            order_gen,
            vis_gen,
            self.slot_epoch(),
            self.min_valid_time.load(Ordering::Acquire),
            self.current_gc_cutoff(),
        )
    }

    /// Run postings matching for `Db::delete` off `epoch_gate.write()` (caller
    /// holds `epoch_gate.read()` so slots cannot shift during the scan).
    /// Returns `(generations, matched_(reference, slot))`.
    pub(crate) fn match_deletion_series(
        &self,
        matchers: &[crate::Matcher],
    ) -> Result<(DeletionGenerations, Vec<(u64, SlotId)>)> {
        if self.time_range().is_none() {
            return Ok((self.deletion_generations(), Vec::new()));
        }
        let gens = self.deletion_generations();
        let min_valid_time = gens.3;
        let gc_cutoff = gens.4;
        {
            let mut order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            order.merge_unsorted();
        }
        let (positions, index) =
            self.visible_index(min_valid_time, gc_cutoff.unwrap_or(i64::MAX))?;
        let matched = self.match_positions_with_index(&positions, index, matchers)?;
        Ok((gens, matched))
    }

    fn match_positions_with_index(
        &self,
        positions: &[SlotId],
        index: Arc<HeadIndex>,
        matchers: &[crate::Matcher],
    ) -> Result<Vec<(u64, SlotId)>> {
        // Group positions by stripe to avoid re-locking stripes repeatedly,
        // preserving exact `positions` order in `labels`.
        let mut labels: Vec<Option<crate::head::SeriesLabels>> = vec![None; positions.len()];
        let mut by_stripe: Vec<(usize, usize, usize)> = Vec::with_capacity(positions.len());
        for (pos_idx, &slot) in positions.iter().enumerate() {
            by_stripe.push((slot.stripe(), slot.local(), pos_idx));
        }
        by_stripe.sort_unstable();
        let mut i = 0;
        while i < by_stripe.len() {
            let s = by_stripe[i].0;
            let stripe = self.stripes[s]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            while i < by_stripe.len() && by_stripe[i].0 == s {
                let (_, local, pos_idx) = by_stripe[i];
                i += 1;
                if local < stripe.series.len() {
                    let series = &stripe.series[local];
                    labels[pos_idx] = Some((series.reference, Arc::clone(&series.labels)));
                }
            }
        }
        let labels: Vec<crate::head::SeriesLabels> = labels
            .into_iter()
            .map(|entry| entry.unwrap_or_else(|| (0, empty_labels_arc())))
            .collect();
        let cells = crate::head::LazyCells::new(
            0,
            Arc::new(
                (0..labels.len())
                    .map(|idx| SlotId::from_raw(idx as u32))
                    .collect(),
            ),
        );
        let lookup = HeadSnapshot {
            index,
            series: crate::head::SeriesSet::lazy(Arc::new(LabelSource(labels)), Arc::new(cells)),
            exemplars: Arc::new(Vec::new()),
            stats: crate::head::ReplayStats::default(),
            lazy_stats: std::sync::OnceLock::new(),
            time_range: None,
            out_of_order_time_range: None,
            sharding: false,
            stale_series_drift: 0,
            orphan_tombstones: 0,
        };
        let mut matched = Vec::new();
        {
            let index = crate::HeadReader { head: &lookup }.index();
            let mut hint = 0;
            for reference in index.postings_for_matchers(matchers)? {
                let reference = reference?;
                let Some(position) = index.position_from(reference, &mut hint) else {
                    continue;
                };
                matched.push((reference.get(), positions[position]));
            }
        }
        drop(lookup);
        Ok(matched)
    }

    /// Build clamped deletion tombstones for pre-matched `(reference, slot)` pairs.
    /// Caller holds `epoch_gate.write()`.
    pub(crate) fn deletion_stones_for_matched(
        &self,
        start: i64,
        end: i64,
        matched: &[(u64, SlotId)],
    ) -> Result<Vec<WalTombstone>> {
        let Some((head_min, head_max)) = self.time_range() else {
            return Ok(Vec::new());
        };
        let (start, end) = (start.max(head_min), end.min(head_max));
        let _ = self.sync_minimum();
        let mut stones = Vec::new();
        for &(reference, slot) in matched {
            let Some((built, _, _)) = self.build_current(slot)? else {
                continue;
            };
            let series = crate::HeadSeriesView {
                series: built.as_ref(),
            };
            // Go `memSeries.minTime` and `maxTime`: in-order chunks only.
            let bounds = series
                .chunks()
                .filter(|chunk| !chunk.is_out_of_order())
                .filter(|chunk| *chunk.time_range().end() >= chunk.min_valid_time())
                .map(|chunk| chunk.time_range())
                .fold(None, |bounds: Option<(i64, i64)>, range| {
                    Some(bounds.map_or((*range.start(), *range.end()), |(min, max)| {
                        (min.min(*range.start()), max.max(*range.end()))
                    }))
                });
            let Some((min, max)) = bounds else {
                continue;
            };
            stones.push(WalTombstone {
                reference,
                min_time: start.max(min),
                max_time: end.min(max),
            });
        }
        Ok(stones)
    }

    /// Go `Head.Delete`'s tombstones for `start..=end`: the range clamped to
    /// the head range, then, for each matching series in reference order, to
    /// its in-order chunks. Series without in-order chunks get none. Nothing
    /// is applied; log the result, then pass it to [`Self::add_tombstones`].
    ///
    /// Postings come from the published labels, and only matching series
    /// are built: a delete matching nothing builds no series.
    /// Caller holds `epoch_gate.write()`.
    pub(crate) fn deletion_stones(
        &self,
        start: i64,
        end: i64,
        matchers: &[crate::Matcher],
    ) -> Result<Vec<WalTombstone>> {
        if self.time_range().is_none() {
            return Ok(Vec::new());
        }
        let (min_valid_time, _, gc_cutoff) = self.sync_minimum();
        {
            let mut order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
            order.merge_unsorted();
        }
        let (positions, index) =
            self.visible_index(min_valid_time, gc_cutoff.unwrap_or(i64::MAX))?;
        let matched = self.match_positions_with_index(&positions, index, matchers)?;
        self.deletion_stones_for_matched(start, end, &matched)
    }

    /// Add logged deletion intervals like Go's `MemTombstones.AddInterval`.
    /// Views created before keep the series as they were.
    /// Caller holds `epoch_gate.write()`.
    pub(crate) fn add_tombstones(&self, stones: &[WalTombstone]) -> Result<()> {
        if stones.is_empty() {
            return Ok(());
        }
        let epoch = self.ensure_mutating_epoch();
        let newest_view_epoch = self.newest_view_epoch.load(Ordering::Acquire);
        let min_valid_time = self.min_valid_time.load(Ordering::Acquire);
        let built_gc_cutoff = self
            .current_built_gc_cutoff()
            .or_else(|| self.current_gc_cutoff());
        let options = self.options_for_encoding();

        // Resolve slots first (Cycle-breaker (a): drop RefStripe before locking SeriesStripe).
        let mut by_stripe: Vec<(SlotId, usize)> = Vec::with_capacity(stones.len());
        for (idx, stone) in stones.iter().enumerate() {
            if let Some(slot) = self.position(stone.reference) {
                by_stripe.push((slot, idx));
            }
        }
        by_stripe.sort_unstable();

        let mut i = 0;
        let mut any_applied = false;
        while i < by_stripe.len() {
            let s = by_stripe[i].0.stripe();
            let handle = &self.stripes[s];
            let mut stripe_guard = handle.data.write().unwrap_or_else(PoisonError::into_inner);
            let stripe = &mut *stripe_guard;
            let mut ws = WorkspaceScope::new(&self.workspace_used, options);
            while i < by_stripe.len() && by_stripe[i].0.stripe() == s {
                let (slot, idx) = by_stripe[i];
                i += 1;
                let stone = &stones[idx];
                let local = slot.local();
                if local >= stripe.series.len()
                    || !stripe.alive[local]
                    || !stripe.series[local].owns_ref(stone.reference)
                {
                    continue;
                }
                Self::before_change_in_stripe(
                    handle,
                    stripe,
                    local,
                    epoch,
                    newest_view_epoch,
                    min_valid_time,
                    built_gc_cutoff,
                    options,
                    &mut ws.ws,
                )?;
                let series = &mut stripe.series[local];
                ws.ws.slot(&mut series.tombstones)?;
                crate::tombstones::add_head(
                    &mut series.tombstones,
                    &mut series.tombstones_canonical,
                    stone.min_time..=stone.max_time,
                );
                stripe.any_minimum_sensitive = true;
                stripe.changed[local] = epoch;
                stripe.mark_dirty(slot.local_u32());
                any_applied = true;
            }
            if stripe.any_minimum_sensitive {
                handle.any_minimum_sensitive.store(true, Ordering::Release);
            }
        }
        if any_applied {
            self.invalidate_view();
            self.view
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .published = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod head_chunk_writer_tests {
    use super::*;

    fn synced() -> Vec<u64> {
        SYNCED_HEAD_FILES.with(|synced| synced.borrow().clone())
    }

    #[test]
    fn cutting_a_head_chunk_file_syncs_the_finished_one() -> Result<()> {
        let root = std::env::temp_dir().join(format!("tsdb-rs-head-sync-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        SYNCED_HEAD_FILES.with(|synced| synced.borrow_mut().clear());
        let mut writer = HeadChunkWriter::new(&root);
        assert_eq!(writer.write(1, 0, 10, 1, &[0; 16])?.reference >> 32, 1);
        assert!(synced().is_empty());
        writer.cut_pending = true;
        assert_eq!(writer.write(1, 11, 20, 1, &[0; 16])?.reference >> 32, 2);
        // File 1 was synced before file 2 received its first chunk.
        assert_eq!(synced(), [1]);
        writer.close()?;
        assert_eq!(synced(), [1, 2]);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    fn labels_in_stripe(
        head: &LiveHead,
        target_stripe: usize,
        prefix: &str,
        mut i: usize,
    ) -> (Vec<(String, String)>, usize) {
        loop {
            let labels = vec![
                ("__name__".to_owned(), prefix.to_owned()),
                ("k".to_owned(), i.to_string()),
            ];
            let hash = hash_label_pairs(
                &head.label_hasher,
                labels.len(),
                labels.iter().map(|(n, v)| (n.as_str(), v.as_str())),
            );
            if series_stripe_idx(hash) == target_stripe {
                return (labels, i + 1);
            }
            i += 1;
        }
    }

    fn total_kept(head: &LiveHead) -> usize {
        head.stripes
            .iter()
            .map(|handle| {
                handle
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .kept
                    .len()
            })
            .sum()
    }

    fn total_ooo_series(head: &LiveHead) -> usize {
        head.stripes
            .iter()
            .map(|handle| {
                handle
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .ooo_series
                    .len()
            })
            .sum()
    }

    fn total_label_len(head: &LiveHead) -> usize {
        head.stripes
            .iter()
            .map(|handle| {
                handle
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .label_len()
            })
            .sum()
    }

    fn total_colliding_len(head: &LiveHead) -> usize {
        head.stripes
            .iter()
            .map(|handle| {
                handle
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .colliding_len()
            })
            .sum()
    }

    fn has_visible_positions(head: &LiveHead) -> bool {
        head.view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .visible_positions
            .is_some()
    }

    fn has_cached_exemplars(head: &LiveHead) -> bool {
        head.exemplar
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cached
            .is_some()
    }

    fn apply_metadata_for_test(head: &LiveHead, entries: Vec<crate::WalMetadata>) -> Result<()> {
        let mut by_stripe: Vec<(usize, SlotId, crate::WalMetadata)> = Vec::new();
        for entry in entries {
            if let Some(slot) = head.position(entry.reference) {
                by_stripe.push((slot.stripe(), slot, entry));
            }
        }
        by_stripe.sort_by_key(|(s, ..)| *s);
        let epoch = head.ensure_mutating_epoch();
        let newest_view_epoch = head.newest_view_epoch();
        let min_valid_time = head.min_valid_time();
        let built_gc_cutoff = head
            .current_built_gc_cutoff()
            .or_else(|| head.current_gc_cutoff());
        let mut ooo_out = Vec::new();
        let mut made_newly_visible = false;
        let applied_meta = by_stripe.len() as u64;
        let mut batch = head.begin_commit_batch(min_valid_time);
        let mut iter = by_stripe.into_iter().peekable();
        while let Some(&(s, ..)) = iter.peek() {
            let mut items = Vec::new();
            while iter.peek().is_some_and(|(st, ..)| *st == s) {
                let (_, slot, entry) = iter.next().expect("peeked");
                items.push(StripeCommitItem::Metadata {
                    slot,
                    entry: Some(entry),
                });
            }
            head.apply_stripe_commit_items(
                s,
                &mut items,
                &mut batch,
                epoch,
                newest_view_epoch,
                min_valid_time,
                built_gc_cutoff,
                None,
                &mut ooo_out,
                &mut made_newly_visible,
                None,
            )?;
        }
        head.finish_commit_batch(batch, true)?;
        head.record_metadata_commit(applied_meta)
    }

    fn prepare_view_for_test(
        head: &LiveHead,
        source: impl FnOnce(u64) -> Arc<dyn crate::head::SeriesSource>,
    ) -> Result<PreparedView> {
        let mut source = Some(source);
        let prepared = head.prepare_view_fenced(|epoch, _, _, _| {
            (source.take().expect("source called once"))(epoch)
        })?;
        match prepared {
            PreparedView::NeedsScan(scan) => head.complete_view_scan(*scan, |epoch, _, _, _| {
                (source.take().expect("source called once"))(epoch)
            }),
            other => Ok(other),
        }
    }

    fn mark_used_for_test(head: &LiveHead, slot: SlotId, id: u64, first_touch: bool) {
        let stripe = head.stripes[slot.stripe()]
            .data
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        head.mark_used_in_stripe(&stripe, slot.local(), id, first_touch);
    }

    #[test]
    fn reclaim_releases_metadata_charge_of_deleted_series() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("tsdb-rs-reclaim-metadata-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("wal"))?;
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        let reference = head
            .create(vec![("__name__".into(), "m".into())])?
            .reference;
        let slot = head.position(reference).expect("slot");
        let help = "h".repeat(64 * 1024);
        apply_metadata_for_test(
            &head,
            vec![crate::WalMetadata {
                reference,
                metric_type: 1,
                unit: String::new(),
                help,
            }],
        )?;
        let with_metadata = head.workspace_used();
        let expected_meta = size_of::<(u8, String, String)>() + 64 * 1024;
        assert!(with_metadata >= expected_meta);
        head.stripes[slot.stripe()]
            .data
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .series[slot.local()]
        .deleted = true;
        let mut garbage = Truncated::default();
        assert!(head.reclaim(&mut garbage)?);
        assert!(head.workspace_used() <= with_metadata - expected_meta);
        drop(garbage);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    // Reference implementation of `checkpoint_keep` using a full `ref_stripes` scan.
    fn reference_checkpoint_keep(head: &LiveHead, mint: i64) -> std::collections::HashSet<u64> {
        let mut keep: std::collections::HashSet<u64> = head
            .wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .expiries
            .iter()
            .filter(|(_, keep_until)| **keep_until >= mint)
            .map(|(reference, _)| *reference)
            .collect();
        let oldest_open = head.appenders.oldest_open();
        let mut kept_slots: std::collections::HashSet<SlotId> = std::collections::HashSet::new();
        for (s, handle) in head.stripes.iter().enumerate() {
            let stripe = handle.data.read().unwrap_or_else(PoisonError::into_inner);
            let appended_exemplar_times = stripe
                .appended_exemplar_times
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (local, series) in stripe.series.iter().enumerate() {
                let is_kept = !series.deleted
                    && (LiveHead::pending_commit_in_stripe(&stripe, local, oldest_open)
                        || stripe.newest[local].is_none_or(|newest| newest >= mint)
                        || exemplar_keeps(&appended_exemplar_times, local as u32, series, mint)
                        || !series.out_of_order.is_empty()
                        || series.chunks.iter().any(|chunk| chunk.out_of_order));
                if is_kept {
                    keep.insert(series.reference);
                    kept_slots.insert(SlotId::new_unchecked(s, local));
                }
            }
        }
        for ref_stripe in head.ref_stripes.iter() {
            let table = ref_stripe.read().unwrap_or_else(PoisonError::into_inner);
            for (&reference, &slot) in table.iter() {
                if kept_slots.contains(&slot) {
                    keep.insert(reference);
                }
            }
        }
        keep
    }

    #[test]
    fn checkpoint_keep_and_truncate_memory_handle_aliases_rebound_zero_and_expiries() -> Result<()>
    {
        let root =
            std::env::temp_dir().join(format!("tsdb-rs-checkpoint-keep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let wal = root.join("wal");
        fs::create_dir_all(&wal)?;
        let mut writer = crate::wal_writer::WalWriter::create(
            &wal,
            0,
            crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
            crate::wal_writer::WalCompression::None,
        )?;
        let labels_a = vec![("__name__".to_owned(), "a".to_owned())];
        let labels_b = vec![("__name__".to_owned(), "b".to_owned())];
        let labels_c = vec![("__name__".to_owned(), "c".to_owned())];
        // Series A: primary 1, dense alias 2, sparse alias 1_000_000, then zero alias 0.
        // Series B: primary 3, dense alias 4, rebinds zero alias 0 away from A.
        // Series C: primary 5, dense alias 6, sparse alias 2_000_000.
        writer.log(&[crate::wal_encode::series(&[
            WalSeries {
                reference: 1,
                labels: labels_a.clone(),
            },
            WalSeries {
                reference: 2,
                labels: labels_a.clone(),
            },
            WalSeries {
                reference: 1_000_000,
                labels: labels_a.clone(),
            },
            WalSeries {
                reference: 0,
                labels: labels_a,
            },
            WalSeries {
                reference: 3,
                labels: labels_b.clone(),
            },
            WalSeries {
                reference: 4,
                labels: labels_b.clone(),
            },
            WalSeries {
                reference: 0,
                labels: labels_b,
            },
            WalSeries {
                reference: 5,
                labels: labels_c.clone(),
            },
            WalSeries {
                reference: 6,
                labels: labels_c.clone(),
            },
            WalSeries {
                reference: 2_000_000,
                labels: labels_c,
            },
        ])])?;
        let float_sample = |reference, timestamp, value| WalSample {
            reference,
            sample: Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::Float(value),
            },
        };
        // A survives past 200 (even though it has stale zero_alias=true after B rebound ref 0);
        // B and C have samples only at 100 and are dropped at mint=200.
        writer.log(&[crate::wal_encode::floats(
            &[
                float_sample(1, 500, 1.0),
                float_sample(3, 100, 2.0),
                float_sample(5, 100, 3.0),
            ],
            false,
        )])?;
        writer.close()?;

        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        let a_slot = head.position(1).expect("A slot");

        // Before truncation: at mint=200 only A is kept, and ref 0 belongs to B (not kept),
        // so ref 0 must NOT be in checkpoint_keep(200) despite A.zero_alias == true.
        for mint in [0, 100, 101, 200, 500, 501] {
            assert_eq!(
                head.checkpoint_keep(mint),
                reference_checkpoint_keep(&head, mint),
                "before truncation mint={mint}"
            );
        }
        let keep_200 = head.checkpoint_keep(200);
        assert!(keep_200.contains(&1));
        assert!(keep_200.contains(&2));
        assert!(keep_200.contains(&1_000_000));
        assert!(!keep_200.contains(&0));
        assert!(!keep_200.contains(&3));
        assert!(!keep_200.contains(&4));
        assert!(!keep_200.contains(&5));

        // Truncate at mint=200: B (3, 4, active zero alias 0) and C (5, 6, 2_000_000) are deleted;
        // A (1, 2, 1_000_000) survives in place.
        assert!(!head.truncate_memory(200)?.0);
        for gone in [0, 3, 4, 5, 6, 2_000_000] {
            assert_eq!(head.position(gone), None, "deleted ref {gone} still mapped");
            assert!(
                head.wal_expiry(gone).is_some(),
                "deleted ref {gone} missing from wal_expiries"
            );
        }
        for kept in [1, 2, 1_000_000] {
            assert_eq!(
                head.position(kept),
                Some(a_slot),
                "surviving ref {kept} lost"
            );
            assert!(
                head.wal_expiry(kept).is_none(),
                "surviving ref {kept} unexpectedly expired"
            );
        }
        for mint in [0, 200, 500, 501] {
            assert_eq!(
                head.checkpoint_keep(mint),
                reference_checkpoint_keep(&head, mint),
                "after first truncation mint={mint}"
            );
        }

        // Now rebind ref 0 to a new surviving series D in A's stripe while deleting A
        // (which still has zero_alias=true): deleting A must NOT remove or expire D's active ref 0.
        let (labels_d, _) = labels_in_stripe(&head, a_slot.stripe(), "d", 0);
        let d_ref = head.create(labels_d)?.reference;
        let d_slot = head.position(d_ref).expect("created D");
        assert_eq!(d_slot.stripe(), a_slot.stripe());
        head.stripes[d_slot.stripe()]
            .data
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .series[d_slot.local()]
        .zero_alias = true;
        head.ref_stripes[ref_stripe_idx(0)]
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(0, d_slot);
        head.apply(
            d_ref,
            Sample {
                timestamp: 1000,
                start_timestamp: None,
                value: SampleValue::Float(4.0),
            },
            false,
        )?;
        head.wal_expiries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .expiries
            .clear();
        assert!(!head.truncate_memory(600)?.0);
        // A's primary + dense + sparse aliases are removed and expired; D's ref 0 stays live.
        for gone in [1, 2, 1_000_000] {
            assert_eq!(head.position(gone), None);
            assert!(head.wal_expiry(gone).is_some());
        }
        assert_eq!(head.position(d_ref), Some(d_slot));
        assert_eq!(head.position(0), Some(d_slot));
        assert!(head.wal_expiry(0).is_none());
        // Forced reclaim compacts D to local 0 of its stripe while preserving both its primary ref and alias 0.
        assert!(head.force_reclaim()?.0);
        let compacted = SlotId::new_unchecked(d_slot.stripe(), 0);
        assert_eq!(head.position(d_ref), Some(compacted));
        assert_eq!(head.position(0), Some(compacted));
        for mint in [600, 1000, 1001] {
            assert_eq!(
                head.checkpoint_keep(mint),
                reference_checkpoint_keep(&head, mint),
                "after second truncation mint={mint}"
            );
        }
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_out_of_order_no_op_skips_view_preservation_and_gc() -> Result<()> {
        struct NoopSource;
        impl crate::head::SeriesSource for NoopSource {
            fn series(&self, _position: SlotId, _epoch: u64) -> Option<crate::head::BuiltSeries> {
                None
            }
        }
        let root = std::env::temp_dir().join(format!("tsdb-rs-ooo-noop-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("wal"))?;
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        let reference = head
            .create(vec![("__name__".into(), "m".into())])?
            .reference;
        let m_slot = head.position(reference).expect("m slot");
        head.init_time(100)?;
        head.apply(
            reference,
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        let _view = head.view(|_| Arc::new(NoopSource))?;
        assert_eq!(total_kept(&head), 0);
        assert!(has_visible_positions(&head));

        // No series has out-of-order data to truncate: skip before_change_all and GC.
        assert!(!head.truncate_out_of_order(100)?.0);
        assert_eq!(total_kept(&head), 0);
        assert!(has_visible_positions(&head));

        // With an OOO-only series whose active chunk is cut, truncate_out_of_order
        // preserves the live view's pre-truncation series and collects the emptied series.
        let ooo_ref = head
            .create(vec![("__name__".into(), "ooo".into())])?
            .reference;
        let ooo_slot = head.position(ooo_ref).expect("ooo slot");
        head.apply(
            ooo_ref,
            Sample {
                timestamp: 50,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            true,
        )?;
        let view2 = head.view(|_| Arc::new(NoopSource))?;
        let epoch2 = head.current_epoch();
        let mut chunk_writer = HeadChunkWriter::new(&root);
        let markers = head.cut_out_of_order_with_writer(&mut chunk_writer)?;
        assert_eq!(markers.len(), 1);
        let last = markers[0].chunk_reference;
        // Register a cold view after the cut so `truncate_out_of_order`'s own
        // `before_change` call is what preserves the series for it.
        let view3 = head.view(|_| Arc::new(NoopSource))?;
        let epoch3 = head.current_epoch();
        assert!(!head.truncate_out_of_order(last)?.0);
        assert_eq!(head.position(ooo_ref), None);
        // Untouched in-order series was NOT cloned into `kept` (#74 part 5).
        assert!(
            !head.stripes[m_slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .kept
                .contains_key(&m_slot.local_u32())
        );
        // Both views still see the OOO sample in `kept`.
        assert_eq!(view2.series.len(), 2);
        assert_eq!(view3.series.len(), 2);
        let saved2 = head.series_at(ooo_slot, epoch2)?;
        assert_eq!(saved2.0.out_of_order.len(), 1);
        assert_eq!(saved2.0.out_of_order[0].timestamp, 50);
        // `view3` was taken after `cut_out_of_order` moved the OOO chunk to
        // disk-backed `chunks_head`, and `truncate_out_of_order` preserved it
        // in `kept`.
        let saved3 = head.series_at(ooo_slot, epoch3)?;
        assert!(saved3.0.out_of_order.is_empty());
        assert_eq!(saved3.0.chunks.len(), 1);
        assert!(saved3.0.chunks[0].out_of_order);
        assert_eq!(saved3.0.chunks[0].min_time, 50);
        assert_eq!(saved3.0.chunks[0].max_time, 50);
        let decoded = saved3.0.chunks[0].data.read(None)?;
        let samples: Vec<_> = crate::ChunkSamples::new(saved3.0.chunks[0].encoding, &decoded)?
            .collect::<Result<_>>()?;
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].timestamp, 50);
        assert_eq!(samples[0].value, SampleValue::Float(2.0));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_memory_defers_dropping_freed_payloads_and_updates_label_index() -> Result<()> {
        const HOUR: i64 = 3_600_000;
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-truncate-deferred-drop-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("wal"))?;
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        head.init_time(0)?;

        // Place all 4 series in the same stripe so we can exercise in-stripe
        // hash collisions, promotion, deferred drops, and compaction.
        let target_stripe = 7;
        let (dead_labels, next) = labels_in_stripe(&head, target_stripe, "dead", 0);
        let (keep_labels, next) = labels_in_stripe(&head, target_stripe, "keep", next);
        let (colliding_dead, next) = labels_in_stripe(&head, target_stripe, "colliding_dead", next);
        let (colliding_keep, _) = labels_in_stripe(&head, target_stripe, "colliding_keep", next);

        let dead_ref = head.create(dead_labels.clone())?.reference;
        let keep_ref = head.create(keep_labels.clone())?.reference;
        let cdead_ref = head.create(colliding_dead.clone())?.reference;
        let ckeep_ref = head.create(colliding_keep.clone())?.reference;

        let dead_slot = head.position(dead_ref).expect("dead");
        let keep_slot = head.position(keep_ref).expect("keep");
        let cdead_slot = head.position(cdead_ref).expect("cdead");
        let ckeep_slot = head.position(ckeep_ref).expect("ckeep");
        assert_eq!(dead_slot, SlotId::new_unchecked(target_stripe, 0));
        assert_eq!(keep_slot, SlotId::new_unchecked(target_stripe, 1));
        assert_eq!(cdead_slot, SlotId::new_unchecked(target_stripe, 2));
        assert_eq!(ckeep_slot, SlotId::new_unchecked(target_stripe, 3));
        assert_eq!(total_label_len(&head), 4);

        // Force `dead` (local 0) to collide with `colliding_keep` (local 3) at
        // `colliding_keep`'s hash so deleting local 0 promotes `colliding_keep`
        // out of `label_colliding`, and move `colliding_dead` (local 2) into
        // `label_colliding` to verify colliding removal and deferred Arc drops.
        {
            let mut stripe = head.stripes[target_stripe]
                .data
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let h_dead = stripe.series[0].label_hash;
            let h_cdead = stripe.series[2].label_hash;
            let h_ckeep = stripe.series[3].label_hash;
            stripe.force_same_hash_collision_for_test(h_dead, 0, h_ckeep, 3);
            stripe.series[0].label_hash = h_ckeep;
            stripe.move_to_colliding_for_test(h_cdead, 2);
        }
        assert_eq!(total_colliding_len(&head), 2);
        assert_eq!(total_label_len(&head), 4);

        let sample = |t: i64, v: f64| Sample {
            timestamp: t,
            start_timestamp: None,
            value: SampleValue::Float(v),
        };
        // Dead series only have data before 2h; surviving series span past 2h
        // so their [0, 2h) chunk is sealed and truncated while the open chunk survives.
        head.apply(dead_ref, sample(0, 1.0), false)?;
        head.apply(cdead_ref, sample(0, 1.0), false)?;
        for r in [keep_ref, ckeep_ref] {
            head.apply(r, sample(0, 1.0), false)?;
            head.apply(r, sample(HOUR, 2.0), false)?;
            head.apply(r, sample(2 * HOUR, 3.0), false)?;
            head.apply(r, sample(3 * HOUR, 4.0), false)?;
        }

        // Warm `visible_positions` and per-series `cache`, then release the view.
        let mut view_epoch = 0;
        let view = head.view(|epoch| {
            view_epoch = epoch;
            Arc::new(NoopSource)
        })?;
        for slot in [dead_slot, keep_slot, cdead_slot, ckeep_slot] {
            let _ = head.build_current(slot)?;
        }
        drop(view);
        drop(head.release_view(view_epoch));

        // Capture weak references to allocations that must stay alive until
        // the caller drops `Truncated` outside the state lock.
        let (
            dead_labels_weak,
            dead_labels_refs_before,
            cdead_labels_weak,
            cdead_labels_refs_before,
            dead_cached_weak,
            sealed_chunk_weak,
        ) = {
            let mut stripe = head.stripes[target_stripe]
                .data
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let dead_labels_weak = Arc::downgrade(&stripe.series[0].labels);
            let dead_labels_refs_before = dead_labels_weak.strong_count();
            let cdead_labels_weak = Arc::downgrade(&stripe.series[2].labels);
            let cdead_labels_refs_before = cdead_labels_weak.strong_count();
            let dead_cached_weak = Arc::downgrade(
                &stripe.cache[0]
                    .as_ref()
                    .and_then(Option::as_ref)
                    .expect("cached dead series")
                    .series,
            );
            let sealed_chunk_weak =
                Arc::downgrade(stripe.series[1].in_order_chunks[0].data.bytes_arc());
            // Clear `keep`'s cache entry so only `PendingSeries` holds the sealed chunk Arc.
            stripe.cache[1] = None;
            (
                dead_labels_weak,
                dead_labels_refs_before,
                cdead_labels_weak,
                cdead_labels_refs_before,
                dead_cached_weak,
                sealed_chunk_weak,
            )
        };
        let visible_index_weak = Arc::downgrade(
            &head
                .view
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .visible_positions
                .as_ref()
                .expect("cached visible_positions")
                .1,
        );

        let (moved, garbage) = head.truncate_memory(2 * HOUR)?;
        assert!(!moved);
        assert_eq!(head.live_count(), 2);
        assert_eq!(head.free_slot_count(), 2);
        assert_eq!(total_label_len(&head), 2);
        assert_eq!(total_colliding_len(&head), 0);
        assert_eq!(head.lookup(&dead_labels), None);
        assert_eq!(head.lookup(&colliding_dead), None);
        assert_eq!(head.lookup(&keep_labels), Some(keep_ref));
        assert_eq!(head.lookup(&colliding_keep), Some(ckeep_ref));
        assert_eq!(head.position(dead_ref), None);
        assert_eq!(head.position(cdead_ref), None);
        assert_eq!(head.position(keep_ref), Some(keep_slot));
        assert_eq!(head.position(ckeep_ref), Some(ckeep_slot));

        // Freed payloads — including `OrderEntry.labels` and `PendingSeries.labels`
        // Arcs — remain alive with unchanged strong counts inside `garbage` until
        // dropped outside the lock.
        assert_eq!(dead_labels_weak.strong_count(), dead_labels_refs_before);
        assert_eq!(cdead_labels_weak.strong_count(), cdead_labels_refs_before);
        assert_eq!(dead_cached_weak.strong_count(), 1);
        assert_eq!(visible_index_weak.strong_count(), 1);
        assert_eq!(sealed_chunk_weak.strong_count(), 1);

        drop(garbage);
        assert_eq!(dead_labels_weak.strong_count(), 0);
        assert_eq!(cdead_labels_weak.strong_count(), 0);
        assert_eq!(dead_cached_weak.strong_count(), 0);
        assert_eq!(visible_index_weak.strong_count(), 0);
        assert_eq!(sealed_chunk_weak.strong_count(), 0);

        // Forced reclaim compacts surviving slots within the stripe and renumbers `ref_stripes`.
        let (reclaimed, reclaim_garbage) = head.force_reclaim()?;
        assert!(reclaimed);
        drop(reclaim_garbage);
        assert_eq!(head.slots(), 2);
        assert_eq!(head.lookup(&keep_labels), Some(keep_ref));
        assert_eq!(head.lookup(&colliding_keep), Some(ckeep_ref));
        assert_eq!(
            head.position(keep_ref),
            Some(SlotId::new_unchecked(target_stripe, 0))
        );
        assert_eq!(
            head.position(ckeep_ref),
            Some(SlotId::new_unchecked(target_stripe, 1))
        );

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn release_view_defers_dropping_kept_versions() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-release-view-deferred-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("wal"))?;
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        let reference = head
            .create(vec![("__name__".into(), "m".into())])?
            .reference;
        let slot = head.position(reference).expect("slot");
        head.init_time(100)?;
        head.apply(
            reference,
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        let mut view_epoch = 0;
        let view = head.view(|epoch| {
            view_epoch = epoch;
            Arc::new(NoopSource)
        })?;
        // Mutating the series preserves the pre-change version in the stripe's `kept`.
        head.apply(
            reference,
            Sample {
                timestamp: 200,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            false,
        )?;
        // Rebuild the current cache entry so `kept` is the sole owner of the old Arc.
        let _ = head.build_current(slot)?;
        let kept_weak = Arc::downgrade(
            &head.stripes[slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .kept[&slot.local_u32()][0]
                .2
                .0,
        );
        drop(view);
        let released = head.release_view(view_epoch);
        assert_eq!(total_kept(&head), 0);
        assert_eq!(kept_weak.strong_count(), 1);
        drop(released);
        assert_eq!(kept_weak.strong_count(), 0);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    // Regression test: when a pre-deleted series from WAL replay coexists with
    // a newly GC-deleted series carrying large metadata, `LiveHead::open` +
    // `truncate_memory` + `reclaim` must subtract metadata workspace charges
    // exactly once so later metadata updates on surviving series never underflow.
    #[test]
    fn truncate_memory_with_pre_deleted_series_charges_metadata_once() -> Result<()> {
        const HOUR: i64 = 3_600_000;
        let root =
            std::env::temp_dir().join(format!("tsdb-rs-pre-deleted-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let wal = root.join("wal");
        fs::create_dir_all(&wal)?;
        let mut writer = crate::wal_writer::WalWriter::create(
            &wal,
            0,
            crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
            crate::wal_writer::WalCompression::None,
        )?;
        writer.log(&[
            crate::wal_encode::series(&[WalSeries {
                reference: 1,
                labels: vec![("__name__".to_owned(), "replay_deleted".to_owned())],
            }]),
            crate::wal_encode::tombstones(&[WalTombstone {
                reference: 1,
                min_time: i64::MIN,
                max_time: i64::MAX,
            }]),
        ])?;
        writer.close()?;

        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        // Pre-deleted replay series are skipped during `Replay -> StripedHead` conversion.
        assert_eq!(head.slots(), 0);
        // Place `dead` and `live` in the same stripe so `force_reclaim` compacts
        // the deleted slot out of a stripe with a surviving series.
        let (dead_labels, next) = labels_in_stripe(&head, 3, "dead", 0);
        let (live_labels, _) = labels_in_stripe(&head, 3, "live", next);
        let dead = head.create(dead_labels)?.reference;
        let live = head.create(live_labels)?.reference;
        head.init_time(0)?;
        let sample = |t: i64, v: f64| Sample {
            timestamp: t,
            start_timestamp: None,
            value: SampleValue::Float(v),
        };
        head.apply(dead, sample(0, 0.0), false)?;
        head.apply(live, sample(0, 0.0), false)?;
        head.apply(live, sample(4 * HOUR, 1.0), false)?;
        apply_metadata_for_test(
            &head,
            vec![
                crate::WalMetadata {
                    reference: dead,
                    metric_type: 1,
                    unit: String::new(),
                    help: "x".repeat(1024 * 1024),
                },
                crate::WalMetadata {
                    reference: live,
                    metric_type: 1,
                    unit: String::new(),
                    help: "y".repeat(64 * 1024),
                },
            ],
        )?;
        let (moved, garbage) = head.truncate_memory(2 * HOUR)?;
        assert!(!moved);
        assert_eq!(head.live_slots(), 1);
        drop(garbage);
        let (reclaimed, reclaim_garbage) = head.force_reclaim()?;
        assert!(reclaimed);
        assert_eq!(head.slots(), 1);
        drop(reclaim_garbage);
        // Updating the surviving series' metadata subtracts its previous 64 KiB
        // charge; double-subtracting `dead`'s 1 MiB charge would underflow here.
        apply_metadata_for_test(
            &head,
            vec![crate::WalMetadata {
                reference: live,
                metric_type: 1,
                unit: String::new(),
                help: "z".to_owned(),
            }],
        )?;
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    // `truncate_memory` must release `HeadChunkFile` handles from both
    // `PendingSeries.chunks` and cached `Finished` entries before returning
    // `Truncated` (so `truncate_chunk_files` can unlink closed files on
    // Windows), while still deferring `Finished` / `HeadSeries` heap drops
    // until `Truncated` is dropped outside `RwLock<State>`.
    #[test]
    fn truncate_memory_releases_disk_chunk_handles_before_deferred_drop() -> Result<()> {
        const HOUR: i64 = 3_600_000;
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-truncate-disk-handle-release-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("wal"))?;
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        let dead = head
            .create(vec![("__name__".to_owned(), "dead".to_owned())])?
            .reference;
        let keep = head
            .create(vec![("__name__".to_owned(), "keep".to_owned())])?
            .reference;
        let dead_slot = head.position(dead).expect("dead");
        let keep_slot = head.position(keep).expect("keep");
        head.init_time(0)?;
        let sample = |t: i64, v: f64| Sample {
            timestamp: t,
            start_timestamp: None,
            value: SampleValue::Float(v),
        };
        head.apply(dead, sample(0, 1.0), false)?;
        head.apply(dead, sample(HOUR, 2.0), false)?;
        head.apply(dead, sample(2 * HOUR, 3.0), false)?;
        head.apply(keep, sample(0, 1.0), false)?;
        head.apply(keep, sample(HOUR, 2.0), false)?;
        head.apply(keep, sample(2 * HOUR, 3.0), false)?;
        head.apply(keep, sample(3 * HOUR, 4.0), false)?;
        head.apply(keep, sample(4 * HOUR, 5.0), false)?;

        let mut writer = HeadChunkWriter::new(&root);
        let written = head.mmap_head_chunks(&mut writer)?;
        assert!(written >= 2);
        // Close the writer so only `LiveHead` holds the `Arc<HeadChunkFile>`.
        writer.close()?;

        // Populate both per-stripe `cache` and `self.published` (eager test snapshot),
        // then drop the external handle so `LiveHead` is the sole owner.
        let snapshot = head.snapshot()?;
        drop(snapshot);

        let file_weak = {
            let stripe = head.stripes[dead_slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            match &stripe.series[dead_slot.local()].chunks[0].chunk.data {
                HeadChunkData::Disk { file, .. } => Arc::downgrade(file),
                HeadChunkData::Owned(_) => panic!("expected disk-backed chunks_head chunk"),
            }
        };
        // Track deferred heap payloads inside `Finished` without downgrading
        // `Arc<HeadSeries>` itself (a `Weak<HeadSeries>` blocks `Arc::get_mut`,
        // and production code never creates `Weak<HeadSeries>`).
        let dead_cached_chunk_weak = Arc::downgrade(
            head.stripes[dead_slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .cache[dead_slot.local()]
            .as_ref()
            .and_then(Option::as_ref)
            .expect("cached dead series")
            .series
            .in_order_chunks[0]
                .data
                .bytes_arc(),
        );
        let keep_cached_chunk_weak = Arc::downgrade(
            head.stripes[keep_slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .cache[keep_slot.local()]
            .as_ref()
            .and_then(Option::as_ref)
            .expect("cached keep series")
            .series
            .in_order_chunks[0]
                .data
                .bytes_arc(),
        );
        assert!(file_weak.strong_count() > 0);

        let (moved, garbage) = head.truncate_memory(4 * HOUR)?;
        assert!(!moved);
        assert_eq!(head.live_slots(), 1);
        // Every `HeadChunkFile` handle must already be released before
        // `truncate_chunk_files` runs (even while `garbage` is still alive).
        assert_eq!(file_weak.strong_count(), 0);
        // `Finished` / `HeadSeries` heap drops remain deferred until `drop(garbage)`.
        assert_eq!(garbage.finished.len(), 2);
        assert_eq!(dead_cached_chunk_weak.strong_count(), 1);
        assert_eq!(keep_cached_chunk_weak.strong_count(), 1);

        drop(garbage);
        assert_eq!(dead_cached_chunk_weak.strong_count(), 0);
        assert_eq!(keep_cached_chunk_weak.strong_count(), 0);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    struct NoopSource;
    impl crate::head::SeriesSource for NoopSource {
        fn series(&self, _position: SlotId, _epoch: u64) -> Option<crate::head::BuiltSeries> {
            None
        }
    }

    fn open_test_head(
        name: &str,
        options: ReplayOptions,
    ) -> Result<(std::path::PathBuf, LiveHead)> {
        let root = std::env::temp_dir().join(format!("tsdb-rs-live-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("wal"))?;
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &options, 0)?.head;
        Ok((root, head))
    }

    #[test]
    fn head_index_build_racing_with_series_creation_does_not_overwrite_cache() -> Result<()> {
        let (root, head) = open_test_head("race-create", ReplayOptions::default())?;
        let ref_a = head
            .create(vec![("__name__".into(), "a".into())])?
            .reference;
        let slot_a = head.position(ref_a).expect("slot_a");
        head.init_time(100)?;
        head.apply(
            ref_a,
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        let PreparedView::Pending(pending) =
            prepare_view_for_test(&head, |_| Arc::new(NoopSource))?
        else {
            panic!("expected pending view build for cold index");
        };
        let epoch1 = head.current_epoch();
        // Concurrent series creation happens while `HeadIndex::build` runs outside the lock.
        let ref_b = head
            .create(vec![("__name__".into(), "b".into())])?
            .reference;
        head.apply(
            ref_b,
            Sample {
                timestamp: 200,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            false,
        )?;
        let finished = pending.build()?;
        head.finish_view(&finished);
        // Stale index and stale last_view must NOT be installed.
        assert!(!has_visible_positions(&head));
        assert!(head.current_view().is_none());
        // The racing view sees exact series from its registration epoch (only `a`).
        assert_eq!(finished.snapshot.series.len(), 1);
        let refs: Vec<u64> = crate::HeadReader {
            head: &finished.snapshot,
        }
        .index()
        .all_postings()
        .map(crate::HeadSeriesRef::get)
        .collect();
        assert_eq!(refs, vec![ref_a]);
        assert_eq!(head.series_at(slot_a, epoch1)?.0.reference, ref_a);

        // Next view builds and caches both `a` and `b`.
        let view2 = head.view(|_| Arc::new(NoopSource))?;
        assert!(has_visible_positions(&head));
        assert_eq!(view2.series.len(), 2);
        let refs2: Vec<u64> = crate::HeadReader { head: &view2 }
            .index()
            .all_postings()
            .map(crate::HeadSeriesRef::get)
            .collect();
        assert_eq!(refs2, vec![ref_a, ref_b]);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn head_index_build_racing_with_gc_and_reclaim_keeps_registration_epoch() -> Result<()> {
        let (root, head) = open_test_head("race-gc", ReplayOptions::default())?;
        // Place `a` and `b` in the same stripe so forced reclaim renumbers `b` -> local 0.
        let (labels_a, next) = labels_in_stripe(&head, 5, "a", 0);
        let (labels_b, _) = labels_in_stripe(&head, 5, "b", next);
        let ref_a = head.create(labels_a)?.reference;
        let ref_b = head.create(labels_b)?.reference;
        let slot_a = head.position(ref_a).expect("slot_a");
        let slot_b = head.position(ref_b).expect("slot_b");
        assert_eq!(slot_a, SlotId::new_unchecked(5, 0));
        assert_eq!(slot_b, SlotId::new_unchecked(5, 1));
        head.init_time(100)?;
        head.apply(
            ref_a,
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        head.apply(
            ref_b,
            Sample {
                timestamp: 500,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            false,
        )?;
        let PreparedView::Pending(pending) =
            prepare_view_for_test(&head, |_| Arc::new(NoopSource))?
        else {
            panic!("expected pending view build");
        };
        let epoch1 = head.current_epoch();

        // Concurrent head truncation drops `a` into `free_slots` without moving
        // or cloning untouched `b`, then a forced reclaim renumbers `b` to local 0
        // while preserving `b` in `kept` for the in-flight view.
        assert!(!head.truncate_memory(200)?.0);
        assert_eq!(head.position(ref_a), None);
        assert_eq!(head.position(ref_b), Some(slot_b));
        assert!(
            !head.stripes[5]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .kept
                .contains_key(&1)
        );
        assert!(head.force_reclaim()?.0);
        assert_eq!(head.position(ref_b), Some(SlotId::new_unchecked(5, 0)));

        let finished = pending.build()?;
        head.finish_view(&finished);
        // Stale pre-GC index must NOT overwrite `visible_positions`.
        assert!(!has_visible_positions(&head));
        assert_eq!(finished.snapshot.series.len(), 2);
        // Both pre-GC slots remain readable at `epoch1` from `kept`.
        assert_eq!(head.series_at(slot_a, epoch1)?.0.reference, ref_a);
        assert_eq!(head.series_at(slot_b, epoch1)?.0.reference, ref_b);

        // Fresh view sees only surviving `b`.
        let view2 = head.view(|_| Arc::new(NoopSource))?;
        assert!(has_visible_positions(&head));
        let refs2: Vec<u64> = crate::HeadReader { head: &view2 }
            .index()
            .all_postings()
            .map(crate::HeadSeriesRef::get)
            .collect();
        assert_eq!(refs2, vec![ref_b]);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn out_of_lock_series_build_racing_with_commit_does_not_clobber_cache() -> Result<()> {
        let (root, head) = open_test_head("race-series-build", ReplayOptions::default())?;
        let ref_a = head
            .create(vec![("__name__".into(), "a".into())])?
            .reference;
        let slot_a = head.position(ref_a).expect("slot_a");
        head.init_time(100)?;
        head.apply(
            ref_a,
            Sample {
                timestamp: 100,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        let _view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        let (min_valid_time, _, gc_cutoff) = head.sync_minimum();
        let Some(PreparedSeries::Build(task)) =
            head.prepare_series_for_view(slot_a, epoch1, min_valid_time, gc_cutoff, None)?
        else {
            panic!("expected cold series to build outside the lock");
        };
        let options = head.options_snapshot();
        let used = head.workspace_used();

        // Concurrent commit mutates `a` while the reader builds `epoch1` outside the lock.
        head.apply(
            ref_a,
            Sample {
                timestamp: 200,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            false,
        )?;
        let built_task = task.build(&options, used)?;
        let _ = head.sync_minimum();
        let (built, replaced) = head.install_built_series(built_task, epoch1);
        // Must share the preserved `kept` version for `epoch1` (only t=100) and
        // leave the newer post-commit state dirty in the head cache.
        assert_eq!(built.0.in_order_samples().len(), 1);
        assert_eq!(built.0.in_order_samples()[0].timestamp, 100);
        assert!(replaced.is_some());
        assert!(
            head.stripes[slot_a.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .is_dirty[slot_a.local()]
        );

        let _view2 = head.view(|_| Arc::new(NoopSource))?;
        let epoch2 = head.current_epoch();
        let current = head.series_at(slot_a, epoch2)?;
        assert_eq!(current.0.in_order_samples().len(), 2);
        assert_eq!(current.0.in_order_samples()[1].timestamp, 200);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn exemplar_prepare_collect_handles_concurrent_update_and_caches_unchanged() -> Result<()> {
        let options = ReplayOptions {
            max_exemplars: 16,
            ..Default::default()
        };
        let (root, head) = open_test_head("race-exemplars", options)?;
        let ref_a = head
            .create(vec![("__name__".into(), "a".into())])?
            .reference;
        let ref_b = head
            .create(vec![("__name__".into(), "b".into())])?
            .reference;
        head.init_time(100)?;
        for (reference, ts) in [(ref_a, 100), (ref_b, 100)] {
            head.apply(
                reference,
                Sample {
                    timestamp: ts,
                    start_timestamp: None,
                    value: SampleValue::Float(1.0),
                },
                false,
            )?;
        }
        head.apply_exemplars(
            vec![
                WalExemplar {
                    reference: ref_a,
                    timestamp: 100,
                    value: 1.0,
                    labels: vec![("t".into(), "a1".into())],
                },
                WalExemplar {
                    reference: ref_b,
                    timestamp: 100,
                    value: 1.0,
                    labels: vec![("t".into(), "b1".into())],
                },
            ],
            &[true, true],
        )?;
        // First view caches both series' exemplars.
        let view1 = head.view(|_| Arc::new(NoopSource))?;
        assert!(has_cached_exemplars(&head));
        assert_eq!(view1.exemplars.len(), 2);

        // Update only `a`, then prepare a view and race with an update to `b`.
        head.apply_exemplars(
            vec![WalExemplar {
                reference: ref_a,
                timestamp: 200,
                value: 2.0,
                labels: vec![("t".into(), "a2".into())],
            }],
            &[true],
        )?;
        let PreparedView::Pending(pending) =
            prepare_view_for_test(&head, |_| Arc::new(NoopSource))?
        else {
            panic!("expected pending view for updated exemplars");
        };
        head.apply_exemplars(
            vec![WalExemplar {
                reference: ref_b,
                timestamp: 300,
                value: 3.0,
                labels: vec![("t".into(), "b2".into())],
            }],
            &[true],
        )?;
        let finished = pending.build()?;
        head.finish_view(&finished);
        // Stale snapshot must NOT overwrite `head.exemplars`.
        assert!(!has_cached_exemplars(&head));
        let eq = crate::exemplar::ExemplarQuerier::new(&finished.snapshot.exemplars, 0..1000)?;
        let counts: Vec<usize> = eq
            .select(&[&[]])?
            .map(|res| Ok(res?.exemplars().len()))
            .collect::<Result<_>>()?;
        assert_eq!(counts, vec![2, 1]);

        // Next view sees both updates and caches them.
        let view3 = head.view(|_| Arc::new(NoopSource))?;
        assert!(has_cached_exemplars(&head));
        let eq3 = crate::exemplar::ExemplarQuerier::new(&view3.exemplars, 0..1000)?;
        let counts3: Vec<usize> = eq3
            .select(&[&[]])?
            .map(|res| Ok(res?.exemplars().len()))
            .collect::<Result<_>>()?;
        assert_eq!(counts3, vec![2, 2]);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn out_of_lock_builds_do_not_repopulate_head_after_release_closed() -> Result<()> {
        let options = ReplayOptions {
            max_exemplars: 16,
            ..Default::default()
        };
        let (root, head) = open_test_head("race-release-closed", options)?;
        let reference = head
            .create(vec![("__name__".into(), "m".into())])?
            .reference;
        let slot = head.position(reference).expect("slot");
        head.init_time(0)?;
        // Append enough samples to seal one in-order chunk and start a second.
        for i in 0..150i64 {
            head.apply(
                reference,
                Sample {
                    timestamp: i * 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
        }
        head.apply_exemplars(
            vec![WalExemplar {
                reference,
                timestamp: 10_000,
                value: 1.0,
                labels: vec![("t".into(), "1".into())],
            }],
            &[true],
        )?;
        // Move the sealed chunk onto disk-backed `chunks_head`.
        let mut writer = HeadChunkWriter::new(&root);
        assert!(head.mmap_head_chunks(&mut writer)? > 0);
        writer.close()?;

        // Prepare both a pending view and a pending cold series build before close.
        let PreparedView::Pending(pending_view) =
            prepare_view_for_test(&head, |_| Arc::new(NoopSource))?
        else {
            panic!("expected pending view build");
        };
        let epoch = head.current_epoch();
        let (min_valid_time, _, gc_cutoff) = head.sync_minimum();
        let Some(PreparedSeries::Build(series_task)) =
            head.prepare_series_for_view(slot, epoch, min_valid_time, gc_cutoff, None)?
        else {
            panic!("expected cold series build task");
        };
        let opts = head.options_snapshot();
        let used = head.workspace_used();

        // Simulate `State::shutdown`: fill views, then drop retained state and FDs.
        head.fill_views();
        head.release_closed();
        assert!(head.is_closed());

        // Completing the in-flight out-of-lock builds must not repopulate any
        // cache or retain a `HeadChunkFile` handle on the closed `LiveHead`.
        let finished_view = pending_view.build()?;
        head.finish_view(&finished_view);
        assert!(!has_visible_positions(&head));
        assert!(!has_cached_exemplars(&head));
        assert!(head.current_view().is_none());

        let built_series = series_task.build(&opts, used)?;
        let (built, replaced) = head.install_built_series(built_series, epoch);
        assert!(replaced.is_none());
        assert_eq!(built.0.reference, reference);
        assert!(head.stripes.iter().all(|handle| {
            handle
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .cache
                .is_empty()
        }));
        assert_eq!(total_kept(&head), 0);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn out_of_lock_series_build_racing_with_mmap_head_chunks_does_not_repin_heap_cache()
    -> Result<()> {
        let (root, head) = open_test_head("race-mmap-cache", ReplayOptions::default())?;
        let reference = head
            .create(vec![("__name__".into(), "m".into())])?
            .reference;
        let slot = head.position(reference).expect("slot");
        head.init_time(0)?;
        for i in 0..150i64 {
            head.apply(
                reference,
                Sample {
                    timestamp: i * 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
        }
        let _view = head.view(|_| Arc::new(NoopSource))?;
        let epoch = head.current_epoch();
        let (min_valid_time, _, gc_cutoff) = head.sync_minimum();
        let Some(PreparedSeries::Build(task)) =
            head.prepare_series_for_view(slot, epoch, min_valid_time, gc_cutoff, None)?
        else {
            panic!("expected cold series build task");
        };
        let opts = head.options_snapshot();
        let used = head.workspace_used();

        // `mmap_head_chunks` moves the sealed chunk to disk and clears `cache[slot]`
        // without calling `before_change` (`changed[slot]` stays equal to `epoch`).
        let mut writer = HeadChunkWriter::new(&root);
        assert_eq!(head.mmap_head_chunks(&mut writer)?, 1);
        writer.close()?;
        assert!(
            head.stripes[slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .cache[slot.local()]
            .is_none()
        );

        // Finishing the stale pre-mmap build must NOT re-pin the heap-backed
        // `HeadSeries` into `cache[slot]`.
        let built_task = task.build(&opts, used)?;
        let _ = head.sync_minimum();
        let (built, replaced) = head.install_built_series(built_task, epoch);
        assert!(replaced.is_none());
        assert!(built.0.chunks.is_empty());
        {
            let stripe = head.stripes[slot.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            assert!(stripe.cache[slot.local()].is_none());
            assert!(stripe.is_dirty[slot.local()]);
        }

        // Rebuilding now populates `cache[slot]` with the disk-backed chunk.
        let current = head.build_current(slot)?.expect("published series");
        assert_eq!(current.0.chunks.len(), 1);
        assert!(matches!(
            current.0.chunks[0].data,
            crate::head::HeadChunkData::Disk { .. }
        ));

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_memory_with_open_view_preserves_only_affected_series_and_reuses_slots() -> Result<()>
    {
        let (root, head) = open_test_head("open-view-sparse-gc", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        // 200 untouched series (only in second block range, >= chunk_range).
        let mut untouched = Vec::new();
        for i in 0..200 {
            let reference = head
                .create(vec![
                    ("__name__".into(), "untouched".into()),
                    ("i".into(), format!("{i:03}")),
                ])?
                .reference;
            head.apply(
                reference,
                Sample {
                    timestamp: chunk_range + 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
            untouched.push(reference);
        }
        // 10 modified series (sealed chunk < chunk_range + open chunk >= chunk_range).
        let mut modified = Vec::new();
        for i in 0..10 {
            let reference = head
                .create(vec![
                    ("__name__".into(), "modified".into()),
                    ("i".into(), format!("{i:02}")),
                ])?
                .reference;
            head.apply(
                reference,
                Sample {
                    timestamp: 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(100.0 + i as f64),
                },
                false,
            )?;
            head.apply(
                reference,
                Sample {
                    timestamp: chunk_range + 2000,
                    start_timestamp: None,
                    value: SampleValue::Float(200.0 + i as f64),
                },
                false,
            )?;
            modified.push(reference);
        }
        // 15 deleted series (only < chunk_range).
        let mut deleted = Vec::new();
        let mut deleted_stripes = Vec::new();
        for i in 0..15 {
            let reference = head
                .create(vec![
                    ("__name__".into(), "deleted".into()),
                    ("i".into(), format!("{i:02}")),
                ])?
                .reference;
            let slot = head.position(reference).expect("deleted slot");
            deleted_stripes.push(slot.stripe());
            head.apply(
                reference,
                Sample {
                    timestamp: 2000,
                    start_timestamp: None,
                    value: SampleValue::Float(300.0 + i as f64),
                },
                false,
            )?;
            deleted.push(reference);
        }

        let view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        let expected_v1_slots: Vec<SlotId> = untouched
            .iter()
            .chain(&modified)
            .chain(&deleted)
            .map(|&r| head.position(r).expect("live slot"))
            .collect();
        let mut expected_v1 = Vec::new();
        for &slot in &expected_v1_slots {
            let (series, _, _) = head.series_at(slot, epoch1)?;
            expected_v1.push((
                series.reference,
                series.labels.clone(),
                series.in_order_chunks.len(),
            ));
        }

        let (moved, garbage) = head.truncate_memory(chunk_range)?;
        drop(garbage);
        assert!(!moved, "steady sparse GC must not shift surviving slots");
        assert_eq!(head.slots(), 225);
        assert_eq!(head.live_slots(), 210);
        assert_eq!(head.free_slot_count(), 15);
        // Only the 10 modified + 15 deleted series are preserved in `kept`,
        // not the 200 untouched surviving series (#74 part 5).
        assert_eq!(total_kept(&head), 25);

        // Creating 15 new series hashing into the same stripes while `view1` is
        // still open reuses all 15 free slots without growing stripe storage or
        // corrupting `view1`.
        let mut next = 0;
        for (i, &target_stripe) in deleted_stripes.iter().enumerate() {
            let (labels, n) = labels_in_stripe(&head, target_stripe, "reused", next);
            next = n;
            let reference = head.create(labels)?.reference;
            head.apply(
                reference,
                Sample {
                    timestamp: chunk_range + 3000,
                    start_timestamp: None,
                    value: SampleValue::Float(400.0 + i as f64),
                },
                false,
            )?;
        }
        assert_eq!(head.slots(), 225);
        assert_eq!(head.live_slots(), 225);
        assert_eq!(head.free_slot_count(), 0);

        // `view1` still sees exact pre-truncation state for every slot,
        // including untouched, modified, and deleted-then-reused slots.
        for (&slot, (exp_ref, exp_labels, exp_chunks)) in expected_v1_slots.iter().zip(&expected_v1)
        {
            let (series, _, _) = head.series_at(slot, epoch1)?;
            assert_eq!(series.reference, *exp_ref);
            assert_eq!(series.labels, *exp_labels);
            assert_eq!(series.in_order_chunks.len(), *exp_chunks);
        }

        // A newer view sees post-truncation + reused series.
        let view2 = head.view(|_| Arc::new(NoopSource))?;
        let epoch2 = head.current_epoch();
        for &reference in &modified {
            let pos = head.position(reference).expect("modified still live");
            let (series, _, _) = head.series_at(pos, epoch2)?;
            assert_eq!(series.in_order_chunks.len(), 1);
        }
        for &reference in &deleted {
            assert!(head.position(reference).is_none());
        }

        drop(view1);
        let _ = head.release_view(epoch1);
        drop(view2);
        let _ = head.release_view(epoch2);
        assert_eq!(total_kept(&head), 0);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_out_of_order_with_open_view_preserves_only_ooo_series() -> Result<()> {
        let (root, head) = open_test_head("open-view-ooo-sparse", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(chunk_range)?;

        for i in 0..200 {
            let reference = head
                .create(vec![
                    ("__name__".into(), "steady".into()),
                    ("i".into(), format!("{i:03}")),
                ])?
                .reference;
            head.apply(
                reference,
                Sample {
                    timestamp: chunk_range + 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
        }
        let mut ooo_only = Vec::new();
        for i in 0..5 {
            let reference = head
                .create(vec![
                    ("__name__".into(), "ooo_only".into()),
                    ("i".into(), format!("{i:02}")),
                ])?
                .reference;
            head.apply(
                reference,
                Sample {
                    timestamp: chunk_range - 5000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                true,
            )?;
            ooo_only.push(reference);
        }
        assert_eq!(total_ooo_series(&head), 5);

        let mut writer = HeadChunkWriter::new(&root);
        let markers = head.cut_out_of_order_with_writer(&mut writer)?;
        writer.close()?;
        let last_ref = markers
            .iter()
            .map(|m| m.chunk_reference)
            .max()
            .expect("markers");

        let view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        let ooo_slots: Vec<SlotId> = ooo_only
            .iter()
            .map(|&r| head.position(r).expect("ooo slot"))
            .collect();

        let (moved, garbage) = head.truncate_out_of_order(last_ref)?;
        drop(garbage);
        assert!(!moved);
        assert_eq!(total_kept(&head), 5);
        assert_eq!(head.live_slots(), 200);
        assert_eq!(head.free_slot_count(), 5);
        assert_eq!(total_ooo_series(&head), 0);
        assert!(head.stripes.iter().all(|handle| {
            handle
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .in_ooo
                .iter()
                .all(|&marked| !marked)
        }));

        // Open view still reads all 5 deleted OOO-only series cleanly.
        for &slot in &ooo_slots {
            let (series, _, _) = head.series_at(slot, epoch1)?;
            assert_eq!(series.chunks.len(), 1);
            assert!(series.chunks[0].out_of_order);
        }

        drop(view1);
        let _ = head.release_view(epoch1);
        assert_eq!(total_kept(&head), 0);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn collapse_reclaim_shrinks_slots_after_view_drops() -> Result<()> {
        let (root, head) = open_test_head("collapse-reclaim", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        // Distribute 290 ephemeral + 10 survivors across 10 stripes (mirroring
        // a 30x active-series collapse across populated stripes).
        let mut next = 0;
        for i in 0..290 {
            let (labels, n) = labels_in_stripe(&head, i % 10, "ephemeral", next);
            next = n;
            let reference = head.create(labels)?.reference;
            head.apply(
                reference,
                Sample {
                    timestamp: 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
        }
        for i in 0..10 {
            let (labels, n) = labels_in_stripe(&head, i, "survivor", next);
            next = n;
            let reference = head.create(labels)?.reference;
            head.apply(
                reference,
                Sample {
                    timestamp: chunk_range + 1000,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
        }
        let peak_head_bytes = head.memory_stats().head_bytes;

        // While a view is open, collapse-reclaim is deferred so the view only
        // keeps deleted series, not survivors.
        let view = head.view(|_| Arc::new(NoopSource))?;
        let epoch = head.current_epoch();
        let (moved, garbage) = head.truncate_memory(chunk_range)?;
        drop(garbage);
        assert!(!moved);
        assert_eq!(head.slots(), 300);
        assert_eq!(head.live_slots(), 10);
        assert_eq!(head.free_slot_count(), 290);
        assert_eq!(total_kept(&head), 290);

        // Once the view drops, the next truncation automatically reclaims and
        // shrinks stripe backing capacities and `head_bytes`.
        drop(view);
        let _ = head.release_view(epoch);
        let (moved, garbage) = head.truncate_memory(chunk_range)?;
        drop(garbage);
        assert!(moved);
        assert_eq!(head.slots(), 10);
        assert_eq!(head.live_slots(), 10);
        assert_eq!(head.free_slot_count(), 0);
        let total_cap: usize = head
            .stripes
            .iter()
            .map(|h| {
                h.data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .series
                    .capacity()
            })
            .sum();
        assert!(total_cap <= RECLAIM_MIN_FREE);
        assert!(head.memory_stats().head_bytes < peak_head_bytes / 4);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn ref_index_trim_bounds_footprint_under_steady_churn_without_reclaim() -> Result<()> {
        let (root, head) = open_test_head("ref-trim-no-reclaim", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        // 100 steady series across 20 stripes + 20 churned series per round in
        // those same 20 stripes (20 < RECLAIM_MIN_FREE), so `reclaim()` never
        // runs across 20 rounds while references advance and per-stripe
        // `free_slots` reuses all 20 slots every round.
        let mut steady = Vec::new();
        let mut next = 0;
        for i in 0..100 {
            let (labels, n) = labels_in_stripe(&head, i % 20, "steady", next);
            next = n;
            let reference = head.create(labels)?.reference;
            steady.push(reference);
        }
        for round in 0..20i64 {
            let base_t = round * chunk_range;
            for &reference in &steady {
                head.apply(
                    reference,
                    Sample {
                        timestamp: base_t + chunk_range + 1000,
                        start_timestamp: None,
                        value: SampleValue::Float(round as f64),
                    },
                    false,
                )?;
            }
            for i in 0..20 {
                let (labels, n) = labels_in_stripe(&head, i, "churn", next);
                next = n;
                let reference = head.create(labels)?.reference;
                head.apply(
                    reference,
                    Sample {
                        timestamp: base_t + 1000,
                        start_timestamp: None,
                        value: SampleValue::Float(i as f64),
                    },
                    false,
                )?;
            }
            let (moved, garbage) = head.truncate_memory(base_t + chunk_range)?;
            drop(garbage);
            assert!(!moved, "round {round} should reuse slots without reclaim");
            assert_eq!(head.slots(), 120);
            assert_eq!(head.live_slots(), 100);
            assert_eq!(head.free_slot_count(), 20);
            assert!(
                head.reference_footprint() <= 4 * head.slots() + (1 << 16),
                "round {round} reference_footprint={}",
                head.reference_footprint()
            );
        }

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_memory_preserves_pending_exemplar_only_series_when_gc_cutoff_rises() -> Result<()> {
        let (root, head) = open_test_head(
            "pending-exemplar-gc-cutoff",
            ReplayOptions {
                max_exemplars: 64,
                ..Default::default()
            },
        )?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        // Series 0 has only an exemplar at t=500 (no samples), visible while
        // `gc_cutoff` is 0; series 1 keeps the head time range advancing.
        let ex_ref = head
            .create(vec![("__name__".into(), "exemplar_only".into())])?
            .reference;
        let ex_pos = head.position(ex_ref).expect("ex_pos");
        let keep_ref = head
            .create(vec![("__name__".into(), "keep".into())])?
            .reference;
        head.apply(
            keep_ref,
            Sample {
                timestamp: chunk_range + 1000,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        head.apply_exemplars(
            vec![WalExemplar {
                reference: ex_ref,
                timestamp: 500,
                value: 1.0,
                labels: vec![("trace_id".into(), "abc".into())],
            }],
            &[true],
        )?;
        // First truncation sets `gc_cutoff = Some(0)` without expiring t=500.
        let (_, g0) = head.truncate_memory(0)?;
        drop(g0);

        // Open a cold view (not reading `ex_pos` yet), then mark `ex_pos` as
        // pending commit so `has_data` is true during `truncate_memory(1000)`
        // even though the series has no committed samples/chunks.
        let view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        mark_used_for_test(&head, ex_pos, 42, true);

        let (_, g1) = head.truncate_memory(1000)?;
        drop(g1);
        // `view1` MUST still read `ex_pos` from `kept` even after `gc_cutoff`
        // rose past 500 while `ex_pos` stayed alive due to `is_pending`.
        let (series, _, _) = head.series_at(ex_pos, epoch1)?;
        assert_eq!(series.reference, ex_ref);

        head.appenders.close(42);
        drop(view1);
        let _ = head.release_view(epoch1);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn clear_empty_head_with_open_view_preserves_old_series_across_slot_zero_reuse() -> Result<()> {
        let (root, head) = open_test_head("clear-empty-open-view", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        let old_ref = head
            .create(vec![("__name__".into(), "old_metric".into())])?
            .reference;
        let old_slot = head.position(old_ref).expect("old_slot");
        head.apply(
            old_ref,
            Sample {
                timestamp: 1000,
                start_timestamp: None,
                value: SampleValue::Float(42.0),
            },
            false,
        )?;
        assert_eq!(old_slot.local(), 0);

        // Open a cold view before clearing the entire head.
        let view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        let slot_epoch_before = head.slot_epoch();

        let (moved, garbage) = head.truncate_memory(chunk_range)?;
        drop(garbage);
        assert!(moved);
        assert_eq!(head.slots(), 0);
        assert_eq!(head.live_slots(), 0);
        assert_eq!(head.slot_epoch(), slot_epoch_before + 1);

        // Create a brand-new series hashing to the exact same stripe (reusing
        // the exact same `SlotId`) while `view1` is still open.
        let (new_labels, _) = labels_in_stripe(&head, old_slot.stripe(), "new_metric", 0);
        let new_ref = head.create(new_labels)?.reference;
        head.apply(
            new_ref,
            Sample {
                timestamp: chunk_range + 1000,
                start_timestamp: None,
                value: SampleValue::Float(99.0),
            },
            false,
        )?;
        assert_eq!(head.position(new_ref), Some(old_slot));

        // `view1` still sees `old_metric` at `old_slot` from `kept`, while a new
        // view sees `new_metric` at `old_slot`.
        let (old_series, _, _) = head.series_at(old_slot, epoch1)?;
        assert_eq!(old_series.reference, old_ref);
        assert_eq!(old_series.labels[0].1, "old_metric");

        let view2 = head.view(|_| Arc::new(NoopSource))?;
        let epoch2 = head.current_epoch();
        let (new_series, _, _) = head.series_at(old_slot, epoch2)?;
        assert_eq!(new_series.reference, new_ref);
        assert_eq!(new_series.labels[0].1, "new_metric");

        drop(view1);
        let _ = head.release_view(epoch1);
        drop(view2);
        let _ = head.release_view(epoch2);
        assert_eq!(total_kept(&head), 0);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_memory_mid_loop_before_change_failure_keeps_head_consistent() -> Result<()> {
        let (root, head) = open_test_head("mid-loop-before-change-err", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        // Place `s0` and `s1` in the same stripe so `s0` (local 0) is always
        // processed before `s1` (local 1) during `truncate_memory`.
        let target_stripe = 11;
        let (labels0, next) = labels_in_stripe(&head, target_stripe, "s0", 0);
        let (labels1, _) = labels_in_stripe(&head, target_stripe, "s1", next);

        // Local 0 will be deleted in the first iteration (warm cache so its
        // `before_change` does not need `finish_series` / `workspace.check`).
        let ref0 = head.create(labels0)?.reference;
        let slot0 = head.position(ref0).expect("slot0");
        head.apply(
            ref0,
            Sample {
                timestamp: 1000,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        // Local 1 will be truncated in the second iteration with a cold cache
        // and a histogram sample so `before_change(slot1)` runs `finish_series` ->
        // `reconstruct_after` -> `workspace.check()` and fails on cancellation.
        let ref1 = head.create(labels1)?.reference;
        let slot1 = head.position(ref1).expect("slot1");
        assert_eq!(slot0, SlotId::new_unchecked(target_stripe, 0));
        assert_eq!(slot1, SlotId::new_unchecked(target_stripe, 1));
        head.apply(
            ref1,
            Sample {
                timestamp: 1000,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::new(crate::Histogram {
                    sum: 2.0,
                    count: 1,
                    ..Default::default()
                })),
            },
            false,
        )?;
        head.apply(
            ref1,
            Sample {
                timestamp: chunk_range + 1000,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::new(crate::Histogram {
                    sum: 3.0,
                    count: 2,
                    ..Default::default()
                })),
            },
            false,
        )?;

        let view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        // Warm slot 0's cache only; leave slot 1 cold.
        let (warm0, _, _) = head.series_at(slot0, epoch1)?;
        assert_eq!(warm0.reference, ref0);
        {
            let stripe = head.stripes[target_stripe]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            assert!(stripe.cache[0].is_some());
            assert!(stripe.cache[1].is_none());
        }

        head.cancel_commits();
        let err = match head.truncate_memory(chunk_range) {
            Ok(_) => panic!("cancelled before_change on slot 1 must return error"),
            Err(err) => err,
        };
        assert!(matches!(err.kind(), ErrorKind::Cancelled));

        // `finish_partial_deletes` must leave every LiveHead invariant intact:
        // slot 0 is deleted, expired in `wal_expiries`, absent from `order`/
        // `ref_stripes`/label index, and readable by `view1` from `kept`; slot 1 survives.
        assert_eq!(head.slots(), 2);
        assert_eq!(head.live_slots(), 1);
        assert_eq!(head.free_slot_count(), 1);
        assert_eq!(head.position(ref0), None);
        assert_eq!(head.position(ref1), Some(slot1));
        assert!(head.wal_expiry(ref0).is_some());
        assert_eq!(head.listed_series(), 1);
        let (kept0, _, _) = head.series_at(slot0, epoch1)?;
        assert_eq!(kept0.reference, ref0);

        drop(view1);
        let _ = head.release_view(epoch1);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn striped_sole_live_label_index_collisions_create_evict_reclaim_and_clear() -> Result<()> {
        let (root, head) = open_test_head("sole-label-index-lifecycle", ReplayOptions::default())?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        head.init_time(0)?;

        // Place all 3 series in the same stripe to test in-stripe hash collisions.
        let target_stripe = 19;
        let (a_labels, next) = labels_in_stripe(&head, target_stripe, "alpha", 0);
        let (b_labels, next) = labels_in_stripe(&head, target_stripe, "beta", next);
        let (c_labels, _) = labels_in_stripe(&head, target_stripe, "gamma", next);
        let a_ref = head.create(a_labels.clone())?.reference;
        let b_ref = head.create(b_labels.clone())?.reference;
        let c_ref = head.create(c_labels.clone())?.reference;
        let a_slot = SlotId::new_unchecked(target_stripe, 0);
        let b_slot = SlotId::new_unchecked(target_stripe, 1);
        let c_slot = SlotId::new_unchecked(target_stripe, 2);
        assert_eq!(head.slots(), 3);

        // Force `a` (local 0) to occupy `b`'s hash while `b` (local 1) sits in
        // `label_colliding`, and move `c` (local 2) into `label_colliding`.
        {
            let mut stripe = head.stripes[target_stripe]
                .data
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let h_a = stripe.series[0].label_hash;
            let h_b = stripe.series[1].label_hash;
            let h_c = stripe.series[2].label_hash;
            stripe.force_same_hash_collision_for_test(h_a, 0, h_b, 1);
            stripe.series[0].label_hash = h_b;
            stripe.move_to_colliding_for_test(h_c, 2);
        }
        assert_eq!(total_colliding_len(&head), 2);

        // Borrowed lookup resolves colliding entries with exact (ref, SlotId).
        assert_eq!(
            head.lookup_borrowed_with_position(
                b_labels.len(),
                b_labels.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some((b_ref, b_slot))
        );
        assert_eq!(
            head.lookup_borrowed_with_position(
                c_labels.len(),
                c_labels.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some((c_ref, c_slot))
        );

        // `create` with duplicate labels of a colliding entry must reuse `b_slot`
        // as an alias without creating a duplicate series.
        let b_alias = head.create(b_labels.clone())?.reference;
        assert_ne!(b_alias, b_ref);
        assert_eq!(head.position(b_alias), Some(b_slot));
        assert_eq!(head.lookup(&b_labels), Some(b_ref));
        assert_eq!(head.slots(), 3);
        assert_eq!(head.live_slots(), 3);

        // Stale-evict `a_slot`: must promote `b` out of `label_colliding` and
        // defer dropping `a`'s label Arcs (`PendingSeries` + `OrderEntry`).
        let stale = Sample {
            timestamp: 1_000,
            start_timestamp: None,
            value: SampleValue::Float(f64::from_bits(0x7ff0_0000_0000_0002)),
        };
        head.apply(a_ref, stale, false)?;
        let (a_weak, a_refs_before, fp_a) = {
            let stripe = head.stripes[target_stripe]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            let a_weak = Arc::downgrade(&stripe.series[0].labels);
            let a_refs_before = a_weak.strong_count();
            let fp_a = stripe.series[0].fingerprint();
            (a_weak, a_refs_before, fp_a)
        };
        head.begin_stale_eviction_fenced();
        let epoch = head.ensure_mutating_epoch();
        let newest_view_epoch = head.newest_view_epoch();
        let min_valid_time = head.min_valid_time();
        let built_gc_cutoff = head
            .current_built_gc_cutoff()
            .or_else(|| head.current_gc_cutoff());
        let mut logged = Vec::new();
        let evicted = head.evict_stale_stripe(
            target_stripe,
            &[(a_slot, fp_a)],
            1_000,
            epoch,
            newest_view_epoch,
            min_valid_time,
            built_gc_cutoff,
            |evictable| {
                logged.extend_from_slice(evictable);
                Ok(())
            },
        )?;
        assert_eq!(logged, vec![(a_slot, a_ref)]);
        let mut post_garbage = Truncated::default();
        head.finish_stale_eviction_unlocked(
            evicted.deleted_refs,
            evicted.expiries,
            evicted.max_stale_expiry,
            epoch,
            &mut post_garbage,
        );
        let moved = head.reclaim_or_clear_empty_fenced(&mut post_garbage)?;
        assert!(!moved);
        assert_eq!(a_weak.strong_count(), a_refs_before);
        drop(evicted.garbage);
        drop(post_garbage);
        assert_eq!(a_weak.strong_count(), 0);
        assert_eq!(total_colliding_len(&head), 1);
        assert_eq!(head.lookup(&a_labels), None);
        assert_eq!(head.lookup(&b_labels), Some(b_ref));
        assert_eq!(head.lookup(&c_labels), Some(c_ref));
        assert_eq!(head.slots(), 3);

        // Forced reclaim compacts `b` -> local 0 and `c` -> local 1, promoting
        // surviving `c` out of `label_colliding` into `label_hashed[h_c]`.
        let (reclaimed, reclaim_garbage) = head.force_reclaim()?;
        assert!(reclaimed);
        drop(reclaim_garbage);
        assert_eq!(head.slots(), 2);
        assert_eq!(total_colliding_len(&head), 0);
        assert_eq!(
            head.lookup_borrowed_with_position(
                b_labels.len(),
                b_labels.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some((b_ref, SlotId::new_unchecked(target_stripe, 0)))
        );
        assert_eq!(
            head.lookup_borrowed_with_position(
                c_labels.len(),
                c_labels.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some((c_ref, SlotId::new_unchecked(target_stripe, 1)))
        );

        // Truncating all remaining series triggers `clear_empty_head`, clearing
        // all stripes and allowing fresh creation at local 0.
        let sample = |t: i64| Sample {
            timestamp: t,
            start_timestamp: None,
            value: SampleValue::Float(1.0),
        };
        head.apply(b_ref, sample(1_000), false)?;
        head.apply(c_ref, sample(1_000), false)?;
        let (cleared, clear_garbage) = head.truncate_memory(chunk_range)?;
        assert!(cleared);
        drop(clear_garbage);
        assert_eq!(head.slots(), 0);
        assert_eq!(head.lookup(&b_labels), None);
        assert_eq!(head.lookup(&c_labels), None);

        let fresh_ref = head.create(a_labels.clone())?.reference;
        assert_eq!(
            head.lookup_borrowed_with_position(
                a_labels.len(),
                a_labels.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some((fresh_ref, SlotId::new_unchecked(target_stripe, 0)))
        );
        head.release_closed();
        assert_eq!(head.lookup(&a_labels), None);
        assert_eq!(total_label_len(&head), 0);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn live_head_memory_stats_and_workspace_used_consistent_without_replay_label_index()
    -> Result<()> {
        // Populate WAL on disk, then reopen via `LiveHead::open` so startup
        // replay converts into 512-stripe live storage.
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-live-label-index-accounting-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        {
            let db = crate::Db::open_with_options(
                &root,
                crate::DbOptions {
                    auto_compaction: false,
                    ..Default::default()
                },
            )?;
            let mut app = db.appender();
            for i in 0..80 {
                let s = i.to_string();
                app.append(None, &[("__name__", "m"), ("i", &s)], 1_000, i as f64)?;
            }
            app.commit()?;
        }

        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &ReplayOptions::default(), 0)?.head;
        assert_eq!(total_label_len(&head), 80);
        assert_eq!(head.live_slots(), 80);

        let stats_open = head.memory_stats();
        assert_eq!(stats_open.series, 80);
        assert!(stats_open.head_bytes >= 80 * size_of::<PendingSeries>());
        let used_open = head.workspace_used();
        assert!(used_open > 0);

        // Creating a new series and an alias updates `workspace_used` and
        // `memory_stats` accurately.
        let new_labels = vec![
            ("__name__".to_owned(), "m".to_owned()),
            ("i".to_owned(), "extra".to_owned()),
        ];
        let extra_ref = head.create(new_labels.clone())?.reference;
        let used_after_new = head.workspace_used();
        assert!(used_after_new > used_open);
        assert_eq!(head.memory_stats().series, 81);
        assert_eq!(head.lookup(&new_labels), Some(extra_ref));

        let alias_ref = head.create(new_labels.clone())?.reference;
        assert_ne!(alias_ref, extra_ref);
        assert!(head.workspace_used() > used_after_new);
        assert_eq!(head.memory_stats().series, 81);
        assert_eq!(total_label_len(&head), 81);

        // Truncating all series drops backing vectors and shrinks both
        // `memory_stats().head_bytes` and `workspace_used`.
        let chunk_range = head.options_snapshot().chunk_range_ms;
        let (cleared, garbage) = head.truncate_memory(chunk_range)?;
        assert!(cleared);
        drop(garbage);
        assert_eq!(head.memory_stats().series, 0);
        assert_eq!(head.memory_stats().head_bytes, 0);
        assert!(head.workspace_used() < used_after_new);
        assert_eq!(head.slots(), 0);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn replay_to_striped_head_conversion_fidelity() -> Result<()> {
        const HOUR: i64 = 3_600_000;
        let root =
            std::env::temp_dir().join(format!("tsdb-rs-replay-to-striped-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let wal = root.join("wal");
        fs::create_dir_all(&wal)?;
        let mut writer = crate::wal_writer::WalWriter::create(
            &wal,
            0,
            crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
            crate::wal_writer::WalCompression::None,
        )?;

        let labels_live = vec![("__name__".to_owned(), "live_series".to_owned())];
        let labels_ooo = vec![("__name__".to_owned(), "ooo_series".to_owned())];
        let labels_tomb = vec![("__name__".to_owned(), "tombstoned_series".to_owned())];
        let labels_deleted = vec![("__name__".to_owned(), "deleted_series".to_owned())];

        // Log live series with dense + sparse + zero aliases, an OOO-only series,
        // a partially tombstoned series, and a full-range deleted series with metadata.
        writer.log(&[
            crate::wal_encode::series(&[
                WalSeries {
                    reference: 1,
                    labels: labels_live.clone(),
                },
                WalSeries {
                    reference: 100,
                    labels: labels_live.clone(),
                },
                WalSeries {
                    reference: 1_000_000,
                    labels: labels_live.clone(),
                },
                WalSeries {
                    reference: 0,
                    labels: labels_live.clone(),
                },
                WalSeries {
                    reference: 2,
                    labels: labels_ooo.clone(),
                },
                WalSeries {
                    reference: 3,
                    labels: labels_tomb.clone(),
                },
                WalSeries {
                    reference: 4,
                    labels: labels_deleted.clone(),
                },
            ]),
            crate::wal_encode::metadata(&[crate::WalMetadata {
                reference: 4,
                metric_type: 1,
                unit: "s".to_owned(),
                help: "x".repeat(32 * 1024),
            }]),
            crate::wal_encode::tombstones(&[
                WalTombstone {
                    reference: 4,
                    min_time: i64::MIN,
                    max_time: i64::MAX,
                },
                WalTombstone {
                    reference: 3,
                    min_time: 1_000,
                    max_time: 2_000,
                },
            ]),
        ])?;
        let float_sample = |reference, timestamp, value| WalSample {
            reference,
            sample: Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::Float(value),
            },
        };
        writer.log(&[
            crate::wal_encode::floats(
                &[
                    float_sample(1, 0, 1.0),
                    float_sample(1, HOUR, 2.0),
                    float_sample(1, 2 * HOUR, 3.0),
                    float_sample(1, 3 * HOUR, 4.0),
                    float_sample(3, 1_500, 10.0),
                    float_sample(3, 3_000, 20.0),
                ],
                false,
            ),
            crate::wal_encode::exemplars(&[WalExemplar {
                reference: 1,
                timestamp: 3 * HOUR,
                value: 4.0,
                labels: vec![("trace_id".to_owned(), "t1".to_owned())],
            }]),
        ])?;
        writer.close()?;

        // Also write a WBL segment with an OOO sample for `ooo_series`.
        let wbl = root.join("wbl");
        fs::create_dir_all(&wbl)?;
        let mut wbl_writer = crate::wal_writer::WalWriter::create(
            &wbl,
            0,
            crate::wal_writer::DEFAULT_WAL_SEGMENT_SIZE,
            crate::wal_writer::WalCompression::None,
        )?;
        wbl_writer.log(&[crate::wal_encode::floats(
            &[float_sample(2, 500, 9.0)],
            false,
        )])?;
        wbl_writer.close()?;

        let options = ReplayOptions {
            max_exemplars: 16,
            ..Default::default()
        };
        let store = Store::from_blocks(Vec::new())?;
        let head = LiveHead::open(&root, &store, &options, 0)?.head;

        // Deleted series 4 was dropped on open; 3 live series transferred cleanly.
        assert_eq!(head.live_slots(), 3);
        assert_eq!(head.slots(), 3);
        assert_eq!(head.position(4), None);
        assert_eq!(head.lookup(&labels_deleted), None);

        // All primary and alias references (including ref 0) point to the exact SlotId.
        let slot_live = head.position(1).expect("live");
        assert_eq!(head.position(100), Some(slot_live));
        assert_eq!(head.position(1_000_000), Some(slot_live));
        assert_eq!(head.position(0), Some(slot_live));
        assert_eq!(head.lookup(&labels_live), Some(1));
        assert_eq!(head.lookup(&labels_ooo), Some(2));
        assert_eq!(head.lookup(&labels_tomb), Some(3));

        // Per-stripe OOO, mmap_ready, any_minimum_sensitive, and empty_candidates flags match.
        let slot_ooo = head.position(2).expect("ooo");
        let slot_tomb = head.position(3).expect("tomb");
        {
            let stripe_ooo = head.stripes[slot_ooo.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            assert!(stripe_ooo.in_ooo[slot_ooo.local()]);
            assert!(stripe_ooo.empty_candidates.contains(&slot_ooo.local_u32()));
        }
        assert!(
            head.stripes[slot_live.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .mmap_ready
                >= 1
        );
        assert!(
            head.stripes[slot_tomb.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .any_minimum_sensitive
        );
        assert_eq!(head.out_of_order_range(), Some((500, 500)));

        // Sorted label order matches alphabetical order: live_series < ooo_series < tombstoned_series.
        {
            let order = head.order.lock().unwrap_or_else(PoisonError::into_inner);
            let ordered_refs: Vec<u64> = order.sorted.iter().map(|e| e.reference).collect();
            assert_eq!(ordered_refs, vec![1, 2, 3]);
            assert!(order.unsorted.is_empty());
        }

        // Memory stats and workspace accounting reflect live series (not dropped 32 KiB metadata).
        assert_eq!(head.memory_stats().series, 3);
        assert!(head.workspace_used() < 32 * 1024);

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn head_chunk_writer_deferred_sync_and_prepare_truncate_protect_live_cuts() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("tsdb-rs-head-deferred-sync-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        SYNCED_HEAD_FILES.with(|synced| synced.borrow_mut().clear());

        let mut writer = HeadChunkWriter::new(&root);
        writer.set_defer_sync(true);

        // Creating file 1 defers `sync_dir` without syncing any file yet.
        assert_eq!(writer.write(1, 0, 10, 1, &[1; 16])?.reference >> 32, 1);
        writer.flush()?;
        assert!(synced().is_empty());
        let pending1 = writer.take_pending_sync();
        assert!(!pending1.is_empty());
        pending1.sync()?;
        assert!(synced().is_empty());

        // Cutting to file 2 queues file 1 and `sync_dir` instead of fsyncing inline.
        writer.cut_pending = true;
        assert_eq!(writer.write(1, 11, 20, 1, &[2; 16])?.reference >> 32, 2);
        writer.flush()?;
        assert!(synced().is_empty());
        let pending2 = writer.take_pending_sync();
        assert!(!pending2.is_empty());
        pending2.sync()?;
        assert_eq!(synced(), [1]);

        // `prepare_truncate` closes file 2 into `pending_sync` without running
        // `sync_all()` or `remove_file()`, and caps `delete_below` at `2`.
        let plan = writer.prepare_truncate(u64::from(u32::MAX))?;
        assert_eq!(plan.delete_below, 2);
        assert!(!plan.pending_sync.is_empty());
        assert_eq!(synced(), [1]);
        assert!(root.join("chunks_head").join("000001").exists());

        // A concurrent writer cutting file 3 after releasing the lock must not
        // be deleted when `remove_head_chunk_files` runs for the earlier plan.
        assert_eq!(writer.write(1, 21, 30, 1, &[3; 16])?.reference >> 32, 3);
        writer.flush()?;
        writer.take_pending_sync().sync()?;

        plan.pending_sync.sync()?;
        assert_eq!(synced(), [1, 2]);
        let mut retired = Vec::new();
        remove_head_chunk_files(&plan.dir, plan.delete_below, &mut retired)?;
        assert!(!root.join("chunks_head").join("000001").exists());
        assert!(root.join("chunks_head").join("000002").exists());
        assert!(root.join("chunks_head").join("000003").exists());

        // When `self.file` is `None` (`close()` ran), `prepare_truncate` caps
        // `delete_below` at `self.sequence + 1` (4), so a concurrent cut to
        // file 4 after releasing the lock stays intact while 2 and 3 are removed.
        writer.close()?;
        assert_eq!(synced(), [1, 2, 3]);
        let plan2 = writer.prepare_truncate(u64::from(u32::MAX))?;
        assert_eq!(plan2.delete_below, 4);
        assert!(plan2.pending_sync.is_empty());
        assert_eq!(writer.write(1, 31, 40, 1, &[4; 16])?.reference >> 32, 4);
        writer.flush()?;
        writer.take_pending_sync().sync()?;

        remove_head_chunk_files(&plan2.dir, plan2.delete_below, &mut retired)?;
        assert!(!root.join("chunks_head").join("000002").exists());
        assert!(!root.join("chunks_head").join("000003").exists());
        assert!(root.join("chunks_head").join("000004").exists());

        writer.close()?;
        assert_eq!(synced(), [1, 2, 3, 4]);
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn truncate_out_of_order_scoped_gc_matches_go_min_valid_time_and_wal_expiries() -> Result<()> {
        let (root, head) = open_test_head(
            "ooo-scoped-gc-go-parity",
            ReplayOptions {
                max_exemplars: 64,
                ..Default::default()
            },
        )?;
        let chunk_range = head.options_snapshot().chunk_range_ms;
        const HOUR: i64 = 3_600_000;
        const MINUTE: i64 = 60_000;
        assert_eq!(chunk_range, 2 * HOUR);
        head.init_time(0)?;

        // 1. Old series in [0, 1h] that will be deleted by `truncate_memory(2h)`.
        let old_ref = head
            .create(vec![("__name__".into(), "old".into())])?
            .reference;
        head.apply(
            old_ref,
            Sample {
                timestamp: 0,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        head.apply(
            old_ref,
            Sample {
                timestamp: HOUR,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            false,
        )?;

        // 2. 200 steady in-order series starting at 5h..5h30 (gap above 2h).
        let mut steady_refs = Vec::with_capacity(200);
        for i in 0..200 {
            let r = head
                .create(vec![
                    ("__name__".into(), "steady".into()),
                    ("i".into(), format!("{i:03}")),
                ])?
                .reference;
            head.apply(
                r,
                Sample {
                    timestamp: 5 * HOUR,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                false,
            )?;
            head.apply(
                r,
                Sample {
                    timestamp: 5 * HOUR + 30 * MINUTE,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64 + 1.0),
                },
                false,
            )?;
            steady_refs.push(r);
        }
        // Give steady[0] an OOO sample at 1h30 and a tombstone at 1h30..1h30 so
        // we verify OOO truncation trims the expired tombstone on steady[0].
        head.apply(
            steady_refs[0],
            Sample {
                timestamp: HOUR + 30 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(9.0),
            },
            true,
        )?;
        head.add_tombstones(&[crate::WalTombstone {
            reference: steady_refs[0],
            min_time: HOUR + 30 * MINUTE,
            max_time: HOUR + 30 * MINUTE,
        }])?;

        // 3. Sparse OOO-only series: 5 plain OOO-only, 1 kept by recent exemplar,
        //    and 1 kept by a pending appender.
        let mut ooo_only_refs = Vec::new();
        for i in 0..5 {
            let r = head
                .create(vec![
                    ("__name__".into(), "ooo_only".into()),
                    ("i".into(), format!("{i:02}")),
                ])?
                .reference;
            head.apply(
                r,
                Sample {
                    timestamp: HOUR + 30 * MINUTE,
                    start_timestamp: None,
                    value: SampleValue::Float(i as f64),
                },
                true,
            )?;
            ooo_only_refs.push(r);
        }
        let ex_ooo_ref = head
            .create(vec![("__name__".into(), "ooo_with_exemplar".into())])?
            .reference;
        head.apply(
            ex_ooo_ref,
            Sample {
                timestamp: HOUR + 30 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            true,
        )?;
        head.apply_exemplars(
            vec![WalExemplar {
                reference: ex_ooo_ref,
                timestamp: 5 * HOUR,
                value: 1.0,
                labels: vec![("trace_id".into(), "keep".into())],
            }],
            &[true],
        )?;
        let pending_ooo_ref = head
            .create(vec![("__name__".into(), "ooo_pending".into())])?
            .reference;
        let pending_pos = head.position(pending_ooo_ref).expect("pending pos");
        head.apply(
            pending_ooo_ref,
            Sample {
                timestamp: HOUR + 30 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            true,
        )?;
        mark_used_for_test(&head, pending_pos, 77, true);

        // `truncate_memory(2h)` deletes `old_ref` but holds back raising
        // `min_valid_time` from 2h to 4h30 because OOO-only series survive.
        let (_, g_mem) = head.truncate_memory(2 * HOUR)?;
        drop(g_mem);
        assert_eq!(head.position(old_ref), None);
        assert_eq!(head.time_range(), Some((2 * HOUR, 5 * HOUR + 30 * MINUTE)));
        assert_eq!(head.live_slots(), 207);

        let mut writer = HeadChunkWriter::new(&root);
        let markers = head.cut_out_of_order_with_writer(&mut writer)?;
        writer.close()?;
        let last_ref = markers
            .iter()
            .map(|m| m.chunk_reference)
            .max()
            .expect("markers");

        // Open a view before `truncate_out_of_order` to check lazy isolation.
        let view1 = head.view(|_| Arc::new(NoopSource))?;
        let epoch1 = head.current_epoch();
        let ooo_slots: Vec<SlotId> = ooo_only_refs
            .iter()
            .map(|&r| head.position(r).expect("ooo slot"))
            .collect();

        // First OOO truncation while appender 77 still holds `pending_ooo_ref`:
        // deletes the 5 plain OOO-only series, keeps exemplar & pending series,
        // holds back raising `min_valid_time` because `pending_ooo_ref` is
        // pending, and records `wal_expiries` at 2h.
        let (moved, g_ooo) = head.truncate_out_of_order(last_ref)?;
        assert_eq!(g_ooo.oldest_chunk_file(), Some(None));
        drop(g_ooo);
        assert!(!moved);
        assert_eq!(head.live_slots(), 202);
        for &r in &ooo_only_refs {
            assert_eq!(head.position(r), None);
            assert_eq!(head.wal_expiry(r), Some(2 * HOUR));
        }
        assert!(head.position(ex_ooo_ref).is_some());
        assert!(head.position(pending_ooo_ref).is_some());
        assert_eq!(head.time_range(), Some((2 * HOUR, 5 * HOUR + 30 * MINUTE)));
        // Only the 8 affected OOO series were cloned into `kept`, NOT the 199
        // untouched steady in-order series.
        assert_eq!(total_kept(&head), 8);
        // Tombstone at 1h30 on steady[0] was trimmed once its OOO data cleared.
        let steady0_pos = head.position(steady_refs[0]).expect("steady0");
        assert!(
            head.stripes[steady0_pos.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .series[steady0_pos.local()]
            .tombstones
            .is_empty()
        );
        // Open view still sees every deleted OOO-only series.
        for &slot in &ooo_slots {
            let (series, _, _) = head.series_at(slot, epoch1)?;
            assert_eq!(series.chunks.len(), 1);
            assert!(series.chunks[0].out_of_order);
        }
        drop(view1);
        let _ = head.release_view(epoch1);
        assert_eq!(total_kept(&head), 0);

        // Close pending appender 77, add one more OOO-only series, cut &
        // truncate OOO: now NO surviving series without in-order data remains,
        // so `min_valid_time` / `time_range.start()` MUST raise from 2h to
        // `appendable_min = 5h30 - 1h = 4h30` (`16_200_000`) and `wal_expiries`
        // for the newly deleted OOO-only series MUST be `actual_min = 5h`!
        head.appenders.close(77);
        // Note: `pending_ooo_ref` is no longer in `ooo_series`, so give it an
        // OOO sample too (or collect it on next OOO truncation) plus a fresh
        // OOO-only series.
        let ooo_only2 = head
            .create(vec![("__name__".into(), "ooo_only_2".into())])?
            .reference;
        head.apply(
            ooo_only2,
            Sample {
                timestamp: 2 * HOUR + 30 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(5.0),
            },
            true,
        )?;
        let markers2 = head.cut_out_of_order_with_writer(&mut writer)?;
        writer.close()?;
        let last_ref2 = markers2
            .iter()
            .map(|m| m.chunk_reference)
            .max()
            .expect("markers2");
        let (moved2, g_ooo2) = head.truncate_out_of_order(last_ref2)?;
        assert_eq!(g_ooo2.oldest_chunk_file(), Some(None));
        drop(g_ooo2);
        assert!(!moved2);
        assert_eq!(head.position(ooo_only2), None);
        assert_eq!(head.wal_expiry(ooo_only2), Some(5 * HOUR));
        assert_eq!(
            head.time_range(),
            Some((4 * HOUR + 30 * MINUTE, 5 * HOUR + 30 * MINUTE))
        );
        assert_eq!(head.min_valid_time(), 4 * HOUR + 30 * MINUTE);
        // Full invariant check including `in_order_disk_chunk_count`,
        // `oldest_in_order_chunk_file`, `actual_in_order_min`, and `mmap_ready`.
        let _ = head.slots();

        // A follow-up `truncate_out_of_order` after `min_valid_time` rose above
        // `gc_cutoff` (4h30 > 2h) must advance `gc_cutoff` to `min_valid_time`
        // and trim tombstones below it while preserving them for an open view.
        assert_eq!(head.current_gc_cutoff(), Some(2 * HOUR));
        head.add_tombstones(&[crate::WalTombstone {
            reference: steady_refs[1],
            min_time: 3 * HOUR,
            max_time: 3 * HOUR,
        }])?;
        let steady1_pos = head.position(steady_refs[1]).expect("steady1");
        assert_eq!(
            head.stripes[steady1_pos.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .series[steady1_pos.local()]
            .tombstones
            .len(),
            1
        );
        let ooo_only3 = head
            .create(vec![("__name__".into(), "ooo_only_3".into())])?
            .reference;
        head.apply(
            ooo_only3,
            Sample {
                timestamp: 3 * HOUR + 30 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(6.0),
            },
            true,
        )?;
        let markers3 = head.cut_out_of_order_with_writer(&mut writer)?;
        writer.close()?;
        let last_ref3 = markers3
            .iter()
            .map(|m| m.chunk_reference)
            .max()
            .expect("markers3");
        let view2 = head.view(|_| Arc::new(NoopSource))?;
        let epoch2 = head.current_epoch();
        let (_, g_ooo3) = head.truncate_out_of_order(last_ref3)?;
        drop(g_ooo3);
        assert_eq!(head.current_gc_cutoff(), Some(4 * HOUR + 30 * MINUTE));
        assert!(
            head.stripes[steady1_pos.stripe()]
                .data
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .series[steady1_pos.local()]
            .tombstones
            .is_empty()
        );
        let (kept_steady1, _, _) = head.series_at(steady1_pos, epoch2)?;
        assert_eq!(kept_steady1.tombstones.as_slice().len(), 1);
        drop(view2);
        let _ = head.release_view(epoch2);
        let _ = head.slots();

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn complete_view_scan_racing_with_unlocked_gc_slot_reuse_and_order_prune() -> Result<()> {
        let (root, head) = open_test_head("scan-gc-slot-reuse", ReplayOptions::default())?;
        let head = Arc::new(head);
        const HOUR: i64 = 3_600_000;
        const MINUTE: i64 = 60_000;

        // Pick three distinct labels hashing to the SAME stripe so `reused_c`
        // deterministically reuses `doomed_a`'s freed `SlotId` while a pre-GC
        // `complete_view_scan` is paused between Phase 1 and Phase 2!
        let target_stripe = head.stripe_for_labels(&[("__name__", "doomed_a")]);
        let mut same_stripe = Vec::new();
        for i in 0..10_000 {
            let name = format!("s_{i}");
            if head.stripe_for_labels(&[("__name__", &name)]) == target_stripe {
                same_stripe.push(name);
                if same_stripe.len() == 2 {
                    break;
                }
            }
        }
        assert_eq!(same_stripe.len(), 2);
        let surv_name = same_stripe[0].clone();
        let reused_name = same_stripe[1].clone();

        head.init_time(10 * MINUTE)?;
        let doomed_ref = head
            .create(vec![("__name__".into(), "doomed_a".into())])?
            .reference;
        let surv_ref = head
            .create(vec![("__name__".into(), surv_name.clone())])?
            .reference;
        let doomed_slot = head.position(doomed_ref).expect("doomed slot");
        head.apply(
            doomed_ref,
            Sample {
                timestamp: 10 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(1.0),
            },
            false,
        )?;
        head.apply(
            surv_ref,
            Sample {
                timestamp: 2 * HOUR + 10 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(2.0),
            },
            false,
        )?;
        head.apply(
            surv_ref,
            Sample {
                timestamp: 3 * HOUR + 30 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(3.0),
            },
            false,
        )?;

        struct TestHeadSource(Arc<LiveHead>);
        impl crate::head::SeriesSource for TestHeadSource {
            fn series(&self, position: SlotId, epoch: u64) -> Option<crate::head::BuiltSeries> {
                self.0.series_at(position, epoch).ok()
            }
        }
        let make_source = {
            let head = Arc::clone(&head);
            move |_, _, _, _| -> Arc<dyn crate::head::SeriesSource> {
                Arc::new(TestHeadSource(Arc::clone(&head)))
            }
        };

        // Start a cold pre-GC view scan (Phase 1 only — pause BEFORE `complete_view_scan`!).
        let PreparedView::NeedsScan(pre_scan) = head.prepare_view_fenced(&make_source)? else {
            panic!("expected NeedsScan for cold pre-GC view");
        };
        let pre_epoch = pre_scan.view_epoch;

        // Run unlocked `truncate_memory` Phase 1 -> Phase 2 -> Phase 3a WITHOUT
        // waiting for `pre_scan`!
        let mut garbage = Truncated::default();
        let mut plan = head.begin_truncate_memory(2 * HOUR, &mut garbage)?;
        head.truncate_memory_stripes(&mut plan, None)?;
        let post = head.finish_truncate_memory_fenced(plan, &mut garbage);
        assert!(post.prune_cutoff_epoch > pre_epoch);

        // Reuse `doomed_a`'s exact freed `SlotId` for a brand-new series BEFORE
        // `pre_scan` completes!
        let reused_ref = head
            .create(vec![("__name__".into(), reused_name.clone())])?
            .reference;
        assert_eq!(
            head.position(reused_ref),
            Some(doomed_slot),
            "expected reused_c to reuse doomed_a's freed SlotId"
        );
        head.apply(
            reused_ref,
            Sample {
                timestamp: 3 * HOUR + 40 * MINUTE,
                start_timestamp: None,
                value: SampleValue::Float(99.0),
            },
            false,
        )?;

        // Also open a post-GC cold scan (epoch >= prune_cutoff_epoch): Phase 3b
        // MUST NOT block on post-GC scans (zero starvation!).
        let PreparedView::NeedsScan(post_scan) = head.prepare_view_fenced(&make_source)? else {
            panic!("expected NeedsScan for post-GC view");
        };
        assert!(post_scan.view_epoch >= post.prune_cutoff_epoch);

        // Spawn Phase 3b (`finish_truncate_memory_unlocked`): it MUST wait for
        // `pre_scan` (epoch < prune_cutoff_epoch) before pruning `order`, so
        // `doomed_a`'s `OrderEntry` stays intact until `pre_scan` finishes!
        let head_bg = Arc::clone(&head);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let bg = std::thread::spawn(move || {
            let mut bg_garbage = Truncated::default();
            head_bg.finish_truncate_memory_unlocked(post, &mut bg_garbage);
            let _ = done_tx.send(());
            drop(bg_garbage);
        });
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(25))
                .is_err(),
            "Phase 3b must wait for pre-GC scan before pruning OrderState"
        );

        // Complete `pre_scan` while `reused_c` occupies `doomed_slot`!
        let PreparedView::Pending(pre_pending) =
            head.complete_view_scan(*pre_scan, &make_source)?
        else {
            panic!("expected Pending pre-GC view");
        };
        let pre_finished = pre_pending.build()?;
        let pre_names: Vec<String> = crate::HeadIndexReader::new(&pre_finished.snapshot)
            .label_values("__name__")
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut expected_pre = vec!["doomed_a".to_owned(), surv_name.clone()];
        expected_pre.sort();
        assert_eq!(
            pre_names, expected_pre,
            "pre-GC scan must see doomed_a + surv_b and MUST NOT see reused_c"
        );
        // Verify pre-GC view still reads `doomed_a`'s kept version at `doomed_slot`!
        let (kept_doomed, _, _) = head.series_at(doomed_slot, pre_epoch)?;
        assert_eq!(kept_doomed.reference, doomed_ref);

        // Now Phase 3b MUST unblock immediately even while `post_scan` is still active!
        done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("Phase 3b must unblock once pre-GC scan finishes without waiting on post_scan");
        bg.join().expect("phase 3b thread");

        // Now complete `post_scan` and verify it sees `surv_b` + `reused_c` (NOT `doomed_a`)!
        let post_epoch = post_scan.view_epoch;
        let PreparedView::Pending(post_pending) =
            head.complete_view_scan(*post_scan, &make_source)?
        else {
            panic!("expected Pending post-GC view");
        };
        let post_finished = post_pending.build()?;
        let post_names: Vec<String> = crate::HeadIndexReader::new(&post_finished.snapshot)
            .label_values("__name__")
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut expected_post = vec![surv_name, reused_name];
        expected_post.sort();
        assert_eq!(post_names, expected_post);

        drop(pre_finished);
        drop(post_finished);
        let _ = head.release_view(pre_epoch);
        let _ = head.release_view(post_epoch);
        drop(garbage);
        let _ = head.slots();

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }
}
