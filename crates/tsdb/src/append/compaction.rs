//! Compaction and retention for [`Db`], following Go's `DB.Compact` and
//! `reloadBlocks`.
//!
//! Blocks are written from lazy views of the head or from opened blocks,
//! outside the write lock.
//! Head truncation writes a WAL checkpoint like Go's `truncateWAL` and deletes
//! covered WAL, WBL and head chunk files like Go, after truncating the head in
//! memory like Go's `truncateMemory`.

use super::*;
use crate::block_writer::BlockWriter;
use crate::compact::crash_point;
use crate::ulid::Ulid;
use crate::{Block, SeriesChunks};
use crate::{BlockCompaction, BlockDesc};
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Chunks of one series for a new block: inclusive bounds, encoding, payload.
type BlockChunks = Vec<(i64, i64, u8, Vec<u8>)>;

/// One series of a new block: its labels and chunks.
type BlockSeries = (Arc<[(String, String)]>, BlockChunks);

/// Where a producer hands each series of a new block, in label order, so the
/// block is written one series at a time like Go's `ChunkSeriesSet`.
pub(super) type SeriesSink<'a> = &'a mut dyn FnMut(BlockSeries) -> Result<()>;

/// Go's `DB.waitingForCompactionDelay`: returns true while the configured head
/// compaction delay has not yet elapsed since the head first became compactable.
fn waiting_for_compaction_delay(
    delay: std::time::Duration,
    started: &mut Option<std::time::Instant>,
) -> bool {
    if delay.is_zero() {
        return false;
    }
    let since = *started.get_or_insert_with(std::time::Instant::now);
    since.elapsed() < delay
}

// Encoded byte length of one full-range `[i64::MIN, i64::MAX]` tombstone:
// 8-byte series reference + 10-byte zigzag varint(i64::MIN) + 10-byte zigzag
// varint(i64::MAX).
const FULL_RANGE_TOMBSTONE_BYTES: usize = 28;
// Smallest WAL tombstone record holding one full-range tombstone: 1-byte type
// tag plus one 28-byte entry.
const MIN_FULL_RANGE_TOMBSTONE_RECORD_BYTES: usize = 1 + FULL_RANGE_TOMBSTONE_BYTES;

fn encode_full_range_tombstones(
    evictable: &[(crate::head::live::SlotId, u64)],
    max_record_bytes: usize,
) -> Result<Vec<Vec<u8>>> {
    if evictable.is_empty() {
        return Ok(Vec::new());
    }
    if max_record_bytes < MIN_FULL_RANGE_TOMBSTONE_RECORD_BYTES {
        return Err(ErrorKind::LimitExceeded {
            resource: "WAL record bytes",
            limit: max_record_bytes,
        }
        .into());
    }
    let per_record = ((max_record_bytes - 1) / FULL_RANGE_TOMBSTONE_BYTES).max(1);
    let mut records = Vec::with_capacity(evictable.len().div_ceil(per_record));
    for chunk in evictable.chunks(per_record) {
        let stones: Vec<crate::WalTombstone> = chunk
            .iter()
            .map(|&(_, reference)| crate::WalTombstone {
                reference,
                min_time: i64::MIN,
                max_time: i64::MAX,
            })
            .collect();
        let encoded = crate::wal_encode::tombstones(&stones);
        debug_assert!(encoded.len() <= max_record_bytes);
        records.push(encoded);
    }
    Ok(records)
}

impl Db {
    /// Run every due compaction, then retention, like one Go `DB.Compact` call
    /// followed by `reloadBlocks`.
    ///
    /// Head compaction writes each completed head block range, truncates the
    /// head, checkpoints and truncates the WAL. Out-of-order data is then
    /// compacted into blocks marked `from-out-of-order`, and the WBL truncated.
    /// Leveled compaction merges blocks by Go's planner, and retention deletes
    /// blocks beyond the time or size limits. Replaced blocks are deleted once
    /// no view uses them. Appends continue while blocks are written.
    ///
    /// Like Go's `WaitForAppendersOverlapping`, head compaction first waits for
    /// open appenders whose minimum valid time is inside the block range, so
    /// their commits land in the block. Calling this while holding such an
    /// appender on the same thread blocks forever, as in Go.
    pub fn compact(&self) -> Result<()> {
        let mut compacting = self
            .inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        // Once the database is closing, finish the step in progress and stop,
        // like Go's `DB.Close` cancelling compaction: a head far ahead of its
        // minimum can need millions of block steps. Completed head blocks
        // still get their WAL checkpoint.
        let closing = || self.inner.compactor.stop.load(Ordering::Acquire);
        let mut last = None;
        while let Some(maxt) = self.compact_head(&mut compacting)? {
            last = Some(maxt);
            if closing() {
                break;
            }
        }
        if let Some(maxt) = last {
            self.truncate_wal(maxt)?;
            if !closing() {
                self.compact_out_of_order()?;
            }
        }
        while !closing() && self.compact_blocks(&compacting.delay_started)? {}
        if !closing() {
            self.apply_retention()?;
        }
        self.inner.sweep();
        Ok(())
    }

    /// Persist stale head series into `from-stale-series` blocks (one per
    /// aligned chunk range) and evict those still eligible from the head
    /// without advancing the head minimum time, like Go `DB.CompactStaleHead`.
    ///
    /// Only series whose newest in-order sample is a stale-NaN marker and that
    /// carry no out-of-order data are selected. Any series that receives new
    /// samples (even another stale marker), out-of-order data, or has a pending
    /// appender before eviction is kept in the head. Evicted series are marked
    /// with full-range WAL tombstones so replay drops them and are retained in
    /// WAL checkpoints while earlier samples remain replayable.
    ///
    /// Exemplars do not prevent eviction.
    pub fn compact_stale_head(&self) -> Result<()> {
        let mut compacting = self
            .inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        self.compact_stale_head_locked(&mut compacting)
    }

    /// Go's `DB.run` automatic stale-series compaction check (`db.go:1328-1352`).
    pub(super) fn maybe_compact_stale_head(&self) {
        let threshold = self.inner.stale_series_compaction_threshold();
        if threshold <= 0.0 {
            return;
        }
        let Ok(mut compacting) = self.inner.compacting.lock() else {
            return;
        };
        let (num_stale, num_series) = {
            let Ok(_gate) = self.inner.epoch_gate_read() else {
                return;
            };
            if self.inner.is_closed() || self.inner.is_failed() {
                return;
            }
            self.inner.head.stale_series_counts()
        };
        if !should_auto_compact_stale_head(
            threshold,
            num_stale,
            num_series,
            compacting.last_head_compaction,
            self.inner.chunk_range,
            std::time::Instant::now(),
        ) {
            return;
        }
        let _ = self.compact_stale_head_locked(&mut compacting);
    }

    fn compact_stale_head_locked(&self, _compacting: &mut CompactionState) -> Result<()> {
        let inner = &*self.inner;
        // Phase 0 (~2 µs under `epoch_gate.write()`): snapshot `head_max`,
        // `max_record_bytes`, `encoding`, and register a lazy view epoch, then
        // scan stripes off `epoch_gate.write()`.
        let (scan, head_max, max_record_bytes, encoding) = {
            let _gate = inner.epoch_gate_write()?;
            if inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if inner.is_failed() {
                return Err(inner.disabled_error());
            }
            let Some((_, head_max)) = inner.head.time_range() else {
                return Ok(());
            };
            let max_record_bytes = inner.head.max_record_bytes();
            let encoding = inner.float_encoding();
            let scan = inner.head.begin_lazy_series_scan();
            (scan, head_max, max_record_bytes, encoding)
        };
        let weak = Arc::downgrade(&self.inner);
        let Some(selection) = inner.head.complete_stale_lazy_series_scan(
            scan,
            |epoch, min_valid_time, gc_cutoff, gc_active_mint| {
                Arc::new(ViewSource {
                    inner: weak,
                    epoch,
                    min_valid_time,
                    gc_cutoff,
                    gc_active_mint,
                }) as Arc<dyn crate::head::SeriesSource>
            },
        ) else {
            return Ok(());
        };
        let (series, stale_labels, fingerprints) =
            (selection.series, selection.labels, selection.fingerprints);
        if max_record_bytes < MIN_FULL_RANGE_TOMBSTONE_RECORD_BYTES {
            drop(series);
            return Err(ErrorKind::LimitExceeded {
                resource: "WAL record bytes",
                limit: max_record_bytes,
            }
            .into());
        }
        crash_point("stale head series selected");
        let width = i128::from(inner.chunk_range);
        let clamp = |t: i128| t.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        let discard = |blocks: Vec<Arc<Block>>| {
            let paths: Vec<PathBuf> = blocks
                .iter()
                .map(|block| block.path().to_path_buf())
                .collect();
            drop(blocks);
            for path in paths {
                let _ = delete_block(&path);
            }
        };
        let windows = match stale_series_windows(&series, width) {
            Ok(windows) => windows,
            Err(error) => {
                drop(series);
                return Err(error);
            }
        };
        let table = std::cell::OnceCell::new();
        let mut blocks: Vec<Arc<Block>> = Vec::new();
        let mut failure = None;
        for (aligned, positions) in windows {
            if inner.compactor.stop.load(Ordering::Acquire) {
                drop(series);
                discard(blocks);
                return Ok(());
            }
            let start = clamp(aligned);
            let end_i128 = aligned + width;
            let end = clamp(end_i128);
            // Go passes an empty base meta with SetStaleSeries(), which becomes
            // a zero parent and the "from-stale-series" compaction hint.
            let meta = |ulid: &Ulid| {
                let mut compaction = BlockCompaction {
                    level: 1,
                    sources: vec![ulid.to_string()],
                    parents: vec![BlockDesc {
                        ulid: "00000000000000000000000000".into(),
                        min_time: 0,
                        max_time: 0,
                    }],
                    ..BlockCompaction::default()
                };
                crate::block_writer::set_hint(&mut compaction, "from-stale-series");
                Ok(compaction)
            };
            let written = crate::compact::fail_point("write stale head block").and_then(|()| {
                write_block(
                    &inner.root,
                    start,
                    end,
                    inner.max_block_chunk_segment_size,
                    || table.get_or_init(|| crate::head::live::symbol_table(&stale_labels)),
                    |sink| {
                        selected_head_block_series(
                            &series,
                            &positions,
                            start,
                            end_i128,
                            encoding,
                            &mut |(labels, chunks)| {
                                // Half-open block ranges `[start, end)` cannot
                                // represent a sample at `i64::MAX` (queries and
                                // deletions require `timestamp < max_time`).
                                if chunks.iter().any(|&(_, chunk_max, _, _)| chunk_max >= end) {
                                    return Err(ErrorKind::InvalidData(
                                        "head sample at i64::MAX cannot fit half-open block range",
                                    )
                                    .into());
                                }
                                sink((labels, chunks))
                            },
                        )
                    },
                    meta,
                )
            });
            let path = match written {
                Ok(Some(path)) => path,
                Ok(None) => continue,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            };
            match open_block(&path, "open stale head block") {
                Ok(block) => blocks.push(block),
                Err(error) => {
                    let _ = delete_block(&path);
                    failure = Some(error);
                    break;
                }
            }
            crash_point("stale head block written");
        }
        // Release the view before acquiring GC locks.
        drop(series);
        if let Some(error) = failure {
            discard(blocks);
            return Err(error);
        }
        crash_point("stale head blocks written");
        let fs_size = if !blocks.is_empty() {
            match inner.probe_fs_size_for_reload() {
                Ok(size) => size,
                Err(error) => {
                    discard(blocks);
                    return Err(error);
                }
            }
        } else {
            None
        };

        // Group candidate fingerprints by stripe before acquiring `gc_mtx`.
        let mut by_stripe: Vec<Vec<(crate::head::live::SlotId, crate::head::SeriesFingerprint)>> =
            vec![Vec::new(); NUM_STRIPES];
        for (slot, fp) in fingerprints {
            by_stripe[slot.stripe()].push((slot, fp));
        }

        // Drop post-loop freed buffers after releasing locks, like `compact_head`.
        let mut post_garbage = crate::head::live::Truncated::default();
        let eviction_result = (|| -> Result<()> {
            let _gc = match inner.gc_lock() {
                Ok(gc) => gc,
                Err(error) => {
                    discard(blocks);
                    return Err(error);
                }
            };
            // Phase 1 (~2 µs under `epoch_gate.write()`): publish the new
            // `from-stale-series` blocks and sync minimum for any live views,
            // then DROP `epoch_gate.write()` before per-stripe eviction!
            {
                let _gate = match inner.epoch_gate_write() {
                    Ok(gate) => gate,
                    Err(error) => {
                        discard(blocks);
                        return Err(error);
                    }
                };
                if inner.is_closed() {
                    drop(_gate);
                    drop(_gc);
                    discard(blocks);
                    return Err(ErrorKind::Closed.into());
                }
                if inner.is_failed() {
                    let error = inner.disabled_error();
                    drop(_gate);
                    drop(_gc);
                    discard(blocks);
                    return Err(error);
                }
                inner.head.begin_stale_eviction_fenced();
                if !blocks.is_empty() {
                    inner.reload(&[], blocks, fs_size)?;
                }
            }

            // Phase 2 (Hazard 7, `#140`): per-stripe eviction under `gc_mtx` ->
            // `epoch_gate.read()` -> `wal_mtx` -> wait stripe ticket drain ->
            // `SeriesStripe[s].write()` (~50–250 µs per touched stripe!).
            let mut all_deleted_refs: Vec<u64> = Vec::new();
            let mut all_expiries: Vec<(u64, i64)> = Vec::new();
            let mut max_stale_expiry: Option<i64> = None;
            let mut max_evict_epoch: u64 = 0;
            let mut stripe_err: Option<crate::Error> = None;

            for (s, candidates) in by_stripe.into_iter().enumerate() {
                if candidates.is_empty() {
                    continue;
                }
                let mut wal_rotated: Vec<std::fs::File> = Vec::new();
                let mut wal_ticket: Option<u64> = None;
                let stripe_evict_epoch;
                let step = {
                    let _gate = match inner.epoch_gate_read() {
                        Ok(gate) => gate,
                        Err(error) => {
                            stripe_err = Some(error);
                            break;
                        }
                    };
                    if inner.is_closed() {
                        stripe_err = Some(ErrorKind::Closed.into());
                        break;
                    }
                    if inner.is_failed() {
                        stripe_err = Some(inner.disabled_error());
                        break;
                    }
                    let epoch = inner.head.ensure_mutating_epoch();
                    stripe_evict_epoch = epoch;
                    let newest_view_epoch = inner.head.newest_view_epoch();
                    let min_valid_time = inner.head.min_valid_time();
                    let built_gc_cutoff = inner
                        .head
                        .current_built_gc_cutoff()
                        .or_else(|| inner.head.current_gc_cutoff());
                    let mut wal = match inner.wal_lock() {
                        Ok(wal) => wal,
                        Err(error) => {
                            stripe_err = Some(error);
                            break;
                        }
                    };
                    if wal.closed || inner.is_closed() {
                        stripe_err = Some(ErrorKind::Closed.into());
                        break;
                    }
                    if inner.is_failed() {
                        stripe_err = Some(wal.take_disabled_error(&inner.has_background_error));
                        break;
                    }
                    // Drain any WAL-logged commit targeting stripe `s` before
                    // checking fingerprints and logging tombstones.
                    inner
                        .head
                        .stripe_handle(s)
                        .wait_exact_ticket(wal.next_stripe_ticket[s]);

                    let res = inner.head.evict_stale_stripe(
                        s,
                        &candidates,
                        head_max,
                        epoch,
                        newest_view_epoch,
                        min_valid_time,
                        built_gc_cutoff,
                        |evictable| {
                            let tombstone_records =
                                encode_full_range_tombstones(evictable, max_record_bytes)?;
                            if let Err(error) = wal
                                .wal_mut()
                                .and_then(|w| w.log_deferred(&tombstone_records))
                            {
                                inner.mark_failed();
                                return Err(error);
                            }
                            wal_rotated = wal
                                .wal
                                .as_mut()
                                .map(WalWriter::take_rotated)
                                .unwrap_or_default();
                            if !wal_rotated.is_empty() {
                                match inner.start_rotation_sync() {
                                    Ok(ticket) => wal_ticket = Some(ticket),
                                    Err(error) => {
                                        inner.mark_failed();
                                        return Err(error);
                                    }
                                }
                            }
                            Ok(())
                        },
                    );
                    if let Ok(ref evicted) = res {
                        inner.forget_deleted_series(&evicted.deleted_refs);
                    }
                    res
                };
                if let Some(ticket) = wal_ticket
                    && let Err(error) = inner.sync_rotated_unlocked(
                        ticket,
                        crate::head::live::PendingChunkSync::default(),
                        wal_rotated,
                    )
                {
                    if let Ok(evicted) = step {
                        if !evicted.deleted_refs.is_empty() {
                            max_evict_epoch = max_evict_epoch.max(stripe_evict_epoch);
                        }
                        all_deleted_refs.extend(evicted.deleted_refs);
                        all_expiries.extend(evicted.expiries);
                        if let Some(exp) = evicted.max_stale_expiry {
                            max_stale_expiry =
                                Some(max_stale_expiry.map_or(exp, |old| old.max(exp)));
                        }
                        drop(evicted.garbage);
                    }
                    stripe_err = Some(error);
                    break;
                }
                match step {
                    Ok(evicted) => {
                        if !evicted.deleted_refs.is_empty() {
                            max_evict_epoch = max_evict_epoch.max(stripe_evict_epoch);
                        }
                        all_deleted_refs.extend(evicted.deleted_refs);
                        all_expiries.extend(evicted.expiries);
                        if let Some(exp) = evicted.max_stale_expiry {
                            max_stale_expiry =
                                Some(max_stale_expiry.map_or(exp, |old| old.max(exp)));
                        }
                        drop(evicted.garbage);
                    }
                    Err(error) => {
                        stripe_err = Some(error);
                        break;
                    }
                }
            }

            // Phase 3 (under `gc_mtx` ONLY): finalize `wal_expiries`,
            // `stale_wal_expiry`, `OrderState` pruning, and table shrinking
            // (even on partial error so earlier evicted stripes stay consistent).
            inner.head.finish_stale_eviction_unlocked(
                all_deleted_refs,
                all_expiries,
                max_stale_expiry,
                max_evict_epoch,
                &mut post_garbage,
            );
            if let Some(error) = stripe_err {
                return Err(error);
            }
            if inner.head.needs_reclaim_or_empty() {
                let _gate = inner.epoch_gate_write()?;
                if !inner.is_closed() && !inner.is_failed() {
                    inner.head.wait_for_view_scans();
                    let _ = inner
                        .head
                        .reclaim_or_clear_empty_fenced(&mut post_garbage)?;
                }
            } else if !inner.head.has_active_views() {
                inner.head.clear_empty_stripes_unlocked(&mut post_garbage);
            }
            Ok(())
        })();
        drop(post_garbage);
        eviction_result?;
        inner.sweep();
        Ok(())
    }

    /// Go's `reloadBlocks` outside compaction, as its `DB.run` loop does every
    /// minute: apply retention and delete replaced blocks no view holds.
    pub(crate) fn reload_blocks(&self) -> Result<()> {
        // Like Go under `db.cmtx`: retention must not expire a parent while
        // a leveled compaction replaces it with a child covering its range.
        let _compacting = self
            .inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        self.apply_retention()?;
        self.inner.sweep();
        Ok(())
    }

    // Go `compactHead` for one head block range: write it, reload blocks
    // (applying retention), then `truncateMemory`. Returns the block end.
    fn compact_head(&self, compacting: &mut CompactionState) -> Result<Option<i64>> {
        let delay_started = &mut compacting.delay_started;
        let inner = &*self.inner;
        if inner.head.compactable(inner.chunk_range) {
            if waiting_for_compaction_delay(inner.compaction_delay, delay_started) {
                return Ok(None);
            }
        } else {
            *delay_started = None;
            return Ok(None);
        }
        // Merge unsorted series off `epoch_gate.write()` (like Go sorting the
        // block's series outside the lock), preserving the crash point.
        if let Some(order) = inner.head.label_order() {
            crash_point("head series sorting");
            let merged = order.merge();
            inner.head.apply_label_order(merged);
        }
        // Fence briefly under `epoch_gate.write()` (~2 µs) after overlapping
        // appenders drain, register the lazy scan, then drop `epoch_gate.write()`
        // and scan stripes off-lock!
        let (scan, mint, maxt, encoding) = {
            let mut gate = inner.epoch_gate_write()?;
            let (min, maxt) = loop {
                if inner.is_failed() {
                    return Err(inner.disabled_error());
                }
                if !inner.head.compactable(inner.chunk_range) {
                    *delay_started = None;
                    return Ok(None);
                }
                let (min, _) = inner.head.time_range().expect("compactable head");
                let maxt = crate::compact::range_end(min, inner.chunk_range);
                let mut gate_slot = Some(gate);
                match inner.appenders.wait_if_overlapping(
                    maxt,
                    &inner.compactor.stop,
                    || crash_point("waiting for overlapping appenders"),
                    || {
                        drop(gate_slot.take());
                    },
                )? {
                    crate::head::live::AppenderWaitOutcome::Clear => {
                        gate = gate_slot.expect("gate still held");
                        break (min, maxt);
                    }
                    crate::head::live::AppenderWaitOutcome::Stopping => {
                        return Ok(None);
                    }
                    crate::head::live::AppenderWaitOutcome::Waited => {
                        gate = inner.epoch_gate_write()?;
                    }
                }
            };
            let encoding = inner.float_encoding();
            let scan = inner.head.begin_lazy_series_scan();
            drop(gate);
            (scan, min, maxt, encoding)
        };
        let weak = Arc::downgrade(&self.inner);
        let (series, symbols) = inner.head.complete_lazy_series_scan(
            scan,
            |epoch, min_valid_time, gc_cutoff, gc_active_mint| {
                Arc::new(ViewSource {
                    inner: weak,
                    epoch,
                    min_valid_time,
                    gc_cutoff,
                    gc_active_mint,
                }) as Arc<dyn crate::head::SeriesSource>
            },
        );
        // Go `compactHead` (`db.go:1794`): record when regular head compaction
        // began, used by automatic stale-series compaction's 10-minute guard.
        compacting.last_head_compaction = Some(std::time::Instant::now());
        crash_point("head block series selected");
        // An empty block is not written: its symbol table is built only at
        // the first series with chunks.
        let table = std::cell::OnceCell::new();
        let block = write_block(
            &inner.root,
            mint,
            maxt,
            inner.max_block_chunk_segment_size,
            || table.get_or_init(|| crate::head::live::symbol_table(&symbols)),
            |sink| {
                let produced = head_block_series(&series, mint, i128::from(maxt), encoding, sink);
                drop(series);
                produced
            },
            |_| Ok(BlockCompaction::default()),
        )?;
        crash_point("head block written");
        let opened = match &block {
            Some(path) => match open_block(path, "open head block") {
                Ok(opened) => Some(opened),
                Err(error) => {
                    let _ = delete_block(path);
                    return Err(error);
                }
            },
            None => None,
        };
        crash_point("head block opened");
        let fs_size = if opened.is_some() {
            inner.probe_fs_size_for_reload()?
        } else {
            None
        };
        // Declare deferred drops before acquiring GC locks so freed
        // payloads drop outside all locks, even on early error.
        let mut garbage = crate::head::live::Truncated::default();
        let chunk_truncate = {
            let _gc = inner.gc_lock()?;
            // Phase 1 (~2 µs under `epoch_gate.write()`): publish the new
            // block, bump view epoch if needed, raise `min_valid_time` /
            // `gc_cutoff` / `time_range.start`, set `gc_in_progress = true`,
            // and DROP `epoch_gate.write()`!
            let mut plan = {
                let _gate = inner.epoch_gate_write()?;
                if inner.is_failed() {
                    drop(opened);
                    if let Some(path) = &block {
                        let _ = delete_block(path);
                    }
                    return Err(inner.disabled_error());
                }
                if let Some(block) = opened {
                    inner.reload(&[], vec![block], fs_size)?;
                }
                inner.head.begin_truncate_memory(maxt, &mut garbage)?
            };
            // Phase 2 (under `gc_mtx` ONLY — ZERO `epoch_gate` hold!):
            // truncate stripe-by-stripe `0..512`, closing Hazards 1–6.
            if let Err(error) = inner.head.truncate_memory_stripes(&mut plan, None) {
                let post = {
                    let _gate = inner.epoch_gate_write()?;
                    inner.head.abort_truncate_memory_fenced(plan, &mut garbage)
                };
                inner
                    .head
                    .abort_truncate_memory_unlocked(post, &mut garbage);
                inner.forget_deleted_series(garbage.deleted_refs());
                return Err(error);
            }
            // Phase 3a (~2 µs under `epoch_gate.write()`): fold concurrent
            // atomics, raise `min_valid_time` to `actual_min` (without raising
            // `gc_cutoff` for `#59`), clear `gc_in_progress`, drop `epoch_gate.write()`!
            let post = {
                let _gate = inner.epoch_gate_write()?;
                inner.head.finish_truncate_memory_fenced(plan, &mut garbage)
            };
            // Phase 3b (under `gc_mtx` ONLY — NEVER under `epoch_gate.write()`!):
            // record `wal_expiries`, prune `OrderState`, forget deleted pending
            // series, shrink oversized tables, and prepare chunk file truncation.
            inner
                .head
                .finish_truncate_memory_unlocked(post, &mut garbage);
            inner.forget_deleted_series(garbage.deleted_refs());
            if inner.head.needs_reclaim_or_empty() {
                let _gate = inner.epoch_gate_write()?;
                inner.head.wait_for_view_scans();
                let _ = inner.head.reclaim_or_clear_empty_fenced(&mut garbage)?;
            } else if !inner.head.has_active_views() {
                inner.head.clear_empty_stripes_unlocked(&mut garbage);
            }
            let oldest_chunk_file = garbage.oldest_chunk_file();
            prepare_truncate_chunk_files(inner, oldest_chunk_file)?
        };
        drop(garbage);
        finish_truncate_chunk_files(inner, chunk_truncate)?;
        crash_point("head chunk files truncated");
        Ok(Some(maxt))
    }

    // Go `Head.truncateWAL(mint)`: streaming checkpoint with 0 ms global hold!
    // Under `gc_mtx` (Rank 2), rotates WAL under `wal_mtx` (~10 µs), snapshots
    // `wal_expiries >= mint` under `wal_expiries_mtx` (Rank 13), and streams
    // `checkpoint::write` checking `expiries_keep.contains(r) || head.contains(r)`
    // (~15 ns `RefStripe::read()` per WAL record — zero global lock hold!).
    fn truncate_wal(&self, mint: i64) -> Result<()> {
        let inner = &*self.inner;
        let wal = inner.root.join("wal");
        let _gc = inner.gc_lock()?;
        let (rotated, ticket, checkpoint) = {
            let mut wal_state = inner.wal_lock()?;
            if wal_state.closed || inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if inner.is_failed() {
                return Err(wal_state.take_disabled_error(&inner.has_background_error));
            }
            // Go lists the segments before starting the next one.
            let segments = crate::wal_segment_refs(&wal)?;
            // Like a failed commit, a failed cut leaves the WAL in an unknown
            // state: disable writes. Sync the finished segment after releasing
            // `wal_mtx` so concurrent commits are not stalled by fsync.
            let rotated = {
                let writer = wal_state.wal_mut()?;
                if let Err(error) = writer.next_segment_deferred() {
                    inner.mark_failed();
                    return Err(error);
                }
                writer.take_rotated()
            };
            let ticket = if rotated.is_empty() {
                None
            } else {
                match inner.start_rotation_sync() {
                    Ok(ticket) => Some(ticket),
                    Err(error) => {
                        inner.mark_failed();
                        return Err(error);
                    }
                }
            };
            crash_point("next WAL segment created");
            let first = segments.first().map_or(0, |segment| segment.index);
            // Never the segment being written; then Go's lower two thirds.
            let last = segments.last().map_or(-1, |segment| segment.index) - 1;
            let last = first + (last - first) * 2 / 3;
            let checkpoint = (last > first).then(|| {
                let paths: Vec<PathBuf> = segments
                    .into_iter()
                    .take_while(|segment| segment.index < last + 1)
                    .map(|segment| segment.path)
                    .collect();
                (first, last, paths)
            });
            (rotated, ticket, checkpoint)
        };
        if let Some(ticket) = ticket {
            inner.sync_rotated_unlocked(
                ticket,
                crate::head::live::PendingChunkSync::default(),
                rotated,
            )?;
        }
        if let Some((first, last, paths)) = checkpoint {
            let expiries_keep = inner.head.snapshot_wal_expiries_keep(mint);
            crate::checkpoint::write(
                &wal,
                first,
                last,
                |reference| expiries_keep.contains(&reference) || inner.head.contains(reference),
                mint,
                inner.store_st,
                inner.compression,
            )?;
            drop(expiries_keep);
            crash_point("checkpoint renamed");
            crate::checkpoint::remove_segments(&paths)?;
            crash_point("checkpointed WAL segments deleted");
            inner.head.expire_wal_records(mint);
            crate::checkpoint::delete_before(&wal, last)?;
        }
        Ok(())
    }

    // Go `compactOOOHead`: blocks of out-of-order data, then WBL truncation.
    fn compact_out_of_order(&self) -> Result<()> {
        let inner = &*self.inner;
        let (input, last_wbl, newest, encoding, pending_chunks, rotated_wbl, wbl_ticket) = {
            let _gc = inner.gc_lock()?;
            let _gate = inner.epoch_gate_write()?;
            if inner.is_failed() {
                return Err(inner.disabled_error());
            }
            let mut wbl = inner.wbl_lock()?;
            // Go runs this once out-of-order ingestion was enabled, even with
            // an empty out-of-order head: the WBL is still cut and truncated.
            let range = inner.head.out_of_order_range();
            if range.is_none() && !wbl.out_of_order_was_enabled {
                return Ok(());
            }
            let CutOutOfOrder {
                markers,
                last_wbl: last,
                pending_chunks,
                rotated_wbl,
            } = match cut_out_of_order(inner, &mut wbl) {
                Ok(cut) => cut,
                Err(error) => {
                    inner.mark_failed();
                    return Err(error);
                }
            };
            let wbl_ticket = if rotated_wbl.is_empty() && pending_chunks.is_empty() {
                None
            } else {
                match inner.start_rotation_sync() {
                    Ok(ticket) => Some(ticket),
                    Err(error) => {
                        inner.mark_failed();
                        return Err(error);
                    }
                }
            };
            let newest = markers
                .iter()
                .map(|marker| marker.chunk_reference)
                .chain(wbl.last_out_of_order_reference)
                .chain(inner.head.newest_out_of_order_chunk())
                .max();
            drop(wbl);
            let encoding = inner.float_encoding();
            let input = match range {
                Some(range) => {
                    let weak = Arc::downgrade(&self.inner);
                    let (series, symbols) = inner.head.out_of_order_lazy_series_with_symbols(
                        |epoch, min_valid_time, gc_cutoff, gc_active_mint| {
                            Arc::new(ViewSource {
                                inner: weak,
                                epoch,
                                min_valid_time,
                                gc_cutoff,
                                gc_active_mint,
                            }) as Arc<dyn crate::head::SeriesSource>
                        },
                    );
                    Some((range, series, symbols))
                }
                None => None,
            };
            (
                input,
                last,
                newest,
                encoding,
                pending_chunks,
                rotated_wbl,
                wbl_ticket,
            )
        };
        if let Some(ticket) = wbl_ticket {
            inner.sync_rotated_unlocked(ticket, pending_chunks, rotated_wbl)?;
        }
        let width = i128::from(inner.ranges[0]);
        let mut blocks: Vec<Arc<Block>> = Vec::new();
        let clamp = |t: i128| t.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        let discard = |blocks: Vec<Arc<Block>>| {
            let paths: Vec<PathBuf> = blocks
                .iter()
                .map(|block| block.path().to_path_buf())
                .collect();
            drop(blocks);
            for path in paths {
                let _ = delete_block(&path);
            }
        };
        let mut failure = None;
        if let Some((_, series, symbols)) = &input {
            crash_point("out-of-order series selected");
            let table = std::cell::OnceCell::new();
            for (aligned, positions) in out_of_order_windows(series, width)? {
                if inner.compactor.stop.load(Ordering::Acquire) {
                    discard(blocks);
                    return Ok(());
                }
                let (start, end) = (clamp(aligned), clamp(aligned + width));
                let meta = |ulid: &Ulid| {
                    let mut compaction = BlockCompaction {
                        level: 1,
                        sources: vec![ulid.to_string()],
                        parents: vec![BlockDesc {
                            ulid: "00000000000000000000000000".into(),
                            min_time: 0,
                            max_time: 0,
                        }],
                        ..BlockCompaction::default()
                    };
                    crate::block_writer::set_hint(&mut compaction, "from-out-of-order");
                    Ok(compaction)
                };
                let written =
                    crate::compact::fail_point("write out-of-order block").and_then(|()| {
                        write_block(
                            &inner.root,
                            start,
                            end,
                            inner.max_block_chunk_segment_size,
                            || table.get_or_init(|| crate::head::live::symbol_table(symbols)),
                            |sink| {
                                out_of_order_block_series(
                                    series, &positions, start, end, encoding, sink,
                                )
                            },
                            meta,
                        )
                    });
                let path = match written {
                    Ok(Some(path)) => path,
                    Ok(None) => continue,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                };
                match open_block(&path, "open out-of-order block") {
                    Ok(block) => blocks.push(block),
                    Err(error) => {
                        let _ = delete_block(&path);
                        failure = Some(error);
                        break;
                    }
                }
                crash_point("out-of-order block written");
            }
        }
        let has_ooo = input.is_some();
        drop(input);
        if let Some(error) = failure {
            discard(blocks);
            return Err(error);
        }
        crash_point("out-of-order blocks written");
        let fs_size = match inner.probe_fs_size_for_reload() {
            Ok(size) => size,
            Err(error) => {
                discard(blocks);
                return Err(error);
            }
        };
        let mut garbage = crate::head::live::Truncated::default();
        let (wbl_paths, chunk_truncate) = {
            let _gc = match inner.gc_lock() {
                Ok(gc) => gc,
                Err(error) => {
                    discard(blocks);
                    return Err(error);
                }
            };
            // Phase 1 (~2 µs under `epoch_gate.write()`): publish OOO blocks,
            // advance `min_out_of_order_reference`, initialize `TruncateOooPlan`,
            // then DROP `epoch_gate.write()`!
            let ooo_plan = {
                let _gate = match inner.epoch_gate_write() {
                    Ok(gate) => gate,
                    Err(error) => {
                        discard(blocks);
                        return Err(error);
                    }
                };
                if inner.is_failed() {
                    drop(_gate);
                    drop(_gc);
                    discard(blocks);
                    return Err(ErrorKind::WritesDisabled.into());
                }
                inner.reload(&[], blocks, fs_size)?;
                let (truncate_ooo, compacted) = {
                    let mut wbl = inner.wbl_lock()?;
                    let prev_min_ooo = wbl.min_out_of_order_reference;
                    let truncate_ooo =
                        has_ooo || newest.is_some_and(|newest| newest > prev_min_ooo);
                    if let Some(newest) = newest
                        && newest > prev_min_ooo
                    {
                        wbl.min_out_of_order_reference = newest;
                    }
                    (truncate_ooo, wbl.min_out_of_order_reference)
                };
                truncate_ooo.then(|| {
                    inner
                        .head
                        .begin_truncate_out_of_order(compacted, &mut garbage)
                })
            };
            // Phase 2 & 3 (unlocked per-stripe OOO GC under `gc_mtx`).
            let oldest_chunk_file = if let Some(mut plan) = ooo_plan {
                if let Err(error) = inner
                    .head
                    .truncate_out_of_order_stripes(&mut plan, Some(&inner.epoch_gate))
                {
                    inner
                        .head
                        .abort_truncate_out_of_order_unlocked(plan, &mut garbage);
                    inner.forget_deleted_series(garbage.deleted_refs());
                    return Err(error);
                }
                let post = {
                    let _gate = inner.epoch_gate_write()?;
                    match inner
                        .head
                        .finish_truncate_out_of_order_fenced(plan, &mut garbage)
                    {
                        Ok(post) => post,
                        Err((error, partial)) => {
                            drop(_gate);
                            inner
                                .head
                                .abort_truncate_out_of_order_post(partial, &mut garbage);
                            inner.forget_deleted_series(garbage.deleted_refs());
                            return Err(error);
                        }
                    }
                };
                inner
                    .head
                    .finish_truncate_out_of_order_unlocked(post, &mut garbage);
                inner.forget_deleted_series(garbage.deleted_refs());
                if inner.head.needs_reclaim_or_empty() {
                    let _gate = inner.epoch_gate_write()?;
                    inner.head.wait_for_view_scans();
                    let _ = inner.head.reclaim_or_clear_empty_fenced(&mut garbage)?;
                } else if !inner.head.has_active_views() {
                    inner.head.clear_empty_stripes_unlocked(&mut garbage);
                }
                Some(garbage.oldest_chunk_file())
            } else {
                None
            };
            let wbl_paths: Vec<PathBuf> = match last_wbl {
                Some(last) => crate::wal_segment_refs(inner.root.join("wbl"))?
                    .into_iter()
                    .take_while(|segment| segment.index < last + 1)
                    .map(|segment| segment.path)
                    .collect(),
                None => Vec::new(),
            };
            let chunk_truncate = match oldest_chunk_file {
                Some(oldest) => Some(prepare_truncate_chunk_files(inner, oldest)?),
                None => None,
            };
            (wbl_paths, chunk_truncate)
        };
        drop(garbage);
        if let Some(chunk_truncate) = chunk_truncate {
            finish_truncate_chunk_files(inner, chunk_truncate)?;
            crash_point("out-of-order head chunk files truncated");
        }
        crate::checkpoint::remove_segments(&wbl_paths)
    }

    // One Go `LeveledCompactor.Plan` and `Compact` step.
    fn compact_blocks(&self, delay_started: &Option<std::time::Instant>) -> Result<bool> {
        let inner = &*self.inner;
        let (blocks, encoding) = {
            let waiting_delay = !inner.compaction_delay.is_zero()
                && delay_started.is_some_and(|started| started.elapsed() < inner.compaction_delay);
            if inner.head.compactable(inner.chunk_range) && !waiting_delay {
                return Ok(false);
            }
            let db_bounds = inner.db_bounds_read()?;
            (db_bounds.store.blocks().to_vec(), db_bounds.float_encoding)
        };
        let mut order: Vec<usize> = (0..blocks.len()).collect();
        order.sort_by(|&a, &b| {
            blocks[a]
                .path()
                .file_name()
                .cmp(&blocks[b].path().file_name())
        });
        let metas: Vec<_> = order.iter().map(|&i| blocks[i].meta()).collect();
        let exclude = inner
            .block_compaction_exclude
            .as_deref()
            .map(|f| f as &dyn Fn(&crate::BlockMeta) -> bool);
        let planned: Vec<usize> =
            crate::compact::plan(&metas, &inner.ranges, inner.overlapping, exclude)
                .into_iter()
                .map(|i| order[i])
                .collect();
        let partial = planned.iter().any(|&i| {
            blocks.iter().enumerate().any(|(other, block)| {
                block.meta().ulid == blocks[i].meta().ulid && !planned.contains(&other)
            })
        });
        if partial {
            return Ok(false);
        }
        let parents: Vec<Arc<Block>> = planned
            .into_iter()
            .map(|i| Arc::clone(&blocks[i]))
            .collect();
        if parents.is_empty() {
            return Ok(false);
        }
        let (min, max) = parents
            .iter()
            .fold((i64::MAX, i64::MIN), |(min, max), block| {
                (
                    min.min(block.meta().min_time),
                    max.max(block.meta().max_time),
                )
            });
        let written = {
            let symbols: std::collections::BTreeSet<String> = parents
                .iter()
                .flat_map(|block| block.index().symbols().map(str::to_owned))
                .collect();
            write_block(
                &inner.root,
                min,
                max,
                inner.max_block_chunk_segment_size,
                || &symbols,
                |sink| merged_block_series(&parents, encoding, sink),
                |_| Ok(merged_compaction(&parents)),
            )
        };
        let child = match written {
            Ok(child) => child,
            Err(error) => {
                inner.set_compaction_failed(&parents);
                return Err(error);
            }
        };
        crash_point("leveled block written");
        let children = match child {
            Some(path) => match open_block(&path, "open leveled block") {
                Ok(block) => vec![block],
                Err(error) => {
                    let _ = delete_block(&path);
                    return Err(error);
                }
            },
            None => {
                mark_deletable(&parents);
                Vec::new()
            }
        };
        crash_point("leveled block opened");
        let fs_size = inner.probe_fs_size_for_reload()?;
        inner.reload(&parents, children, fs_size)?;
        Ok(true)
    }

    fn apply_retention(&self) -> Result<()> {
        let fs_size = self.inner.probe_fs_size_for_reload()?;
        self.inner.reload(&[], Vec::new(), fs_size)
    }
}

impl Inner {
    fn set_compaction_failed(&self, parents: &[Arc<Block>]) {
        let mut swapped = Vec::new();
        for block in parents {
            let Some((meta, meta_size)) = mark_on_disk(block, |c| c.failed = true) else {
                continue;
            };
            if let Ok(new) = block.with_meta(meta, meta_size) {
                swapped.push((Arc::clone(block), Arc::new(new)));
            }
        }
        self.swap_blocks(swapped);
    }

    // Probe `fs_size` outside locks whenever percentage retention is active so
    // a caller-supplied `fs_size` callback can safely inspect or reconfigure
    // `Db` without deadlocking.
    pub(super) fn probe_fs_size_for_reload(&self) -> Result<Option<u64>> {
        let needs_probe = !self.is_closed()
            && self.blocks_to_delete.is_none()
            && self.fs_size.is_some()
            && self
                .db_bounds_read()?
                .retention_max_percentage
                .is_some_and(|pct| pct > 0.0);
        if needs_probe {
            let fs_size = self.fs_size.as_ref().expect("checked above");
            Ok(Some(fs_size(&self.root)))
        } else {
            Ok(None)
        }
    }

    // Go `reloadBlocks`: Lock order Rank 12a (`db_bounds.write()`) -> Rank 16 (`graveyard`).
    pub(super) fn reload(
        &self,
        removed: &[Arc<Block>],
        added: Vec<Arc<Block>>,
        fs_size: Option<u64>,
    ) -> Result<()> {
        let retired: Vec<Retired> = {
            let mut db_bounds = self.db_bounds_write()?;
            let mut loadable: Vec<_> = db_bounds.store.blocks().to_vec();
            loadable.extend(added);
            loadable.sort_by(|left, right| left.path().file_name().cmp(&right.path().file_name()));
            let retention_ms = db_bounds.retention_ms;
            let max_bytes = super::percentage_bytes(db_bounds.retention_max_percentage, fs_size)
                .unwrap_or(db_bounds.max_bytes);
            let sort_newest_first = self.blocks_to_delete.is_none();
            let (store, gone) = Store::reload(loadable, sort_newest_first, |blocks| {
                let mut expired = match &self.blocks_to_delete {
                    Some(select) => {
                        let ulids: std::collections::HashSet<String> =
                            select(blocks).into_iter().collect();
                        (0..blocks.len())
                            .filter(|&i| ulids.contains(&blocks[i].meta().ulid))
                            .collect()
                    }
                    None => {
                        let metas: Vec<_> = blocks.iter().map(|block| block.meta()).collect();
                        let sizes: Vec<_> = blocks.iter().map(|block| block.size()).collect();
                        let head_size = super::head_size(&self.root, max_bytes);
                        crate::compact::deletable(
                            &metas,
                            &sizes,
                            retention_ms,
                            max_bytes,
                            head_size,
                        )
                    }
                };
                expired.extend(
                    (0..blocks.len())
                        .filter(|&i| removed.iter().any(|r| Arc::ptr_eq(r, &blocks[i]))),
                );
                expired
            });
            if gone.is_empty() && store.blocks().len() == db_bounds.store.blocks().len() {
                return Ok(());
            }
            db_bounds.store = Arc::new(store.with_warnings_of(&db_bounds.store));
            gone.iter().map(|block| Retired::new(block, true)).collect()
        };
        if !retired.is_empty()
            && let Ok(mut graveyard) = self.graveyard.retired.lock()
        {
            graveyard.extend(retired);
        }
        Ok(())
    }

    // Delete replaced blocks no view holds any more, like Go `deleteBlocks`:
    // rename to `<ulid>.tmp-for-deletion`, then remove. A directory waits
    // while any value for it is alive, also one `Db::delete` superseded.
    //
    // A directory also waits while one it names as a parent is waiting: its
    // `meta.json` is what makes `Db::open` delete that parent. Without this,
    // a view holding A across the rewrites A to B to C lets B go first, and
    // a reopen loads A again next to C.
    pub(super) fn sweep(&self) {
        self.graveyard.sweep();
    }
}

impl Graveyard {
    // See `Inner::sweep`.
    pub(super) fn sweep(&self) {
        let Ok(mut graveyard) = self.retired.lock() else {
            return;
        };
        let mut busy: std::collections::HashSet<PathBuf> = graveyard
            .iter()
            .filter(|retired| retired.block.strong_count() > 0)
            .map(|retired| retired.path.clone())
            .collect();
        loop {
            let waiting: std::collections::HashSet<&str> = graveyard
                .iter()
                .filter(|retired| retired.delete)
                .map(|retired| retired.ulid.as_str())
                .collect();
            let Some(path) = graveyard
                .iter()
                .find(|retired| {
                    retired.delete
                        && !busy.contains(&retired.path)
                        && !retired
                            .parents
                            .iter()
                            .any(|parent| waiting.contains(parent.as_str()))
                })
                .map(|retired| retired.path.clone())
            else {
                break;
            };
            let mut deleting = path.clone().into_os_string();
            deleting.push(".tmp-for-deletion");
            // Like Go's `fileutil.Replace`: a leftover from an earlier
            // deletion would make the rename fail on every sweep.
            if std::fs::symlink_metadata(&path).is_ok() {
                let _ = std::fs::remove_dir_all(&deleting);
            }
            let renamed = std::fs::rename(&path, &deleting).is_ok();
            if !renamed
                && !matches!(
                    std::fs::symlink_metadata(&path),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound
                )
            {
                // Still on disk: keep it waiting, and its children with it,
                // until a later sweep renames it.
                busy.insert(path);
                continue;
            }
            // Gone from its path, by this rename or an earlier one whose sync
            // failed. The rename must be durable before the children waiting
            // on it go; until a sync succeeds they wait for a later sweep.
            if crate::head::live::sync_dir(&self.root).is_err() {
                busy.insert(path);
                continue;
            }
            if renamed {
                crash_point("block renamed for deletion");
            }
            let _ = std::fs::remove_dir_all(&deleting);
            graveyard.retain(|retired| retired.path != path);
        }
        graveyard.retain(|retired| retired.delete || retired.block.strong_count() > 0);
        drop(graveyard);
        if let Ok(mut head_files) = self.retired_head_files.lock() {
            head_files.sort_by_key(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.parse::<u64>().ok())
                    .unwrap_or(u64::MAX)
            });
            head_files.dedup();
            // Delete strictly oldest-first so a remaining locked segment never
            // leaves a sequence gap in `chunks_head`.
            let mut keep_from = head_files.len();
            for (i, path) in head_files.iter().enumerate() {
                match std::fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) if std::fs::symlink_metadata(path).is_ok() => {
                        keep_from = i;
                        break;
                    }
                    Err(_) => {}
                }
            }
            head_files.drain(..keep_from);
        }
    }
}

// Rewrite `block`'s `meta.json` with `edit` applied to its compaction,
// keeping the version on disk as deletion does. Returns the new metadata and
// its size once the file is replaced, even if not synced; None otherwise.
// Best effort, like Go, which only logs a failure to write it.
fn mark_on_disk(
    block: &Block,
    edit: impl FnOnce(&mut BlockCompaction),
) -> Option<(crate::BlockMeta, u64)> {
    let (disk, _) = Block::read_discovery_meta(block.path()).ok()?;
    let mut meta = block.meta().clone();
    edit(&mut meta.compaction);
    let mut disk_meta = meta.clone();
    disk_meta.version = disk.version;
    let json = crate::block_writer::meta_json(&disk_meta);
    match crate::block_writer::replace_file(block.path(), "meta.json", &json) {
        Ok(()) | Err((true, _)) => Some((meta, json.len() as u64)),
        Err((false, _)) => None,
    }
}

// Go `LeveledCompactor.Compact` with an empty result: the parents are
// marked deletable on disk, so a crash, or a view holding them past the
// close, cannot bring them back on the next open; `Db::open` deletes them.
pub(super) fn mark_deletable(parents: &[Arc<Block>]) {
    for block in parents {
        mark_on_disk(block, |compaction| compaction.deletable = true);
    }
}

// Go `CompactBlockMetas`: one level above the highest parent, the sorted
// union of their sources, every parent, and the out-of-order hint only when
// every parent carries it.
fn merged_compaction(parents: &[Arc<Block>]) -> BlockCompaction {
    let mut compaction = BlockCompaction {
        level: parents
            .iter()
            .map(|block| block.meta().compaction.level)
            .max()
            .unwrap_or(0)
            + 1,
        ..BlockCompaction::default()
    };
    let mut sources: Vec<String> = parents
        .iter()
        .flat_map(|block| block.meta().compaction.sources.iter().cloned())
        .collect();
    sources.sort();
    sources.dedup();
    compaction.sources = sources;
    compaction.parents = parents
        .iter()
        .map(|block| BlockDesc {
            ulid: block.meta().ulid.clone(),
            min_time: block.meta().min_time,
            max_time: block.meta().max_time,
        })
        .collect();
    if parents
        .iter()
        .all(|block| block.meta().compaction.from_out_of_order())
    {
        crate::block_writer::set_hint(&mut compaction, "from-out-of-order");
    }
    if parents
        .iter()
        .any(|block| block.meta().compaction.from_stale_series())
    {
        crate::block_writer::set_hint(&mut compaction, "from-stale-series");
    }
    if parents
        .iter()
        .any(|block| block.meta().compaction.from_selected_series())
    {
        crate::block_writer::set_hint(&mut compaction, "from-selected-series");
    }
    compaction
}

// Go's `NewOOOCompactionHead` and WBL cut: m-map every active out-of-order
// chunk, log their markers and start the next WBL segment. Returns the
// markers and the last segment before the cut. Like Go, the WBL is
// optional: a database reopened without an out-of-order window and WBL
// data still compacts the out-of-order chunks that chunks_head holds.
struct CutOutOfOrder {
    markers: Vec<crate::WalMmapMarker>,
    last_wbl: Option<i64>,
    pending_chunks: crate::head::live::PendingChunkSync,
    rotated_wbl: Vec<std::fs::File>,
}

fn cut_out_of_order(inner: &Inner, wbl_state: &mut WblState) -> Result<CutOutOfOrder> {
    let (markers, pending_chunks) = inner.head.cut_out_of_order(&inner.chunks)?;
    let Some(wbl) = wbl_state.wbl.as_mut() else {
        return Ok(CutOutOfOrder {
            markers,
            last_wbl: None,
            pending_chunks,
            rotated_wbl: Vec::new(),
        });
    };
    if !markers.is_empty() {
        wbl.log_deferred(&[crate::wal_encode::mmap_markers(&markers)])?;
    }
    crash_point("WBL m-map markers logged");
    let last = wbl.segment();
    wbl.next_segment_deferred()?;
    let rotated_wbl = wbl.take_rotated();
    crash_point("next WBL segment created");
    Ok(CutOutOfOrder {
        markers,
        last_wbl: Some(last),
        pending_chunks,
        rotated_wbl,
    })
}

// Open a block compaction just wrote; `step` names its fail point.
fn open_block(path: &Path, step: &str) -> Result<Arc<Block>> {
    crate::compact::fail_point(step)?;
    Ok(Arc::new(Block::open(path)?))
}

struct PreparedChunkTruncate {
    dir: PathBuf,
    delete_below: u64,
    pending_sync: crate::head::live::PendingChunkSync,
    ticket: Option<u64>,
    prior_ticket: u64,
}

// Prepare Go `ChunkDiskMapper.Truncate`: flush & close the current file into
// `pending_sync` under `chunks_mtx` (Rank 8) and capture `delete_below` and
// rotation tickets (Rank 16) so all fsync, directory enumeration, and file
// unlinking run outside locks.
fn prepare_truncate_chunk_files(
    inner: &Inner,
    oldest_hint: Option<Option<u64>>,
) -> Result<PreparedChunkTruncate> {
    let mut oldest = oldest_hint
        .unwrap_or_else(|| inner.head.oldest_chunk_file())
        .unwrap_or(u64::from(u32::MAX));
    let plan = {
        let mut chunks = inner.chunks_lock()?;
        // Hazard 6: fold any `chunks_head` file written concurrently under
        // `chunks_mtx` during Phase 2 or between Phase 3a and here so live
        // OOO chunk files are NEVER unlinked!
        let min_new = inner.head.gc_min_new_chunk_file();
        if min_new > 0 && min_new < u64::from(u32::MAX) {
            oldest = oldest.min(min_new);
        }
        match chunks.prepare_truncate(oldest) {
            Ok(plan) => plan,
            Err(error) => {
                inner.mark_failed();
                return Err(error);
            }
        }
    };
    let (ticket, prior_ticket) = if plan.pending_sync.is_empty() {
        (None, inner.rotation_ticket()?)
    } else {
        match inner.start_rotation_sync() {
            Ok(ticket) => (Some(ticket), ticket),
            Err(error) => {
                inner.mark_failed();
                return Err(error);
            }
        }
    };
    Ok(PreparedChunkTruncate {
        dir: plan.dir,
        delete_below: plan.delete_below,
        pending_sync: plan.pending_sync,
        ticket,
        prior_ticket,
    })
}

// Execute deferred `chunks_head` segment fsync and contiguous segment deletion
// outside `State::write()`.
fn finish_truncate_chunk_files(inner: &Inner, plan: PreparedChunkTruncate) -> Result<()> {
    if let Some(ticket) = plan.ticket {
        inner.sync_rotated_unlocked(ticket, plan.pending_sync, Vec::new())?;
    }
    if plan.delete_below > 0 {
        inner.wait_for_rotations(plan.prior_ticket)?;
        let mut retired = Vec::new();
        let removed =
            crate::head::live::remove_head_chunk_files(&plan.dir, plan.delete_below, &mut retired);
        if !retired.is_empty()
            && let Ok(mut pending) = inner.graveyard.retired_head_files.lock()
        {
            for path in retired {
                if !pending.contains(&path) {
                    pending.push(path);
                }
            }
        }
        removed?;
    }
    Ok(())
}

// Write one block from the series that `series` hands to its sink; None when
// it holds no samples, as Go discards it. A default compaction means a new
// level-1 block whose only source is itself.
//
// Each series goes to the block writer as it is produced, so only one
// series' chunks are held at a time. The writer, its ULID, its temporary
// directory and the symbol table are created at the first series with
// chunks: as before, a block without samples leaves nothing on disk and
// builds no symbol table.
pub(super) fn write_block<'s>(
    root: &Path,
    min: i64,
    max: i64,
    segment_size: u64,
    symbols: impl FnOnce() -> &'s std::collections::BTreeSet<String>,
    series: impl FnOnce(SeriesSink<'_>) -> Result<()>,
    compaction: impl FnOnce(&Ulid) -> Result<BlockCompaction>,
) -> Result<Option<PathBuf>> {
    let mut symbols = Some(symbols);
    let mut writer: Option<(Ulid, BlockWriter)> = None;
    series(&mut |(labels, chunks): BlockSeries| {
        if chunks.is_empty() {
            return Ok(());
        }
        if writer.is_none() {
            let ulid = Ulid::generate()?;
            let mut created =
                BlockWriter::create_with_segment_size(root, ulid, min, max, segment_size)?;
            let read_symbols = symbols.take().expect("symbols are read once");
            created.add_symbols(read_symbols())?;
            writer = Some((ulid, created));
        }
        let (_, writer) = writer.as_mut().expect("writer created above");
        writer.add_series(
            &labels[..],
            chunks
                .iter()
                .map(|(min, max, encoding, data)| (*min, *max, *encoding, data.as_slice())),
        )?;
        Ok(())
    })?;
    let Some((ulid, writer)) = writer else {
        return Ok(None);
    };
    let mut compaction = compaction(&ulid)?;
    if compaction.level == 0 {
        compaction.level = 1;
        compaction.sources = vec![ulid.to_string()];
    }
    crash_point("block chunks written to its temporary directory");
    Ok(writer.finish(compaction)?.map(|(path, _)| path))
}

// Go's RangeHead chunks for [mint, maxt): in-order chunks, trimmed to the
// range and with tombstones applied by re-encoding the samples that remain.
// `maxt` is i128 so callers covering up to `i64::MAX` inclusively can pass
// `i128::from(i64::MAX) + 1` without overflow.
pub(super) fn head_block_series(
    head: &crate::head::SeriesSet,
    mint: i64,
    maxt: i128,
    encoding: crate::FloatChunkEncoding,
    sink: SeriesSink<'_>,
) -> Result<()> {
    for_each_batch(head, |position| {
        sink(head_block_chunks(&head[position], mint, maxt, encoding)?)
    })
}

// Aligned chunk-range starts holding in-order samples of the selected stale
// series, each with the sorted positions of the series overlapping that range.
// Mirrors Go `compactHeadViewLocked`'s fixed-width slice loop while skipping
// empty ranges so sparse extreme timestamps cannot spin over 10^12 slices.
fn stale_series_windows(
    head: &crate::head::SeriesSet,
    width: i128,
) -> Result<BTreeMap<i128, Vec<usize>>> {
    let mut windows: BTreeMap<i128, Vec<usize>> = BTreeMap::new();
    let positions: Vec<usize> = (0..head.len()).collect();
    for batch in positions.chunks(crate::head::LAZY_BATCH) {
        head.prefetch(batch);
        for &position in batch {
            let view = crate::HeadSeriesView {
                series: &head[position],
            };
            for chunk in view.chunks().filter(|chunk| !chunk.is_out_of_order()) {
                let range = chunk.time_range();
                let min_valid = chunk.min_valid_time();
                if *range.end() < min_valid {
                    continue;
                }
                let start_aligned =
                    i128::from((*range.start()).max(min_valid)).div_euclid(width) * width;
                let end_aligned = i128::from(*range.end()).div_euclid(width) * width;
                if start_aligned == end_aligned && *range.start() >= min_valid {
                    let list = windows.entry(start_aligned).or_default();
                    if list.last() != Some(&position) {
                        list.push(position);
                    }
                } else {
                    for sample in chunk.encoded()?.samples()? {
                        let ts = sample?.timestamp;
                        if ts < min_valid {
                            continue;
                        }
                        let aligned = i128::from(ts).div_euclid(width) * width;
                        let list = windows.entry(aligned).or_default();
                        if list.last() != Some(&position) {
                            list.push(position);
                        }
                    }
                }
            }
        }
    }
    Ok(windows)
}

// Like `head_block_series`, restricted to `positions` in head label order.
fn selected_head_block_series(
    head: &crate::head::SeriesSet,
    positions: &[usize],
    mint: i64,
    maxt: i128,
    encoding: crate::FloatChunkEncoding,
    sink: SeriesSink<'_>,
) -> Result<()> {
    for batch in positions.chunks(crate::head::LAZY_BATCH) {
        head.prefetch(batch);
        for &position in batch {
            sink(head_block_chunks(&head[position], mint, maxt, encoding)?)?;
        }
    }
    Ok(())
}

// Visit every position of `head` in order, prefetching a batch at a time:
// a lazy view builds a batch per lock.
fn for_each_batch(
    head: &crate::head::SeriesSet,
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let mut batch = [0; crate::head::LAZY_BATCH];
    let mut start = 0;
    while start < head.len() {
        let end = head.len().min(start + crate::head::LAZY_BATCH);
        for (slot, position) in batch.iter_mut().zip(start..end) {
            *slot = position;
        }
        head.prefetch(&batch[..end - start]);
        for position in start..end {
            visit(position)?;
        }
        start = end;
    }
    Ok(())
}

// One series of `head_block_series`.
fn head_block_chunks(
    series: &crate::head::HeadSeries,
    mint: i64,
    maxt: i128,
    encoding: crate::FloatChunkEncoding,
) -> Result<BlockSeries> {
    let view = crate::HeadSeriesView { series };
    let tombstones = view.tombstones();
    let deleted = |t: i64| tombstones.iter().any(|range| range.contains(&t));
    let mut chunks: Vec<_> = view
        .chunks()
        .filter(|chunk| !chunk.is_out_of_order())
        .filter(|chunk| {
            let range = chunk.time_range();
            *range.end() >= mint
                && i128::from(*range.start()) < maxt
                && *range.end() >= chunk.min_valid_time()
        })
        .collect();
    chunks.sort_by_key(|chunk| *chunk.time_range().start());
    let mut encoded = Vec::new();
    let mut pending = Vec::new();
    for chunk in chunks {
        let range = chunk.time_range();
        let chunk_mint = mint.max(chunk.min_valid_time());
        let inside = *range.start() >= chunk_mint && i128::from(*range.end()) < maxt;
        let touched = tombstones
            .iter()
            .any(|t| t.start() <= range.end() && t.end() >= range.start());
        let payload = chunk.encoded()?;
        if inside && !touched && pending.is_empty() {
            encoded.push((
                *range.start(),
                *range.end(),
                payload.encoding(),
                payload.bytes().to_vec(),
            ));
            continue;
        }
        for sample in payload.samples()? {
            let sample = sample?;
            if sample.timestamp >= chunk_mint
                && i128::from(sample.timestamp) < maxt
                && !deleted(sample.timestamp)
            {
                pending.push(sample);
            }
        }
        encoded.extend(reencode(std::mem::take(&mut pending), encoding)?);
    }
    Ok((Arc::clone(&series.labels), encoded))
}

// Out-of-order samples in [start, end), merged across chunks with the first
// chunk in time order winning duplicate timestamps.
// The aligned starts of the block ranges that hold out-of-order samples, in
// order, each with the head positions of the series that have such samples
// in it, in head order. Go walks every range between the out-of-order
// minimum and maximum; the empty ones write no block, and near the i64
// limits sparse data can leave about 10^12 of them, so only these are
// compacted. Go also visits every head series for each range; here each
// block reads only the series it can contain.
fn out_of_order_windows(
    head: &crate::head::SeriesSet,
    width: i128,
) -> Result<BTreeMap<i128, Vec<usize>>> {
    let mut windows: BTreeMap<i128, Vec<usize>> = BTreeMap::new();
    let positions: Vec<usize> = (0..head.len()).collect();
    for batch in positions.chunks(crate::head::LAZY_BATCH) {
        // A lazy view builds a batch per lock.
        head.prefetch(batch);
        for &position in batch {
            let view = crate::HeadSeriesView {
                series: &head[position],
            };
            for chunk in view.chunks().filter(|chunk| chunk.is_out_of_order()) {
                for sample in chunk.encoded()?.samples()? {
                    let aligned = i128::from(sample?.timestamp).div_euclid(width) * width;
                    let series = windows.entry(aligned).or_default();
                    if series.last() != Some(&position) {
                        series.push(position);
                    }
                }
            }
        }
    }
    Ok(windows)
}

// The series at `positions`, in head order, prefetching a batch at a time.
fn out_of_order_block_series(
    head: &crate::head::SeriesSet,
    positions: &[usize],
    start: i64,
    end: i64,
    encoding: crate::FloatChunkEncoding,
    sink: SeriesSink<'_>,
) -> Result<()> {
    for batch in positions.chunks(crate::head::LAZY_BATCH) {
        head.prefetch(batch);
        for &position in batch {
            sink(out_of_order_block_chunks(
                &head[position],
                start,
                end,
                encoding,
            )?)?;
        }
    }
    Ok(())
}

// One series of `out_of_order_block_series`.
fn out_of_order_block_chunks(
    series: &crate::head::HeadSeries,
    start: i64,
    end: i64,
    encoding: crate::FloatChunkEncoding,
) -> Result<BlockSeries> {
    let view = crate::HeadSeriesView { series };
    let tombstones = view.tombstones();
    let mut chunks: Vec<_> = view
        .chunks()
        .filter(|chunk| chunk.is_out_of_order())
        .filter(|chunk| {
            let range = chunk.time_range();
            *range.end() >= start && *range.start() < end
        })
        .collect();
    chunks.sort_by_key(|chunk| *chunk.time_range().start());
    let mut samples = BTreeMap::new();
    for chunk in chunks {
        for sample in chunk.encoded()?.samples()? {
            let sample = sample?;
            let t = sample.timestamp;
            if t >= start && t < end && !tombstones.iter().any(|range| range.contains(&t)) {
                samples.entry(t).or_insert(sample);
            }
        }
    }
    Ok((
        Arc::clone(&series.labels),
        reencode(samples.into_values().collect(), encoding)?,
    ))
}

// The merged chunks of every series in `parents`, like Go's compacting
// chunk series merger: untouched chunks keep their bytes.
pub(super) fn merged_block_series(
    parents: &[Arc<Block>],
    encoding: crate::FloatChunkEncoding,
    sink: SeriesSink<'_>,
) -> Result<()> {
    let store = Store::from_shared(parents.to_vec())?;
    let query = store.querier(i64::MIN..i64::MAX)?;
    for series in query.select(&[])? {
        let series = series?;
        let labels: Arc<[(String, String)]> = series
            .labels()
            .iter()
            .map(|label| (label.name.to_owned(), label.value.to_owned()))
            .collect();
        let mut chunks = Vec::new();
        for chunk in series.chunks_with_float_encoding(encoding)? {
            let chunk = chunk?;
            chunks.push((
                chunk.min_time,
                chunk.max_time,
                chunk.chunk.encoding(),
                chunk.chunk.bytes().to_vec(),
            ));
        }
        sink((labels, chunks))?;
    }
    Ok(())
}

// Re-encode samples with Go's storage series policy.
fn reencode(
    samples: Vec<crate::Sample<crate::SampleValue>>,
    encoding: crate::FloatChunkEncoding,
) -> Result<BlockChunks> {
    if samples.is_empty() {
        return Ok(Vec::new());
    }
    let chunks = SeriesChunks::with_float_encoding(samples.into_iter().map(Ok), encoding)?;
    Ok(chunks
        .map(|chunk| {
            (
                chunk.min_time,
                chunk.max_time,
                chunk.chunk.encoding(),
                chunk.chunk.bytes().to_vec(),
            )
        })
        .collect())
}

#[cfg(test)]
mod crash_tests;

#[cfg(test)]
mod unlocked_tests;

#[cfg(test)]
mod churn_tests;

#[cfg(test)]
mod view_tests;

#[cfg(test)]
mod retention_tests;

#[cfg(test)]
mod failure_tests;

// It makes a directory read-only to fail a compaction.
#[cfg(all(test, unix))]
mod failed_tests;

#[cfg(test)]
mod hint_tests {
    use super::*;

    fn hinted_block(root: &Path, min: i64, max: i64, hint: Option<&str>) -> Result<Arc<Block>> {
        let chunk = crate::EncodedChunk::from_float_samples(
            crate::FloatChunkEncoding::Xor,
            [crate::Sample {
                timestamp: min,
                start_timestamp: None,
                value: 1.0,
            }],
        )?;
        let labels: Arc<[(String, String)]> = Arc::from([("__name__".to_owned(), "m".to_owned())]);
        let series = vec![(
            labels,
            vec![(min, min, chunk.encoding(), chunk.bytes().to_vec())],
        )];
        let symbols = std::collections::BTreeSet::from(["__name__".to_owned(), "m".to_owned()]);
        let path = write_block(
            root,
            min,
            max,
            crate::block_writer::DEFAULT_SEGMENT_SIZE,
            || &symbols,
            |sink| series.into_iter().try_for_each(sink),
            |_| {
                let mut compaction = BlockCompaction::default();
                if let Some(hint) = hint {
                    crate::block_writer::set_hint(&mut compaction, hint);
                }
                Ok(compaction)
            },
        )?
        .expect("non-empty block");
        Ok(Arc::new(Block::open(&path)?))
    }

    #[test]
    fn merged_compaction_preserves_stale_and_selected_series_hints() -> Result<()> {
        let root =
            std::env::temp_dir().join(format!("tsdb-rs-merged-hints-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root)?;

        let stale_a = hinted_block(&root, 0, 1000, Some("from-stale-series"))?;
        let stale_b = hinted_block(&root, 1000, 2000, Some("from-stale-series"))?;
        let merged_stale = merged_compaction(&[stale_a, stale_b]);
        assert!(merged_stale.from_stale_series());
        assert!(!merged_stale.from_selected_series());
        assert!(!merged_stale.from_out_of_order());

        let selected_a = hinted_block(&root, 2000, 3000, Some("from-selected-series"))?;
        let plain_b = hinted_block(&root, 3000, 4000, None)?;
        let merged_selected = merged_compaction(&[selected_a, plain_b]);
        assert!(merged_selected.from_selected_series());
        assert!(!merged_selected.from_stale_series());
        assert!(!merged_selected.from_out_of_order());

        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }
}

#[cfg(test)]
mod stale_tests {
    use super::*;
    use crate::compact::{CRASH_POINT, FAIL_POINT};
    use crate::histogram_common::STALE_NAN;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::time::{Duration, Instant};

    fn dir(name: &str) -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT.fetch_add(1, AtomicOrdering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-stale-unit-{name}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        path
    }

    fn opts(chunk_range: i64) -> DbOptions {
        DbOptions {
            auto_compaction: false,
            head_chunks_mmap_interval: None,
            min_block_duration_ms: chunk_range,
            max_block_duration_ms: chunk_range,
            retention_duration_ms: 0,
            ..DbOptions::default()
        }
    }

    #[test]
    fn should_auto_compact_stale_head_matches_go_rules() {
        let now = Instant::now();
        // Disabled or empty head never triggers.
        assert!(!should_auto_compact_stale_head(
            0.0, 10, 10, None, 1000, now
        ));
        assert!(!should_auto_compact_stale_head(0.5, 0, 0, None, 1000, now));
        // Ratio comparison.
        assert!(!should_auto_compact_stale_head(0.5, 1, 4, None, 1000, now));
        assert!(should_auto_compact_stale_head(0.5, 2, 4, None, 1000, now));
        assert!(should_auto_compact_stale_head(0.5, 3, 4, None, 1000, now));
        // Next regular head compaction within 10 minutes skips stale compaction:
        // chunk_range = 5 minutes, last compaction = now -> next estimated is
        // now + 5m < now + 10m -> skip.
        assert!(!should_auto_compact_stale_head(
            0.5,
            3,
            4,
            Some(now),
            5 * 60 * 1000,
            now,
        ));
        // chunk_range = 2 hours, last compaction = now -> next estimated is
        // now + 2h > now + 10m -> run!
        assert!(should_auto_compact_stale_head(
            0.5,
            3,
            4,
            Some(now),
            2 * 3_600_000,
            now,
        ));
    }

    #[test]
    fn late_stale_append_during_compact_stale_head_prevents_eviction() -> Result<()> {
        let path = dir("late-stale-append");
        let stale = f64::from_bits(STALE_NAN);
        let db = Db::open_with_options(&path, opts(1000))?;
        {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
            app.append(Some(r), &[("__name__", "s")], 200, stale)?;
            app.commit()?;
        }
        assert_eq!(db.view()?.head_reader().num_stale_series(), 1);

        // Inject a late stale-NaN append after blocks are written but before
        // eviction runs: live `is_stale()` is still true, so only the
        // fingerprint check prevents losing the t=300 sample.
        let db_hook = db.clone();
        let fired = Arc::new(AtomicBool::new(false));
        let fired_hook = Arc::clone(&fired);
        CRASH_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                if point == "stale head blocks written" && !fired_hook.swap(true, Ordering::SeqCst)
                {
                    let mut app = db_hook.appender();
                    app.append(None, &[("__name__", "s")], 300, stale).unwrap();
                    app.commit().unwrap();
                }
            }));
        });
        let result = db.compact_stale_head();
        CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
        result?;
        assert!(fired.load(Ordering::SeqCst));

        // The series must NOT have been evicted; all three timestamps survive.
        let view = db.view()?;
        assert_eq!(view.head_reader().num_series(), 1);
        assert_eq!(view.head_reader().num_stale_series(), 1);
        let querier = view.querier(0..1000)?;
        let mut ts = Vec::new();
        for series in querier.select(&[])? {
            for sample in series?.samples()? {
                ts.push(sample?.timestamp);
            }
        }
        assert_eq!(ts, vec![100, 200, 300]);
        drop(querier);
        drop((view, db));

        // Reopen must still see t=300 (no WAL tombstone was logged for it).
        let reopened = Tsdb::open(&path)?;
        let querier = reopened.querier(0..1000)?;
        let mut ts = Vec::new();
        for series in querier.select(&[])? {
            for sample in series?.samples()? {
                ts.push(sample?.timestamp);
            }
        }
        assert_eq!(ts, vec![100, 200, 300]);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    // Regression test for Issue #74 review finding: a concurrent fast-path
    // append (both with a cached ref hint and by label lookup) must not slip
    // between `evictable_stale_series` and `evict_series` and then be silently
    // dropped on commit as `SeriesNotFound`.
    #[test]
    fn fast_path_append_during_stale_eviction_does_not_lose_sample() -> Result<()> {
        for (use_ref_hint, pre_touched) in
            [(true, false), (false, false), (true, true), (false, true)]
        {
            let path = dir(&format!(
                "fast-path-stale-eviction-race-{use_ref_hint}-{pre_touched}"
            ));
            let stale = f64::from_bits(STALE_NAN);
            let db = Db::open_with_options(&path, opts(1000))?;
            let (s_ref, other_ref) = {
                let mut app = db.appender();
                let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
                app.append(Some(r), &[("__name__", "s")], 200, stale)?;
                let other = app.append(None, &[("__name__", "other")], 300, 1.0)?;
                app.commit()?;
                (r, other)
            };

            // Open an appender before compaction so its captured bounds are
            // already populated. When `pre_touched` is true, prime it on an
            // unrelated series first so `touched_head == true` and the append
            // to `s` exercises the gate-free `fast_no_gate` path fenced by
            // `fast_append_fenced`.
            let mut app = db.appender();
            if pre_touched {
                app.append(Some(other_ref), &[("__name__", "other")], 350, 1.0)?;
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let hint = use_ref_hint.then_some(s_ref);
            let writer = std::thread::spawn(move || -> Result<()> {
                rx.recv().expect("crash point fired");
                app.append(hint, &[("__name__", "s")], 250, 2.0)?;
                app.commit()
            });

            let fired = Arc::new(AtomicBool::new(false));
            let fired_hook = Arc::clone(&fired);
            CRASH_POINT.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move |point| {
                    if point == "stale head WAL tombstones logged"
                        && !fired_hook.swap(true, Ordering::SeqCst)
                    {
                        let _ = tx.send(());
                        // Give the writer thread time to attempt the fast-path
                        // append while compaction is between WAL tombstone
                        // write and `evict_series`.
                        std::thread::sleep(std::time::Duration::from_millis(30));
                    }
                }));
            });
            let result = db.compact_stale_head();
            CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
            result?;
            assert!(fired.load(Ordering::SeqCst));
            writer.join().expect("writer thread")?;

            let read_s = |tsdb: &Tsdb| -> Result<Vec<i64>> {
                let querier = tsdb.querier(0..1000)?;
                let mut ts = Vec::new();
                for series in querier.select(&[crate::Matcher::equal("__name__", "s")])? {
                    for sample in series?.samples()? {
                        ts.push(sample?.timestamp);
                    }
                }
                Ok(ts)
            };
            assert_eq!(
                read_s(&db.view()?)?,
                vec![100, 200, 250],
                "use_ref_hint={use_ref_hint} pre_touched={pre_touched}: sample at t=250 must not be lost in live view"
            );
            db.close()?;
            assert_eq!(
                read_s(&Tsdb::open(&path)?)?,
                vec![100, 200, 250],
                "use_ref_hint={use_ref_hint} pre_touched={pre_touched}: sample at t=250 must survive reopen"
            );
            let _ = std::fs::remove_dir_all(&path);
        }
        Ok(())
    }

    #[test]
    fn pending_appender_prevents_stale_series_eviction() -> Result<()> {
        let path = dir("pending-appender");
        let stale = f64::from_bits(STALE_NAN);
        let db = Db::open_with_options(&path, opts(1000))?;
        let r = {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
            app.append(Some(r), &[("__name__", "s")], 200, stale)?;
            app.commit()?;
            r
        };

        // Open an appender that appends a new sample to `s` but has not
        // committed yet. Repeated stale compactions must neither evict `s` nor
        // write duplicate blocks while the pending appender stays open.
        let mut pending = db.appender();
        pending.append(Some(r), &[("__name__", "s")], 300, 2.0)?;

        for _ in 0..3 {
            db.compact_stale_head()?;
        }
        assert!(
            db.store()?.blocks().is_empty(),
            "series with pending appender must not produce duplicate stale blocks"
        );
        assert_eq!(
            db.view()?.head_reader().num_series(),
            1,
            "series with pending appender must not be evicted"
        );
        pending.commit()?;

        let view = db.view()?;
        let querier = view.querier(0..1000)?;
        let mut ts = Vec::new();
        for series in querier.select(&[])? {
            for sample in series?.samples()? {
                ts.push(sample?.timestamp);
            }
        }
        assert_eq!(ts, vec![100, 200, 300]);
        drop(querier);
        drop((view, db));
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn evicted_stale_series_sets_wal_expiry_and_stays_in_checkpoint() -> Result<()> {
        let path = dir("wal-expiry-checkpoint");
        let stale = f64::from_bits(STALE_NAN);
        let db = Db::open_with_options(&path, opts(1000))?;
        let sel_ref = {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "selected")], 100, 1.0)?;
            app.append(Some(r), &[("__name__", "selected")], 200, stale)?;
            app.commit()?;
            r.get()
        };

        db.compact_stale_head()?;
        let expiry = db.inner.head.wal_expiry(sel_ref);
        assert_eq!(expiry, Some(200));

        // Force WAL segments until a checkpoint is written at mint=150 (<= 200).
        let wal_dir = path.join("wal");
        for _ in 0..5 {
            db.truncate_wal(150)?;
            if crate::last_wal_checkpoint(&wal_dir)?.is_some() {
                break;
            }
        }
        let cp = crate::last_wal_checkpoint(&wal_dir)?.expect("checkpoint written");
        let reader = crate::WalReader::new(crate::WalSegmentsReader::open(&cp.path)?);
        let mut found_series = false;
        let mut found_tombstone = false;
        for raw in reader {
            match crate::decode_record(&raw?)? {
                crate::WalRecord::Series(list) if list.iter().any(|s| s.reference == sel_ref) => {
                    found_series = true;
                }
                crate::WalRecord::Tombstones(list)
                    if list.iter().any(|s| {
                        s.reference == sel_ref && s.min_time == i64::MIN && s.max_time == i64::MAX
                    }) =>
                {
                    found_tombstone = true;
                }
                _ => {}
            }
        }
        assert!(
            found_series,
            "evicted stale series record must remain in checkpoint while mint <= wal_expiry"
        );
        assert!(
            found_tombstone,
            "full-range tombstone for evicted stale series must remain in checkpoint"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn write_failure_discards_partial_stale_blocks_and_keeps_head() -> Result<()> {
        let path = dir("write-failure");
        let stale = f64::from_bits(STALE_NAN);
        let db = Db::open_with_options(&path, opts(1000))?;
        {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
            app.append(Some(r), &[("__name__", "s")], 1200, stale)?;
            app.commit()?;
        }

        // Let the first slice succeed and fail the second slice write.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = Arc::clone(&calls);
        FAIL_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                point == "write stale head block"
                    && calls_hook.fetch_add(1, AtomicOrdering::SeqCst) == 1
            }));
        });
        let err = db.compact_stale_head();
        FAIL_POINT.with(|slot| *slot.borrow_mut() = None);
        assert!(err.is_err(), "injected block write failure must propagate");

        // No blocks published or left on disk; series stays in head.
        assert!(db.store()?.blocks().is_empty());
        assert_eq!(db.view()?.head_reader().num_series(), 1);
        assert_eq!(db.view()?.head_reader().num_stale_series(), 1);
        drop(db);
        let reopened = Tsdb::open(&path)?;
        assert!(reopened.store().blocks().is_empty());
        assert_eq!(reopened.head_reader().num_series(), 1);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn regular_head_compaction_records_last_head_compaction_time() -> Result<()> {
        let path = dir("last-head-compaction");
        let db = Db::open_with_options(&path, opts(1000))?;
        assert!(
            db.inner
                .compacting
                .lock()
                .unwrap()
                .last_head_compaction
                .is_none()
        );
        {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "s")], 0, 1.0)?;
            app.append(Some(r), &[("__name__", "s")], 2000, 2.0)?;
            app.commit()?;
        }
        db.compact()?;
        let recorded = db.inner.compacting.lock().unwrap().last_head_compaction;
        assert!(
            recorded.is_some_and(|t| t.elapsed() < Duration::from_secs(10)),
            "regular head compaction must record last_head_compaction"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn restart_preserves_wal_expiry_and_exemplar_across_checkpoint() -> Result<()> {
        let path = dir("restart-wal-expiry-exemplar");
        let stale = f64::from_bits(STALE_NAN);
        let mut db_opts = opts(1000);
        db_opts.replay.max_exemplars = 100;
        let sel_ref = {
            let db = Db::open_with_options(&path, db_opts.clone())?;
            let r = {
                let mut app = db.appender();
                let r = app.append(None, &[("__name__", "stale_ex")], 1200, stale)?;
                app.append_exemplar(
                    Some(r),
                    &[("__name__", "stale_ex")],
                    crate::Exemplar {
                        labels: vec![("trace_id".into(), "abc".into())],
                        value: 1.0,
                        timestamp: 1200,
                        has_timestamp: true,
                    },
                )?;
                app.commit()?;
                r.get()
            };
            db.compact_stale_head()?;
            assert_eq!(db.inner.head.wal_expiry(r), Some(1200));
            drop(db);
            r
        };

        // Reopen, verify wal_expiry was rebuilt from WAL replay, and force a
        // checkpoint at mint=1000 (<= 1200).
        {
            let db = Db::open_with_options(&path, db_opts.clone())?;
            assert_eq!(
                db.inner.head.wal_expiry(sel_ref),
                Some(1200),
                "reopen must rebuild wal_expiry for full-range tombstoned series"
            );
            let wal_dir = path.join("wal");
            for _ in 0..5 {
                db.truncate_wal(1000)?;
                if crate::last_wal_checkpoint(&wal_dir)?.is_some() {
                    break;
                }
            }
            assert!(crate::last_wal_checkpoint(&wal_dir)?.is_some());
            drop(db);
        }

        // Next reopen must retain the exemplar and have zero unknown-series samples.
        let reopened = Tsdb::open_with_options(&path, db_opts.replay)?;
        assert_eq!(reopened.head_reader().num_series(), 0);
        assert_eq!(reopened.replay_stats().unknown_series_samples, 0);
        let eq = reopened.exemplar_querier(0..2000)?;
        let results: Vec<_> = eq
            .select(&[&[crate::Matcher::equal("__name__", "stale_ex")]])?
            .collect::<Result<_>>()?;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].exemplars().len(), 1);
        assert_eq!(results[0].exemplars()[0].timestamp, 1200);
        drop(eq);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn restart_with_shutdown_snapshot_preserves_wal_expiry_and_exemplar_across_checkpoint()
    -> Result<()> {
        let stale = f64::from_bits(STALE_NAN);
        for with_startup_snapshot in [false, true] {
            let path = dir(&format!(
                "restart-snapshot-wal-expiry-{with_startup_snapshot}"
            ));
            let mut db_opts = opts(1000);
            db_opts.replay.max_exemplars = 100;
            db_opts.enable_memory_snapshot_on_shutdown = true;

            if with_startup_snapshot {
                // Session 0: produce an older startup chunk snapshot whose WAL
                // cutoff precedes the stale series and its tombstone.
                let db = Db::open_with_options(&path, db_opts.clone())?;
                {
                    let mut app = db.appender();
                    app.append(None, &[("__name__", "seed")], 1100, 1.0)?;
                    app.commit()?;
                }
                db.close()?;
            }

            // Session 1: create stale series with exemplar at 1200 plus a live
            // series with a strictly higher reference so `last_series_id ==
            // max_live_ref`, compact stale head, and close cleanly.
            let sel_ref = {
                let db = Db::open_with_options(&path, db_opts.clone())?;
                if with_startup_snapshot {
                    assert_eq!(
                        db.view()?
                            .replay_stats()
                            .chunk_snapshot
                            .as_ref()
                            .map(|s| s.status),
                        Some(crate::ChunkSnapshotStatus::Loaded)
                    );
                }
                let r = {
                    let mut app = db.appender();
                    let r = app.append(None, &[("__name__", "stale_ex")], 1200, stale)?;
                    app.append_exemplar(
                        Some(r),
                        &[("__name__", "stale_ex")],
                        crate::Exemplar {
                            labels: vec![("trace_id".into(), "snap".into())],
                            value: 1.0,
                            timestamp: 1200,
                            has_timestamp: true,
                        },
                    )?;
                    let live = app.append(None, &[("__name__", "live_higher")], 1200, 2.0)?;
                    assert!(live.get() > r.get());
                    app.commit()?;
                    r.get()
                };
                db.compact_stale_head()?;
                assert_eq!(db.inner.head.wal_expiry(r), Some(1200));
                db.close()?;
                r
            };

            // Session 2: reopen with shutdown snapshots enabled, verify
            // `wal_expiry` survived, checkpoint at mint=1000 (<= 1200), close.
            {
                let db = Db::open_with_options(&path, db_opts.clone())?;
                assert_eq!(
                    db.inner.head.wal_expiry(sel_ref),
                    Some(1200),
                    "reopen with shutdown snapshots enabled must preserve wal_expiry (with_startup_snapshot={with_startup_snapshot})"
                );
                let wal_dir = path.join("wal");
                for _ in 0..5 {
                    db.truncate_wal(1000)?;
                    if crate::last_wal_checkpoint(&wal_dir)?.is_some() {
                        break;
                    }
                }
                assert!(crate::last_wal_checkpoint(&wal_dir)?.is_some());
                db.close()?;
            }

            // Session 3: reopen both with and without snapshots enabled; the
            // exemplar must survive and there must be zero unknown-series samples.
            let expected_live = if with_startup_snapshot { 2 } else { 1 };
            for enable_snapshot in [false, true] {
                let mut ro_opts = db_opts.replay.clone();
                ro_opts.enable_memory_snapshot_on_shutdown = enable_snapshot;
                let reopened = Tsdb::open_with_options(&path, ro_opts)?;
                assert_eq!(reopened.head_reader().num_series(), expected_live);
                assert_eq!(reopened.replay_stats().unknown_series_samples, 0);
                let eq = reopened.exemplar_querier(0..2000)?;
                let results: Vec<_> = eq
                    .select(&[&[crate::Matcher::equal("__name__", "stale_ex")]])?
                    .collect::<Result<_>>()?;
                assert_eq!(results.len(), 1);
                assert_eq!(results[0].exemplars().len(), 1);
                assert_eq!(results[0].exemplars()[0].timestamp, 1200);
                drop(eq);
                drop(reopened);
            }
            let _ = std::fs::remove_dir_all(&path);
        }
        Ok(())
    }

    #[test]
    fn stale_tombstones_batch_within_max_record_bytes_and_reject_unrepresentable() -> Result<()> {
        let stale = f64::from_bits(STALE_NAN);

        // 1) max_record_bytes = 32 fits one 29-byte full-range tombstone per
        //    record, not two (57 bytes). Two stale series must batch into
        //    separate WAL records so both Db and Tsdb reopen cleanly.
        {
            let path = dir("tombstone-batch-32");
            let mut db_opts = opts(1000);
            db_opts.replay.max_record_bytes = 32;
            let db = Db::open_with_options(&path, db_opts.clone())?;
            for name in ["a", "b"] {
                let mut app = db.appender();
                app.append(None, &[("__name__", name)], 100, stale)?;
                app.commit()?;
            }
            db.compact_stale_head()?;
            assert_eq!(db.view()?.head_reader().num_series(), 0);
            assert_eq!(db.store()?.blocks().len(), 1);
            drop(db);

            let ro = Tsdb::open_with_options(&path, db_opts.replay.clone())?;
            assert_eq!(ro.head_reader().num_series(), 0);
            assert_eq!(ro.store().blocks().len(), 1);
            drop(ro);

            let rw = Db::open_with_options(&path, db_opts)?;
            assert_eq!(rw.view()?.head_reader().num_series(), 0);
            drop(rw);
            let _ = std::fs::remove_dir_all(&path);
        }

        // 2) max_record_bytes = 20 cannot represent even a single full-range
        //    tombstone (29 bytes): compact_stale_head must fail BEFORE writing
        //    or publishing any block.
        {
            let path = dir("tombstone-unrepresentable-20");
            let db = Db::open_with_options(&path, opts(1000))?;
            {
                let mut app = db.appender();
                app.append(None, &[("__name__", "a")], 100, stale)?;
                app.commit()?;
            }
            drop(db);

            let mut small = opts(1000);
            small.replay.max_record_bytes = 20;
            // Reopen with larger cap to simulate a live head whose cap is too
            // small for a 29-byte tombstone: test directly via options override.
            let db = Db::open_with_options(&path, opts(1000))?;
            db.inner
                .head
                .set_max_record_bytes_for_test(small.replay.max_record_bytes);
            let err = db
                .compact_stale_head()
                .expect_err("unrepresentable tombstone record must fail");
            assert!(
                matches!(err.kind(), ErrorKind::LimitExceeded { .. }),
                "expected LimitExceeded, got {:?}",
                err.kind()
            );
            assert!(
                db.store()?.blocks().is_empty(),
                "no block may be published when tombstone record cannot fit"
            );
            assert_eq!(db.view()?.head_reader().num_series(), 1);
            drop(db);
            let reopened = Tsdb::open(&path)?;
            assert!(reopened.store().blocks().is_empty());
            assert_eq!(reopened.head_reader().num_series(), 1);
            let _ = std::fs::remove_dir_all(&path);
        }
        Ok(())
    }

    #[test]
    fn stale_sample_at_i64_max_is_rejected_before_publishing_blocks() -> Result<()> {
        let stale = f64::from_bits(STALE_NAN);
        for chunk_range in [1, 1000] {
            let path = dir(&format!("stale-i64-max-{chunk_range}"));
            let db = Db::open_with_options(&path, opts(chunk_range))?;
            {
                let mut app = db.appender();
                app.append(None, &[("__name__", "at_max")], i64::MAX, stale)?;
                app.commit()?;
            }
            let err = db
                .compact_stale_head()
                .expect_err("sample at i64::MAX cannot fit half-open block range");
            assert!(
                matches!(err.kind(), ErrorKind::InvalidData(_)),
                "expected InvalidData, got {:?}",
                err.kind()
            );
            assert!(
                db.store()?.blocks().is_empty(),
                "no block may be published for unrepresentable i64::MAX sample"
            );
            assert_eq!(db.view()?.head_reader().num_series(), 1);
            drop(db);

            let reopened = Tsdb::open(&path)?;
            assert!(reopened.store().blocks().is_empty());
            assert_eq!(reopened.head_reader().num_series(), 1);
            let _ = std::fs::remove_dir_all(&path);
        }
        Ok(())
    }

    #[test]
    fn unrelated_idle_appender_does_not_block_stale_eviction() -> Result<()> {
        let path = dir("idle-appender");
        let stale = f64::from_bits(STALE_NAN);
        let db = Db::open_with_options(&path, opts(1000))?;

        // Open an idle appender BEFORE committing the stale series.
        let _idle = db.appender();
        {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "s")], 100, 1.0)?;
            app.append(Some(r), &[("__name__", "s")], 200, stale)?;
            app.commit()?;
        }

        // Calling compact_stale_head three times must write exactly 1 block
        // and evict the series on the very first call.
        for _ in 0..3 {
            db.compact_stale_head()?;
        }
        assert_eq!(db.view()?.head_reader().num_series(), 0);
        assert_eq!(db.view()?.head_reader().num_stale_series(), 0);
        assert_eq!(db.store()?.blocks().len(), 1);
        drop((_idle, db));
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn stale_compaction_does_not_resurrect_samples_below_chunk_min_valid_time() -> Result<()> {
        let root = dir("stale-min-valid-time");
        let primary = root.join("primary");
        let other = root.join("other");
        let snapshot = root.join("snapshot");
        let stale = f64::from_bits(STALE_NAN);

        // Write a stale series whose persisted head chunk spans [100, 800] and
        // whose newer chunk holds the stale marker at 1200.
        {
            let db = Db::open_with_options(&primary, opts(1000))?;
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "stale")], 100, 1.0)?;
            app.append(Some(r), &[("__name__", "stale")], 800, 2.0)?;
            app.append(Some(r), &[("__name__", "stale")], 1200, stale)?;
            app.commit()?;
            drop(db);
        }
        // Build an external in-order block with max_time = 500 so reopening
        // `primary` sets `min_valid_time = 500` on the loaded [100, 800] chunk.
        {
            let db = Db::open_with_options(&other, opts(1000))?;
            let mut app = db.appender();
            app.append(None, &[("__name__", "other")], 499, 1.0)?;
            app.commit()?;
            db.snapshot(&snapshot, true)?;
        }
        let blocks = Store::open(&snapshot)?;
        let from = blocks.blocks()[0].path().to_path_buf();
        let to = primary.join(from.file_name().unwrap());
        drop(blocks);
        std::fs::rename(from, to)?;

        fn stale_timestamps(tsdb: &Tsdb, range: std::ops::Range<i64>) -> Result<Vec<i64>> {
            let q = tsdb.querier(range)?;
            let mut out = Vec::new();
            for s in q.select(&[crate::Matcher::equal("__name__", "stale")])? {
                for p in s?.samples()? {
                    out.push(p?.timestamp);
                }
            }
            Ok(out)
        }

        let db = Db::open_with_options(&primary, opts(1000))?;
        let before = db.view()?;
        assert_eq!(before.replay_stats().min_valid_time, 500);
        assert_eq!(before.head_reader().num_stale_series(), 1);
        assert_eq!(stale_timestamps(&before, 0..500)?, Vec::<i64>::new());
        assert_eq!(stale_timestamps(&before, 500..2000)?, vec![800, 1200]);
        drop(before);

        db.compact_stale_head()?;
        let after = db.view()?;
        assert_eq!(after.head_reader().num_series(), 0);
        assert_eq!(
            stale_timestamps(&after, 0..500)?,
            Vec::<i64>::new(),
            "stale compaction must not resurrect samples below chunk min_valid_time"
        );
        assert_eq!(stale_timestamps(&after, 0..2000)?, vec![800, 1200]);
        drop((after, db));

        let reopened = Tsdb::open(&primary)?;
        assert_eq!(stale_timestamps(&reopened, 0..500)?, Vec::<i64>::new());
        assert_eq!(stale_timestamps(&reopened, 0..2000)?, vec![800, 1200]);
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }
}
