//! Deletion for [`Db`], following Go's `DB.Delete` and `DB.CleanTombstones`.

use super::compaction::{merged_block_series, write_block};
use super::*;
use crate::block_writer::{meta_json, replace_file, set_hint};
use crate::{Block, BlockCompaction, BlockDesc, Matcher};
use std::collections::BTreeMap;
use std::ops::RangeInclusive;

// Hints Go's `LeveledCompactor.Write` copies from the block it rewrites.
const INHERITED_HINTS: [&str; 3] = [
    "from-out-of-order",
    "from-selected-series",
    "from-stale-series",
];

impl Db {
    /// Delete the samples in `range` of every series matching `matchers`, like
    /// Go `DB.Delete`.
    ///
    /// Each block overlapping the range gets tombstones for its matching
    /// series that have a chunk in the range, clamped to the series' chunks;
    /// its `tombstones` file and then `meta.json` are replaced atomically, one
    /// block at a time, as in Go. When the range overlaps the head, a WAL
    /// tombstone record is logged for every matching series with in-order
    /// samples, clamped to the head and to the series, and then applied. Like
    /// Go, a series whose clamped head range is reversed still gets that
    /// interval, and matchers follow Go's `PostingsForMatchers`: no matchers
    /// delete nothing.
    ///
    /// Views created afterwards no longer see the samples; existing views
    /// keep them, also for the head, which Go's open queriers do not.
    /// Compaction drops deleted samples, and [`Self::clean_tombstones`]
    /// rewrites blocks without them.
    ///
    /// Waits for a running compaction, like Go. When some blocks fail, the
    /// others and the head are still updated and the first error is returned.
    /// Unlike Go, a range that ends before it starts is rejected.
    ///
    /// Known limitation, as in Go: out-of-order samples already compacted
    /// into a block but still m-mapped in `chunks_head` come back into the
    /// head when the directory is reopened, so their deletion does not
    /// survive a reopen (#111).
    pub fn delete(&self, range: RangeInclusive<i64>, matchers: &[Matcher]) -> Result<()> {
        let inner = &*self.inner;
        if inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        let (start, end) = range.into_inner();
        if start > end {
            return Err(ErrorKind::InvalidData("deletion range ends before it starts").into());
        }
        let _compacting = inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        let blocks: Vec<_> = {
            if inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if inner.is_failed() {
                return Err(inner.disabled_error());
            }
            let db_bounds = inner.db_bounds_read()?;
            db_bounds
                .store
                .blocks()
                .iter()
                .filter(|block| block.meta().min_time <= end && start < block.meta().max_time)
                .cloned()
                .collect()
        };
        // Go deletes from each block and the head concurrently and returns
        // the first error; the others still finish.
        let mut first_error = None;
        let mut rewritten = Vec::new();
        for block in blocks {
            match delete_in_block(&block, start, end, matchers) {
                Ok((new, error)) => {
                    rewritten.push((block, Arc::new(new)));
                    if let Some(error) = error {
                        first_error.get_or_insert(error);
                    }
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        inner.swap_blocks(rewritten);
        if inner.is_closed() {
            return Err(first_error.unwrap_or_else(|| ErrorKind::Closed.into()));
        }
        if inner.is_failed() {
            return Err(first_error.unwrap_or_else(|| inner.disabled_error()));
        }
        // Go `Head.OverlapsClosedInterval`; an empty head has MinTime
        // MaxInt64 and MaxTime MinInt64.
        let (head_min, head_max) = inner.head.time_range().unwrap_or((i64::MAX, i64::MIN));
        if head_min <= end && start <= head_max {
            // Hazard 8: run postings matching off `epoch_gate.write()` under
            // `epoch_gate.read()` first, then re-verify `(order_gen, vis_gen,
            // slot_epoch)` under `epoch_gate.write()` before logging & applying.
            let pre_matched = {
                let _gate = inner.epoch_gate_read()?;
                if inner.is_closed() {
                    return Err(first_error.unwrap_or_else(|| ErrorKind::Closed.into()));
                }
                inner.head.match_deletion_series(matchers)
            };
            let _gate = inner.epoch_gate_write()?;
            if inner.is_closed() {
                return Err(first_error.unwrap_or_else(|| ErrorKind::Closed.into()));
            }
            if inner.is_failed() {
                return Err(first_error.unwrap_or_else(|| inner.disabled_error()));
            }
            let (head_min, head_max) = inner.head.time_range().unwrap_or((i64::MAX, i64::MIN));
            if head_min <= end && start <= head_max {
                let stones_result = match pre_matched {
                    Ok((gens, matched)) if inner.head.deletion_generations() == gens => {
                        inner.head.deletion_stones_for_matched(start, end, &matched)
                    }
                    Ok(_) => inner.head.deletion_stones(start, end, matchers),
                    Err(error) => Err(error),
                };
                let result = stones_result.and_then(|stones| {
                    {
                        let mut wal = inner.wal_lock()?;
                        if wal.closed {
                            return Err(ErrorKind::Closed.into());
                        }
                        if let Err(error) = wal
                            .wal_mut()?
                            .log(&[crate::wal_encode::tombstones(&stones)])
                        {
                            inner.mark_failed();
                            return Err(error);
                        }
                    }
                    let result = inner.head.add_tombstones(&stones);
                    inner.record_failed(result.is_err());
                    result
                });
                if let Err(error) = result {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Rewrite every block that has tombstones without the deleted samples,
    /// like Go `DB.CleanTombstones`.
    ///
    /// Blocks are taken in the published order, by minimum time like Go's
    /// `DB.Blocks`. Each is written again as a new
    /// level-1 block whose parent is the old one, keeping Go's out-of-order,
    /// stale-series and selected-series hints, with chunks the tombstones do
    /// not touch copied as they are. The old block is then dropped, like
    /// Go's reload, and deleted once no view holds it; a block whose samples
    /// are all deleted is dropped without a replacement. Retention runs after
    /// each block, as Go's reload does. The head is not changed.
    ///
    /// Unlike Go, a block whose metadata ULID another directory shares is
    /// left as it is and reported as an error once the other blocks are
    /// clean: parents are named by ULID, so its replacement would retire
    /// both directories and drop the other one's samples.
    pub fn clean_tombstones(&self) -> Result<()> {
        let inner = &*self.inner;
        let _compacting = inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        // Whether blocks sharing a metadata ULID still have tombstones, from
        // the same store snapshot that found nothing else to clean.
        let mut shared_left;
        loop {
            let (block, encoding) = {
                if inner.is_closed() {
                    return Err(ErrorKind::Closed.into());
                }
                if inner.is_failed() {
                    return Err(inner.disabled_error());
                }
                let db_bounds = inner.db_bounds_read()?;
                let blocks = db_bounds.store.blocks();
                let mut tombstoned = blocks
                    .iter()
                    .filter(|block| block.tombstones().total() > 0)
                    .peekable();
                shared_left = tombstoned.peek().is_some();
                let block = tombstoned
                    .find(|block| {
                        let ulid = &block.meta().ulid;
                        blocks
                            .iter()
                            .all(|other| Arc::ptr_eq(other, block) || &other.meta().ulid != ulid)
                    })
                    .cloned();
                (block, db_bounds.float_encoding)
            };
            let Some(block) = block else {
                break;
            };
            let parents = [Arc::clone(&block)];
            let symbols: std::collections::BTreeSet<String> =
                block.index().symbols().map(str::to_owned).collect();
            let meta = block.meta();
            let child = write_block(
                &inner.root,
                meta.min_time,
                meta.max_time,
                inner.max_block_chunk_segment_size,
                || &symbols,
                |sink| merged_block_series(&parents, encoding, sink),
                |ulid| {
                    let mut compaction = BlockCompaction {
                        level: 1,
                        sources: vec![ulid.to_string()],
                        parents: vec![BlockDesc {
                            ulid: meta.ulid.clone(),
                            min_time: meta.min_time,
                            max_time: meta.max_time,
                        }],
                        ..BlockCompaction::default()
                    };
                    for hint in INHERITED_HINTS {
                        if meta.compaction.hints.iter().any(|h| h == hint) {
                            set_hint(&mut compaction, hint);
                        }
                    }
                    Ok(compaction)
                },
            )?;
            crate::compact::crash_point("clean tombstones block written");
            let children = match child {
                Some(path) => vec![Arc::new(Block::open(&path)?)],
                // Like Go, which marks it deletable and deletes it at once:
                // a view holding it must not bring it back on the next open.
                None => {
                    super::compaction::mark_deletable(&parents);
                    Vec::new()
                }
            };
            let fs_size = inner.probe_fs_size_for_reload()?;
            inner.reload(&parents, children, fs_size)?;
        }
        inner.sweep();
        if shared_left {
            return Err(ErrorKind::InvalidData(
                "tombstones not cleaned in a block whose metadata ULID another directory shares",
            )
            .into());
        }
        Ok(())
    }
}

// Go `Block.Delete`: tombstones for matching series with a chunk overlapping
// `[start, end]`, clamped to the series' first and last chunk, then the
// existing tombstones. Rewrites `tombstones`, then `meta.json`.
//
// Fails without changes when the tombstones file is not replaced. Once it
// is, even if the directory sync or `meta.json` then fails, the new block
// comes back with that error: like Go, which keeps the new tombstones in
// memory, the next delete must merge with what is on disk, not overwrite it.
fn delete_in_block(
    block: &Block,
    start: i64,
    end: i64,
    matchers: &[Matcher],
) -> Result<(Block, Option<crate::Error>)> {
    let index = block.index();
    let mut added = BTreeMap::new();
    for reference in index.postings_for_matchers(matchers)? {
        let reference = reference?;
        let series = index.series_by_ref(reference)?;
        let chunks = &series.chunks;
        if chunks
            .iter()
            .any(|chunk| chunk.min_time <= end && start <= chunk.max_time)
        {
            let first = chunks.first().map_or(start, |chunk| chunk.min_time);
            let last = chunks.last().map_or(end, |chunk| chunk.max_time);
            added.insert(reference.get(), start.max(first)..=end.min(last));
        }
    }
    // Keep the version on disk: a legacy metadata-v2 block is read with its
    // index header corrected in memory, and rewriting it as v1 would turn
    // that off. Loaded blocks always report version 1. Read it before any
    // write, so a failure here changes nothing.
    let disk_version = Block::read_discovery_meta(block.path())?.0.version;
    let tombstones = block.tombstones().with_added(&added);
    let mut meta = block.meta().clone();
    meta.version = 1;
    meta.stats.num_tombstones = tombstones.total();
    let file = tombstones.to_file();
    let tombstones_size = file.len() as u64;
    match replace_file(block.path(), "tombstones", &file) {
        Ok(()) => {}
        Err((false, error)) => return Err(error),
        // In place, though not synced: publish it, and leave `meta.json`.
        Err((true, error)) => {
            let new =
                block.with_tombstones(meta, block.meta_size(), tombstones, tombstones_size)?;
            return Ok((new, Some(error)));
        }
    }
    crate::compact::crash_point("block tombstones replaced");
    let mut disk_meta = meta.clone();
    disk_meta.version = disk_version;
    let json = meta_json(&disk_meta);
    let (meta_size, error) = match replace_file(block.path(), "meta.json", &json) {
        Ok(()) => (json.len() as u64, None),
        Err((true, error)) => (json.len() as u64, Some(error)),
        Err((false, error)) => (block.meta_size(), Some(error)),
    };
    let new = block.with_tombstones(meta, meta_size, tombstones, tombstones_size)?;
    Ok((new, error))
}

impl Inner {
    // Publish blocks rewritten in place. The replaced values stay with the
    // views that hold them; their directory now belongs to the new value.
    // Lock order: Rank 12a (`db_bounds.write()`) -> Rank 16 (`graveyard`).
    pub(super) fn swap_blocks(&self, swapped: Vec<(Arc<Block>, Arc<Block>)>) {
        if swapped.is_empty() {
            return;
        }
        let entries: Vec<_> = {
            let mut db_bounds = self
                .db_bounds
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let mut blocks = db_bounds.store.blocks().to_vec();
            let mut retired = Vec::new();
            for (old, new) in swapped {
                // Retention may have dropped the block meanwhile.
                if let Some(slot) = blocks.iter_mut().find(|block| Arc::ptr_eq(block, &old)) {
                    *slot = new;
                    retired.push(old);
                }
            }
            // The tombstones are on disk already: publishing must not fail, and
            // the store may hold directories sharing a metadata ULID. Skipped
            // directories are still on disk, so their warnings stay.
            db_bounds.store = Arc::new(Store::in_order(blocks).with_warnings_of(&db_bounds.store));
            retired
                .iter()
                .map(|block| Retired::new(block, false))
                .collect()
        };
        if let Ok(mut graveyard) = self.graveyard.retired.lock() {
            graveyard.extend(entries);
            // Without automatic compaction nothing may sweep for a while:
            // drop the values no view holds, whose directory stays.
            graveyard.retain(|retired| retired.delete || retired.block.strong_count() > 0);
        }
    }
}

#[cfg(test)]
mod tests;
