//! Compaction planning and retention, matching Go's `LeveledCompactor` and
//! `DB` deletion rules. These functions only choose blocks; the database
//! writes and deletes them.

use crate::BlockMeta;
use std::collections::BTreeSet;

#[cfg(test)]
pub(crate) type CrashHook = Box<dyn FnMut(&str)>;

#[cfg(test)]
thread_local! {
    // Called at every crash point of this thread's compactions.
    pub(crate) static CRASH_POINT: std::cell::RefCell<Option<CrashHook>> =
        const { std::cell::RefCell::new(None) };
}

/// A point between two on-disk steps of a compaction, where a crash leaves
/// what was written so far. Tests copy the directory here; otherwise a no-op.
#[inline]
pub(crate) fn crash_point(_name: &str) {
    #[cfg(test)]
    CRASH_POINT.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook(_name);
        }
    });
}

#[cfg(test)]
pub(crate) type FailHook = Box<dyn FnMut(&str) -> bool>;

#[cfg(test)]
thread_local! {
    // Asked at every fail point of this thread's compactions: true fails it.
    pub(crate) static FAIL_POINT: std::cell::RefCell<Option<FailHook>> =
        const { std::cell::RefCell::new(None) };
}

/// A compaction step that tests can make fail, to check what a failure
/// there leaves; otherwise always succeeds.
#[inline]
pub(crate) fn fail_point(_name: &str) -> crate::Result<()> {
    #[cfg(test)]
    {
        let fail =
            FAIL_POINT.with(|hook| hook.borrow_mut().as_mut().is_some_and(|hook| hook(_name)));
        if fail {
            return Err(std::io::Error::other(format!("injected failure: {_name}")).into());
        }
    }
    Ok(())
}

/// Go `ExponentialBlockRanges(min, steps, step)`.
pub(crate) fn exponential_ranges(min: i64, steps: usize, step: i64) -> Vec<i64> {
    let mut ranges = Vec::with_capacity(steps);
    let mut range = min;
    for _ in 0..steps {
        ranges.push(range);
        range = range.saturating_mul(step);
    }
    ranges
}

/// Go `DB.Open`'s ranges: ten exponential steps of three from the minimum
/// block duration, cut before the first one above the maximum. With Go's
/// default two-hour minimum and maximum, only the head range remains.
pub(crate) fn block_ranges(min: i64, max: i64) -> Vec<i64> {
    let max = max.max(min);
    let mut ranges = exponential_ranges(min, 10, 3);
    if let Some(position) = ranges.iter().position(|&range| range > max) {
        ranges.truncate(position);
    }
    ranges
}

/// Go `LeveledCompactor.plan`: indexes into `metas` of the blocks to compact
/// together, or empty. `metas` holds every block of the directory in directory
/// order. When `exclude` returns true for a block, planning stops at that block
/// (matching Go `LeveledCompactor.Plan`, `compact.go:270-279`).
pub(crate) fn plan(
    metas: &[&BlockMeta],
    ranges: &[i64],
    overlapping: bool,
    exclude: Option<&dyn Fn(&BlockMeta) -> bool>,
) -> Vec<usize> {
    let metas = match exclude {
        Some(exclude) => {
            let cut = metas
                .iter()
                .position(|meta| exclude(meta))
                .unwrap_or(metas.len());
            &metas[..cut]
        }
        None => metas,
    };
    let class = |meta: &BlockMeta| match () {
        _ if meta.compaction.from_stale_series() => 0,
        _ if meta.compaction.from_selected_series() => 1,
        _ => 2,
    };
    let classes: BTreeSet<_> = metas.iter().map(|meta| class(meta)).collect();
    if classes.len() > 1 {
        // Go prefers regular blocks, then stale-series, then selected-series.
        for wanted in [2, 0, 1] {
            let members: Vec<usize> = (0..metas.len())
                .filter(|&i| class(metas[i]) == wanted)
                .collect();
            let planned = plan_class(metas, members, ranges, overlapping);
            if !planned.is_empty() {
                return planned;
            }
        }
        return Vec::new();
    }
    plan_class(metas, (0..metas.len()).collect(), ranges, overlapping)
}

fn plan_class(
    metas: &[&BlockMeta],
    mut members: Vec<usize>,
    ranges: &[i64],
    overlapping: bool,
) -> Vec<usize> {
    if members.is_empty() {
        return Vec::new();
    }
    // Go's slices.SortFunc is not stable; equal minimum times keep the
    // directory order here, which Go does not promise either.
    members.sort_by_key(|&i| metas[i].min_time);
    if overlapping && members.len() >= 2 {
        let mut selected = Vec::new();
        let mut max = metas[members[0]].max_time;
        for window in 1..members.len() {
            let meta = metas[members[window]];
            if meta.min_time < max {
                if selected.is_empty() {
                    selected.push(members[window - 1]);
                }
                selected.push(members[window]);
            } else if !selected.is_empty() {
                break;
            }
            max = max.max(meta.max_time);
        }
        if !selected.is_empty() {
            return selected;
        }
    }
    // The newest block is never compacted the usual way, leaving a window for
    // piecewise backups, like Go.
    members.pop();
    let selected = select_dirs(metas, &members, ranges);
    if !selected.is_empty() {
        return selected;
    }
    // Blocks large enough with more than 5% tombstones, newest first.
    let middle = ranges[ranges.len() / 2];
    for &i in members.iter().rev() {
        let meta = metas[i];
        if meta.max_time.saturating_sub(meta.min_time) < middle {
            if meta.stats.num_tombstones > 0 && meta.stats.num_tombstones >= meta.stats.num_series {
                return vec![i];
            }
            break;
        }
        if meta.stats.num_tombstones as f64 / (meta.stats.num_series + 1) as f64 > 0.05 {
            return vec![i];
        }
    }
    Vec::new()
}

fn select_dirs(metas: &[&BlockMeta], members: &[usize], ranges: &[i64]) -> Vec<usize> {
    if ranges.len() < 2 || members.is_empty() {
        return Vec::new();
    }
    let high = metas[*members.last().expect("members")].min_time;
    for &range in &ranges[1..] {
        for part in split_by_range(metas, members, range) {
            if part.iter().any(|&i| metas[i].compaction.failed) {
                continue;
            }
            let min = metas[part[0]].min_time;
            let max = metas[*part.last().expect("part")].max_time;
            if (max.checked_sub(min) == Some(range) || max <= high) && part.len() > 1 {
                return part;
            }
        }
    }
    Vec::new()
}

// Go `splitByRange`: consecutive blocks within one aligned range of size `range`.
fn split_by_range(metas: &[&BlockMeta], members: &[usize], range: i64) -> Vec<Vec<usize>> {
    let mut parts = Vec::new();
    let mut i = 0;
    while i < members.len() {
        let meta = metas[members[i]];
        // Go's aligned bounds in i128: near the i64 limits they leave i64,
        // where Go's int64 arithmetic wraps.
        let (min, width) = (i128::from(meta.min_time), i128::from(range));
        let start = match meta.min_time >= 0 {
            true => width * (min / width),
            false => width * ((min - width + 1) / width),
        };
        let end = start + width;
        if i128::from(meta.max_time) > end {
            i += 1;
            continue;
        }
        let mut part = Vec::new();
        while i < members.len() && i128::from(metas[members[i]].max_time) <= end {
            part.push(members[i]);
            i += 1;
        }
        if !part.is_empty() {
            parts.push(part);
        }
    }
    parts
}

/// Go `deletableBlocks`: deletable markers, then time and size retention.
/// `metas` must be ordered newest first by maximum time. After a compaction,
/// [`crate::Store::reload`] passes every block on disk, so compacted parents
/// count towards the size as in Go; `Db::open` deliberately passes the blocks
/// left after deleting them. `sizes` are block sizes in bytes,
/// aligned with `metas`; `head_size` counts the WAL, WBL and head chunks.
/// Retention durations and sizes of zero disable that rule.
pub(crate) fn deletable(
    metas: &[&BlockMeta],
    sizes: &[u64],
    retention_ms: i64,
    max_bytes: i64,
    head_size: u64,
) -> BTreeSet<usize> {
    let mut deletable: BTreeSet<usize> = (0..metas.len())
        .filter(|&i| metas[i].compaction.deletable)
        .collect();
    if retention_ms > 0
        && let Some(newest) = metas.first()
    {
        for (i, meta) in metas.iter().enumerate().skip(1) {
            if newest.max_time.saturating_sub(meta.max_time) >= retention_ms {
                deletable.extend(i..metas.len());
                break;
            }
        }
    }
    if max_bytes > 0 {
        let mut total = head_size;
        for (i, &size) in sizes.iter().enumerate() {
            total = total.saturating_add(size);
            if total > max_bytes as u64 {
                deletable.extend(i..metas.len());
                break;
            }
        }
    }
    deletable
}

/// Go `Head.compactable`: the head spans more than one and a half chunk
/// ranges. Like Go, whose int64 span then wraps negative, a span beyond
/// `i64::MAX` is not compactable: compacting it would walk about 10^12 empty
/// block ranges, as the head minimum only moves to each block end. The
/// threshold is computed in i128.
pub(crate) fn compactable(min: i64, max: i64, chunk_range: i64) -> bool {
    max.checked_sub(min)
        .is_some_and(|span| i128::from(span) > i128::from(chunk_range / 2) * 3)
}

/// Go `rangeForTimestamp`: the end of the aligned range holding `t`,
/// saturated at `i64::MAX` where Go's arithmetic wraps.
pub(crate) fn range_end(t: i64, width: i64) -> i64 {
    ((t / width) * width).saturating_add(width)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BlockCompaction, BlockStats};

    fn meta(min: i64, max: i64) -> BlockMeta {
        BlockMeta {
            ulid: format!("{min:026}"),
            min_time: min,
            max_time: max,
            version: 1,
            stats: BlockStats::default(),
            compaction: BlockCompaction::default(),
        }
    }

    fn planned(blocks: &[BlockMeta], ranges: &[i64]) -> Vec<(i64, i64)> {
        let metas: Vec<_> = blocks.iter().collect();
        plan(&metas, ranges, true, None)
            .into_iter()
            .map(|i| (blocks[i].min_time, blocks[i].max_time))
            .collect()
    }

    // Cases from Go's TestLeveledCompactor_plan.
    #[test]
    fn plans_like_go_leveled_compactor() {
        let ranges = [20, 60, 180, 540, 1620];
        assert!(planned(&[meta(0, 20)], &ranges).is_empty());
        assert!(planned(&[meta(0, 20), meta(20, 40)], &ranges).is_empty());
        assert_eq!(
            planned(
                &[meta(0, 20), meta(20, 40), meta(40, 60), meta(60, 80)],
                &ranges
            ),
            [(0, 20), (20, 40), (40, 60)]
        );
        assert_eq!(
            planned(
                &[meta(0, 60), meta(60, 120), meta(120, 180), meta(180, 200)],
                &ranges
            ),
            [(0, 60), (60, 120), (120, 180)]
        );
        assert_eq!(
            planned(
                &[
                    meta(0, 20),
                    meta(20, 40),
                    meta(40, 60),
                    meta(60, 120),
                    meta(120, 180)
                ],
                &ranges
            ),
            [(0, 20), (20, 40), (40, 60)]
        );
        // Gaps are allowed inside a range once it is not the newest.
        assert_eq!(
            planned(&[meta(0, 20), meta(40, 60), meta(60, 80)], &ranges),
            [(0, 20), (40, 60)]
        );
        // Overlapping blocks are merged first.
        assert_eq!(
            planned(&[meta(0, 20), meta(19, 40), meta(40, 60)], &ranges),
            [(0, 20), (19, 40)]
        );
        // Failed compactions are skipped.
        let mut failed = vec![meta(0, 20), meta(20, 40), meta(40, 60), meta(60, 80)];
        failed[1].compaction.failed = true;
        assert!(planned(&failed, &ranges).is_empty());
        // Tombstones over 5% in a large block.
        let mut tombstoned = vec![meta(0, 540), meta(540, 560)];
        tombstoned[0].stats.num_series = 10;
        tombstoned[0].stats.num_tombstones = 3;
        assert_eq!(planned(&tombstoned, &ranges), [(0, 540)]);
    }

    #[test]
    fn retention_follows_go_ordering() {
        // Newest first, as Store::reload passes them.
        let blocks = [meta(30, 40), meta(20, 30), meta(10, 20), meta(0, 10)];
        let metas: Vec<_> = blocks.iter().collect();
        let sizes = [5, 5, 5, 5];
        assert_eq!(deletable(&metas, &sizes, 20, 0, 0), BTreeSet::from([2, 3]));
        assert_eq!(deletable(&metas, &sizes, 0, 12, 1), BTreeSet::from([2, 3]));
        assert!(deletable(&metas, &sizes, 0, 0, 0).is_empty());
        // Go's BeyondSizeRetention deletes from the first block that makes the
        // total exceed the limit; reaching it exactly keeps the block.
        assert_eq!(deletable(&metas, &sizes, 0, 11, 1), BTreeSet::from([2, 3]));
        assert_eq!(
            deletable(&metas, &sizes, 0, 10, 1),
            BTreeSet::from([1, 2, 3])
        );
        // Go's BeyondTimeRetention: a distance equal to the duration deletes.
        assert_eq!(deletable(&metas, &sizes, 30, 0, 0), BTreeSet::from([3]));
        assert_eq!(block_ranges(2, 2), [2]);
        assert_eq!(block_ranges(2, 6), [2, 6]);
        assert_eq!(block_ranges(2, 20), [2, 6, 18]);
        assert_eq!(block_ranges(4, 2), [4]);
        assert_eq!(range_end(5, 10), 10);
    }

    #[test]
    fn extreme_times_do_not_overflow() {
        assert_eq!(range_end(i64::MAX - 1, 10), i64::MAX);
        assert_eq!(range_end(i64::MIN, 10), i64::MIN + 18);
        assert!(!compactable(i64::MIN, i64::MAX, 10));
        assert!(compactable(i64::MIN, -1, 10));
        assert!(!compactable(0, i64::MAX, i64::MAX));
        assert!(compactable(0, 16, 10));
        assert!(!compactable(0, 15, 10));
        let blocks = [meta(i64::MIN, -1), meta(0, i64::MAX)];
        assert!(planned(&blocks, &[20, 60, 180]).is_empty());
        // Newest first: the distance between maximum times exceeds i64::MAX.
        let metas: Vec<_> = blocks.iter().rev().collect();
        assert_eq!(deletable(&metas, &[0, 0], 1, 0, 0), BTreeSet::from([1]));
        let mut part = vec![meta(i64::MIN, 0), meta(0, i64::MAX)];
        part.push(meta(i64::MAX - 1, i64::MAX));
        let _ = planned(&part, &[20, 60, 180]);
    }

    #[test]
    fn plan_stops_at_first_excluded_block() {
        let ranges = [20, 60, 180];
        let blocks = [
            meta(0, 20),
            meta(20, 40),
            meta(40, 60),
            meta(60, 80),
            meta(80, 100),
            meta(100, 120),
            meta(120, 140),
        ];
        let metas: Vec<_> = blocks.iter().collect();

        // Excluding the 5th block (80..100) keeps 0..80, which still plans
        // [0..20, 20..40, 40..60] (leaving 60..80 as the newest of the prefix).
        let planned_before: Vec<_> = plan(&metas, &ranges, true, Some(&|m| m.min_time == 80))
            .into_iter()
            .map(|i| (blocks[i].min_time, blocks[i].max_time))
            .collect();
        assert_eq!(planned_before, [(0, 20), (20, 40), (40, 60)]);

        // Excluding the 3rd block (40..60) stops planning at index 2: only
        // [0..20, 20..40] are visible, and after dropping the newest (20..40)
        // nothing can compact, even though [60..80, 80..100, 100..120, 120..140]
        // follow after the excluded block.
        assert!(plan(&metas, &ranges, true, Some(&|m| m.min_time == 40)).is_empty());

        // Excluding the first block stops immediately.
        assert!(plan(&metas, &ranges, true, Some(&|m| m.min_time == 0)).is_empty());
    }
}
