//! Writable databases: appenders, WAL/WBL durability and published read views.

mod compaction;
mod delete;
mod snapshot;

use crate::head::live::{
    AppenderTracker, Bounds, CommitDropKind, LiveHead, NUM_STRIPES, Placement, RefBuildHasher,
    SlotId, StripeCommitItem,
};
use crate::lock::DirectoryLock;
use crate::wal_writer::{DEFAULT_WAL_SEGMENT_SIZE, WalCompression, WalWriter};
use crate::{
    ErrorKind, FloatChunkEncoding, FloatHistogram, HeadSeriesRef, Histogram, ReplayOptions, Result,
    Sample, SampleValue, Span, Store, Tsdb, WalExemplar, WalMetadata, WalSample, WalSeries,
};
use std::{
    path::Path,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
};

/// Go's `MinBlockReloadInterval`: one second.
const MIN_BLOCK_RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// Go's `defaultBlockReloadInterval`: one minute.
const DEFAULT_BLOCK_RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
/// Go's `DefaultCompactionDelayMaxPercent`: 10%.
const DEFAULT_COMPACTION_DELAY_MAX_PERCENT: u8 = 10;
/// Go's 10-minute lookahead before the next estimated regular head compaction
/// (`db.go:1336`): automatic stale-series compaction is skipped when regular
/// head compaction is expected to start within this window.
const STALE_COMPACTION_SOON_WINDOW: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// Go's `DB.run` automatic stale-series compaction check (`db.go:1328-1342`).
pub(super) fn should_auto_compact_stale_head(
    threshold: f64,
    num_stale: u64,
    num_series: u64,
    last_head_compaction: Option<std::time::Instant>,
    chunk_range_ms: i64,
    now: std::time::Instant,
) -> bool {
    if !threshold.is_finite() || threshold <= 0.0 || num_series == 0 {
        return false;
    }
    let ratio = num_stale as f64 / num_series as f64;
    if ratio < threshold {
        return false;
    }
    if let Some(last) = last_head_compaction {
        let interval = std::time::Duration::from_millis(chunk_range_ms.max(0) as u64);
        if let (Some(next_estimated), Some(horizon)) = (
            last.checked_add(interval),
            now.checked_add(STALE_COMPACTION_SOON_WINDOW),
        ) && horizon > next_estimated
        {
            return false;
        }
    }
    true
}

fn resolve_block_reload_interval(interval: Option<std::time::Duration>) -> std::time::Duration {
    interval.map_or(DEFAULT_BLOCK_RELOAD_INTERVAL, |interval| {
        interval.max(MIN_BLOCK_RELOAD_INTERVAL)
    })
}

/// Go's `DB.generateCompactionDelay`: random duration in
/// `[0, chunk_range_ms * max_percent / 100)` milliseconds.
fn generate_compaction_delay(chunk_range_ms: i64, max_percent: u8) -> std::time::Duration {
    let max_ms = (i128::from(chunk_range_ms) * i128::from(max_percent) / 100)
        .clamp(0, i128::from(u64::MAX)) as u64;
    if max_ms == 0 {
        return std::time::Duration::ZERO;
    }
    std::time::Duration::from_millis(crate::ulid::random_u64() % max_ms)
}

/// Callback filtering blocks out of compaction planning, like Go
/// `BlockExcludeFilterFunc`.
pub type BlockCompactionExcludeFn = Arc<dyn Fn(&crate::BlockMeta) -> bool + Send + Sync>;

/// Callback selecting block ULIDs to delete during block reload, like Go
/// `BlocksToDeleteFunc`.
pub type BlocksToDeleteFn = Arc<dyn Fn(&[Arc<crate::Block>]) -> Vec<String> + Send + Sync>;

/// Callback returning the total filesystem size in bytes for a path, or `0`
/// if unavailable, like Go `FsSizeFunc`.
pub type FsSizeFn = Arc<dyn Fn(&Path) -> u64 + Send + Sync>;

/// Percentage-based byte retention limit from `retention_max_percentage` and a
/// probed filesystem size in bytes, or `None` when disabled or unavailable
/// (`disk_size` is `None` or `0`), in which case callers fall back to `max_bytes`.
pub(super) fn percentage_bytes(
    retention_max_percentage: Option<f64>,
    disk_size: Option<u64>,
) -> Option<i64> {
    if let Some(pct) = retention_max_percentage
        && pct > 0.0
        && let Some(disk_size) = disk_size
        && disk_size > 0
    {
        let computed = (disk_size as f64) * pct / 100.0;
        return Some(if computed >= i64::MAX as f64 {
            i64::MAX
        } else {
            computed as i64
        });
    }
    None
}

/// Percentage-based byte retention limit from `retention_max_percentage` and
/// `fs_size`, or `None` when disabled or when `fs_size` returns `0` (in which
/// case callers fall back to `max_bytes`).
pub(super) fn percentage_max_bytes(
    retention_max_percentage: Option<f64>,
    fs_size: Option<&FsSizeFn>,
    root: &Path,
) -> Option<i64> {
    if let Some(pct) = retention_max_percentage
        && pct > 0.0
        && let Some(fs_size) = fs_size
    {
        return percentage_bytes(Some(pct), Some(fs_size(root)));
    }
    None
}

fn validate_retention_max_percentage(pct: Option<f64>) -> Result<()> {
    if let Some(pct) = pct
        && (!pct.is_finite() || !(0.0..=100.0).contains(&pct))
    {
        return Err(
            ErrorKind::InvalidData("retention max percentage must be between 0 and 100").into(),
        );
    }
    Ok(())
}

/// Go's `BeyondSizeRetention` effective byte limit: when `retention_max_percentage`
/// is positive and `fs_size` returns a positive disk size, the percentage limit
/// prevails over `max_bytes`; otherwise it falls back to `max_bytes`.
pub(super) fn effective_max_bytes(
    max_bytes: i64,
    retention_max_percentage: Option<f64>,
    fs_size: Option<&FsSizeFn>,
    root: &Path,
) -> i64 {
    percentage_max_bytes(retention_max_percentage, fs_size, root).unwrap_or(max_bytes)
}

/// Options for [`Db::open`].
#[derive(Clone)]
pub struct DbOptions {
    /// Head reconstruction and chunk policies. Replay limits, cancellation and
    /// deadlines bound opening only, not later commits. As in Go, the exemplar
    /// out-of-order window is replaced by [`Self::out_of_order_time_window_ms`]
    /// and [`ReplayOptions::chunk_range_ms`] by [`Self::min_block_duration_ms`].
    /// Defaults to Go `DefaultOptions` chunks: XOR float chunks, like
    /// [`ReplayOptions::default`], and histogram chunks without start
    /// timestamps, unlike it. Also unlike it,
    /// [`ReplayOptions::max_record_bytes`] defaults to unlimited, like Go:
    /// commits do not split records, so a cap can make the next open refuse
    /// records this database wrote.
    pub replay: ReplayOptions,
    /// Accept samples up to this many milliseconds older than the head's newest
    /// in-order sample into out-of-order storage, like Go `OutOfOrderTimeWindow`.
    /// Zero, the default, disables out-of-order ingestion and the WBL.
    pub out_of_order_time_window_ms: i64,
    /// WAL and WBL segment size in bytes; at least one 32 KiB page. Defaults to 128 MiB.
    pub wal_segment_size: usize,
    /// Record compression for new WAL and WBL segments. Defaults to none, like Go.
    /// When [`WalCompression::Zstd`] is set with
    /// [`ReplayOptions::max_record_bytes`] below 128 KiB (the encoder's frame
    /// window), records are stored uncompressed so reopening with the same
    /// options succeeds.
    pub wal_compression: WalCompression,
    /// Skip creating and acquiring the directory `lock` file, like Go `NoLockfile`.
    /// Defaults to false.
    pub no_lockfile: bool,
    /// Maximum size in bytes of persisted block chunk segment files, like Go
    /// `MaxBlockChunkSegmentSize`. `None`, the default, uses 512 MiB. Values
    /// must be in `1..=u32::MAX` (chunk references encode 32-bit offsets).
    pub max_block_chunk_segment_size: Option<u64>,
    /// Write start timestamps with V2 sample records, like Go `EnableSTStorage`.
    /// Defaults to false, which drops them as Go does. Requires XOR2 float chunks.
    pub store_start_timestamps: bool,
    /// Before an in-order sample with a start timestamp earlier than it, best
    /// effort append a synthetic zero sample at that start timestamp, like Go
    /// `EnableSTAsZeroSample`. Defaults to false.
    pub enable_start_timestamp_zero_sample: bool,
    /// How often a background thread writes completed in-order head chunks to
    /// `chunks_head`, like the tick of Go's `DB.run`: whatever the commits
    /// carried, and also without [`Self::auto_compaction`]. Commits never
    /// write them, as in Go. Intervals under one second are raised to one
    /// second, like Go's `MinBlockReloadInterval`. Closing always writes them.
    /// `None` writes them only on close and [`Db::mmap_head_chunks`].
    /// Defaults to one minute.
    pub head_chunks_mmap_interval: Option<std::time::Duration>,
    /// How often the background compaction thread triggers compaction and block
    /// reload when [`Self::auto_compaction`] is enabled, like Go
    /// `BlockReloadInterval`. `None`, the default, uses one minute. `Some`
    /// values below one second are raised to one second, like Go's
    /// `MinBlockReloadInterval`.
    pub block_reload_interval: Option<std::time::Duration>,
    /// Shortest block range, Go `MinBlockDuration`, and the head chunk range.
    /// Must be positive. Defaults to two hours.
    pub min_block_duration_ms: i64,
    /// Longest block range compaction produces, Go `MaxBlockDuration`.
    /// Defaults to two hours: like Go's library defaults, blocks then stay at
    /// the head range and only overlapping blocks are merged.
    pub max_block_duration_ms: i64,
    /// Delete blocks this much older than the newest block, Go
    /// `RetentionDuration`. Zero disables time retention. Defaults to 15 days.
    pub retention_duration_ms: i64,
    /// Delete the oldest blocks while blocks, WAL, WBL and head chunks exceed
    /// this many bytes, Go `MaxBytes`. Zero, the default, disables it.
    pub max_bytes: i64,
    /// Maximum percentage (`0.0..=100.0`) of filesystem space to retain for
    /// blocks, WAL, WBL and head chunks, like Go `MaxPercentage`. `None` or
    /// `Some(0.0)` disables percentage retention. When set and [`Self::fs_size`]
    /// returns a positive size, this prevails over [`Self::max_bytes`]; when
    /// [`Self::fs_size`] is `None` or returns `0`, retention falls back to
    /// [`Self::max_bytes`], matching Go `BeyondSizeRetention`. Defaults to `None`.
    pub retention_max_percentage: Option<f64>,
    /// Filesystem size probe used by [`Self::retention_max_percentage`], like
    /// Go `FsSizeFunc`. Returns total filesystem bytes for the database
    /// directory, or `0` if unavailable. Defaults to `None` (treated as `0`,
    /// falling back to [`Self::max_bytes`]).
    pub fs_size: Option<FsSizeFn>,
    /// Compact overlapping blocks, Go `EnableOverlappingCompaction`. Defaults to true.
    pub enable_overlapping_compaction: bool,
    /// Compact in a background thread every [`Self::block_reload_interval`] and
    /// when the head becomes compactable, like Go's `DB.run`. Defaults to true;
    /// [`Db::compact`] also runs compaction on demand.
    pub auto_compaction: bool,
    /// Exclude blocks from leveled compaction planning, like Go
    /// `BlockCompactionExcludeFunc`. Planning walks blocks in directory order
    /// and stops at the first block for which this callback returns `true`.
    /// Must not call back into [`Db`] methods.
    pub block_compaction_exclude: Option<BlockCompactionExcludeFn>,
    /// Custom retention filter returning ULIDs of blocks to delete, like Go
    /// `BlocksToDelete`. Receives blocks in lexical directory-name order on
    /// both open and reload, matching Go `reloadBlocks`. When set, replaces
    /// default time and size retention; compacted parents and
    /// `deletable`-marked blocks are still removed. Must not call back into
    /// [`Db`] methods.
    pub blocks_to_delete: Option<BlocksToDeleteFn>,
    /// When `true`, assigns a random head compaction delay in
    /// `[0, min_block_duration_ms * compaction_delay_max_percent / 100)` ms on
    /// open, overriding [`Self::compaction_delay`], like Go
    /// `EnableDelayedCompaction`. Defaults to false.
    pub enable_delayed_compaction: bool,
    /// Delays head compaction after the head first becomes compactable, like Go
    /// `CompactionDelay`. Ignored when [`Self::enable_delayed_compaction`] is
    /// `true`. Defaults to zero (disabled).
    pub compaction_delay: std::time::Duration,
    /// Upper bound for the random delay when [`Self::enable_delayed_compaction`]
    /// is `true`, as a percentage (`0..=100`) of [`Self::min_block_duration_ms`],
    /// like Go `CompactionDelayMaxPercent`. Defaults to 10.
    pub compaction_delay_max_percent: u8,
    /// Load the newest `chunk_snapshot.N.M` directory on open and write a new
    /// one on clean shutdown, like Go `Options.EnableMemorySnapshotOnShutdown`.
    /// Defaults to false, as in Go.
    pub enable_memory_snapshot_on_shutdown: bool,
    /// Fraction (`0.0..=1.0`) of stale series in the head at or above which
    /// background compaction triggers [`Db::compact_stale_head`] on the
    /// [`Self::block_reload_interval`] tick (unless the next regular head
    /// compaction is estimated within 10 minutes), like Go
    /// `StaleSeriesCompactionThreshold`. Zero, the default, disables automatic
    /// stale-series compaction.
    pub stale_series_compaction_threshold: f64,
}

impl std::fmt::Debug for DbOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbOptions")
            .field("replay", &self.replay)
            .field(
                "out_of_order_time_window_ms",
                &self.out_of_order_time_window_ms,
            )
            .field("wal_segment_size", &self.wal_segment_size)
            .field("wal_compression", &self.wal_compression)
            .field("no_lockfile", &self.no_lockfile)
            .field(
                "max_block_chunk_segment_size",
                &self.max_block_chunk_segment_size,
            )
            .field("store_start_timestamps", &self.store_start_timestamps)
            .field(
                "enable_start_timestamp_zero_sample",
                &self.enable_start_timestamp_zero_sample,
            )
            .field("head_chunks_mmap_interval", &self.head_chunks_mmap_interval)
            .field("block_reload_interval", &self.block_reload_interval)
            .field("min_block_duration_ms", &self.min_block_duration_ms)
            .field("max_block_duration_ms", &self.max_block_duration_ms)
            .field("retention_duration_ms", &self.retention_duration_ms)
            .field("max_bytes", &self.max_bytes)
            .field("retention_max_percentage", &self.retention_max_percentage)
            .field("fs_size", &self.fs_size.as_ref().map(|_| "<fn>"))
            .field(
                "enable_overlapping_compaction",
                &self.enable_overlapping_compaction,
            )
            .field("auto_compaction", &self.auto_compaction)
            .field(
                "block_compaction_exclude",
                &self.block_compaction_exclude.as_ref().map(|_| "<fn>"),
            )
            .field(
                "blocks_to_delete",
                &self.blocks_to_delete.as_ref().map(|_| "<fn>"),
            )
            .field("enable_delayed_compaction", &self.enable_delayed_compaction)
            .field("compaction_delay", &self.compaction_delay)
            .field(
                "compaction_delay_max_percent",
                &self.compaction_delay_max_percent,
            )
            .field(
                "enable_memory_snapshot_on_shutdown",
                &self.enable_memory_snapshot_on_shutdown,
            )
            .field(
                "stale_series_compaction_threshold",
                &self.stale_series_compaction_threshold,
            )
            .finish()
    }
}

impl Default for DbOptions {
    fn default() -> Self {
        Self {
            replay: ReplayOptions {
                float_chunk_encoding: FloatChunkEncoding::Xor,
                store_histogram_start_timestamps: false,
                // Go's wlog.Reader has no record cap, and a commit logs all its
                // new series in one record: a cap could refuse what Db wrote.
                max_record_bytes: usize::MAX,
                ..ReplayOptions::default()
            },
            out_of_order_time_window_ms: 0,
            wal_segment_size: DEFAULT_WAL_SEGMENT_SIZE,
            wal_compression: WalCompression::None,
            no_lockfile: false,
            max_block_chunk_segment_size: None,
            store_start_timestamps: false,
            enable_start_timestamp_zero_sample: false,
            head_chunks_mmap_interval: Some(DEFAULT_BLOCK_RELOAD_INTERVAL),
            block_reload_interval: None,
            min_block_duration_ms: 2 * 3_600_000,
            max_block_duration_ms: 2 * 3_600_000,
            retention_duration_ms: 15 * 24 * 3_600_000,
            max_bytes: 0,
            retention_max_percentage: None,
            fs_size: None,
            enable_overlapping_compaction: true,
            auto_compaction: true,
            block_compaction_exclude: None,
            blocks_to_delete: None,
            enable_delayed_compaction: false,
            compaction_delay: std::time::Duration::ZERO,
            compaction_delay_max_percent: DEFAULT_COMPACTION_DELAY_MAX_PERCENT,
            enable_memory_snapshot_on_shutdown: false,
            stale_series_compaction_threshold: 0.0,
        }
    }
}

/// Runtime configuration updates for [`Db::apply_config`].
///
/// Fields set to `None` keep their current values.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DbConfig {
    /// Out-of-order ingestion time window in milliseconds, like Go
    /// `TSDBConfig.OutOfOrderTimeWindow`. Zero disables out-of-order
    /// ingestion. Negative values are rejected.
    pub out_of_order_time_window_ms: Option<i64>,
    /// Maximum retained head exemplars across all series, like Go
    /// `ExemplarsConfig.MaxExemplars`. Zero disables exemplar storage.
    pub max_exemplars: Option<usize>,
    /// Time-based block retention duration in milliseconds, like Go
    /// `Retention.Time`. Zero disables time retention. Negative values are
    /// rejected.
    pub retention_ms: Option<i64>,
    /// Size-based block retention limit in bytes, like Go `Retention.Size`.
    /// Zero disables the fixed byte-limit fallback (a positive
    /// [`Self::retention_max_percentage`] still applies when
    /// [`DbOptions::fs_size`] returns a positive size). Negative values are
    /// rejected.
    pub max_bytes: Option<i64>,
    /// Maximum percentage (`0.0..=100.0`) of filesystem space to retain for
    /// blocks, WAL, WBL and head chunks, like Go `Retention.Percentage`.
    /// `Some(0.0)` disables percentage retention (falling back to
    /// [`Self::max_bytes`]); `None` keeps the current value. When positive and
    /// [`DbOptions::fs_size`] returns a positive size, this prevails over
    /// `max_bytes`. Values outside `0.0..=100.0` or non-finite values are
    /// rejected.
    pub retention_max_percentage: Option<f64>,
    /// Encoding for future float chunks, like Go
    /// `TSDBConfig.ChunkEncoding.Floats`. Switching to classic XOR is
    /// rejected when [`DbOptions::store_start_timestamps`] is enabled.
    pub float_chunk_encoding: Option<FloatChunkEncoding>,
    /// Fraction (`0.0..=1.0`) of stale series in the head at or above which
    /// background compaction triggers [`Db::compact_stale_head`], like Go
    /// `TSDBConfig.StaleSeriesCompactionThreshold`. Zero disables automatic
    /// stale-series compaction. Values outside `0.0..=1.0` or non-finite
    /// values are rejected.
    pub stale_series_compaction_threshold: Option<f64>,
}

/// Metric metadata for [`Appender::update_metadata`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Metadata {
    /// Prometheus metric type code, as in WAL metadata records.
    pub metric_type: u8,
    /// Unit, or empty.
    pub unit: String,
    /// Help text, or empty.
    pub help: String,
}

/// What a successful [`Appender::commit_with_stats`] dropped at commit time.
///
/// Mirrors Go's `storage.CommitStats` for same-timestamp duplicate drops
/// (`discarded_samples`), and also counts samples rejected at commit time
/// because a concurrent commit or an earlier sample in the same batch moved
/// the series or head forward (`out_of_order`, `out_of_bounds`, `too_old`).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CommitStats {
    /// Samples silently dropped because the series already had a sample at
    /// that timestamp, matching Go `storage.CommitStats.DiscardedSamples`.
    pub discarded_samples: DiscardedSampleStats,
    /// Samples dropped at commit time as out of order (`ErrorKind::OutOfOrderSample`).
    pub out_of_order: usize,
    /// Samples dropped at commit time as out of bounds (`ErrorKind::OutOfBounds`).
    pub out_of_bounds: usize,
    /// Samples dropped at commit time as too old for the out-of-order window
    /// (`ErrorKind::TooOldSample`).
    pub too_old: usize,
}

impl CommitStats {
    /// Total number of samples dropped at commit time across all categories.
    pub fn total_dropped(&self) -> usize {
        self.discarded_samples.total_different_value()
            + self.discarded_samples.total_same_value()
            + self.out_of_order
            + self.out_of_bounds
            + self.too_old
    }
}

/// Samples silently dropped because the series already had a sample at the
/// same timestamp, matching Go `storage.DiscardedSampleStats`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DiscardedSampleStats {
    /// Drops whose value or sample type differed from the stored sample.
    pub same_timestamp_different_value: Vec<DiscardedSeriesSamples>,
    /// Drops that exactly duplicated the stored sample.
    pub same_timestamp_same_value: Vec<DiscardedSeriesSamples>,
}

impl DiscardedSampleStats {
    /// Total dropped samples across all series in [`Self::same_timestamp_different_value`].
    pub fn total_different_value(&self) -> usize {
        self.same_timestamp_different_value
            .iter()
            .map(|entry| entry.count)
            .sum()
    }

    /// Total dropped samples across all series in [`Self::same_timestamp_same_value`].
    pub fn total_same_value(&self) -> usize {
        self.same_timestamp_same_value
            .iter()
            .map(|entry| entry.count)
            .sum()
    }
}

/// Dropped same-timestamp samples aggregated for one series, matching Go
/// `storage.DiscardedSeriesSamples`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiscardedSeriesSamples {
    /// Head series reference of the series.
    pub reference: HeadSeriesRef,
    /// Sorted label pairs of the series.
    pub labels: Vec<(String, String)>,
    /// Number of samples dropped for this series in this category.
    pub count: usize,
}

#[derive(Default)]
struct CommitStatsCollector {
    stats: CommitStats,
    different_idx: std::collections::HashMap<u64, usize>,
    same_idx: std::collections::HashMap<u64, usize>,
}

impl CommitStatsCollector {
    fn record_series(
        list: &mut Vec<DiscardedSeriesSamples>,
        idx: &mut std::collections::HashMap<u64, usize>,
        reference: u64,
        labels: &[(String, String)],
    ) {
        if let Some(&position) = idx.get(&reference) {
            list[position].count += 1;
            return;
        }
        idx.insert(reference, list.len());
        list.push(DiscardedSeriesSamples {
            reference: HeadSeriesRef::from_raw(reference),
            labels: labels.to_vec(),
            count: 1,
        });
    }

    fn record_drop(&mut self, reference: u64, labels: &[(String, String)], kind: CommitDropKind) {
        match kind {
            CommitDropKind::DifferentValue => Self::record_series(
                &mut self.stats.discarded_samples.same_timestamp_different_value,
                &mut self.different_idx,
                reference,
                labels,
            ),
            CommitDropKind::SameValue => Self::record_series(
                &mut self.stats.discarded_samples.same_timestamp_same_value,
                &mut self.same_idx,
                reference,
                labels,
            ),
            CommitDropKind::OutOfOrder => self.stats.out_of_order += 1,
            CommitDropKind::OutOfBounds => self.stats.out_of_bounds += 1,
            CommitDropKind::TooOld => self.stats.too_old += 1,
        }
    }

    fn into_stats(self) -> CommitStats {
        self.stats
    }
}

/// A writable Prometheus data directory with in-process appenders.
///
/// Opening takes the exclusive directory lock, replays the head like Go
/// `tsdb.Open` and creates new WAL (and, with out-of-order ingestion, WBL)
/// segments after the existing ones, as Go does. Commits write Go-compatible
/// records, so Prometheus can open the directory after this database is dropped.
///
/// [`Self::view`] publishes the committed state as an immutable [`Tsdb`]. A view
/// sees every commit that finished before it was created and none that finish
/// later, for in-order and out-of-order samples alike, which is stronger than
/// Go's isolation. Views share unchanged series with each other. One
/// exception, like Go's `initTime`: the first append to an empty head sets the
/// head time range before its commit, and a rollback does not reset it.
///
/// [`Self::compact`] writes blocks, truncates the head, checkpoints the WAL and
/// applies retention like Go `DB.Compact`; by default a background thread runs
/// it. [`Self::delete`] and [`Self::clean_tombstones`] delete series like Go.
/// [`Self::apply_config`] updates runtime settings like Go `DB.ApplyConfig`.
/// When [`DbOptions::enable_memory_snapshot_on_shutdown`] is enabled, clean
/// shutdown writes a Go-compatible `chunk_snapshot.N.M` directory and removes
/// older snapshots.
///
/// Cloning shares the same database. [`Self::close`] stops the background
/// compaction thread, waits for in-flight WAL/WBL segment rotation syncs,
/// writes pending series records and all but each series's newest in-order
/// chunk to `chunks_head`, pads and syncs the open segments, and reports the
/// first error like Go's `Close`. Calling it marks all clones closed so later
/// operations fail with [`ErrorKind::Closed`]; existing views stay readable.
/// Dropping the last `Db` clone without calling [`Self::close`] stops the
/// background compaction thread, while existing [`Appender`] handles can still
/// commit; the remaining shutdown steps (including writing any shutdown
/// snapshot) run best effort once the last `Db` and [`Appender`] handle is
/// dropped. The directory lock is released once every handle and view is
/// dropped.
#[derive(Clone, Debug)]
pub struct Db {
    inner: Arc<Inner>,
    // Shared by the clones the caller holds, not by the compaction thread's
    // handle: dropping the last one stops that thread.
    _owner: Option<Arc<Owner>>,
}

// The background thread of Go's `DB.run`: it m-maps head chunks on its
// timer and compacts, sooner when woken because the head is compactable.
#[derive(Debug, Default)]
struct Compactor {
    stop: AtomicBool,
    // A commit left the head compactable: compact without waiting for the timer.
    woken: AtomicBool,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Compactor {
    fn wake(&self) {
        self.woken.store(true, Ordering::Release);
        if let Ok(thread) = self.thread.lock()
            && let Some(thread) = &*thread
        {
            thread.thread().unpark();
        }
    }

    fn stop_and_join(&self, inner: Option<&Inner>) {
        self.stop.store(true, Ordering::Release);
        // A head compaction waiting for overlapping appenders gives up.
        // `notify_stop` orders the flag before its wait on the tracker mutex.
        if let Some(inner) = inner {
            inner.appenders.notify_stop();
        }
        let thread = self.thread.lock().ok().and_then(|mut thread| thread.take());
        if let Some(thread) = thread {
            thread.thread().unpark();
            if thread.thread().id() != std::thread::current().id() {
                let _ = thread.join();
            }
        }
    }
}

// Stops and joins the compaction thread once the caller's last `Db` clone is
// dropped, like Go's `DB.Close` waiting for `DB.run`: the thread no longer
// outlives the database, and a compaction in progress no longer keeps the
// directory locked after it.
#[derive(Debug)]
struct Owner {
    compactor: Arc<Compactor>,
    inner: std::sync::Weak<Inner>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        // The last handle may be this one: release the upgraded Arc before waiting.
        let inner = self.inner.upgrade();
        if let Some(inner) = inner {
            self.compactor.stop.store(true, Ordering::Release);
            inner.appenders.notify_stop();
        }
        self.compactor.stop_and_join(None);
    }
}

#[derive(Default)]
struct CompactionState {
    // Go's `timeWhenCompactionDelayStarted`: set when head compaction first
    // waits for `compaction_delay`, cleared once the head is no longer
    // compactable.
    delay_started: Option<std::time::Instant>,
    // Go's `lastHeadCompactionTime`: time when the most recent regular head
    // compaction started, used to skip automatic stale-series compaction when
    // the next regular head compaction is estimated within 10 minutes.
    last_head_compaction: Option<std::time::Instant>,
}

type KindMap = std::collections::HashMap<SlotId, (u64, Kind), RefBuildHasher>;

#[inline]
fn encode_db_float_encoding(encoding: FloatChunkEncoding) -> u8 {
    match encoding {
        FloatChunkEncoding::Xor => 0,
        FloatChunkEncoding::Xor2 => 1,
    }
}

#[inline]
fn decode_db_float_encoding(raw: u8) -> FloatChunkEncoding {
    match raw {
        1 => FloatChunkEncoding::Xor2,
        _ => FloatChunkEncoding::Xor,
    }
}

// Per-commit pooled scratch buffers for single-pass O(N) stripe partitioning
// with zero per-commit heap allocations after warmup.
struct CommitScratch {
    buckets: Box<[Vec<StripeCommitItem>; NUM_STRIPES]>,
    touched_stripes: Vec<usize>,
    tickets: Vec<(usize, u64)>,
}

impl Default for CommitScratch {
    fn default() -> Self {
        let vec: Vec<Vec<StripeCommitItem>> = (0..NUM_STRIPES).map(|_| Vec::new()).collect();
        let buckets = vec
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("NUM_STRIPES buckets");
        Self {
            buckets,
            touched_stripes: Vec::new(),
            tickets: Vec::new(),
        }
    }
}

impl CommitScratch {
    #[inline]
    fn push(&mut self, stripe: usize, item: StripeCommitItem) {
        let bucket = &mut self.buckets[stripe];
        if bucket.is_empty() {
            self.touched_stripes.push(stripe);
        }
        bucket.push(item);
    }

    fn clear_for_reuse(&mut self) {
        for &s in &self.touched_stripes {
            let bucket = &mut self.buckets[s];
            bucket.clear();
            if bucket.capacity() > 1024 {
                bucket.shrink_to(256);
            }
        }
        self.touched_stripes.clear();
        self.tickets.clear();
    }
}

/// RAII ticket drain guard for striped commits.
///
/// Commits acquire per-stripe tickets in ascending stripe order under
/// `wal_mtx` (Rank 4), drop `wal_mtx`, and apply to each touched stripe in
/// ascending order using leaf `ticket_mtx`/`ticket_cv` (Rank 16). If ANY
/// stripe apply returns an error or unwinds via panic, `TicketGuard::drop`
/// marks the database failed (preserving base's poison-on-panic
/// `WritesDisabled` guarantee so half-applied batches never diverge from WAL)
/// and drains ALL remaining `(stripe, ticket)` pairs in ascending order so
/// later commits on those stripes NEVER hang!
struct TicketGuard<'a> {
    inner: &'a Inner,
    tickets: &'a [(usize, u64)],
    next: usize,
}

impl<'a> TicketGuard<'a> {
    fn new(inner: &'a Inner, tickets: &'a [(usize, u64)]) -> Self {
        Self {
            inner,
            tickets,
            next: 0,
        }
    }

    #[inline]
    fn next_stripe(&self) -> Option<(usize, u64)> {
        self.tickets.get(self.next).copied()
    }

    #[inline]
    fn complete_current(&mut self) {
        let (s, ticket) = self.tickets[self.next];
        self.next += 1;
        self.inner.head.stripe_handle(s).complete_ticket(ticket);
    }
}

impl Drop for TicketGuard<'_> {
    fn drop(&mut self) {
        if self.next < self.tickets.len() {
            // A panic or early error left the WAL-logged batch half-applied in
            // memory; disable further writes immediately before draining tickets.
            self.inner.mark_failed();
        }
        while self.next < self.tickets.len() {
            let (s, ticket) = self.tickets[self.next];
            self.next += 1;
            let handle = self.inner.head.stripe_handle(s);
            handle.wait_ticket(ticket);
            handle.complete_ticket(ticket);
        }
    }
}

/// Rank 4 (`wal_mtx`): serializes WAL appends, per-stripe commit ticket
/// assignment, and background error handoff.
pub(super) struct WalState {
    pub(super) wal: Option<WalWriter>,
    pub(super) next_stripe_ticket: [u64; NUM_STRIPES],
    pub(super) closed: bool,
    pub(super) background_error: Option<crate::Error>,
}

impl WalState {
    pub(super) fn wal_mut(&mut self) -> Result<&mut WalWriter> {
        self.wal
            .as_mut()
            .ok_or_else(|| crate::Error::from(ErrorKind::Closed))
    }

    pub(super) fn take_disabled_error(&mut self, has_bg_err: &AtomicBool) -> crate::Error {
        let err = self.background_error.take();
        if self.background_error.is_none() {
            has_bg_err.store(false, Ordering::Release);
        }
        err.unwrap_or_else(|| ErrorKind::WritesDisabled.into())
    }
}

/// Rank 5 (`wbl_mtx`): serializes OOO WBL appends and OOO compaction cut/truncation.
pub(super) struct WblState {
    pub(super) wbl: Option<WalWriter>,
    // Go's minOOOMmapRef: OOO chunks at or before it are compacted into blocks.
    pub(super) min_out_of_order_reference: u64,
    // The newest OOO chunk this session m-mapped when the cap cut it.
    pub(super) last_out_of_order_reference: Option<u64>,
    // Go's oooWasEnabled: a window was set, or replay found out-of-order data.
    pub(super) out_of_order_was_enabled: bool,
}

/// Rank 12a (`db_bounds`): published block store and runtime-mutable retention
/// / encoding settings updated by `Db::apply_config` and block reload.
pub(super) struct DbBounds {
    pub(super) store: Arc<Store>,
    pub(super) retention_ms: i64,
    pub(super) max_bytes: i64,
    pub(super) retention_max_percentage: Option<f64>,
    pub(super) float_encoding: FloatChunkEncoding,
    pub(super) window: i64,
}

struct Inner {
    // 16-rank strict lock hierarchy (every nested acquisition strictly ascends):
    //   Rank 1:  compacting
    //   Rank 2:  gc_mtx
    //   Rank 3:  epoch_gate
    //   Rank 4:  wal
    //   Rank 5:  wbl
    //   Rank 6:  head.stripes[0..512] (ascending)
    //   Rank 7:  head.ref_stripes[0..512] (ascending)
    //   Rank 8:  chunks
    //   Rank 9:  pending_series
    //   Rank 10: head.exemplar
    //   Rank 11: head.view
    //   Rank 12: db_bounds (12a) / head.bounds (12b) — never nested
    //   Rank 13: head.wal_expiries
    //   Rank 14: head.order
    //   Rank 15: appenders
    //   Rank 16: stripe ticket_mtx / appended_exemplar_times / rotations / graveyard / pools
    compacting: Mutex<CompactionState>,
    gc_mtx: Mutex<()>,
    epoch_gate: RwLock<()>,
    wal: Mutex<WalState>,
    wbl: Mutex<WblState>,
    head: LiveHead,
    chunks: Mutex<crate::head::live::HeadChunkWriter>,
    pending_series: Mutex<Vec<(u64, WalSeries)>>,
    pending_series_count: AtomicUsize,
    db_bounds: RwLock<DbBounds>,
    // Lock-free atomic mirrors for hot paths and Cycle-breaker (c).
    closed: AtomicBool,
    failed: AtomicBool,
    has_background_error: AtomicBool,
    window: AtomicI64,
    float_encoding: AtomicU8,
    snapshot_on_shutdown: Option<std::path::PathBuf>,
    // Emptied appender batches and scratch buffers keep their capacity.
    pool: Mutex<Vec<Batch>>,
    kinds: Mutex<Vec<KindMap>>,
    commit_scratch: Mutex<Vec<CommitScratch>>,
    generations: AtomicU64,
    root: std::path::PathBuf,
    chunk_range: i64,
    ranges: Vec<i64>,
    overlapping: bool,
    fs_size: Option<FsSizeFn>,
    max_block_chunk_segment_size: u64,
    block_compaction_exclude: Option<BlockCompactionExcludeFn>,
    blocks_to_delete: Option<BlocksToDeleteFn>,
    compaction_delay: std::time::Duration,
    wal_segment_size: usize,
    // Stored as `f64::to_bits()` like Go's `atomic.Float64` so `apply_config`
    // can update it live while background ticks check it lock-free.
    stale_series_compaction_threshold: AtomicU64,
    compression: WalCompression,
    // Replaced blocks, deleted once no view holds them.
    graveyard: Arc<Graveyard>,
    compactor: Arc<Compactor>,
    // Shared with `LiveHead`: tracks open appenders and wakes head compaction
    // without requiring global locks on appender open/close.
    appenders: Arc<AppenderTracker>,
    // Finished WAL, WBL, and chunks_head segments synced outside locks.
    rotations: Mutex<Rotations>,
    rotation_synced: std::sync::Condvar,
    head_sharding: bool,
    store_st: bool,
    enable_st_zero_sample: bool,
    // Commits wake the background thread for compaction only when it compacts.
    auto_compaction: bool,
    lock: Option<Arc<DirectoryLock>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let _gc = self.gc_mtx.lock().unwrap_or_else(PoisonError::into_inner);
        let _gate = self
            .epoch_gate
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        self.wal
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed = true;
        self.head.wait_for_view_scans();
        let _ = self.shutdown_locked(None);
    }
}

#[cfg(test)]
thread_local! {
    // Called by this thread's commits between releasing the state lock and
    // syncing the segments they finished.
    static ROTATION_SYNC_POINT: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
    // Called by this thread's commits between flushing out-of-order chunks
    // and logging their WBL markers.
    static OUT_OF_ORDER_FLUSH_POINT: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

// Lets tests pause a commit before it syncs the segments it finished;
// otherwise a no-op.
#[inline]
fn rotation_sync_point() {
    #[cfg(test)]
    ROTATION_SYNC_POINT.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook();
        }
    });
}

// Lets tests inspect chunks_head after flushing out-of-order chunks and before
// logging their WBL markers; otherwise a no-op.
#[inline]
fn out_of_order_flush_point() {
    #[cfg(test)]
    OUT_OF_ORDER_FLUSH_POINT.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook();
        }
    });
}

// Commits syncing the segments they finished, outside the state lock.
#[derive(Default)]
struct Rotations {
    // Tickets of the commits still syncing, handed out in order under the
    // state lock.
    pending: std::collections::BTreeSet<u64>,
    next: u64,
    // A sync failed. Writes are disabled; `Db::sync` reports it from then on.
    failed: bool,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

// A block value no longer published. Several values can share a directory:
// deletion publishes a new value for the same files. The directory is
// deleted once no value for it is alive and one of them was marked `delete`,
// and only after the waiting directories its `parents` name are gone.
// The retired blocks of a writable database. Views share it: once the
// database and every view are gone, the last one deletes what they held,
// instead of leaving it on disk until something retires it again.
pub(crate) struct Graveyard {
    root: std::path::PathBuf,
    retired: Mutex<Vec<Retired>>,
    // Head chunk files whose deletion was deferred on Windows (for example when
    // an external opener without FILE_SHARE_DELETE held an older segment);
    // retried oldest-first on sweeps and final drop.
    retired_head_files: Mutex<Vec<std::path::PathBuf>>,
}

impl Drop for Graveyard {
    fn drop(&mut self) {
        self.sweep();
    }
}

impl std::fmt::Debug for Graveyard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Graveyard").finish_non_exhaustive()
    }
}

struct Retired {
    block: std::sync::Weak<crate::Block>,
    path: std::path::PathBuf,
    delete: bool,
    ulid: String,
    parents: Vec<String>,
}

impl Retired {
    fn new(block: &Arc<crate::Block>, delete: bool) -> Self {
        let meta = block.meta();
        Self {
            block: Arc::downgrade(block),
            path: block.path().to_path_buf(),
            delete,
            ulid: meta.ulid.clone(),
            parents: meta
                .compaction
                .parents
                .iter()
                .map(|parent| parent.ulid.clone())
                .collect(),
        }
    }
}

impl Inner {
    #[inline]
    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn window(&self) -> i64 {
        self.window.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn float_encoding(&self) -> FloatChunkEncoding {
        decode_db_float_encoding(self.float_encoding.load(Ordering::Acquire))
    }

    pub(super) fn store_and_encoding(&self) -> (Arc<Store>, FloatChunkEncoding) {
        let bounds = self
            .db_bounds
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        (Arc::clone(&bounds.store), bounds.float_encoding)
    }

    /// Cycle-breaker (c): mark writes disabled immediately via atomic store so
    /// callers holding Rank 5..16 locks NEVER acquire `wal_mtx` (Rank 4).
    #[inline]
    pub(super) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
    }

    #[inline]
    pub(super) fn record_failed(&self, failed: bool) {
        if failed {
            self.mark_failed();
        }
    }

    /// Store a background failure error and disable writes. Caller must NOT
    /// hold any Rank 4..16 lock.
    pub(super) fn record_background_error(&self, error: crate::Error) {
        self.mark_failed();
        let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        wal.background_error.get_or_insert(error);
        self.has_background_error.store(true, Ordering::Release);
    }

    /// Return the error for a call that found writes disabled. Caller must NOT
    /// hold any Rank 4..16 lock.
    pub(super) fn disabled_error(&self) -> crate::Error {
        if !self.has_background_error.load(Ordering::Acquire) {
            return ErrorKind::WritesDisabled.into();
        }
        let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        wal.take_disabled_error(&self.has_background_error)
    }

    pub(super) fn gc_lock(&self) -> Result<MutexGuard<'_, ()>> {
        self.gc_mtx
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn epoch_gate_read(&self) -> Result<RwLockReadGuard<'_, ()>> {
        self.epoch_gate
            .read()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn epoch_gate_write(&self) -> Result<RwLockWriteGuard<'_, ()>> {
        self.epoch_gate
            .write()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn wal_lock(&self) -> Result<MutexGuard<'_, WalState>> {
        self.wal
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn wbl_lock(&self) -> Result<MutexGuard<'_, WblState>> {
        self.wbl
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn chunks_lock(&self) -> Result<MutexGuard<'_, crate::head::live::HeadChunkWriter>> {
        self.chunks
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn db_bounds_read(&self) -> Result<RwLockReadGuard<'_, DbBounds>> {
        self.db_bounds
            .read()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn db_bounds_write(&self) -> Result<RwLockWriteGuard<'_, DbBounds>> {
        self.db_bounds
            .write()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    pub(super) fn push_pending_series(&self, owner: u64, definition: WalSeries) {
        let mut pending = self
            .pending_series
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pending.push((owner, definition));
        self.pending_series_count
            .store(pending.len(), Ordering::Release);
    }

    // Remove and return the pending series of `owner` (all when None), then
    // those of other appenders that `referenced` names. Go logs only its own,
    // so a commit naming another appender's new series loses its samples on
    // replay (prometheus/prometheus#20553); logging them here avoids that.
    // Lock rank: Rank 9 (`pending_series`).
    pub(super) fn take_pending_series(
        &self,
        owner: Option<u64>,
        referenced: impl Fn(u64) -> bool,
    ) -> Vec<WalSeries> {
        if self.pending_series_count.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let mut pending = self
            .pending_series
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if pending.is_empty() {
            self.pending_series_count.store(0, Ordering::Release);
            return Vec::new();
        }
        let mine = |id: u64| owner.is_none_or(|owner| owner == id);
        let mut own = Vec::new();
        let mut borrowed = Vec::new();
        let taken =
            pending.extract_if(.., |(id, series)| mine(*id) || referenced(series.reference));
        for (id, series) in taken {
            if mine(id) {
                own.push(series);
            } else {
                borrowed.push(series);
            }
        }
        self.pending_series_count
            .store(pending.len(), Ordering::Release);
        own.extend(borrowed);
        own
    }

    // Log pending series created by `owner`, or by anyone when it is None,
    // while holding `wal_mtx` (Rank 4 -> Rank 9).
    pub(super) fn flush_series_locked(&self, wal: &mut WalState, owner: Option<u64>) -> Result<()> {
        let taken = self.take_pending_series(owner, |_| false);
        if taken.is_empty() {
            return Ok(());
        }
        let record = crate::wal_encode::series(&taken);
        if let Err(error) = wal.wal_mut()?.log(&[record]) {
            self.mark_failed();
            return Err(error);
        }
        Ok(())
    }

    // Forget pending series that head GC / eviction deleted, using the exact
    // deleted references returned by `Truncated::deleted_refs()` so we never
    // acquire `RefStripe` (Rank 7) while holding `pending_series` (Rank 9).
    pub(super) fn forget_deleted_series(&self, deleted_refs: &[u64]) {
        if deleted_refs.is_empty() || self.pending_series_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let deleted: std::collections::HashSet<u64, RefBuildHasher> =
            deleted_refs.iter().copied().collect();
        let mut pending = self
            .pending_series
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pending.retain(|(_, series)| !deleted.contains(&series.reference));
        self.pending_series_count
            .store(pending.len(), Ordering::Release);
    }

    // Run every shutdown step without short-circuiting cleanup on earlier
    // errors, like Go's `DB.Close` / `Head.Close`. Returns the first error.
    // Caller holds `gc_mtx` (Rank 2) and `epoch_gate.write()` (Rank 3) and has
    // already drained `head.wait_for_view_scans()`.
    fn shutdown_locked(&self, mut first_error: Option<crate::Error>) -> Result<()> {
        // Views outliving the database read what they have not read yet now.
        self.head.fill_views();
        {
            let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
            if first_error.is_none() {
                first_error = wal.background_error.take();
                if wal.background_error.is_none() {
                    self.has_background_error.store(false, Ordering::Release);
                }
            }
            if first_error.is_some() {
                self.mark_failed();
            }
            if !self.is_failed()
                && let Err(error) = self.flush_series_locked(&mut wal, None)
            {
                self.mark_failed();
                first_error.get_or_insert(error);
            }
        }
        {
            let mut chunks = self.chunks.lock().unwrap_or_else(PoisonError::into_inner);
            chunks.set_defer_sync(false);
        }
        if !self.is_failed() {
            // Go's Head.Close m-maps all but each series's newest head chunk.
            match self.head.mmap_head_chunks_locked(&self.chunks) {
                Ok((_, pending_sync)) => {
                    if let Err(error) = pending_sync.sync() {
                        self.mark_failed();
                        first_error.get_or_insert(error);
                    }
                }
                Err(error) => {
                    self.mark_failed();
                    first_error.get_or_insert(error);
                }
            }
        }
        {
            let mut chunks = self.chunks.lock().unwrap_or_else(PoisonError::into_inner);
            if let Err(error) = chunks.close() {
                self.mark_failed();
                first_error.get_or_insert(error);
            }
        }
        // Take and drop WAL/WBL writers so their file descriptors close now,
        // even if a cloned `Db` handle stays alive after `close()`.
        let mut wal_pos = None;
        {
            let mut wal_state = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(mut wal) = wal_state.wal.take() {
                if let Err(error) = wal.close() {
                    self.mark_failed();
                    first_error.get_or_insert(error);
                } else {
                    let (segment, offset) = wal.current_segment_and_offset();
                    wal_pos = Some((segment, offset, wal.compression()));
                }
            }
        }
        {
            let mut wbl_state = self.wbl.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(mut wbl) = wbl_state.wbl.take()
                && let Err(error) = wbl.close()
            {
                self.mark_failed();
                first_error.get_or_insert(error);
            }
        }
        // Go `Head.Close`: write a chunk snapshot only when every earlier step
        // succeeded and writes had not failed beforehand.
        if first_error.is_none()
            && !self.is_failed()
            && let (Some(root), Some((segment, offset, compression))) =
                (&self.snapshot_on_shutdown, wal_pos)
            && let Err(error) = self
                .head
                .write_chunk_snapshot(root, segment, offset, compression)
        {
            self.mark_failed();
            first_error.get_or_insert(error);
        }
        // Release retained series and disk-backed `chunks_head` file handles so
        // `chunks_head` FDs close immediately even while a closed `Db` clone lives.
        self.head.release_closed();
        first_error.map_or(Ok(()), Err)
    }
}

impl Db {
    /// Open or create a writable data directory with default options.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(path, DbOptions::default())
    }

    /// Open or create a writable data directory.
    ///
    /// Like Go `DB.Open`, a corrupt WAL or WBL record stops replay and is
    /// repaired: every later segment of that log is deleted and the corrupt
    /// segment keeps only the records before the corruption, so data written
    /// after it is lost. Unlike Go, which skips WBL replay after a WAL
    /// repair, the WBL is then replayed, and repaired if it is corrupt too,
    /// before any write. Opening fails, without changing any file, where Go's
    /// repair would fail and, unlike Go, after checkpoint corruption, whose
    /// Go repair loses later writes, or when the WAL holds a checkpoint and no
    /// segment after it ([`ErrorKind::CheckpointWithoutWalSegments`],
    /// [`ErrorKind::WalSegmentsBelowCheckpoint`]), where Go loses every write
    /// at the next opening.
    pub fn open_with_options(path: impl AsRef<Path>, options: DbOptions) -> Result<Self> {
        if options.store_start_timestamps
            && options.replay.float_chunk_encoding != FloatChunkEncoding::Xor2
        {
            return Err(ErrorKind::UnsupportedFeature(
                "start timestamp storage requires XOR2 float chunks",
            )
            .into());
        }
        if options.out_of_order_time_window_ms < 0 {
            return Err(ErrorKind::InvalidData("negative out-of-order time window").into());
        }
        if options.wal_segment_size < 32 * 1024 {
            return Err(ErrorKind::InvalidData("WAL segment size is below one page").into());
        }
        // Go replaces a non-positive value with the default; this crate refuses it
        // like the other invalid options. Zero divides by zero in block range
        // math, and a negative width never advances compaction loops.
        if options.min_block_duration_ms <= 0 {
            return Err(ErrorKind::InvalidData("minimum block duration is not positive").into());
        }
        let max_block_chunk_segment_size = match options.max_block_chunk_segment_size {
            Some(0) => {
                return Err(ErrorKind::InvalidData(
                    "maximum block chunk segment size is not positive",
                )
                .into());
            }
            Some(size) if size > u64::from(u32::MAX) => {
                return Err(ErrorKind::InvalidData(
                    "maximum block chunk segment size exceeds 32-bit chunk offset limit",
                )
                .into());
            }
            Some(size) => size,
            None => crate::block_writer::DEFAULT_SEGMENT_SIZE,
        };
        if options.compaction_delay_max_percent > 100 {
            return Err(ErrorKind::InvalidData("compaction delay max percent exceeds 100").into());
        }
        validate_retention_max_percentage(options.retention_max_percentage)?;
        if !options.stale_series_compaction_threshold.is_finite()
            || !(0.0..=1.0).contains(&options.stale_series_compaction_threshold)
        {
            return Err(ErrorKind::InvalidData(
                "stale series compaction threshold must be between 0 and 1",
            )
            .into());
        }
        let compaction_delay = if options.enable_delayed_compaction {
            generate_compaction_delay(
                options.min_block_duration_ms,
                options.compaction_delay_max_percent,
            )
        } else {
            options.compaction_delay
        };
        // Go's head uses the out-of-order window for exemplars too, also in replay.
        let mut options = options;
        options.replay.exemplar_out_of_order_window_ms = options.out_of_order_time_window_ms;
        // Go `DB.Open` sets the head chunk range to the first block range,
        // which is the minimum block duration, also in replay.
        options.replay.chunk_range_ms = options.min_block_duration_ms;
        options.wal_compression = crate::wal_writer::effective_compression(
            options.wal_compression,
            options.replay.max_record_bytes,
        );
        // Enabling shutdown snapshots also enables loading them on startup, like Go.
        options.replay.enable_memory_snapshot_on_shutdown |=
            options.enable_memory_snapshot_on_shutdown;
        let path = path.as_ref();
        std::fs::create_dir_all(path)?;
        let path = path.canonicalize()?;
        let lock = (!options.no_lockfile)
            .then(|| DirectoryLock::acquire(&path).map(Arc::new))
            .transpose()?;
        // The refusal promises to leave the directory as it is, so it runs
        // before any cleanup; it already skips temporary checkpoints.
        refuse_writer_below_checkpoint(&path.join("wal"))?;
        remove_tmp_dirs(&path)?;
        let ranges = crate::compact::block_ranges(
            options.min_block_duration_ms,
            options.max_block_duration_ms,
        );
        let store = open_blocks(&path, &options)?;
        let mut opened = LiveHead::open(&path, &store, &options.replay, 0)?;
        let wal_dir = path.join("wal");
        std::fs::create_dir_all(&wal_dir)?;
        let wbl_dir = path.join("wbl");
        // Like Go `DB.Open`, repair the log whose replay hit a corruption and
        // keep the head replayed up to it. Checkpoint corruption was refused.
        //
        // After WAL corruption Go skips the WBL and replays it at the next
        // opening, whose WBL repair then deletes the WBL segments written in
        // between, losing acknowledged writes. Replay again after a WAL
        // repair instead, so the WBL is replayed, and repaired, first.
        // Migrate a segment previously written with snapshot-relative page
        // framing (from an older repair at an unaligned chunk snapshot offset)
        // in place without touching later segments.
        if let Some((segment, start)) = opened.legacy_snapshot_segment
            && opened
                .repair
                .is_none_or(|repair| repair.wbl || repair.segment != segment)
        {
            crate::wal_writer::migrate_legacy_snapshot_segment(
                &wal_dir,
                segment,
                start,
                options.wal_compression,
                options.replay.max_record_bytes,
            )?;
        }
        let mut wal_repaired = false;
        while let Some(repair) = opened.repair {
            if wal_repaired && !repair.wbl {
                return Err(
                    ErrorKind::InvalidData("WAL corruption remains after its repair").into(),
                );
            }
            let dir = match repair.wbl {
                true => &wbl_dir,
                false => &wal_dir,
            };
            // Reread the kept records with replay's record limit.
            if !repair.wbl
                && opened
                    .legacy_snapshot_segment
                    .is_some_and(|(segment, _)| segment == repair.segment)
            {
                crate::wal_writer::repair_legacy_snapshot_segment(
                    dir,
                    repair.segment,
                    opened.repair_start,
                    repair.offset,
                    options.wal_compression,
                    options.replay.max_record_bytes,
                )?;
            } else {
                crate::wal_writer::repair(
                    dir,
                    repair.segment,
                    opened.repair_start,
                    repair.offset,
                    options.wal_compression,
                    options.replay.max_record_bytes,
                )?;
            }
            if repair.wbl {
                let next = repair
                    .segment
                    .checked_add(1)
                    .ok_or(ErrorKind::InvalidData("segment index overflow"))?;
                opened.wbl_segment = Some(next);
                break;
            }
            wal_repaired = true;
            // The repaired WAL ends at `repair.segment`, so this replay
            // writes at the next segment, as Go does.
            opened = LiveHead::open(&path, &store, &options.replay, 0)?;
        }
        let wal = WalWriter::create(
            &wal_dir,
            opened.wal_segment,
            options.wal_segment_size,
            options.wal_compression,
        )?;
        // Go opens the WBL when out-of-order ingestion is enabled or it holds data.
        let wbl_segment = match opened.wbl_segment {
            Some(segment) => Some(segment),
            None if options.out_of_order_time_window_ms > 0 => {
                std::fs::create_dir_all(&wbl_dir)?;
                let last = crate::wal_segment_refs(&wbl_dir)?
                    .last()
                    .map_or(-1, |reference| reference.index);
                Some(crate::wal_dir::created_segment(last)?)
            }
            None => None,
        };
        let wbl = wbl_segment
            .map(|segment| {
                WalWriter::create(
                    &wbl_dir,
                    segment,
                    options.wal_segment_size,
                    options.wal_compression,
                )
            })
            .transpose()?;
        // Like Go's Head.Init, which runs once the WAL and WBL writers
        // exist, delete every chunk snapshot when the WAL ends
        // before the newest one, which replay ignored. Kept, it becomes
        // loadable once enough segments exist, and replay would then skip
        // the segments written meanwhile (#133). `Tsdb` and `ReadOnlyDb`
        // leave it, as Go's DBReadOnly never loads snapshots.
        if options.replay.enable_memory_snapshot_on_shutdown {
            crate::chunk_snapshot::delete_outdated(&path, opened.wal_segment);
        }
        // Replay ignored a newest head file cut just before a crash; delete
        // it like Go, or the writer's next file would follow it and the next
        // opening would fail on its missing magic.
        crate::head::remove_unwritten_head_file(&path)?;
        // Like Go's removeCorruptedMmappedChunks, delete the head chunk files
        // replay discarded. Go then continues after the newest kept file, or,
        // when a chunk-order error discarded every file, after the newest
        // deleted one.
        let mut chunks = crate::head::live::HeadChunkWriter::new(&path);
        if let Some(first) = opened.discarded_head_from {
            // Replay dropped any chunk snapshot with the head. Once the files
            // are gone it would load again, without the chunks it relied on,
            // and replay would skip the WAL before it. Go keeps it and relies
            // on writing a new one at shutdown; `Db` only attempts a
            // replacement when `enable_memory_snapshot_on_shutdown` is enabled
            // and earlier writes and shutdown steps succeed (and may still skip
            // publication when the head state is ineligible), so recovery
            // cannot depend on it. Delete them all first, durably: until then
            // the damaged files keep discarding it.
            crate::chunk_snapshot::delete_all(&path)?;
            crate::head::live::delete_head_files(&path, first)?;
            if !opened.head_files_unordered {
                chunks = crate::head::live::HeadChunkWriter::new(&path);
            }
        }
        // Go's WBL replay m-maps the out-of-order chunks it fills.
        let last_out_of_order_reference = opened.head.mmap_sealed_out_of_order(&mut chunks)?;
        // Defer future `chunks_head` segment fsyncs and directory syncs outside
        // `State::write()`, tracked via `Inner::rotations` just like WAL/WBL.
        chunks.set_defer_sync(true);
        let out_of_order_was_enabled =
            options.out_of_order_time_window_ms > 0 || opened.head.out_of_order_range().is_some();
        let appenders = opened.head.appender_tracker();
        let float_encoding_raw = encode_db_float_encoding(options.replay.float_chunk_encoding);
        let inner = Arc::new(Inner {
            compacting: Mutex::default(),
            gc_mtx: Mutex::new(()),
            epoch_gate: RwLock::new(()),
            wal: Mutex::new(WalState {
                wal: Some(wal),
                next_stripe_ticket: [0u64; NUM_STRIPES],
                closed: false,
                background_error: None,
            }),
            wbl: Mutex::new(WblState {
                wbl,
                min_out_of_order_reference: 0,
                last_out_of_order_reference,
                out_of_order_was_enabled,
            }),
            head: opened.head,
            chunks: Mutex::new(chunks),
            pending_series: Mutex::new(Vec::new()),
            pending_series_count: AtomicUsize::new(0),
            db_bounds: RwLock::new(DbBounds {
                store: Arc::new(store),
                retention_ms: options.retention_duration_ms,
                max_bytes: options.max_bytes,
                retention_max_percentage: options.retention_max_percentage.filter(|&pct| pct > 0.0),
                float_encoding: options.replay.float_chunk_encoding,
                window: options.out_of_order_time_window_ms,
            }),
            closed: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            has_background_error: AtomicBool::new(false),
            window: AtomicI64::new(options.out_of_order_time_window_ms),
            float_encoding: AtomicU8::new(float_encoding_raw),
            snapshot_on_shutdown: options
                .enable_memory_snapshot_on_shutdown
                .then(|| path.clone()),
            pool: Mutex::new(Vec::new()),
            kinds: Mutex::new(Vec::new()),
            commit_scratch: Mutex::new(Vec::new()),
            // Zero marks unused entries.
            generations: AtomicU64::new(1),
            root: path.clone(),
            chunk_range: options.replay.chunk_range_ms,
            ranges,
            overlapping: options.enable_overlapping_compaction,
            fs_size: options.fs_size,
            max_block_chunk_segment_size,
            block_compaction_exclude: options.block_compaction_exclude,
            blocks_to_delete: options.blocks_to_delete,
            compaction_delay,
            wal_segment_size: options.wal_segment_size,
            stale_series_compaction_threshold: AtomicU64::new(
                options.stale_series_compaction_threshold.to_bits(),
            ),
            compression: options.wal_compression,
            graveyard: Arc::new(Graveyard {
                root: path.clone(),
                retired: Mutex::new(Vec::new()),
                retired_head_files: Mutex::new(Vec::new()),
            }),
            compactor: Arc::default(),
            appenders,
            rotations: Mutex::default(),
            rotation_synced: std::sync::Condvar::new(),
            head_sharding: options.replay.enable_head_sharding,
            store_st: options.store_start_timestamps,
            enable_st_zero_sample: options.enable_start_timestamp_zero_sample,
            auto_compaction: options.auto_compaction,
            lock,
        });
        let owner = Owner {
            compactor: Arc::clone(&inner.compactor),
            inner: Arc::downgrade(&inner),
        };
        let db = Self {
            inner,
            _owner: Some(Arc::new(owner)),
        };
        // Like Go's MinBlockReloadInterval; also keeps a zero interval from
        // spinning.
        let mmap = options
            .head_chunks_mmap_interval
            .map(|interval| interval.max(MIN_BLOCK_RELOAD_INTERVAL));
        let compact_interval = options
            .auto_compaction
            .then(|| resolve_block_reload_interval(options.block_reload_interval));
        if compact_interval.is_some() || mmap.is_some() {
            db.spawn_compactor(compact_interval, mmap)?;
        }
        Ok(db)
    }

    // Go's DB.run (db.go:1299 at bd517f66): on every tick, m-map completed
    // head chunks (db.go:1326), whatever the commits carried; compact on the
    // configured reload interval (default one minute), or sooner when a commit
    // leaves the head compactable. Go m-maps on the tick before the compaction
    // it queues runs. The thread exits once the caller's last `Db` clone is
    // dropped, which waits for it.
    fn spawn_compactor(
        &self,
        compact_interval: Option<std::time::Duration>,
        mmap: Option<std::time::Duration>,
    ) -> Result<()> {
        let weak = Arc::downgrade(&self.inner);
        let compactor = Arc::clone(&self.inner.compactor);
        let thread = std::thread::Builder::new()
            .name("tsdb-compaction".into())
            .spawn(move || {
                let start = std::time::Instant::now();
                // An interval too long for an Instant never fires.
                let mut next_compact =
                    compact_interval.and_then(|interval| start.checked_add(interval));
                let mut next_mmap = mmap.and_then(|interval| start.checked_add(interval));
                loop {
                    let deadline = match (next_compact, next_mmap) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (Some(at), None) | (None, Some(at)) => Some(at),
                        (None, None) if compact_interval.is_some() => None,
                        (None, None) => return,
                    };
                    // Returns early on unpark: a wake, a stop, or spuriously.
                    match deadline {
                        Some(deadline) => std::thread::park_timeout(
                            deadline.saturating_duration_since(std::time::Instant::now()),
                        ),
                        None => std::thread::park(),
                    }
                    if compactor.stop.load(Ordering::Acquire) {
                        return;
                    }
                    let Some(inner) = weak.upgrade() else {
                        return;
                    };
                    // Failures disable writes; the next attempt retries the rest.
                    let db = Db {
                        inner,
                        _owner: None,
                    };
                    let now = std::time::Instant::now();
                    if let (Some(interval), Some(at)) = (mmap, next_mmap)
                        && now >= at
                    {
                        next_mmap = now.checked_add(interval);
                        db.mmap_in_background();
                    }
                    let woken = compactor.woken.swap(false, Ordering::AcqRel);
                    let compact_due = next_compact.is_some_and(|at| now >= at);
                    if let Some(interval) = compact_interval
                        && (woken || compact_due)
                    {
                        if compact_due {
                            next_compact = now.checked_add(interval);
                        }
                        // Compaction would take the m-map error that no
                        // caller has seen yet, and fail on the disabled
                        // writes anyway.
                        let unseen = db.inner.has_background_error.load(Ordering::Acquire);
                        let compacted = !unseen && db.compact().is_ok();
                        // Like Go's `DB.run`, retention runs also when
                        // compaction is skipped or fails; a successful
                        // `compact()` already ran retention.
                        if !compacted && !db.inner.compactor.stop.load(Ordering::Acquire) {
                            let _ = db.reload_blocks();
                        }
                        // Go `DB.run` (`db.go:1328-1352`): on each block-reload
                        // tick, trigger stale-series compaction when the stale
                        // ratio meets the threshold and the next regular head
                        // compaction is not imminent.
                        if compact_due && !unseen && !compactor.stop.load(Ordering::Acquire) {
                            db.maybe_compact_stale_head();
                        }
                    }
                }
            })?;
        if let Ok(mut slot) = self.inner.compactor.thread.lock() {
            *slot = Some(thread);
        }
        Ok(())
    }

    /// Close the database like Go `DB.Close`, reporting the first shutdown
    /// error instead of discarding it on drop.
    ///
    /// Stops and joins the background compaction thread, waits for in-flight
    /// WAL/WBL segment rotation syncs, marks the database closed so later calls
    /// on clones and open appenders return [`ErrorKind::Closed`], materializes
    /// live views so they stay readable, and runs every shutdown step (flushing
    /// pending series, m-mapping completed head chunks, and closing `chunks_head`,
    /// WAL, and WBL segments) without short-circuiting cleanup on earlier errors.
    pub fn close(self) -> Result<()> {
        let inner = &*self.inner;
        inner.compactor.stop_and_join(Some(inner));
        let _compacting = inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        let _gc = inner.gc_lock()?;
        let target = {
            let _gate = inner.epoch_gate_write()?;
            let mut wal = inner.wal_lock()?;
            if wal.closed || inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            wal.closed = true;
            inner.closed.store(true, Ordering::Release);
            // Capture the next rotation ticket under `epoch_gate.write()` +
            // `wal_mtx` after marking closed, so no later commit can start a
            // rotation sync.
            inner.rotation_ticket()?
        };
        // Wait outside `epoch_gate` and `wal_mtx` so any failing rotation sync
        // can complete without deadlocking.
        let rotation_error = inner.wait_for_rotations(target).err();
        let _gate = inner.epoch_gate_write()?;
        inner.head.wait_for_view_scans();
        inner.shutdown_locked(rotation_error)
    }

    /// Update runtime-configurable database settings like Go `DB.ApplyConfig`
    /// and `Head.ApplyConfig`.
    ///
    /// Invalid values are rejected before any setting changes. Enabling an
    /// out-of-order window when the WBL was not yet created opens the WBL at
    /// runtime and marks out-of-order ingestion as having been enabled.
    pub fn apply_config(&self, config: DbConfig) -> Result<()> {
        let _gc = self.inner.gc_lock()?;
        let _gate = self.inner.epoch_gate_write()?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        if self.inner.is_failed() {
            return Err(self.inner.disabled_error());
        }
        if config.out_of_order_time_window_ms.is_some_and(|w| w < 0) {
            return Err(
                ErrorKind::InvalidData("out-of-order time window must not be negative").into(),
            );
        }
        if config.retention_ms.is_some_and(|r| r < 0) {
            return Err(ErrorKind::InvalidData("retention duration must not be negative").into());
        }
        if config.max_bytes.is_some_and(|b| b < 0) {
            return Err(ErrorKind::InvalidData("max bytes must not be negative").into());
        }
        validate_retention_max_percentage(config.retention_max_percentage)?;
        if self.inner.store_st && config.float_chunk_encoding == Some(FloatChunkEncoding::Xor) {
            return Err(ErrorKind::UnsupportedFeature(
                "start timestamps require XOR2 float encoding",
            )
            .into());
        }
        if let Some(threshold) = config.stale_series_compaction_threshold
            && (!threshold.is_finite() || !(0.0..=1.0).contains(&threshold))
        {
            return Err(ErrorKind::InvalidData(
                "stale series compaction threshold must be between 0 and 1",
            )
            .into());
        }
        // Prepare exemplar resize and encoding view snapshots before creating
        // the WBL on disk so a failure leaves the filesystem and state untouched.
        let prepared_exemplars = config
            .max_exemplars
            .map(|max_exemplars| {
                self.inner
                    .head
                    .prepare_max_exemplars(max_exemplars)
                    .map(|prepared| (max_exemplars, prepared))
            })
            .transpose()?;
        let prepared_encoding = config
            .float_chunk_encoding
            .map(|encoding| {
                self.inner
                    .head
                    .prepare_float_chunk_encoding(encoding)
                    .map(|affected| (encoding, affected))
            })
            .transpose()?;
        // Open the WBL before mutating any state when OOO is enabled for the first time.
        let need_new_wbl = config.out_of_order_time_window_ms.is_some_and(|w| w > 0)
            && self.inner.wbl_lock()?.wbl.is_none();
        let new_wbl = if need_new_wbl {
            let wbl_dir = self.inner.root.join("wbl");
            std::fs::create_dir_all(&wbl_dir)?;
            let last = crate::wal_segment_refs(&wbl_dir)?
                .last()
                .map_or(-1, |reference| reference.index);
            let segment = crate::wal_dir::created_segment(last)?;
            Some(WalWriter::create(
                &wbl_dir,
                segment,
                self.inner.wal_segment_size,
                self.inner.compression,
            )?)
        } else {
            None
        };
        if let Some((max_exemplars, prepared)) = prepared_exemplars {
            self.inner.head.apply_max_exemplars(max_exemplars, prepared);
        }
        if new_wbl.is_some() || config.out_of_order_time_window_ms.is_some() {
            let mut wbl = self.inner.wbl_lock()?;
            if let Some(writer) = new_wbl {
                wbl.wbl = Some(writer);
            }
            if let Some(window) = config.out_of_order_time_window_ms
                && window > 0
            {
                wbl.out_of_order_was_enabled = true;
            }
        }
        if let Some(window) = config.out_of_order_time_window_ms {
            self.inner.window.store(window, Ordering::Release);
            self.inner.head.set_exemplar_out_of_order_window(window);
        }
        if let Some((encoding, affected)) = prepared_encoding {
            self.inner
                .head
                .apply_float_chunk_encoding(encoding, affected);
            self.inner
                .float_encoding
                .store(encode_db_float_encoding(encoding), Ordering::Release);
        }
        {
            let mut db_bounds = self.inner.db_bounds_write()?;
            if let Some(window) = config.out_of_order_time_window_ms {
                db_bounds.window = window;
            }
            if let Some(retention_ms) = config.retention_ms {
                db_bounds.retention_ms = retention_ms;
            }
            if let Some(max_bytes) = config.max_bytes {
                db_bounds.max_bytes = max_bytes;
            }
            if let Some(pct) = config.retention_max_percentage {
                db_bounds.retention_max_percentage = (pct > 0.0).then_some(pct);
            }
            if let Some(encoding) = config.float_chunk_encoding {
                db_bounds.float_encoding = encoding;
            }
        }
        if let Some(threshold) = config.stale_series_compaction_threshold {
            self.inner
                .stale_series_compaction_threshold
                .store(threshold.to_bits(), Ordering::Release);
        }
        Ok(())
    }

    /// Start a batch of appends. No sample is visible or durable before
    /// [`Appender::commit`]; dropping the appender discards it. The first
    /// append to an empty head starts the head time range, as in Go.
    pub fn appender(&self) -> Appender {
        // Go captures the head bounds when creating the appender. Lock-free
        // reads under `epoch_gate.read()` keep appender creation fast and
        // consistent with concurrent GC.
        let id = self.inner.generations.fetch_add(1, Ordering::Relaxed);
        let (bounds, epoch) = self
            .inner
            .epoch_gate_read()
            .ok()
            .map_or((None, 0), |_gate| {
                let epoch = self.inner.head.slot_epoch();
                if self.inner.is_closed() {
                    return (None, epoch);
                }
                let bounds = self.inner.head.bounds(self.inner.window());
                if let Some(bounds) = &bounds {
                    self.inner.head.register_append_time(id, bounds.min_valid);
                }
                (bounds, epoch)
            });
        Appender {
            inner: Arc::clone(&self.inner),
            bounds,
            batches: vec![self.inner.batch()],
            id,
            touched_head: false,
            closed_in_head: false,
            kinds: self.inner.kinds(),
            epoch,
            discard_out_of_order: false,
            batch_newest: std::collections::HashMap::new(),
            label_scratch: Vec::new(),
        }
    }

    /// An immutable view of every commit finished so far.
    ///
    /// Series are built when the view first reads them. When nothing changed
    /// since the newest live view, this returns that view again, in O(1).
    /// Otherwise it takes a brief ~2 µs fence to capture the committed epoch
    /// without torn multi-stripe commits, then scans stripes and builds the
    /// postings index and exemplar snapshot concurrently with ongoing writes.
    pub fn view(&self) -> Result<Tsdb> {
        // Fast path under shared `epoch_gate.read()` when nothing changed since
        // the newest live view.
        {
            let _gate = self.inner.epoch_gate_read()?;
            if self.inner.is_closed() || self.inner.head.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if let Some(head) = self.inner.head.current_view() {
                let (store, float_encoding) = self.inner.store_and_encoding();
                drop(_gate);
                return Ok(Tsdb {
                    store,
                    head,
                    float_encoding,
                    head_sharding: self.inner.head_sharding,
                    _graveyard: Some(Arc::clone(&self.inner.graveyard)),
                    _lock: self.inner.lock.as_ref().map(Arc::clone),
                });
            }
        }
        // ~2 µs `epoch_gate.write()` fence: prevents torn multi-stripe commits,
        // snapshots store/encoding/bounds/stats, registers `view_epoch`, and
        // drops `epoch_gate.write()` before any stripe scan or index build!
        let (prepared, store, float_encoding) = {
            let _gate = self.inner.epoch_gate_write()?;
            if self.inner.is_closed() || self.inner.head.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            let (store, float_encoding) = self.inner.store_and_encoding();
            let inner = Arc::downgrade(&self.inner);
            let prepared = self.inner.head.prepare_view_fenced(
                |epoch, min_valid_time, gc_cutoff, gc_active_mint| {
                    Arc::new(ViewSource {
                        inner,
                        epoch,
                        min_valid_time,
                        gc_cutoff,
                        gc_active_mint,
                    }) as Arc<dyn crate::head::SeriesSource>
                },
            )?;
            (prepared, store, float_encoding)
        };
        // Off `epoch_gate.write()`: complete stripe scan (if cold) + build
        // postings index and exemplar snapshot concurrently with commits.
        let prepared = match prepared {
            crate::head::live::PreparedView::NeedsScan(scan) => {
                let inner = Arc::downgrade(&self.inner);
                self.inner.head.complete_view_scan(
                    *scan,
                    |epoch, min_valid_time, gc_cutoff, gc_active_mint| {
                        Arc::new(ViewSource {
                            inner,
                            epoch,
                            min_valid_time,
                            gc_cutoff,
                            gc_active_mint,
                        }) as Arc<dyn crate::head::SeriesSource>
                    },
                )?
            }
            other => other,
        };
        let head = match prepared {
            crate::head::live::PreparedView::Ready(head) => head,
            crate::head::live::PreparedView::Pending(pending) => {
                let finished = pending.build()?;
                if !self.inner.is_closed() && !self.inner.head.is_closed() {
                    self.inner.head.finish_view(&finished);
                }
                finished.snapshot
            }
            crate::head::live::PreparedView::NeedsScan(_) => unreachable!(),
        };
        Ok(Tsdb {
            store,
            head,
            float_encoding,
            head_sharding: self.inner.head_sharding,
            _graveyard: Some(Arc::clone(&self.inner.graveyard)),
            _lock: self.inner.lock.as_ref().map(Arc::clone),
        })
    }

    /// Flush the open WAL and WBL segments to stable storage.
    ///
    /// Commits reach the operating system before returning, like Go's WAL, but
    /// are only crash-safe against power loss after a sync. A segment that a
    /// commit finished is synced by that commit after it releases the lock;
    /// this waits for those started before it, and fails once one failed.
    pub fn sync(&self) -> Result<()> {
        // Strict ascending lock order: Rank 4 (wal) -> Rank 5 (wbl) -> Rank 8
        // (chunks) -> Rank 16 (rotations).
        let (result, pending_chunks, chunk_ticket, target) = {
            let mut wal = self.inner.wal_lock()?;
            if wal.closed || self.inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            let mut wbl = self.inner.wbl_lock()?;
            let result = wal
                .wal_mut()
                .and_then(WalWriter::sync)
                .and_then(|()| wbl.wbl.as_mut().map_or(Ok(()), WalWriter::sync));
            self.inner.record_failed(result.is_err());
            let mut chunks = self.inner.chunks_lock()?;
            let pending_chunks = chunks.take_pending_sync();
            let chunk_ticket = if pending_chunks.is_empty() {
                None
            } else {
                match self.inner.start_rotation_sync() {
                    Ok(ticket) => Some(ticket),
                    Err(error) => {
                        self.inner.mark_failed();
                        return Err(error);
                    }
                }
            };
            // Under wal/wbl/chunks locks: every commit/compaction that rotated
            // segments before this point holds a lower ticket.
            (
                result,
                pending_chunks,
                chunk_ticket,
                self.inner.rotation_ticket()?,
            )
        };
        let chunk_result = match chunk_ticket {
            Some(ticket) => self
                .inner
                .sync_rotated_unlocked(ticket, pending_chunks, Vec::new()),
            None => Ok(()),
        };
        result?;
        chunk_result?;
        self.inner.wait_for_rotations(target)
    }

    /// Write every completed in-order head chunk to `chunks_head` now, as the
    /// background m-mapping of [`DbOptions::head_chunks_mmap_interval`] does,
    /// like Go's `DB.ForceHeadMMap`. Returns the number of chunks written.
    /// It does not move that timer, as in Go.
    pub fn mmap_head_chunks(&self) -> Result<usize> {
        let (result, pending_chunks, ticket) = {
            // Serialized under `gc_mtx` (Rank 2) — NO global `epoch_gate.write()`
            // or `wal_mtx` held while m-mapping stripes!
            let _gc = self.inner.gc_lock()?;
            if self.inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if self.inner.is_failed() {
                return Err(self.inner.disabled_error());
            }
            let (result, pending_chunks) =
                match self.inner.head.mmap_head_chunks_locked(&self.inner.chunks) {
                    Ok((written, pending)) => (Ok(written), pending),
                    Err(error) => {
                        self.inner.mark_failed();
                        let pending = self
                            .inner
                            .chunks
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take_pending_sync();
                        (Err(error), pending)
                    }
                };
            let ticket = if pending_chunks.is_empty() {
                None
            } else {
                match self.inner.start_rotation_sync() {
                    Ok(ticket) => Some(ticket),
                    Err(error) => {
                        self.inner.mark_failed();
                        return Err(error);
                    }
                }
            };
            (result, pending_chunks, ticket)
        };
        let synced = match ticket {
            Some(ticket) => self
                .inner
                .sync_rotated_unlocked(ticket, pending_chunks, Vec::new()),
            None => Ok(()),
        };
        let written = result?;
        synced?;
        Ok(written)
    }

    // The timer's m-mapping. Like Go, whose chunk write errors panic
    // (head_append.go:2408 at bd517f66), a failure disables writes: a partly
    // written chunk file must not be appended to. The next call that finds
    // writes disabled returns the error.
    fn mmap_in_background(&self) {
        let (pending_chunks, ticket) = {
            let Ok(_gc) = self.inner.gc_lock() else {
                return;
            };
            if self.inner.is_closed() || self.inner.is_failed() {
                return;
            }
            let pending_chunks = match self.inner.head.mmap_head_chunks_locked(&self.inner.chunks) {
                Ok((_, pending)) => pending,
                Err(error) => {
                    self.inner.record_background_error(error);
                    self.inner
                        .chunks
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take_pending_sync()
                }
            };
            if pending_chunks.is_empty() {
                return;
            }
            match self.inner.start_rotation_sync() {
                Ok(ticket) => (pending_chunks, ticket),
                Err(error) => {
                    self.inner.record_background_error(error);
                    return;
                }
            }
        };
        rotation_sync_point();
        let synced = pending_chunks.sync();
        let ok = synced.is_ok();
        if let Err(error) = synced {
            self.inner.record_background_error(error);
        }
        self.inner.finish_rotation_sync(ticket, ok);
    }

    /// Memory the head and its live views hold, computed now.
    pub fn memory_stats(&self) -> Result<crate::MemoryStats> {
        let _gate = self.inner.epoch_gate_read()?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        Ok(self.inner.head.memory_stats())
    }

    /// The blocks currently published to new views.
    pub fn store(&self) -> Result<Arc<Store>> {
        let _gate = self.inner.epoch_gate_read()?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        Ok(Arc::clone(&self.inner.db_bounds_read()?.store))
    }
}

const POOLED_BATCHES: usize = 8;

impl Inner {
    fn batch(&self) -> Batch {
        let mut batch = self
            .pool
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .unwrap_or_default();
        batch.generation = self.generations.fetch_add(1, Ordering::Relaxed);
        batch
    }

    fn kinds(&self) -> KindMap {
        self.kinds
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .unwrap_or_else(|| KindMap::with_hasher(RefBuildHasher))
    }

    fn recycle_kinds(&self, mut kinds: KindMap) {
        if kinds.capacity() > 4096 {
            return;
        }
        kinds.clear();
        if let Ok(mut pool) = self.kinds.lock()
            && pool.len() < POOLED_BATCHES
        {
            pool.push(kinds);
        }
    }

    fn take_commit_scratch(&self) -> CommitScratch {
        self.commit_scratch
            .lock()
            .ok()
            .and_then(|mut pool| pool.pop())
            .unwrap_or_default()
    }

    fn recycle_commit_scratch(&self, mut scratch: CommitScratch) {
        scratch.clear_for_reuse();
        if let Ok(mut pool) = self.commit_scratch.lock()
            && pool.len() < POOLED_BATCHES
        {
            pool.push(scratch);
        }
    }

    fn recycle(&self, batches: &mut Vec<Batch>) {
        let Ok(mut pool) = self.pool.lock() else {
            return;
        };
        for mut batch in batches.drain(..) {
            if pool.len() == POOLED_BATCHES {
                break;
            }
            batch.clear();
            pool.push(batch);
        }
    }

    fn stale_series_compaction_threshold(&self) -> f64 {
        f64::from_bits(
            self.stale_series_compaction_threshold
                .load(Ordering::Acquire),
        )
    }

    fn rotations(&self) -> Result<MutexGuard<'_, Rotations>> {
        self.rotations
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))
    }

    // The next ticket. Call under `wal_mtx` / `wbl_mtx` / `epoch_gate`.
    pub(super) fn rotation_ticket(&self) -> Result<u64> {
        Ok(self.rotations()?.next)
    }

    // A commit or compaction rotation syncs the segments it finished outside
    // locks, like Go's background sync of the previous segment.
    pub(super) fn start_rotation_sync(&self) -> Result<u64> {
        let mut rotations = self.rotations()?;
        let ticket = rotations.next;
        rotations.next += 1;
        rotations.pending.insert(ticket);
        Ok(ticket)
    }

    pub(super) fn finish_rotation_sync(&self, ticket: u64, synced: bool) {
        if let Ok(mut rotations) = self.rotations() {
            rotations.pending.remove(&ticket);
            rotations.failed |= !synced;
        }
        self.rotation_synced.notify_all();
    }

    // Sync deferred `chunks_head` files/dir and rotated WAL/WBL segments
    // outside locks, disabling writes if syncing fails and completing the
    // rotation ticket for `Db::sync` / `Db::close`.
    pub(super) fn sync_rotated_unlocked(
        &self,
        ticket: u64,
        chunks: crate::head::live::PendingChunkSync,
        rotated: Vec<std::fs::File>,
    ) -> Result<()> {
        rotation_sync_point();
        let synced = crate::compact::fail_point("sync rotated segment")
            .and_then(|()| chunks.sync())
            .and_then(|()| {
                rotated
                    .iter()
                    .try_for_each(|file| file.sync_all().map_err(crate::Error::from))
            });
        if synced.is_err() {
            self.mark_failed();
        }
        self.finish_rotation_sync(ticket, synced.is_ok());
        synced
    }

    // Wait until every commit holding a ticket below `target` synced its
    // segments.
    fn wait_for_rotations(&self, target: u64) -> Result<()> {
        let mut rotations = self.rotations()?;
        while rotations
            .pending
            .first()
            .is_some_and(|&ticket| ticket < target)
        {
            rotations = self
                .rotation_synced
                .wait(rotations)
                .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;
        }
        if rotations.failed {
            return Err(ErrorKind::WritesDisabled.into());
        }
        Ok(())
    }
}

// Go's sampleType: custom-bucket histograms are separate types, because V1
// records keep them apart and only a new batch preserves their order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Float,
    Histogram,
    CustomHistogram,
    FloatHistogram,
    CustomFloatHistogram,
}

impl Batch {
    fn clear(&mut self) {
        self.floats.clear();
        self.float_slots.clear();
        self.histograms.clear();
        self.histogram_slots.clear();
        self.float_histograms.clear();
        self.float_histogram_slots.clear();
        self.float_st_zeros.clear();
        self.histogram_st_zeros.clear();
        self.float_histogram_st_zeros.clear();
        self.exemplars.clear();
        self.exemplar_timestamps.clear();
        self.metadata.clear();
        self.metadata_slots.clear();
        self.generation = 0;
    }
}

// Builds a lazy view's series from the head, as of the view's epoch. Dropping
// the last handle of the view releases its epoch. Locks ONLY the touched
// `SeriesStripe` — zero global lock!
struct ViewSource {
    inner: std::sync::Weak<Inner>,
    epoch: u64,
    min_valid_time: i64,
    gc_cutoff: Option<i64>,
    gc_active_mint: Option<i64>,
}

impl crate::head::SeriesSource for ViewSource {
    fn series(&self, position: SlotId, epoch: u64) -> Option<crate::head::BuiltSeries> {
        let inner = self.inner.upgrade()?;
        let prepared = inner
            .head
            .prepare_series_for_view(
                position,
                epoch,
                self.min_valid_time,
                self.gc_cutoff,
                self.gc_active_mint,
            )
            .expect("a live view's series is published or kept")?;
        let built = match prepared {
            crate::head::live::PreparedSeries::Ready(built) => built,
            crate::head::live::PreparedSeries::Build(task) => {
                let options = inner.head.options_for_encoding();
                let workspace_used = inner.head.workspace_used();
                let built_task = task
                    .build(options, workspace_used)
                    .expect("a live view's series is published or kept");
                let (built, replaced) = inner.head.install_built_series(built_task, epoch);
                drop(replaced);
                built
            }
        };
        // This may drop the last handle, closing the database on this thread.
        drop(inner);
        Some(built)
    }

    fn series_batch(
        &self,
        positions: &[SlotId],
        epoch: u64,
        out: &mut [Option<crate::head::BuiltSeries>],
    ) -> usize {
        let Some(inner) = self.inner.upgrade() else {
            return 0;
        };
        if inner.head.is_closed() {
            drop(inner);
            return 0;
        }
        let count = out.len().min(positions.len());
        let mut pending = Vec::new();
        for (slot_idx, &position) in positions[..count].iter().enumerate() {
            match inner
                .head
                .prepare_series_for_view(
                    position,
                    epoch,
                    self.min_valid_time,
                    self.gc_cutoff,
                    self.gc_active_mint,
                )
                .expect("a live view's series is published or kept")
            {
                None => {
                    drop(inner);
                    return 0;
                }
                Some(crate::head::live::PreparedSeries::Ready(built)) => {
                    out[slot_idx] = Some(built);
                }
                Some(crate::head::live::PreparedSeries::Build(task)) => {
                    pending.push((slot_idx, task));
                }
            }
        }
        if !pending.is_empty() {
            let options = inner.head.options_for_encoding();
            let workspace_used = inner.head.workspace_used();
            let mut replaced = Vec::new();
            for (slot_idx, task) in pending {
                let built_task = task
                    .build(options, workspace_used)
                    .expect("a live view's series is published or kept");
                let (built, old) = inner.head.install_built_series(built_task, epoch);
                out[slot_idx] = Some(built);
                if let Some(old) = old {
                    replaced.push(old);
                }
            }
            drop(replaced);
        }
        drop(inner);
        count
    }
}

impl Drop for ViewSource {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            let released = inner.head.release_view(self.epoch);
            drop(released);
        }
    }
}

impl Drop for Appender {
    fn drop(&mut self) {
        let mut batches = std::mem::take(&mut self.batches);
        self.inner.recycle(&mut batches);
        if !self.closed_in_head {
            self.inner.appenders.close(self.id);
        }
        self.inner.recycle_kinds(std::mem::take(&mut self.kinds));
    }
}

impl Kind {
    fn of(value: &SampleValue) -> Self {
        match value {
            SampleValue::Float(_) => Self::Float,
            SampleValue::Histogram(h) if h.schema == CUSTOM_SCHEMA => Self::CustomHistogram,
            SampleValue::Histogram(_) => Self::Histogram,
            SampleValue::FloatHistogram(h) if h.schema == CUSTOM_SCHEMA => {
                Self::CustomFloatHistogram
            }
            SampleValue::FloatHistogram(_) => Self::FloatHistogram,
        }
    }
}

// Go's appendBatch: a series changing sample type starts a new batch, so the
// type-separated records keep each series's order.
#[derive(Default)]
struct Batch {
    floats: Vec<WalSample>,
    float_slots: Vec<SlotId>,
    histograms: Vec<WalSample>,
    histogram_slots: Vec<SlotId>,
    float_histograms: Vec<WalSample>,
    float_histogram_slots: Vec<SlotId>,
    // Parallel flags marking synthetic ST zero samples; kept empty unless at
    // least one synthetic zero sample is queued in the corresponding vector.
    float_st_zeros: Vec<bool>,
    histogram_st_zeros: Vec<bool>,
    float_histogram_st_zeros: Vec<bool>,
    exemplars: Vec<WalExemplar>,
    // Each exemplar's `has_timestamp`, which the WAL does not keep but Go's
    // commit-time duplicate check uses.
    exemplar_timestamps: Vec<bool>,
    metadata: Vec<WalMetadata>,
    metadata_slots: Vec<SlotId>,
    // Unique among live batches; marks this batch's entries in `Appender::kinds`.
    generation: u64,
}

/// One uncommitted transaction, like Go's `storage.Appender`.
///
/// Each append is checked against committed data and the head bounds captured
/// by the first append, and returns an error without changing the batch when
/// it is rejected. Conflicts inside the batch or with concurrent commits are
/// resolved on commit by dropping the later sample, like Go.
///
/// The appender is independent of the [`Db`] handle and can move to another thread.
pub struct Appender {
    inner: Arc<Inner>,
    bounds: Option<Bounds>,
    batches: Vec<Batch>,
    // Owner of the series this appender creates.
    id: u64,
    // Whether this appender has registered in `open_appenders` yet.
    touched_head: bool,
    // Whether `commit` or `rollback` already closed this appender in the tracker.
    closed_in_head: bool,
    // Go's typesInBatch, by series SlotId: (batch generation, kind).
    kinds: KindMap,
    // The head slot epoch `kinds` slots refer to.
    epoch: u64,
    discard_out_of_order: bool,
    // Highest sample timestamp queued per series in this uncommitted appender,
    // populated only when `enable_st_zero_sample` is enabled so repeated STs
    // within one batch do not queue duplicate out-of-order zero samples.
    batch_newest: std::collections::HashMap<u64, i64>,
    // Reusable scratch indices for sorting unsorted label slices with more
    // than `INLINE_LABEL_ORDER` non-empty labels without allocating Strings.
    label_scratch: Vec<usize>,
}

impl std::fmt::Debug for Appender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Appender").finish_non_exhaustive()
    }
}

/// Refuse a WAL directory whose next segment would not follow its checkpoint.
///
/// Go `wlog.NewSize` writes the segment after the last one, or segment 0
/// when there is none, and `Head.Init` replays from the checkpoint index plus
/// one. When no segment follows the checkpoint, the writer lands at or below
/// it and the next opening skips everything written: with no segment at all
/// (#113) or with segments left only below the checkpoint (#132). Writing
/// after the checkpoint instead would make outdated chunk snapshots
/// loadable, which Go and this crate keep on disk (#133), and would leave a
/// gap after the old segments, so the layout is refused before anything is
/// changed. A segment at the checkpoint index is enough: the writer then
/// starts right after it, as after a crash between checkpoint and
/// truncation.
fn refuse_writer_below_checkpoint(wal: &Path) -> Result<()> {
    let last = crate::wal_dir::refs_or_empty(wal)?
        .last()
        .map(|reference| reference.index);
    let Some(checkpoint) = crate::wal_dir::checkpoint_or_none(wal, true)? else {
        return Ok(());
    };
    let wal = wal.to_path_buf();
    let checkpoint = checkpoint.index;
    match last {
        None if checkpoint >= 0 => {
            Err(ErrorKind::CheckpointWithoutWalSegments { wal, checkpoint }.into())
        }
        // Go's writer starts at `last + 1`, at or below the checkpoint.
        Some(last_segment) if last_segment < checkpoint => {
            Err(ErrorKind::WalSegmentsBelowCheckpoint {
                wal,
                checkpoint,
                last_segment,
            }
            .into())
        }
        _ => Ok(()),
    }
}

// Go `bestEffortAppendSTZeroSample`: build the synthetic zero sample for a
// sample carrying start timestamp `st`, skipping invalid, stale, and gauge
// histogram cases.
fn st_zero_sample(
    st: i64,
    sample: &Sample<SampleValue>,
    store_st: bool,
) -> Option<Sample<SampleValue>> {
    if st >= sample.timestamp {
        return None;
    }
    let value = match &sample.value {
        SampleValue::Float(v) => {
            if v.to_bits() == crate::histogram_common::STALE_NAN {
                return None;
            }
            SampleValue::Float(0.0)
        }
        SampleValue::Histogram(h) => {
            if h.sum.to_bits() == crate::histogram_common::STALE_NAN
                || h.counter_reset_hint == crate::CounterResetHint::Gauge
            {
                return None;
            }
            SampleValue::Histogram(Box::new(Histogram {
                counter_reset_hint: crate::CounterResetHint::Reset,
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                custom_values: h.custom_values.clone(),
                ..Default::default()
            }))
        }
        SampleValue::FloatHistogram(h) => {
            if h.sum.to_bits() == crate::histogram_common::STALE_NAN
                || h.counter_reset_hint == crate::CounterResetHint::Gauge
            {
                return None;
            }
            SampleValue::FloatHistogram(Box::new(FloatHistogram {
                counter_reset_hint: crate::CounterResetHint::Reset,
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                custom_values: h.custom_values.clone(),
                ..Default::default()
            }))
        }
    };
    // Like Go (`head_append_v2.go`), when ST storage is enabled the zero
    // sample carries `st` as its own start timestamp so ST-capable chunks do
    // not encode a start-timestamp change before the real sample.
    Some(Sample {
        timestamp: st,
        start_timestamp: (store_st && st != 0).then_some(st),
        value,
    })
}

const INLINE_LABEL_ORDER: usize = 32;

/// Validated, sorted view over a caller's `&[(N, V)]` without allocating
/// owned `String`s: labels are only materialized into `Vec<(String, String)>`
/// when a series does not yet exist in the head.
enum LabelOrder {
    /// All non-empty-value labels are already in strictly ascending name order.
    InOrder { len: usize, has_empty: bool },
    /// Sorted indices of non-empty-value labels, inline on the stack.
    Inline {
        indices: [u32; INLINE_LABEL_ORDER],
        len: u8,
    },
    /// Sorted indices of non-empty-value labels stored in `Appender::label_scratch`.
    Scratch,
}

enum LabelPairsIter<'a, N, V> {
    Slice(std::slice::Iter<'a, (N, V)>),
    Filtered(std::slice::Iter<'a, (N, V)>),
    Inline {
        labels: &'a [(N, V)],
        indices: std::slice::Iter<'a, u32>,
    },
    Indexed {
        labels: &'a [(N, V)],
        indices: std::slice::Iter<'a, usize>,
    },
}

impl<N, V> Clone for LabelPairsIter<'_, N, V> {
    fn clone(&self) -> Self {
        match self {
            Self::Slice(iter) => Self::Slice(iter.clone()),
            Self::Filtered(iter) => Self::Filtered(iter.clone()),
            Self::Inline { labels, indices } => Self::Inline {
                labels,
                indices: indices.clone(),
            },
            Self::Indexed { labels, indices } => Self::Indexed {
                labels,
                indices: indices.clone(),
            },
        }
    }
}

impl<'a, N: AsRef<str>, V: AsRef<str>> Iterator for LabelPairsIter<'a, N, V> {
    type Item = (&'a str, &'a str);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Slice(iter) => iter
                .next()
                .map(|(name, value)| (name.as_ref(), value.as_ref())),
            Self::Filtered(iter) => loop {
                let (name, value) = iter.next()?;
                let value = value.as_ref();
                if !value.is_empty() {
                    return Some((name.as_ref(), value));
                }
            },
            Self::Inline { labels, indices } => {
                let &index = indices.next()?;
                let (name, value) = &labels[index as usize];
                Some((name.as_ref(), value.as_ref()))
            }
            Self::Indexed { labels, indices } => {
                let &index = indices.next()?;
                let (name, value) = &labels[index];
                Some((name.as_ref(), value.as_ref()))
            }
        }
    }
}

impl LabelOrder {
    fn len(&self, scratch: &[usize]) -> usize {
        match *self {
            Self::InOrder { len, .. } => len,
            Self::Inline { len, .. } => usize::from(len),
            Self::Scratch => scratch.len(),
        }
    }

    fn pairs<'a, N: AsRef<str>, V: AsRef<str>>(
        &'a self,
        labels: &'a [(N, V)],
        scratch: &'a [usize],
    ) -> LabelPairsIter<'a, N, V> {
        match self {
            Self::InOrder {
                has_empty: false, ..
            } => LabelPairsIter::Slice(labels.iter()),
            Self::InOrder {
                has_empty: true, ..
            } => LabelPairsIter::Filtered(labels.iter()),
            Self::Inline { indices, len } => LabelPairsIter::Inline {
                labels,
                indices: indices[..usize::from(*len)].iter(),
            },
            Self::Scratch => LabelPairsIter::Indexed {
                labels,
                indices: scratch.iter(),
            },
        }
    }

    fn to_owned_labels<N: AsRef<str>, V: AsRef<str>>(
        &self,
        labels: &[(N, V)],
        scratch: &[usize],
    ) -> Vec<(String, String)> {
        let mut owned = Vec::with_capacity(self.len(scratch));
        for (name, value) in self.pairs(labels, scratch) {
            owned.push((name.to_owned(), value.to_owned()));
        }
        owned
    }
}

fn sort_and_validate_indices<N: AsRef<str>, V: AsRef<str>, I: Copy>(
    labels: &[(N, V)],
    indices: &mut [I],
    to_usize: impl Fn(I) -> usize,
) -> Result<()> {
    indices.sort_unstable_by(|&a, &b| {
        labels[to_usize(a)]
            .0
            .as_ref()
            .cmp(labels[to_usize(b)].0.as_ref())
    });
    if let Some(pair) = indices
        .windows(2)
        .find(|pair| labels[to_usize(pair[0])].0.as_ref() == labels[to_usize(pair[1])].0.as_ref())
    {
        return Err(
            ErrorKind::DuplicateLabelName(labels[to_usize(pair[0])].0.as_ref().to_owned()).into(),
        );
    }
    if labels[to_usize(indices[0])].0.as_ref().is_empty() {
        return Err(ErrorKind::InvalidData("empty label name").into());
    }
    Ok(())
}

// Go `WithoutEmpty`, then sorting and duplicate-name validation without
// allocating `String`s for existing-series lookups.
fn prepare_labels<N: AsRef<str>, V: AsRef<str>>(
    labels: &[(N, V)],
    scratch: &mut Vec<usize>,
) -> Result<LabelOrder> {
    let mut len = 0usize;
    let mut has_empty = false;
    let mut sorted = true;
    let mut first_name: Option<&str> = None;
    let mut prev_name: Option<&str> = None;
    for (name, value) in labels {
        if value.as_ref().is_empty() {
            has_empty = true;
            continue;
        }
        let name = name.as_ref();
        if first_name.is_none() {
            first_name = Some(name);
        }
        if let Some(prev) = prev_name
            && name <= prev
        {
            sorted = false;
        }
        prev_name = Some(name);
        len += 1;
    }
    if len == 0 {
        return Err(ErrorKind::EmptyLabels.into());
    }
    if sorted {
        if first_name.is_some_and(str::is_empty) {
            return Err(ErrorKind::InvalidData("empty label name").into());
        }
        return Ok(LabelOrder::InOrder { len, has_empty });
    }
    if len <= INLINE_LABEL_ORDER && u32::try_from(labels.len()).is_ok() {
        let mut indices = [0u32; INLINE_LABEL_ORDER];
        let mut count = 0;
        for (index, (_, value)) in labels.iter().enumerate() {
            if !value.as_ref().is_empty() {
                indices[count] = index as u32;
                count += 1;
            }
        }
        debug_assert_eq!(count, len);
        sort_and_validate_indices(labels, &mut indices[..len], |i| i as usize)?;
        Ok(LabelOrder::Inline {
            indices,
            len: len as u8,
        })
    } else {
        scratch.clear();
        scratch.reserve(len);
        for (index, (_, value)) in labels.iter().enumerate() {
            if !value.as_ref().is_empty() {
                scratch.push(index);
            }
        }
        debug_assert_eq!(scratch.len(), len);
        sort_and_validate_indices(labels, scratch, |i| i)?;
        Ok(LabelOrder::Scratch)
    }
}

impl Appender {
    /// Drop out-of-order samples with [`ErrorKind::OutOfOrderSample`] for later
    /// appends, like Go `AppendOptions.DiscardOutOfOrder`.
    pub fn set_discard_out_of_order(&mut self, discard: bool) {
        self.discard_out_of_order = discard;
    }

    /// Append a float sample, like Go `Append`.
    ///
    /// `reference` is a hint from an earlier append; unknown references fall
    /// back to `labels`, whose empty values are dropped and which are sorted.
    pub fn append<N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        reference: Option<HeadSeriesRef>,
        labels: &[(N, V)],
        timestamp: i64,
        value: f64,
    ) -> Result<HeadSeriesRef> {
        self.append_sample(
            reference,
            labels,
            Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::Float(value),
            },
        )
    }

    /// Append an integer native histogram, like Go `AppendHistogram`.
    pub fn append_histogram<N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        reference: Option<HeadSeriesRef>,
        labels: &[(N, V)],
        timestamp: i64,
        histogram: Histogram,
    ) -> Result<HeadSeriesRef> {
        self.append_sample(
            reference,
            labels,
            Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::new(histogram)),
            },
        )
    }

    /// Append a float native histogram, like Go `AppendHistogram`.
    pub fn append_float_histogram<N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        reference: Option<HeadSeriesRef>,
        labels: &[(N, V)],
        timestamp: i64,
        histogram: FloatHistogram,
    ) -> Result<HeadSeriesRef> {
        self.append_sample(
            reference,
            labels,
            Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::FloatHistogram(Box::new(histogram)),
            },
        )
    }

    /// Append any sample with an optional start timestamp, like Go `AppenderV2.Append`.
    ///
    /// Start timestamps are kept on stored samples only with
    /// [`DbOptions::store_start_timestamps`]. With
    /// [`DbOptions::enable_start_timestamp_zero_sample`], a synthetic zero
    /// sample is best-effort appended at the start timestamp before the sample
    /// even when [`DbOptions::store_start_timestamps`] is false.
    pub fn append_sample<N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        reference: Option<HeadSeriesRef>,
        labels: &[(N, V)],
        mut sample: Sample<SampleValue>,
    ) -> Result<HeadSeriesRef> {
        let raw_st = sample.start_timestamp;
        if !self.inner.store_st {
            sample.start_timestamp = None;
        }
        let mut prepared = prepared_labels(reference, labels, &mut self.label_scratch);
        let mut validated = false;

        // One-time empty-head initialization under `epoch_gate.write()` (like
        // Go's `initAppender`), only when the head had no range when this
        // appender was created.
        if self.bounds.is_none() {
            let _gate = self.inner.epoch_gate_write()?;
            if self.inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if self.inner.is_failed() {
                drop(_gate);
                return Err(self.inner.disabled_error());
            }
            match &sample.value {
                SampleValue::Float(_) => {}
                SampleValue::Histogram(value) => validate_histogram(value)?,
                SampleValue::FloatHistogram(value) => validate_float_histogram(value)?,
            }
            validated = true;
            let window = self.inner.window();
            self.inner.head.init_time(sample.timestamp)?;
            let initialized = self
                .inner
                .head
                .bounds(window)
                .expect("initialized head range");
            self.inner
                .head
                .register_append_time(self.id, initialized.min_valid);
            self.bounds = Some(initialized);
        }
        let bounds = self.bounds.expect("bounds initialized");

        // Fast existing-series path with ZERO global `epoch_gate` lock:
        // once this appender has already registered `self.id` in `appenders`
        // (`self.touched_head == true`, registered under `epoch_gate.read()` on
        // the first sample) and has no `kinds` map to keep in sync with
        // `slot_epoch`, checking an existing series only needs 1 `RefStripe.read()`
        // + 1 `SeriesStripe.read()`. Any GC under `epoch_gate.write()` strictly
        // happens-after `appenders.open(self.id)` and serializes per-stripe via
        // `SeriesStripe[s].write()`, so `used[local] = self.id` is always visible
        // to GC before it can delete the series; if GC deleted the series first,
        // `!alive` misses here and falls through to the `epoch_gate.read()` path.
        let mut fast_checked = None;
        let mut precomputed_label: Option<(LabelOrder, u64, usize)> = None;
        if self.touched_head
            && self.kinds.is_empty()
            && (!self.inner.enable_st_zero_sample || raw_st.is_none())
        {
            if self.inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if self.inner.is_failed() {
                return Err(self.inner.disabled_error());
            }
            if !validated {
                match &sample.value {
                    SampleValue::Float(_) => {}
                    SampleValue::Histogram(value) => validate_histogram(value)?,
                    SampleValue::FloatHistogram(value) => validate_float_histogram(value)?,
                }
                validated = true;
            }
            if bounds.window == 0 && sample.timestamp < bounds.min_valid {
                return Err(ErrorKind::OutOfBounds.into());
            }
            let generation = self.batches.last().expect("appender batch").generation;
            let by_ref = if let Some(hint) = reference {
                let raw_ref = hint.get();
                self.inner
                    .head
                    .with_resolved_read(raw_ref, |stripe, slot| {
                        if self.inner.is_closed() {
                            return Ok(None);
                        }
                        // Hazard 4: if unlocked GC is in flight and this slot is
                        // doomed on an unvisited stripe, do NOT call `mark_used`
                        // (which would resurrect a zombie ref); fall through to
                        // `get_or_create_with_pending` to eagerly evict + allocate
                        // a fresh reference.
                        if let Some(gc_mint) = self.inner.head.active_gc_mint_for_stripe(stripe)
                            && self
                                .inner
                                .head
                                .is_doomed_by_gc(stripe, slot.local(), gc_mint)
                        {
                            return Ok(None);
                        }
                        check_and_mark_in_stripe(
                            &self.inner.head,
                            stripe,
                            raw_ref,
                            slot,
                            &mut sample,
                            bounds,
                            raw_st,
                            self.id,
                            generation,
                            &self.kinds,
                            &mut self.touched_head,
                            self.discard_out_of_order,
                            self.inner.enable_st_zero_sample,
                            self.inner.store_st,
                            &self.batch_newest,
                        )
                        .map(Some)
                    })
                    .transpose()?
                    .flatten()
            } else {
                None
            };
            if let Some(checked) = by_ref {
                fast_checked = Some(checked);
            } else if !self.inner.is_closed() {
                let order = label_order(labels, prepared.take(), &mut self.label_scratch)?;
                let len = order.len(&self.label_scratch);
                let pairs = order.pairs(labels, &self.label_scratch);
                let (hash, s) = self.inner.head.hash_labels(len, pairs.clone());
                let by_labels = self
                    .inner
                    .head
                    .with_resolved_label_read(hash, s, len, pairs, |stripe, r, slot| {
                        if self.inner.is_closed() {
                            return Ok(None);
                        }
                        if let Some(gc_mint) = self.inner.head.active_gc_mint_for_stripe(stripe)
                            && self
                                .inner
                                .head
                                .is_doomed_by_gc(stripe, slot.local(), gc_mint)
                        {
                            return Ok(None);
                        }
                        check_and_mark_in_stripe(
                            &self.inner.head,
                            stripe,
                            r,
                            slot,
                            &mut sample,
                            bounds,
                            raw_st,
                            self.id,
                            generation,
                            &self.kinds,
                            &mut self.touched_head,
                            self.discard_out_of_order,
                            self.inner.enable_st_zero_sample,
                            self.inner.store_st,
                            &self.batch_newest,
                        )
                        .map(Some)
                    })
                    .transpose()?
                    .flatten();
                if let Some(checked) = by_labels {
                    fast_checked = Some(checked);
                } else {
                    precomputed_label = Some((order, hash, s));
                }
            }
        }

        // Concurrent striped path under `epoch_gate.read()` (Rank 3):
        // first sample of a batch, histogram batches, ST-zero, and brand-new
        // series creation (which takes ONLY 1 `SeriesStripe.write()`, ZERO
        // global write lock!).
        let (reference, position, previous, zero_sample) = if let Some(checked) = fast_checked {
            checked
        } else {
            let _gate = self.inner.epoch_gate_read()?;
            if self.inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if self.inner.is_failed() {
                drop(_gate);
                return Err(self.inner.disabled_error());
            }
            if !validated {
                match &sample.value {
                    SampleValue::Float(_) => {}
                    SampleValue::Histogram(value) => validate_histogram(value)?,
                    SampleValue::FloatHistogram(value) => validate_float_histogram(value)?,
                }
            }
            // Go fails fast before creating the series when OOO is disabled.
            if bounds.window == 0 && sample.timestamp < bounds.min_valid {
                return Err(ErrorKind::OutOfBounds.into());
            }
            // Rebuild `kinds` outside any stripe lock if head GC renumbered slots.
            let current_epoch = self.inner.head.slot_epoch();
            if current_epoch != self.epoch {
                self.epoch = current_epoch;
                self.kinds.clear();
                let batch = self.batches.last().expect("appender batch");
                for entry in batch.histograms.iter().chain(&batch.float_histograms) {
                    if let Some(slot) = self.inner.head.position(entry.reference) {
                        self.kinds
                            .insert(slot, (batch.generation, Kind::of(&entry.sample.value)));
                    }
                }
            }

            let generation = self.batches.last().expect("appender batch").generation;
            // Fast path 1: resolve existing series by reference (Cycle-breaker (a)).
            let by_ref = if precomputed_label.is_none()
                && let Some(hint) = reference
            {
                let raw_ref = hint.get();
                self.inner
                    .head
                    .with_resolved_read(raw_ref, |stripe, slot| {
                        // Hazard 4: never resurrect a doomed slot on an unvisited
                        // stripe during unlocked GC.
                        if let Some(gc_mint) = self.inner.head.active_gc_mint_for_stripe(stripe)
                            && self
                                .inner
                                .head
                                .is_doomed_by_gc(stripe, slot.local(), gc_mint)
                        {
                            return Ok(None);
                        }
                        check_and_mark_in_stripe(
                            &self.inner.head,
                            stripe,
                            raw_ref,
                            slot,
                            &mut sample,
                            bounds,
                            raw_st,
                            self.id,
                            generation,
                            &self.kinds,
                            &mut self.touched_head,
                            self.discard_out_of_order,
                            self.inner.enable_st_zero_sample,
                            self.inner.store_st,
                            &self.batch_newest,
                        )
                        .map(Some)
                    })
                    .transpose()?
                    .flatten()
            } else {
                None
            };

            if let Some(checked) = by_ref {
                checked
            } else {
                let (order, hash, s) = match precomputed_label {
                    Some(pre) => pre,
                    None => {
                        let order = label_order(labels, prepared.take(), &mut self.label_scratch)?;
                        let len = order.len(&self.label_scratch);
                        let pairs = order.pairs(labels, &self.label_scratch);
                        let (hash, s) = self.inner.head.hash_labels(len, pairs);
                        (order, hash, s)
                    }
                };
                let len = order.len(&self.label_scratch);
                let pairs = order.pairs(labels, &self.label_scratch);
                // Fast path 2: existing series by labels under 1 `SeriesStripe[s].read()`.
                let by_labels = self
                    .inner
                    .head
                    .with_resolved_label_read(hash, s, len, pairs.clone(), |stripe, r, slot| {
                        if let Some(gc_mint) = self.inner.head.active_gc_mint_for_stripe(stripe)
                            && self
                                .inner
                                .head
                                .is_doomed_by_gc(stripe, slot.local(), gc_mint)
                        {
                            return Ok(None);
                        }
                        check_and_mark_in_stripe(
                            &self.inner.head,
                            stripe,
                            r,
                            slot,
                            &mut sample,
                            bounds,
                            raw_st,
                            self.id,
                            generation,
                            &self.kinds,
                            &mut self.touched_head,
                            self.discard_out_of_order,
                            self.inner.enable_st_zero_sample,
                            self.inner.store_st,
                            &self.batch_newest,
                        )
                        .map(Some)
                    })
                    .transpose()?
                    .flatten();
                if let Some(checked) = by_labels {
                    checked
                } else {
                    // Slow path: create new series under ONLY `SeriesStripe[s].write()`
                    // (pushing `WalSeries` into `pending_series` before releasing the
                    // stripe lock so `#20553` is preserved!).
                    let owner_id = self.id;
                    let inner = &self.inner;
                    let scratch = &self.label_scratch;
                    inner.head.get_or_create_with_pending(
                        hash,
                        s,
                        len,
                        pairs,
                        || order.to_owned_labels(labels, scratch),
                        |definition| inner.push_pending_series(owner_id, definition),
                        |stripe, r, slot| {
                            check_and_mark_in_stripe(
                                &inner.head,
                                stripe,
                                r,
                                slot,
                                &mut sample,
                                bounds,
                                raw_st,
                                owner_id,
                                generation,
                                &self.kinds,
                                &mut self.touched_head,
                                self.discard_out_of_order,
                                inner.enable_st_zero_sample,
                                inner.store_st,
                                &self.batch_newest,
                            )
                        },
                    )?
                }
            }
        };

        let kind = Kind::of(&sample.value);
        // Go's getCurrentBatch records only histogram types: histograms after
        // floats continue a batch, floats after histograms or a change between
        // histogram types start a new one.
        let new_batch = match (previous, kind) {
            (Some(previous), kind) if previous == kind => false,
            (None, _) => false,
            (Some(_), _) => true,
        };
        if new_batch {
            self.batches.push(self.inner.batch());
        }
        let batch = self.batches.last_mut().expect("appender batch");
        if kind != Kind::Float {
            self.kinds.insert(position, (batch.generation, kind));
        }
        if self.inner.enable_st_zero_sample {
            self.batch_newest
                .entry(reference)
                .and_modify(|newest| *newest = (*newest).max(sample.timestamp))
                .or_insert(sample.timestamp);
        }
        let (target, slots, flags) = match kind {
            Kind::Float => (
                &mut batch.floats,
                &mut batch.float_slots,
                &mut batch.float_st_zeros,
            ),
            Kind::Histogram | Kind::CustomHistogram => (
                &mut batch.histograms,
                &mut batch.histogram_slots,
                &mut batch.histogram_st_zeros,
            ),
            Kind::FloatHistogram | Kind::CustomFloatHistogram => (
                &mut batch.float_histograms,
                &mut batch.float_histogram_slots,
                &mut batch.float_histogram_st_zeros,
            ),
        };
        if let Some(zero) = zero_sample {
            if flags.len() < target.len() {
                flags.resize(target.len(), false);
            }
            target.push(WalSample {
                reference,
                sample: zero,
            });
            slots.push(position);
            flags.push(true);
        }
        target.push(WalSample { reference, sample });
        slots.push(position);
        if !flags.is_empty() {
            flags.push(false);
        }
        Ok(HeadSeriesRef::from_raw(reference))
    }

    /// Append an exemplar to an existing series, like Go `AppendExemplar`.
    ///
    /// Duplicates of the series's newest exemplar are accepted as no-ops.
    /// Storage disabled by [`ReplayOptions::max_exemplars`] accepts and drops it.
    pub fn append_exemplar<N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        reference: Option<HeadSeriesRef>,
        labels: &[(N, V)],
        exemplar: crate::Exemplar,
    ) -> Result<HeadSeriesRef> {
        let prepared = prepared_labels(reference, labels, &mut self.label_scratch);
        let _gate = self.inner.epoch_gate_read()?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        if self.inner.is_failed() {
            drop(_gate);
            return Err(self.inner.disabled_error());
        }
        // Like the series labels, empty values are dropped.
        let mut exemplar_labels = exemplar.labels;
        exemplar_labels.retain(|(_, value)| !value.is_empty());
        exemplar_labels.sort_unstable();
        let has_timestamp = exemplar.has_timestamp;
        let timestamp = exemplar.timestamp;
        let value = exemplar.value;
        let exemplars_enabled = self.inner.head.exemplars_enabled();
        let mut entry_to_push: Option<WalExemplar> = None;

        let check_in_stripe = |stripe: &crate::head::live::SeriesStripe,
                               r: u64,
                               slot: SlotId,
                               touched_head: &mut bool,
                               exemplar_labels: &mut Vec<(String, String)>,
                               entry_to_push: &mut Option<WalExemplar>|
         -> Result<Option<u64>> {
            // Hazard 4: treat a doomed slot on an unvisited stripe as already
            // deleted so exemplars never resurrect a GC'd series.
            if let Some(gc_mint) = self.inner.head.active_gc_mint_for_stripe(stripe)
                && self
                    .inner
                    .head
                    .is_doomed_by_gc(stripe, slot.local(), gc_mint)
            {
                return Ok(None);
            }
            if !exemplars_enabled {
                return Ok(Some(r));
            }
            let entry = WalExemplar {
                reference: r,
                timestamp,
                value,
                labels: std::mem::take(exemplar_labels),
            };
            match self.inner.head.check_exemplar_in_stripe(
                stripe,
                slot.local(),
                &entry,
                has_timestamp,
            ) {
                Err(error) if matches!(error.kind(), ErrorKind::DuplicateExemplar) => {
                    return Ok(Some(r));
                }
                result => result?,
            }
            // Go `updateExemplarTimestamp`: protect the series from head GC
            // before the exemplar is committed; rollback does not undo it.
            stripe.protect_exemplar(slot.local_u32(), entry.timestamp);
            let first_touch = !std::mem::replace(touched_head, true);
            self.inner
                .head
                .mark_used_in_stripe(stripe, slot.local(), self.id, first_touch);
            *entry_to_push = Some(entry);
            Ok(Some(r))
        };

        let found = if let Some(hint) = reference {
            let raw_ref = hint.get();
            self.inner
                .head
                .with_resolved_read(raw_ref, |stripe, slot| {
                    check_in_stripe(
                        stripe,
                        raw_ref,
                        slot,
                        &mut self.touched_head,
                        &mut exemplar_labels,
                        &mut entry_to_push,
                    )
                })
                .transpose()?
                .flatten()
        } else {
            None
        };
        let resolved_ref = if let Some(r) = found {
            r
        } else {
            let order = label_order(labels, prepared, &mut self.label_scratch)?;
            let len = order.len(&self.label_scratch);
            let pairs = order.pairs(labels, &self.label_scratch);
            let (hash, s) = self.inner.head.hash_labels(len, pairs.clone());
            self.inner
                .head
                .with_resolved_label_read(hash, s, len, pairs, |stripe, r, slot| {
                    check_in_stripe(
                        stripe,
                        r,
                        slot,
                        &mut self.touched_head,
                        &mut exemplar_labels,
                        &mut entry_to_push,
                    )
                })
                .transpose()?
                .flatten()
                .ok_or(ErrorKind::SeriesNotFound)?
        };
        drop(_gate);
        if let Some(entry) = entry_to_push {
            let batch = self.current();
            batch.exemplars.push(entry);
            batch.exemplar_timestamps.push(has_timestamp);
        }
        Ok(HeadSeriesRef::from_raw(resolved_ref))
    }

    /// Record metric metadata for an existing series, like Go `UpdateMetadata`.
    pub fn update_metadata<N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        reference: Option<HeadSeriesRef>,
        labels: &[(N, V)],
        metadata: Metadata,
    ) -> Result<HeadSeriesRef> {
        let prepared = prepared_labels(reference, labels, &mut self.label_scratch);
        let _gate = self.inner.epoch_gate_read()?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        if self.inner.is_failed() {
            drop(_gate);
            return Err(self.inner.disabled_error());
        }
        let mut metadata = Some(metadata);
        let mut entry_to_push: Option<(SlotId, WalMetadata)> = None;

        let check_in_stripe = |stripe: &crate::head::live::SeriesStripe,
                               r: u64,
                               slot: SlotId,
                               touched_head: &mut bool,
                               metadata: &mut Option<Metadata>,
                               entry_to_push: &mut Option<(SlotId, WalMetadata)>|
         -> Option<u64> {
            if let Some(gc_mint) = self.inner.head.active_gc_mint_for_stripe(stripe)
                && self
                    .inner
                    .head
                    .is_doomed_by_gc(stripe, slot.local(), gc_mint)
            {
                return None;
            }
            let md = metadata.take().expect("metadata");
            let entry = WalMetadata {
                reference: r,
                metric_type: md.metric_type,
                unit: md.unit,
                help: md.help,
            };
            // Like Go, only metadata differing from the committed one is logged.
            if LiveHead::metadata_changed_in_stripe(stripe, slot.local(), &entry) {
                let first_touch = !std::mem::replace(touched_head, true);
                self.inner
                    .head
                    .mark_used_in_stripe(stripe, slot.local(), self.id, first_touch);
                *entry_to_push = Some((slot, entry));
            }
            Some(r)
        };

        let found = if let Some(hint) = reference {
            let raw_ref = hint.get();
            self.inner
                .head
                .with_resolved_read(raw_ref, |stripe, slot| {
                    check_in_stripe(
                        stripe,
                        raw_ref,
                        slot,
                        &mut self.touched_head,
                        &mut metadata,
                        &mut entry_to_push,
                    )
                })
                .flatten()
        } else {
            None
        };
        let resolved_ref = if let Some(r) = found {
            r
        } else {
            let order = label_order(labels, prepared, &mut self.label_scratch)?;
            let len = order.len(&self.label_scratch);
            let pairs = order.pairs(labels, &self.label_scratch);
            let (hash, s) = self.inner.head.hash_labels(len, pairs.clone());
            self.inner
                .head
                .with_resolved_label_read(hash, s, len, pairs, |stripe, r, slot| {
                    check_in_stripe(
                        stripe,
                        r,
                        slot,
                        &mut self.touched_head,
                        &mut metadata,
                        &mut entry_to_push,
                    )
                })
                .flatten()
                .ok_or(ErrorKind::SeriesNotFound)?
        };
        drop(_gate);
        if let Some((slot, entry)) = entry_to_push {
            let batch = self.current();
            batch.metadata.push(entry);
            batch.metadata_slots.push(slot);
        }
        Ok(HeadSeriesRef::from_raw(resolved_ref))
    }

    fn current(&mut self) -> &mut Batch {
        self.batches.last_mut().expect("appender batch")
    }

    /// Write the batch to the WAL and WBL and publish it to later views.
    ///
    /// Records follow Go's order: new series, then per batch metadata, floats,
    /// histograms, float histograms and exemplars, in one WAL write. Samples
    /// that conflict with data committed since they were appended are dropped
    /// silently. Accepted out-of-order samples then go to the WBL.
    ///
    /// Any failure disables later writes. When the WAL write fails, nothing is
    /// applied, though part of the batch may be on disk. When the WBL write
    /// fails, the batch — including its out-of-order samples, as building the
    /// WBL records m-maps full out-of-order chunks first, like Go's
    /// `headAppenderBase.Commit` — is already applied in memory and stays
    /// visible to later views, while un-m-mapped out-of-order samples are
    /// absent from the WBL on reopen. Go logs that WBL error and returns
    /// success instead.
    ///
    /// A WAL or WBL segment this commit finished is synced after the lock is
    /// released, so other appenders do not wait for that fsync, as Go syncs
    /// it in the background. If that sync fails, the batch stays applied,
    /// the commit fails and later writes are disabled; Go only logs it.
    pub fn commit(mut self) -> Result<()> {
        let mut batches = std::mem::take(&mut self.batches);
        let result = self.commit_batches(&mut batches, None);
        // Dropping the appender returns the emptied batches to the pool.
        self.batches = batches;
        result
    }

    /// Like [`Self::commit`], returning [`CommitStats`] describing samples
    /// dropped at commit time, matching Go's `CommitStatsReporter`.
    ///
    /// [`Self::commit`] avoids collecting or allocating per-series drop stats.
    pub fn commit_with_stats(mut self) -> Result<CommitStats> {
        let mut batches = std::mem::take(&mut self.batches);
        let mut collector = CommitStatsCollector::default();
        let result = self.commit_batches(&mut batches, Some(&mut collector));
        // Dropping the appender returns the emptied batches to the pool.
        self.batches = batches;
        result.map(|()| collector.into_stats())
    }

    fn commit_batches(
        &mut self,
        batches: &mut [Batch],
        mut stats: Option<&mut CommitStatsCollector>,
    ) -> Result<()> {
        // RAII guard so even a panic between taking a rotation ticket and
        // running `sync_rotated_unlocked` never strands `Db::sync`/`Db::close`.
        struct RotationTicketGuard<'a> {
            inner: &'a Inner,
            ticket: Option<u64>,
        }
        impl Drop for RotationTicketGuard<'_> {
            fn drop(&mut self) {
                if let Some(ticket) = self.ticket.take() {
                    self.inner.mark_failed();
                    self.inner.finish_rotation_sync(ticket, false);
                }
            }
        }

        let inner = Arc::clone(&self.inner);
        if inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        // Step 0: Pre-encode WAL sample/metadata/exemplar records and partition
        // items by stripe outside ALL locks when no ST-zero filtering is needed.
        let mut records = Vec::new();
        records.push(Vec::new());
        let pre_encoded = !has_st_zeros(batches);
        let mut scratch = inner.take_commit_scratch();
        let mut exemplars = Vec::new();
        let mut exemplar_timestamps = Vec::new();
        let mut metadata_count = 0u64;
        if pre_encoded {
            encode_batch_records(batches, inner.store_st, &mut records);
            partition_batches_into_scratch(
                batches,
                &mut scratch,
                &mut exemplars,
                &mut exemplar_timestamps,
                &mut metadata_count,
            );
        }

        // Step 1: Acquire `epoch_gate.read()` (Rank 3) — concurrent across all
        // committing threads, fenced only by ~2 µs `Db::view()` / GC / close!
        let gate = inner.epoch_gate_read()?;
        if inner.is_closed() {
            drop(gate);
            inner.recycle_commit_scratch(scratch);
            return Err(ErrorKind::Closed.into());
        }

        // Step 2: Acquire `wal_mtx` (Rank 4) ONLY for WAL append + per-stripe
        // ticket assignment (~10 µs!).
        let wal_rotated: Vec<std::fs::File>;
        let mut wal_ticket_guard = RotationTicketGuard {
            inner: &inner,
            ticket: None,
        };
        {
            let mut wal = inner.wal_lock()?;
            if wal.closed || inner.is_closed() {
                drop(wal);
                drop(gate);
                inner.recycle_commit_scratch(scratch);
                return Err(ErrorKind::Closed.into());
            }
            if inner.is_failed() {
                let err = wal.take_disabled_error(&inner.has_background_error);
                drop(wal);
                let notify_closed = inner.appenders.close_deferred(self.id);
                self.closed_in_head = true;
                drop(gate);
                inner.recycle_commit_scratch(scratch);
                if notify_closed {
                    inner.appenders.notify_all();
                }
                return Err(err);
            }
            // Rare `!pre_encoded` path (ST-zero samples): drain earlier
            // commits on touched stripes (Rank 4 -> Rank 16, strictly acyclic
            // because earlier commits already released `wal_mtx`!), filter
            // synthetic ST zeros under Rank 6 `.read()`, then encode WAL.
            if !pre_encoded {
                if let Some(bounds) = self.bounds {
                    let mut st_stripes: Vec<usize> = Vec::new();
                    for batch in batches.iter() {
                        for (slots, flags) in [
                            (&batch.float_slots, &batch.float_st_zeros),
                            (&batch.histogram_slots, &batch.histogram_st_zeros),
                            (
                                &batch.float_histogram_slots,
                                &batch.float_histogram_st_zeros,
                            ),
                        ] {
                            if flags.is_empty() {
                                continue;
                            }
                            for (&slot, &is_zero) in slots.iter().zip(flags.iter()) {
                                if is_zero {
                                    st_stripes.push(slot.stripe());
                                }
                            }
                        }
                    }
                    st_stripes.sort_unstable();
                    st_stripes.dedup();
                    for s in st_stripes {
                        inner
                            .head
                            .stripe_handle(s)
                            .wait_exact_ticket(wal.next_stripe_ticket[s]);
                    }
                    for batch in batches.iter_mut() {
                        for (samples, slots, flags) in [
                            (
                                &mut batch.floats,
                                &mut batch.float_slots,
                                &mut batch.float_st_zeros,
                            ),
                            (
                                &mut batch.histograms,
                                &mut batch.histogram_slots,
                                &mut batch.histogram_st_zeros,
                            ),
                            (
                                &mut batch.float_histograms,
                                &mut batch.float_histogram_slots,
                                &mut batch.float_histogram_st_zeros,
                            ),
                        ] {
                            if flags.is_empty() {
                                continue;
                            }
                            let mut write = 0;
                            for read in 0..samples.len() {
                                let keep = !flags[read]
                                    || matches!(
                                        inner.head.check(
                                            samples[read].reference,
                                            &samples[read].sample,
                                            &bounds,
                                        ),
                                        Ok(Placement::InOrder)
                                    );
                                if keep {
                                    if write != read {
                                        samples.swap(write, read);
                                        slots.swap(write, read);
                                        flags.swap(write, read);
                                    }
                                    write += 1;
                                }
                            }
                            samples.truncate(write);
                            slots.truncate(write);
                            flags.truncate(write);
                        }
                    }
                }
                encode_batch_records(batches, inner.store_st, &mut records);
                partition_batches_into_scratch(
                    batches,
                    &mut scratch,
                    &mut exemplars,
                    &mut exemplar_timestamps,
                    &mut metadata_count,
                );
            }
            // Pull own pending series + any pending series created by other
            // open appenders that this commit names (`#20553`), Rank 4 -> Rank 9.
            let series = if inner.pending_series_count.load(Ordering::Acquire) > 0 {
                take_commit_pending_series(&inner, self.id, &scratch, &exemplars)
            } else {
                Vec::new()
            };
            let start = if !series.is_empty() {
                records[0] = crate::wal_encode::series(&series);
                0
            } else {
                1
            };
            if start == records.len() {
                drop(wal);
                let notify_closed = inner.appenders.close_deferred(self.id);
                self.closed_in_head = true;
                drop(gate);
                inner.recycle_commit_scratch(scratch);
                if notify_closed {
                    inner.appenders.notify_all();
                }
                return Ok(());
            }
            if let Err(error) = wal
                .wal_mut()
                .and_then(|w| w.log_deferred(&records[start..]))
            {
                inner.mark_failed();
                drop(wal);
                let notify_closed = inner.appenders.close_deferred(self.id);
                self.closed_in_head = true;
                drop(gate);
                inner.recycle_commit_scratch(scratch);
                if notify_closed {
                    inner.appenders.notify_all();
                }
                return Err(error);
            }
            wal_rotated = wal
                .wal
                .as_mut()
                .map(WalWriter::take_rotated)
                .unwrap_or_default();
            if !wal_rotated.is_empty() {
                match inner.start_rotation_sync() {
                    Ok(ticket) => wal_ticket_guard.ticket = Some(ticket),
                    Err(error) => {
                        inner.mark_failed();
                        drop(wal);
                        let notify_closed = inner.appenders.close_deferred(self.id);
                        self.closed_in_head = true;
                        drop(gate);
                        inner.recycle_commit_scratch(scratch);
                        if notify_closed {
                            inner.appenders.notify_all();
                        }
                        return Err(error);
                    }
                }
            }
            scratch.tickets.clear();
            scratch.tickets.reserve(scratch.touched_stripes.len());
            for &s in &scratch.touched_stripes {
                let t = wal.next_stripe_ticket[s];
                wal.next_stripe_ticket[s] = t + 1;
                scratch.tickets.push((s, t));
            }
        };
        // `wal_mtx` is now DROPPED! Other commits can immediately log to WAL
        // while we apply to our touched stripes in parallel!

        // Step 3: Apply per-stripe in ascending stripe order via RAII
        // `TicketGuard` (strictly drains all remaining tickets on error/panic!).
        let epoch = inner.head.ensure_mutating_epoch();
        let newest_view_epoch = inner.head.newest_view_epoch();
        let min_valid_time = inner.head.min_valid_time();
        let built_gc_cutoff = inner
            .head
            .current_built_gc_cutoff()
            .or_else(|| inner.head.current_gc_cutoff());
        let mut ooo_samples: Vec<(u32, SlotId, WalSample)> = Vec::new();
        let mut made_newly_visible = false;
        let has_stripe_work = !scratch.tickets.is_empty();
        let mut apply_result: Result<()> = Ok(());
        let mut commit_batch = inner.head.begin_commit_batch(min_valid_time);
        {
            let mut ticket_guard = TicketGuard::new(&inner, &scratch.tickets);
            while let Some((s, ticket)) = ticket_guard.next_stripe() {
                inner.head.stripe_handle(s).wait_ticket(ticket);
                let has_stats = stats.is_some();
                let mut drop_cb =
                    |reference: u64, labels: &Arc<[(String, String)]>, kind: CommitDropKind| {
                        if let Some(collector) = stats.as_deref_mut() {
                            collector.record_drop(reference, labels, kind);
                        }
                    };
                let cb: Option<crate::head::live::CommitDropFn<'_>> =
                    if has_stats { Some(&mut drop_cb) } else { None };
                let step = inner.head.apply_stripe_commit_items(
                    s,
                    &mut scratch.buckets[s],
                    &mut commit_batch,
                    epoch,
                    newest_view_epoch,
                    min_valid_time,
                    built_gc_cutoff,
                    self.bounds.as_ref(),
                    &mut ooo_samples,
                    &mut made_newly_visible,
                    cb,
                );
                match step {
                    Ok(()) => ticket_guard.complete_current(),
                    Err(err) => {
                        apply_result = Err(err);
                        break;
                    }
                }
            }
            // `ticket_guard` drops here, draining any remaining tickets on Err or panic!
        }
        if let Err(err) = inner
            .head
            .finish_commit_batch(commit_batch, apply_result.is_ok())
            && apply_result.is_ok()
        {
            apply_result = Err(err);
        }

        // Step 4: Metadata stats, exemplars, visibility invalidation, and OOO WBL.
        let mut wbl_rotated: Vec<std::fs::File> = Vec::new();
        let mut pending_chunks = crate::head::live::PendingChunkSync::default();
        let mut wbl_ticket_guard = RotationTicketGuard {
            inner: &inner,
            ticket: None,
        };
        let has_exemplars = !exemplars.is_empty();
        let has_ooo = !ooo_samples.is_empty();
        if apply_result.is_ok() && metadata_count > 0 {
            apply_result = inner.head.record_metadata_commit(metadata_count);
        }
        if apply_result.is_ok() && has_exemplars {
            apply_result = inner.head.apply_exemplars(exemplars, &exemplar_timestamps);
        }
        if apply_result.is_ok() && has_ooo {
            let mut wbl = match inner.wbl_lock() {
                Ok(wbl) => wbl,
                Err(err) => {
                    apply_result = Err(err);
                    // Skip WBL body; finish rotation tickets & cleanup below.
                    let notify_closed = inner.appenders.close_deferred(self.id);
                    self.closed_in_head = true;
                    inner.mark_failed();
                    drop(gate);
                    inner.recycle_commit_scratch(scratch);
                    drop(records);
                    if notify_closed {
                        inner.appenders.notify_all();
                    }
                    if let Some(ticket) = wal_ticket_guard.ticket.take() {
                        let _ = inner.sync_rotated_unlocked(
                            ticket,
                            crate::head::live::PendingChunkSync::default(),
                            wal_rotated,
                        );
                    }
                    return apply_result;
                }
            };
            if wbl.wbl.is_none() {
                apply_result =
                    Err(ErrorKind::InvalidData("out-of-order sample without a WBL").into());
            } else {
                let has_stats = stats.is_some();
                let mut drop_cb =
                    |reference: u64, labels: &Arc<[(String, String)]>, kind: CommitDropKind| {
                        if let Some(collector) = stats.as_deref_mut() {
                            collector.record_drop(reference, labels, kind);
                        }
                    };
                let cb: Option<crate::head::live::CommitDropFn<'_>> =
                    if has_stats { Some(&mut drop_cb) } else { None };
                if ooo_samples.len() > 1 {
                    ooo_samples.sort_unstable_by_key(|(seq, _, _)| *seq);
                }
                let ordered_ooo: Vec<(SlotId, WalSample)> = ooo_samples
                    .into_iter()
                    .map(|(_, slot, entry)| (slot, entry))
                    .collect();
                match inner.head.apply_out_of_order_batch(
                    ordered_ooo,
                    &inner.chunks,
                    &mut wbl.last_out_of_order_reference,
                    inner.store_st,
                    epoch,
                    newest_view_epoch,
                    min_valid_time,
                    built_gc_cutoff,
                    &mut made_newly_visible,
                    cb,
                ) {
                    Ok((wbl_records, chunks_sync)) => {
                        pending_chunks = chunks_sync;
                        out_of_order_flush_point();
                        apply_result = wbl.wbl.as_mut().expect("WBL").log_deferred(&wbl_records);
                        wbl_rotated = wbl
                            .wbl
                            .as_mut()
                            .map(WalWriter::take_rotated)
                            .unwrap_or_default();
                    }
                    Err(err) => {
                        pending_chunks = inner
                            .chunks
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take_pending_sync();
                        apply_result = Err(err);
                    }
                }
                if !wbl_rotated.is_empty() || !pending_chunks.is_empty() {
                    match inner.start_rotation_sync() {
                        Ok(ticket) => wbl_ticket_guard.ticket = Some(ticket),
                        Err(err) => {
                            if apply_result.is_ok() {
                                apply_result = Err(err);
                            }
                        }
                    }
                }
            }
        }
        if made_newly_visible {
            inner.head.invalidate_visible();
        }
        if has_stripe_work || has_exemplars || has_ooo {
            inner.head.invalidate_view();
        }

        // Step 5: Record failure (Cycle-breaker (c): lock-free atomic!), close
        // appender in tracker, drop `epoch_gate.read()`, and ALWAYS sync any
        // acquired rotation tickets outside all locks!
        if apply_result.is_err() {
            inner.mark_failed();
        }
        let notify_closed = inner.appenders.close_deferred(self.id);
        self.closed_in_head = true;
        let wake_compactor = apply_result.is_ok()
            && inner.auto_compaction
            && inner.head.compactable(inner.chunk_range);
        drop(gate);
        inner.recycle_commit_scratch(scratch);
        drop(records);
        if notify_closed {
            inner.appenders.notify_all();
        }
        if wake_compactor {
            inner.compactor.wake();
        }
        let wal_synced = match wal_ticket_guard.ticket.take() {
            Some(ticket) => inner.sync_rotated_unlocked(
                ticket,
                crate::head::live::PendingChunkSync::default(),
                wal_rotated,
            ),
            None => Ok(()),
        };
        let wbl_synced = match wbl_ticket_guard.ticket.take() {
            Some(ticket) => inner.sync_rotated_unlocked(ticket, pending_chunks, wbl_rotated),
            None => Ok(()),
        };
        apply_result?;
        wal_synced?;
        wbl_synced
    }

    /// Discard the batch, like Go `Rollback`.
    ///
    /// Like Go, series created by its appends stay defined and their series
    /// records are written to the WAL; they stay invisible until they have
    /// samples. Dropping the appender discards the batch without writing.
    pub fn rollback(mut self) -> Result<()> {
        let _gate = self.inner.epoch_gate_read()?;
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        let result = {
            let mut wal = self.inner.wal_lock()?;
            if wal.closed || self.inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            if self.inner.is_failed() {
                return Err(wal.take_disabled_error(&self.inner.has_background_error));
            }
            self.inner.flush_series_locked(&mut wal, Some(self.id))
        };
        let notify_closed = self.inner.appenders.close_deferred(self.id);
        self.closed_in_head = true;
        drop(_gate);
        if notify_closed {
            self.inner.appenders.notify_all();
        }
        result
    }
}

fn partition_batches_into_scratch(
    batches: &mut [Batch],
    scratch: &mut CommitScratch,
    exemplars: &mut Vec<WalExemplar>,
    exemplar_timestamps: &mut Vec<bool>,
    metadata_count: &mut u64,
) {
    let mut seq = 0u32;
    for batch in batches.iter_mut() {
        exemplars.append(&mut batch.exemplars);
        exemplar_timestamps.append(&mut batch.exemplar_timestamps);
        for (entry, slot) in batch.metadata.drain(..).zip(batch.metadata_slots.drain(..)) {
            *metadata_count += 1;
            scratch.push(
                slot.stripe(),
                StripeCommitItem::Metadata {
                    slot,
                    entry: Some(entry),
                },
            );
        }
        for (samples, slots, flags) in [
            (
                &mut batch.floats,
                &mut batch.float_slots,
                &mut batch.float_st_zeros,
            ),
            (
                &mut batch.histograms,
                &mut batch.histogram_slots,
                &mut batch.histogram_st_zeros,
            ),
            (
                &mut batch.float_histograms,
                &mut batch.float_histogram_slots,
                &mut batch.float_histogram_st_zeros,
            ),
        ] {
            let mut flags_iter = flags.drain(..);
            for (entry, slot) in samples.drain(..).zip(slots.drain(..)) {
                let synthetic_st_zero = flags_iter.next().unwrap_or(false);
                let item_seq = seq;
                seq = seq.wrapping_add(1);
                scratch.push(
                    slot.stripe(),
                    StripeCommitItem::Sample {
                        slot,
                        entry: Some(entry),
                        synthetic_st_zero,
                        seq: item_seq,
                    },
                );
            }
        }
    }
    scratch.touched_stripes.sort_unstable();
}

// Pull pending series belonging to `owner` plus any pending series created by
// other open appenders that this commit names (`#20553`). Rank 9 (`pending_series`).
fn take_commit_pending_series(
    inner: &Inner,
    owner: u64,
    scratch: &CommitScratch,
    exemplars: &[WalExemplar],
) -> Vec<WalSeries> {
    let mut pending = inner
        .pending_series
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if pending.is_empty() {
        inner.pending_series_count.store(0, Ordering::Release);
        return Vec::new();
    }
    let others: std::collections::HashSet<u64, RefBuildHasher> = pending
        .iter()
        .filter(|(id, _)| *id != owner)
        .map(|(_, series)| series.reference)
        .collect();
    let mut borrowed_refs: std::collections::HashSet<u64, RefBuildHasher> =
        std::collections::HashSet::with_hasher(RefBuildHasher);
    if !others.is_empty() {
        for &s in &scratch.touched_stripes {
            for item in &scratch.buckets[s] {
                let reference = match item {
                    StripeCommitItem::Metadata {
                        entry: Some(entry), ..
                    } => entry.reference,
                    StripeCommitItem::Sample {
                        entry: Some(entry), ..
                    } => entry.reference,
                    _ => continue,
                };
                if others.contains(&reference) {
                    borrowed_refs.insert(reference);
                }
            }
        }
        for exemplar in exemplars {
            if others.contains(&exemplar.reference) {
                borrowed_refs.insert(exemplar.reference);
            }
        }
    }
    let mut own = Vec::new();
    let mut borrowed = Vec::new();
    let taken = pending.extract_if(.., |(id, series)| {
        *id == owner || borrowed_refs.contains(&series.reference)
    });
    for (id, series) in taken {
        if id == owner {
            own.push(series);
        } else {
            borrowed.push(series);
        }
    }
    inner
        .pending_series_count
        .store(pending.len(), Ordering::Release);
    own.extend(borrowed);
    own
}

type CheckedSample = (u64, SlotId, Option<Kind>, Option<Sample<SampleValue>>);

#[allow(clippy::too_many_arguments)]
fn check_and_mark_in_stripe(
    head: &LiveHead,
    stripe: &crate::head::live::SeriesStripe,
    reference: u64,
    position: SlotId,
    sample: &mut Sample<SampleValue>,
    bounds: Bounds,
    raw_st: Option<i64>,
    id: u64,
    generation: u64,
    kinds: &KindMap,
    touched_head: &mut bool,
    discard_out_of_order: bool,
    enable_st_zero_sample: bool,
    store_st: bool,
    batch_newest: &std::collections::HashMap<u64, i64>,
) -> Result<CheckedSample> {
    let first_touch = !std::mem::replace(touched_head, true);
    head.mark_used_in_stripe(stripe, position.local(), id, first_touch);
    let previous = if kinds.is_empty() {
        None
    } else {
        match kinds.get(&position).copied() {
            Some((owner, kind)) if owner == generation => Some(kind),
            _ => None,
        }
    };
    // Go turns a float stale marker into the batch's histogram type.
    if let SampleValue::Float(value) = sample.value
        && value.to_bits() == crate::histogram_common::STALE_NAN
    {
        match previous {
            Some(Kind::Histogram | Kind::CustomHistogram) => {
                sample.value = SampleValue::Histogram(Box::new(Histogram {
                    sum: value,
                    ..Default::default()
                }))
            }
            Some(Kind::FloatHistogram | Kind::CustomFloatHistogram) => {
                sample.value = SampleValue::FloatHistogram(Box::new(FloatHistogram {
                    sum: value,
                    ..Default::default()
                }))
            }
            _ => {}
        }
    }
    let placement = LiveHead::check_in_stripe(stripe, position.local(), sample, &bounds)?;
    if placement == Placement::OutOfOrder && discard_out_of_order {
        return Err(ErrorKind::OutOfOrderSample.into());
    }
    let zero_sample = if enable_st_zero_sample
        && let Some(st) = raw_st
        && st != 0
        && st >= bounds.min_valid
        && batch_newest
            .get(&reference)
            .is_none_or(|&newest| st > newest)
    {
        st_zero_sample(st, sample, store_st).filter(|zero| {
            // Reject OOO/duplicate ST zero samples even when an OOO window
            // is configured, matching Go `bestEffortAppendSTZeroSample`.
            matches!(
                LiveHead::check_in_stripe(stripe, position.local(), zero, &bounds),
                Ok(Placement::InOrder)
            )
        })
    } else {
        None
    };
    Ok((reference, position, previous, zero_sample))
}

fn has_st_zeros(batches: &[Batch]) -> bool {
    batches.iter().any(|batch| {
        !batch.float_st_zeros.is_empty()
            || !batch.histogram_st_zeros.is_empty()
            || !batch.float_histogram_st_zeros.is_empty()
    })
}

fn encode_batch_records(batches: &[Batch], store_st: bool, records: &mut Vec<Vec<u8>>) {
    for batch in batches {
        if !batch.metadata.is_empty() {
            records.push(crate::wal_encode::metadata(&batch.metadata));
        }
        if !batch.floats.is_empty() {
            records.push(crate::wal_encode::floats(&batch.floats, store_st));
        }
        for samples in [&batch.histograms, &batch.float_histograms] {
            if !samples.is_empty() {
                records.extend(crate::wal_encode::histograms(samples, store_st));
            }
        }
        if !batch.exemplars.is_empty() {
            records.push(crate::wal_encode::exemplars(&batch.exemplars));
        }
    }
}

// The validated label order of an append without a reference, built before
// acquiring locks. Errors are returned where the lookup needs the labels.
type PreparedLabels = Option<Result<LabelOrder>>;

fn prepared_labels<N: AsRef<str>, V: AsRef<str>>(
    reference: Option<HeadSeriesRef>,
    labels: &[(N, V)],
    scratch: &mut Vec<usize>,
) -> PreparedLabels {
    reference.is_none().then(|| prepare_labels(labels, scratch))
}

fn label_order<N: AsRef<str>, V: AsRef<str>>(
    labels: &[(N, V)],
    prepared: PreparedLabels,
    scratch: &mut Vec<usize>,
) -> Result<LabelOrder> {
    prepared.unwrap_or_else(|| prepare_labels(labels, scratch))
}

/// Whether an appended value repeats the stored one, like Go's `Equals`.
pub(crate) fn same_value(stored: &SampleValue, appended: &SampleValue) -> bool {
    match (stored, appended) {
        (SampleValue::Float(a), SampleValue::Float(b)) => a.to_bits() == b.to_bits(),
        (SampleValue::Histogram(a), SampleValue::Histogram(b)) => {
            a.schema == b.schema
                && a.count == b.count
                && a.sum.to_bits() == b.sum.to_bits()
                && (a.schema != CUSTOM_SCHEMA || a.custom_values == b.custom_values)
                && a.zero_threshold == b.zero_threshold
                && a.zero_count == b.zero_count
                && spans_match(&a.negative_spans, &b.negative_spans)
                && a.negative_buckets == b.negative_buckets
                && spans_match(&a.positive_spans, &b.positive_spans)
                && a.positive_buckets == b.positive_buckets
        }
        (SampleValue::FloatHistogram(a), SampleValue::FloatHistogram(b)) => {
            let bits = |x: &[f64], y: &[f64]| {
                x.len() == y.len() && x.iter().zip(y).all(|(x, y)| x.to_bits() == y.to_bits())
            };
            a.schema == b.schema
                && a.count.to_bits() == b.count.to_bits()
                && a.sum.to_bits() == b.sum.to_bits()
                && (a.schema != CUSTOM_SCHEMA || a.custom_values == b.custom_values)
                && a.zero_threshold == b.zero_threshold
                && a.zero_count.to_bits() == b.zero_count.to_bits()
                && spans_match(&a.negative_spans, &b.negative_spans)
                && bits(&a.negative_buckets, &b.negative_buckets)
                && spans_match(&a.positive_spans, &b.positive_spans)
                && bits(&a.positive_buckets, &b.positive_buckets)
        }
        _ => false,
    }
}

// Go `spansMatch`: zero-length spans merge their offsets into the next span.
fn spans_match(left: &[Span], right: &[Span]) -> bool {
    fn next(spans: &[Span], index: &mut usize) -> Option<Span> {
        let mut span = *spans.get(*index)?;
        *index += 1;
        if span.length == 0 {
            while let Some(following) = spans.get(*index) {
                *index += 1;
                span.offset = span.offset.wrapping_add(following.offset);
                if following.length != 0 {
                    span.length = following.length;
                    break;
                }
            }
        }
        Some(span)
    }
    let (mut i, mut j) = (0, 0);
    loop {
        match (next(left, &mut i), next(right, &mut j)) {
            (None, None) => return true,
            (Some(span), None) | (None, Some(span)) => {
                if span.length != 0 {
                    return false;
                }
                // Only empty spans remain on the longer side.
                let rest = if i < left.len() {
                    &left[i..]
                } else {
                    &right[j..]
                };
                return rest.iter().all(|span| span.length == 0);
            }
            (Some(a), Some(b)) if a.length == 0 && b.length == 0 => return true,
            (Some(a), Some(b)) if a != b => return false,
            _ => {}
        }
    }
}

const CUSTOM_SCHEMA: i32 = -53;

fn check_spans(spans: &[Span], buckets: usize) -> Result<()> {
    let mut count = 0usize;
    let mut end = 0i64;
    for (n, span) in spans.iter().enumerate() {
        if n > 0 && span.offset < 0 {
            return Err(ErrorKind::InvalidHistogram("span has a negative offset").into());
        }
        if n == 0 && span.offset == i32::MIN {
            return Err(ErrorKind::InvalidHistogram("span index out of range").into());
        }
        count += span.length as usize;
        end += i64::from(span.offset) + i64::from(span.length);
        if end - 1 > i64::from(i32::MAX) {
            return Err(ErrorKind::InvalidHistogram("span index out of range").into());
        }
    }
    if count != buckets {
        return Err(ErrorKind::InvalidHistogram("spans and buckets do not match").into());
    }
    Ok(())
}

fn check_custom_bounds(bounds: &[f64], spans: &[Span], buckets: usize) -> Result<()> {
    let mut previous = f64::NEG_INFINITY;
    for (i, &bound) in bounds.iter().enumerate() {
        if bound.is_nan() {
            return Err(ErrorKind::InvalidHistogram("custom bound is NaN").into());
        }
        if i > 0 && bound <= previous {
            return Err(ErrorKind::InvalidHistogram("custom bounds are not increasing").into());
        }
        previous = bound;
    }
    if previous == f64::INFINITY {
        return Err(ErrorKind::InvalidHistogram("explicit +Inf custom bound").into());
    }
    let mut count = 0usize;
    let mut length = 0i64;
    for span in spans {
        if span.offset < 0 {
            return Err(ErrorKind::InvalidHistogram("span has a negative offset").into());
        }
        count += span.length as usize;
        length += i64::from(span.length) + i64::from(span.offset);
    }
    if count != buckets {
        return Err(ErrorKind::InvalidHistogram("spans and buckets do not match").into());
    }
    if (bounds.len() as i64 + 1) < length {
        return Err(ErrorKind::InvalidHistogram("too few custom bounds for spans").into());
    }
    Ok(())
}

fn custom_layout(
    bounds: &[f64],
    positive: &[Span],
    buckets: usize,
    zero_threshold: f64,
    zero_nonzero: bool,
    negative: bool,
) -> Result<()> {
    check_custom_bounds(bounds, positive, buckets)?;
    if zero_nonzero {
        return Err(ErrorKind::InvalidHistogram("custom buckets with a zero count").into());
    }
    if zero_threshold != 0.0 {
        return Err(ErrorKind::InvalidHistogram("custom buckets with a zero threshold").into());
    }
    if negative {
        return Err(ErrorKind::InvalidHistogram("custom buckets with negative buckets").into());
    }
    Ok(())
}

/// Go `Histogram.Validate`.
fn validate_histogram(h: &Histogram) -> Result<()> {
    let deltas = |buckets: &[i64]| -> Result<u64> {
        let (mut last, mut total) = (0i64, 0u64);
        for &delta in buckets {
            let count = last.wrapping_add(delta);
            if count < 0 {
                return Err(ErrorKind::InvalidHistogram("negative bucket count").into());
            }
            last = count;
            total = total.wrapping_add(count as u64);
        }
        Ok(total)
    };
    let mut negative = 0;
    if h.schema == CUSTOM_SCHEMA {
        custom_layout(
            &h.custom_values,
            &h.positive_spans,
            h.positive_buckets.len(),
            h.zero_threshold,
            h.zero_count != 0,
            !h.negative_spans.is_empty() || !h.negative_buckets.is_empty(),
        )?;
    } else if (-4..=8).contains(&h.schema) {
        check_spans(&h.positive_spans, h.positive_buckets.len())?;
        check_spans(&h.negative_spans, h.negative_buckets.len())?;
        negative = deltas(&h.negative_buckets)?;
        if !h.custom_values.is_empty() {
            return Err(
                ErrorKind::InvalidHistogram("custom bounds with exponential schema").into(),
            );
        }
    } else {
        return Err(ErrorKind::InvalidHistogram("invalid schema").into());
    }
    let positive = deltas(&h.positive_buckets)?;
    let total = negative.wrapping_add(positive).wrapping_add(h.zero_count);
    if h.sum.is_nan() {
        if total > h.count {
            return Err(ErrorKind::InvalidHistogram("count below bucket observations").into());
        }
    } else if total != h.count {
        return Err(ErrorKind::InvalidHistogram("count does not match buckets").into());
    }
    Ok(())
}

/// Go `FloatHistogram.Validate`.
fn validate_float_histogram(h: &FloatHistogram) -> Result<()> {
    let absolute = |buckets: &[f64]| -> Result<()> {
        match buckets.iter().any(|&count| count < 0.0) {
            true => Err(ErrorKind::InvalidHistogram("negative bucket count").into()),
            false => Ok(()),
        }
    };
    if h.schema == CUSTOM_SCHEMA {
        custom_layout(
            &h.custom_values,
            &h.positive_spans,
            h.positive_buckets.len(),
            h.zero_threshold,
            h.zero_count != 0.0,
            !h.negative_spans.is_empty() || !h.negative_buckets.is_empty(),
        )?;
    } else if (-4..=8).contains(&h.schema) {
        check_spans(&h.positive_spans, h.positive_buckets.len())?;
        check_spans(&h.negative_spans, h.negative_buckets.len())?;
        absolute(&h.negative_buckets)?;
        if h.zero_count < 0.0 {
            return Err(ErrorKind::InvalidHistogram("negative zero bucket count").into());
        }
        if !h.custom_values.is_empty() {
            return Err(
                ErrorKind::InvalidHistogram("custom bounds with exponential schema").into(),
            );
        }
    } else {
        return Err(ErrorKind::InvalidHistogram("invalid schema").into());
    }
    if h.count < 0.0 {
        return Err(ErrorKind::InvalidHistogram("negative observation count").into());
    }
    absolute(&h.positive_buckets)
}

// Go `DB.Open`'s `RemoveTmpDirs` with `isTmpDir`, then `DeleteTempCheckpoints`,
// on `wal/` and the data directory. Like Go, a directory that cannot be read
// fails the open and an entry that cannot be removed is left behind; Go logs
// it. Unlike Go, this runs once the directory lock is held, so it cannot
// remove the temporary files of a database another process has open.
//
// As in Go, symlinks are neither followed nor checked: these names are the
// database's own, and anything a live path reaches through them is removed
// too (owner decision, #35). Running before `open_blocks` keeps the
// leftovers out of startup size retention, as in Go.
fn remove_tmp_dirs(root: &Path) -> Result<()> {
    for dir in [root.join("wal"), root.to_path_buf()] {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.as_encoded_bytes();
            let is_dir = entry.file_type().is_ok_and(|kind| kind.is_dir());
            if !(is_dir && is_tmp_dir(name)) && !is_temp_checkpoint(name) {
                continue;
            }
            // `os.RemoveAll` removes a file or a directory tree.
            let _ = if is_dir {
                std::fs::remove_dir_all(entry.path())
            } else {
                std::fs::remove_file(entry.path())
            };
        }
    }
    Ok(())
}

// Go `isTmpDir` without the directory check: a block ULID or a chunk snapshot
// name with a `.tmp-for-deletion`, `.tmp-for-creation` or legacy `.tmp`
// extension, which `filepath.Ext` takes from the last dot.
fn is_tmp_dir(name: &[u8]) -> bool {
    let Some(dot) = name.iter().rposition(|&byte| byte == b'.') else {
        return false;
    };
    let (stem, extension) = name.split_at(dot);
    if !matches!(
        extension,
        b".tmp-for-deletion" | b".tmp-for-creation" | b".tmp"
    ) {
        return false;
    }
    name.starts_with(b"chunk_snapshot.")
        || std::str::from_utf8(stem).is_ok_and(|stem| stem.parse::<crate::ulid::Ulid>().is_ok())
}

// Go `wlog.isTempDir`, which does not check that the entry is a directory.
fn is_temp_checkpoint(name: &[u8]) -> bool {
    name.starts_with(b"checkpoint.") && name.ends_with(b".tmp")
}

// The bytes of the head directories, which count against the size limit.
// Go's `BeyondSizeRetention` reads the head size only when there is a
// limit, so without one the directories are not walked.
fn head_size(root: &Path, max_bytes: i64) -> u64 {
    if max_bytes <= 0 {
        return 0;
    }
    ["wal", "wbl", "chunks_head"]
        .iter()
        .map(|dir| crate::wal_dir::dir_size(&root.join(dir)).unwrap_or(0))
        .sum()
}

// Go `DB.Open`'s block handling: delete compacted parents, deletable blocks
// and blocks beyond retention. Temporary directories are already gone.
fn open_blocks(root: &Path, options: &DbOptions) -> Result<Store> {
    // Go deletes the parents of every loadable block, not only of the ones
    // it keeps: after A to B to C, B names A and C names B, and both go. A
    // corrupt parent that a loadable child replaces goes too.
    let sort_newest_first = options.blocks_to_delete.is_none();
    let (store, doomed) = Store::open_with_excluded(root, sort_newest_first)?;
    let removed = !doomed.is_empty();
    delete_parents_first(doomed, delete_block)?;
    let store = if removed {
        // Drop the first store before reopening so its open segment descriptors
        // are not held alongside the reopened store's descriptors.
        drop(store);
        Store::open_with_excluded(root, sort_newest_first)?.0
    } else {
        store
    };
    let blocks = store.blocks();
    // Deliberately unlike Go (owner decision, #40): retention runs after the
    // compacted parents and deletable blocks are gone, so they do not count
    // against the size limit. Go can delete a merged child that a crash left
    // next to its parents, losing its data.
    if let Some(select) = &options.blocks_to_delete {
        // Pass blocks in lexical directory-name order and publish surviving
        // blocks through the same min-time sort as `Inner::reload` / Go
        // `reloadBlocks`.
        let mut dir_ordered: Vec<Arc<crate::Block>> = blocks.to_vec();
        dir_ordered.sort_by(|left, right| left.path().file_name().cmp(&right.path().file_name()));
        let ulids: std::collections::HashSet<String> = select(&dir_ordered).into_iter().collect();
        let (deleted, mut kept): (Vec<_>, Vec<_>) = dir_ordered
            .into_iter()
            .partition(|block| ulids.contains(&block.meta().ulid));
        if deleted.is_empty() {
            return Ok(store);
        }
        let paths: Vec<_> = deleted
            .iter()
            .map(|block| block.path().to_path_buf())
            .collect();
        drop(deleted);
        crate::block_order::sort(&mut kept, |block| block.meta().min_time);
        let next = Store::in_order(kept).with_warnings_of(&store);
        drop(store);
        for path in paths {
            delete_block(&path)?;
        }
        return Ok(next);
    }
    let mut order: Vec<usize> = (0..blocks.len()).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(blocks[i].meta().max_time));
    let metas: Vec<_> = order.iter().map(|&i| blocks[i].meta()).collect();
    let sizes: Vec<_> = order.iter().map(|&i| blocks[i].size()).collect();
    let max_bytes = effective_max_bytes(
        options.max_bytes,
        options.retention_max_percentage,
        options.fs_size.as_ref(),
        root,
    );
    let head_size = head_size(root, max_bytes);
    let expired: std::collections::BTreeSet<usize> = crate::compact::deletable(
        &metas,
        &sizes,
        options.retention_duration_ms,
        max_bytes,
        head_size,
    )
    .into_iter()
    .map(|position| order[position])
    .collect();
    if expired.is_empty() {
        return Ok(store);
    }
    let kept: Vec<_> = (0..blocks.len())
        .filter(|i| !expired.contains(i))
        .map(|i| Arc::clone(&blocks[i]))
        .collect();
    let paths: Vec<_> = expired
        .iter()
        .map(|&i| blocks[i].path().to_path_buf())
        .collect();
    // Preserve discovered order and any repeated metadata ULIDs, and keep
    // reporting directories discovery skipped.
    let next = Store::in_order(kept).with_warnings_of(&store);
    drop(store);
    for path in paths {
        delete_block(&path)?;
    }
    Ok(next)
}

// Delete blocks a parent before its children, as `Inner::sweep` does: a
// child's `meta.json` is what retires its parents, so after A to B to C,
// deleting B and then failing on A would load A again on the next open. Go
// deletes in map order, but a view held across both rewrites leaves the
// whole chain on disk here. Stops at the first error. A parent cycle falls
// back to the given order.
fn delete_parents_first(
    mut pending: Vec<crate::store::Unloaded>,
    mut delete: impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    while !pending.is_empty() {
        let next = {
            let waiting: std::collections::HashSet<&str> =
                pending.iter().map(|block| block.ulid.as_str()).collect();
            pending
                .iter()
                .position(|block| {
                    !block
                        .parents
                        .iter()
                        .any(|parent| waiting.contains(parent.as_str()))
                })
                .unwrap_or(0)
        };
        let block = pending.remove(next);
        delete(&block.path)?;
    }
    Ok(())
}

// Go `deleteBlocks`: rename to `<dir>.tmp-for-deletion`, sync the parent
// directory as Go's `fileutil.Replace` does, then remove. The sync makes the
// rename durable before a child that names this block can be deleted.
pub(crate) fn delete_block(path: &Path) -> Result<()> {
    let mut deleting = path.as_os_str().to_owned();
    deleting.push(".tmp-for-deletion");
    std::fs::rename(path, &deleting)?;
    if let Some(parent) = path.parent() {
        crate::head::live::sync_dir(parent)?;
    }
    std::fs::remove_dir_all(&deleting)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The background thread's compaction must not take the m-map error
    // before a caller sees it: with default options both run on one tick.
    #[test]
    fn background_compaction_leaves_the_mmap_error_to_callers() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-background-mmap-error-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(
            &path,
            DbOptions {
                head_chunks_mmap_interval: Some(std::time::Duration::from_secs(1)),
                auto_compaction: true,
                ..DbOptions::default()
            },
        )?;
        // A regular file where the head chunk directory goes.
        let _ = std::fs::remove_dir_all(path.join("chunks_head"));
        std::fs::write(path.join("chunks_head"), b"x")?;
        let mut app = db.appender();
        for scrape in 0..400 {
            app.append(None, &[("__name__", "m")], scrape * 15_000, 1.0)?;
        }
        app.commit()?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !db.inner.has_background_error.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "m-mapping did not fail"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // Compaction as if the compaction tick or a commit came now.
        db.inner.compactor.wake();
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut app = db.appender();
        let error = app
            .append(None, &[("__name__", "m")], 400 * 15_000, 1.0)
            .unwrap_err();
        assert!(matches!(error.kind(), ErrorKind::Io(_)), "{error:?}");
        drop(app);
        drop(db);
        std::fs::remove_dir_all(&path)?;
        Ok(())
    }

    #[test]
    fn retention_walks_the_head_only_with_a_size_limit() -> Result<()> {
        let path = std::env::temp_dir().join(format!("tsdb-rs-head-size-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(path.join("wal"))?;
        std::fs::write(path.join("wal").join("00000000"), [0; 16])?;
        let walks = || crate::wal_dir::DIR_SIZE_CALLS.with(std::cell::Cell::get);
        let before = walks();
        drop(open_blocks(&path, &DbOptions::default())?);
        assert_eq!(walks(), before);
        let limited = DbOptions {
            max_bytes: 1 << 30,
            ..DbOptions::default()
        };
        drop(open_blocks(&path, &limited)?);
        assert!(walks() > before);
        assert_eq!(head_size(&path, limited.max_bytes), 16);
        std::fs::remove_dir_all(&path)?;
        Ok(())
    }

    #[test]
    fn failed_ancillary_commit_disables_writes() -> Result<()> {
        let path = std::env::temp_dir().join(format!("tsdb-rs-ancillary-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        {
            // A rollback logs the series without samples.
            let db = Db::open(&path)?;
            let mut app = db.appender();
            app.append(None, &[("__name__", "m")], 1000, 1.0)?;
            app.rollback()?;
        }
        // The reopened head has the series and no time range, so a
        // metadata-only appender has no bounds and takes the ancillary path.
        let db = Db::open(&path)?;
        let mut app = db.appender();
        assert!(app.bounds.is_none());
        app.update_metadata(
            None,
            &[("__name__", "m")],
            crate::Metadata {
                metric_type: 1,
                unit: String::new(),
                help: "help".to_owned(),
            },
        )?;
        // The records reach the WAL, then fail to apply to the head.
        db.inner.head.cancel_commits();
        assert!(app.commit().is_err());
        let mut app = db.appender();
        let error = match app.append(None, &[("__name__", "m")], 2000, 2.0) {
            Ok(_) => app.commit().expect_err("commit after a failed apply"),
            Err(error) => error,
        };
        assert!(
            matches!(error.kind(), ErrorKind::WritesDisabled),
            "{error:?}"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    fn rotation_options() -> DbOptions {
        DbOptions {
            auto_compaction: false,
            // One page: most commits below finish a segment.
            wal_segment_size: 32 * 1024,
            ..Default::default()
        }
    }

    // One commit whose series record does not fit in a one-page segment.
    fn commit_many_series(db: &Db) -> Result<()> {
        let mut app = db.appender();
        for i in 0..2000 {
            let value = i.to_string();
            app.append(None, &[("__name__", "m"), ("i", value.as_str())], 1, 1.0)?;
        }
        app.commit()
    }

    #[test]
    fn sync_waits_for_segments_a_commit_syncs_after_the_lock() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;
        let path =
            std::env::temp_dir().join(format!("tsdb-rs-rotation-sync-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(&path, rotation_options())?;
        let (reached, wait_reached) = mpsc::channel::<()>();
        let (release, wait_release) = mpsc::channel::<()>();
        let committer = std::thread::spawn({
            let db = db.clone();
            move || {
                ROTATION_SYNC_POINT.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        let _ = reached.send(());
                        let _ = wait_release.recv();
                    }))
                });
                commit_many_series(&db).map_err(|error| error.to_string())
            }
        });
        wait_reached
            .recv_timeout(Duration::from_secs(60))
            .expect("the commit finished a segment");
        // The commit released the lock and has not synced what it finished.
        let done = Arc::new(AtomicBool::new(false));
        let syncer = std::thread::spawn({
            let (db, done) = (db.clone(), Arc::clone(&done));
            move || {
                let result = db.sync().map_err(|error| error.to_string());
                done.store(true, Ordering::Release);
                result
            }
        });
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            !done.load(Ordering::Acquire),
            "sync returned before the finished segments were synced"
        );
        release.send(()).expect("committer waits");
        committer.join().expect("committer").expect("commit");
        syncer.join().expect("syncer").expect("sync");
        assert_eq!(db.inner.rotations()?.pending.len(), 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn sync_waits_for_compaction_rotation_sync() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-compact-rotation-sync-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let opts = DbOptions {
            auto_compaction: false,
            ..Default::default()
        };
        let db = Db::open_with_options(&path, opts)?;
        const HOUR: i64 = 3_600_000;
        {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "m")], 1000, 1.0)?;
            app.append(Some(r), &[("__name__", "m")], 3 * HOUR + 2000, 2.0)?;
            app.commit()?;
        }
        let (reached, wait_reached) = mpsc::channel::<()>();
        let (release, wait_release) = mpsc::channel::<()>();
        let compactor = std::thread::spawn({
            let db = db.clone();
            move || {
                ROTATION_SYNC_POINT.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        let _ = reached.send(());
                        let _ = wait_release.recv();
                    }))
                });
                let result = db.compact().map_err(|error| error.to_string());
                ROTATION_SYNC_POINT.with(|hook| *hook.borrow_mut() = None);
                result
            }
        });
        wait_reached
            .recv_timeout(Duration::from_secs(30))
            .expect("compaction reached unlocked WAL rotation sync");
        let done = Arc::new(AtomicBool::new(false));
        let syncer = std::thread::spawn({
            let (db, done) = (db.clone(), Arc::clone(&done));
            move || {
                let result = db.sync().map_err(|error| error.to_string());
                done.store(true, Ordering::Release);
                result
            }
        });
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            !done.load(Ordering::Acquire),
            "Db::sync returned before compaction finished syncing rotated WAL segment"
        );
        release.send(()).expect("compactor waits");
        compactor.join().expect("compactor").expect("compact");
        syncer.join().expect("syncer").expect("sync");
        assert_eq!(db.inner.rotations()?.pending.len(), 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn compaction_rotation_sync_failure_disables_writes_and_fails_sync() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-compact-rotation-fail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let opts = DbOptions {
            auto_compaction: false,
            ..Default::default()
        };
        let db = Db::open_with_options(&path, opts)?;
        const HOUR: i64 = 3_600_000;
        let r = {
            let mut app = db.appender();
            let r = app.append(None, &[("__name__", "m")], 1000, 1.0)?;
            app.append(Some(r), &[("__name__", "m")], 3 * HOUR + 2000, 2.0)?;
            app.commit()?;
            r
        };
        crate::compact::FAIL_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(|name| name == "sync rotated segment"));
        });
        let err = db
            .compact()
            .expect_err("injected rotation sync failure must fail compaction");
        crate::compact::FAIL_POINT.with(|slot| *slot.borrow_mut() = None);
        assert!(matches!(err.kind(), ErrorKind::Io(_)));
        assert_eq!(db.inner.rotations()?.pending.len(), 0);
        assert!(db.inner.is_failed());
        let mut app = db.appender();
        let append_err = app
            .append(Some(r), &[("__name__", "m")], 3 * HOUR + 3000, 3.0)
            .expect_err("failed rotation sync must disable writes");
        assert!(matches!(append_err.kind(), ErrorKind::WritesDisabled));
        let sync_err = db
            .sync()
            .expect_err("failed rotation sync must fail later Db::sync");
        assert!(matches!(sync_err.kind(), ErrorKind::WritesDisabled));
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    // Only commits leave finished segments for later; rollbacks, which
    // never take them, would otherwise keep a file open per segment.
    #[test]
    fn rotations_outside_commits_sync_before_returning() -> Result<()> {
        let path =
            std::env::temp_dir().join(format!("tsdb-rs-rotation-inline-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(&path, rotation_options())?;
        for i in 0..100 {
            let mut app = db.appender();
            let value = format!("{i:0>400}");
            app.append(None, &[("__name__", "m"), ("i", value.as_str())], 1, 1.0)?;
            app.rollback()?;
        }
        {
            let wal_state = db.inner.wal_lock()?;
            let wal = wal_state.wal.as_ref().expect("open WAL");
            assert!(wal.segment() > 0);
            assert_eq!(wal.unsynced_segments(), 0);
        }
        // A commit takes and syncs what it finished.
        commit_many_series(&db)?;
        assert_eq!(
            db.inner
                .wal_lock()?
                .wal
                .as_ref()
                .expect("open WAL")
                .unsynced_segments(),
            0
        );
        assert_eq!(db.inner.rotations()?.pending.len(), 0);
        db.sync()?;
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    fn spans(pairs: &[(i32, u32)]) -> Vec<Span> {
        pairs
            .iter()
            .map(|&(offset, length)| Span { offset, length })
            .collect()
    }

    #[test]
    fn spans_match_merges_empty_spans_like_go() {
        type Case = (&'static [(i32, u32)], &'static [(i32, u32)], bool);
        let cases: &[Case] = &[
            (&[], &[], true),
            (&[], &[(0, 0)], true),
            (&[(1, 2)], &[(1, 0), (0, 2)], true),
            (&[(0, 2)], &[(0, 2), (3, 0)], true),
            (&[(0, 2), (2, 1)], &[(0, 2), (1, 0), (1, 1)], true),
            (&[(0, 2)], &[(1, 2)], false),
            (&[(0, 2)], &[(0, 2), (3, 1)], false),
            (&[(0, 0), (2, 0)], &[], true),
        ];
        for &(left, right, expected) in cases {
            assert_eq!(
                spans_match(&spans(left), &spans(right)),
                expected,
                "{left:?} {right:?}"
            );
            assert_eq!(
                spans_match(&spans(right), &spans(left)),
                expected,
                "{right:?} {left:?}"
            );
        }
    }

    #[test]
    fn same_value_compares_bits_and_types() {
        let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
        assert!(same_value(
            &SampleValue::Float(stale),
            &SampleValue::Float(stale)
        ));
        assert!(!same_value(
            &SampleValue::Float(f64::NAN),
            &SampleValue::Float(stale)
        ));
        assert!(!same_value(
            &SampleValue::Float(0.0),
            &SampleValue::Float(-0.0)
        ));
        let histogram = Histogram {
            count: 1,
            sum: stale,
            positive_spans: spans(&[(0, 1)]),
            positive_buckets: vec![1],
            ..Default::default()
        };
        let mut padded = histogram.clone();
        padded.positive_spans.push(Span {
            offset: 4,
            length: 0,
        });
        assert!(same_value(
            &SampleValue::Histogram(Box::new(histogram.clone())),
            &SampleValue::Histogram(Box::new(padded))
        ));
        assert!(!same_value(
            &SampleValue::Histogram(Box::new(histogram)),
            &SampleValue::Float(stale)
        ));
    }

    #[test]
    fn histogram_validation_follows_go() {
        let valid = Histogram {
            count: 3,
            zero_count: 1,
            positive_spans: spans(&[(0, 2)]),
            positive_buckets: vec![1, 0],
            ..Default::default()
        };
        assert!(validate_histogram(&valid).is_ok());
        let invalid = |change: fn(&mut Histogram)| {
            let mut histogram = valid.clone();
            change(&mut histogram);
            validate_histogram(&histogram).is_err()
        };
        assert!(invalid(|h| h.count = 4));
        assert!(invalid(|h| h.positive_buckets = vec![1, -2]));
        assert!(invalid(|h| h.positive_spans = spans(&[(0, 3)])));
        assert!(invalid(|h| h.positive_spans = spans(&[(0, 1), (-1, 1)])));
        assert!(invalid(|h| h.schema = 9));
        assert!(invalid(|h| h.custom_values = vec![1.0]));
        // A NaN sum only needs enough count for the buckets.
        let mut nan = valid.clone();
        nan.sum = f64::NAN;
        nan.count = 10;
        assert!(validate_histogram(&nan).is_ok());
        let custom = Histogram {
            schema: CUSTOM_SCHEMA,
            count: 2,
            positive_spans: spans(&[(0, 2)]),
            positive_buckets: vec![1, 0],
            custom_values: vec![1.0],
            ..Default::default()
        };
        assert!(validate_histogram(&custom).is_ok());
        let mut infinite = custom.clone();
        infinite.custom_values = vec![1.0, f64::INFINITY];
        assert!(validate_histogram(&infinite).is_err());
        let mut short = custom.clone();
        short.custom_values.clear();
        assert!(validate_histogram(&short).is_err());
        let mut zero = custom;
        zero.zero_threshold = 0.5;
        assert!(validate_histogram(&zero).is_err());
        let float = FloatHistogram {
            count: 2.0,
            positive_spans: spans(&[(0, 1)]),
            positive_buckets: vec![-1.0],
            ..Default::default()
        };
        assert!(validate_float_histogram(&float).is_err());
    }

    // M-mapped OOO chunks must be flushed to chunks_head before the WBL logs
    // the marker referencing them.
    #[test]
    fn out_of_order_chunks_are_flushed_before_wbl_markers() -> Result<()> {
        const HOUR: i64 = 3_600_000;
        fn copy_dir(from: &Path, to: &Path) {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                if entry.file_name() == "lock" {
                    continue;
                }
                let target = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_dir(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), &target).unwrap();
                }
            }
        }
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-ooo-flush-before-wbl-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let data = root.join("data");
        let snapshot = root.join("snapshot");
        let db = Db::open_with_options(
            &data,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                out_of_order_time_window_ms: 4 * HOUR,
                replay: ReplayOptions {
                    out_of_order_cap_max: 2,
                    ..DbOptions::default().replay
                },
                ..DbOptions::default()
            },
        )?;
        let mut app = db.appender();
        app.append(None, &[("__name__", "m")], 4 * HOUR, 0.0)?;
        app.commit()?;

        let checked = std::rc::Rc::new(std::cell::Cell::new(false));
        let hook = {
            let data = data.clone();
            let snapshot = snapshot.clone();
            let checked = std::rc::Rc::clone(&checked);
            move || {
                checked.set(true);
                // WBL markers have not been written yet.
                assert_eq!(
                    crate::wal_dir::dir_size(&data.join("wbl")).unwrap_or(0),
                    0,
                    "WBL must still be empty before logging markers"
                );
                copy_dir(&data, &snapshot);
            }
        };
        OUT_OF_ORDER_FLUSH_POINT.with(|point| *point.borrow_mut() = Some(Box::new(hook)));
        let mut app = db.appender();
        for i in 1..=3 {
            app.append(
                None,
                &[("__name__", "m")],
                2 * HOUR + i * 10_000,
                -(i as f64),
            )?;
        }
        let result = app.commit();
        OUT_OF_ORDER_FLUSH_POINT.with(|point| *point.borrow_mut() = None);
        result?;
        assert!(checked.get(), "flush crash point did not run");

        // With an empty WBL and WAL replay ignoring out-of-order timestamps,
        // the two sealed OOO samples can only come from chunks_head on disk.
        let reopened = Tsdb::open(&snapshot)?;
        let query = reopened.querier(i64::MIN..i64::MAX)?;
        let mut samples = Vec::new();
        for series in query.select(&[])? {
            for sample in series?.samples()? {
                let sample = sample?;
                if let SampleValue::Float(value) = sample.value {
                    samples.push((sample.timestamp, value));
                }
            }
        }
        assert_eq!(
            samples,
            [
                (2 * HOUR + 10_000, -1.0),
                (2 * HOUR + 20_000, -2.0),
                (4 * HOUR, 0.0),
            ]
        );
        drop((reopened, db));
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn block_reload_interval_resolution_matches_go() {
        use std::time::Duration;
        assert_eq!(
            resolve_block_reload_interval(None),
            DEFAULT_BLOCK_RELOAD_INTERVAL
        );
        assert_eq!(
            resolve_block_reload_interval(Some(Duration::ZERO)),
            MIN_BLOCK_RELOAD_INTERVAL
        );
        assert_eq!(
            resolve_block_reload_interval(Some(Duration::from_millis(250))),
            MIN_BLOCK_RELOAD_INTERVAL
        );
        assert_eq!(
            resolve_block_reload_interval(Some(Duration::from_secs(1))),
            Duration::from_secs(1)
        );
        assert_eq!(
            resolve_block_reload_interval(Some(Duration::from_secs(15))),
            Duration::from_secs(15)
        );
    }

    #[test]
    fn enable_delayed_compaction_generates_bounded_delay() -> Result<()> {
        use std::time::Duration;

        let path =
            std::env::temp_dir().join(format!("tsdb-rs-delayed-compaction-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);

        let invalid = Db::open_with_options(
            &path,
            DbOptions {
                compaction_delay_max_percent: 101,
                auto_compaction: false,
                ..DbOptions::default()
            },
        )
        .unwrap_err();
        assert!(matches!(invalid.kind(), ErrorKind::InvalidData(_)));

        assert_eq!(generate_compaction_delay(60_000, 0), Duration::ZERO);
        for pct in [1u8, 10, 60, 100] {
            let limit = Duration::from_millis(60_000 * u64::from(pct) / 100);
            for _ in 0..200 {
                let delay = generate_compaction_delay(60_000, pct);
                assert!(delay < limit, "pct={pct}: {delay:?} >= {limit:?}");
            }
        }

        let opts = DbOptions {
            auto_compaction: false,
            min_block_duration_ms: 60_000,
            max_block_duration_ms: 60_000,
            enable_delayed_compaction: true,
            // Overridden when enable_delayed_compaction is true, like Go.
            compaction_delay: Duration::from_secs(3600),
            compaction_delay_max_percent: 10,
            block_compaction_exclude: Some(Arc::new(|_| false)),
            blocks_to_delete: Some(Arc::new(|_| Vec::new())),
            ..DbOptions::default()
        };
        let debug = format!("{opts:?}");
        assert!(debug.contains("block_compaction_exclude: Some(\"<fn>\")"));
        assert!(debug.contains("blocks_to_delete: Some(\"<fn>\")"));

        let db = Db::open_with_options(&path, opts)?;
        assert!(db.inner.compaction_delay < Duration::from_millis(6_000));
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn retention_max_percentage_validation_and_effective_limit() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-retention-max-pct-validate-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);

        for invalid in [f64::NAN, -0.1, 100.1, f64::INFINITY, f64::NEG_INFINITY] {
            let err = Db::open_with_options(
                &path,
                DbOptions {
                    retention_max_percentage: Some(invalid),
                    auto_compaction: false,
                    ..DbOptions::default()
                },
            )
            .unwrap_err();
            assert!(
                matches!(err.kind(), ErrorKind::InvalidData(_)),
                "pct={invalid}: {err:?}"
            );
        }

        let probe_1000: FsSizeFn = Arc::new(|_| 1000);
        let probe_zero: FsSizeFn = Arc::new(|_| 0);
        let probe_max: FsSizeFn = Arc::new(|_| u64::MAX);
        // Percentage prevails over max_bytes when fs_size > 0 (both smaller and larger).
        assert_eq!(
            effective_max_bytes(999, Some(25.0), Some(&probe_1000), &path),
            250
        );
        assert_eq!(
            effective_max_bytes(10, Some(25.0), Some(&probe_1000), &path),
            250
        );
        // Falls back to max_bytes when fs_size returns 0 or is None, or pct is 0 / None.
        assert_eq!(
            effective_max_bytes(500, Some(25.0), Some(&probe_zero), &path),
            500
        );
        assert_eq!(effective_max_bytes(500, Some(25.0), None, &path), 500);
        assert_eq!(
            effective_max_bytes(500, Some(0.0), Some(&probe_1000), &path),
            500
        );
        assert_eq!(
            effective_max_bytes(500, None, Some(&probe_1000), &path),
            500
        );
        // Huge disk sizes saturate cleanly at i64::MAX.
        assert_eq!(
            effective_max_bytes(0, Some(100.0), Some(&probe_max), &path),
            i64::MAX
        );
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn close_returns_unreported_background_mmap_error() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-close-background-error-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(
            &path,
            DbOptions {
                head_chunks_mmap_interval: Some(std::time::Duration::from_secs(1)),
                auto_compaction: false,
                ..DbOptions::default()
            },
        )?;
        let _ = std::fs::remove_dir_all(path.join("chunks_head"));
        std::fs::write(path.join("chunks_head"), b"x")?;
        let mut app = db.appender();
        for scrape in 0..400 {
            app.append(None, &[("__name__", "m")], scrape * 15_000, 1.0)?;
        }
        app.commit()?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !db.inner.has_background_error.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "m-mapping did not fail"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let error = db
            .close()
            .expect_err("close should surface background_error");
        assert!(matches!(error.kind(), ErrorKind::Io(_)), "{error:?}");
        std::fs::remove_dir_all(&path)?;
        Ok(())
    }

    #[test]
    fn close_waits_for_inflight_rotation_sync() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-close-waits-rotation-sync-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(&path, rotation_options())?;
        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let commit_db = db.clone();
        let commit_thread = std::thread::spawn(move || -> Result<()> {
            ROTATION_SYNC_POINT.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    let _ = paused_tx.send(());
                    let _ = resume_rx.recv();
                }));
            });
            let result = commit_many_series(&commit_db);
            ROTATION_SYNC_POINT.with(|slot| *slot.borrow_mut() = None);
            result
        });
        paused_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("commit paused before rotation sync");
        let (closed_tx, closed_rx) = std::sync::mpsc::channel();
        let close_thread = std::thread::spawn(move || {
            let result = db.close();
            let _ = closed_tx.send(result);
        });
        // `close()` must remain blocked while the rotation sync is in flight.
        assert!(
            closed_rx
                .recv_timeout(std::time::Duration::from_millis(100))
                .is_err()
        );
        resume_tx.send(()).expect("resume rotation sync");
        commit_thread.join().expect("commit thread")?;
        let close_result = closed_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("close finished after rotation sync");
        close_thread.join().expect("close thread");
        close_result?;
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn borrowed_label_validation_matches_go_semantics() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-borrowed-label-validation-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                ..DbOptions::default()
            },
        )?;
        let mut app = db.appender();

        // Empty slice and all-empty values -> EmptyLabels.
        assert!(matches!(
            app.append(None, &[] as &[(&str, &str)], 1, 1.0)
                .unwrap_err()
                .kind(),
            ErrorKind::EmptyLabels
        ));
        assert!(matches!(
            app.append(None, &[("a", ""), ("b", "")], 1, 1.0)
                .unwrap_err()
                .kind(),
            ErrorKind::EmptyLabels
        ));

        // Empty label name (sorted or unsorted, with or without empty values).
        for labels in [
            &[("", "1")][..],
            &[("", "1"), ("a", "2")][..],
            &[("a", "2"), ("", "1")][..],
            &[("a", ""), ("", "1")][..],
        ] {
            assert!(
                matches!(
                    app.append(None, labels, 1, 1.0).unwrap_err().kind(),
                    ErrorKind::InvalidData("empty label name")
                ),
                "{labels:?}"
            );
        }

        // Duplicate label names: lexicographically first duplicate wins, and
        // duplicate check takes precedence over empty label name (like Go / sort_unstable).
        assert!(matches!(
            app.append(None, &[("a", "1"), ("a", "2")], 1, 1.0)
                .unwrap_err()
                .kind(),
            ErrorKind::DuplicateLabelName(name) if name == "a"
        ));
        assert!(matches!(
            app.append(None, &[("z", "1"), ("a", "2"), ("z", "3")], 1, 1.0)
                .unwrap_err()
                .kind(),
            ErrorKind::DuplicateLabelName(name) if name == "z"
        ));
        assert!(matches!(
            app.append(
                None,
                &[("b", "1"), ("b", "2"), ("a", "1"), ("a", "2")],
                1,
                1.0
            )
            .unwrap_err()
            .kind(),
            ErrorKind::DuplicateLabelName(name) if name == "a"
        ));
        assert!(matches!(
            app.append(None, &[("", "1"), ("b", "1"), ("b", "2")], 1, 1.0)
                .unwrap_err()
                .kind(),
            ErrorKind::DuplicateLabelName(name) if name == "b"
        ));
        assert!(matches!(
            app.append(None, &[("", "1"), ("", "2")], 1, 1.0)
                .unwrap_err()
                .kind(),
            ErrorKind::DuplicateLabelName(name) if name.is_empty()
        ));

        // Empty values are dropped before duplicate/empty-name validation, and
        // unsorted or filtered lookups resolve to the same existing series.
        let r1 = app.append(None, &[("a", ""), ("", ""), ("a", "1"), ("b", "2")], 1, 1.0)?;
        let r2 = app.append(None, &[("b", "2"), ("a", "1")], 2, 2.0)?;
        let r3 = app.append(
            Some(HeadSeriesRef::from_raw(999_999)),
            &[("a", "1"), ("b", "2"), ("c", "")],
            3,
            3.0,
        )?;
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);

        // Valid cached reference skips label validation.
        assert_eq!(app.append(Some(r1), &[] as &[(&str, &str)], 4, 4.0)?, r1);

        // Wide (>32) unsorted label sets exercise the scratch buffer path.
        let wide: Vec<(String, String)> = (0..40)
            .rev()
            .map(|i| (format!("k{i:02}"), format!("v{i:02}")))
            .collect();
        let rw1 = app.append(None, &wide, 1, 1.0)?;
        let mut wide_sorted = wide.clone();
        wide_sorted.sort();
        let rw2 = app.append(None, &wide_sorted, 2, 2.0)?;
        assert_eq!(rw1, rw2);

        let mut wide_dup = wide.clone();
        wide_dup.push(("k05".to_owned(), "dup".to_owned()));
        assert!(matches!(
            app.append(None, &wide_dup, 3, 3.0).unwrap_err().kind(),
            ErrorKind::DuplicateLabelName(name) if name == "k05"
        ));
        let mut wide_empty_name = wide.clone();
        wide_empty_name.push((String::new(), "x".to_owned()));
        assert!(matches!(
            app.append(None, &wide_empty_name, 3, 3.0)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData("empty label name")
        ));

        app.commit()?;
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn sync_and_close_wait_for_deferred_head_chunk_sync_while_commits_proceed() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-deferred-chunk-sync-wait-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        const HOUR: i64 = 3_600_000;
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )?;
        // Append >120 samples so a completed in-order chunk is ready for
        // `mmap_head_chunks()`, which cuts `chunks_head/000001` and defers
        // `sync_dir` outside `State::write()`.
        {
            let mut app = db.appender();
            let mut r = None;
            for i in 0..130i64 {
                r = Some(app.append(r, &[("__name__", "m")], i * 1000, i as f64)?);
            }
            app.commit()?;
        }

        let (reached, wait_reached) = mpsc::channel::<()>();
        let (release, wait_release) = mpsc::channel::<()>();
        let mmap_thread = std::thread::spawn({
            let db = db.clone();
            move || -> Result<usize> {
                ROTATION_SYNC_POINT.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        let _ = reached.send(());
                        let _ = wait_release.recv();
                    }));
                });
                let res = db.mmap_head_chunks();
                ROTATION_SYNC_POINT.with(|hook| *hook.borrow_mut() = None);
                res
            }
        });
        wait_reached
            .recv_timeout(Duration::from_secs(10))
            .expect("mmap_head_chunks reached unlocked chunk sync");

        // While the deferred chunk sync is paused outside `State::write()`,
        // concurrent commits MUST proceed immediately without blocking.
        {
            let mut app = db.appender();
            app.append(None, &[("__name__", "probe")], 3 * HOUR, 1.0)?;
            app.commit()?;
        }

        // `Db::sync()` MUST wait until the deferred chunk sync completes.
        let sync_done = Arc::new(AtomicBool::new(false));
        let sync_thread = std::thread::spawn({
            let db = db.clone();
            let done = Arc::clone(&sync_done);
            move || -> Result<()> {
                let res = db.sync();
                done.store(true, Ordering::Release);
                res
            }
        });
        std::thread::sleep(Duration::from_millis(120));
        assert!(
            !sync_done.load(Ordering::Acquire),
            "Db::sync returned before deferred head chunk sync finished"
        );
        release.send(()).expect("resume chunk sync");
        assert!(mmap_thread.join().expect("mmap thread")? >= 1);
        sync_thread.join().expect("sync thread")?;
        assert_eq!(db.inner.rotations()?.pending.len(), 0);

        // Now verify `Db::close()` waits for an in-flight deferred chunk sync
        // during a second `mmap_head_chunks()` cut (from compaction truncation
        // arming `cut_pending`, then a new m-map cutting file 2).
        {
            let mut app = db.appender();
            let mut r = None;
            for i in 0..130i64 {
                r = Some(app.append(r, &[("__name__", "m2")], 3 * HOUR + i * 1000, i as f64)?);
            }
            app.commit()?;
        }
        // Force a new file cut on the next m-map.
        db.inner.chunks_lock()?.set_cut_pending_for_test();
        let (reached2, wait_reached2) = mpsc::channel::<()>();
        let (release2, wait_release2) = mpsc::channel::<()>();
        let mmap_thread2 = std::thread::spawn({
            let db = db.clone();
            move || -> Result<usize> {
                ROTATION_SYNC_POINT.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        let _ = reached2.send(());
                        let _ = wait_release2.recv();
                    }));
                });
                let res = db.mmap_head_chunks();
                ROTATION_SYNC_POINT.with(|hook| *hook.borrow_mut() = None);
                res
            }
        });
        wait_reached2
            .recv_timeout(Duration::from_secs(10))
            .expect("second mmap_head_chunks reached unlocked chunk sync");

        let (closed_tx, closed_rx) = mpsc::channel();
        let close_thread = std::thread::spawn(move || {
            let _ = closed_tx.send(db.close());
        });
        assert!(
            closed_rx.recv_timeout(Duration::from_millis(120)).is_err(),
            "Db::close returned before deferred head chunk sync finished"
        );
        release2.send(()).expect("resume second chunk sync");
        assert!(mmap_thread2.join().expect("mmap thread 2")? >= 1);
        let close_res = closed_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("close finished after deferred chunk sync");
        close_thread.join().expect("close thread");
        close_res?;

        // Reopen cleanly to verify full durability.
        let reopened = crate::Tsdb::open(&path)?;
        let q = reopened.querier(i64::MIN..i64::MAX)?;
        assert_eq!(q.select(&[])?.count(), 3);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn deferred_head_chunk_sync_failure_disables_writes_and_skips_unlink() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-deferred-chunk-sync-fail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        const HOUR: i64 = 3_600_000;
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )?;
        let r = {
            let mut app = db.appender();
            let mut r = None;
            for i in 0..130i64 {
                r = Some(app.append(r, &[("__name__", "m")], i * 1000, i as f64)?);
            }
            let r = r.expect("series ref");
            app.append(Some(r), &[("__name__", "m")], 3 * HOUR + 5000, 999.0)?;
            app.commit()?;
            r
        };
        // Write file 1, cut to file 2 so file 1 is an unlink candidate and
        // file 2 is open with `offset > 8` (closed & deferred-synced by
        // `compact_head` -> `prepare_truncate_chunk_files`).
        assert!(db.mmap_head_chunks()? >= 1);
        assert!(path.join("chunks_head").join("000001").exists());

        crate::compact::FAIL_POINT.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(|name| name == "sync head chunk"));
        });
        let err = db
            .compact()
            .expect_err("injected head chunk sync failure must fail compaction");
        crate::compact::FAIL_POINT.with(|slot| *slot.borrow_mut() = None);
        assert!(matches!(err.kind(), ErrorKind::Io(_)));
        assert_eq!(db.inner.rotations()?.pending.len(), 0);
        assert!(db.inner.is_failed());
        assert!(
            path.join("chunks_head").join("000001").exists(),
            "chunk file must stay intact when deferred chunk sync fails"
        );

        let mut app = db.appender();
        let append_err = app
            .append(Some(r), &[("__name__", "m")], 3 * HOUR + 6000, 1000.0)
            .expect_err("failed chunk sync must disable writes");
        assert!(matches!(append_err.kind(), ErrorKind::WritesDisabled));
        let sync_err = db
            .sync()
            .expect_err("failed chunk sync must fail later Db::sync");
        assert!(matches!(sync_err.kind(), ErrorKind::WritesDisabled));
        let close_err = db
            .close()
            .expect_err("failed chunk sync must report failure on Db::close");
        assert!(matches!(close_err.kind(), ErrorKind::WritesDisabled));
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn ooo_compaction_block_symbols_are_scoped_to_ooo_series() -> Result<()> {
        let path =
            std::env::temp_dir().join(format!("tsdb-rs-ooo-symbols-scoped-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        const HOUR: i64 = 3_600_000;
        const MINUTE: i64 = 60_000;
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                out_of_order_time_window_ms: 4 * HOUR,
                ..Default::default()
            },
        )?;
        // Trigger series at [0, 1h], 100 steady in-order series at [4h, 4h+10m]
        // (so `min_valid_time` is 3h+10m) and 2 OOO-only series at 2h+30m
        // (strictly below `min_valid_time` -> out-of-order, and in [2h, 4h) so
        // the `from-out-of-order` block does not overlap the [0, 2h) head block).
        {
            let mut app = db.appender();
            let tr = app.append(None, &[("__name__", "trigger")], 0, 1.0)?;
            app.append(Some(tr), &[("__name__", "trigger")], HOUR, 2.0)?;
            for i in 0..100 {
                let val = format!("in_order_only_{i:03}");
                let r = app.append(
                    None,
                    &[("__name__", "steady"), ("tag", val.as_str())],
                    4 * HOUR,
                    3.0,
                )?;
                app.append(
                    Some(r),
                    &[("__name__", "steady"), ("tag", val.as_str())],
                    4 * HOUR + 10 * MINUTE,
                    4.0,
                )?;
            }
            app.commit()?;
        }
        {
            let mut app = db.appender();
            // Place OOO samples in [2h, 4h) so the resulting `from-out-of-order`
            // block does not overlap the [0, 2h) head block and is not merged
            // away by leveled compaction during `db.compact()`.
            app.append(
                None,
                &[("__name__", "ooo_metric"), ("tag", "ooo_target_0")],
                2 * HOUR + 30 * MINUTE,
                7.0,
            )?;
            app.append(
                None,
                &[("__name__", "ooo_metric"), ("tag", "ooo_target_1")],
                2 * HOUR + 30 * MINUTE,
                8.0,
            )?;
            app.commit()?;
        }
        db.compact()?;

        let store = db.store()?;
        let ooo_block = store
            .blocks()
            .iter()
            .find(|b| b.meta().compaction.from_out_of_order())
            .expect("from-out-of-order block written");
        let symbols: std::collections::HashSet<&str> = ooo_block.index().symbols().collect();
        assert!(symbols.contains("ooo_metric"));
        assert!(symbols.contains("ooo_target_0"));
        assert!(symbols.contains("ooo_target_1"));
        assert!(
            !symbols.contains("in_order_only_000") && !symbols.contains("in_order_only_099"),
            "OOO block must not include unrelated in-order head symbols: {symbols:?}"
        );
        // OOO-only series were collected from the head; 100 steady series stay.
        assert_eq!(db.memory_stats()?.series, 100);
        db.close()?;

        // Reopen and verify all 103 series (1 trigger + 100 steady + 2 OOO) read cleanly.
        let reopened = crate::Tsdb::open(&path)?;
        let q = reopened.querier(i64::MIN..i64::MAX)?;
        assert_eq!(q.select(&[])?.count(), 103);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn graveyard_sweep_preserves_contiguous_oldest_first_head_chunk_order() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "tsdb-rs-graveyard-head-chunk-order-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let chunks_dir = root.join("chunks_head");
        std::fs::create_dir_all(&chunks_dir)?;

        // File 000001 is a removable file; 000002 is a non-empty directory so
        // `remove_file` fails while `symlink_metadata` succeeds (simulating a
        // Windows sharing violation); 000003 is a newer removable file that
        // MUST NOT be deleted while 000002 remains, preventing a sequence gap.
        let f1 = chunks_dir.join("000001");
        let f2 = chunks_dir.join("000002");
        let f3 = chunks_dir.join("000003");
        std::fs::write(&f1, b"seg1")?;
        std::fs::create_dir(&f2)?;
        std::fs::write(f2.join("pin"), b"hold")?;
        std::fs::write(&f3, b"seg3")?;

        let graveyard = Graveyard {
            root: root.clone(),
            retired: Mutex::new(Vec::new()),
            retired_head_files: Mutex::new(vec![f3.clone(), f1.clone(), f2.clone(), f3.clone()]),
        };
        graveyard.sweep();

        assert!(
            !f1.exists(),
            "oldest unlocked segment 000001 should be removed"
        );
        assert!(f2.exists(), "blocked segment 000002 must stay");
        assert!(
            f3.exists(),
            "newer segment 000003 must not be removed before 000002 (no sequence gap)"
        );
        assert_eq!(
            *graveyard.retired_head_files.lock().unwrap(),
            vec![f2.clone(), f3.clone()]
        );

        // Once 000002 becomes removable, the next sweep clears both 000002 and 000003.
        std::fs::remove_dir_all(&f2)?;
        std::fs::write(&f2, b"seg2")?;
        graveyard.sweep();
        assert!(!f2.exists());
        assert!(!f3.exists());
        assert!(graveyard.retired_head_files.lock().unwrap().is_empty());

        drop(graveyard);
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn overlapping_stripe_commits_preserve_wal_order_and_ticket_guard_drains_on_error_and_panic()
    -> Result<()> {
        // Part A: 6 threads commit overlapping batches across many stripes with
        // conflicting and interleaved timestamps plus metadata updates; live
        // in-memory `Db::view()` MUST match WAL replay (`Tsdb::open`) sample-
        // for-sample and metadata-for-metadata.
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-overlapping-wal-order-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let db = Arc::new(Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )?);
        let series_labels: Vec<[(String, String); 2]> = (0..24)
            .map(|i| {
                [
                    ("__name__".into(), "overlap_metric".into()),
                    ("s".into(), format!("series_{i:02}")),
                ]
            })
            .collect();
        let mut init = db.appender();
        let mut refs = Vec::with_capacity(series_labels.len());
        for labels in &series_labels {
            refs.push(init.append(None, labels, 1_000, 0.0)?);
        }
        init.commit()?;

        let barrier = Arc::new(std::sync::Barrier::new(6));
        let mut handles = Vec::new();
        for tid in 0..6usize {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let series_labels = series_labels.clone();
            let refs = refs.clone();
            handles.push(std::thread::spawn(move || -> Result<()> {
                barrier.wait();
                for round in 1..=60i64 {
                    let mut app = db.appender();
                    // Alternate shared timestamps (triggering WAL-ordered
                    // conflict resolution) and per-thread interleaved timestamps.
                    let ts = if round % 3 == 0 {
                        1_000 + round * 100
                    } else {
                        1_000 + round * 100 + (tid as i64) * 7
                    };
                    for i in 0..series_labels.len() {
                        // Reverse iteration on odd threads so stripes are
                        // appended in opposite orders before commit partitioning.
                        let idx = if tid % 2 == 0 {
                            i
                        } else {
                            series_labels.len() - 1 - i
                        };
                        let val = (round * 100 + tid as i64) as f64 + idx as f64 * 0.01;
                        let hint = if round % 2 == 0 {
                            Some(refs[idx])
                        } else {
                            None
                        };
                        match app.append(hint, &series_labels[idx], ts, val) {
                            Ok(_) => {}
                            Err(err)
                                if matches!(
                                    err.kind(),
                                    ErrorKind::OutOfOrderSample
                                        | ErrorKind::DuplicateSampleForTimestamp
                                        | ErrorKind::OutOfBounds
                                ) => {}
                            Err(err) => return Err(err),
                        }
                    }
                    if round % 10 == 0 {
                        let idx = (tid + round as usize) % series_labels.len();
                        let _ = app.update_metadata(
                            Some(refs[idx]),
                            &series_labels[idx],
                            Metadata {
                                metric_type: 2,
                                unit: format!("u{tid}"),
                                help: format!("help-{tid}-{round}"),
                            },
                        );
                    }
                    app.commit()?;
                }
                Ok(())
            }));
        }
        for handle in handles {
            handle.join().expect("writer thread panicked")?;
        }

        type SampleDump = Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>;
        let dump_samples = |tsdb: &crate::Tsdb| -> Result<SampleDump> {
            let querier = tsdb.querier(i64::MIN..i64::MAX)?;
            let mut out = Vec::new();
            for series in querier.select(&[])? {
                let series = series?;
                let labels: Vec<(String, String)> = series
                    .labels()
                    .iter()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect();
                let mut samples = Vec::new();
                for sample in series.samples()? {
                    let sample = sample?;
                    if let SampleValue::Float(v) = sample.value {
                        samples.push((sample.timestamp, v.to_bits()));
                    }
                }
                out.push((labels, samples));
            }
            out.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(out)
        };
        let live_view = db.view()?;
        let live_samples = dump_samples(&live_view)?;
        drop(live_view);
        db.sync()?;

        let db = Arc::try_unwrap(db).expect("unique db");
        db.close()?;

        let reopened = crate::Tsdb::open(&path)?;
        let replayed_samples = dump_samples(&reopened)?;
        assert_eq!(
            live_samples, replayed_samples,
            "in-memory striped commits must match WAL replay sample-for-sample"
        );
        drop(reopened);
        let _ = std::fs::remove_dir_all(&path);

        // Part B: Verify `TicketGuard::drop` drains ALL remaining tickets AND
        // disables further writes (`WritesDisabled`) on BOTH panic unwinding
        // AND early error exit so concurrent waiters NEVER hang and
        // half-applied commits never diverge from WAL.
        for simulate_panic in [true, false] {
            let drain_path = std::env::temp_dir().join(format!(
                "tsdb-rs-ticket-guard-drain-{simulate_panic}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&drain_path);
            let drain_db = Arc::new(Db::open_with_options(
                &drain_path,
                DbOptions {
                    auto_compaction: false,
                    head_chunks_mmap_interval: None,
                    ..Default::default()
                },
            )?);
            let mut seed = drain_db.appender();
            seed.append(None, &[("__name__", "m")], 1_000, 1.0)?;
            seed.commit()?;

            let target_stripes = [3usize, 17, 129, 411];
            let (first_tickets, second_tickets) = {
                let mut wal = drain_db.inner.wal_lock()?;
                let mut first = Vec::new();
                let mut second = Vec::new();
                for &s in &target_stripes {
                    let t0 = wal.next_stripe_ticket[s];
                    wal.next_stripe_ticket[s] = t0 + 2;
                    first.push((s, t0));
                    second.push((s, t0 + 1));
                }
                (first, second)
            };
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let waiter_db = Arc::clone(&drain_db);
            let waiter = std::thread::spawn(move || {
                let mut guard = TicketGuard::new(&waiter_db.inner, &second_tickets);
                while let Some((s, ticket)) = guard.next_stripe() {
                    waiter_db.inner.head.stripe_handle(s).wait_ticket(ticket);
                    guard.complete_current();
                }
                let _ = done_tx.send(());
            });
            if simulate_panic {
                let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut guard = TicketGuard::new(&drain_db.inner, &first_tickets);
                    let (s0, t0) = guard.next_stripe().expect("first stripe");
                    drain_db.inner.head.stripe_handle(s0).wait_ticket(t0);
                    guard.complete_current();
                    panic!("simulated panic mid-stripe apply");
                }));
                assert!(panic_res.is_err(), "expected simulated panic");
            } else {
                let guard = TicketGuard::new(&drain_db.inner, &first_tickets);
                if let Some((s0, t0)) = guard.next_stripe() {
                    drain_db.inner.head.stripe_handle(s0).wait_ticket(t0);
                }
            }
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("waiter must not hang after TicketGuard drain");
            waiter.join().expect("waiter thread");

            // Half-applied panic/error MUST disable further writes.
            let mut next_app = drain_db.appender();
            let err = next_app
                .append(None, &[("__name__", "m")], 2_000, 2.0)
                .unwrap_err();
            assert!(
                matches!(err.kind(), ErrorKind::WritesDisabled),
                "simulate_panic={simulate_panic}: expected WritesDisabled after TicketGuard drain, got {err:?}"
            );
            drop(next_app);
            drop(drain_db);
            let _ = std::fs::remove_dir_all(&drain_path);
        }
        Ok(())
    }

    #[test]
    fn concurrent_views_never_observe_torn_multi_stripe_batches() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-no-torn-multi-stripe-views-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let db = Arc::new(Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )?);

        const WRITERS: usize = 4;
        const GROUP_SIZE: usize = 4;
        type WriterGroup = Vec<([(String, String); 3], HeadSeriesRef)>;
        let mut groups: Vec<WriterGroup> = Vec::new();
        let mut distinct_stripes = std::collections::HashSet::new();
        let mut init = db.appender();
        for w in 0..WRITERS {
            let mut group = Vec::with_capacity(GROUP_SIZE);
            for k in 0..GROUP_SIZE {
                let labels = [
                    ("__name__".into(), "atomic_batch".into()),
                    ("writer".into(), format!("w{w}")),
                    ("member".into(), format!("m{k}_{}", w * 31 + k * 17)),
                ];
                let r = init.append(None, &labels, 1_000, 0.0)?;
                if let Some(slot) = db.inner.head.position(r.get()) {
                    distinct_stripes.insert(slot.stripe());
                }
                group.push((labels, r));
            }
            groups.push(group);
        }
        init.commit()?;
        assert!(
            distinct_stripes.len() >= 10,
            "expected multi-stripe spread, got only {} stripes",
            distinct_stripes.len()
        );

        let stop = Arc::new(AtomicBool::new(false));
        let views_checked = Arc::new(AtomicU64::new(0));
        let mut readers = Vec::new();
        for _ in 0..3 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let views_checked = Arc::clone(&views_checked);
            readers.push(std::thread::spawn(move || -> Result<()> {
                while !stop.load(Ordering::Acquire) {
                    let view = db.view()?;
                    let querier = view.querier(i64::MIN..i64::MAX)?;
                    let mut per_writer: [Vec<(i64, u64)>; WRITERS] = Default::default();
                    for series in querier.select(&[])? {
                        let series = series?;
                        let mut writer_idx = None;
                        for l in series.labels() {
                            if l.name == "writer" {
                                writer_idx = l.value.strip_prefix('w').and_then(|s| s.parse().ok());
                            }
                        }
                        let w: usize = writer_idx.expect("writer label");
                        let mut last = None;
                        for sample in series.samples()? {
                            let sample = sample?;
                            if let SampleValue::Float(v) = sample.value {
                                last = Some((sample.timestamp, v.to_bits()));
                            }
                        }
                        per_writer[w].push(last.expect("at least init sample"));
                    }
                    for (w, observed) in per_writer.iter().enumerate() {
                        assert_eq!(observed.len(), GROUP_SIZE);
                        let first = observed[0];
                        assert!(
                            observed.iter().all(|&entry| entry == first),
                            "torn multi-stripe view for writer {w}: {observed:?}"
                        );
                    }
                    views_checked.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }));
        }

        let mut writers = Vec::new();
        for (w, group) in groups.into_iter().enumerate() {
            let db = Arc::clone(&db);
            writers.push(std::thread::spawn(move || -> Result<()> {
                for step in 1..=150i64 {
                    let ts = 1_000 + step * 1_000;
                    let val = step as f64;
                    let mut app = db.appender();
                    for (labels, r) in &group {
                        app.append(Some(*r), labels, ts, val)?;
                    }
                    app.commit()?;
                    if step % 25 == 0 && w == 0 {
                        std::thread::yield_now();
                    }
                }
                Ok(())
            }));
        }

        for writer in writers {
            writer.join().expect("writer panicked")?;
        }
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("reader panicked")?;
        }
        assert!(
            views_checked.load(Ordering::Relaxed) > 0,
            "readers should have inspected at least one concurrent view"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }

    #[test]
    fn high_contention_mixed_operations_and_close_preserve_fidelity() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-high-contention-mixed-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let replay = ReplayOptions {
            max_exemplars: 512,
            float_chunk_encoding: FloatChunkEncoding::Xor2,
            ..Default::default()
        };
        let db = Arc::new(Db::open_with_options(
            &path,
            DbOptions {
                replay,
                out_of_order_time_window_ms: 30 * 60_000,
                min_block_duration_ms: 2 * 3_600_000,
                max_block_duration_ms: 2 * 3_600_000,
                store_start_timestamps: true,
                enable_start_timestamp_zero_sample: true,
                auto_compaction: false,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )?);

        // Seed a deletable subset of series in [10_000, 20_000] plus steady
        // series across many stripes.
        let mut seed = db.appender();
        for i in 0..8 {
            let labels = [("__name__", "deletable_metric"), ("k", &format!("d{i}"))];
            seed.append(None, &labels, 10_000, i as f64)?;
            seed.append(None, &labels, 20_000, (i + 10) as f64)?;
        }
        seed.commit()?;

        let stop = Arc::new(AtomicBool::new(false));
        let clock = Arc::new(AtomicI64::new(100_000));
        let expected_steady = Arc::new(Mutex::new(std::collections::BTreeMap::<
            String,
            Vec<(i64, u64)>,
        >::new()));

        let mut writers = Vec::new();
        for tid in 0..3usize {
            let db = Arc::clone(&db);
            let clock = Arc::clone(&clock);
            let expected_steady = Arc::clone(&expected_steady);
            writers.push(std::thread::spawn(move || -> Result<()> {
                let mut refs: Vec<Option<HeadSeriesRef>> = vec![None; 10];
                for round in 0..80i64 {
                    let ts = clock.fetch_add(60_000, Ordering::AcqRel);
                    let mut app = db.appender();
                    let mut recorded = Vec::new();
                    for (idx, ref_slot) in refs.iter_mut().enumerate() {
                        let name = format!("steady_t{tid}_s{idx}");
                        let labels = [("__name__", name.as_str()), ("role", "steady")];
                        let val = (round * 100 + idx as i64) as f64;
                        let r = if round == 0 && idx == 0 {
                            app.append_sample(
                                *ref_slot,
                                &labels,
                                Sample {
                                    timestamp: ts,
                                    start_timestamp: Some(ts - 1_000),
                                    value: SampleValue::Float(val),
                                },
                            )?
                        } else {
                            app.append(*ref_slot, &labels, ts, val)?
                        };
                        *ref_slot = Some(r);
                        recorded.push((name.clone(), ts, val.to_bits()));
                        if round >= 2 && idx == 1 {
                            // Inject an OOO sample inside the 30-min window.
                            let _ = app.append(Some(r), &labels, ts - 60_000, val + 0.5);
                        }
                        if round % 5 == 0 && idx == 2 {
                            let _ = app.append_exemplar(
                                Some(r),
                                &labels,
                                crate::Exemplar {
                                    labels: vec![("trace_id".into(), format!("t{tid}-{round}"))],
                                    value: val,
                                    timestamp: ts,
                                    has_timestamp: true,
                                },
                            );
                        }
                        if round % 10 == 0 && idx == 3 {
                            let _ = app.update_metadata(
                                Some(r),
                                &labels,
                                Metadata {
                                    metric_type: 1,
                                    unit: "reqs".into(),
                                    help: format!("steady {tid} {round}"),
                                },
                            );
                        }
                    }
                    // Also append a histogram series + a churn series.
                    let hist_labels = [("__name__", "steady_hist"), ("tid", &format!("t{tid}"))];
                    let hist = Histogram {
                        schema: 0,
                        count: (round + 1) as u64,
                        sum: (round + 1) as f64,
                        zero_threshold: 0.001,
                        zero_count: 1,
                        positive_spans: vec![Span {
                            offset: 0,
                            length: 1,
                        }],
                        positive_buckets: vec![1],
                        ..Default::default()
                    };
                    let _ = app.append_histogram(None, &hist_labels, ts, hist);
                    if round % 4 == 0 {
                        let churn = format!("churn_{tid}_{round}");
                        let _ = app.append(None, &[("__name__", churn.as_str())], ts, 1.0);
                    }
                    app.commit()?;
                    let mut guard = expected_steady.lock().unwrap();
                    for (name, ts, bits) in recorded {
                        guard.entry(name).or_default().push((ts, bits));
                    }
                }
                Ok(())
            }));
        }

        // Concurrent readers.
        let mut readers = Vec::new();
        for _ in 0..2 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            readers.push(std::thread::spawn(move || -> Result<()> {
                while !stop.load(Ordering::Acquire) {
                    let view = db.view()?;
                    let q = view.querier(i64::MIN..i64::MAX)?;
                    for series in q.select(&[crate::Matcher::equal("role", "steady")])? {
                        let series = series?;
                        for sample in series.samples()? {
                            let _ = sample?;
                        }
                    }
                    let m = [crate::Matcher::equal("role", "steady")];
                    let _ = view
                        .exemplar_querier(i64::MIN..i64::MAX)?
                        .select(&[&m])?
                        .count();
                }
                Ok(())
            }));
        }

        // Concurrent maintenance: mmap_head_chunks, compact (streaming truncate_wal),
        // delete on deletable_metric, and apply_config.
        let maint_db = Arc::clone(&db);
        let maint_stop = Arc::clone(&stop);
        let maint = std::thread::spawn(move || -> Result<()> {
            let mut step = 0usize;
            while !maint_stop.load(Ordering::Acquire) {
                match step % 4 {
                    0 => {
                        let _ = maint_db.mmap_head_chunks()?;
                    }
                    1 => {
                        maint_db.compact()?;
                    }
                    2 => {
                        maint_db.delete(
                            10_000..=20_000,
                            &[crate::Matcher::equal("__name__", "deletable_metric")],
                        )?;
                    }
                    _ => {
                        maint_db.apply_config(DbConfig {
                            out_of_order_time_window_ms: Some(30 * 60_000),
                            max_exemplars: Some(if step % 8 == 3 { 512 } else { 768 }),
                            ..Default::default()
                        })?;
                    }
                }
                step += 1;
                std::thread::yield_now();
            }
            // Ensure deletion and head compaction + streaming `truncate_wal`
            // run at least once even if writers finish faster than a tick.
            maint_db.delete(
                10_000..=20_000,
                &[crate::Matcher::equal("__name__", "deletable_metric")],
            )?;
            maint_db.compact()?;
            Ok(())
        });

        for writer in writers {
            writer.join().expect("writer panicked")?;
        }
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("reader panicked")?;
        }
        maint.join().expect("maintenance panicked")?;

        // Race a straggler writer against `Db::close()` and verify clean
        // `Ok(())` or `ErrorKind::Closed` with zero deadlocks.
        let straggler_db = Arc::clone(&db);
        let straggler = std::thread::spawn(move || {
            for i in 0..50i64 {
                let mut app = straggler_db.appender();
                match app.append(
                    None,
                    &[("__name__", "straggler_close")],
                    20_000_000 + i * 1_000,
                    i as f64,
                ) {
                    Ok(_) => match app.commit() {
                        Ok(()) => {}
                        Err(e) if matches!(e.kind(), ErrorKind::Closed) => break,
                        Err(e) => panic!("unexpected straggler commit error: {e}"),
                    },
                    Err(e) if matches!(e.kind(), ErrorKind::Closed) => break,
                    Err(e) => panic!("unexpected straggler append error: {e}"),
                }
            }
        });
        Db::clone(&db).close()?;
        straggler.join().expect("straggler panicked");
        drop(db);

        // Reopen and verify exact fidelity of steady series, deletions, and exemplars.
        let reopen_opts = ReplayOptions {
            max_exemplars: 1024,
            ..Default::default()
        };
        let reopened = crate::Tsdb::open_with_options(&path, reopen_opts)?;
        let q = reopened.querier(i64::MIN..i64::MAX)?;
        let mut deleted_samples = 0usize;
        for series in q.select(&[crate::Matcher::equal("__name__", "deletable_metric")])? {
            let series = series?;
            for sample in series.samples()? {
                let _ = sample?;
                deleted_samples += 1;
            }
        }
        assert_eq!(
            deleted_samples, 0,
            "deleted range must have zero surviving samples after reopen"
        );
        assert!(
            !reopened.store.blocks().is_empty(),
            "head compaction + streaming truncate_wal should have produced at least one block"
        );

        let mut actual_steady: std::collections::BTreeMap<String, Vec<(i64, u64)>> =
            std::collections::BTreeMap::new();
        for series in q.select(&[crate::Matcher::equal("role", "steady")])? {
            let series = series?;
            let name = series
                .labels()
                .iter()
                .find(|l| l.name == "__name__")
                .map(|l| l.value.to_owned())
                .expect("__name__");
            let mut samples = Vec::new();
            for sample in series.samples()? {
                let sample = sample?;
                if let SampleValue::Float(v) = sample.value {
                    samples.push((sample.timestamp, v.to_bits()));
                }
            }
            actual_steady.insert(name, samples);
        }
        let expected = expected_steady.lock().unwrap();
        assert_eq!(actual_steady.len(), expected.len());
        for (name, exp_samples) in expected.iter() {
            let got = actual_steady
                .get(name)
                .unwrap_or_else(|| panic!("missing steady series {name}"));
            let got_set: std::collections::HashSet<(i64, u64)> = got.iter().copied().collect();
            for &(ts, bits) in exp_samples {
                assert!(
                    got_set.contains(&(ts, bits)),
                    "missing committed sample ({ts}, {bits}) for {name}"
                );
            }
        }
        let steady_matchers = [crate::Matcher::equal("role", "steady")];
        let steady_groups: [&[crate::Matcher]; 1] = [&steady_matchers];
        let mut exemplars = reopened
            .exemplar_querier(i64::MIN..i64::MAX)?
            .select(&steady_groups)?;
        assert!(
            exemplars.next().is_some(),
            "committed exemplars must survive mixed stress + reopen"
        );
        drop(reopened);
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }
}
