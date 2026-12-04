use crate::ErrorKind;

pub(crate) mod live;
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::{BufReader, Read},
    mem::size_of,
    ops::{Range, RangeInclusive},
    path::{Path, PathBuf},
    time::Instant,
};

use crate::{
    CancellationToken, Error, FloatChunkEncoding, FloatHistogram, Histogram, Result, Sample,
    SampleValue, Store, WalReader, WalRecord, WalSample, WalSeries,
    decode::{Cursor, verify_crc},
};

/// Policies and limits for reconstructing an immutable TSDB head from its files.
#[derive(Clone, Debug)]
pub struct ReplayOptions {
    /// Reconstruct histogram chunks with start timestamps. Defaults to true.
    /// Set false to reproduce classic histogram encoding and discard their STs.
    pub store_histogram_start_timestamps: bool,
    /// Target scalar samples per reconstructed in-order chunk. Defaults to 120.
    /// Must be nonzero; Go can cut sooner by time/bytes or at twice this count.
    pub samples_per_chunk: u16,
    /// In-order chunk range in milliseconds. Defaults to two hours; must be positive.
    pub chunk_range_ms: i64,
    /// Scalar appender used to reconstruct in-order cuts. Defaults to classic
    /// XOR, like Go `DefaultOptions` and [`crate::DbOptions`]; XOR drops
    /// recorded start timestamps, so choose XOR2 to preserve them.
    /// `Tsdb` also re-encodes merged float chunks with it.
    pub float_chunk_encoding: FloatChunkEncoding,
    /// Maximum samples per reconstructed out-of-order chunk, matching Go's
    /// `OutOfOrderCapMax`. Must be nonzero. Defaults to 32.
    ///
    /// This affects chunk boundaries and marker replay, not just memory usage.
    pub out_of_order_cap_max: u8,
    /// Maximum retained head exemplars, across all series. Zero disables storage.
    /// Retention evicts the oldest ingestion, regardless of exemplar timestamps.
    pub max_exemplars: usize,
    /// Allowed exemplar lateness relative to the newest timestamp in its series.
    /// The boundary is exclusive. Zero (the default) and negative values disable
    /// out-of-order exemplar insertion. Ordinary sample replay is unaffected.
    pub exemplar_out_of_order_window_ms: i64,
    /// Maximum encoded/decompressed WAL record or encoded head chunk size.
    /// Zstandard windows stay capped at 64 MiB even when this is larger, as
    /// [`crate::DbOptions`] lifts it for WAL records. A head chunk claiming
    /// more than 64 MiB is corruption, whatever this says.
    pub max_record_bytes: usize,
    /// Optional accounted replay workspace allowance, excluding opened block indexes.
    ///
    /// Includes retained encoded chunks, label/reference tables and sample storage.
    /// Each decoded WAL record is charged until it is applied: with a limit,
    /// replay decodes on the opening thread, one record at a time, instead of
    /// on a helper thread. Record decompression is bounded separately by
    /// record size.
    /// This is a conservative allowance, not an operating-system RSS limit.
    /// It bounds opening only: a writable [`crate::Db`] lifts it once the head
    /// is open, and, like Go, its head then has no memory limit.
    /// [`crate::Db::memory_stats`] reports what the head and its views hold.
    pub max_head_bytes: Option<usize>,
    /// Cooperative cancellation during file loading and record replay.
    pub cancellation: CancellationToken,
    /// Optional monotonic replay deadline.
    pub deadline: Option<Instant>,
    /// Allow shard hints on queries that include the head, like Go's
    /// `Options.EnableSharding`. Defaults to false, as in Go `DefaultOptions`:
    /// such queries then fail. Block-only queries always accept shard hints.
    /// `ReadOnlyDb` ignores this and keeps Go DBReadOnly's disabled sharding.
    pub enable_head_sharding: bool,
    /// Load the newest `chunk_snapshot.N.M` directory before replaying the WAL
    /// after its segment and offset, like Go `Options.EnableMemorySnapshotOnShutdown`.
    /// Defaults to false, as in Go. Snapshots are never written or deleted.
    /// `ReadOnlyDb` ignores this, as Go DBReadOnly never loads snapshots.
    pub enable_memory_snapshot_on_shutdown: bool,
}

/// Head chunk cap, whatever [`ReplayOptions::max_record_bytes`] says: chunks
/// hold at most a few hundred samples, so a frame claiming more is corrupt.
const MAX_HEAD_CHUNK_BYTES: usize = 64 * 1024 * 1024;

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            store_histogram_start_timestamps: true,
            samples_per_chunk: 120,
            chunk_range_ms: 7_200_000,
            float_chunk_encoding: FloatChunkEncoding::Xor,
            out_of_order_cap_max: 32,
            max_exemplars: 0,
            exemplar_out_of_order_window_ms: 0,
            max_record_bytes: 64 * 1024 * 1024,
            max_head_bytes: None,
            cancellation: CancellationToken::new(),
            deadline: None,
            enable_head_sharding: false,
            enable_memory_snapshot_on_shutdown: false,
        }
    }
}

impl ReplayOptions {
    /// Go DBReadOnly defaults: classic XOR and histogram chunks without start timestamps.
    /// Other replay policies and resource limits retain their ordinary defaults.
    pub fn read_only() -> Self {
        Self {
            float_chunk_encoding: FloatChunkEncoding::Xor,
            store_histogram_start_timestamps: false,
            ..Self::default()
        }
    }
}

/// Replay observations, including records intentionally skipped like Prometheus.
#[derive(Clone, Debug, Default)]
pub struct ReplayStats {
    /// Complete checkpoint records read.
    pub checkpoint_records: u64,
    /// Complete WAL records read after the checkpoint.
    pub wal_records: u64,
    /// Complete out-of-order WBL records read.
    pub wbl_records: u64,
    /// Distinct retained label sets with samples, chunks or recent exemplars.
    pub series: usize,
    /// Encoded head chunks retained for lazy sample decoding.
    pub head_chunks: usize,
    /// Head files virtually discarded after body corruption or chunk-order errors.
    /// Empty last-file repair is separate; data files are never deleted.
    pub discarded_head_files: usize,
    /// WAL/WBL samples retained outside encoded chunks.
    pub samples: usize,
    /// Empty, unknown, or unsupported WBL records skipped during replay.
    pub unknown_records: u64,
    /// Samples whose series definitions were unavailable.
    pub unknown_series_samples: u64,
    /// Persisted head chunks whose series definitions were unavailable.
    pub unknown_series_chunks: usize,
    /// Samples skipped because their histogram schema is unknown.
    pub unknown_schema_samples: u64,
    /// WAL samples older than the persisted replay cutoff.
    pub samples_before_cutoff: u64,
    /// WAL samples already covered by persisted in-order head chunks.
    pub samples_in_chunks: u64,
    /// Repeated or out-of-order samples skipped in the in-order WAL.
    pub non_increasing_wal_samples: u64,
    /// Exemplars decoded but not included in time-series sample queries.
    pub exemplars: u64,
    /// Metadata entries decoded but not included in time-series sample queries.
    pub metadata: u64,
    /// Effective persisted in-order replay cutoff, inclusive.
    pub min_valid_time: i64,
    /// Final Go `WALReplayStatus` after [`crate::Tsdb`] opens; `None` for
    /// [`crate::ReadOnlyDb`], whose Go counterpart does not expose it.
    pub wal_replay_status: Option<crate::WalReplayStatus>,
    /// Chunk snapshot selected when `enable_memory_snapshot_on_shutdown` is set.
    pub chunk_snapshot: Option<crate::ChunkSnapshotStats>,
    /// Corruption that Go `DB.Open` repairs; replay stopped there, as in Go.
    /// Always `None` for [`crate::ReadOnlyDb`], which fails like Go DBReadOnly.
    pub wal_repair: Option<WalRepair>,
}

/// A corrupt WAL or WBL that Go `DB.Open` repairs, replayed as if repaired.
///
/// Go stops replay at the first corrupt record of the checkpoint, a WAL
/// segment or a WBL segment and keeps the head built so far; WAL corruption
/// also skips the WBL. `wlog.WL.Repair` then deletes the later segments of
/// that log and rewrites `segment` with the records ending before `offset`.
/// [`crate::Tsdb`] reproduces the resulting head and changes no file;
/// [`crate::Db`] also performs the repair, and after a WAL repair replays
/// again, including the WBL. Opening fails where Go's repair would fail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalRepair {
    /// The corruption is in the WBL, not the WAL or its checkpoint.
    pub wbl: bool,
    /// Go `CorruptionErr.Segment`. For a checkpoint this is the index of the
    /// checkpoint's segment, which Go then repairs in the WAL directory.
    pub segment: i64,
    /// Absolute byte offset in the segment, including any skipped chunk
    /// snapshot prefix and zero padding, when reading or decoding failed.
    ///
    /// Matches Go's `CorruptionErr.Offset` when replay starts at byte 0; when
    /// resuming from a chunk snapshot at a non-zero offset, Go counts relative
    /// to the snapshot position whereas this field reports the absolute offset
    /// from the start of the segment.
    pub offset: u64,
}

/// A replay failure Go reports as `wlog.CorruptionErr`.
struct Corruption {
    segment: i64,
    offset: u64,
    error: Error,
}

enum ReplayFailure {
    Fatal(Error),
    Corrupt(Corruption),
}

impl From<Error> for ReplayFailure {
    fn from(error: Error) -> Self {
        Self::Fatal(error)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Stream {
    Checkpoint,
    Wal,
    Wbl,
}

/// Go wraps reader and decoder errors in `CorruptionErr`; Rust-only limits stay fatal.
/// One decoded replay record, or the failure that ends its stream.
enum Decoded {
    // With its unknown-schema and before-cutoff sample counts.
    Record(Option<WalRecord>, u64, u64),
    Failed(ReplayFailure),
}

/// Heap bytes held by a decoded record while it waits to be applied.
fn decoded_bytes(record: &WalRecord) -> usize {
    fn vec<T>(items: &Vec<T>) -> usize {
        items.capacity().saturating_mul(size_of::<T>())
    }
    fn labels(labels: &Vec<(String, String)>) -> usize {
        labels.iter().fold(vec(labels), |total, (name, value)| {
            total
                .saturating_add(name.capacity())
                .saturating_add(value.capacity())
        })
    }
    fn value(value: &SampleValue) -> usize {
        match value {
            SampleValue::Float(_) => 0,
            SampleValue::Histogram(h) => [
                size_of::<Histogram>(),
                vec(&h.positive_spans),
                vec(&h.negative_spans),
                vec(&h.positive_buckets),
                vec(&h.negative_buckets),
                vec(&h.custom_values),
            ]
            .into_iter()
            .fold(0, usize::saturating_add),
            SampleValue::FloatHistogram(h) => [
                size_of::<FloatHistogram>(),
                vec(&h.positive_spans),
                vec(&h.negative_spans),
                vec(&h.positive_buckets),
                vec(&h.negative_buckets),
                vec(&h.custom_values),
            ]
            .into_iter()
            .fold(0, usize::saturating_add),
        }
    }
    match record {
        WalRecord::Series(series) => series.iter().fold(vec(series), |total, series| {
            total.saturating_add(labels(&series.labels))
        }),
        WalRecord::Samples(samples) => samples.iter().fold(vec(samples), |total, sample| {
            total.saturating_add(value(&sample.sample.value))
        }),
        WalRecord::Tombstones(tombstones) => vec(tombstones),
        WalRecord::Exemplars(exemplars) => {
            exemplars.iter().fold(vec(exemplars), |total, exemplar| {
                total.saturating_add(labels(&exemplar.labels))
            })
        }
        WalRecord::Metadata(metadata) => metadata.iter().fold(vec(metadata), |total, metadata| {
            total
                .saturating_add(metadata.unit.capacity())
                .saturating_add(metadata.help.capacity())
        }),
        WalRecord::MmapMarkers(markers) => vec(markers),
        WalRecord::MinValidTime(_) | WalRecord::Unknown { .. } => 0,
    }
}

/// Decodes the record types Go replay decodes; `None` for those it skips.
fn decode_replay(
    bytes: &[u8],
    out_of_order: bool,
    unknown_schemas: &mut u64,
    cutoff: crate::wal_record::Cutoff<'_>,
    spare: Vec<WalSample>,
) -> Result<Option<WalRecord>> {
    // Go replay ignores empty and unknown records for forward compatibility.
    // The WAL loader does not decode mmap markers or MinValidTime records.
    Ok(Some(if bytes.is_empty() {
        WalRecord::Unknown { kind: 0 }
    } else if out_of_order && !matches!(bytes[0], 2 | 5 | 7..=13) {
        WalRecord::Unknown { kind: bytes[0] }
    } else if !out_of_order && matches!(bytes[0], 5 | 14) {
        return Ok(None);
    } else {
        crate::wal_record::decode_record_reusing(bytes, unknown_schemas, cutoff, spare)?
    }))
}

fn corruption(reader: &crate::WalSegmentsReader, error: Error) -> ReplayFailure {
    match error.kind() {
        ErrorKind::Cancelled
        | ErrorKind::DeadlineExceeded
        | ErrorKind::LimitExceeded { .. }
        | ErrorKind::AllocationFailed => ReplayFailure::Fatal(error),
        _ => ReplayFailure::Corrupt(Corruption {
            segment: reader.segment().unwrap_or(-1),
            offset: reader.offset(),
            error,
        }),
    }
}

#[derive(Debug)]
pub(crate) struct HeadSnapshot {
    // Shared with later versions while the visible series stay the same.
    pub index: std::sync::Arc<crate::head_index::HeadIndex>,
    // Unchanged series are shared between published versions.
    pub series: SeriesSet,
    pub exemplars: std::sync::Arc<Vec<crate::exemplar::ExemplarSeries>>,
    // Sample and chunk totals of a lazy view are summed when first asked.
    pub stats: ReplayStats,
    pub lazy_stats: std::sync::OnceLock<ReplayStats>,
    pub time_range: Option<RangeInclusive<i64>>,
    pub out_of_order_time_range: Option<RangeInclusive<i64>>,
    // Go's head `EnableSharding`; DBReadOnly heads keep it disabled.
    pub sharding: bool,
    // Go's stale-series gauge increments from a snapshot later reset away.
    pub stale_series_drift: u64,
    // Retained snapshot tombstone intervals of references without a series.
    pub orphan_tombstones: u64,
}

/// The series of a head snapshot, in label order. Either built series, or,
/// for a writable database's view, series built when first read, as of the
/// view's epoch.
#[derive(Default)]
pub(crate) struct SeriesSet(SeriesRepr);

#[derive(Default)]
enum SeriesRepr {
    #[default]
    Empty,
    Built(Vec<std::sync::Arc<HeadSeries>>),
    Lazy(LazySeries),
}

/// Builds the series of a lazy view. Implemented by the writable head, whose
/// lock it takes; the view keeps it alive and its drop releases the view.
pub(crate) trait SeriesSource: Send + Sync {
    /// The series at head `position` as it was at `epoch`, with its sample and
    /// chunk counts, or None when the head is closing: closing fills the cells
    /// of every live view itself.
    fn series(&self, position: live::SlotId, epoch: u64) -> Option<BuiltSeries>;

    /// [`Self::series`] for several positions, written into `out` in order.
    /// Returns how many were written (fewer than `positions.len()` when the
    /// head is closing).
    fn series_batch(
        &self,
        positions: &[live::SlotId],
        epoch: u64,
        out: &mut [Option<BuiltSeries>],
    ) -> usize {
        let mut written = 0;
        for (slot, &position) in out.iter_mut().zip(positions) {
            let Some(built) = self.series(position, epoch) else {
                break;
            };
            *slot = Some(built);
            written += 1;
        }
        written
    }
}

/// Series [`SeriesSet::prefetch`] builds per source call, sharing its lock.
pub(crate) const LAZY_BATCH: usize = 32;

/// A built series and its statistics contributions.
pub(crate) type BuiltSeries = (std::sync::Arc<HeadSeries>, usize, usize);

/// The cells of a lazy view, filled on first read or when the head closes.
/// They are allocated in chunks on first use, so a view costs O(1).
pub(crate) struct LazyCells {
    pub(crate) epoch: u64,
    pub(crate) positions: std::sync::Arc<Vec<live::SlotId>>,
    chunks: Box<[std::sync::OnceLock<CellChunk>]>,
    // Set once the closing head has filled every cell it could.
    closed: std::sync::OnceLock<()>,
}

const CELL_CHUNK: usize = 256;

type CellChunk = Box<[std::sync::OnceLock<BuiltSeries>]>;

/// A series' reference and labels, which the postings index reads.
pub(crate) type SeriesLabels = (u64, std::sync::Arc<[(String, String)]>);

impl LazyCells {
    pub(crate) fn new(epoch: u64, positions: std::sync::Arc<Vec<live::SlotId>>) -> Self {
        let chunks = (0..positions.len().div_ceil(CELL_CHUNK))
            .map(|_| std::sync::OnceLock::new())
            .collect();
        Self {
            epoch,
            positions,
            chunks,
            closed: std::sync::OnceLock::new(),
        }
    }

    /// The closing head filled the cells; readers waiting for them go on.
    pub(crate) fn close(&self) {
        let _ = self.closed.set(());
    }

    pub(crate) fn cell(&self, position: usize) -> &std::sync::OnceLock<BuiltSeries> {
        let chunk = self.chunks[position / CELL_CHUNK].get_or_init(|| {
            let len = CELL_CHUNK.min(self.positions.len() - position / CELL_CHUNK * CELL_CHUNK);
            (0..len).map(|_| std::sync::OnceLock::new()).collect()
        });
        &chunk[position % CELL_CHUNK]
    }
}

struct LazySeries {
    source: std::sync::Arc<dyn SeriesSource>,
    cells: std::sync::Arc<LazyCells>,
}

impl SeriesSet {
    pub(crate) fn new(series: Vec<std::sync::Arc<HeadSeries>>) -> Self {
        Self(SeriesRepr::Built(series))
    }

    pub(crate) fn lazy(
        source: std::sync::Arc<dyn SeriesSource>,
        cells: std::sync::Arc<LazyCells>,
    ) -> Self {
        Self(SeriesRepr::Lazy(LazySeries { source, cells }))
    }

    pub(crate) fn len(&self) -> usize {
        match &self.0 {
            SeriesRepr::Empty => 0,
            SeriesRepr::Built(series) => series.len(),
            SeriesRepr::Lazy(lazy) => lazy.cells.positions.len(),
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn iter(&self) -> SeriesSetIter<'_> {
        let len = self.len();
        SeriesSetIter {
            series: self,
            range: 0..len,
            batched: false,
            front_prefetched: 0,
            back_prefetched: len,
        }
    }

    /// Like [`Self::iter`], for internal full-head scans that prefetch
    /// [`LAZY_BATCH`] series even on step-by-step `next`/`next_back` calls.
    pub(crate) fn iter_batched(&self) -> SeriesSetIter<'_> {
        let len = self.len();
        SeriesSetIter {
            series: self,
            range: 0..len,
            batched: true,
            front_prefetched: 0,
            back_prefetched: len,
        }
    }

    pub(crate) fn is_lazy(&self) -> bool {
        matches!(self.0, SeriesRepr::Lazy(_))
    }

    /// Build the lazy series at `positions`, which a query is about to read,
    /// a batch per lock instead of one lock each. Only those are built.
    pub(crate) fn prefetch(&self, positions: &[usize]) {
        if let SeriesRepr::Lazy(lazy) = &self.0 {
            lazy.prefetch(positions);
        }
    }

    // Sample and head chunk totals, building lazy series in batches as needed.
    pub(crate) fn totals(&self) -> Option<(usize, usize)> {
        let SeriesRepr::Lazy(lazy) = &self.0 else {
            return None;
        };
        let (mut samples, mut chunks) = (0, 0);
        let mut batch = [0; LAZY_BATCH];
        let mut start = 0;
        while start < self.len() {
            let end = self.len().min(start + LAZY_BATCH);
            for (slot, position) in batch.iter_mut().zip(start..end) {
                *slot = position;
            }
            lazy.prefetch(&batch[..end - start]);
            for position in start..end {
                let built = lazy.built(position);
                samples += built.1;
                chunks += built.2;
            }
            start = end;
        }
        Some((samples, chunks))
    }
}

/// Label-order iterator over [`SeriesSet`].
///
/// Step-by-step `next`/`next_back` calls stay incremental by default so callers
/// that stop early never materialize unread lazy series; consuming full-scan
/// operations (`fold`/`rfold`, used by `for_each`/`count`) and
/// [`SeriesSet::iter_batched`] prefetch in [`LAZY_BATCH`] chunks.
#[derive(Clone)]
pub(crate) struct SeriesSetIter<'a> {
    series: &'a SeriesSet,
    range: Range<usize>,
    batched: bool,
    front_prefetched: usize,
    back_prefetched: usize,
}

impl<'a> Iterator for SeriesSetIter<'a> {
    type Item = &'a HeadSeries;

    fn next(&mut self) -> Option<Self::Item> {
        if self.range.is_empty() {
            return None;
        }
        let position = self.range.start;
        if self.batched && self.series.is_lazy() && position >= self.front_prefetched {
            let end = (position + LAZY_BATCH)
                .min(self.range.end)
                .min(self.back_prefetched);
            if position < end {
                let mut batch = [0; LAZY_BATCH];
                for (slot, idx) in batch.iter_mut().zip(position..end) {
                    *slot = idx;
                }
                self.series.prefetch(&batch[..end - position]);
                self.front_prefetched = end;
            }
        }
        self.range.start += 1;
        Some(&self.series[position])
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.range.size_hint()
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        self.range.start = self.range.start.saturating_add(n).min(self.range.end);
        self.next()
    }

    fn fold<B, F>(mut self, mut accum: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        if !self.series.is_lazy() {
            for position in self.range {
                accum = f(accum, &self.series[position]);
            }
            return accum;
        }
        let mut batch = [0; LAZY_BATCH];
        while self.range.start < self.range.end {
            let start = self.range.start;
            let end = (start + LAZY_BATCH).min(self.range.end);
            if end > self.front_prefetched && start < self.back_prefetched {
                let pre_start = start.max(self.front_prefetched);
                let pre_end = end.min(self.back_prefetched);
                if pre_start < pre_end {
                    for (slot, idx) in batch.iter_mut().zip(pre_start..pre_end) {
                        *slot = idx;
                    }
                    self.series.prefetch(&batch[..pre_end - pre_start]);
                    self.front_prefetched = pre_end;
                }
            }
            self.range.start = end;
            for position in start..end {
                accum = f(accum, &self.series[position]);
            }
        }
        accum
    }
}

impl DoubleEndedIterator for SeriesSetIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.range.is_empty() {
            return None;
        }
        let position = self.range.end - 1;
        if self.batched && self.series.is_lazy() && position < self.back_prefetched {
            let start = self
                .range
                .end
                .saturating_sub(LAZY_BATCH)
                .max(self.range.start)
                .max(self.front_prefetched);
            if start < self.range.end {
                let mut batch = [0; LAZY_BATCH];
                for (slot, idx) in batch.iter_mut().zip(start..self.range.end) {
                    *slot = idx;
                }
                self.series.prefetch(&batch[..self.range.end - start]);
                self.back_prefetched = start;
            }
        }
        self.range.end -= 1;
        Some(&self.series[position])
    }

    fn nth_back(&mut self, n: usize) -> Option<Self::Item> {
        self.range.end = self.range.end.saturating_sub(n).max(self.range.start);
        self.next_back()
    }

    fn rfold<B, F>(mut self, mut accum: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        if !self.series.is_lazy() {
            for position in self.range.rev() {
                accum = f(accum, &self.series[position]);
            }
            return accum;
        }
        let mut batch = [0; LAZY_BATCH];
        while self.range.start < self.range.end {
            let end = self.range.end;
            let start = end.saturating_sub(LAZY_BATCH).max(self.range.start);
            if start < self.back_prefetched && end > self.front_prefetched {
                let pre_start = start.max(self.front_prefetched);
                let pre_end = end.min(self.back_prefetched);
                if pre_start < pre_end {
                    for (slot, idx) in batch.iter_mut().zip(pre_start..pre_end) {
                        *slot = idx;
                    }
                    self.series.prefetch(&batch[..pre_end - pre_start]);
                    self.back_prefetched = pre_start;
                }
            }
            self.range.end = start;
            for position in (start..end).rev() {
                accum = f(accum, &self.series[position]);
            }
        }
        accum
    }
}

impl ExactSizeIterator for SeriesSetIter<'_> {
    fn len(&self) -> usize {
        self.range.len()
    }
}

impl std::iter::FusedIterator for SeriesSetIter<'_> {}

impl LazySeries {
    fn built(&self, position: usize) -> &BuiltSeries {
        let cell = self.cells.cell(position);
        if let Some(built) = cell.get() {
            return built;
        }
        // Build outside the cell: a closing head fills cells concurrently, and
        // may close on this thread when the source drops the last database.
        match self
            .source
            .series(self.cells.positions[position], self.cells.epoch)
        {
            Some(built) => cell.get_or_init(|| built),
            None => {
                self.cells.closed.wait();
                cell.get()
                    .expect("a view's unread series are built before its database closes")
            }
        }
    }

    // Build the unbuilt cells at `positions`, LAZY_BATCH per source call, using
    // stack scratch so prefetching never allocates on the heap.
    fn prefetch(&self, positions: &[usize]) {
        let mut unbuilt = [0; LAZY_BATCH];
        let mut heads = [live::SlotId::default(); LAZY_BATCH];
        let mut built: [Option<BuiltSeries>; LAZY_BATCH] = [const { None }; LAZY_BATCH];
        for batch in positions.chunks(LAZY_BATCH) {
            let mut count = 0;
            for &position in batch {
                if self.cells.cell(position).get().is_none()
                    && !unbuilt[..count].contains(&position)
                {
                    unbuilt[count] = position;
                    heads[count] = self.cells.positions[position];
                    count += 1;
                }
            }
            if count == 0 {
                continue;
            }
            let written =
                self.source
                    .series_batch(&heads[..count], self.cells.epoch, &mut built[..count]);
            for (&position, slot) in unbuilt[..written].iter().zip(&mut built[..written]) {
                // Another reader may have built it meanwhile: the same version.
                if let Some(series) = slot.take() {
                    let _ = self.cells.cell(position).set(series);
                }
            }
            if written < count {
                // The head is closing; `built` waits for it to fill the rest.
                return;
            }
        }
    }
}

impl std::ops::Index<usize> for SeriesSet {
    type Output = HeadSeries;

    fn index(&self, position: usize) -> &HeadSeries {
        match &self.0 {
            SeriesRepr::Empty => panic!("series {position} of an empty set"),
            SeriesRepr::Built(series) => &series[position],
            SeriesRepr::Lazy(lazy) => &lazy.built(position).0,
        }
    }
}

impl std::fmt::Debug for SeriesSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SeriesSet({} series)", self.len())
    }
}

impl HeadSnapshot {
    /// Replay statistics, with a lazy view's sample and chunk totals.
    pub(crate) fn stats(&self) -> &ReplayStats {
        match self.series.is_lazy() {
            false => &self.stats,
            true => self.lazy_stats.get_or_init(|| {
                let (samples, chunks) = self.series.totals().expect("lazy series");
                let mut stats = self.stats.clone();
                stats.samples = samples;
                stats.head_chunks = chunks;
                stats
            }),
        }
    }
}

#[derive(Debug)]
pub(crate) struct HeadSeries {
    pub reference: u64,
    // Shared with the writable head and other published versions.
    pub labels: std::sync::Arc<[(String, String)]>,
    pub chunks: Vec<HeadChunk>,
    pub samples: Vec<HeadSample>,
    pub in_order_chunks: Vec<ReplayedChunk>,
    pub out_of_order: Vec<HeadSample>,
    pub out_of_order_chunks: Vec<ReplayedChunk>,
    // Sample offset of the active OOO chunk; its encoded runs are selected together.
    pub out_of_order_active_start: usize,
    pub tombstones: crate::tombstones::IntervalSet,
    // The last persisted chunk is a restored snapshot head chunk still open in Go.
    pub open_snapshot_chunk: bool,
    // Go's `sampleState` restored from a snapshot head chunk record: stale,
    // histogram. Later in-order WAL samples take precedence.
    pub restored_state: Option<(bool, bool)>,
}

/// Encoded chunk bytes: a prefix of immutable shared bytes.
///
/// A published open chunk is the first `len` bytes of a per-series buffer that
/// the head rewrites in place only while no published version holds it, and
/// otherwise replaces, like copy on write. Views therefore read the bytes
/// directly, and publishing a view after appends copies only the new bytes.
#[derive(Clone)]
pub(crate) struct ChunkPayload {
    bytes: std::sync::Arc<[u8]>,
    len: usize,
}

impl Default for ChunkPayload {
    fn default() -> Self {
        static EMPTY: std::sync::OnceLock<std::sync::Arc<[u8]>> = std::sync::OnceLock::new();
        let bytes = std::sync::Arc::clone(EMPTY.get_or_init(|| std::sync::Arc::from(&[][..])));
        Self { bytes, len: 0 }
    }
}

impl ChunkPayload {
    /// Consume the payload and return its shared backing slice, for deferred drop.
    pub(crate) fn into_bytes(self) -> std::sync::Arc<[u8]> {
        self.bytes
    }

    #[cfg(test)]
    pub(crate) fn bytes_arc(&self) -> &std::sync::Arc<[u8]> {
        &self.bytes
    }
    /// The first `len` bytes of `bytes`.
    pub(crate) fn prefix(bytes: std::sync::Arc<[u8]>, len: usize) -> Self {
        debug_assert!(len <= bytes.len());
        Self { bytes, len }
    }

    /// Rewrite the prefix to `bytes` in place, when no other payload shares
    /// the buffer and it is large enough. The first `mirrored` bytes are
    /// already there, except the header (the sample count, and the XOR2 start
    /// timestamp header) and the last byte, which appends rewrite.
    pub(crate) fn rewrite(&mut self, bytes: &[u8], mirrored: usize) -> bool {
        if self.bytes.len() < bytes.len() {
            return false;
        }
        let Some(buffer) = std::sync::Arc::get_mut(&mut self.bytes) else {
            return false;
        };
        let header = bytes.len().min(3);
        buffer[..header].copy_from_slice(&bytes[..header]);
        let from = mirrored.saturating_sub(1).min(bytes.len());
        buffer[from..bytes.len()].copy_from_slice(&bytes[from..]);
        self.len = bytes.len();
        true
    }

    // Whether both are the same shared bytes.
    pub(crate) fn same_bytes(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.bytes, &other.bytes) && self.len == other.len
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl std::ops::Deref for ChunkPayload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

impl From<&[u8]> for ChunkPayload {
    fn from(bytes: &[u8]) -> Self {
        Self::from(std::sync::Arc::<[u8]>::from(bytes))
    }
}

impl From<Vec<u8>> for ChunkPayload {
    fn from(bytes: Vec<u8>) -> Self {
        Self::from(std::sync::Arc::<[u8]>::from(bytes))
    }
}

impl From<std::sync::Arc<[u8]>> for ChunkPayload {
    fn from(bytes: std::sync::Arc<[u8]>) -> Self {
        let len = bytes.len();
        Self { bytes, len }
    }
}

impl PartialEq for ChunkPayload {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Eq for ChunkPayload {}

impl std::fmt::Debug for ChunkPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ChunkPayload({} bytes)", self.len())
    }
}

/// Physical chunk metadata retained alongside decoded replay samples.
///
/// A chunk either covers `start..end` of its series' decoded samples or, for
/// in-order scalar runs, holds Go's encoded chunk bytes. An encoded chunk's
/// empty range sits where its samples fall among the decoded ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReplayedChunk {
    pub start: usize,
    pub end: usize,
    pub encoding: u8,
    pub reset_header: u8,
    // Cached staleness of the newest sample in an encoded scalar chunk so
    // `HeadReader::num_stale_series` and `num_native_histogram_series` do not
    // decode its payload. `None` for decoded ranges or uncached chunks.
    pub last_stale: Option<bool>,
    // Encoded payload, empty for decoded ranges, with its bounds and size.
    // Sealed payloads are immutable and shared by published versions.
    pub data: ChunkPayload,
    pub min_time: i64,
    pub max_time: i64,
    pub count: usize,
}

impl ReplayedChunk {
    pub(crate) fn new(range: Range<usize>, encoding: u8, reset_header: u8) -> Self {
        Self {
            start: range.start,
            end: range.end,
            encoding,
            reset_header,
            last_stale: None,
            data: ChunkPayload::default(),
            min_time: 0,
            max_time: 0,
            count: 0,
        }
    }
    pub(crate) fn range(&self) -> Range<usize> {
        self.start..self.end
    }
    // Decoded samples covered; encoded chunks cover none.
    pub(crate) fn len(&self) -> usize {
        self.end - self.start
    }
    pub(crate) fn is_encoded(&self) -> bool {
        !self.data.is_empty()
    }
    // Samples in the chunk, decoded or encoded.
    pub(crate) fn sample_count(&self) -> usize {
        if self.is_encoded() {
            self.count
        } else {
            self.len()
        }
    }
    // Inclusive timestamp bounds; decoded ranges read them from `samples`.
    pub(crate) fn bounds(&self, samples: &[HeadSample]) -> (i64, i64) {
        if self.is_encoded() {
            (self.min_time, self.max_time)
        } else {
            (
                samples[self.start].timestamp,
                samples[self.end - 1].timestamp,
            )
        }
    }
}

/// Shared backing file for persisted `chunks_head` segment frames.
#[derive(Debug)]
pub(crate) enum HeadChunkFile {
    File(File),
    #[cfg(feature = "mmap")]
    Mapped(crate::storage::Bytes),
}

impl HeadChunkFile {
    pub(crate) fn from_file(file: File) -> Self {
        Self::File(file)
    }

    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub(crate) unsafe fn map(path: &Path) -> Result<Self> {
        // SAFETY: The caller guarantees the `chunks_head` file stays unchanged
        // for the lifetime of the mapping.
        Ok(Self::Mapped(unsafe {
            crate::storage::Bytes::map_file(path)?
        }))
    }

    pub(crate) fn is_buffered(&self) -> bool {
        matches!(self, Self::File(_))
    }

    fn file_ref(&self) -> Option<&File> {
        match self {
            Self::File(file) => Some(file),
            #[cfg(feature = "mmap")]
            Self::Mapped(_) => None,
        }
    }

    #[cfg(feature = "mmap")]
    fn mapped_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Mapped(bytes) => Some(bytes),
            Self::File(_) => None,
        }
    }

    pub(crate) fn read<'a>(
        &'a self,
        offset: u64,
        len: usize,
        context: Option<&crate::control::QueryContext>,
    ) -> Result<std::borrow::Cow<'a, [u8]>> {
        if let Some(context) = context {
            context.check()?;
        }
        match self {
            #[cfg(feature = "mmap")]
            Self::Mapped(bytes) => {
                let start = usize::try_from(offset).map_err(|_| {
                    ErrorKind::InvalidData("head chunk offset exceeds address space")
                })?;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
                let slice = bytes
                    .get(start..end)
                    .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
                Ok(std::borrow::Cow::Borrowed(slice))
            }
            Self::File(file) => {
                let mut buf = Vec::new();
                buf.try_reserve_exact(len)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                buf.resize(len, 0);
                crate::block::read_exact_at(file, &mut buf, offset)?;
                if let Some(context) = context {
                    context.check()?;
                }
                Ok(std::borrow::Cow::Owned(buf))
            }
        }
    }
}

/// Backing storage for a persisted [`HeadChunk`] payload.
///
/// Chunks restored from a chunk snapshot (or built in tests) hold heap bytes
/// (`Owned`). Chunks persisted in `chunks_head` hold only a shared handle to
/// their segment file plus their validated payload offset and length (`Disk`).
#[derive(Clone)]
pub(crate) enum HeadChunkData {
    Owned(std::sync::Arc<[u8]>),
    Disk {
        file: std::sync::Arc<HeadChunkFile>,
        offset: u64,
        len: u32,
    },
}

impl HeadChunkData {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.len(),
            Self::Disk { len, .. } => *len as usize,
        }
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.len(),
            Self::Disk { .. } => 0,
        }
    }

    pub(crate) fn needs_read_buffer(&self) -> bool {
        matches!(self, Self::Disk { file, .. } if file.is_buffered())
    }

    pub(crate) fn read(
        &self,
        context: Option<&crate::control::QueryContext>,
    ) -> Result<std::borrow::Cow<'_, [u8]>> {
        match self {
            Self::Owned(bytes) => {
                if let Some(context) = context {
                    context.check()?;
                }
                Ok(std::borrow::Cow::Borrowed(bytes))
            }
            Self::Disk { file, offset, len } => file.read(*offset, *len as usize, context),
        }
    }

    #[cfg(test)]
    pub(crate) fn as_ptr(&self) -> *const u8 {
        match self {
            Self::Owned(bytes) => bytes.as_ptr(),
            Self::Disk { .. } => panic!("disk-backed head chunk has no heap pointer"),
        }
    }
}

impl From<Vec<u8>> for HeadChunkData {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Owned(bytes.into())
    }
}

impl From<&[u8]> for HeadChunkData {
    fn from(bytes: &[u8]) -> Self {
        Self::Owned(bytes.into())
    }
}

impl From<std::sync::Arc<[u8]>> for HeadChunkData {
    fn from(bytes: std::sync::Arc<[u8]>) -> Self {
        Self::Owned(bytes)
    }
}

#[cfg(test)]
impl PartialEq for HeadChunkData {
    fn eq(&self, other: &Self) -> bool {
        match (self.read(None), other.read(None)) {
            (Ok(left), Ok(right)) => *left == *right,
            _ => false,
        }
    }
}

impl std::fmt::Debug for HeadChunkData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Owned(bytes) => write!(f, "HeadChunkData::Owned({} bytes)", bytes.len()),
            Self::Disk { offset, len, .. } => {
                write!(f, "HeadChunkData::Disk(offset={offset}, {len} bytes)")
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HeadChunk {
    pub out_of_order: bool,
    pub encoding: u8,
    pub data: HeadChunkData,
    pub min_time: i64,
    pub max_time: i64,
    pub min_valid_time: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct HeadSample {
    pub timestamp: i64,
    pub start_timestamp: Option<i64>,
    pub value: HeadValue,
}

#[derive(Clone, Debug)]
pub(crate) enum HeadValue {
    Float(f64),
    Histogram(Box<Histogram>),
    FloatHistogram(Box<FloatHistogram>),
}

// Decode an encoded scalar chunk into head samples.
#[cfg(test)]
fn decode_scalars(encoding: u8, data: &[u8]) -> Vec<HeadSample> {
    crate::ChunkSamples::new(encoding, data)
        .unwrap()
        .map(|sample| {
            let sample = sample.unwrap();
            let SampleValue::Float(value) = sample.value else {
                unreachable!("scalar chunk")
            };
            HeadSample {
                timestamp: sample.timestamp,
                start_timestamp: sample.start_timestamp,
                value: HeadValue::Float(value),
            }
        })
        .collect()
}

#[cfg(test)]
impl HeadSeries {
    // Every in-order sample in time order, decoding scalar chunks.
    pub(crate) fn in_order_samples(&self) -> Vec<HeadSample> {
        let mut output = Vec::new();
        for chunk in &self.in_order_chunks {
            if chunk.is_encoded() {
                output.extend(decode_scalars(chunk.encoding, &chunk.data));
            } else {
                output.extend(self.samples[chunk.range()].iter().cloned());
            }
        }
        output
    }
}

impl HeadSample {
    pub(crate) fn to_sample(&self) -> Sample<SampleValue> {
        Sample {
            timestamp: self.timestamp,
            start_timestamp: self.start_timestamp,
            value: match &self.value {
                HeadValue::Float(value) => SampleValue::Float(*value),
                HeadValue::Histogram(value) => SampleValue::Histogram(value.clone()),
                HeadValue::FloatHistogram(value) => SampleValue::FloatHistogram(value.clone()),
            },
        }
    }
}

#[derive(Clone, Debug)]
struct DiskChunk {
    reference: u64,
    out_of_order: bool,
    // Chronological tie-break across in-order persisted sources:
    // 0 = startup chunks_head, 1 = restored chunk_snapshot head, 2 = live m-mapped.
    order_rank: u8,
    chunk: HeadChunk,
}

pub(crate) struct Workspace<'a> {
    // Borrowed while opening; a writable head owns its live copy.
    pub(crate) options: std::borrow::Cow<'a, ReplayOptions>,
    pub(crate) used: usize,
}

impl Workspace<'_> {
    pub(crate) fn check(&self) -> Result<()> {
        if self.options.cancellation.is_cancelled() {
            return Err(ErrorKind::Cancelled.into());
        }
        if self
            .options
            .deadline
            .is_some_and(|time| Instant::now() >= time)
        {
            return Err(ErrorKind::DeadlineExceeded.into());
        }
        Ok(())
    }

    pub(crate) fn charge(&mut self, bytes: usize) -> Result<()> {
        self.check()?;
        let limit = self.options.max_head_bytes.unwrap_or(usize::MAX);
        self.used = self
            .used
            .checked_add(bytes)
            .filter(|used| *used <= limit)
            .ok_or_else(|| {
                crate::Error::from(ErrorKind::LimitExceeded {
                    resource: "head bytes",
                    limit,
                })
            })?;
        Ok(())
    }

    pub(crate) fn slot<T>(&mut self, values: &mut Vec<T>) -> Result<()> {
        self.check()?;
        if values.len() == values.capacity() {
            let additional = values.capacity().max(4);
            let growth = additional
                .checked_mul(size_of::<T>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            self.charge(growth)?;
            if values.try_reserve_exact(additional).is_err() {
                self.used -= growth;
                return Err(ErrorKind::AllocationFailed.into());
            }
        }
        Ok(())
    }
}

// Initial bytes of an open scalar chunk: its header and a first sample.
const SCALAR_CHUNK_START: usize = 64;

fn contiguous(files: &[(u64, PathBuf)]) -> Result<()> {
    if files
        .windows(2)
        .any(|pair| pair[0].0.checked_add(1) != Some(pair[1].0))
    {
        return Err(ErrorKind::InvalidData("gap in WAL segment sequence").into());
    }
    Ok(())
}

pub(crate) fn block_cutoff(store: &Store) -> i64 {
    store
        .blocks()
        .iter()
        .filter(|block| {
            let compaction = &block.meta().compaction;
            !compaction.from_out_of_order()
                && !compaction.from_stale_series()
                && !compaction.from_selected_series()
        })
        .map(|block| block.meta().max_time)
        .max()
        .unwrap_or(i64::MIN)
}

fn listed_head_files(root: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let entries = match fs::read_dir(root.join("chunks_head")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut entries = entries.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_unstable_by_key(|entry| entry.file_name());
    let mut by_sequence = BTreeMap::new();
    for entry in entries {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.is_empty()
            && name.bytes().all(|b| b.is_ascii_digit())
            && let Ok(sequence) = name.parse::<u64>()
        {
            // Go's sorted ReadDir and map assignment retain the last alias.
            by_sequence.insert(sequence, entry.path());
        }
    }
    let files: Vec<_> = by_sequence.into_iter().collect();
    for (_, path) in &files {
        if !fs::metadata(path)?.is_file() {
            return Err(ErrorKind::InvalidData("head segment is not a regular file").into());
        }
    }
    Ok(files)
}

/// Whether the newest head file is one cut just before a crash, its magic
/// still unwritten: shorter than the magic, or zero there. Go's
/// `repairLastChunkFile` deletes it.
fn unwritten_last_file(files: &[(u64, PathBuf)]) -> Result<bool> {
    let Some((sequence, path)) = files.last() else {
        return Ok(false);
    };
    if *sequence == 0 {
        return Ok(false);
    }
    let mut magic = [0; 4];
    let mut file = File::open(path)?;
    let mut count = 0;
    while count < 4 {
        let n = file.read(&mut magic[count..])?;
        if n == 0 {
            break;
        }
        count += n;
    }
    Ok(count < 4 || magic == [0; 4])
}

/// Deletes the newest head file when its magic was never written, like Go's
/// `repairLastChunkFile`. Replay ignores that file, but a writer cuts its
/// next file after it, and the next opening then reads the file without
/// magic before the newest one and fails.
pub(crate) fn remove_unwritten_head_file(root: &Path) -> Result<()> {
    let files = listed_head_files(root)?;
    if unwritten_last_file(&files)? {
        let (_, path) = files.last().expect("unwritten file");
        fs::remove_file(path)?;
        live::sync_dir(&root.join("chunks_head"))?;
    }
    Ok(())
}

pub(crate) fn head_files(root: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut files = listed_head_files(root)?;
    if unwritten_last_file(&files)? {
        files.pop();
    }
    contiguous(&files)?;
    for (_, path) in &files {
        let mut header = [0; 8];
        File::open(path)?.read_exact(&mut header)?;
        if header[..4] != [1, 0x30, 0xbc, 0x91] {
            return Err(ErrorKind::InvalidData("head chunk segment magic").into());
        }
        if header[4] != 1 {
            return Err(ErrorKind::UnsupportedVersion {
                format: "head chunks",
                version: i64::from(header[4]),
            }
            .into());
        }
    }
    Ok(files)
}

#[derive(Default)]
struct HeadChunks {
    chunks: BTreeMap<u64, Vec<DiskChunk>>,
    last_reference: u64,
    discarded_files: usize,
    // The sequence of the first discarded file.
    discarded_from: Option<u64>,
    // Every file was discarded for a chunk-order error, not for damage.
    unordered: bool,
}

enum HeadFileError {
    Fatal(Error),
    Corrupt,
    Unordered,
}
impl From<Error> for HeadFileError {
    fn from(error: Error) -> Self {
        Self::Fatal(error)
    }
}
impl From<ErrorKind> for HeadFileError {
    fn from(kind: ErrorKind) -> Self {
        Self::Fatal(kind.into())
    }
}
impl From<std::io::Error> for HeadFileError {
    fn from(error: std::io::Error) -> Self {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            Self::Corrupt
        } else {
            Self::Fatal(error.into())
        }
    }
}

impl HeadChunks {
    #[allow(clippy::too_many_arguments)]
    fn push_verified_chunk(
        &mut self,
        series: u64,
        reference: u64,
        min_time: i64,
        max_time: i64,
        encoding: u8,
        out_of_order: bool,
        cutoff: i64,
        file: &std::sync::Arc<HeadChunkFile>,
        payload_offset: u64,
        payload_length: usize,
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<(), HeadFileError> {
        if (!out_of_order && max_time < cutoff) || !(1..=6).contains(&encoding) {
            return Ok(());
        }
        // A payload too short for its encoding's header is corruption that
        // the checksum did not catch.
        if payload_length < if encoding == 1 { 2 } else { 3 } {
            return Err(HeadFileError::Corrupt);
        }
        let payload_len = u32::try_from(payload_length)
            .map_err(|_| crate::Error::from(ErrorKind::AllocationFailed))?;
        if !self.chunks.contains_key(&series) {
            workspace.charge(128)?;
        }
        let entries = self.chunks.entry(series).or_default();
        if !out_of_order
            && entries
                .iter()
                .rev()
                .find(|c| !c.out_of_order)
                .is_some_and(|c| c.chunk.max_time >= min_time)
        {
            return Err(HeadFileError::Unordered);
        }
        workspace.slot(entries)?;
        entries.push(DiskChunk {
            reference,
            out_of_order,
            order_rank: 0,
            chunk: HeadChunk {
                out_of_order,
                encoding,
                data: HeadChunkData::Disk {
                    file: std::sync::Arc::clone(file),
                    offset: payload_offset,
                    len: payload_len,
                },
                min_time,
                max_time,
                min_valid_time: if out_of_order { i64::MIN } else { cutoff },
            },
        });
        Ok(())
    }

    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    unsafe fn read_mapped_file(
        &mut self,
        sequence: u64,
        path: &Path,
        cutoff: i64,
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<(), HeadFileError> {
        // SAFETY: The caller guarantees the `chunks_head` file stays unchanged
        // for the lifetime of the mapping.
        let shared = std::sync::Arc::new(unsafe { HeadChunkFile::map(path)? });
        let bytes = shared.mapped_bytes().expect("mapped head chunk file");
        let length = bytes.len() as u64;
        if length < 8 {
            return Err(Error::from(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "short head chunk header",
            ))
            .into());
        }
        let mut offset = 8u64;
        while offset < length {
            workspace.check()?;
            let remaining = length - offset;
            // Go requires the maximum framing size, even for shorter varints.
            const MAX_META_SIZE: u64 = 25 + 5 + 4;
            if remaining < MAX_META_SIZE {
                let tail = &bytes[offset as usize..];
                if tail.iter().any(|&byte| byte != 0) {
                    return Err(HeadFileError::Corrupt);
                }
                break;
            }
            let pos = offset as usize;
            let prefix = &bytes[pos..pos + 25];
            // A zero series/time prefix terminates the file, irrespective of
            // the encoding byte or later preallocated bytes.
            if prefix[..24].iter().all(|&byte| byte == 0) {
                break;
            }
            let reference = sequence << 32
                | u64::from(
                    u32::try_from(offset)
                        .map_err(|_| ErrorKind::InvalidData("head chunk offset exceeds u32"))?,
                );
            let mut cursor = Cursor::new(prefix);
            let series = cursor.be_u64()?;
            let min_time = cursor.be_u64()? as i64;
            let max_time = cursor.be_u64()? as i64;
            let tag = cursor.byte()?;
            let encoding = tag & 0x7f;
            let out_of_order = tag & 0x80 != 0;
            // Go decodes from a five-byte lookahead. An unfinished varint
            // yields length zero and consumes no bytes; CRC then decides recovery.
            let varint = &bytes[pos + 25..pos + 30];
            let mut decoded_length = 0u64;
            let mut varint_len = 0;
            for (i, &byte) in varint.iter().enumerate() {
                decoded_length |= u64::from(byte & 0x7f) << (7 * i);
                if byte < 128 {
                    varint_len = i + 1;
                    break;
                }
            }
            if varint_len == 0 {
                decoded_length = 0;
            }
            let payload_length =
                usize::try_from(decoded_length).map_err(|_| ErrorKind::AllocationFailed)?;
            let frame_length = 25usize
                .checked_add(varint_len)
                .and_then(|n| n.checked_add(payload_length))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            let end = offset
                .checked_add(frame_length as u64)
                .and_then(|n| n.checked_add(4))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            if end > length {
                return Err(HeadFileError::Corrupt);
            }
            if payload_length > MAX_HEAD_CHUNK_BYTES {
                return Err(HeadFileError::Corrupt);
            }
            let max_record_bytes = workspace.options.max_record_bytes;
            if payload_length > max_record_bytes {
                return Err(ErrorKind::LimitExceeded {
                    resource: "head chunk bytes",
                    limit: max_record_bytes,
                }
                .into());
            }
            let frame_end = pos + frame_length;
            let checksum = u32::from_be_bytes([
                bytes[frame_end],
                bytes[frame_end + 1],
                bytes[frame_end + 2],
                bytes[frame_end + 3],
            ]);
            verify_crc(&bytes[pos..frame_end], checksum).map_err(|_| HeadFileError::Corrupt)?;
            let payload_offset = offset + (25 + varint_len) as u64;
            offset = end;
            self.last_reference = reference;
            self.push_verified_chunk(
                series,
                reference,
                min_time,
                max_time,
                encoding,
                out_of_order,
                cutoff,
                &shared,
                payload_offset,
                payload_length,
                workspace,
            )?;
        }
        Ok(())
    }

    #[cfg_attr(feature = "mmap", allow(unsafe_code))]
    fn read_file(
        &mut self,
        sequence: u64,
        path: &Path,
        cutoff: i64,
        workspace: &mut Workspace<'_>,
        #[cfg(feature = "mmap")] mapped: bool,
    ) -> std::result::Result<(), HeadFileError> {
        if sequence > u64::from(u32::MAX) {
            return Err(ErrorKind::InvalidData("head segment sequence exceeds u32").into());
        }
        workspace.check()?;
        #[cfg(feature = "mmap")]
        if mapped {
            // SAFETY: Only `open_mmap` constructors pass `mapped = true`.
            return unsafe { self.read_mapped_file(sequence, path, cutoff, workspace) };
        }
        let file = File::open(path)?;
        let length = file.metadata()?.len();
        let buffer = usize::try_from(length)
            .unwrap_or(64 * 1024)
            .clamp(8 * 1024, 64 * 1024);
        let shared = std::sync::Arc::new(HeadChunkFile::from_file(file));
        let mut reader = BufReader::with_capacity(buffer, shared.file_ref().expect("head file"));
        let mut header = [0; 8];
        // Headers were checked for every file before body recovery began.
        reader.read_exact(&mut header).map_err(Error::from)?;
        let mut offset = 8u64;
        // Frames are verified in one reused buffer; retained chunks reference
        // their offset in `shared` instead of copying payloads onto the heap.
        let mut frame = Vec::new();
        while offset < length {
            workspace.check()?;
            let remaining = length - offset;
            // Go requires the maximum framing size, even for shorter varints.
            const MAX_META_SIZE: u64 = 25 + 5 + 4;
            if remaining < MAX_META_SIZE {
                let mut tail = [0; MAX_META_SIZE as usize - 1];
                reader.read_exact(&mut tail[..remaining as usize])?;
                if tail[..remaining as usize].iter().any(|&byte| byte != 0) {
                    return Err(HeadFileError::Corrupt);
                }
                break;
            }
            let mut prefix = [0; 25];
            reader.read_exact(&mut prefix)?;
            // A zero series/time prefix terminates the file, irrespective of
            // the encoding byte or later preallocated bytes.
            if prefix[..24].iter().all(|&byte| byte == 0) {
                break;
            }
            let reference = sequence << 32
                | u64::from(
                    u32::try_from(offset)
                        .map_err(|_| ErrorKind::InvalidData("head chunk offset exceeds u32"))?,
                );
            let mut cursor = Cursor::new(&prefix);
            let series = cursor.be_u64()?;
            let min_time = cursor.be_u64()? as i64;
            let max_time = cursor.be_u64()? as i64;
            let tag = cursor.byte()?;
            let encoding = tag & 0x7f;
            let out_of_order = tag & 0x80 != 0;
            // Go decodes from a five-byte lookahead. An unfinished varint
            // yields length zero and consumes no bytes; CRC then decides recovery.
            let mut varint = [0; 5];
            reader.read_exact(&mut varint)?;
            let mut decoded_length = 0u64;
            let mut varint_len = 0;
            for (i, &byte) in varint.iter().enumerate() {
                decoded_length |= u64::from(byte & 0x7f) << (7 * i);
                if byte < 128 {
                    varint_len = i + 1;
                    break;
                }
            }
            if varint_len == 0 {
                decoded_length = 0;
            }
            reader.seek_relative(varint_len as i64 - 5)?;
            let payload_length =
                usize::try_from(decoded_length).map_err(|_| ErrorKind::AllocationFailed)?;
            let frame_length = 25usize
                .checked_add(varint_len)
                .and_then(|n| n.checked_add(payload_length))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            let end = offset
                .checked_add(frame_length as u64)
                .and_then(|n| n.checked_add(4))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            if end > length {
                return Err(HeadFileError::Corrupt);
            }
            // The file bound comes first: like Go, a frame past the end of the
            // file is corruption whatever length it claims. A frame that fits
            // but is longer than any head chunk is corruption too.
            if payload_length > MAX_HEAD_CHUNK_BYTES {
                return Err(HeadFileError::Corrupt);
            }
            let max_record_bytes = workspace.options.max_record_bytes;
            if payload_length > max_record_bytes {
                return Err(ErrorKind::LimitExceeded {
                    resource: "head chunk bytes",
                    limit: max_record_bytes,
                }
                .into());
            }
            workspace.charge(frame_length)?;
            frame.clear();
            if frame.capacity() < frame_length {
                let target = if frame_length <= 4096 {
                    4096
                } else {
                    frame_length
                };
                if frame.try_reserve_exact(target).is_err() {
                    frame
                        .try_reserve_exact(frame_length)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                }
            }
            frame.extend_from_slice(&prefix);
            frame.extend_from_slice(&varint[..varint_len]);
            frame.resize(frame_length, 0);
            reader.read_exact(&mut frame[25 + varint_len..])?;
            let mut checksum = [0; 4];
            reader.read_exact(&mut checksum)?;
            verify_crc(&frame, u32::from_be_bytes(checksum)).map_err(|_| HeadFileError::Corrupt)?;
            workspace.used -= frame_length;
            let payload_offset = offset + (25 + varint_len) as u64;
            offset = end;
            self.last_reference = reference;
            self.push_verified_chunk(
                series,
                reference,
                min_time,
                max_time,
                encoding,
                out_of_order,
                cutoff,
                &shared,
                payload_offset,
                payload_length,
                workspace,
            )?;
        }
        Ok(())
    }
}

// Drop the disk chunks that `keep` rejects and release any heap payload bytes.
fn retain_disk_chunks(
    chunks: &mut Vec<DiskChunk>,
    workspace: &mut Workspace<'_>,
    mut keep: impl FnMut(&DiskChunk) -> bool,
) {
    chunks.retain(|chunk| {
        let kept = keep(chunk);
        if !kept {
            workspace.used -= chunk.chunk.data.heap_bytes();
        }
        kept
    });
}

fn read_head_chunks(
    files: &[(u64, PathBuf)],
    cutoff: i64,
    workspace: &mut Workspace<'_>,
) -> Result<HeadChunks> {
    read_head_chunks_with_mode(
        files,
        cutoff,
        workspace,
        #[cfg(feature = "mmap")]
        false,
    )
}

fn read_head_chunks_with_mode(
    files: &[(u64, PathBuf)],
    cutoff: i64,
    workspace: &mut Workspace<'_>,
    #[cfg(feature = "mmap")] mapped: bool,
) -> Result<HeadChunks> {
    let initial_bytes = workspace.used;
    let mut head = HeadChunks::default();
    for (index, (sequence, path)) in files.iter().enumerate() {
        let (retained, unordered) = match head.read_file(
            *sequence,
            path,
            cutoff,
            workspace,
            #[cfg(feature = "mmap")]
            mapped,
        ) {
            Ok(()) => continue,
            Err(HeadFileError::Fatal(error)) => return Err(error),
            Err(HeadFileError::Corrupt) => (index, false),
            // Go's sequence callback error has no file index, so it resets all files.
            Err(HeadFileError::Unordered) => (0, true),
        };
        drop(head);
        workspace.used = initial_bytes;
        head = HeadChunks {
            discarded_files: files.len() - retained,
            discarded_from: files.get(retained).map(|(sequence, _)| *sequence),
            unordered,
            ..Default::default()
        };
        // Reread only the healthy prefix, exactly once, after releasing all
        // tentative allocations. Files stay untouched, including the bad suffix.
        for (sequence, path) in &files[..retained] {
            match head.read_file(
                *sequence,
                path,
                cutoff,
                workspace,
                #[cfg(feature = "mmap")]
                mapped,
            ) {
                Ok(()) => {}
                Err(HeadFileError::Fatal(error)) => return Err(error),
                Err(_) => {
                    return Err(ErrorKind::InvalidData("head files changed during recovery").into());
                }
            }
        }
        break;
    }
    Ok(head)
}

struct PendingSeries {
    reference: u64,
    // Cached `hash_label_pairs` hash of `labels`, avoiding re-hashing and
    // string dereferences when removing deleted slots from `FastAppendDir`.
    label_hash: u64,
    // Additional nonzero WAL references aliased to this series by repeated label sets.
    // Boxed so the common no-alias PendingSeries pays 8 bytes instead of 24.
    #[allow(clippy::box_collection)]
    aliases: Option<Box<Vec<u64>>>,
    // Whether reference 0 was aliased to this series (tracked separately because
    // ref 0 is not deduplicated by `self.references.get` in `Replay::series`).
    zero_alias: bool,
    deleted: bool,
    last_exemplar_timestamp: Option<i64>,
    labels: std::sync::Arc<[(String, String)]>,
    chunks: Vec<DiskChunk>,
    // Decoded in-order histogram samples; scalar runs are kept encoded.
    in_order: Vec<HeadSample>,
    in_order_chunks: Vec<ReplayedChunk>,
    // The open scalar chunk, whose bytes move to the last chunk when it ends.
    scalar_chunk: Option<crate::scalar_chunk::ScalarChunk<crate::encode::BitBytes>>,
    // Workspace bytes charged for the open scalar chunk's buffer.
    scalar_charged: usize,
    // Value bits of the open scalar chunk's newest sample, like Go's
    // `memSeries.lastValue`: duplicate checks need not decode the chunk.
    scalar_last: u64,
    // Timestamp and value encoding (1 to 3) of the newest in-order sample.
    last_in_order: Option<(i64, u8)>,
    out_of_order: Vec<HeadSample>,
    // Earlier samples belong to chunks already cut during this replay.
    ooo_chunk_start: usize,
    // Samples before this were cut by the running out-of-order compaction,
    // which truncates only them: chunks sealed by commits meanwhile stay.
    ooo_compacted: usize,
    out_of_order_chunks: Vec<ReplayedChunk>,
    tombstones: Vec<RangeInclusive<i64>>,
    // `tombstones::is_canonical(&tombstones)`, kept by every change so head
    // deletions and their replay do not rescan the intervals per insert.
    tombstones_canonical: bool,
    // Go's head chunk restored from a chunk snapshot, until a series record resets it.
    snapshot_head: Option<crate::chunk_snapshot::SnapshotHead>,
    // Restored from a chunk snapshot and not yet reset by a WAL series record:
    // WAL samples still update replay time bounds before covered-chunk checks.
    from_snapshot: bool,
    // Go's restored last value state; series resets keep it.
    restored_state: Option<(bool, bool)>,
    // Newest maximum time of persisted in-order chunks, cached for sample replay.
    persisted_max: Option<i64>,
    // Go's `memSeries.meta`: the latest metric metadata, compared by appenders.
    metadata: Option<Box<(u8, String, String)>>,
    // The histogram appender state a writable head kept across truncation:
    // the last dropped sample and whether it was a gauge.
    histogram_seed: Option<Box<(HeadValue, bool)>>,
    // Exact precomputed reset header of the first surviving in-order histogram
    // chunk after earlier chunks were m-mapped to `chunks_head`.
    histogram_reset_header: Option<u8>,
    // Highest head GC `mint` already applied to this series (used by live
    // striped GC to avoid redundant per-series truncation).
    truncated_to: i64,
}

/// Pre-compaction snapshot of a series's in-order state, matching Go's
/// `seriesFingerprint`: detects any in-order append (including another stale
/// marker) between selecting stale series and evicting them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SeriesFingerprint {
    pub(crate) reference: u64,
    last_in_order: Option<(i64, u8)>,
    in_order_len: usize,
    in_order_chunks_len: usize,
    open_scalar_count: usize,
    chunks_len: usize,
    has_snapshot_head: bool,
}

impl PendingSeries {
    fn new_live(
        reference: u64,
        label_hash: u64,
        labels: std::sync::Arc<[(String, String)]>,
        tombstones: Vec<RangeInclusive<i64>>,
        truncated_to: i64,
    ) -> Self {
        let tombstones_canonical = crate::tombstones::is_canonical(&tombstones);
        Self {
            reference,
            label_hash,
            aliases: None,
            zero_alias: false,
            deleted: false,
            last_exemplar_timestamp: None,
            labels,
            chunks: Vec::new(),
            in_order: Vec::new(),
            in_order_chunks: Vec::new(),
            scalar_chunk: None,
            scalar_charged: 0,
            scalar_last: 0,
            last_in_order: None,
            out_of_order: Vec::new(),
            ooo_chunk_start: 0,
            ooo_compacted: 0,
            out_of_order_chunks: Vec::new(),
            tombstones,
            tombstones_canonical,
            snapshot_head: None,
            from_snapshot: false,
            restored_state: None,
            persisted_max: None,
            metadata: None,
            histogram_seed: None,
            histogram_reset_header: None,
            truncated_to,
        }
    }

    // Whether this live series owns `reference` (primary or WAL alias).
    // Used after dropping `RefStripe` and acquiring `SeriesStripe` to verify
    // that the slot was not reclaimed or reassigned in between.
    #[inline]
    pub(crate) fn owns_ref(&self, reference: u64) -> bool {
        self.reference == reference
            || (reference == 0 && self.zero_alias)
            || self
                .aliases
                .as_ref()
                .is_some_and(|aliases| aliases.contains(&reference))
    }

    // Whether `mmap_head_chunks` may have at least one completed in-order
    // chunk (or restored snapshot head chunk) to write for this series.
    fn is_mmap_ready(&self) -> bool {
        if self.deleted {
            return false;
        }
        if self.in_order.is_empty() {
            !self.in_order_chunks.is_empty()
                && (self.in_order_chunks.len() > 1 || self.snapshot_head.is_some())
        } else {
            self.in_order.len() > 1
                || !self.in_order_chunks.is_empty()
                || self.snapshot_head.is_some()
        }
    }

    fn reset_tail(&mut self, workspace: &mut Workspace<'_>) -> Result<()> {
        // Go's series reset also drops a restored head chunk and its appender.
        if let Some(head) = self.snapshot_head.take() {
            workspace.used -= head.charged_bytes();
        }
        self.from_snapshot = false;
        self.ooo_chunk_start = 0;
        self.ooo_compacted = 0;
        for chunk in self.in_order_chunks.drain(..) {
            workspace.used -= chunk.data.len();
        }
        self.scalar_chunk = None;
        workspace.used -= std::mem::take(&mut self.scalar_charged);
        self.last_in_order = None;
        self.histogram_seed = None;
        self.histogram_reset_header = None;
        self.out_of_order_chunks.clear();
        for sample in self.in_order.drain(..).chain(self.out_of_order.drain(..)) {
            let bytes = match sample.value {
                HeadValue::Float(_) => 0,
                HeadValue::Histogram(value) => histogram_bytes(&value)?,
                HeadValue::FloatHistogram(value) => float_histogram_bytes(&value)?,
            };
            workspace.used -= bytes;
        }
        Ok(())
    }

    fn apply_sample(
        &mut self,
        mut sample: Sample<SampleValue>,
        out_of_order: bool,
        workspace: &mut Workspace<'_>,
        stats: &mut ReplayStats,
        time_range: &mut Option<RangeInclusive<i64>>,
        out_of_order_time_range: &mut Option<RangeInclusive<i64>>,
    ) -> Result<()> {
        if !out_of_order && sample.timestamp < stats.min_valid_time {
            stats.samples_before_cutoff += 1;
            return Ok(());
        }
        let schema = match &sample.value {
            SampleValue::Float(_) => None,
            SampleValue::Histogram(value) => Some(value.schema),
            SampleValue::FloatHistogram(value) => Some(value.schema),
        };
        if schema.is_some_and(|schema| !crate::histogram_projection::known_schema(schema)) {
            stats.unknown_schema_samples += 1;
            return Ok(());
        }
        if !out_of_order {
            let persisted = self.persisted_max;
            let covered = self
                .snapshot_head
                .as_ref()
                .map(|head| head.max_time)
                .max(persisted);
            let floor = if self.from_snapshot {
                // Go leaves `mmMaxTime` at 0 for snapshot-restored series, so
                // samples <= 0 are skipped before updating head bounds; cap at
                // `covered` so samples newer than a negative-timestamp snapshot
                // are never dropped.
                covered.map(|max| max.min(0))
            } else {
                persisted
            };
            if floor.is_some_and(|time| sample.timestamp <= time) {
                stats.samples_in_chunks += 1;
                return Ok(());
            }
            // Go records replay bounds even when the appender rejects an old sample.
            extend_time_range(time_range, sample.timestamp, sample.timestamp);
            // Snapshot series reach Go's appender, which rejects covered samples.
            if covered.is_some_and(|time| sample.timestamp <= time) {
                stats.samples_in_chunks += 1;
                return Ok(());
            }
            if self
                .last_in_order
                .is_some_and(|(timestamp, _)| sample.timestamp <= timestamp)
            {
                stats.non_increasing_wal_samples += 1;
                return Ok(());
            }
        }
        if !out_of_order
            && let SampleValue::Float(value) = sample.value
            && value.to_bits() == crate::histogram_common::STALE_NAN
        {
            sample.value = self.typed_stale_marker(value, true);
        }
        let insertion = if out_of_order {
            // Go cuts before checking duplicates, including at a full chunk.
            if self.out_of_order.len() - self.ooo_chunk_start
                == usize::from(workspace.options.out_of_order_cap_max)
            {
                self.seal_ooo_chunks(workspace)?;
                self.ooo_chunk_start = self.out_of_order.len();
            }
            let active = &self.out_of_order[self.ooo_chunk_start..];
            let offset = active.partition_point(|previous| previous.timestamp < sample.timestamp);
            if active
                .get(offset)
                .is_some_and(|previous| previous.timestamp == sample.timestamp)
            {
                return Ok(());
            }
            self.ooo_chunk_start + offset
        } else {
            self.in_order.len()
        };
        if !out_of_order {
            if let SampleValue::Float(value) = sample.value {
                let options = &*workspace.options;
                let (float_encoding, samples_per_chunk, chunk_range_ms) = (
                    options.float_chunk_encoding,
                    options.samples_per_chunk,
                    options.chunk_range_ms,
                );
                if float_encoding == FloatChunkEncoding::Xor {
                    sample.start_timestamp = None;
                }
                if self
                    .scalar_chunk
                    .as_mut()
                    .is_none_or(|chunk| chunk.cut_before(sample.timestamp, samples_per_chunk))
                {
                    self.seal_scalar(workspace)?;
                    workspace.slot(&mut self.in_order_chunks)?;
                    self.in_order_chunks.push(ReplayedChunk::new(
                        insertion..insertion,
                        match float_encoding {
                            FloatChunkEncoding::Xor => 1,
                            FloatChunkEncoding::Xor2 => 4,
                        },
                        0,
                    ));
                    workspace.charge(SCALAR_CHUNK_START)?;
                    self.scalar_charged = SCALAR_CHUNK_START;
                    self.scalar_chunk = Some(crate::scalar_chunk::ScalarChunk::replayed(
                        float_encoding,
                        sample.timestamp,
                        chunk_range_ms,
                        SCALAR_CHUNK_START,
                    )?);
                }
                let chunk = self.scalar_chunk.as_mut().expect("scalar appender");
                // A sample needs at most 80 timestamp, 78 value and 72 ST bits.
                let length = chunk.bytes().len();
                if self.scalar_charged - length < 32 {
                    let target = self.scalar_charged * 2;
                    workspace.charge(target - self.scalar_charged)?;
                    chunk.reserve(target - length)?;
                    self.scalar_charged = target;
                }
                chunk.append(sample.timestamp, sample.start_timestamp, value);
                self.scalar_last = value.to_bits();
                self.last_in_order = Some((sample.timestamp, 1));
                return Ok(());
            }
            self.seal_scalar(workspace)?;
            self.last_in_order = Some((
                sample.timestamp,
                if matches!(sample.value, SampleValue::Histogram(_)) {
                    2
                } else {
                    3
                },
            ));
        }
        let destination = if out_of_order {
            &mut self.out_of_order
        } else {
            &mut self.in_order
        };
        workspace.slot(destination)?;
        let value = match sample.value {
            SampleValue::Float(value) => HeadValue::Float(value),
            SampleValue::Histogram(value) => {
                workspace.charge(histogram_bytes(&value)?)?;
                HeadValue::Histogram(value)
            }
            SampleValue::FloatHistogram(value) => {
                workspace.charge(float_histogram_bytes(&value)?)?;
                HeadValue::FloatHistogram(value)
            }
        };
        destination.insert(
            insertion,
            HeadSample {
                timestamp: sample.timestamp,
                start_timestamp: sample.start_timestamp,
                value,
            },
        );
        if out_of_order {
            // Accepted replay bounds survive later markers and generation resets.
            extend_time_range(out_of_order_time_range, sample.timestamp, sample.timestamp);
        }
        Ok(())
    }

    fn apply_metadata(
        &mut self,
        metric_type: u8,
        unit: String,
        help: String,
        workspace: &mut Workspace<'_>,
    ) -> Result<()> {
        let metadata = (metric_type, unit, help);
        // Retained metadata counts as head bytes, like labels.
        workspace.charge(metadata_bytes(&metadata)?)?;
        let old = self.metadata.replace(Box::new(metadata));
        if let Some(old) = old {
            workspace.used -= metadata_bytes(&old)?;
        }
        Ok(())
    }

    // Whether the series's newest in-order sample is a stale-NaN marker,
    // matching Go `isStaleSeries` and `head_stats::sample_state` without
    // decoding chunks.
    fn is_stale(&self) -> bool {
        if self.deleted {
            return false;
        }
        match self.last_in_order {
            Some((_, 1)) => {
                if self.scalar_chunk.is_some() {
                    self.scalar_last == crate::histogram_common::STALE_NAN
                } else if let Some(chunk) = self.in_order_chunks.last().filter(|c| c.is_encoded()) {
                    chunk.last_stale == Some(true)
                } else {
                    self.restored_state.is_some_and(|(stale, _)| stale)
                }
            }
            Some((_, 2 | 3)) => match self.in_order.last().map(|s| &s.value) {
                Some(HeadValue::Histogram(h)) => {
                    h.sum.to_bits() == crate::histogram_common::STALE_NAN
                }
                Some(HeadValue::FloatHistogram(h)) => {
                    h.sum.to_bits() == crate::histogram_common::STALE_NAN
                }
                Some(HeadValue::Float(v)) => v.to_bits() == crate::histogram_common::STALE_NAN,
                None => self.restored_state.is_some_and(|(stale, _)| stale),
            },
            _ => self.restored_state.is_some_and(|(stale, _)| stale),
        }
    }

    // Whether the series currently holds any out-of-order samples or chunks,
    // matching Go `isSeriesWithoutOOO` (inverted).
    fn has_out_of_order(&self) -> bool {
        !self.out_of_order.is_empty() || self.chunks.iter().any(|chunk| chunk.out_of_order)
    }

    fn fingerprint(&self) -> SeriesFingerprint {
        SeriesFingerprint {
            reference: self.reference,
            last_in_order: self.last_in_order,
            in_order_len: self.in_order.len(),
            in_order_chunks_len: self.in_order_chunks.len(),
            open_scalar_count: self
                .scalar_chunk
                .as_ref()
                .map_or(0, crate::scalar_chunk::ScalarChunk::count),
            chunks_len: self.chunks.len(),
            has_snapshot_head: self.snapshot_head.is_some(),
        }
    }

    // A float staleness marker typed like the newest in-order value, like Go
    // `commitFloats`. With `persisted`, as in replay, persisted chunks can
    // contain the predecessor skipped during replay. Without it, as Go's
    // `lastHistogramValue` at commit, only in-memory and snapshot values count.
    fn typed_stale_marker(&self, value: f64, persisted: bool) -> SampleValue {
        let encoding = self
            .last_in_order
            .map(|(_, encoding)| encoding)
            .or_else(|| self.snapshot_head.as_ref().map(|head| head.encoding))
            .or_else(|| {
                self.chunks
                    .iter()
                    .filter(|chunk| persisted && !chunk.out_of_order)
                    .max_by_key(|chunk| (chunk.chunk.max_time, chunk.reference))
                    .map(|chunk| chunk.chunk.encoding)
            });
        match encoding {
            Some(2 | 5) => SampleValue::Histogram(Box::new(Histogram {
                sum: value,
                ..Default::default()
            })),
            Some(3 | 6) => SampleValue::FloatHistogram(Box::new(FloatHistogram {
                sum: value,
                ..Default::default()
            })),
            _ => SampleValue::Float(value),
        }
    }

    // The newest in-order sample, decoding the open scalar chunk.
    #[cfg(test)]
    fn last_in_order_sample(&self) -> Option<HeadSample> {
        match (&self.scalar_chunk, self.last_in_order) {
            (Some(chunk), Some((_, 1))) => decode_scalars(
                self.in_order_chunks.last().expect("scalar chunk").encoding,
                chunk.bytes(),
            )
            .pop(),
            _ => self.in_order.last().cloned(),
        }
    }

    // Recompute after every change to `chunks`; replay reads it per sample.
    fn refresh_persisted_max(&mut self) {
        self.persisted_max = self
            .chunks
            .iter()
            .filter(|chunk| !chunk.out_of_order)
            .map(|chunk| chunk.chunk.max_time)
            .max();
    }

    // Move the open scalar chunk's bytes, at their exact size, to its chunk.
    fn seal_scalar(&mut self, workspace: &mut Workspace<'_>) -> Result<()> {
        let Some(chunk) = self.scalar_chunk.take() else {
            return Ok(());
        };
        let bytes = chunk.bytes();
        workspace.charge(bytes.len())?;
        workspace.used -= std::mem::take(&mut self.scalar_charged);
        let last = self.in_order_chunks.last_mut().expect("scalar chunk");
        // One exact allocation, shared by later published versions.
        last.data = ChunkPayload::from(bytes);
        last.min_time = chunk.min_time();
        last.max_time = chunk.max_time();
        last.count = chunk.count();
        debug_assert!(chunk.count() > 0);
        last.last_stale = Some(self.scalar_last == crate::histogram_common::STALE_NAN);
        Ok(())
    }

    // A copy to publish: the open scalar chunk is sealed into the copy's last
    // chunk directly, without copying the appender state.
    fn publication_copy(&self) -> Self {
        let mut in_order_chunks = self.in_order_chunks.clone();
        if let Some(chunk) = &self.scalar_chunk {
            let last = in_order_chunks.last_mut().expect("scalar chunk");
            last.data = ChunkPayload::from(chunk.bytes());
            last.min_time = chunk.min_time();
            last.max_time = chunk.max_time();
            last.count = chunk.count();
            debug_assert!(chunk.count() > 0);
            last.last_stale = Some(self.scalar_last == crate::histogram_common::STALE_NAN);
        }
        Self {
            reference: self.reference,
            label_hash: self.label_hash,
            aliases: None,
            zero_alias: false,
            deleted: self.deleted,
            last_exemplar_timestamp: self.last_exemplar_timestamp,
            labels: std::sync::Arc::clone(&self.labels),
            chunks: self.chunks.clone(),
            in_order: self.in_order.clone(),
            in_order_chunks,
            scalar_chunk: None,
            scalar_charged: 0,
            scalar_last: 0,
            last_in_order: self.last_in_order,
            out_of_order: self.out_of_order.clone(),
            ooo_chunk_start: self.ooo_chunk_start,
            ooo_compacted: self.ooo_compacted,
            out_of_order_chunks: self.out_of_order_chunks.clone(),
            tombstones: self.tombstones.clone(),
            tombstones_canonical: self.tombstones_canonical,
            snapshot_head: self.snapshot_head.clone(),
            from_snapshot: self.from_snapshot,
            restored_state: self.restored_state,
            persisted_max: self.persisted_max,
            metadata: None,
            histogram_seed: self.histogram_seed.clone(),
            histogram_reset_header: self.histogram_reset_header,
            truncated_to: self.truncated_to,
        }
    }

    fn seal_ooo_chunks(&mut self, workspace: &mut Workspace<'_>) -> Result<()> {
        crate::histogram_replay::reconstruct_ooo(
            &mut self.out_of_order,
            &mut self.out_of_order_chunks,
            self.ooo_chunk_start,
            workspace,
        )
    }
}

/// WAL series reference to pending-series index, looked up for every record entry.
///
/// Go assigns references sequentially, so a dense array, starting at `base`,
/// serves almost every lookup without hashing. Dense growth stays within 4
/// slots per entry plus a fixed allowance, inside replay's per-series charge;
/// other references use a hash map.
#[derive(Default)]
struct RefIndex {
    dense: Vec<usize>,
    base: u64,
    sparse: HashMap<u64, usize>,
    len: usize,
    charged: usize,
}

impl RefIndex {
    const EMPTY: usize = usize::MAX;

    const ALLOWANCE: usize = 1 << 16;

    // The dense position of a reference, if it is not below `base`.
    fn offset(&self, reference: u64) -> Option<usize> {
        usize::try_from(reference.checked_sub(self.base)?).ok()
    }

    fn get(&self, reference: &u64) -> Option<&usize> {
        match self
            .offset(*reference)
            .and_then(|position| self.dense.get(position))
        {
            Some(slot) if *slot != Self::EMPTY => Some(slot),
            // An entry stored before the dense array reached it stays sparse.
            _ => self.sparse.get(reference),
        }
    }

    fn insert(
        &mut self,
        reference: u64,
        index: usize,
        workspace: &mut Workspace<'_>,
    ) -> Result<()> {
        if self.len == 0
            && self.dense.is_empty()
            && self.sparse.is_empty()
            && reference >= Self::ALLOWANCE as u64
        {
            self.base = reference;
        }
        let next_len = self.len + 1;
        let limit = next_len.saturating_mul(4).saturating_add(Self::ALLOWANCE);
        if let Some(position) = self.offset(reference)
            && index != Self::EMPTY
            && (position < self.dense.len() || position < limit)
        {
            let new_len = position
                .checked_add(1)
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            if new_len > self.dense.capacity() {
                let target = new_len.max(self.dense.capacity().saturating_mul(2)).max(4);
                let added = target - self.dense.capacity();
                let growth = added
                    .checked_mul(size_of::<usize>())
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
                workspace.charge(growth)?;
                if self
                    .dense
                    .try_reserve_exact(target - self.dense.len())
                    .is_err()
                {
                    workspace.used -= growth;
                    return Err(ErrorKind::AllocationFailed.into());
                }
                self.charged += growth;
            }
            if new_len > self.dense.len() {
                self.dense.resize(new_len, Self::EMPTY);
            }
            self.dense[position] = index;
            self.sparse.remove(&reference);
            self.len = next_len;
            return Ok(());
        }
        if self.sparse.len() == self.sparse.capacity() {
            let additional = self.sparse.capacity().max(4);
            let growth = additional
                .checked_mul(2 * size_of::<(u64, usize)>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            workspace.charge(growth)?;
            if self.sparse.try_reserve(additional).is_err() {
                workspace.used -= growth;
                return Err(ErrorKind::AllocationFailed.into());
            }
            self.charged += growth;
        }
        self.sparse.insert(reference, index);
        self.len = next_len;
        Ok(())
    }

    fn for_each(&self, mut visit: impl FnMut(u64, usize)) {
        for (position, &slot) in self.dense.iter().enumerate() {
            if slot != Self::EMPTY {
                visit(self.base + position as u64, slot);
            }
        }
        for (&reference, &index) in &self.sparse {
            visit(reference, index);
        }
    }

    fn remove_for(&mut self, reference: u64, expected: usize) -> bool {
        if let Some(position) = self.offset(reference)
            && let Some(slot) = self.dense.get_mut(position)
            && *slot != Self::EMPTY
        {
            if *slot == expected {
                *slot = Self::EMPTY;
                self.len = self.len.saturating_sub(1);
                return true;
            }
            return false;
        }
        if self.sparse.get(&reference) == Some(&expected) {
            self.sparse.remove(&reference);
            self.len = self.len.saturating_sub(1);
            return true;
        }
        false
    }

    fn charged_bytes(&self) -> usize {
        self.charged
    }

    // Moves entries to the new positions in `map`, dropping those mapped to
    // `EMPTY`, after the head drops deleted series' slots. `retain` alone
    // would keep the dense array as long as the newest reference ever seen:
    // when all entries are dense and the surviving span still fits within the
    // dense allowance, it updates and shifts `dense` in place; otherwise it
    // rebuilds over the window of live references that holds the most of them
    // (the newest on ties, where new series land), and the others go sparse.
    // Returns any replaced buffers so the caller can drop them outside the
    // head lock.
    #[cfg(test)]
    fn renumber(
        &mut self,
        map: &[usize],
        workspace: &mut Workspace<'_>,
    ) -> (Vec<usize>, HashMap<u64, usize>) {
        if self.sparse.is_empty() {
            let mut count = 0usize;
            let mut first_live = usize::MAX;
            let mut last_live = 0usize;
            for (position, slot) in self.dense.iter_mut().enumerate() {
                if *slot != Self::EMPTY {
                    let next = map[*slot];
                    *slot = next;
                    if next != Self::EMPTY {
                        if first_live == usize::MAX {
                            first_live = position;
                        }
                        last_live = position;
                        count += 1;
                    }
                }
            }
            if count == 0 {
                self.len = 0;
                self.base = 0;
                if self.dense.capacity() > Self::ALLOWANCE * 2 {
                    workspace.used = workspace.used.saturating_sub(self.charged);
                    self.charged = 0;
                    return (std::mem::take(&mut self.dense), HashMap::new());
                }
                self.dense.clear();
                return (Vec::new(), HashMap::new());
            }
            let span = last_live - first_live + 1;
            let limit = count.saturating_mul(4).saturating_add(Self::ALLOWANCE);
            if span <= limit {
                if self.dense.capacity() > span.saturating_mul(4).max(Self::ALLOWANCE * 2) {
                    let mut dense = Vec::with_capacity(span);
                    dense.extend_from_slice(&self.dense[first_live..=last_live]);
                    workspace.used = workspace.used.saturating_sub(self.charged);
                    let charged = dense.capacity().saturating_mul(size_of::<usize>());
                    workspace.used = workspace.used.saturating_add(charged);
                    let old_dense = std::mem::replace(&mut self.dense, dense);
                    self.base += first_live as u64;
                    self.len = count;
                    self.charged = charged;
                    return (old_dense, HashMap::new());
                }
                if first_live > 0 {
                    self.dense.copy_within(first_live..=last_live, 0);
                    self.base += first_live as u64;
                }
                self.dense.truncate(span);
                self.len = count;
                return (Vec::new(), HashMap::new());
            }
            // `self.dense` already holds the mapped live indices in ascending
            // reference order, so collect them directly without sorting.
            let mut entries = Vec::with_capacity(count);
            for (position, &slot) in self.dense[first_live..=last_live].iter().enumerate() {
                if slot != Self::EMPTY {
                    entries.push((self.base + (first_live + position) as u64, slot));
                }
            }
            return self.rebuild_from_sorted(entries, workspace);
        }
        let mut entries: Vec<(u64, usize)> = Vec::with_capacity(self.len.min(map.len()));
        for (position, &slot) in self.dense.iter().enumerate() {
            if slot != Self::EMPTY && map[slot] != Self::EMPTY {
                entries.push((self.base + position as u64, map[slot]));
            }
        }
        entries.extend(
            self.sparse
                .iter()
                .filter(|(_, index)| map[**index] != Self::EMPTY)
                .map(|(&reference, &index)| (reference, map[index])),
        );
        entries.sort_unstable();
        self.rebuild_from_sorted(entries, workspace)
    }

    #[cfg(test)]
    fn rebuild_from_sorted(
        &mut self,
        entries: Vec<(u64, usize)>,
        workspace: &mut Workspace<'_>,
    ) -> (Vec<usize>, HashMap<u64, usize>) {
        let limit = entries
            .len()
            .saturating_mul(4)
            .saturating_add(Self::ALLOWANCE) as u64;
        let (mut start, mut count, mut end) = (0, 0, 0);
        for first in 0..entries.len() {
            end = end.max(first + 1);
            while end < entries.len() && entries[end].0 - entries[first].0 < limit {
                end += 1;
            }
            if end - first >= count {
                (start, count) = (first, end - first);
            }
        }
        let window = &entries[start..start + count];
        let base = window.first().map_or(0, |entry| entry.0);
        let mut dense = match window.last() {
            Some(&(newest, _)) => vec![Self::EMPTY; (newest - base) as usize + 1],
            None => Vec::new(),
        };
        for &(reference, index) in window {
            dense[(reference - base) as usize] = index;
        }
        let sparse: HashMap<u64, usize> = entries[..start]
            .iter()
            .chain(&entries[start + count..])
            .copied()
            .collect();
        workspace.used = workspace.used.saturating_sub(self.charged);
        let charged = dense
            .capacity()
            .saturating_mul(size_of::<usize>())
            .saturating_add(
                sparse
                    .capacity()
                    .saturating_mul(2 * size_of::<(u64, usize)>()),
            );
        workspace.used = workspace.used.saturating_add(charged);
        let old_dense = std::mem::replace(&mut self.dense, dense);
        let old_sparse = std::mem::replace(&mut self.sparse, sparse);
        self.base = base;
        self.len = entries.len();
        self.charged = charged;
        (old_dense, old_sparse)
    }

    // Dense slots and sparse entries.
    #[cfg(test)]
    fn footprint(&self) -> usize {
        self.dense.len() + self.sparse.len()
    }
}

/// Identity hasher for pre-hashed `u64` digests produced by `LabelIndex::hasher`
/// (`RandomState`), avoiding a second SipHash pass per `HashMap` lookup/insert.
#[derive(Default)]
struct IdentityBuildHasher;

struct IdentityHasher(u64);

impl std::hash::BuildHasher for IdentityBuildHasher {
    type Hasher = IdentityHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        IdentityHasher(0)
    }
}

impl std::hash::Hasher for IdentityHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(byte);
        }
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

/// Fast non-cryptographic hasher for internally assigned `u64` series
/// references (such as `LiveHead::wal_expiries`).
#[derive(Default)]
struct U64BuildHasher;

struct U64Hasher(u64);

impl std::hash::BuildHasher for U64BuildHasher {
    type Hasher = U64Hasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        U64Hasher(0)
    }
}

impl std::hash::Hasher for U64Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(5) ^ u64::from(byte)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        // SplitMix64 finalizer gives strong bit dispersion for sequential IDs.
        let mut x = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = x ^ (x >> 31);
    }
}

/// Live label set to pending-series index, looked up for every series record entry.
///
/// Keys are label set hashes; the series holds the labels, so lookups compare
/// against it instead of storing a second copy. Label sets whose hash is taken
/// by another live set fall back to an exact map.
#[derive(Default)]
struct LabelIndex {
    hasher: std::hash::RandomState,
    hashed: HashMap<u64, usize, IdentityBuildHasher>,
    colliding: BTreeMap<Vec<(String, String)>, usize>,
}

/// Shared label-set hash function used by both [`LabelIndex`] and
/// [`live::SeriesStripe`] so `PendingSeries::label_hash` stays identical across
/// replay and live striped storage.
#[inline]
pub(crate) fn hash_label_pairs<'a>(
    hasher: &std::hash::RandomState,
    len: usize,
    pairs: impl Iterator<Item = (&'a str, &'a str)>,
) -> u64 {
    use std::hash::{BuildHasher, Hash, Hasher};
    let mut state = hasher.build_hasher();
    len.hash(&mut state);
    for (name, value) in pairs {
        name.hash(&mut state);
        value.hash(&mut state);
    }
    state.finish()
}

impl LabelIndex {
    fn hasher(&self) -> &std::hash::RandomState {
        &self.hasher
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.hashed.len() + self.colliding.len()
    }

    fn hash_pairs<'a>(
        hasher: &std::hash::RandomState,
        len: usize,
        pairs: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> u64 {
        hash_label_pairs(hasher, len, pairs)
    }

    fn hash_labels(&self, labels: &[(String, String)]) -> u64 {
        Self::hash_pairs(
            &self.hasher,
            labels.len(),
            labels.iter().map(|(n, v)| (n.as_str(), v.as_str())),
        )
    }

    fn get(&self, labels: &[(String, String)], series: &[PendingSeries]) -> Option<usize> {
        self.get_borrowed(
            labels.len(),
            labels.iter().map(|(n, v)| (n.as_str(), v.as_str())),
            series,
        )
    }

    fn get_borrowed<'a, I>(&self, len: usize, pairs: I, series: &[PendingSeries]) -> Option<usize>
    where
        I: Iterator<Item = (&'a str, &'a str)> + Clone,
    {
        let hash = Self::hash_pairs(&self.hasher, len, pairs.clone());
        match self.hashed.get(&hash) {
            Some(&index)
                if !series[index].deleted
                    && labels_eq(&series[index].labels, len, pairs.clone()) =>
            {
                Some(index)
            }
            _ if self.colliding.is_empty() => None,
            _ => self
                .colliding
                .iter()
                .find(|(stored, _)| labels_eq(stored, len, pairs.clone()))
                .map(|(_, &index)| index),
        }
    }

    // Maps the labels of `series[index]` to `index`, replacing any entry, and
    // returns the computed label hash for caching on `PendingSeries`.
    fn insert(&mut self, index: usize, series: &[PendingSeries]) -> u64 {
        let labels = &series[index].labels;
        let hash = self.hash_labels(labels);
        match self.hashed.entry(hash) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(index);
                // A set that collided before its hash was freed must not keep
                // its exact entry too: removing it later would leave that one.
                if !self.colliding.is_empty() {
                    self.colliding.remove(&labels[..]);
                }
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let existing = &series[*entry.get()];
                if existing.deleted || existing.labels == *labels {
                    entry.insert(index);
                    if !self.colliding.is_empty() {
                        self.colliding.remove(&labels[..]);
                    }
                } else {
                    self.colliding.insert(labels.to_vec(), index);
                }
            }
        }
        hash
    }

    fn remove(&mut self, labels: &[(String, String)], series: &[PendingSeries]) {
        let hash = self.hash_labels(labels);
        match self.hashed.get(&hash) {
            Some(&index) if *series[index].labels == *labels => {
                self.hashed.remove(&hash);
            }
            _ => {
                self.colliding.remove(labels);
            }
        }
    }
}

fn validate_series_labels(labels: &mut [(String, String)]) -> Result<()> {
    labels.sort_unstable();
    if labels.iter().any(|(name, _)| name.is_empty())
        || labels.windows(2).any(|pair| pair[0].0 == pair[1].0)
    {
        return Err(ErrorKind::InvalidData("invalid WAL series labels").into());
    }
    Ok(())
}

fn new_series_charge(labels: &[(String, String)]) -> Result<usize> {
    let bytes = labels.iter().try_fold(0usize, |total, (name, value)| {
        total
            .checked_add(name.len())
            .and_then(|n| n.checked_add(value.len()))
            .and_then(|n| n.checked_add(size_of::<(String, String)>()))
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
    })?;
    bytes
        .checked_mul(2)
        .and_then(|n| n.checked_add(128))
        .and_then(|n| n.checked_add(64))
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
}

fn empty_labels_arc() -> std::sync::Arc<[(String, String)]> {
    static EMPTY: std::sync::OnceLock<std::sync::Arc<[(String, String)]>> =
        std::sync::OnceLock::new();
    std::sync::Arc::clone(EMPTY.get_or_init(|| std::sync::Arc::from(Vec::new())))
}

fn labels_eq<'a>(
    stored: &[(String, String)],
    len: usize,
    mut pairs: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    if stored.len() != len {
        return false;
    }
    for (stored_name, stored_value) in stored {
        let Some((name, value)) = pairs.next() else {
            return false;
        };
        if stored_name.as_str() != name || stored_value.as_str() != value {
            return false;
        }
    }
    pairs.next().is_none()
}

struct Replay<'a> {
    workspace: Workspace<'a>,
    exemplars: crate::exemplar::ExemplarReplay,
    stats: ReplayStats,
    // Looked up for every WAL record entry; order is never observed.
    references: RefIndex,
    last_series_id: u64,
    labels: LabelIndex,
    series: Vec<PendingSeries>,
    unattached_chunks: BTreeMap<u64, Vec<DiskChunk>>,
    last_chunk_reference: u64,
    time_range: Option<RangeInclusive<i64>>,
    out_of_order_time_range: Option<RangeInclusive<i64>>,
    // Snapshot tombstones for references without a series, keyed like Go's head.
    orphan_tombstones: BTreeMap<u64, Vec<RangeInclusive<i64>>>,
    // Go's `walExpiries` rebuilt during WAL replay for series deleted by
    // full-range `[i64::MIN, i64::MAX]` tombstones (`deleteSeriesByID`,
    // `head.go:2907-2920`), so checkpoints after a restart keep series records
    // while their earlier samples or exemplars remain replayable.
    wal_expiries: HashMap<u64, i64, U64BuildHasher>,
    // The highest series reference of WBL samples and markers without a
    // series, whose records stay in the WBL until its truncation.
    wbl_unknown_reference: u64,
}

impl Replay<'_> {
    fn series(&mut self, mut definition: WalSeries) -> Result<()> {
        validate_series_labels(&mut definition.labels)?;
        let candidate = if definition.reference == 0 {
            self.last_series_id = self.last_series_id.checked_add(1).ok_or_else(|| {
                crate::Error::from(ErrorKind::InvalidData("head series reference overflow"))
            })?;
            self.last_series_id
        } else {
            self.last_series_id = self.last_series_id.max(definition.reference);
            definition.reference
        };
        if definition.reference != 0
            && let Some(&index) = self.references.get(&definition.reference)
        {
            if *self.series[index].labels != *definition.labels {
                return Err(ErrorKind::InvalidData("WAL series reference changed labels").into());
            }
            self.reset_tail(index)?;
            return Ok(());
        }
        let existing_index = self.labels.get(&definition.labels, &self.series);
        let (reference, index, is_new, series_charge) = if let Some(index) = existing_index {
            debug_assert!(!self.series[index].deleted);
            (definition.reference, index, false, 64usize)
        } else {
            let charge = new_series_charge(&definition.labels)?;
            (candidate, self.series.len(), true, charge)
        };
        // Charge and reserve every growing structure before publishing the new
        // series into `self.series` or `self.labels`, so a failed limit check
        // or allocation leaves the head consistent and leaks no charge.
        self.workspace.charge(series_charge)?;
        if is_new && let Err(error) = self.workspace.slot(&mut self.series) {
            self.workspace.used -= series_charge;
            return Err(error);
        }
        // Nonzero references already in `self.references` returned early above,
        // so any nonzero alias is guaranteed new without scanning `aliases`.
        let needs_alias = !is_new && reference != 0 && reference != self.series[index].reference;
        if needs_alias {
            let series = &mut self.series[index];
            let aliases = match &mut series.aliases {
                Some(aliases) => aliases,
                None => {
                    if let Err(error) = self.workspace.charge(size_of::<Vec<u64>>()) {
                        self.workspace.used -= series_charge;
                        return Err(error);
                    }
                    series.aliases.insert(Box::new(Vec::new()))
                }
            };
            if let Err(error) = self.workspace.slot(aliases) {
                self.workspace.used -= series_charge;
                return Err(error);
            }
        }
        if let Err(error) = self
            .references
            .insert(reference, index, &mut self.workspace)
        {
            self.workspace.used -= series_charge;
            return Err(error);
        }
        if is_new {
            let tombstones = self
                .orphan_tombstones
                .remove(&candidate)
                .unwrap_or_default();
            let pending = PendingSeries::new_live(
                candidate,
                0,
                definition.labels.into(),
                tombstones,
                i64::MIN,
            );
            self.series.push(pending);
            let label_hash = self.labels.insert(index, &self.series);
            self.series[index].label_hash = label_hash;
        } else if reference == 0 {
            self.series[index].zero_alias = true;
        } else if needs_alias {
            self.series[index]
                .aliases
                .as_mut()
                .expect("reserved aliases")
                .push(reference);
        }
        if !is_new {
            // A repeated label set starts a new replay generation. Earlier WAL
            // samples have already been compacted; persisted startup chunks survive.
            self.reset_tail(index)?;
        }
        if let Some(chunks) = self.unattached_chunks.remove(&definition.reference) {
            for chunk in &chunks {
                if !chunk.out_of_order {
                    extend_time_range(
                        &mut self.time_range,
                        chunk.chunk.min_time,
                        chunk.chunk.max_time,
                    );
                } else {
                    extend_time_range(
                        &mut self.out_of_order_time_range,
                        chunk.chunk.min_time,
                        chunk.chunk.max_time,
                    );
                }
            }
            if self.series[index].chunks.is_empty() {
                // `read_file` already validated distinct references and
                // non-overlapping in-order bounds within one series' chunks.
                self.series[index].chunks = chunks;
            } else {
                for chunk in chunks {
                    let incoming = &chunk;
                    retain_disk_chunks(
                        &mut self.series[index].chunks,
                        &mut self.workspace,
                        |old| {
                            old.reference != incoming.reference
                                && (old.out_of_order
                                    || incoming.out_of_order
                                    || old.chunk.max_time < incoming.chunk.min_time
                                    || incoming.chunk.max_time < old.chunk.min_time)
                        },
                    );
                    self.workspace.slot(&mut self.series[index].chunks)?;
                    self.series[index].chunks.push(chunk);
                }
            }
            self.series[index].refresh_persisted_max();
        }
        Ok(())
    }

    fn reset_tail(&mut self, index: usize) -> Result<()> {
        self.series[index].reset_tail(&mut self.workspace)
    }

    fn sample(&mut self, entry: WalSample, out_of_order: bool) -> Result<()> {
        if !out_of_order && entry.sample.timestamp < self.stats.min_valid_time {
            self.stats.samples_before_cutoff += 1;
            return Ok(());
        }
        let Some(&index) = self.references.get(&entry.reference) else {
            self.stats.unknown_series_samples += 1;
            if out_of_order {
                self.wbl_unknown_reference = self.wbl_unknown_reference.max(entry.reference);
            }
            return Ok(());
        };
        self.series[index].apply_sample(
            entry.sample,
            out_of_order,
            &mut self.workspace,
            &mut self.stats,
            &mut self.time_range,
            &mut self.out_of_order_time_range,
        )
    }

    // Add exemplars like Go. WAL replay passes no timestamp flags and drops
    // exemplars before `min_valid_time`. Commits pass each exemplar's
    // `has_timestamp` and, like Go's commitExemplars, keep any timestamp.
    pub(crate) fn add_exemplars(
        &mut self,
        exemplars: Vec<crate::WalExemplar>,
        committed: Option<&[bool]>,
    ) -> Result<()> {
        self.stats.exemplars += exemplars.len() as u64;
        for (position, exemplar) in exemplars.into_iter().enumerate() {
            let has_timestamp = match committed {
                Some(flags) => flags[position],
                None if exemplar.timestamp < self.stats.min_valid_time => continue,
                None => false,
            };
            let Some(&index) = self.references.get(&exemplar.reference) else {
                continue;
            };
            let series = &mut self.series[index];
            let timestamp = exemplar.timestamp;
            if self
                .exemplars
                .add(&series.labels, exemplar, has_timestamp, &mut self.workspace)?
            {
                series.last_exemplar_timestamp = Some(
                    series
                        .last_exemplar_timestamp
                        .map_or(timestamp, |old| old.max(timestamp)),
                );
            }
        }
        Ok(())
    }

    // Returns an applied sample record's emptied buffer for reuse.
    fn record(&mut self, record: WalRecord, out_of_order: bool) -> Result<Option<Vec<WalSample>>> {
        self.workspace.check()?;
        if out_of_order && !matches!(record, WalRecord::Samples(_) | WalRecord::MmapMarkers(_)) {
            self.stats.unknown_records += 1;
            return Ok(None);
        }
        match record {
            WalRecord::Series(series) => {
                for entry in series {
                    self.workspace.check()?;
                    self.series(entry)?;
                }
            }
            WalRecord::Samples(mut samples) => {
                for sample in samples.drain(..) {
                    self.workspace.check()?;
                    self.sample(sample, out_of_order)?;
                }
                return Ok(Some(samples));
            }
            WalRecord::Tombstones(stones) => {
                for stone in stones {
                    self.last_series_id = self.last_series_id.max(stone.reference);
                    // Like Go, reversed intervals pass the same filters as valid
                    // ones; replay order is kept for insertion-order merging.
                    if let Some(&index) = self.references.get(&stone.reference) {
                        if stone.min_time == i64::MIN && stone.max_time == i64::MAX {
                            // Go `Head.deleteSeriesByID` (`head.go:2907-2920`):
                            // keep deleted series records in future checkpoints
                            // until their last sample or exemplar timestamp.
                            let keep_until = {
                                let series = &self.series[index];
                                series
                                    .last_in_order
                                    .map(|(t, _)| t)
                                    .into_iter()
                                    .chain(series.snapshot_head.as_ref().map(|h| h.max_time))
                                    .chain(series.persisted_max)
                                    .chain(series.chunks.iter().map(|c| c.chunk.max_time))
                                    .chain(series.out_of_order.iter().map(|s| s.timestamp))
                                    .chain(series.last_exemplar_timestamp)
                                    .max()
                            };
                            self.reset_tail(index)?;
                            let primary = self.series[index].reference;
                            let aliases = self.series[index].aliases.take();
                            let zero_alias = std::mem::take(&mut self.series[index].zero_alias);
                            self.series[index].deleted = true;
                            // Deleted series keep no metadata either.
                            if let Some(metadata) = self.series[index].metadata.take() {
                                self.workspace.used -= metadata_bytes(&metadata)?;
                            }
                            retain_disk_chunks(
                                &mut self.series[index].chunks,
                                &mut self.workspace,
                                |_| false,
                            );
                            self.series[index].persisted_max = None;
                            self.labels.remove(&self.series[index].labels, &self.series);
                            self.references.remove_for(primary, index);
                            if let Some(keep_until) = keep_until {
                                self.wal_expiries
                                    .entry(primary)
                                    .and_modify(|existing| *existing = (*existing).max(keep_until))
                                    .or_insert(keep_until);
                            }
                            if zero_alias
                                && self.references.remove_for(0, index)
                                && let Some(keep_until) = keep_until
                            {
                                self.wal_expiries
                                    .entry(0)
                                    .and_modify(|existing| *existing = (*existing).max(keep_until))
                                    .or_insert(keep_until);
                            }
                            if let Some(aliases) = aliases {
                                self.workspace.used -=
                                    size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
                                for alias in *aliases {
                                    if self.references.remove_for(alias, index)
                                        && let Some(keep_until) = keep_until
                                    {
                                        self.wal_expiries
                                            .entry(alias)
                                            .and_modify(|existing| {
                                                *existing = (*existing).max(keep_until);
                                            })
                                            .or_insert(keep_until);
                                    }
                                }
                            }
                            continue;
                        }
                        if stone.max_time < self.stats.min_valid_time {
                            continue;
                        }
                        let series = &mut self.series[index];
                        self.workspace.slot(&mut series.tombstones)?;
                        crate::tombstones::add_head(
                            &mut series.tombstones,
                            &mut series.tombstones_canonical,
                            stone.min_time..=stone.max_time,
                        );
                    }
                }
            }
            WalRecord::MmapMarkers(markers) if out_of_order => {
                for marker in markers {
                    if self.references.get(&marker.reference).is_none() {
                        self.wbl_unknown_reference =
                            self.wbl_unknown_reference.max(marker.reference);
                    }
                    if marker.chunk_reference <= self.last_chunk_reference
                        && let Some(&index) = self.references.get(&marker.reference)
                    {
                        let series = &mut self.series[index];
                        for sample in series.out_of_order.drain(series.ooo_chunk_start..) {
                            let bytes = match sample.value {
                                HeadValue::Float(_) => 0,
                                HeadValue::Histogram(value) => histogram_bytes(&value)?,
                                HeadValue::FloatHistogram(value) => float_histogram_bytes(&value)?,
                            };
                            self.workspace.used -= bytes;
                        }
                    }
                }
            }
            WalRecord::MmapMarkers(_) | WalRecord::MinValidTime(_) => {}
            WalRecord::Exemplars(exemplars) => self.add_exemplars(exemplars, None)?,
            WalRecord::Metadata(metadata) => {
                self.stats.metadata += metadata.len() as u64;
                // Go's replay keeps the latest metadata of each known series.
                for entry in metadata {
                    self.workspace.check()?;
                    if let Some(&index) = self.references.get(&entry.reference) {
                        self.series[index].apply_metadata(
                            entry.metric_type,
                            entry.unit,
                            entry.help,
                            &mut self.workspace,
                        )?;
                    }
                }
            }
            WalRecord::Unknown { .. } => self.stats.unknown_records += 1,
        }
        Ok(None)
    }

    /// Replays one Go reader: a whole checkpoint, or one WAL or WBL segment.
    fn stream(
        &mut self,
        segments: crate::WalSegmentsReader,
        stream: Stream,
    ) -> std::result::Result<(), ReplayFailure> {
        self.stream_from(segments, stream, 0)
    }

    /// Replays one Go reader, skipping the first `skip` framing records already
    /// applied by an earlier pass on the same segment.
    fn stream_from(
        &mut self,
        segments: crate::WalSegmentsReader,
        stream: Stream,
        skip: usize,
    ) -> std::result::Result<(), ReplayFailure> {
        let out_of_order = stream == Stream::Wbl;
        let max_record_bytes = self.workspace.options.max_record_bytes;
        // In-order samples before the cutoff are counted and dropped while
        // decoding, as `sample` would skip them first.
        let min_time = match out_of_order {
            true => i64::MIN,
            false => self.stats.min_valid_time,
        };
        if self.workspace.options.max_head_bytes.is_some() {
            return self.stream_budgeted(segments, stream, min_time, skip);
        }
        // Read and decode on a helper thread while this one applies records in
        // order, as Go overlaps decoding with sample application. The bounded
        // channel keeps at most a few decoded records in flight. A failure is
        // sent last, after every earlier record, with its reader position.
        std::thread::scope(|scope| {
            let (sender, receiver) = std::sync::mpsc::sync_channel::<Decoded>(4);
            // Applied sample buffers return for reuse; large fresh buffers fault in pages.
            let (recycle, recycled) = std::sync::mpsc::sync_channel::<Vec<WalSample>>(8);
            scope.spawn(move || {
                let offset = segments.offset();
                let mut reader = WalReader::with_offset(segments, offset, max_record_bytes);
                let mut remaining_skip = skip;
                while let Some(bytes) = reader.next_borrowed() {
                    if remaining_skip > 0 && bytes.is_ok() {
                        remaining_skip -= 1;
                        continue;
                    }
                    let mut unknown_schemas = 0;
                    let mut before_cutoff = 0;
                    let spare = recycled.try_recv().unwrap_or_default();
                    let decoded = bytes.and_then(|bytes| {
                        let cutoff = crate::wal_record::Cutoff {
                            min_time,
                            dropped: &mut before_cutoff,
                        };
                        decode_replay(bytes, out_of_order, &mut unknown_schemas, cutoff, spare)
                    });
                    let item = match decoded {
                        Ok(record) => Decoded::Record(record, unknown_schemas, before_cutoff),
                        Err(error) => Decoded::Failed(corruption(reader.get_ref(), error)),
                    };
                    let failed = matches!(item, Decoded::Failed(_));
                    // A closed receiver means replay stopped early; stop reading.
                    if sender.send(item).is_err() || failed {
                        return;
                    }
                }
            });
            for item in receiver {
                self.workspace.check()?;
                let (record, unknown_schemas, before_cutoff) = match item {
                    Decoded::Record(record, unknown_schemas, before_cutoff) => {
                        (record, unknown_schemas, before_cutoff)
                    }
                    Decoded::Failed(failure) => return Err(failure),
                };
                self.count_record(stream, unknown_schemas, before_cutoff);
                if let Some(record) = record
                    && let Some(spare) = self.record(record, out_of_order)?
                {
                    // A full or closed channel drops the buffer instead.
                    let _ = recycle.try_send(spare);
                }
            }
            self.workspace.check()?;
            Ok(())
        })
    }

    /// Replays one Go reader on this thread, charging each decoded record to
    /// `max_head_bytes` until it is applied.
    ///
    /// A decoder thread would hold decoded records the budget cannot see
    /// while applied records grow the workspace. Here the next record is
    /// decoded only after the previous one is applied and released.
    fn stream_budgeted(
        &mut self,
        segments: crate::WalSegmentsReader,
        stream: Stream,
        min_time: i64,
        mut remaining_skip: usize,
    ) -> std::result::Result<(), ReplayFailure> {
        let out_of_order = stream == Stream::Wbl;
        let max_record_bytes = self.workspace.options.max_record_bytes;
        let offset = segments.offset();
        let mut reader = WalReader::with_offset(segments, offset, max_record_bytes);
        while let Some(bytes) = reader.next_borrowed() {
            self.workspace.check()?;
            if remaining_skip > 0 && bytes.is_ok() {
                remaining_skip -= 1;
                continue;
            }
            let mut unknown_schemas = 0;
            let mut before_cutoff = 0;
            let decoded = bytes.and_then(|bytes| {
                let cutoff = crate::wal_record::Cutoff {
                    min_time,
                    dropped: &mut before_cutoff,
                };
                // Applied sample buffers are not charged, so none are reused.
                let spare = Vec::new();
                decode_replay(bytes, out_of_order, &mut unknown_schemas, cutoff, spare)
            });
            let record = decoded.map_err(|error| corruption(reader.get_ref(), error))?;
            let mut charged = record.as_ref().map_or(0, decoded_bytes);
            self.workspace.charge(charged)?;
            self.count_record(stream, unknown_schemas, before_cutoff);
            if let Some(record) = record {
                // Metadata strings move into their series, which charges
                // them: release the record's charge first, not after.
                if matches!(record, WalRecord::Metadata(_)) {
                    self.workspace.used -= std::mem::take(&mut charged);
                }
                self.record(record, out_of_order)?;
            }
            self.workspace.used = self.workspace.used.saturating_sub(charged);
        }
        self.workspace.check()?;
        Ok(())
    }

    fn count_record(&mut self, stream: Stream, unknown_schemas: u64, before_cutoff: u64) {
        self.stats.unknown_schema_samples += unknown_schemas;
        self.stats.samples_before_cutoff += before_cutoff;
        match stream {
            Stream::Checkpoint => self.stats.checkpoint_records += 1,
            Stream::Wal => self.stats.wal_records += 1,
            Stream::Wbl => self.stats.wbl_records += 1,
        }
    }

    /// Apply a loaded snapshot like Go's `loadChunkSnapshot`, then attach the
    /// persisted chunks of its series as `loadMmappedChunks` does.
    fn restore(&mut self, snapshot: crate::chunk_snapshot::Snapshot) -> Result<()> {
        self.last_series_id = self.last_series_id.max(snapshot.last_series_id);
        for restored in snapshot.series {
            self.workspace.check()?;
            self.workspace.slot(&mut self.series)?;
            let index = self.series.len();
            let mut head = restored.head;
            let restored_state = head.as_ref().map(|head| head.state);
            if let Some(head) = &head {
                extend_time_range(&mut self.time_range, head.min_time, head.max_time);
            }
            let chunks = self
                .unattached_chunks
                .remove(&restored.reference)
                .unwrap_or_default();
            for chunk in &chunks {
                if chunk.out_of_order {
                    extend_time_range(
                        &mut self.out_of_order_time_range,
                        chunk.chunk.min_time,
                        chunk.chunk.max_time,
                    );
                    continue;
                }
                extend_time_range(
                    &mut self.time_range,
                    chunk.chunk.min_time,
                    chunk.chunk.max_time,
                );
                // A persisted chunk reaching the restored chunk replaces it.
                if head
                    .as_ref()
                    .is_some_and(|head| chunk.chunk.max_time >= head.min_time)
                    && let Some(head) = head.take()
                {
                    self.workspace.used -= head.charged_bytes();
                }
            }
            self.references
                .insert(restored.reference, index, &mut self.workspace)?;
            self.series.push(PendingSeries {
                reference: restored.reference,
                label_hash: 0,
                aliases: None,
                zero_alias: false,
                deleted: false,
                last_exemplar_timestamp: restored.last_exemplar_timestamp,
                labels: restored.labels,
                chunks,
                in_order: Vec::new(),
                in_order_chunks: Vec::new(),
                scalar_chunk: None,
                scalar_charged: 0,
                scalar_last: 0,
                last_in_order: None,
                out_of_order: Vec::new(),
                ooo_chunk_start: 0,
                ooo_compacted: 0,
                out_of_order_chunks: Vec::new(),
                tombstones: Vec::new(),
                tombstones_canonical: true,
                snapshot_head: head,
                from_snapshot: true,
                restored_state,
                persisted_max: None,
                metadata: None,
                histogram_seed: None,
                histogram_reset_header: None,
                truncated_to: i64::MIN,
            });
            let label_hash = self.labels.insert(index, &self.series);
            self.series[index].label_hash = label_hash;
            if let Some(series) = self.series.last_mut() {
                series.refresh_persisted_max();
            }
        }
        for (reference, intervals) in snapshot.tombstones {
            // Loading the snapshot charged the intervals.
            self.workspace.check()?;
            match self.references.get(&reference) {
                Some(&index) => {
                    let series = &mut self.series[index];
                    series.tombstones.extend(intervals);
                    series.tombstones_canonical =
                        crate::tombstones::is_canonical(&series.tombstones);
                }
                None => self
                    .orphan_tombstones
                    .entry(reference)
                    .or_default()
                    .extend(intervals),
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<HeadSnapshot> {
        self.workspace.used = self.workspace.used.saturating_sub(self.references.charged);
        self.references = RefIndex::default();
        self.stats.unknown_series_chunks = self.unattached_chunks.values().map(Vec::len).sum();
        let mut result = Vec::new();
        let time_range = self
            .time_range
            .map(|bounds| (*bounds.start()).max(self.stats.min_valid_time)..=*bounds.end());
        let min_time = time_range.as_ref().map_or(i64::MAX, |range| *range.start());
        for series in std::mem::take(&mut self.series) {
            self.workspace.check()?;
            let finished = finish_series(
                series,
                &mut self.workspace,
                self.stats.min_valid_time,
                min_time,
                min_time,
            )?;
            if let Some(finished) = finished {
                self.stats.samples += finished.samples;
                self.stats.head_chunks += finished.chunks;
                self.workspace.slot(&mut result)?;
                result.push(finished.series);
            }
        }
        // Go keeps snapshot tombstones of references without a series, subject
        // to the same startup TruncateBefore.
        let mut orphan_tombstones = 0;
        for intervals in std::mem::take(&mut self.orphan_tombstones).into_values() {
            self.workspace.check()?;
            let mut set = crate::tombstones::IntervalSet::from_encoded(intervals);
            set.truncate_before(min_time);
            orphan_tombstones += set.as_slice().len() as u64;
        }
        result.sort_unstable_by(|left, right| left.labels.cmp(&right.labels));
        self.stats.series = result.len();
        let result = SeriesSet::new(result);
        let index = crate::head_index::HeadIndex::build(&result, &mut self.workspace)?;
        Ok(HeadSnapshot {
            index: index.into(),
            series: result,
            exemplars: self.exemplars.finish(&mut self.workspace)?.into(),
            stats: self.stats,
            lazy_stats: std::sync::OnceLock::new(),
            time_range,
            out_of_order_time_range: self.out_of_order_time_range,
            sharding: false,
            stale_series_drift: 0,
            orphan_tombstones,
        })
    }
}

// A published series and its contribution to replay statistics.
#[derive(Clone)]
pub(crate) struct Finished {
    series: std::sync::Arc<HeadSeries>,
    samples: usize,
    chunks: usize,
    // What the open scalar chunk's published payload holds.
    open: Option<OpenMirror>,
}

// The published payload of one open scalar chunk holds its first `mirrored`
// bytes. `chunk` identifies the open chunk: its index and minimum time.
#[derive(Clone)]
struct OpenMirror {
    mirrored: usize,
    chunk: (usize, i64),
}

// Seal one pending series into its queryable form, or None when startup GC
// drops it. `time_range` is the head's clamped in-order range.
fn finish_series(
    mut series: PendingSeries,
    workspace: &mut Workspace<'_>,
    min_valid_time: i64,
    tombstone_cutoff: i64,
    exemplar_cutoff: i64,
) -> Result<Option<Finished>> {
    // A restored head chunk stays Go's previous histogram appender for the
    // first tail cut. Startup GC drops it when it ends before the cutoff.
    let mut seed = series.histogram_seed.take().map(|seed| *seed);
    let mut reset_header = series.histogram_reset_header.take();
    // Published series keep no metadata or WAL aliases. Publication copies
    // carry neither, so only a series replay hands over releases their charges.
    if let Some(metadata) = series.metadata.take() {
        workspace.used -= metadata_bytes(&metadata)?;
    }
    if let Some(aliases) = series.aliases.take() {
        workspace.used -= size_of::<Vec<u64>>() + aliases.capacity() * size_of::<u64>();
    }
    let mut snapshot_last_bytes = 0usize;
    if let Some(head) = series.snapshot_head.take() {
        snapshot_last_bytes = head.last_bytes;
        seed = head.last.map(|value| (value, head.gauge));
        if head.max_time >= min_valid_time {
            series.chunks.push(DiskChunk {
                reference: u64::MAX,
                out_of_order: false,
                order_rank: 1,
                chunk: HeadChunk {
                    out_of_order: false,
                    encoding: head.encoding,
                    data: head.data.into(),
                    min_time: head.min_time,
                    max_time: head.max_time,
                    min_valid_time,
                },
            });
        } else {
            workspace.used -= head.data.len();
        }
    }
    let open_snapshot_chunk = series
        .chunks
        .last()
        .is_some_and(|chunk| chunk.reference == u64::MAX)
        && series.last_in_order.is_none();
    // Recent accepted exemplars also preserve an otherwise empty definition.
    // Tombstones alone do not remove series whose chunks or samples remain.
    if series.deleted
        || (series.chunks.is_empty()
            && series.last_in_order.is_none()
            && series.out_of_order.is_empty()
            && series
                .last_exemplar_timestamp
                .is_none_or(|timestamp| timestamp < exemplar_cutoff))
    {
        workspace.used -= snapshot_last_bytes;
        return Ok(None);
    }
    let mut tombstones =
        crate::tombstones::IntervalSet::from_encoded(std::mem::take(&mut series.tombstones));
    // Apply Go's TruncateBefore at `tombstone_cutoff` (startup head minimum
    // during replay; actual GC cutoff clamped by surviving OOO data in LiveHead
    // so raising the head minimum after GC never drops tombstones covering OOO
    // samples). Intervals crossing it retain their original lower bound.
    tombstones.truncate_before(tombstone_cutoff);
    series.seal_ooo_chunks(workspace)?;
    series.seal_scalar(workspace)?;
    // The restored appender precedes a histogram run only when no
    // scalar chunk comes before the first decoded sample.
    if series
        .in_order_chunks
        .iter()
        .any(|chunk| chunk.is_encoded() && chunk.start == 0)
    {
        seed = None;
        reset_header = None;
    }
    let histogram_seed = match (reset_header, seed.as_ref()) {
        (Some(header), _) => Some(crate::histogram_replay::HistogramSeed::ResetHeader(header)),
        (None, Some((value, gauge))) => Some(crate::histogram_replay::HistogramSeed::Sample(
            value, *gauge,
        )),
        (None, None) => None,
    };
    crate::histogram_replay::reconstruct_after(
        &mut series.in_order,
        &mut series.in_order_chunks,
        histogram_seed,
        workspace,
    )?;
    drop(seed);
    workspace.used -= snapshot_last_bytes;
    // Prefer in-order chunks to OOO chunks at a duplicate timestamp, keeping
    // startup chunks_head (0), restored snapshot_head (1), and live m-mapped
    // chunks (2) in chronological order.
    series
        .chunks
        .sort_unstable_by_key(|chunk| (!chunk.out_of_order, chunk.order_rank, chunk.reference));
    // Cross-chunk duplicate choices depend on the query's selected chunks.
    // Keep each sorted OOO run intact until query-time merging.
    let samples = series.in_order.len()
        + series
            .in_order_chunks
            .iter()
            .filter(|chunk| chunk.is_encoded())
            .map(ReplayedChunk::sample_count)
            .sum::<usize>()
        + series.out_of_order.len();
    let chunks = series.chunks.len();
    Ok(Some(Finished {
        open: None,
        samples,
        chunks,
        series: std::sync::Arc::new(HeadSeries {
            reference: series.reference,
            labels: series.labels,
            chunks: series.chunks.into_iter().map(|entry| entry.chunk).collect(),
            samples: series.in_order,
            in_order_chunks: series.in_order_chunks,
            out_of_order: series.out_of_order,
            out_of_order_chunks: series.out_of_order_chunks,
            out_of_order_active_start: series.ooo_chunk_start,
            tombstones,
            open_snapshot_chunk,
            restored_state: series.restored_state,
        }),
    }))
}

fn extend_time_range(range: &mut Option<RangeInclusive<i64>>, min: i64, max: i64) {
    if min > max {
        return;
    }
    *range = Some(match range {
        Some(range) => min.min(*range.start())..=max.max(*range.end()),
        None => min..=max,
    });
}

// The boxed metadata of a series and its strings.
fn metadata_bytes(metadata: &(u8, String, String)) -> Result<usize> {
    size_of::<(u8, String, String)>()
        .checked_add(metadata.1.capacity())
        .and_then(|n| n.checked_add(metadata.2.capacity()))
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
}

pub(crate) fn head_value_bytes(value: &HeadValue) -> Result<usize> {
    match value {
        HeadValue::Float(_) => Ok(0),
        HeadValue::Histogram(value) => histogram_bytes(value),
        HeadValue::FloatHistogram(value) => float_histogram_bytes(value),
    }
}

fn histogram_bytes(value: &Histogram) -> Result<usize> {
    vector_bytes(
        size_of::<Histogram>(),
        [
            value
                .positive_spans
                .capacity()
                .checked_mul(size_of::<crate::Span>()),
            value
                .negative_spans
                .capacity()
                .checked_mul(size_of::<crate::Span>()),
            value.positive_buckets.capacity().checked_mul(8),
            value.negative_buckets.capacity().checked_mul(8),
            value.custom_values.capacity().checked_mul(8),
        ],
    )
}

fn float_histogram_bytes(value: &FloatHistogram) -> Result<usize> {
    vector_bytes(
        size_of::<FloatHistogram>(),
        [
            value
                .positive_spans
                .capacity()
                .checked_mul(size_of::<crate::Span>()),
            value
                .negative_spans
                .capacity()
                .checked_mul(size_of::<crate::Span>()),
            value.positive_buckets.capacity().checked_mul(8),
            value.negative_buckets.capacity().checked_mul(8),
            value.custom_values.capacity().checked_mul(8),
        ],
    )
}

fn vector_bytes(initial: usize, sizes: impl IntoIterator<Item = Option<usize>>) -> Result<usize> {
    sizes.into_iter().try_fold(initial, |total, size| {
        total
            .checked_add(size.ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?)
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
    })
}

impl HeadSnapshot {
    pub(crate) fn empty() -> Self {
        Self {
            index: Default::default(),
            series: SeriesSet::default(),
            exemplars: Default::default(),
            stats: ReplayStats {
                min_valid_time: i64::MIN,
                ..Default::default()
            },
            lazy_stats: std::sync::OnceLock::new(),
            time_range: None,
            out_of_order_time_range: None,
            sharding: false,
            stale_series_drift: 0,
            orphan_tombstones: 0,
        }
    }

    pub(crate) fn open(root: &Path, store: &Store, options: &ReplayOptions) -> Result<Self> {
        let mut head = Self::open_inner(
            root,
            block_cutoff(store),
            options,
            None,
            #[cfg(feature = "mmap")]
            false,
        )?;
        head.sharding = options.enable_head_sharding;
        Ok(head)
    }

    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub(crate) unsafe fn open_mmap(
        root: &Path,
        store: &Store,
        options: &ReplayOptions,
    ) -> Result<Self> {
        let mut head = Self::open_inner(root, block_cutoff(store), options, None, true)?;
        head.sharding = options.enable_head_sharding;
        Ok(head)
    }

    pub(crate) fn open_read_only(
        root: &Path,
        cutoff: i64,
        options: &ReplayOptions,
        files: &[(u64, PathBuf)],
    ) -> Result<Self> {
        // Go DBReadOnly opens the WAL directory even when it contains no segments.
        fs::read_dir(root.join("wal"))?;
        Self::open_inner(
            root,
            cutoff,
            options,
            Some(files),
            #[cfg(feature = "mmap")]
            false,
        )
    }

    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub(crate) unsafe fn open_read_only_mmap(
        root: &Path,
        cutoff: i64,
        options: &ReplayOptions,
        files: &[(u64, PathBuf)],
    ) -> Result<Self> {
        // Go DBReadOnly opens the WAL directory even when it contains no segments.
        fs::read_dir(root.join("wal"))?;
        Self::open_inner(root, cutoff, options, Some(files), true)
    }

    fn open_inner(
        root: &Path,
        cutoff: i64,
        options: &ReplayOptions,
        read_only_files: Option<&[(u64, PathBuf)]>,
        #[cfg(feature = "mmap")] mapped: bool,
    ) -> Result<Self> {
        let opened = replay_files(
            root,
            cutoff,
            options,
            read_only_files,
            0,
            #[cfg(feature = "mmap")]
            mapped,
        )?;
        let mut head = opened.replay.finish()?;
        head.stale_series_drift = opened.stale_series_drift;
        Ok(head)
    }
}

/// A replayed head before publication, with the WAL and WBL segments Go's
/// writers create on opening.
struct Opened<'a> {
    replay: Replay<'a>,
    stale_series_drift: u64,
    wal_created: Option<i64>,
    wbl_created: Option<i64>,
    // The repaired corruption is in the checkpoint, which Go "repairs" in the
    // WAL directory on every opening.
    checkpoint_repair: bool,
    // Where replay started reading the repaired segment: the chunk snapshot
    // offset (preserved unchanged by repair), or zero.
    repair_start: u64,
    // The sequence of the first head chunk file discarded, with all later
    // ones, and whether a chunk-order error discarded them all; replay
    // leaves them on disk.
    discarded_head_files: (Option<u64>, bool),
    // A WAL segment previously rewritten with snapshot-relative page framing
    // after an unaligned chunk snapshot offset, to migrate in place on `Db::open`.
    legacy_snapshot_segment: Option<(i64, u64)>,
}

/// Called only after real-aligned replay fails on a WAL segment at an unaligned
/// chunk snapshot `offset`. Returns `Ok(true)` if the segment decodes either
/// cleanly to EOF or strictly more valid records with legacy snapshot-relative
/// page framing (pages starting at `offset`).
///
/// Propagates `LimitExceeded` and `AllocationFailed` when the probe cannot
/// rule out a valid oversized legacy record, stopping before destructive repair.
fn probe_legacy_snapshot_framing(
    wal: &Path,
    index: i64,
    offset: u64,
    abs_applied_records: usize,
    workspace: &Workspace<'_>,
) -> Result<bool> {
    const WAL_PAGE_SIZE: u64 = 32 * 1024;
    if offset == 0 || offset.is_multiple_of(WAL_PAGE_SIZE) {
        return Ok(false);
    }
    let path = wal.join(format!("{index:08}"));
    let metadata = fs::metadata(&path)?;
    if !metadata.is_file() || metadata.len() <= offset {
        return Ok(false);
    }
    let max_record_bytes = workspace.options.max_record_bytes;
    let mut legacy_segment = crate::wal_dir::open_segment_name(wal, index)?;
    if !legacy_segment.seek_to(offset)? {
        return Ok(false);
    }
    let legacy_segments = crate::WalSegmentsReader::new(vec![legacy_segment]);
    let mut legacy_reader = WalReader::with_max_record_bytes(legacy_segments, max_record_bytes);
    let mut legacy_ok_records = 0usize;
    for record in &mut legacy_reader {
        workspace.check()?;
        match record {
            Ok(_) => legacy_ok_records += 1,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::Cancelled
                        | ErrorKind::DeadlineExceeded
                        | ErrorKind::LimitExceeded { .. }
                        | ErrorKind::AllocationFailed
                ) =>
            {
                return Err(error);
            }
            Err(_) => return Ok(legacy_ok_records > abs_applied_records),
        }
    }
    Ok(true)
}

fn replay_files<'a>(
    root: &Path,
    mut cutoff: i64,
    options: &'a ReplayOptions,
    read_only_files: Option<&[(u64, PathBuf)]>,
    min_out_of_order_reference: u64,
    #[cfg(feature = "mmap")] mapped: bool,
) -> Result<Opened<'a>> {
    if options.samples_per_chunk == 0 || options.chunk_range_ms <= 0 {
        return Err(ErrorKind::InvalidData("in-order chunk settings must be positive").into());
    }
    if options.out_of_order_cap_max == 0 {
        return Err(ErrorKind::InvalidData("out-of-order chunk cap must be nonzero").into());
    }
    let mut workspace = Workspace {
        options: std::borrow::Cow::Borrowed(options),
        used: 0,
    };
    workspace.check()?;
    let read_only = read_only_files.is_some();
    let wal = root.join("wal");
    // Go DB.Open lists the WAL in wlog.NewSize, creates the next segment and
    // deletes temporary checkpoints first. DBReadOnly does none of this.
    let wal_last = crate::wal_dir::refs_or_empty(&wal)?
        .last()
        .map_or(-1, |reference| reference.index);
    let created = match read_only {
        true => None,
        false => Some(crate::wal_dir::created_segment(wal_last)?),
    };
    let wal_end = created.unwrap_or(wal_last);
    let checkpoint = crate::wal_dir::checkpoint_or_none(&wal, !read_only)?;
    // Default DB truncates before Init; DBReadOnly calls Init on an empty head.
    let mut time_range =
        (read_only_files.is_none() && cutoff != i64::MIN).then_some(cutoff..=cutoff);
    // Go DB.Open only logs an unreadable or malformed MinValidTime record,
    // while cancellation and deadlines still apply. Keep the probe capped at
    // `options.max_record_bytes` so it never buffers past the limit, and let
    // checkpoint replay enforce `LimitExceeded` only if the checkpoint is
    // actually needed (a newer chunk snapshot may supersede it).
    if !read_only && let Some(time) = checkpoint_min_valid_time(checkpoint.as_ref(), &workspace)? {
        cutoff = cutoff.max(time);
    }
    let ordinary_files;
    let files = if let Some(files) = read_only_files {
        files
    } else {
        ordinary_files = head_files(root)?;
        &ordinary_files
    };
    use crate::chunk_snapshot::{ChunkSnapshotStatus, Startup};
    let startup = if options.enable_memory_snapshot_on_shutdown && !read_only {
        // Go's WAL writer has already created a segment after the existing ones.
        crate::chunk_snapshot::load(root, wal_end, &mut workspace)?
    } else {
        Startup::Absent
    };
    let mut loaded = read_head_chunks_with_mode(
        files,
        cutoff,
        &mut workspace,
        #[cfg(feature = "mmap")]
        mapped,
    )?;
    let discarded_head_files = (loaded.discarded_from, loaded.unordered);
    // Go's minOOOMmapRef: out-of-order chunks at or before it are in blocks.
    if min_out_of_order_reference > 0 {
        for chunks in loaded.chunks.values_mut() {
            retain_disk_chunks(chunks, &mut workspace, |c| {
                !c.out_of_order || c.reference > min_out_of_order_reference
            });
        }
    }
    // Go's head reset keeps lastSeriesID and the stale-series gauge.
    let (mut snapshot, stats, last_series_id, mut stale_series_drift) = match startup {
        Startup::Absent => (None, None, 0, 0),
        Startup::Ignored(stats) => (None, Some(stats), 0, 0),
        Startup::Failed {
            stats,
            last_series_id,
            stale_series,
        } => (None, Some(stats), last_series_id, stale_series),
        Startup::Loaded(snapshot) => {
            let id = snapshot.last_series_id;
            (Some(snapshot), None, id, 0)
        }
    };
    let mut stats = stats.or_else(|| snapshot.as_ref().map(|s| s.stats.clone()));
    if loaded.discarded_files > 0
        && let Some(dropped) = snapshot.take()
    {
        workspace.used -= dropped.bytes;
        stale_series_drift = dropped.stale_series;
        if let Some(stats) = &mut stats {
            stats.status = ChunkSnapshotStatus::Discarded;
        }
    }
    // Go resets the whole head after a failed snapshot or head chunk recovery,
    // which also forgets the pre-Init truncation bound.
    if loaded.discarded_files > 0
        || stats
            .as_ref()
            .is_some_and(|stats| stats.status == ChunkSnapshotStatus::Invalid)
    {
        time_range = None;
    }
    let position = snapshot.as_ref().map(|s| (s.stats.segment, s.stats.offset));
    let exemplars = match snapshot.as_mut().and_then(|s| s.exemplars.take()) {
        Some(exemplars) => exemplars,
        None => crate::exemplar::ExemplarReplay::new(&mut workspace)?,
    };
    let mut replay = Replay {
        workspace,
        exemplars,
        stats: ReplayStats {
            min_valid_time: cutoff,
            discarded_head_files: loaded.discarded_files,
            chunk_snapshot: stats,
            ..Default::default()
        },
        references: RefIndex::default(),
        last_series_id,
        labels: LabelIndex::default(),
        series: Vec::new(),
        unattached_chunks: loaded.chunks,
        last_chunk_reference: loaded.last_reference,
        time_range,
        out_of_order_time_range: None,
        orphan_tombstones: BTreeMap::new(),
        wal_expiries: HashMap::with_hasher(U64BuildHasher),
        wbl_unknown_reference: 0,
    };
    if let Some(snapshot) = snapshot {
        replay.restore(*snapshot)?;
    }
    // Go Head.Init: a checkpoint not older than the snapshot, then WAL
    // segments by SegmentName, then the WBL. Replay stops at a corruption.
    let mut failure = None;
    let mut checkpoint_failed = false;
    let min = checkpoint.as_ref().map_or(0, |checkpoint| checkpoint.index);
    let mut status = crate::WalReplayStatus {
        min,
        max: wal_end,
        current: min,
    };
    let mut start = min;
    if let Some(checkpoint) = &checkpoint
        && position.is_none_or(|(segment, _)| checkpoint.index >= segment)
    {
        let segments = crate::WalSegmentsReader::open(&checkpoint.path)?;
        if let Err(error) = replay.stream(segments, Stream::Checkpoint) {
            failure = Some((false, error));
            checkpoint_failed = true;
        }
        start = checkpoint.index.checked_add(1).ok_or_else(|| {
            crate::Error::from(ErrorKind::InvalidData("checkpoint index overflow"))
        })?;
    }
    if let Some((segment, _)) = position {
        start = start.max(segment);
    }
    let mut index = start;
    let mut legacy_snapshot_segment = None;
    while failure.is_none() && index <= wal_end {
        replay.workspace.check()?;
        let offset = match position {
            Some((segment, offset)) if segment == index => u64::try_from(offset).unwrap_or(0),
            _ => 0,
        };
        // Go's new segment is empty. Like Go, skip the snapshot offset, and
        // the whole segment when it is shorter.
        let mut read = offset == 0;
        if Some(index) != created {
            let mut segment = crate::wal_dir::open_segment_name(&wal, index)?;
            read = segment.seek_to(offset)?;
            if read {
                let before_records = replay.stats.wal_records;
                let segments = crate::WalSegmentsReader::with_offset(vec![segment], offset);
                if let Err(error) = replay.stream(segments, Stream::Wal) {
                    let applied = (replay.stats.wal_records - before_records) as usize;
                    let try_legacy = matches!(error, ReplayFailure::Corrupt(_))
                        && probe_legacy_snapshot_framing(
                            &wal,
                            index,
                            offset,
                            applied,
                            &replay.workspace,
                        )?;
                    if try_legacy {
                        legacy_snapshot_segment = Some((index, offset));
                        let mut legacy_segment = crate::wal_dir::open_segment_name(&wal, index)?;
                        if legacy_segment.seek_to(offset)? {
                            let legacy_segments =
                                crate::WalSegmentsReader::new(vec![legacy_segment]);
                            if let Err(legacy_error) =
                                replay.stream_from(legacy_segments, Stream::Wal, applied)
                            {
                                failure = Some((false, legacy_error));
                                read = false;
                            }
                        }
                    } else {
                        failure = Some((false, error));
                        read = false;
                    }
                }
            }
        }
        if read {
            status.current = index;
        }
        let Some(next) = index.checked_add(1) else {
            break;
        };
        index = next;
    }
    // DB.Open opens a WBL holding data; DBReadOnly opens any existing path.
    let wbl = root.join("wbl");
    let wbl_open = match read_only {
        true => {
            !matches!(fs::metadata(&wbl), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
        }
        false => crate::wal_dir::dir_size(&wbl)? > 0,
    };
    let mut wbl_created = None;
    // Go's writable WBL creates its segment before replay, even when WAL
    // corruption then skips the WBL.
    if !read_only && wbl_open {
        let refs = crate::wal_dir::wal_segment_refs(&wbl)?;
        let last = refs.last().map_or(-1, |reference| reference.index);
        wbl_created = Some(crate::wal_dir::created_segment(last)?);
    }
    if failure.is_none() && wbl_open {
        let refs = crate::wal_dir::wal_segment_refs(&wbl)?;
        let last = refs.last().map_or(-1, |reference| reference.index);
        let end = wbl_created.unwrap_or(last);
        let first = refs
            .first()
            .map_or(wbl_created.unwrap_or(-1), |reference| reference.index);
        status = crate::WalReplayStatus {
            min: first,
            max: end,
            current: first,
        };
        // Go opens `wbl/-0000001` for an empty read-only WBL and fails;
        // the directory holds no records, so replay nothing.
        let replayed = !refs.is_empty() || wbl_created.is_some();
        for index in (first..=end).filter(|_| replayed) {
            replay.workspace.check()?;
            if Some(index) != wbl_created {
                let segment = crate::wal_dir::open_segment_name(&wbl, index)?;
                let segments = crate::WalSegmentsReader::new(vec![segment]);
                if let Err(error) = replay.stream(segments, Stream::Wbl) {
                    failure = Some((true, error));
                    break;
                }
            }
            status.current = index;
        }
    }
    let mut repair_start = 0;
    if let Some((wbl_failed, failure)) = failure {
        let mut corruption = match failure {
            ReplayFailure::Fatal(error) => return Err(error),
            ReplayFailure::Corrupt(corruption) => corruption,
        };
        // Where replay started reading the repaired segment, preserved unchanged
        // by repair so the chunk snapshot offset stays valid.
        repair_start = match position {
            Some((segment, offset)) if !wbl_failed && segment == corruption.segment => {
                u64::try_from(offset).unwrap_or(0)
            }
            _ => 0,
        };
        // Legacy snapshot-relative replay counts offsets from `start`; convert
        // to the absolute segment offset reported by `WalRepair::offset`.
        if !wbl_failed
            && let Some((segment, start)) = legacy_snapshot_segment
            && segment == corruption.segment
        {
            corruption.offset = start
                .checked_add(corruption.offset)
                .ok_or_else(|| crate::Error::from(ErrorKind::InvalidData("WAL offset overflow")))?;
        }
        // DBReadOnly never repairs; DB.Open fails where Go's repair fails.
        let (dir, created) = match wbl_failed {
            true => (&wbl, wbl_created),
            false => (&wal, created),
        };
        match created {
            Some(created)
                if crate::wal_dir::go_repair_succeeds(dir, corruption.segment, created) =>
            {
                replay.stats.wal_repair = Some(WalRepair {
                    wbl: wbl_failed,
                    segment: corruption.segment,
                    offset: corruption.offset,
                });
            }
            _ => return Err(corruption.error),
        }
    }
    replay.stats.wal_replay_status = (!read_only).then_some(status);
    let checkpoint_repair = checkpoint_failed && replay.stats.wal_repair.is_some();
    Ok(Opened {
        replay,
        stale_series_drift,
        wal_created: created,
        wbl_created,
        checkpoint_repair,
        repair_start,
        discarded_head_files,
        legacy_snapshot_segment,
    })
}

fn checkpoint_min_valid_time(
    checkpoint: Option<&crate::wal_dir::WalCheckpoint>,
    workspace: &Workspace<'_>,
) -> Result<Option<i64>> {
    let Some(checkpoint) = checkpoint else {
        return Ok(None);
    };
    let cap = workspace
        .options
        .max_record_bytes
        .min(crate::wal::DEFAULT_MAX_RECORD_BYTES);
    match crate::wal_dir::checkpoint_min_valid_time_checked(&checkpoint.path, cap, || {
        workspace.check()
    }) {
        Ok(time) => Ok(time),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::Cancelled | ErrorKind::DeadlineExceeded | ErrorKind::AllocationFailed
            ) =>
        {
            Err(error)
        }
        Err(_) => Ok(None),
    }
}

/// Verify that reloading a staged chunk snapshot directory (together with
/// persisted head chunks, WBL replay, and finishing) succeeds under `options`
/// (in particular `max_head_bytes`, `max_record_bytes`, `max_exemplars`, and
/// `exemplar_out_of_order_window_ms`).
///
/// Startup applies block retention (`open_blocks`) before computing
/// `block_cutoff(store)`, so any or all blocks present at shutdown may be
/// deleted before replay starts. Verifying at the checkpoint cutoff alone (or
/// `i64::MIN` without a checkpoint) bounds the worst-case head chunk, snapshot
/// head, tombstone, and exemplar-only series footprint across every possible
/// surviving block set.
pub(crate) fn verify_snapshot_workspace(
    root: &Path,
    snapshot_dir: &Path,
    options: &ReplayOptions,
) -> std::result::Result<(), crate::chunk_snapshot::WriteAbort> {
    use crate::chunk_snapshot::WriteAbort;
    let map_err = |error: Error| match error.kind() {
        ErrorKind::LimitExceeded { .. } | ErrorKind::AllocationFailed => WriteAbort::Incompatible,
        _ => WriteAbort::Error(error),
    };
    let mut workspace = Workspace {
        options: std::borrow::Cow::Borrowed(options),
        used: 0,
    };
    workspace.check().map_err(map_err)?;
    let wal = root.join("wal");
    let checkpoint = crate::wal_dir::checkpoint_or_none(&wal, true)?;
    let cutoff = checkpoint_min_valid_time(checkpoint.as_ref(), &workspace)
        .map_err(map_err)?
        .unwrap_or(i64::MIN);
    // Seed `time_range` with `Some(cutoff..=cutoff)` so exemplar-only series
    // and tombstones are kept at the lowest cutoff startup can observe even
    // when surviving blocks would seed `time_range` at reopen.
    let time_range = Some(cutoff..=cutoff);
    let snapshot =
        match crate::chunk_snapshot::load_dir(snapshot_dir, String::new(), 0, 0, &mut workspace)
            .map_err(map_err)?
        {
            crate::chunk_snapshot::Startup::Loaded(snapshot) => *snapshot,
            _ => return Err(WriteAbort::Incompatible),
        };
    let files = head_files(root)?;
    let loaded = read_head_chunks(&files, cutoff, &mut workspace).map_err(map_err)?;
    let exemplars = match snapshot.exemplars {
        Some(exemplars) => exemplars,
        None => crate::exemplar::ExemplarReplay::new(&mut workspace).map_err(map_err)?,
    };
    let mut replay = Replay {
        workspace,
        exemplars,
        stats: ReplayStats {
            min_valid_time: cutoff,
            discarded_head_files: loaded.discarded_files,
            ..Default::default()
        },
        references: RefIndex::default(),
        last_series_id: snapshot.last_series_id,
        labels: LabelIndex::default(),
        series: Vec::new(),
        unattached_chunks: loaded.chunks,
        last_chunk_reference: loaded.last_reference,
        time_range,
        out_of_order_time_range: None,
        orphan_tombstones: BTreeMap::new(),
        wal_expiries: HashMap::with_hasher(U64BuildHasher),
        wbl_unknown_reference: 0,
    };
    replay
        .restore(crate::chunk_snapshot::Snapshot {
            exemplars: None,
            ..snapshot
        })
        .map_err(map_err)?;
    let wbl = root.join("wbl");
    if crate::wal_dir::dir_size(&wbl)? > 0 {
        for reference in crate::wal_dir::refs_or_empty(&wbl)? {
            replay.workspace.check().map_err(map_err)?;
            let segment = crate::WalSegment::open(&reference.path)?;
            let segments = crate::WalSegmentsReader::new(vec![segment]);
            if let Err(failure) = replay.stream(segments, Stream::Wbl) {
                match failure {
                    ReplayFailure::Fatal(error) => return Err(map_err(error)),
                    ReplayFailure::Corrupt(_) => break,
                }
            }
        }
    }
    let _ = replay.finish().map_err(map_err)?;
    Ok(())
}

/// A lazy view source over built series that records what it builds.
#[cfg(test)]
pub(crate) struct RecordingSource {
    pub(crate) series: Vec<std::sync::Arc<HeadSeries>>,
    // Head positions per source call.
    pub(crate) calls: std::sync::Mutex<Vec<Vec<usize>>>,
}

#[cfg(test)]
impl SeriesSet {
    /// These built series as a lazy set over a recording source.
    pub(crate) fn into_recording(self) -> (Self, std::sync::Arc<RecordingSource>) {
        let SeriesRepr::Built(series) = self.0 else {
            panic!("only built series are recorded");
        };
        RecordingSource::lazy(series)
    }
}

#[cfg(test)]
impl RecordingSource {
    pub(crate) fn lazy(
        series: Vec<std::sync::Arc<HeadSeries>>,
    ) -> (SeriesSet, std::sync::Arc<Self>) {
        let positions = std::sync::Arc::new(
            (0..series.len())
                .map(|i| live::SlotId::from_raw(i as u32))
                .collect(),
        );
        let source = std::sync::Arc::new(Self {
            series,
            calls: Default::default(),
        });
        let cells = std::sync::Arc::new(LazyCells::new(0, positions));
        (SeriesSet::lazy(source.clone(), cells), source)
    }

    /// Every head position built so far, sorted.
    pub(crate) fn built(&self) -> Vec<usize> {
        let mut built: Vec<usize> = self.calls.lock().unwrap().concat();
        built.sort_unstable();
        built
    }
}

#[cfg(test)]
impl SeriesSource for RecordingSource {
    fn series(&self, position: live::SlotId, _epoch: u64) -> Option<BuiltSeries> {
        let pos = position.to_raw() as usize;
        self.calls.lock().unwrap().push(vec![pos]);
        Some((std::sync::Arc::clone(&self.series[pos]), 0, 0))
    }

    fn series_batch(
        &self,
        positions: &[live::SlotId],
        _epoch: u64,
        out: &mut [Option<BuiltSeries>],
    ) -> usize {
        self.calls
            .lock()
            .unwrap()
            .push(positions.iter().map(|p| p.to_raw() as usize).collect());
        let mut written = 0;
        for (slot, &position) in out.iter_mut().zip(positions) {
            *slot = Some((
                std::sync::Arc::clone(&self.series[position.to_raw() as usize]),
                0,
                0,
            ));
            written += 1;
        }
        written
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending_series(labels: &[(&str, &str)]) -> PendingSeries {
        PendingSeries {
            reference: 0,
            aliases: None,
            zero_alias: false,
            deleted: false,
            last_exemplar_timestamp: None,
            labels: labels
                .iter()
                .map(|&(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
            label_hash: 0,
            chunks: Vec::new(),
            in_order: Vec::new(),
            in_order_chunks: Vec::new(),
            scalar_chunk: None,
            scalar_charged: 0,
            scalar_last: 0,
            last_in_order: None,
            out_of_order: Vec::new(),
            ooo_chunk_start: 0,
            ooo_compacted: 0,
            out_of_order_chunks: Vec::new(),
            tombstones: Vec::new(),
            tombstones_canonical: true,
            snapshot_head: None,
            from_snapshot: false,
            restored_state: None,
            persisted_max: None,
            metadata: None,
            histogram_seed: None,
            histogram_reset_header: None,
            truncated_to: i64::MIN,
        }
    }

    #[test]
    fn label_index_forgets_a_collision_when_the_set_regains_its_hash() {
        let series = [pending_series(&[("a", "1")]), pending_series(&[("b", "2")])];
        let mut index = LabelIndex::default();
        index.insert(0, &series);
        // Let the first set take the second one's hash, as a collision would.
        let hash = index.hash_labels(&series[1].labels);
        index.hashed.insert(hash, 0);
        index.insert(1, &series);
        assert_eq!(index.colliding.len(), 1);
        // Borrowed lookup finds both the hashed entry and the colliding fallback,
        // and misses an absent set even while `colliding` is non-empty.
        assert_eq!(
            index.get_borrowed(1, [("a", "1")].into_iter(), &series),
            Some(0)
        );
        assert_eq!(
            index.get_borrowed(1, [("b", "2")].into_iter(), &series),
            Some(1)
        );
        assert_eq!(
            index.get_borrowed(1, [("c", "3")].into_iter(), &series),
            None
        );
        // The colliding set goes, and the second set is inserted again.
        index.hashed.remove(&hash);
        index.insert(1, &series);
        assert_eq!(index.get(&series[1].labels, &series), Some(1));
        index.remove(&series[1].labels, &series);
        assert_eq!(index.get(&series[1].labels, &series), None);
        assert_eq!(index.len(), 1);
    }

    fn bare_series(reference: u64) -> std::sync::Arc<HeadSeries> {
        std::sync::Arc::new(HeadSeries {
            reference,
            labels: vec![("i".to_owned(), format!("{reference:04}"))].into(),
            chunks: Vec::new(),
            samples: Vec::new(),
            in_order_chunks: Vec::new(),
            out_of_order: Vec::new(),
            out_of_order_chunks: Vec::new(),
            out_of_order_active_start: 0,
            tombstones: Default::default(),
            open_snapshot_chunk: false,
            restored_state: None,
        })
    }

    #[test]
    fn lazy_reads_build_only_the_series_they_read() {
        let (set, source) = RecordingSource::lazy((0..600).map(bare_series).collect());
        // Adjacent reads, as a selective query that matches neighbours.
        assert_eq!(set[0].reference, 0);
        assert_eq!(set[1].reference, 1);
        assert_eq!(set[1].reference, 1);
        assert_eq!(source.built(), [0, 1]);

        // A prefetch builds exactly the unbuilt positions it is given, a
        // batch per source call, across cell chunks.
        let positions: Vec<usize> = [1, 3, 7, 255, 256, 300]
            .into_iter()
            .chain(400..440)
            .collect();
        source.calls.lock().unwrap().clear();
        set.prefetch(&positions);
        let calls = source.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), positions.len().div_ceil(LAZY_BATCH));
        let mut expected: Vec<usize> = positions[1..].to_vec();
        expected.sort_unstable();
        assert_eq!(source.built(), expected);
        for &position in &positions {
            assert_eq!(set[position].reference, position as u64);
        }
        // Reading or prefetching them again builds nothing.
        set.prefetch(&positions);
        assert_eq!(source.calls.lock().unwrap().len(), calls.len());
    }

    #[test]
    fn recovery_releases_tentative_accounting_and_preserves_io_errors() -> Result<()> {
        use std::io::BufRead;
        struct Directory(PathBuf);
        impl Drop for Directory {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = Directory(std::env::temp_dir().join(format!(
            "tsdb-recovery-workspace-{}-{nonce}",
            std::process::id()
        )));
        fs::create_dir_all(dir.0.join("chunks_head"))?;
        let decoder = ruzstd::decoding::StreamingDecoder::new(
            &include_bytes!("../../../testdata/tsdb/head-recovery.jsonl.zst")[..],
        )
        .unwrap();
        let case = BufReader::new(decoder)
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(&line.unwrap()).unwrap())
            .find(|c| c["name"] == "crc-middle-ooo-false-wal-true-block-false")
            .unwrap();
        for (name, value) in case["files"].as_object().unwrap() {
            if name.starts_with("chunks_head/") {
                let bytes = value
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                fs::write(dir.0.join(name), bytes)?;
            }
        }
        let files = head_files(&dir.0)?;
        let options = ReplayOptions::read_only();
        let mut recovered_workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 1234,
        };
        let recovered = read_head_chunks(&files, i64::MIN, &mut recovered_workspace)?;
        let mut prefix_workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 1234,
        };
        let prefix = read_head_chunks(&files[..1], i64::MIN, &mut prefix_workspace)?;
        assert_eq!(recovered.discarded_files, 2);
        assert_eq!(recovered_workspace.used, prefix_workspace.used);
        assert_eq!(recovered.last_reference, prefix.last_reference);
        assert_eq!(recovered.chunks.len(), prefix.chunks.len());
        for (id, chunks) in &recovered.chunks {
            let expected = &prefix.chunks[id];
            assert_eq!(chunks.len(), expected.len());
            for (a, b) in chunks.iter().zip(expected) {
                assert_eq!(a.reference, b.reference);
                assert_eq!(a.chunk.data, b.chunk.data);
            }
        }
        // A failed file open must remain an I/O error, even after a healthy prefix.
        fs::remove_file(&files[1].1)?;
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        assert!(
            matches!((read_head_chunks(&files,i64::MIN,&mut workspace)).as_ref().map_err(|e| e.kind()),Err(ErrorKind::Io(error)) if error.kind()==std::io::ErrorKind::NotFound)
        );
        Ok(())
    }

    #[test]
    fn reconstructed_scalar_chunk_bounds_match_go_head_metadata() -> Result<()> {
        #[derive(serde::Deserialize)]
        struct Case {
            encoding: u8,
            target: u16,
            range: i64,
            series: Vec<Series>,
        }
        #[derive(serde::Deserialize)]
        struct Series {
            name: String,
            chunks: Vec<Chunk>,
        }
        #[derive(serde::Deserialize, Debug, PartialEq)]
        struct Chunk {
            min: i64,
            max: i64,
            count: usize,
        }
        let cases: Vec<Case> = serde_json::from_str(&crate::test_zst::text(include_bytes!(
            "../../../testdata/tsdb/scalar-replay/expected.json.zst"
        )))?;
        let root =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/scalar-replay/input");
        let store = Store::from_blocks(Vec::new())?;
        for case in cases {
            let options = ReplayOptions {
                samples_per_chunk: case.target,
                chunk_range_ms: case.range,
                float_chunk_encoding: if case.encoding == 1 {
                    FloatChunkEncoding::Xor
                } else {
                    FloatChunkEncoding::Xor2
                },
                ..Default::default()
            };
            let head = HeadSnapshot::open(&root, &store, &options)?;
            for expected in case.series {
                let series = head
                    .series
                    .iter()
                    .find(|s| {
                        s.labels
                            .iter()
                            .any(|(name, value)| name == "__name__" && *value == expected.name)
                    })
                    .unwrap();
                let actual = series
                    .in_order_chunks
                    .iter()
                    .map(|chunk| Chunk {
                        min: chunk.bounds(&series.samples).0,
                        max: chunk.bounds(&series.samples).1,
                        count: chunk.sample_count(),
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    actual, expected.chunks,
                    "{} encoding={} target={} range={}",
                    expected.name, case.encoding, case.target, case.range
                );
            }
        }
        Ok(())
    }
    use crate::{WalMmapMarker, WalTombstone};

    #[test]
    fn invalid_scalar_chunk_settings_fail_before_directory_reads() -> Result<()> {
        let store = Store::from_blocks(Vec::new())?;
        for (samples_per_chunk, chunk_range_ms) in [(0, 1), (120, 0), (120, -1)] {
            let options = ReplayOptions {
                samples_per_chunk,
                chunk_range_ms,
                ..Default::default()
            };
            assert!(matches!(
                (HeadSnapshot::open(Path::new("missing-input"), &store, &options))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData(
                    "in-order chunk settings must be positive"
                ))
            ));
        }
        Ok(())
    }

    fn replay(options: &ReplayOptions, cutoff: i64) -> Replay<'_> {
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(options),
            used: 0,
        };
        let exemplars = crate::exemplar::ExemplarReplay::new(&mut workspace).unwrap();
        Replay {
            workspace,
            exemplars,
            stats: ReplayStats {
                min_valid_time: cutoff,
                ..Default::default()
            },
            references: RefIndex::default(),
            last_series_id: 0,
            labels: LabelIndex::default(),
            series: Vec::new(),
            unattached_chunks: BTreeMap::new(),
            last_chunk_reference: 100,
            time_range: None,
            out_of_order_time_range: None,
            orphan_tombstones: BTreeMap::new(),
            wal_expiries: HashMap::with_hasher(U64BuildHasher),
            wbl_unknown_reference: 0,
        }
    }

    fn definition(reference: u64) -> WalSeries {
        WalSeries {
            reference,
            labels: vec![
                ("__name__".into(), "metric".into()),
                ("job".into(), "api".into()),
            ],
        }
    }

    fn scalar(reference: u64, timestamp: i64, value: f64) -> WalSample {
        WalSample {
            reference,
            sample: Sample {
                timestamp,
                start_timestamp: Some(-10),
                value: SampleValue::Float(value),
            },
        }
    }

    fn disk(reference: u64, min_time: i64, max_time: i64, out_of_order: bool) -> DiskChunk {
        DiskChunk {
            reference,
            out_of_order,
            order_rank: 0,
            chunk: HeadChunk {
                out_of_order,
                encoding: 1,
                data: vec![0, 0].into(),
                min_time,
                max_time,
                min_valid_time: i64::MIN,
            },
        }
    }

    #[test]
    fn dropped_disk_chunks_release_head_bytes() -> Result<()> {
        let options = ReplayOptions::default();
        // A full-range tombstone drops the series and its chunks.
        let mut deleted = replay(&options, i64::MIN);
        deleted
            .unattached_chunks
            .insert(1, vec![disk(10, 1, 5, false), disk(11, 6, 9, false)]);
        deleted.series(definition(1))?;
        let before = deleted.workspace.used;
        deleted.record(
            WalRecord::Tombstones(vec![crate::WalTombstone {
                reference: 1,
                min_time: i64::MIN,
                max_time: i64::MAX,
            }]),
            false,
        )?;
        assert_eq!(deleted.workspace.used, before - 4);
        // A persisted chunk of a new reference replaces an overlapping one.
        let mut replaced = replay(&options, i64::MIN);
        replaced
            .unattached_chunks
            .insert(1, vec![disk(10, 1, 5, false)]);
        replaced
            .unattached_chunks
            .insert(2, vec![disk(11, 3, 8, false)]);
        replaced.series(definition(1))?;
        let before = replaced.workspace.used;
        replaced.series(definition(2))?;
        assert_eq!(replaced.series[0].chunks.len(), 1);
        // The new reference costs 64 bytes plus the first alias list allocation;
        // the replaced payload is released.
        let alias_charge = size_of::<Vec<u64>>() + 4 * size_of::<u64>();
        assert_eq!(replaced.workspace.used, before + 64 + alias_charge - 2);
        Ok(())
    }

    #[test]
    fn retained_metadata_is_charged_and_replacements_release_it() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.series(definition(1))?;
        let metadata = |help: &str| {
            WalRecord::Metadata(vec![crate::WalMetadata {
                reference: 1,
                metric_type: 1,
                unit: "seconds".into(),
                help: help.into(),
            }])
        };
        let entry = size_of::<(u8, String, String)>() + "seconds".len();
        let start = replay.workspace.used;
        replay.record(metadata("first help"), false)?;
        assert_eq!(replay.workspace.used, start + entry + "first help".len());
        replay.record(metadata("help"), false)?;
        assert_eq!(replay.workspace.used, start + entry + "help".len());
        // Unknown references keep nothing.
        replay.record(
            WalRecord::Metadata(vec![crate::WalMetadata {
                reference: 9,
                metric_type: 1,
                unit: String::new(),
                help: String::new(),
            }]),
            false,
        )?;
        assert_eq!(replay.workspace.used, start + entry + "help".len());
        // A full-range tombstone deletes the series and its metadata.
        replay.record(
            WalRecord::Tombstones(vec![crate::WalTombstone {
                reference: 1,
                min_time: i64::MIN,
                max_time: i64::MAX,
            }]),
            false,
        )?;
        assert!(replay.series[0].metadata.is_none());
        assert_eq!(replay.workspace.used, start);
        Ok(())
    }

    #[test]
    fn budgeted_replay_charges_metadata_strings_once() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("tsdb-rs-metadata-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir)?;
        let mut writer = crate::wal_writer::WalWriter::create(
            &dir,
            0,
            crate::DEFAULT_WAL_SEGMENT_SIZE,
            crate::WalCompression::None,
        )?;
        writer.log(&[
            crate::wal_encode::series(&[definition(1)]),
            crate::wal_encode::metadata(&[crate::WalMetadata {
                reference: 1,
                metric_type: 1,
                unit: String::new(),
                help: "h".repeat(128 * 1024),
            }]),
        ])?;
        writer.close()?;
        drop(writer);
        // Room for the help string once, not for the record and the series both.
        let options = ReplayOptions {
            max_head_bytes: Some(192 * 1024),
            ..Default::default()
        };
        let mut replay = replay(&options, i64::MIN);
        let replayed = replay.stream_budgeted(
            crate::WalSegmentsReader::open(dir.clone())?,
            Stream::Wal,
            i64::MIN,
            0,
        );
        let _ = fs::remove_dir_all(&dir);
        assert!(replayed.is_ok());
        let metadata = metadata_bytes(replay.series[0].metadata.as_ref().unwrap())?;
        assert!(metadata > 128 * 1024);
        // Finishing a series drops its metadata and releases the charge.
        let before = replay.workspace.used;
        let series = replay.series.pop().unwrap();
        finish_series(series, &mut replay.workspace, i64::MIN, i64::MAX, i64::MAX)?;
        assert_eq!(replay.workspace.used, before - metadata);
        Ok(())
    }

    #[test]
    fn repeated_series_definition_resets_tail_and_preserves_disk_chunks() -> Result<()> {
        let options = ReplayOptions {
            out_of_order_cap_max: 1,
            ..Default::default()
        };
        let mut replay = replay(&options, i64::MIN);
        replay
            .unattached_chunks
            .insert(1, vec![disk(10, 1, 5, false)]);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 6, 6.0), false)?;
        replay.sample(scalar(1, -10, 1.0), true)?;
        replay.sample(scalar(1, -5, 2.0), true)?;
        replay.series(definition(1))?;
        replay.sample(scalar(1, 7, 7.0), false)?;
        let head = replay.finish()?;
        assert_eq!(head.series[0].chunks.len(), 1);
        assert!(head.series[0].out_of_order_chunks.is_empty());
        assert_eq!(
            head.series[0]
                .in_order_chunks
                .iter()
                .map(ReplayedChunk::sample_count)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(
            head.series[0]
                .in_order_samples()
                .iter()
                .map(|sample| sample.timestamp)
                .collect::<Vec<_>>(),
            [7]
        );
        Ok(())
    }

    #[test]
    fn aliases_share_new_generation_and_incoming_overlapping_chunks_win() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay
            .unattached_chunks
            .insert(1, vec![disk(10, 0, 5, false), disk(20, 6, 10, false)]);
        replay
            .unattached_chunks
            .insert(2, vec![disk(30, 6, 15, false)]);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 16, 1.0), false)?;
        replay.series(definition(2))?;
        replay.sample(scalar(1, 17, 2.0), false)?;
        replay.sample(scalar(2, 18, 3.0), false)?;
        let head = replay.finish()?;
        assert_eq!(head.series.len(), 1);
        assert_eq!(
            head.series[0]
                .chunks
                .iter()
                .map(|chunk| (chunk.min_time, chunk.max_time))
                .collect::<Vec<_>>(),
            [(0, 5), (6, 15)]
        );
        assert_eq!(
            head.series[0]
                .in_order_samples()
                .iter()
                .map(|sample| sample.timestamp)
                .collect::<Vec<_>>(),
            [17, 18]
        );
        Ok(())
    }

    #[test]
    fn full_series_deletion_allows_fresh_labels_without_inheriting_tombstones() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 1, 1.0), false)?;
        replay.record(
            WalRecord::Tombstones(vec![WalTombstone {
                reference: 1,
                min_time: i64::MIN,
                max_time: i64::MAX,
            }]),
            false,
        )?;
        replay.series(definition(2))?;
        replay.sample(scalar(1, 2, 2.0), false)?;
        replay.sample(scalar(2, 3, 3.0), false)?;
        let head = replay.finish()?;
        assert_eq!(head.series.len(), 1);
        assert_eq!(head.series[0].in_order_samples().len(), 1);
        assert_eq!(head.series[0].in_order_samples()[0].timestamp, 3);
        assert!(head.series[0].tombstones.is_empty());
        assert_eq!(head.stats.unknown_series_samples, 1);
        Ok(())
    }

    #[test]
    fn full_series_deletion_removes_primary_and_aliases_without_touching_rebound_refs() -> Result<()>
    {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        let other = |reference| WalSeries {
            reference,
            labels: vec![("__name__".into(), "other".into())],
        };
        // Primary ref 1, dense alias 2, sparse alias 1_000_000, and ref 0 alias.
        replay.series(definition(1))?;
        replay.series(definition(2))?;
        replay.series(definition(1_000_000))?;
        assert!(replay.references.sparse.contains_key(&1_000_000));
        replay.series(definition(0))?;
        // Second series rebinds ref 0 to itself; deleting the first must keep it.
        replay.series(other(3))?;
        replay.series(other(0))?;
        replay.sample(scalar(1, 1, 1.0), false)?;
        replay.sample(scalar(3, 1, 10.0), false)?;
        // Delete via the sparse alias; primary and every alias of series 0 must go.
        replay.record(
            WalRecord::Tombstones(vec![WalTombstone {
                reference: 1_000_000,
                min_time: i64::MIN,
                max_time: i64::MAX,
            }]),
            false,
        )?;
        assert_eq!(replay.references.get(&1), None);
        assert_eq!(replay.references.get(&2), None);
        assert_eq!(replay.references.get(&1_000_000), None);
        assert_eq!(replay.references.get(&3), Some(&1));
        assert_eq!(replay.references.get(&0), Some(&1));
        // Samples to deleted primary/aliases are unknown; rebound ref 0 still reaches `other`.
        replay.sample(scalar(1, 2, 2.0), false)?;
        replay.sample(scalar(2, 3, 3.0), false)?;
        replay.sample(scalar(1_000_000, 4, 4.0), false)?;
        replay.sample(scalar(0, 5, 20.0), false)?;
        let head = replay.finish()?;
        assert_eq!(head.series.len(), 1);
        assert_eq!(head.series[0].reference, 3);
        assert_eq!(
            head.series[0]
                .in_order_samples()
                .iter()
                .map(|sample| sample.timestamp)
                .collect::<Vec<_>>(),
            [1, 5]
        );
        assert_eq!(head.stats.unknown_series_samples, 3);
        Ok(())
    }

    #[test]
    fn reference_index_keeps_sparse_entries_reachable_as_dense_grows() -> Result<()> {
        let options = ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut index = RefIndex::default();
        index.insert(1, 10, &mut workspace)?;
        index.insert(u64::MAX, 11, &mut workspace)?;
        // Beyond the initial dense allowance, so stored sparsely.
        index.insert(200_000, 12, &mut workspace)?;
        assert_eq!(index.get(&1), Some(&10));
        assert_eq!(index.get(&u64::MAX), Some(&11));
        assert_eq!(index.get(&200_000), Some(&12));
        assert_eq!(index.get(&2), None);
        // Grow the dense array past the sparse reference.
        for reference in 2..200_100 {
            index.insert(reference + 300_000, 0, &mut workspace)?;
        }
        index.insert(250_000, 13, &mut workspace)?;
        assert_eq!(index.get(&200_000), Some(&12));
        assert_eq!(index.get(&250_000), Some(&13));
        // Re-inserting a sparse reference densely replaces the old entry.
        index.insert(200_000, 14, &mut workspace)?;
        assert_eq!(index.get(&200_000), Some(&14));
        assert!(!index.remove_for(200_000, 999));
        assert!(index.remove_for(200_000, 14));
        assert!(!index.remove_for(u64::MAX, 999));
        assert!(index.remove_for(u64::MAX, 11));
        assert_eq!(index.get(&200_000), None);
        assert_eq!(index.get(&u64::MAX), None);
        assert_eq!(index.get(&1), Some(&10));
        Ok(())
    }

    #[test]
    fn reference_index_charges_dense_growth_before_allocating() -> Result<()> {
        // One reference near ALLOWANCE would allocate 512 KiB in `dense`.
        let tight = ReplayOptions {
            max_head_bytes: Some(64 * 1024),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&tight),
            used: 0,
        };
        let mut index = RefIndex::default();
        assert!(matches!(
            index
                .insert(65_535, 0, &mut workspace)
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "head bytes",
                limit: 65_536,
            })
        ));
        assert_eq!(index.dense.capacity(), 0);
        assert_eq!(workspace.used, 0);

        let room = ReplayOptions {
            max_head_bytes: Some(1 << 20),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&room),
            used: 0,
        };
        index.insert(65_535, 0, &mut workspace)?;
        assert_eq!(workspace.used, 65_536 * size_of::<usize>());
        assert_eq!(index.charged, workspace.used);
        let before_sparse = workspace.used;
        index.insert(u64::MAX, 1, &mut workspace)?;
        assert!(workspace.used > before_sparse);
        assert_eq!(index.charged, workspace.used);
        Ok(())
    }

    #[test]
    fn failed_reference_insert_leaves_series_and_labels_consistent() -> Result<()> {
        // Enough room for labels and series slots, not for a 512 KiB dense array.
        let options = ReplayOptions {
            max_head_bytes: Some(64 * 1024),
            ..Default::default()
        };
        let mut replay = replay(&options, i64::MIN);
        assert!(matches!(
            replay
                .series(WalSeries {
                    reference: 65_535,
                    labels: vec![("__name__".into(), "high".into())],
                })
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "head bytes",
                ..
            })
        ));
        assert!(replay.series.is_empty());
        assert_eq!(replay.labels.len(), 0);
        // Only the pre-reserved `series` Vec capacity (4 slots) stays charged.
        assert_eq!(
            replay.workspace.used,
            replay.series.capacity() * size_of::<PendingSeries>()
        );
        // Subsequent series creation with different labels succeeds cleanly.
        replay.series(WalSeries {
            reference: 1,
            labels: vec![("__name__".into(), "low".into())],
        })?;
        assert_eq!(replay.series.len(), 1);
        assert_eq!(replay.labels.len(), 1);
        Ok(())
    }

    #[test]
    fn renumbered_reference_index_follows_live_references() -> Result<()> {
        let options = ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut index = RefIndex::default();
        // A long-lived series, an alias of it, then 300,000 churned ones.
        index.insert(1, 0, &mut workspace)?;
        index.insert(u64::MAX, 0, &mut workspace)?;
        for reference in 2..300_002 {
            index.insert(reference, reference as usize - 1, &mut workspace)?;
        }
        // Keep position 0 and the newest 100 series, renumbered after it.
        let mut map = vec![RefIndex::EMPTY; 300_001];
        map[0] = 0;
        for (new, old) in (300_001 - 100..300_001).enumerate() {
            map[old] = new + 1;
        }
        index.renumber(&map, &mut workspace);
        assert!(index.footprint() <= 102 * 4 + RefIndex::ALLOWANCE + 2);
        assert_eq!(index.get(&1), Some(&0));
        assert_eq!(index.get(&u64::MAX), Some(&0));
        assert_eq!(index.get(&2), None);
        assert_eq!(index.get(&299_901), None);
        assert_eq!(index.get(&299_902), Some(&1));
        assert_eq!(index.get(&300_001), Some(&100));
        // Every live entry is visited at its reference.
        let mut visited = Vec::new();
        index.for_each(|reference, target| visited.push((reference, target)));
        visited.sort_unstable();
        let mut expected: Vec<(u64, usize)> = (299_902..300_002)
            .map(|reference| (reference, reference as usize - 299_901))
            .collect();
        expected.extend([(1, 0), (u64::MAX, 0)]);
        expected.sort_unstable();
        assert_eq!(visited, expected);
        // New references keep the dense path.
        index.insert(300_002, 101, &mut workspace)?;
        assert_eq!(index.get(&300_002), Some(&101));
        assert!(
            index
                .offset(300_002)
                .is_some_and(|offset| offset < index.dense.len())
        );
        assert!(index.remove_for(1, 0));
        assert!(index.remove_for(u64::MAX, 0));
        assert_eq!(index.get(&1), None);
        assert_eq!(index.get(&u64::MAX), None);
        assert_eq!(index.get(&300_001), Some(&100));
        // Two equal clusters far apart: the newer one, where new series
        // land, stays dense.
        let mut index = RefIndex::default();
        for reference in (10..20).chain(1_000_000..1_000_010) {
            index.insert(reference, index.len, &mut workspace)?;
        }
        index.renumber(&(0..20).collect::<Vec<_>>(), &mut workspace);
        assert_eq!(index.get(&15), Some(&5));
        assert_eq!(index.get(&1_000_005), Some(&15));
        assert!(
            index
                .offset(1_000_005)
                .is_some_and(|offset| offset < index.dense.len())
        );
        assert!(index.offset(15).is_none());
        Ok(())
    }

    #[test]
    fn reference_index_renumber_in_place_and_dense_split_paths() -> Result<()> {
        let options = ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        // Dense-only in-place path: shift base and reuse capacity without allocating.
        let mut index = RefIndex::default();
        for reference in 1..=1_000u64 {
            index.insert(reference, reference as usize - 1, &mut workspace)?;
        }
        let mut map = vec![RefIndex::EMPTY; 1_000];
        for (new, old) in (200..900).enumerate() {
            map[old] = new;
        }
        let (old_dense, old_sparse) = index.renumber(&map, &mut workspace);
        assert!(old_dense.is_empty());
        assert!(old_sparse.is_empty());
        assert_eq!(index.base, 201);
        assert_eq!(index.dense.len(), 700);
        assert_eq!(index.get(&200), None);
        assert_eq!(index.get(&201), Some(&0));
        assert_eq!(index.get(&900), Some(&699));
        assert_eq!(index.get(&901), None);

        // Dense-only split path (`sparse` empty, surviving span exceeds `limit`):
        // must not double-index `map` when moving out of `self.dense`.
        let mut split = RefIndex::default();
        for reference in 1..=300_000u64 {
            split.insert(reference, reference as usize - 1, &mut workspace)?;
        }
        assert!(split.sparse.is_empty());
        let mut split_map = vec![RefIndex::EMPTY; 300_000];
        split_map[0] = 7;
        split_map[299_999] = 11;
        let (old_dense, _) = split.renumber(&split_map, &mut workspace);
        assert!(!old_dense.is_empty());
        assert_eq!(split.get(&1), Some(&7));
        assert_eq!(split.get(&300_000), Some(&11));
        assert_eq!(split.get(&2), None);
        assert!(split.footprint() <= 2 * 4 + RefIndex::ALLOWANCE + 2);

        // Emptying a huge dense index resets base/len and returns the old buffer.
        let empty_map = vec![RefIndex::EMPTY; 300_000];
        let mut collapse = RefIndex::default();
        for reference in 1..=200_000u64 {
            collapse.insert(reference, reference as usize - 1, &mut workspace)?;
        }
        let (old_dense, _) = collapse.renumber(&empty_map, &mut workspace);
        assert!(!old_dense.is_empty());
        assert_eq!(collapse.len, 0);
        assert_eq!(collapse.base, 0);
        assert!(collapse.dense.is_empty());
        Ok(())
    }

    fn stones(stones: &[(u64, i64, i64)]) -> WalRecord {
        WalRecord::Tombstones(
            stones
                .iter()
                .map(|&(reference, min_time, max_time)| WalTombstone {
                    reference,
                    min_time,
                    max_time,
                })
                .collect(),
        )
    }

    #[test]
    fn reversed_tombstones_follow_go_filters_and_insertion_order() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, 2);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 2, 1.0), false)?;
        // Unknown and pre-cutoff reversed intervals are skipped, not rejected.
        replay.record(
            stones(&[(9, 5, 3), (1, 7, 1), (1, 20, 21), (1, 5, 3)]),
            false,
        )?;
        assert_eq!(replay.last_series_id, 9);
        let head = replay.finish()?;
        assert_eq!(
            head.series[0].tombstones.as_slice(),
            &[RangeInclusive::new(5, 3), 20..=21]
        );
        Ok(())
    }

    #[test]
    fn startup_truncation_keeps_go_suffix_for_unsorted_intervals() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.series(definition(1))?;
        for timestamp in [15, 18, 22] {
            replay.sample(scalar(1, timestamp, 1.0), false)?;
        }
        // Insertion yields [10,20], [25,1]. Go scans back from the end, stops
        // at [25,1] because it ends before 15, and drops [10,20] as well.
        replay.record(stones(&[(1, 10, 20), (1, 25, 1)]), false)?;
        let head = replay.finish()?;
        assert!(head.series[0].tombstones.is_empty());
        Ok(())
    }

    #[test]
    fn cutoff_is_inclusive_and_does_not_discard_ooo_samples() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, 100);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 99, 1.0), false)?;
        replay.sample(scalar(1, 100, 2.0), false)?;
        replay.sample(scalar(1, 98, 3.0), true)?;
        replay.sample(scalar(999, 97, 4.0), false)?;
        replay.sample(scalar(999, 101, 5.0), false)?;
        let head = replay.finish()?;
        assert_eq!(
            {
                let mut times: Vec<_> = head.series[0]
                    .in_order_samples()
                    .iter()
                    .chain(&head.series[0].out_of_order)
                    .map(|sample| sample.timestamp)
                    .collect();
                times.sort_unstable();
                times
            },
            [98, 100]
        );
        assert_eq!(head.stats.samples_before_cutoff, 2);
        assert_eq!(head.stats.unknown_series_samples, 1);
        Ok(())
    }

    #[test]
    fn chunk_maximum_skips_wal_inclusively_but_not_wbl() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay
            .unattached_chunks
            .insert(1, vec![disk(10, 1, 5, false)]);
        replay.series(definition(1))?;
        for time in [4, 5, 6] {
            replay.sample(scalar(1, time, time as f64), false)?;
        }
        replay.sample(scalar(1, 4, -4.0), true)?;
        let head = replay.finish()?;
        assert_eq!(head.stats.samples_in_chunks, 2);
        assert_eq!(
            {
                let mut times: Vec<_> = head.series[0]
                    .in_order_samples()
                    .iter()
                    .chain(&head.series[0].out_of_order)
                    .map(|sample| sample.timestamp)
                    .collect();
                times.sort_unstable();
                times
            },
            [4, 6]
        );
        Ok(())
    }

    #[test]
    fn wbl_marker_clears_only_ooo_tail_and_only_if_persisted() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay
            .unattached_chunks
            .insert(1, vec![disk(100, 1, 2, true)]);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 10, 10.0), false)?;
        replay.sample(scalar(1, -5, 1.0), true)?;
        replay.record(
            WalRecord::MmapMarkers(vec![WalMmapMarker {
                reference: 1,
                chunk_reference: 101,
            }]),
            true,
        )?;
        assert_eq!(replay.series[0].out_of_order.len(), 1);
        replay.record(
            WalRecord::MmapMarkers(vec![WalMmapMarker {
                reference: 1,
                chunk_reference: 100,
            }]),
            true,
        )?;
        replay.sample(scalar(1, 3, 3.0), true)?;
        let head = replay.finish()?;
        assert_eq!(head.out_of_order_time_range, Some(-5..=3));
        assert_eq!(
            {
                let mut times: Vec<_> = head.series[0]
                    .in_order_samples()
                    .iter()
                    .chain(&head.series[0].out_of_order)
                    .map(|sample| sample.timestamp)
                    .collect();
                times.sort_unstable();
                times
            },
            [3, 10]
        );
        assert_eq!(head.series[0].chunks.len(), 1);
        Ok(())
    }

    #[test]
    fn wbl_ignores_series_and_tombstones() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 10, 10.0), false)?;
        replay.record(WalRecord::Series(vec![definition(1)]), true)?;
        replay.record(
            WalRecord::Tombstones(vec![WalTombstone {
                reference: 1,
                min_time: i64::MIN,
                max_time: i64::MAX,
            }]),
            true,
        )?;
        let head = replay.finish()?;
        assert_eq!(head.series.len(), 1);
        assert_eq!(head.series[0].in_order_samples()[0].timestamp, 10);
        assert_eq!(head.stats.unknown_records, 2);
        Ok(())
    }

    #[test]
    fn wbl_marker_clears_tail_without_own_persisted_chunks() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.last_chunk_reference = 100;
        replay.series(definition(1))?;
        replay.sample(scalar(1, 1, 1.0), true)?;
        replay.record(
            WalRecord::MmapMarkers(vec![WalMmapMarker {
                reference: 1,
                chunk_reference: 100,
            }]),
            true,
        )?;
        replay.sample(scalar(1, 2, 2.0), true)?;
        let head = replay.finish()?;
        assert_eq!(head.series[0].out_of_order.len(), 1);
        assert_eq!(head.series[0].out_of_order[0].timestamp, 2);
        Ok(())
    }

    #[test]
    fn duplicate_tail_timestamps_keep_first_write_within_each_stream() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.series(definition(1))?;
        replay.sample(scalar(1, 10, 10.0), false)?;
        replay.sample(scalar(1, 10, 100.0), false)?;
        replay.sample(scalar(1, 9, 90.0), false)?;
        for (time, value) in [(5, 5.0), (5, 50.0), (10, 1000.0)] {
            replay.sample(scalar(1, time, value), true)?;
        }
        let head = replay.finish()?;
        assert_eq!(head.stats.non_increasing_wal_samples, 2);
        let actual: Vec<_> = head.series[0]
            .in_order_samples()
            .iter()
            .map(|sample| (sample.timestamp, sample.to_sample().value))
            .collect();
        assert_eq!(actual, [(10, SampleValue::Float(10.0))]);
        assert_eq!(
            head.series[0]
                .out_of_order
                .iter()
                .map(|s| (s.timestamp, s.to_sample().value))
                .collect::<Vec<_>>(),
            [
                (5, SampleValue::Float(5.0)),
                (10, SampleValue::Float(1000.0))
            ]
        );
        Ok(())
    }

    #[test]
    fn invalid_or_reassigned_series_labels_are_errors() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.series(definition(1))?;
        for labels in [
            vec![("".into(), "v".into())],
            vec![("a".into(), "1".into()), ("a".into(), "2".into())],
            vec![("new".into(), "value".into())],
        ] {
            assert!(matches!(
                (replay.series(WalSeries {
                    reference: 1,
                    labels
                }))
                .as_ref()
                .map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn replay_limits_and_cancellation_fail_before_retaining_series() {
        let options = ReplayOptions {
            max_head_bytes: Some(0),
            ..Default::default()
        };
        let mut bounded = replay(&options, i64::MIN);
        assert!(matches!(
            (bounded.series(definition(1)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "head bytes",
                limit: 0
            })
        ));
        assert!(bounded.series.is_empty());
        let options = ReplayOptions::default();
        options.cancellation.cancel();
        assert!(matches!(
            (replay(&options, i64::MIN).series(definition(1)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        let options = ReplayOptions {
            deadline: Some(Instant::now()),
            ..Default::default()
        };
        assert!(matches!(
            (replay(&options, i64::MIN).workspace.check())
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::DeadlineExceeded)
        ));
    }

    #[test]
    fn unknown_records_are_counted_and_ancillary_records_do_not_create_series() -> Result<()> {
        let options = ReplayOptions::default();
        let mut replay = replay(&options, i64::MIN);
        replay.record(WalRecord::Unknown { kind: 200 }, false)?;
        replay.record(
            WalRecord::Metadata(vec![crate::WalMetadata {
                reference: 1,
                metric_type: 1,
                unit: "s".into(),
                help: "duration".into(),
            }]),
            false,
        )?;
        replay.record(
            WalRecord::Exemplars(vec![crate::WalExemplar {
                reference: 1,
                timestamp: 1,
                value: 1.0,
                labels: vec![],
            }]),
            false,
        )?;
        let head = replay.finish()?;
        assert!(head.series.is_empty());
        assert_eq!(
            (
                head.stats.unknown_records,
                head.stats.metadata,
                head.stats.exemplars
            ),
            (1, 1, 1)
        );
        Ok(())
    }
    #[test]
    fn scalar_staleness_recovers_persisted_type_and_ignores_ooo() -> Result<()> {
        for encoding in 1..=6 {
            // XOR2 keeps the scalar marker's start timestamp; XOR drops it.
            let options = ReplayOptions {
                float_chunk_encoding: FloatChunkEncoding::Xor2,
                ..ReplayOptions::default()
            };
            let mut replay = replay(&options, i64::MIN);
            let mut chunk = disk(10, 1, 5, false);
            chunk.chunk.encoding = encoding;
            let mut ooo = disk(20, 1, 100, true);
            ooo.chunk.encoding = if matches!(encoding, 2 | 5) { 3 } else { 2 };
            replay.unattached_chunks.insert(1, vec![chunk, ooo]);
            replay.series(definition(1))?;
            let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
            for t in [6, 7] {
                let mut marker = scalar(1, t, stale);
                marker.sample.start_timestamp = Some(-10);
                replay.sample(marker, false)?;
                let output = replay.series[0].last_in_order_sample().unwrap().to_sample();
                assert!(output.value.is_stale());
                assert_eq!(output.start_timestamp, Some(-10));
                assert!(match encoding {
                    2 | 5 =>
                        matches!(output.value, SampleValue::Histogram(h) if h.count == 0 && h.positive_buckets.is_empty()),
                    3 | 6 =>
                        matches!(output.value, SampleValue::FloatHistogram(h) if h.count == 0.0 && h.positive_buckets.is_empty()),
                    _ => matches!(output.value, SampleValue::Float(_)),
                });
            }
            replay.sample(scalar(1, 8, 42.0), false)?;
            replay.sample(scalar(1, 9, stale), false)?;
            assert!(matches!(
                replay.series[0].last_in_order_sample().unwrap().value,
                HeadValue::Float(_)
            ));
            replay.sample(scalar(1, 3, stale), true)?;
            assert!(matches!(
                replay.series[0].out_of_order.last().unwrap().value,
                HeadValue::Float(_)
            ));
        }
        Ok(())
    }

    // Duplicate checks read the cached newest value instead of decoding the
    // open scalar chunk: it must be the value the chunk decodes to, staleness
    // markers and new chunks included.
    #[test]
    fn cached_scalar_value_matches_the_open_chunk() -> Result<()> {
        let stale = f64::from_bits(crate::histogram_common::STALE_NAN);
        let values = [1.0, 1.0, 2.5, stale, -0.0, stale, f64::NAN, 0.0];
        for float_chunk_encoding in [FloatChunkEncoding::Xor, FloatChunkEncoding::Xor2] {
            let options = ReplayOptions {
                float_chunk_encoding,
                ..ReplayOptions::default()
            };
            let mut replay = replay(&options, i64::MIN);
            replay.series(definition(1))?;
            // Past 120 samples, so chunks are cut on the way.
            for t in 0..300 {
                let value = values[t as usize % values.len()];
                replay.sample(scalar(1, t, value), false)?;
                let series = &replay.series[0];
                assert!(series.scalar_chunk.is_some());
                let decoded = match series.last_in_order_sample().unwrap().value {
                    HeadValue::Float(value) => value,
                    _ => panic!("float sample"),
                };
                assert_eq!(
                    series.scalar_last,
                    decoded.to_bits(),
                    "{float_chunk_encoding:?} at {t}"
                );
            }
        }
        Ok(())
    }
}
