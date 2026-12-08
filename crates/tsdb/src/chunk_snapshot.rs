//! Loading and writing of Go `chunk_snapshot.N.M` directories.
//!
//! Adapted from Prometheus `tsdb/head_wal.go` and `tsdb/head.go` (Apache-2.0).
//! Go writes these snapshots on shutdown with
//! `Options.EnableMemorySnapshotOnShutdown` and loads the newest one in
//! `Head.Init`, deleting older snapshots after a new one is renamed in place.
//! Loading only ignores outdated snapshots; a writable `Db` deletes them like
//! Go with [`delete_outdated`].

use crate::ErrorKind;
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::{BufReader, Read},
    ops::RangeInclusive,
    path::{Path, PathBuf},
};

use crate::{
    ChunkSamples, CounterResetHint, Error, Result, SampleValue, WalReader, WalRecord,
    exemplar::ExemplarReplay,
    head::{HeadValue, Workspace},
};

const PREFIX: &[u8] = b"chunk_snapshot.";

/// How Go's startup treated the selected chunk snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChunkSnapshotStatus {
    /// Restored; the WAL was replayed from the snapshot's segment and offset.
    Loaded,
    /// Ignored because its segment is beyond the WAL. A writable `Db` then
    /// deletes every snapshot, like Go.
    Outdated,
    /// Failed to load. Go then resets the head and replays the whole WAL.
    Invalid,
    /// Loaded, then dropped with the whole head because head chunk files were
    /// damaged. Go replays the whole WAL in that case too.
    Discarded,
}

/// Startup observations for the chunk snapshot Go would select.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkSnapshotStats {
    /// Name of the selected directory, or of the non-directory entry that made
    /// selection fail.
    pub name: String,
    /// WAL segment index from the name, or -1 when the name was not parsed.
    pub segment: i64,
    /// Byte offset in that segment from the name, or -1 when not parsed.
    pub offset: i64,
    /// Outcome of loading.
    pub status: ChunkSnapshotStatus,
    /// Restored series records.
    pub series: usize,
    /// Restored head chunks, before startup chunk loading and GC.
    pub head_chunks: usize,
    /// Restored exemplars, including duplicate no-ops.
    pub exemplars: usize,
}

/// A restored in-order head chunk, still owned by Go's appender after startup.
#[derive(Clone, Debug)]
pub(crate) struct SnapshotHead {
    pub encoding: u8,
    pub data: Vec<u8>,
    pub min_time: i64,
    pub max_time: i64,
    /// Last histogram sample: Go's previous appender state for the next chunk cut.
    pub last: Option<HeadValue>,
    /// Workspace bytes charged for `last`.
    pub last_bytes: usize,
    pub gauge: bool,
    /// Go's `sampleState` from the record's last value: stale, histogram.
    pub state: (bool, bool),
}

impl SnapshotHead {
    pub(crate) fn charged_bytes(&self) -> usize {
        self.data.len() + self.last_bytes
    }
}

#[derive(Debug)]
pub(crate) struct SnapshotSeries {
    pub reference: u64,
    pub labels: std::sync::Arc<[(String, String)]>,
    pub head: Option<SnapshotHead>,
    pub last_exemplar_timestamp: Option<i64>,
}

pub(crate) struct Snapshot {
    pub series: Vec<SnapshotSeries>,
    /// Intervals per reference, already merged per record like Go's decoder.
    pub tombstones: BTreeMap<u64, Vec<RangeInclusive<i64>>>,
    /// Restored exemplar storage, taken before WAL exemplars are added.
    pub exemplars: Option<ExemplarReplay>,
    pub last_series_id: u64,
    /// Go's stale-series gauge increments while loading; a later head reset
    /// keeps them.
    pub stale_series: u64,
    /// Workspace bytes charged while loading, released if the snapshot is dropped.
    pub bytes: usize,
    pub stats: ChunkSnapshotStats,
}

pub(crate) enum Startup {
    /// No snapshot; Go then replays exactly as without the option.
    Absent,
    /// Present but neither loaded nor reset.
    Ignored(ChunkSnapshotStats),
    /// Go reset the head and replays the whole WAL; `lastSeriesID` and the
    /// stale-series gauge increments of series loaded before the error survive.
    Failed {
        stats: ChunkSnapshotStats,
        last_series_id: u64,
        stale_series: u64,
    },
    Loaded(Box<Snapshot>),
}

/// Go's `strconv.Atoi`: optional sign, decimal digits, 64-bit range.
fn atoi(text: &[u8]) -> Option<i64> {
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut value: i64 = 0;
    for &digit in digits {
        let digit = i64::from(digit - b'0');
        value = value.checked_mul(10)?;
        value = if negative {
            value.checked_sub(digit)?
        } else {
            value.checked_add(digit)?
        };
    }
    Some(value)
}

enum Candidate {
    None,
    NotDirectory(String),
    Found {
        name: String,
        path: PathBuf,
        segment: i64,
        offset: i64,
    },
}

/// Go's `LastChunkSnapshot`, which scans names in sorted order.
fn latest(root: &Path) -> Result<Candidate> {
    let mut entries = fs::read_dir(root)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_unstable_by_key(|entry| entry.file_name());
    let mut best: Option<(i64, i64, String, PathBuf)> = None;
    for entry in entries {
        let name = entry.file_name();
        let bytes = name.as_encoded_bytes();
        let Some(rest) = bytes.strip_prefix(PREFIX) else {
            continue;
        };
        if !entry.file_type()?.is_dir() {
            return Ok(Candidate::NotDirectory(name.to_string_lossy().into_owned()));
        }
        let mut parts = rest.split(|&byte| byte == b'.');
        let (Some(segment), Some(offset), None) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let (Some(segment), Some(offset)) = (atoi(segment), atoi(offset)) else {
            continue;
        };
        // Go starts from -1, -1, so lower names are never selected.
        let (best_segment, best_offset) = best.as_ref().map_or((-1, -1), |(s, o, ..)| (*s, *o));
        if segment > best_segment || (segment == best_segment && offset > best_offset) {
            best = Some((
                segment,
                offset,
                name.to_string_lossy().into_owned(),
                entry.path(),
            ));
        }
    }
    Ok(match best {
        None => Candidate::None,
        Some((segment, offset, name, path)) => Candidate::Found {
            name,
            path,
            segment,
            offset,
        },
    })
}

/// Go's `Head.Init` with snapshots enabled, for a writable head only: when
/// the last WAL segment `wal_end` is behind the newest snapshot, delete
/// every snapshot with `DeleteChunkSnapshots(dir, MaxInt, MaxInt)`. Like Go,
/// which only logs them, failures are ignored, and nothing is deleted when
/// the newest snapshot cannot be selected.
pub(crate) fn delete_outdated(root: &Path, wal_end: i64) {
    if let Ok(Candidate::Found { segment, .. }) = latest(root)
        && wal_end < segment
    {
        let _ = delete_below(root, i64::MAX, i64::MAX);
    }
}

/// Delete every chunk snapshot and sync `root`, for a writable opening that
/// deletes the head chunk files a snapshot may rely on. Unlike
/// [`delete_outdated`], failures are returned.
pub(crate) fn delete_all(root: &Path) -> Result<()> {
    delete_below(root, i64::MAX, i64::MAX)?;
    crate::head::live::sync_dir(root)
}

/// Go's `DeleteChunkSnapshots`: remove every snapshot named below
/// `max_segment` and `max_offset`, and report the failures after trying all.
fn delete_below(root: &Path, max_segment: i64, max_offset: i64) -> Result<()> {
    let mut failure = None;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(rest) = name.as_encoded_bytes().strip_prefix(PREFIX) else {
            continue;
        };
        let mut parts = rest.split(|&byte| byte == b'.');
        let (Some(segment), Some(offset), None) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let (Some(segment), Some(offset)) = (atoi(segment), atoi(offset)) else {
            continue;
        };
        if segment < max_segment || (segment == max_segment && offset < max_offset) {
            // Go's os.RemoveAll: a directory with its contents, or the entry.
            let path = entry.path();
            let removed = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(&path),
                Ok(_) => fs::remove_file(&path),
                Err(error) => Err(error),
            };
            if let Err(error) = removed {
                failure.get_or_insert(error);
            }
        }
    }
    match failure {
        Some(error) => Err(error.into()),
        None => Ok(()),
    }
}

/// Select and load a snapshot like Go's `Head.Init`.
///
/// `wal_end` is the last WAL segment index Go sees at that point; Go's writer
/// has already created a new empty segment after the existing ones.
pub(crate) fn load(root: &Path, wal_end: i64, workspace: &mut Workspace<'_>) -> Result<Startup> {
    let (name, path, segment, offset) = match latest(root)? {
        Candidate::None => return Ok(Startup::Absent),
        Candidate::NotDirectory(name) => {
            return Ok(Startup::Failed {
                stats: stats(name, -1, -1, ChunkSnapshotStatus::Invalid),
                last_series_id: 0,
                stale_series: 0,
            });
        }
        Candidate::Found {
            name,
            path,
            segment,
            offset,
        } => (name, path, segment, offset),
    };
    if wal_end < segment {
        return Ok(Startup::Ignored(stats(
            name,
            segment,
            offset,
            ChunkSnapshotStatus::Outdated,
        )));
    }
    load_dir(&path, name, segment, offset, workspace)
}

/// Load a specific chunk snapshot directory (either a published snapshot or a
/// staged `.tmp` snapshot during pre-publish verification).
pub(crate) fn load_dir(
    path: &Path,
    name: String,
    segment: i64,
    offset: i64,
    workspace: &mut Workspace<'_>,
) -> Result<Startup> {
    let initial = workspace.used;
    let mut loader = Loader::default();
    match loader.read(path, workspace) {
        Ok(()) => {}
        Err(Failure::Fatal(error)) => return Err(error),
        Err(Failure::Invalid) => {
            workspace.used = initial;
            return Ok(Startup::Failed {
                stats: stats(name, segment, offset, ChunkSnapshotStatus::Invalid),
                last_series_id: loader.last_series_id,
                stale_series: loader.stale_series(),
            });
        }
    }
    let exemplars = match loader.exemplars.take() {
        Some(exemplars) => Some(exemplars),
        None => Some(ExemplarReplay::new(workspace)?),
    };
    let mut stats = stats(name, segment, offset, ChunkSnapshotStatus::Loaded);
    stats.series = loader.series.len();
    stats.head_chunks = loader.series.iter().filter(|s| s.head.is_some()).count();
    stats.exemplars = loader.exemplar_count;
    let stale_series = loader.stale_series();
    Ok(Startup::Loaded(Box::new(Snapshot {
        stale_series,
        series: loader.series,
        tombstones: loader.tombstones,
        exemplars,
        last_series_id: loader.last_series_id,
        bytes: workspace.used - initial,
        stats,
    })))
}

pub(crate) fn stats(
    name: String,
    segment: i64,
    offset: i64,
    status: ChunkSnapshotStatus,
) -> ChunkSnapshotStats {
    ChunkSnapshotStats {
        name,
        segment,
        offset,
        status,
        series: 0,
        head_chunks: 0,
        exemplars: 0,
    }
}

enum Failure {
    /// Resource limits, cancellation and deadlines still end opening.
    Fatal(Error),
    /// Go falls back to full WAL replay on every other loading error.
    Invalid,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error.kind() {
            ErrorKind::Cancelled
            | ErrorKind::DeadlineExceeded
            | ErrorKind::LimitExceeded { .. }
            | ErrorKind::AllocationFailed => Self::Fatal(error),
            _ => Self::Invalid,
        }
    }
}

impl From<ErrorKind> for Failure {
    fn from(kind: ErrorKind) -> Self {
        Error::from(kind).into()
    }
}

impl From<std::io::Error> for Failure {
    fn from(_: std::io::Error) -> Self {
        Self::Invalid
    }
}

#[derive(Default)]
struct Loader {
    series: Vec<SnapshotSeries>,
    references: BTreeMap<u64, usize>,
    label_hasher: std::hash::RandomState,
    labels_by_hash: HashMap<u64, usize>,
    colliding_labels: Vec<usize>,
    tombstones: BTreeMap<u64, Vec<RangeInclusive<i64>>>,
    exemplars: Option<ExemplarReplay>,
    exemplar_count: usize,
    last_series_id: u64,
}

/// Go's `wlog.listSegments`: numeric names in order, without gaps.
fn snapshot_segments(dir: &Path) -> std::result::Result<Vec<PathBuf>, Failure> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(index) = atoi(entry.file_name().as_encoded_bytes()) {
            files.push((index, entry.path()));
        }
    }
    files.sort_by_key(|file| file.0);
    if files
        .windows(2)
        .any(|pair| pair[0].0.checked_add(1) != Some(pair[1].0))
    {
        return Err(Failure::Invalid);
    }
    Ok(files.into_iter().map(|file| file.1).collect())
}

/// Go's `wlog.segmentBufReader`: all segments as one stream, each padded to
/// whole pages.
///
/// Go opens every segment up front; this opens them one at a time, so open
/// files and stack depth do not grow with the number of segments.
struct Segments {
    paths: std::vec::IntoIter<PathBuf>,
    current: Option<Padded<BufReader<File>>>,
}

impl Read for Segments {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let segment = match &mut self.current {
                Some(segment) => segment,
                None => match self.paths.next() {
                    Some(path) => self.current.insert(Padded {
                        inner: BufReader::new(File::open(path)?),
                        offset: 0,
                        eof: false,
                    }),
                    None => return Ok(0),
                },
            };
            let n = segment.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            self.current = None;
        }
    }
}

fn segments_reader(dir: &Path) -> std::result::Result<Segments, Failure> {
    Ok(Segments {
        paths: snapshot_segments(dir)?.into_iter(),
        current: None,
    })
}

impl Loader {
    /// Loaded series whose restored last value is stale, as Go counts them.
    fn stale_series(&self) -> u64 {
        self.series
            .iter()
            .filter(|s| s.head.as_ref().is_some_and(|head| head.state.0))
            .count() as u64
    }

    fn read(
        &mut self,
        dir: &Path,
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<(), Failure> {
        let reader = segments_reader(dir)?;
        let mut records =
            WalReader::with_max_record_bytes(reader, workspace.options.max_record_bytes);
        let mut exemplars_started = false;
        while let Some(record) = records.next_borrowed() {
            workspace.check()?;
            let record = record?;
            // Go indexes the type byte, so an empty record panics there.
            let Some(&kind) = record.first() else {
                return Err(Failure::Invalid);
            };
            match kind {
                // Go sends later series to a closed channel and panics.
                1 if !exemplars_started => self.series_record(record, workspace)?,
                2 => self.tombstone_record(record, workspace)?,
                3 => {
                    exemplars_started = true;
                    self.exemplar_record(record, workspace)?;
                }
                _ => return Err(Failure::Invalid),
            }
        }
        Ok(())
    }

    fn label_hash(&self, labels: &[(&str, &str)]) -> u64 {
        use std::hash::{BuildHasher, Hash, Hasher};
        let mut h = self.label_hasher.build_hasher();
        labels.len().hash(&mut h);
        for &(name, value) in labels {
            name.hash(&mut h);
            value.hash(&mut h);
        }
        h.finish()
    }

    fn has_labels(&self, hash: u64, borrowed: &[(&str, &str)]) -> bool {
        let eq = |index: usize| {
            let stored = &self.series[index].labels;
            stored.len() == borrowed.len()
                && stored
                    .iter()
                    .zip(borrowed)
                    .all(|((sn, sv), (bn, bv))| sn == bn && sv == bv)
        };
        match self.labels_by_hash.get(&hash) {
            Some(&index) if eq(index) => true,
            Some(_) => self.colliding_labels.iter().any(|&index| eq(index)),
            None => false,
        }
    }

    fn record_labels(&mut self, hash: u64, index: usize) -> Result<()> {
        self.labels_by_hash
            .try_reserve(1)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        if let std::collections::hash_map::Entry::Vacant(entry) = self.labels_by_hash.entry(hash) {
            entry.insert(index);
        } else {
            self.colliding_labels
                .try_reserve(1)
                .map_err(|_| ErrorKind::AllocationFailed)?;
            self.colliding_labels.push(index);
        }
        Ok(())
    }

    fn series_record(
        &mut self,
        record: &[u8],
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<(), Failure> {
        let mut dec = Decbuf::new(&record[1..]);
        let reference = dec.be64();
        let borrowed = dec.labels(workspace)?;
        let label_hash = self.label_hash(&borrowed);
        // Go assigns zero references and aliases repeated label sets; both
        // are undefined for snapshots and rejected here before charging.
        if reference == 0
            || self.references.contains_key(&reference)
            || self.has_labels(label_hash, &borrowed)
            || borrowed.iter().any(|(name, _)| name.is_empty())
            || borrowed.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(Failure::Invalid);
        }
        let label_bytes = borrowed.iter().try_fold(0usize, |total, (name, value)| {
            total
                .checked_add(name.len() + value.len() + size_of::<(String, String)>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))
        })?;
        workspace.charge(
            label_bytes
                .checked_mul(2)
                .and_then(|n| n.checked_add(256))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        let mut owned = Vec::new();
        owned
            .try_reserve_exact(borrowed.len())
            .map_err(|_| crate::Error::from(ErrorKind::AllocationFailed))?;
        for (name, value) in borrowed {
            let mut owned_name = String::new();
            owned_name
                .try_reserve_exact(name.len())
                .map_err(|_| crate::Error::from(ErrorKind::AllocationFailed))?;
            owned_name.push_str(name);
            let mut owned_value = String::new();
            owned_value
                .try_reserve_exact(value.len())
                .map_err(|_| crate::Error::from(ErrorKind::AllocationFailed))?;
            owned_value.push_str(value);
            owned.push((owned_name, owned_value));
        }
        let labels: std::sync::Arc<[(String, String)]> = owned.into();
        let _ = dec.be64(); // Former chunk range.
        // Go ignores earlier decoding errors when no chunk follows.
        let head = if dec.uvarint() == 0 {
            None
        } else {
            Some(self.head_chunk(&mut dec, reference, workspace)?)
        };
        // Go counts the reference once the record decoded.
        self.last_series_id = self.last_series_id.max(reference);
        workspace.slot(&mut self.series)?;
        let index = self.series.len();
        self.record_labels(label_hash, index)?;
        self.references.insert(reference, index);
        self.series.push(SnapshotSeries {
            reference,
            labels,
            head,
            last_exemplar_timestamp: None,
        });
        Ok(())
    }

    fn head_chunk(
        &mut self,
        dec: &mut Decbuf<'_>,
        reference: u64,
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<SnapshotHead, Failure> {
        let min_time = dec.be64() as i64;
        let max_time = dec.be64() as i64;
        let encoding = dec.byte();
        let data = dec.uvarint_bytes();
        // `chunkenc.FromData` accepts only known encodings.
        if !(1..=6).contains(&encoding) {
            return Err(Failure::Invalid);
        }
        workspace.charge(data.len())?;
        let mut owned_data = Vec::new();
        owned_data
            .try_reserve_exact(data.len())
            .map_err(|_| crate::Error::from(ErrorKind::AllocationFailed))?;
        owned_data.extend_from_slice(data);
        let last_bits = match encoding {
            1 | 4 => {
                // Former sample buffer, then the last value.
                for _ in 0..7 {
                    dec.be64();
                }
                dec.be64()
            }
            2 | 5 => dec.histogram(false),
            _ => dec.histogram(true),
        };
        let state = (
            last_bits == crate::histogram_common::STALE_NAN,
            !matches!(encoding, 1 | 4),
        );
        if dec.failed {
            return Err(Failure::Invalid);
        }
        // The record decoded: Go counts its reference before restoring the
        // chunk appender, which can still fail below.
        self.last_series_id = self.last_series_id.max(reference);
        // Go's chunk appender decodes every sample; trailing bytes are ignored.
        let mut last = None;
        let mut last_bytes = 0usize;
        let mut gauge = false;
        for sample in ChunkSamples::new(encoding, &owned_data)? {
            workspace.check()?;
            let sample = sample?;
            if !matches!(encoding, 1 | 4) {
                let value = match sample.value {
                    SampleValue::Float(value) => HeadValue::Float(value),
                    SampleValue::Histogram(value) => {
                        gauge = value.counter_reset_hint == CounterResetHint::Gauge;
                        HeadValue::Histogram(value)
                    }
                    SampleValue::FloatHistogram(value) => {
                        gauge = value.counter_reset_hint == CounterResetHint::Gauge;
                        HeadValue::FloatHistogram(value)
                    }
                };
                let bytes = crate::head::head_value_bytes(&value)?;
                workspace.charge(bytes)?;
                workspace.used -= last_bytes;
                last_bytes = bytes;
                last = Some(value);
            }
        }
        Ok(SnapshotHead {
            encoding,
            data: owned_data,
            min_time,
            max_time,
            last,
            last_bytes,
            gauge,
            state,
        })
    }

    fn tombstone_record(
        &mut self,
        record: &[u8],
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<(), Failure> {
        let mut outer = Decbuf::new(&record[1..]);
        let payload = outer.uvarint_bytes();
        let mut dec = Decbuf::new(payload);
        if dec.byte() != 1 || dec.failed {
            return Err(Failure::Invalid);
        }
        let mut decoded: BTreeMap<u64, Vec<RangeInclusive<i64>>> = BTreeMap::new();
        while !dec.bytes.is_empty() {
            let reference = dec.uvarint();
            let start = dec.varint();
            let end = dec.varint();
            if dec.failed {
                return Err(Failure::Invalid);
            }
            decoded.entry(reference).or_default().push(start..=end);
        }
        // Go's decoder merges each record before the head adds its intervals.
        for (reference, mut intervals) in decoded {
            crate::tombstones::normalize(&mut intervals);
            // Charged as loaded, so the snapshot's bytes cover them, and
            // released with the snapshot if it is discarded.
            workspace.charge(
                intervals
                    .len()
                    .checked_mul(size_of::<RangeInclusive<i64>>())
                    .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
            )?;
            self.tombstones
                .entry(reference)
                .or_default()
                .extend(intervals);
        }
        Ok(())
    }

    fn exemplar_record(
        &mut self,
        record: &[u8],
        workspace: &mut Workspace<'_>,
    ) -> std::result::Result<(), Failure> {
        if self.exemplars.is_none() {
            self.exemplars = Some(ExemplarReplay::new(workspace)?);
        }
        // Go skips exemplar records without decoding when storage is disabled.
        if workspace.options.max_exemplars == 0 {
            return Ok(());
        }
        // The body matches a WAL exemplar record after its type byte.
        let mut wal = Vec::new();
        wal.try_reserve_exact(record.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        wal.push(4);
        wal.extend_from_slice(&record[1..]);
        let WalRecord::Exemplars(entries) = crate::decode_record(&wal)? else {
            return Err(Failure::Invalid);
        };
        let exemplars = self.exemplars.as_mut().expect("exemplar storage");
        for entry in entries {
            workspace.check()?;
            let Some(&index) = self.references.get(&entry.reference) else {
                continue;
            };
            let series = &mut self.series[index];
            let timestamp = entry.timestamp;
            // Unlike WAL replay, any rejected snapshot exemplar fails loading.
            if !exemplars.add(&series.labels, entry, false, workspace)? {
                return Err(Failure::Invalid);
            }
            self.exemplar_count += 1;
            series.last_exemplar_timestamp = Some(
                series
                    .last_exemplar_timestamp
                    .map_or(timestamp, |old| old.max(timestamp)),
            );
        }
        Ok(())
    }
}

/// Go's `segmentBufReader` fakes zero padding up to the page boundary at the
/// end of a short segment.
struct Padded<R> {
    inner: R,
    offset: u64,
    eof: bool,
}

impl<R: Read> Read for Padded<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !self.eof {
            let n = self.inner.read(buf)?;
            if n > 0 || buf.is_empty() {
                self.offset += n as u64;
                return Ok(n);
            }
            self.eof = true;
        }
        const PAGE: u64 = 32 * 1024;
        let missing = (PAGE - self.offset % PAGE) % PAGE;
        let n = buf
            .len()
            .min(usize::try_from(missing).unwrap_or(usize::MAX));
        buf[..n].fill(0);
        self.offset += n as u64;
        Ok(n)
    }
}

/// Go's `encoding.Decbuf`: errors are sticky and later reads return zero.
struct Decbuf<'a> {
    bytes: &'a [u8],
    failed: bool,
}

impl<'a> Decbuf<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            failed: false,
        }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.failed || self.bytes.len() < n {
            self.failed = true;
            return None;
        }
        let (head, tail) = self.bytes.split_at(n);
        self.bytes = tail;
        Some(head)
    }

    fn byte(&mut self) -> u8 {
        self.take(1).map_or(0, |b| b[0])
    }

    fn be64(&mut self) -> u64 {
        self.take(8).map_or(0, |b| {
            u64::from_be_bytes(b.try_into().expect("eight bytes"))
        })
    }

    fn uvarint(&mut self) -> u64 {
        if self.failed {
            return 0;
        }
        let mut value = 0u64;
        for (i, &byte) in self.bytes.iter().enumerate().take(10) {
            if byte < 0x80 {
                if i == 9 && byte > 1 {
                    break;
                }
                self.bytes = &self.bytes[i + 1..];
                return value | u64::from(byte) << (7 * i);
            }
            value |= u64::from(byte & 0x7f) << (7 * i);
        }
        self.failed = true;
        0
    }

    fn varint(&mut self) -> i64 {
        let n = self.uvarint();
        (n >> 1) as i64 ^ -((n & 1) as i64)
    }

    fn uvarint_bytes(&mut self) -> &'a [u8] {
        let n = self.uvarint();
        match usize::try_from(n) {
            Ok(n) => self.take(n).unwrap_or(&[]),
            Err(_) => {
                self.failed = true;
                &[]
            }
        }
    }

    /// Labels in record order, borrowed until the workspace charge succeeds.
    /// Failures are rejected rather than producing Go's empty pairs.
    fn labels(
        &mut self,
        workspace: &Workspace<'_>,
    ) -> std::result::Result<Vec<(&'a str, &'a str)>, Failure> {
        let count = self.uvarint();
        let mut labels = Vec::new();
        for _ in 0..count {
            workspace.check()?;
            let name = self.uvarint_bytes();
            let value = self.uvarint_bytes();
            if self.failed {
                return Err(Failure::Invalid);
            }
            let name = std::str::from_utf8(name).map_err(|_| Failure::Invalid)?;
            let value = std::str::from_utf8(value).map_err(|_| Failure::Invalid)?;
            labels
                .try_reserve(1)
                .map_err(|_| crate::Error::from(ErrorKind::AllocationFailed))?;
            labels.push((name, value));
        }
        if self.failed {
            return Err(Failure::Invalid);
        }
        Ok(labels)
    }

    /// Consume `record.DecodeHistogram` or `DecodeFloatHistogram` fields and
    /// return the bits of the sum.
    fn histogram(&mut self, float: bool) -> u64 {
        self.byte();
        let schema = self.varint() as i32;
        self.be64();
        if float {
            self.be64();
            self.be64();
        } else {
            self.uvarint();
            self.uvarint();
        }
        let sum = self.be64();
        for _ in 0..2 {
            let spans = self.uvarint();
            for _ in 0..spans {
                if self.failed {
                    return sum;
                }
                self.varint();
                self.uvarint();
            }
        }
        for _ in 0..2 {
            let buckets = self.uvarint();
            for _ in 0..buckets {
                if self.failed {
                    return sum;
                }
                if float {
                    self.be64();
                } else {
                    self.varint();
                }
            }
        }
        if schema == -53 {
            let values = self.uvarint();
            for _ in 0..values {
                if self.failed {
                    return sum;
                }
                self.be64();
            }
        }
        sum
    }
}

const SERIES_RECORD: u8 = 1;
const TOMBSTONES_RECORD: u8 = 2;
const EXEMPLARS_RECORD: u8 = 3;
const TOMBSTONE_FORMAT_V1: u8 = 1;
const SERIES_FLUSH_BYTES: usize = 10 * 1024 * 1024;
pub(crate) const MAX_EXEMPLARS_PER_RECORD: usize = 10_000;

/// Last sample value stored alongside an active head chunk in a chunk snapshot
/// series record, matching Go's `memSeries.encodeToSnapshotRecord`.
pub(crate) enum SnapshotLastValue<'a> {
    Float(u64),
    Histogram(&'a crate::Histogram),
    FloatHistogram(&'a crate::FloatHistogram),
}

/// Active in-order head chunk payload encoded in a chunk snapshot series record.
pub(crate) struct SnapshotActiveChunk<'a> {
    pub min_time: i64,
    pub max_time: i64,
    pub encoding: u8,
    pub data: &'a [u8],
    pub last: SnapshotLastValue<'a>,
}

pub(crate) fn encode_series_record(
    reference: u64,
    labels: &[(String, String)],
    active: Option<&SnapshotActiveChunk<'_>>,
) -> Vec<u8> {
    let mut buf = crate::wal_encode::Buf::new(SERIES_RECORD);
    buf.be64(reference);
    buf.labels(labels);
    buf.be64(0); // Backwards-compatibility; former chunkRange.
    match active {
        None => buf.uvarint(0),
        Some(chunk) => {
            buf.uvarint(1);
            buf.be64(chunk.min_time as u64);
            buf.be64(chunk.max_time as u64);
            buf.byte(chunk.encoding);
            buf.bytes(chunk.data);
            match chunk.last {
                SnapshotLastValue::Float(bits) => {
                    // Backwards-compatibility for Go's old 4-sample buffer:
                    // three (t, v) pairs plus the fourth timestamp, then lastValue.
                    for _ in 0..7 {
                        buf.be64(0);
                    }
                    buf.be64(bits);
                }
                SnapshotLastValue::Histogram(h) => buf.histogram(h),
                SnapshotLastValue::FloatHistogram(h) => buf.float_histogram(h),
            }
        }
    }
    buf.into_bytes()
}

pub(crate) enum WriteAbort {
    /// Publishing this snapshot would prevent reopening with the startup
    /// replay configuration (e.g., `max_record_bytes`, `max_head_bytes`, or
    /// exemplar compatibility), so skip publishing a replacement.
    Incompatible,
    Error(Error),
}

impl From<Error> for WriteAbort {
    fn from(error: Error) -> Self {
        Self::Error(error)
    }
}

impl From<std::io::Error> for WriteAbort {
    fn from(error: std::io::Error) -> Self {
        Self::Error(error.into())
    }
}

fn uvarint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

fn tombstones_record_len(payload_len: usize) -> usize {
    1usize
        .saturating_add(uvarint_len(payload_len as u64))
        .saturating_add(payload_len)
}

fn wrap_tombstones_payload(payload: &[u8]) -> Vec<u8> {
    let mut buf = crate::wal_encode::Buf::new(TOMBSTONES_RECORD);
    buf.bytes(payload);
    buf.into_bytes()
}

pub(crate) fn encode_exemplars_record(exemplars: &[crate::WalExemplar]) -> Vec<u8> {
    let mut record = crate::wal_encode::exemplars(exemplars);
    record[0] = EXEMPLARS_RECORD;
    record
}

/// Write a Go-compatible `chunk_snapshot.<wal_segment:06>.<wal_offset:010>`
/// directory atomically, then delete older `chunk_snapshot.*` directories.
///
/// If any indivisible record exceeds `max_record_bytes`, or if `verify`
/// reports `WriteAbort::Incompatible` on the staged directory, cleans up the
/// temporary directory and returns `Ok(())` without publishing a replacement.
pub(crate) fn write(
    root: &Path,
    wal_segment: i64,
    wal_offset: i64,
    compression: crate::WalCompression,
    max_record_bytes: usize,
    populate: impl FnOnce(&mut SnapshotWriter) -> std::result::Result<(), WriteAbort>,
    verify: impl FnOnce(&Path) -> std::result::Result<(), WriteAbort>,
) -> Result<()> {
    if wal_segment < 0 || wal_offset < 0 {
        return Err(ErrorKind::InvalidData("negative chunk snapshot WAL position").into());
    }
    match latest(root)? {
        Candidate::NotDirectory(_) => {
            return Err(ErrorKind::InvalidData("chunk snapshot entry is not a directory").into());
        }
        Candidate::Found {
            segment, offset, ..
        } if segment == wal_segment && offset == wal_offset => {
            // Nothing has been written to the WAL since the last snapshot.
            return Ok(());
        }
        Candidate::None | Candidate::Found { .. } => {}
    }
    let name = format!("chunk_snapshot.{wal_segment:06}.{wal_offset:010}");
    let dir = root.join(&name);
    let tmp = root.join(format!("{name}.tmp"));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp)?;
    let write_result = (|| -> std::result::Result<(), WriteAbort> {
        let wal = crate::wal_writer::WalWriter::create(
            &tmp,
            0,
            crate::DEFAULT_WAL_SEGMENT_SIZE,
            compression,
        )?;
        let mut writer = SnapshotWriter {
            wal,
            pending: Vec::new(),
            pending_bytes: 0,
            max_record_bytes,
        };
        populate(&mut writer)?;
        writer.flush()?;
        writer.wal.close()?;
        drop(writer);
        verify(&tmp)?;
        // Make WAL, WBL, and chunks_head directory entries and their parent
        // entries in `root` durable before publishing the replacement snapshot
        // and removing older snapshots, so a power loss cannot expose the new
        // snapshot while losing newly created `wal`, `wbl`, or `chunks_head`
        // directories or segment names.
        for subdir in ["wal", "wbl", "chunks_head"] {
            let path = root.join(subdir);
            if path.is_dir() {
                crate::head::live::sync_dir(&path)?;
            }
        }
        crate::head::live::sync_dir(&tmp)?;
        crate::head::live::sync_dir(root)?;
        fs::rename(&tmp, &dir)?;
        crate::head::live::sync_dir(root)?;
        Ok(())
    })();
    match write_result {
        Ok(()) => {
            let _ = delete_below(root, wal_segment, wal_offset);
            let _ = crate::head::live::sync_dir(root);
            Ok(())
        }
        Err(WriteAbort::Incompatible) => {
            let _ = fs::remove_dir_all(&tmp);
            Ok(())
        }
        Err(WriteAbort::Error(error)) => {
            let _ = fs::remove_dir_all(&tmp);
            Err(error)
        }
    }
}

pub(crate) struct SnapshotWriter {
    wal: crate::wal_writer::WalWriter,
    pending: Vec<Vec<u8>>,
    pending_bytes: usize,
    max_record_bytes: usize,
}

impl SnapshotWriter {
    pub(crate) fn push_series(&mut self, record: Vec<u8>) -> std::result::Result<(), WriteAbort> {
        if record.len() > self.max_record_bytes {
            return Err(WriteAbort::Incompatible);
        }
        self.pending_bytes += record.len();
        self.pending.push(record);
        if self.pending_bytes >= SERIES_FLUSH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    pub(crate) fn push_tombstones<'a>(
        &mut self,
        tombstones: impl IntoIterator<Item = (u64, &'a [RangeInclusive<i64>])>,
    ) -> std::result::Result<(), WriteAbort> {
        let mut payload = vec![TOMBSTONE_FORMAT_V1];
        let mut written = false;
        for (reference, intervals) in tombstones {
            for interval in intervals {
                let mut entry = crate::wal_encode::Buf::empty();
                entry.uvarint(reference);
                entry.varint(*interval.start());
                entry.varint(*interval.end());
                let entry = entry.as_bytes();
                if tombstones_record_len(1usize.saturating_add(entry.len())) > self.max_record_bytes
                {
                    return Err(WriteAbort::Incompatible);
                }
                if payload.len() > 1
                    && tombstones_record_len(payload.len().saturating_add(entry.len()))
                        > self.max_record_bytes
                {
                    self.push_record(wrap_tombstones_payload(&payload))?;
                    written = true;
                    payload.truncate(1);
                }
                payload.extend_from_slice(entry);
            }
        }
        if payload.len() > 1 || (!written && tombstones_record_len(1) <= self.max_record_bytes) {
            self.push_record(wrap_tombstones_payload(&payload))?;
        }
        Ok(())
    }

    pub(crate) fn push_exemplars(
        &mut self,
        exemplars: impl IntoIterator<Item = crate::WalExemplar>,
    ) -> std::result::Result<(), WriteAbort> {
        let mut buf: Vec<u8> = Vec::new();
        let mut count = 0usize;
        let mut first: Option<(u64, i64)> = None;
        for exemplar in exemplars {
            if let Some((first_ref, first_ts)) = first {
                let mut entry = crate::wal_encode::Buf::empty();
                entry.varint(exemplar.reference.wrapping_sub(first_ref) as i64);
                entry.varint(exemplar.timestamp.wrapping_sub(first_ts));
                entry.be64(exemplar.value.to_bits());
                entry.labels(&exemplar.labels);
                let entry = entry.as_bytes();
                if count < MAX_EXEMPLARS_PER_RECORD
                    && buf.len().saturating_add(entry.len()) <= self.max_record_bytes
                {
                    buf.extend_from_slice(entry);
                    count += 1;
                    continue;
                }
                self.push_record(std::mem::take(&mut buf))?;
            }
            let solo = encode_exemplars_record(std::slice::from_ref(&exemplar));
            if solo.len() > self.max_record_bytes {
                return Err(WriteAbort::Incompatible);
            }
            buf = solo;
            count = 1;
            first = Some((exemplar.reference, exemplar.timestamp));
        }
        if count > 0 {
            self.push_record(buf)?;
        }
        Ok(())
    }

    fn push_record(&mut self, record: Vec<u8>) -> std::result::Result<(), WriteAbort> {
        if record.len() > self.max_record_bytes {
            return Err(WriteAbort::Incompatible);
        }
        self.pending_bytes += record.len();
        self.pending.push(record);
        self.flush()?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.wal.log(&self.pending)?;
        self.pending.clear();
        self.pending_bytes = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("tsdb-rs-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        root
    }

    #[test]
    fn selection_ignores_names_below_go_initial_position() -> Result<()> {
        let root = snapshot_root("snapshot-negative-names");
        for name in ["chunk_snapshot.-2.0", "chunk_snapshot.-1.-1"] {
            fs::create_dir(root.join(name))?;
        }
        assert!(matches!(latest(&root)?, Candidate::None));
        fs::create_dir(root.join("chunk_snapshot.-1.0"))?;
        match latest(&root)? {
            Candidate::Found { name, .. } => assert_eq!(name, "chunk_snapshot.-1.0"),
            _ => panic!("chunk_snapshot.-1.0 not selected"),
        }
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    // Load a snapshot holding one series record for reference 7 whose head
    // chunk is `chunk`: minimum and maximum time, then `chunk`.
    fn load_series_record(name: &str, chunk: &[u8]) -> Result<(ChunkSnapshotStats, u64)> {
        let root = snapshot_root(name);
        let dir = root.join("chunk_snapshot.000003.0000000123");
        fs::create_dir(&dir)?;
        let mut record = vec![1u8];
        record.extend(7u64.to_be_bytes());
        record.extend([1, 8]);
        record.extend(b"__name__");
        record.extend([1, b'm']);
        record.extend(0u64.to_be_bytes()); // Former chunk range.
        record.push(1); // One head chunk.
        record.extend(0u64.to_be_bytes());
        record.extend(10u64.to_be_bytes());
        record.extend(chunk);
        let mut writer = crate::wal_writer::WalWriter::create(
            &dir,
            0,
            crate::DEFAULT_WAL_SEGMENT_SIZE,
            crate::WalCompression::None,
        )?;
        writer.log(&[record])?;
        writer.close()?;
        drop(writer);
        let options = crate::ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let startup = load(&root, 10, &mut workspace)?;
        let _ = fs::remove_dir_all(&root);
        match startup {
            Startup::Failed {
                stats,
                last_series_id,
                ..
            } => Ok((stats, last_series_id)),
            _ => panic!("invalid snapshot loaded"),
        }
    }

    #[test]
    fn invalid_series_record_keeps_position_and_last_series_id() -> Result<()> {
        // An unknown encoding fails Go's record decoding.
        let (stats, last_series_id) = load_series_record("snapshot-bad-encoding", &[9, 0])?;
        assert_eq!(stats.status, ChunkSnapshotStatus::Invalid);
        assert_eq!((stats.segment, stats.offset), (3, 123));
        // Go rejects the record before counting its reference.
        assert_eq!(last_series_id, 0);
        Ok(())
    }

    #[test]
    fn decoded_series_record_counts_before_appender_restoration_fails() -> Result<()> {
        // XOR, a payload announcing one sample without its bytes, then the
        // former sample buffer and last value.
        let mut chunk = vec![1, 2, 0, 1];
        chunk.extend([0; 64]);
        let (stats, last_series_id) = load_series_record("snapshot-truncated-xor", &chunk)?;
        assert_eq!(stats.status, ChunkSnapshotStatus::Invalid);
        // Go decodes the record, counts series 7, then fails restoring the
        // chunk appender.
        assert_eq!(last_series_id, 7);
        Ok(())
    }

    #[test]
    fn loaded_tombstones_are_charged() {
        let options = crate::ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut loader = Loader::default();
        // Version 1, then series 7 deleting 1..=5 and 3..=9, which merge.
        let payload = [1u8, 7, 2, 10, 7, 6, 18];
        let mut record = vec![2u8, payload.len() as u8];
        record.extend(payload);
        assert!(loader.tombstone_record(&record, &mut workspace).is_ok());
        assert_eq!(loader.tombstones[&7], [RangeInclusive::new(1, 9)]);
        assert_eq!(workspace.used, size_of::<RangeInclusive<i64>>());
    }

    #[test]
    fn atoi_follows_go() {
        assert_eq!(atoi(b"000001"), Some(1));
        assert_eq!(atoi(b"+7"), Some(7));
        assert_eq!(atoi(b"-12"), Some(-12));
        assert_eq!(atoi(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(atoi(b"-9223372036854775808"), Some(i64::MIN));
        for bad in [
            &b""[..],
            b"+",
            b"-",
            b"1_0",
            b" 1",
            b"9223372036854775808",
            b"0x1",
        ] {
            assert_eq!(atoi(bad), None);
        }
    }

    #[test]
    fn short_segments_read_as_padded_pages() {
        let mut padded = Padded {
            inner: &[7u8; 10][..],
            offset: 0,
            eof: false,
        };
        let mut out = Vec::new();
        padded.read_to_end(&mut out).unwrap();
        assert_eq!(out.len(), 32 * 1024);
        assert!(out[..10].iter().all(|&b| b == 7) && out[10..].iter().all(|&b| b == 0));
        let mut aligned = Padded {
            inner: &[][..],
            offset: 0,
            eof: false,
        };
        assert_eq!(aligned.read_to_end(&mut out).unwrap(), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn segments_are_opened_one_at_a_time() {
        const SEGMENTS: usize = 512;
        let open_files = || fs::read_dir("/proc/self/fd").unwrap().count();
        let dir = std::env::temp_dir().join(format!(
            "tsdb-snapshot-segments-unit-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        for segment in 0..SEGMENTS {
            fs::write(dir.join(format!("{segment:08}")), [segment as u8]).unwrap();
        }
        let before = open_files();
        let mut reader = segments_reader(&dir).ok().unwrap();
        let mut first = [0u8; 1];
        reader.read_exact(&mut first).unwrap();
        // Other tests open files concurrently, so allow some slack.
        let during = open_files();
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).unwrap();
        drop(reader);
        fs::remove_dir_all(&dir).unwrap();
        assert!(
            during < before + SEGMENTS / 4,
            "{during} files open while reading, {before} before"
        );
        assert_eq!(rest.len() + 1, SEGMENTS * 32 * 1024);
        assert_eq!(first[0], 0);
        for segment in 1..SEGMENTS {
            assert_eq!(rest[segment * 32 * 1024 - 1], segment as u8);
        }
    }

    #[test]
    fn decbuf_errors_are_sticky() {
        let mut dec = Decbuf::new(&[0x80]);
        assert_eq!(dec.uvarint(), 0);
        assert!(dec.failed);
        assert_eq!(dec.byte(), 0);
        let mut dec = Decbuf::new(&[0xff; 9][..]);
        assert_eq!(dec.uvarint(), 0);
        let mut overflow = vec![0xff; 9];
        overflow.push(2);
        let mut dec = Decbuf::new(&overflow);
        assert_eq!(dec.uvarint(), 0);
        assert!(dec.failed);
        let mut dec = Decbuf::new(&[0xac, 0x02, 3]);
        assert_eq!(dec.uvarint(), 300);
        assert_eq!(dec.varint(), -2);
        assert!(!dec.failed && dec.bytes.is_empty());
    }

    #[test]
    fn snapshot_head_last_histogram_is_charged() -> Result<()> {
        let mut histogram = crate::Histogram {
            count: 64,
            sum: 64.0,
            positive_spans: vec![crate::Span {
                offset: 0,
                length: 64,
            }],
            positive_buckets: vec![1; 64],
            ..Default::default()
        };
        let chunk_data = crate::histogram_replay::encode_integer(
            &[crate::Sample {
                timestamp: 10,
                start_timestamp: None,
                value: histogram.clone(),
            }],
            false,
        )?;
        // Build a minimal Decbuf payload for Loader::head_chunk (encoding 2 = integer histogram).
        let mut raw = Vec::new();
        raw.extend_from_slice(&10i64.to_be_bytes()); // min_time
        raw.extend_from_slice(&10i64.to_be_bytes()); // max_time
        raw.push(2u8); // encoding: integer histogram
        // uvarint length + chunk_data
        let mut n = chunk_data.len() as u64;
        while n >= 0x80 {
            raw.push((n as u8) | 0x80);
            n >>= 7;
        }
        raw.push(n as u8);
        raw.extend_from_slice(&chunk_data);
        // Minimal Decbuf::histogram(false) footer: hint, schema, zero_threshold, zero_count, count, sum, 2 span counts, 2 bucket counts.
        raw.push(0); // hint
        raw.push(0); // schema = 0
        raw.extend_from_slice(&0f64.to_bits().to_be_bytes()); // zero_threshold
        raw.push(0); // zero_count
        raw.push(0); // count
        raw.extend_from_slice(&64f64.to_bits().to_be_bytes()); // sum
        raw.extend_from_slice(&[0, 0, 0, 0]); // pos/neg spans, pos/neg buckets

        let new_loader = Loader::default;

        // Budget allows chunk_data.len() but not the decoded `last` histogram.
        let tight = crate::ReplayOptions {
            max_head_bytes: Some(chunk_data.len() + 16),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&tight),
            used: 0,
        };
        let mut dec = Decbuf::new(&raw);
        let mut loader = new_loader();
        assert!(matches!(
            loader.head_chunk(&mut dec, 1, &mut workspace),
            Err(Failure::Fatal(error))
                if matches!(
                    error.kind(),
                    ErrorKind::LimitExceeded {
                        resource: "head bytes",
                        ..
                    }
                )
        ));

        // With room for both, workspace.used equals data.len() + last_bytes.
        let room = crate::ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&room),
            used: 0,
        };
        let mut dec = Decbuf::new(&raw);
        let mut loader = new_loader();
        let head = loader.head_chunk(&mut dec, 1, &mut workspace).ok().unwrap();
        let expected_last = crate::head::head_value_bytes(&HeadValue::Histogram(Box::new(
            std::mem::take(&mut histogram),
        )))?;
        assert!(head.last_bytes >= expected_last);
        assert_eq!(head.charged_bytes(), chunk_data.len() + head.last_bytes);
        assert_eq!(workspace.used, head.charged_bytes());
        Ok(())
    }

    #[test]
    fn duplicate_snapshot_labels_fail_invalid_before_charging() {
        let value = "v".repeat(2048);
        let encode_series = |reference: u64| {
            let mut record = vec![1u8];
            record.extend_from_slice(&reference.to_be_bytes());
            record.push(1); // 1 label
            let name = b"k";
            record.push(name.len() as u8);
            record.extend_from_slice(name);
            let mut n = value.len() as u64;
            while n >= 0x80 {
                record.push((n as u8) | 0x80);
                n >>= 7;
            }
            record.push(n as u8);
            record.extend_from_slice(value.as_bytes());
            record.extend_from_slice(&0u64.to_be_bytes()); // former chunk range
            record.push(0); // no head chunk
            record
        };
        // Budget fits one series (~4.5 KiB) but not two (~9 KiB).
        let options = crate::ReplayOptions {
            max_head_bytes: Some(6500),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut loader = Loader::default();
        assert!(
            loader
                .series_record(&encode_series(1), &mut workspace)
                .is_ok()
        );
        // Duplicate labels must fail Invalid (allowing WAL fallback), not Fatal LimitExceeded.
        assert!(matches!(
            loader.series_record(&encode_series(2), &mut workspace),
            Err(Failure::Invalid)
        ));
    }
}
