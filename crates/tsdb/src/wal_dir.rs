//! Read-only WAL directory helpers following Prometheus `tsdb/wlog`.
//!
//! These mirror `wlog.Segments`, `LastCheckpoint`, `ReadMinValidTime`,
//! `OpenReadSegment` and the segment range readers, including Go's naming rules.

use crate::ErrorKind;
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek};
use std::path::{Path, PathBuf};

use crate::{Result, WalReader, WalRecord, decode_record};

const PAGE_SIZE: u64 = 32 * 1024;
const BUFFER_SIZE: usize = 16 * PAGE_SIZE as usize;
const CHECKPOINT_PREFIX: &[u8] = b"checkpoint.";
const MIN_VALID_TIME_RECORD: u8 = 14;

/// A WAL segment file discovered by its numeric name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalSegmentRef {
    /// Segment index parsed like Go `strconv.Atoi`; signs and leading zeros are allowed.
    pub index: i64,
    /// Path of the directory entry. It may be a symlink or a directory.
    pub path: PathBuf,
}

/// The newest WAL checkpoint directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalCheckpoint {
    /// Index of the last segment covered by the checkpoint.
    pub index: i64,
    /// Checkpoint directory path.
    pub path: PathBuf,
}

/// Lists numeric segment entries like Go's private `wlog.listSegments`.
///
/// Every entry whose name parses as a Go `int` counts, including directories,
/// symlinks, signed names such as `+2` or `-1`, and padded or unpadded names.
/// Other names are ignored. Indexes must be consecutive after sorting; gaps
/// and duplicate indexes fail with "segments are not sequential". A missing
/// directory is an I/O error, as in Go.
pub fn wal_segment_refs(dir: impl AsRef<Path>) -> Result<Vec<WalSegmentRef>> {
    let dir = dir.as_ref();
    let mut refs = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(index) = go_atoi(name.as_encoded_bytes()) {
            refs.try_reserve(1)
                .map_err(|_| ErrorKind::AllocationFailed)?;
            refs.push(WalSegmentRef {
                index,
                path: dir.join(&name),
            });
        }
    }
    refs.sort_by(|a, b| a.index.cmp(&b.index).then_with(|| a.path.cmp(&b.path)));
    if refs
        .windows(2)
        .any(|pair| pair[0].index.checked_add(1) != Some(pair[1].index))
    {
        return Err(ErrorKind::InvalidData("segments are not sequential").into());
    }
    Ok(refs)
}

/// Returns the first and last segment indexes, like Go `wlog.Segments`.
///
/// `None` corresponds to Go's `-1, -1` for a directory without segments. Go
/// cannot distinguish that from a lone segment named `-1`; Rust returns
/// `Some((-1, -1))` for the latter.
pub fn wal_segments(dir: impl AsRef<Path>) -> Result<Option<(i64, i64)>> {
    let refs = wal_segment_refs(dir)?;
    Ok(refs
        .first()
        .zip(refs.last())
        .map(|(first, last)| (first.index, last.index)))
}

/// Returns the most recent checkpoint, like Go `wlog.LastCheckpoint`.
///
/// Entries named `checkpoint.<suffix>` must be directories, as reported by the
/// directory entry without following symlinks, or the call fails even when the
/// suffix is not numeric. Directories whose suffix is not a Go `int`, such as
/// `checkpoint.00000003.tmp`, are ignored. `None` corresponds to Go's
/// `record.ErrNotFound`. Among equal indexes the last name in byte order wins.
pub fn last_wal_checkpoint(dir: impl AsRef<Path>) -> Result<Option<WalCheckpoint>> {
    find_checkpoint(dir.as_ref(), false)
}

/// `skip_temporary` ignores `checkpoint.*.tmp` entries, which Go `DB.Open` deletes first.
pub(crate) fn find_checkpoint(dir: &Path, skip_temporary: bool) -> Result<Option<WalCheckpoint>> {
    let mut entries = fs::read_dir(dir)?.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    let mut last: Option<WalCheckpoint> = None;
    for entry in entries {
        let name = entry.file_name();
        let Some(suffix) = name.as_encoded_bytes().strip_prefix(CHECKPOINT_PREFIX) else {
            continue;
        };
        if skip_temporary && name.as_encoded_bytes().ends_with(b".tmp") {
            continue;
        }
        if !entry.file_type()?.is_dir() {
            return Err(ErrorKind::InvalidData("checkpoint is not a directory").into());
        }
        let Some(index) = go_atoi(suffix) else {
            continue;
        };
        if last.as_ref().is_none_or(|last| index >= last.index) {
            last = Some(WalCheckpoint {
                index,
                path: dir.join(&name),
            });
        }
    }
    Ok(last)
}

/// Reads the minimum valid time recorded by the newest checkpoint.
///
/// Mirrors Go `wlog.ReadMinValidTime`: `None` when there is no checkpoint, when
/// the checkpoint has no records, or when its first record is not a
/// `MinValidTime` record. Discovery, framing and decoding failures are errors.
pub fn read_min_valid_time(dir: impl AsRef<Path>) -> Result<Option<i64>> {
    let Some(checkpoint) = last_wal_checkpoint(dir)? else {
        return Ok(None);
    };
    checkpoint_min_valid_time(&checkpoint.path, crate::wal::DEFAULT_MAX_RECORD_BYTES)
}

/// [`read_min_valid_time`] for a known checkpoint directory and record cap.
pub(crate) fn checkpoint_min_valid_time(
    checkpoint: &Path,
    max_record_bytes: usize,
) -> Result<Option<i64>> {
    checkpoint_min_valid_time_checked(checkpoint, max_record_bytes, || Ok(()))
}

/// [`checkpoint_min_valid_time`] that runs `check` before opening and before
/// each underlying read, propagating check errors such as cancellation or
/// deadline expiry.
pub(crate) fn checkpoint_min_valid_time_checked(
    checkpoint: &Path,
    max_record_bytes: usize,
    mut check: impl FnMut() -> Result<()>,
) -> Result<Option<i64>> {
    check()?;
    let segments = WalSegmentsReader::open(checkpoint)?;
    struct Checked<R, F> {
        inner: R,
        check: F,
        error: Option<crate::Error>,
    }
    impl<R: Read, F: FnMut() -> Result<()>> Read for Checked<R, F> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if let Err(error) = (self.check)() {
                self.error = Some(error);
                return Err(io::Error::other("replay check failed"));
            }
            self.inner.read(buf)
        }
    }
    let mut reader = WalReader::with_max_record_bytes(
        Checked {
            inner: segments,
            check,
            error: None,
        },
        max_record_bytes,
    );
    let record = match reader.next() {
        Some(Ok(record)) => record,
        Some(Err(error)) => {
            if let Some(check_error) = reader.into_inner().error {
                return Err(check_error);
            }
            return Err(error);
        }
        None => {
            if let Some(check_error) = reader.into_inner().error {
                return Err(check_error);
            }
            return Ok(None);
        }
    };
    if record.first() != Some(&MIN_VALID_TIME_RECORD) {
        return Ok(None);
    }
    match decode_record(&record)? {
        WalRecord::MinValidTime(time) => Ok(Some(time)),
        _ => Err(ErrorKind::InvalidData("invalid record type").into()),
    }
}

/// One WAL segment opened for reading, like Go `wlog.OpenReadSegment`.
#[derive(Debug)]
pub struct WalSegment {
    file: File,
    index: i64,
    dir: PathBuf,
}

impl WalSegment {
    /// Opens a segment whose file name parses as a Go `int`.
    ///
    /// Other names fail with "not a valid WAL segment filename" before any
    /// filesystem access. Directories open successfully but fail when read.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let index = path
            .file_name()
            .map(OsStr::as_encoded_bytes)
            .and_then(go_atoi)
            .ok_or_else(|| {
                crate::Error::from(ErrorKind::InvalidData("not a valid WAL segment filename"))
            })?;
        Ok(Self {
            file: File::open(path)?,
            index,
            dir: path.parent().map(Path::to_path_buf).unwrap_or_default(),
        })
    }

    /// Segment index parsed from the file name.
    pub fn index(&self) -> i64 {
        self.index
    }

    /// Directory containing the segment.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Advances to `offset` bytes from the start of the segment, returning
    /// `false` if the segment is shorter than `offset`.
    pub(crate) fn seek_to(&mut self, offset: u64) -> Result<bool> {
        if offset == 0 {
            return Ok(true);
        }
        let metadata = self.file.metadata()?;
        if metadata.is_file() {
            if metadata.len() < offset {
                return Ok(false);
            }
            self.file.seek(io::SeekFrom::Start(offset))?;
            return Ok(true);
        }
        let skipped = io::copy(&mut (&mut self.file).take(offset), &mut io::sink())?;
        Ok(skipped == offset)
    }
}

impl Read for WalSegment {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.file.read(buf)
    }
}

/// A directory and an inclusive segment index range, like Go `wlog.SegmentRange`.
///
/// `None` leaves an end open, like Go's negative bounds.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WalSegmentRange {
    /// Directory listed with [`wal_segment_refs`].
    pub dir: PathBuf,
    /// Smallest included index.
    pub first: Option<u64>,
    /// Largest included index.
    pub last: Option<u64>,
}

impl WalSegmentRange {
    /// Selects every segment in a directory.
    pub fn all(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            first: None,
            last: None,
        }
    }

    fn contains(&self, index: i64) -> bool {
        self.first
            .is_none_or(|first| i128::from(index) >= i128::from(first))
            && self
                .last
                .is_none_or(|last| i128::from(index) <= i128::from(last))
    }
}

/// Concatenated segment bytes with Go `segmentBufReader` padding and positions.
///
/// Each segment that ends inside a page is padded with zeros to the page
/// boundary, so the stream can be decoded by [`WalReader`]. [`Self::segment`]
/// and [`Self::offset`] report the segment being read and the bytes consumed
/// from it, like Go `Reader.Segment` and `Reader.Offset`. Segments must stay
/// immutable while reading. One read buffer serves every segment, like Go's
/// single `bufio.Reader`.
pub struct WalSegmentsReader {
    // `BufReader` publishes buffered bytes only after a successful read, so
    // a failed read can be retried.
    reader: BufReader<Segments>,
    offset: u64,
}

/// The listed segments, read one after the other under one shared buffer.
struct Segments {
    sources: Vec<Source>,
    indexes: Vec<i64>,
    current: usize,
    // The segment being read, taken from `sources`.
    open: Option<Box<dyn Read + Send>>,
}

enum Source {
    Open(Box<dyn Read + Send>),
    // Reopened when reached, so at most one listed segment is open at a time.
    Path(PathBuf),
    Taken,
}

impl std::fmt::Debug for WalSegmentsReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let segments = self.reader.get_ref();
        f.debug_struct("WalSegmentsReader")
            .field("indexes", &segments.indexes)
            .field("current", &segments.current)
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

impl WalSegmentsReader {
    /// Reads the given open segments in order, like Go `NewSegmentBufReader`.
    pub fn new(segments: Vec<WalSegment>) -> Self {
        Self::with_offset(segments, 0)
    }

    /// Reads open segments starting from an already-positioned byte `offset`
    /// in the first segment, preserving 32 KiB page padding and reported offsets.
    pub(crate) fn with_offset(segments: Vec<WalSegment>, offset: u64) -> Self {
        let indexes = segments.iter().map(WalSegment::index).collect();
        let sources = segments
            .into_iter()
            .map(|segment| Source::Open(Box::new(segment)))
            .collect();
        Self::with_sources(sources, indexes, offset)
    }

    fn with_sources(sources: Vec<Source>, indexes: Vec<i64>, offset: u64) -> Self {
        let offset = if sources.is_empty() { 0 } else { offset };
        let segments = Segments {
            sources,
            indexes,
            current: 0,
            open: None,
        };
        Self {
            reader: BufReader::with_capacity(BUFFER_SIZE, segments),
            offset,
        }
    }

    /// Reads every segment of a directory, like Go `NewSegmentsReader`.
    pub fn open(dir: impl Into<PathBuf>) -> Result<Self> {
        Self::open_ranges(&[WalSegmentRange::all(dir)])
    }

    /// Reads the selected segments of each range in order, like Go `NewSegmentsRangeReader`.
    ///
    /// Each directory is listed with [`wal_segment_refs`] and every selected
    /// segment is opened once before returning, so listing and open failures
    /// are errors here, as in Go. Unlike Go, which keeps every file open, each
    /// segment is then closed and reopened when reached: at most one file is
    /// open at a time.
    pub fn open_ranges(ranges: &[WalSegmentRange]) -> Result<Self> {
        let mut segments = Vec::new();
        let mut indexes = Vec::new();
        for range in ranges {
            for reference in wal_segment_refs(&range.dir)? {
                if range.contains(reference.index) {
                    drop(WalSegment::open(&reference.path)?);
                    segments
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    indexes
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    segments.push(Source::Path(reference.path));
                    indexes.push(reference.index);
                } else if range
                    .last
                    .is_some_and(|last| i128::from(reference.index) > i128::from(last))
                {
                    break;
                }
            }
        }
        Ok(Self::with_sources(segments, indexes, 0))
    }

    /// Index of the segment currently being read; `None` without segments.
    ///
    /// Go `Reader.Segment` panics in that case.
    pub fn segment(&self) -> Option<i64> {
        let segments = self.reader.get_ref();
        segments.indexes.get(segments.current).copied()
    }

    /// Bytes consumed from the current segment, including synthetic padding.
    pub fn offset(&self) -> u64 {
        self.offset
    }
}

impl Segments {
    /// The current segment, opening it when it was listed by path.
    ///
    /// A failed open keeps the path, so a later read tries again.
    fn current(&mut self) -> io::Result<&mut (dyn Read + Send)> {
        if self.open.is_none() {
            let source = &mut self.sources[self.current];
            if let Source::Path(path) = source {
                *source = Source::Open(Box::new(File::open(&*path)?));
            }
            match std::mem::replace(source, Source::Taken) {
                Source::Open(segment) => self.open = Some(segment),
                Source::Path(_) | Source::Taken => {
                    unreachable!("a finished segment is never reopened")
                }
            }
        }
        Ok(self.open.as_deref_mut().expect("opened above"))
    }
}

impl Read for Segments {
    /// Reads the current segment only; [`WalSegmentsReader`] moves on.
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.current >= self.sources.len() {
            return Ok(0);
        }
        self.current()?.read(buf)
    }
}

impl Read for WalSegmentsReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let count = self.reader.read(buf)?;
            if count > 0 {
                self.offset = self.offset.checked_add(count as u64).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "WAL offset overflow")
                })?;
                return Ok(count);
            }
            if self.reader.get_ref().sources.is_empty() {
                return Ok(0);
            }
            let padding = (PAGE_SIZE - self.offset % PAGE_SIZE) % PAGE_SIZE;
            if padding > 0 {
                let count = buf.len().min(padding as usize);
                buf[..count].fill(0);
                self.offset = self.offset.checked_add(count as u64).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "WAL offset overflow")
                })?;
                return Ok(count);
            }
            // `BufReader` returns 0 only with an empty buffer, so the next
            // segment can replace this one under it.
            let segments = self.reader.get_mut();
            if segments.current + 1 >= segments.sources.len() {
                return Ok(0);
            }
            // Release the finished file before moving on.
            segments.open = None;
            segments.current += 1;
            self.offset = 0;
        }
    }
}

/// WAL replay progress, like Go `tsdb.WALReplayStatus`.
///
/// After [`crate::Tsdb`] opens, this is the final status Go `DB.Open` reports:
/// the WAL range, or the WBL range when Go would replay a WBL.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalReplayStatus {
    /// First segment, or the checkpoint index when a checkpoint exists.
    pub min: i64,
    /// Last segment, including the empty segment Go creates before replay.
    pub max: i64,
    /// Last segment or checkpoint read.
    pub current: i64,
}

/// Lists a log directory like Go `wlog.Segments`; a missing directory has none.
pub(crate) fn refs_or_empty(dir: &Path) -> Result<Vec<WalSegmentRef>> {
    match wal_segment_refs(dir) {
        Err(error) if is_not_found(&error) => Ok(Vec::new()),
        result => result,
    }
}

/// The newest checkpoint, or `None` when `dir` or a checkpoint is missing.
pub(crate) fn checkpoint_or_none(
    dir: &Path,
    skip_temporary: bool,
) -> Result<Option<WalCheckpoint>> {
    match find_checkpoint(dir, skip_temporary) {
        Err(error) if is_not_found(&error) => Ok(None),
        result => result,
    }
}

fn is_not_found(error: &crate::Error) -> bool {
    matches!(error.kind(), ErrorKind::Io(error) if error.kind() == io::ErrorKind::NotFound)
}

/// Opens Go's `SegmentName(dir, index)`, which need not be listed.
pub(crate) fn open_segment_name(dir: &Path, index: i64) -> Result<WalSegment> {
    WalSegment::open(dir.join(format!("{index:08}")))
}

/// Whether Go `wlog.WL.Repair` succeeds for a corruption in `segment`.
///
/// Go deletes every later segment, renames `SegmentName(dir, segment)` to a
/// `.repair` file, rewrites the records before the corruption into a new
/// segment and removes the renamed entry. `created` is the empty segment Go's
/// writer created before replay; it is not on disk here. Nothing is changed.
/// Filesystem permissions are assumed to allow Go's writes.
pub(crate) fn go_repair_succeeds(dir: &Path, segment: i64, created: i64) -> bool {
    fn non_empty_dir(path: &Path) -> bool {
        fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir())
            && fs::read_dir(path).map_or(true, |mut entries| entries.next().is_some())
    }
    if segment < 0 {
        return false;
    }
    let Ok(refs) = refs_or_empty(dir) else {
        return false;
    };
    // Go's os.Remove fails only for non-empty directories here.
    if refs
        .iter()
        .any(|reference| reference.index > segment && non_empty_dir(&reference.path))
    {
        return false;
    }
    if segment == created {
        return true;
    }
    let name = dir.join(format!("{segment:08}"));
    let Ok(source) = fs::symlink_metadata(&name) else {
        return false;
    };
    let mut repair = name.clone().into_os_string();
    repair.push(".repair");
    let repair = PathBuf::from(repair);
    // rename(2) replaces a non-directory, or an empty directory with a directory.
    if let Ok(target) = fs::symlink_metadata(&repair) {
        let replaceable = match (source.is_dir(), target.is_dir()) {
            (false, false) => true,
            (true, true) => !non_empty_dir(&repair),
            _ => false,
        };
        if !replaceable {
            return false;
        }
    }
    // Go's os.Open follows the renamed entry; os.Remove needs an empty directory.
    fs::metadata(&name).is_ok() && !non_empty_dir(&name)
}

/// The segment Go's writable `wlog.NewSize` creates after `last` (`-1` when empty).
pub(crate) fn created_segment(last: i64) -> Result<i64> {
    if last == -1 {
        return Ok(0);
    }
    last.checked_add(1)
        .ok_or_else(|| crate::Error::from(ErrorKind::InvalidData("segment index overflow")))
}

#[cfg(test)]
thread_local! {
    // Calls of `dir_size` on this thread, nested ones included.
    pub(crate) static DIR_SIZE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Total size of non-directory entries, like Go `fileutil.DirSize`.
pub(crate) fn dir_size(path: &Path) -> Result<u64> {
    #[cfg(test)]
    DIR_SIZE_CALLS.with(|calls| calls.set(calls.get() + 1));
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_dir() {
        return Ok(metadata.len());
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        total = total.saturating_add(dir_size(&entry.path())?);
    }
    Ok(total)
}

/// Parses a decimal Go `int` like `strconv.Atoi` on 64-bit platforms.
fn go_atoi(bytes: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(bytes).ok()?;
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns each scripted read result once, then end of file.
    struct Script(std::collections::VecDeque<io::Result<&'static [u8]>>);

    impl Read for Script {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let bytes = self.0.pop_front().unwrap_or(Ok(&[]))?;
            buf[..bytes.len()].copy_from_slice(bytes);
            Ok(bytes.len())
        }
    }

    #[test]
    fn failed_segment_reads_do_not_return_buffered_bytes_again() {
        for kind in [io::ErrorKind::Interrupted, io::ErrorKind::Other] {
            let script = Script([Ok(&b"first"[..]), Err(kind.into()), Ok(b"second")].into());
            let mut reader =
                WalSegmentsReader::with_sources(vec![Source::Open(Box::new(script))], vec![0], 0);
            let mut buf = [0; 16];
            assert_eq!(reader.read(&mut buf).unwrap(), 5);
            assert_eq!(&buf[..5], b"first");
            assert_eq!(reader.read(&mut buf).unwrap_err().kind(), kind);
            let count = reader.read(&mut buf).unwrap();
            assert_eq!(&buf[..count], b"second", "{kind:?}");
            assert_eq!(reader.offset(), 11);
        }
    }

    #[test]
    fn go_atoi_accepts_signs_and_padding_only() {
        for (text, expected) in [
            ("0", Some(0)),
            ("00000012", Some(12)),
            ("+3", Some(3)),
            ("-1", Some(-1)),
            ("-0", Some(0)),
            ("9223372036854775807", Some(i64::MAX)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("9223372036854775808", None),
            ("", None),
            ("+", None),
            ("-", None),
            ("1_0", None),
            (" 1", None),
            ("1.tmp", None),
            ("٣", None),
            ("++1", None),
        ] {
            assert_eq!(go_atoi(text.as_bytes()), expected, "{text:?}");
        }
        assert_eq!(go_atoi(b"\xff1"), None);
    }

    #[test]
    fn range_bounds_follow_go_inclusive_open_ends() {
        let range = WalSegmentRange {
            dir: PathBuf::new(),
            first: Some(2),
            last: Some(3),
        };
        assert!(!range.contains(-1));
        assert!(!range.contains(1));
        assert!(range.contains(2));
        assert!(range.contains(3));
        assert!(!range.contains(4));
        assert!(WalSegmentRange::all("").contains(i64::MIN));
    }

    #[test]
    fn checkpoint_min_valid_time_checked_obeys_record_limit_and_check() -> Result<()> {
        let dir =
            std::env::temp_dir().join(format!("tsdb-rs-checkpoint-mvt-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir)?;
        let mut writer = crate::wal_writer::WalWriter::create(
            &dir,
            0,
            crate::DEFAULT_WAL_SEGMENT_SIZE,
            crate::WalCompression::None,
        )?;
        let mut record = vec![MIN_VALID_TIME_RECORD];
        record.extend_from_slice(&12345i64.to_be_bytes());
        writer.log(&[record])?;
        writer.close()?;
        drop(writer);

        assert_eq!(checkpoint_min_valid_time(&dir, 64)?, Some(12345));
        assert!(matches!(
            checkpoint_min_valid_time_checked(&dir, 4, || Ok(()))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "WAL encoded record bytes",
                limit: 4,
            })
        ));
        // Cancel before the first read.
        assert!(matches!(
            checkpoint_min_valid_time_checked(&dir, 64, || Err(ErrorKind::Cancelled.into()))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        // Cancel on the underlying segment read after open.
        let mut calls = 0usize;
        assert!(matches!(
            checkpoint_min_valid_time_checked(&dir, 64, || {
                calls += 1;
                if calls >= 2 {
                    Err(ErrorKind::DeadlineExceeded.into())
                } else {
                    Ok(())
                }
            })
            .as_ref()
            .map_err(|e| e.kind()),
            Err(ErrorKind::DeadlineExceeded)
        ));
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn with_offset_pads_to_real_page_boundary_and_reports_absolute_offset() {
        let start = 100u64;
        let script = Script([Ok(&b"hello"[..])].into());
        let mut reader =
            WalSegmentsReader::with_sources(vec![Source::Open(Box::new(script))], vec![7], start);
        assert_eq!(reader.offset(), start);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        assert_eq!(&out[..5], b"hello");
        assert_eq!(out.len(), (PAGE_SIZE - start) as usize);
        assert!(out[5..].iter().all(|&byte| byte == 0));
        assert_eq!(reader.offset(), PAGE_SIZE);

        // Empty segment list with non-zero offset emits no synthetic padding.
        let mut empty = WalSegmentsReader::with_offset(Vec::new(), start);
        assert_eq!(empty.offset(), 0);
        let mut buf = [1u8; 8];
        assert_eq!(empty.read(&mut buf).unwrap(), 0);
    }
}
