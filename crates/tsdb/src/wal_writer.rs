//! Append-only WAL and WBL segment writing, matching Go's `wlog.WL`.
//!
//! Records are split into fragments within 32 KiB pages. A record never crosses
//! a segment boundary. Each `log` call writes its records to the operating
//! system before returning, leaving the last page partially filled; durability
//! against power loss requires [`WalWriter::sync`]. Closing pads the last page
//! and syncs, as Go does.

use crate::{ErrorKind, Result};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

const PAGE: usize = 32 * 1024;
const HEADER: usize = 7;
const FULL: u8 = 1;
const FIRST: u8 = 2;
const MIDDLE: u8 = 3;
const LAST: u8 = 4;
const SNAPPY: u8 = 1 << 3;
const ZSTD: u8 = 1 << 4;

/// Finished segments a writer keeps open for its caller to sync; one more
/// syncs them inline.
const MAX_DEFERRED_SEGMENTS: usize = 2;
/// Compression scratch buffers above this size are released after the record
/// is written so a single large record does not pin memory permanently.
const MAX_RETAINED_COMPRESS_BYTES: usize = 1024 * 1024;
/// Minimum Zstandard frame size produced by `ruzstd` (4-byte magic, 2-byte
/// frame header, 3-byte block header, 4-byte xxhash32 checksum); records at or
/// below this length can never shrink.
const MIN_ZSTD_FRAME_BYTES: usize = 13;
/// `ruzstd::encoding::MatchGeneratorDriver` block slice size (128 KiB).
const ZSTD_MATCHER_SLICE_BYTES: usize = 128 * 1024;

/// Go's default WAL segment size, 128 MiB.
pub const DEFAULT_WAL_SEGMENT_SIZE: usize = 128 * 1024 * 1024;

/// Record compression applied before page fragmentation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum WalCompression {
    /// Records are stored as they are, like Go's default.
    #[default]
    None,
    /// Raw Snappy blocks. Records that do not shrink are stored uncompressed.
    Snappy,
    /// Zstandard frames. Records that do not shrink are stored uncompressed.
    Zstd,
}

struct ZstdEncoder {
    compressor: ruzstd::encoding::FrameCompressor<
        std::io::Cursor<Vec<u8>>,
        Vec<u8>,
        ruzstd::encoding::MatchGeneratorDriver,
    >,
}

impl std::fmt::Debug for ZstdEncoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZstdEncoder").finish_non_exhaustive()
    }
}

impl ZstdEncoder {
    fn new() -> Self {
        Self {
            compressor: ruzstd::encoding::FrameCompressor::new(
                ruzstd::encoding::CompressionLevel::Fastest,
            ),
        }
    }

    fn compress(&mut self, record: &[u8], mut output: Vec<u8>) -> Result<Vec<u8>> {
        let mut input = self
            .compressor
            .take_source()
            .map(std::io::Cursor::into_inner)
            .unwrap_or_default();
        input.clear();
        if record.len() > input.capacity() {
            input
                .try_reserve(record.len())
                .map_err(|_| ErrorKind::AllocationFailed)?;
        }
        input.extend_from_slice(record);
        output.clear();
        self.compressor.set_source(std::io::Cursor::new(input));
        self.compressor.set_drain(output);
        self.compressor.compress();
        let output = self.compressor.take_drain().unwrap_or_default();
        if let Some(source) = self.compressor.take_source() {
            let input = source.into_inner();
            if input.capacity() <= MAX_RETAINED_COMPRESS_BYTES {
                self.compressor.set_source(std::io::Cursor::new(input));
            }
        }
        Ok(output)
    }
}

/// Resolve the effective WAL compression for a database or rewrite whose replay
/// limit is `max_record_bytes`.
///
/// `ruzstd`'s encoder always emits frames with a 128 KiB window, which bounded
/// replay rejects when `max_record_bytes < 128 KiB`. Falling back to raw
/// records preserves reopen compatibility under the same options.
pub(crate) fn effective_compression(
    compression: WalCompression,
    max_record_bytes: usize,
) -> WalCompression {
    match compression {
        WalCompression::Zstd if max_record_bytes < ZSTD_MATCHER_SLICE_BYTES => WalCompression::None,
        other => other,
    }
}

#[derive(Debug)]
pub(crate) struct WalWriter {
    dir: PathBuf,
    file: File,
    index: i64,
    page: Box<[u8; PAGE]>,
    // Bytes used in the page, and the prefix already written to the file.
    alloc: usize,
    flushed: usize,
    // Completed pages in the current segment.
    done_pages: usize,
    pages_per_segment: usize,
    compression: WalCompression,
    // Reusable Snappy / Zstandard encoders and output scratch buffer.
    encoder: Option<snap::raw::Encoder>,
    zstd: Option<ZstdEncoder>,
    compressed: Vec<u8>,
    // A failed write leaves the file in an unknown state; refuse later writes.
    failed: bool,
    // Finished segments not synced yet, oldest first. Go syncs them in the
    // background; a commit takes them to sync after releasing its lock, and
    // every other caller syncs them before returning.
    rotated: Vec<File>,
}

impl WalWriter {
    /// Create segment `index` in `dir`, which must exist, and write into it.
    ///
    /// `segment_size` is rounded down to whole pages and must hold at least one.
    pub(crate) fn create(
        dir: &Path,
        index: i64,
        segment_size: usize,
        compression: WalCompression,
    ) -> Result<Self> {
        let pages_per_segment = segment_size / PAGE;
        if pages_per_segment == 0 {
            return Err(ErrorKind::InvalidData("WAL segment size is below one page").into());
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            file: create_segment(dir, index)?,
            index,
            page: Box::new([0; PAGE]),
            alloc: 0,
            flushed: 0,
            done_pages: 0,
            pages_per_segment,
            compression,
            encoder: matches!(compression, WalCompression::Snappy).then(snap::raw::Encoder::new),
            zstd: None,
            compressed: Vec::new(),
            failed: false,
            rotated: Vec::new(),
        })
    }

    /// Write `records` after `start` bytes already written to `file`, a new
    /// file, like Go's `WL.Repair`, then sync; returns the CRC32C of each
    /// record written.
    ///
    /// Pages stay aligned to the start of the segment (`start % PAGE`), so
    /// resuming from an unaligned chunk snapshot offset keeps every fragment
    /// within real 32 KiB page boundaries. Like Go, the last page is always
    /// padded, so a segment without records or ending at a page boundary gains
    /// a page of zeros. Unlike Go, the rewrite never moves on to the next
    /// segment, so a segment written with a larger segment size keeps its
    /// records.
    pub(crate) fn rewrite(
        file: File,
        start: u64,
        records: impl IntoIterator<Item = Result<Vec<u8>>>,
        compression: WalCompression,
    ) -> Result<Vec<u32>> {
        let page_offset = (start % PAGE as u64) as usize;
        let mut writer = Self {
            dir: PathBuf::new(),
            file,
            index: 0,
            page: Box::new([0; PAGE]),
            alloc: page_offset,
            flushed: page_offset,
            done_pages: 0,
            // Enough room that the rewrite never starts another segment.
            pages_per_segment: isize::MAX as usize / PAGE,
            compression,
            encoder: matches!(compression, WalCompression::Snappy).then(snap::raw::Encoder::new),
            zstd: None,
            compressed: Vec::new(),
            failed: false,
            rotated: Vec::new(),
        };
        let mut checksums = Vec::new();
        for record in records {
            let record = record?;
            writer.record(&record)?;
            checksums.push(crc32c::crc32c(&record));
        }
        // Go's flushPage(true).
        writer.flush(true)?;
        writer.file.sync_all()?;
        Ok(checksums)
    }

    /// The index of the segment currently written.
    pub(crate) fn segment(&self) -> i64 {
        self.index
    }

    /// Current segment index and byte offset filled so far, like Go's
    /// `WL.LastSegmentAndOffset`. After [`Self::close`], the offset is
    /// page-aligned.
    pub(crate) fn current_segment_and_offset(&self) -> (i64, i64) {
        let offset = (self.done_pages as u64) * (PAGE as u64) + (self.alloc as u64);
        (
            self.index,
            i64::try_from(offset).expect("WAL segment offset fits in i64"),
        )
    }

    /// Record compression configured on this writer.
    pub(crate) fn compression(&self) -> WalCompression {
        self.compression
    }

    /// Append records in order and write them to the file. A segment
    /// finished on the way is synced before returning.
    pub(crate) fn log(&mut self, records: &[Vec<u8>]) -> Result<()> {
        self.log_deferred(records)?;
        let result = self.sync_rotated();
        self.failed |= result.is_err();
        result
    }

    /// Like [`Self::log`], but a segment finished on the way is left for
    /// [`Self::take_rotated`] to sync, as Go syncs it in the background.
    pub(crate) fn log_deferred(&mut self, records: &[Vec<u8>]) -> Result<()> {
        if self.failed {
            return Err(ErrorKind::InvalidData("WAL writer failed earlier").into());
        }
        let result = records
            .iter()
            .try_for_each(|record| self.record(record))
            .and_then(|()| match self.alloc > 0 {
                true => self.flush(false),
                false => Ok(()),
            });
        self.failed = result.is_err();
        result
    }

    /// Flush the operating system's buffers for the finished segments not
    /// taken yet and the current one.
    pub(crate) fn sync(&mut self) -> Result<()> {
        if self.failed {
            return Err(ErrorKind::InvalidData("WAL writer failed earlier").into());
        }
        self.sync_rotated()?;
        self.file.sync_all()?;
        Ok(())
    }

    /// The finished segments not synced yet, oldest first, for the caller
    /// to sync without its lock, as Go syncs them in the background.
    pub(crate) fn take_rotated(&mut self) -> Vec<File> {
        std::mem::take(&mut self.rotated)
    }

    /// The finished segments waiting for a sync.
    #[cfg(test)]
    pub(crate) fn unsynced_segments(&self) -> usize {
        self.rotated.len()
    }

    // Sync the finished segments not taken yet, oldest first; a failed one
    // and the later ones stay.
    fn sync_rotated(&mut self) -> Result<()> {
        while let Some(file) = self.rotated.first() {
            file.sync_all()?;
            self.rotated.remove(0);
        }
        Ok(())
    }

    /// Sync the finished segments, pad the last page with zeros and sync,
    /// like Go's `Close`.
    pub(crate) fn close(&mut self) -> Result<()> {
        if self.failed {
            return Err(ErrorKind::InvalidData("WAL writer failed earlier").into());
        }
        self.sync_rotated()?;
        // An empty page must not be flushed: it would mark the segment done.
        if self.alloc > 0 {
            self.flush(true)?;
        }
        self.file.sync_all()?;
        Ok(())
    }

    fn full(&self) -> bool {
        PAGE - self.alloc < HEADER
    }

    fn record(&mut self, record: &[u8]) -> Result<()> {
        if self.full() {
            self.flush(true)?;
        }
        enum Source {
            Input,
            Scratch(usize),
            Oversized(Vec<u8>),
        }
        let (source, flag) = match self.compression {
            WalCompression::None => (Source::Input, 0),
            WalCompression::Snappy => {
                let max_len = snap::raw::max_compress_len(record.len());
                if max_len == 0 {
                    return Err(ErrorKind::InvalidData("Snappy compression failed").into());
                }
                let encoder = self.encoder.get_or_insert_with(snap::raw::Encoder::new);
                if max_len > MAX_RETAINED_COMPRESS_BYTES {
                    // Use `compress_vec` for oversized records so Linux does not
                    // zero-fault untouched pages of a large worst-case buffer, and
                    // keep `self.compressed` bounded.
                    let compressed = encoder
                        .compress_vec(record)
                        .map_err(|_| ErrorKind::InvalidData("Snappy compression failed"))?;
                    match compressed.len() < record.len() {
                        true => (Source::Oversized(compressed), SNAPPY),
                        false => (Source::Input, 0),
                    }
                } else {
                    if self.compressed.len() < max_len {
                        if max_len > self.compressed.capacity() {
                            let target = self
                                .compressed
                                .capacity()
                                .saturating_mul(2)
                                .max(max_len)
                                .min(MAX_RETAINED_COMPRESS_BYTES);
                            self.compressed
                                .try_reserve_exact(target - self.compressed.len())
                                .map_err(|_| ErrorKind::AllocationFailed)?;
                        }
                        self.compressed.resize(max_len, 0);
                    }
                    let written = encoder
                        .compress(record, &mut self.compressed[..max_len])
                        .map_err(|_| ErrorKind::InvalidData("Snappy compression failed"))?;
                    // Like Go, keep records that compression does not shrink.
                    match written < record.len() {
                        true => (Source::Scratch(written), SNAPPY),
                        false => (Source::Input, 0),
                    }
                }
            }
            WalCompression::Zstd => {
                if record.len() <= MIN_ZSTD_FRAME_BYTES {
                    (Source::Input, 0)
                } else {
                    let encoder = self.zstd.get_or_insert_with(ZstdEncoder::new);
                    let scratch = std::mem::take(&mut self.compressed);
                    let output = encoder.compress(record, scratch)?;
                    // Workaround for ruzstd 0.9.0: a 1-byte trailing block
                    // creates a 1-slot SuffixStore (`len_log == 0`) that panics
                    // with shift overflow if reused on a later frame.
                    if record.len() % ZSTD_MATCHER_SLICE_BYTES == 1 {
                        self.zstd = None;
                    }
                    // Like Go, keep records that compression does not shrink.
                    if output.len() < record.len() {
                        if output.capacity() > MAX_RETAINED_COMPRESS_BYTES {
                            (Source::Oversized(output), ZSTD)
                        } else {
                            let written = output.len();
                            self.compressed = output;
                            (Source::Scratch(written), ZSTD)
                        }
                    } else {
                        if output.capacity() <= MAX_RETAINED_COMPRESS_BYTES {
                            self.compressed = output;
                        }
                        (Source::Input, 0)
                    }
                }
            }
        };
        let total_len = match &source {
            Source::Input => record.len(),
            Source::Scratch(written) => *written,
            Source::Oversized(buf) => buf.len(),
        };
        // Free space in this page and the remaining pages of the segment.
        // Signed, like Go: a segment whose pages are all done has no room.
        // i128 holds any segment size, where isize overflows above isize::MAX.
        let pages = self.pages_per_segment as i128 - self.done_pages as i128 - 1;
        let left = (PAGE - self.alloc - HEADER) as i128 + (PAGE - HEADER) as i128 * pages;
        if total_len as i128 > left {
            self.rotate()?;
        }
        let mut offset = 0;
        let mut first = true;
        // One pass even for an empty record, which becomes a zero-length fragment.
        while first || offset < total_len {
            let length = (total_len - offset).min(PAGE - self.alloc - HEADER);
            let part = match &source {
                Source::Input => &record[offset..offset + length],
                Source::Scratch(_) => &self.compressed[offset..offset + length],
                Source::Oversized(buf) => &buf[offset..offset + length],
            };
            let last = offset + length == total_len;
            let kind = match (first, last) {
                (true, true) => FULL,
                (false, true) => LAST,
                (true, false) => FIRST,
                (false, false) => MIDDLE,
            };
            let header = &mut self.page[self.alloc..self.alloc + HEADER];
            header[0] = kind | flag;
            header[1..3].copy_from_slice(&(length as u16).to_be_bytes());
            header[3..7].copy_from_slice(&crc32c::crc32c(part).to_be_bytes());
            let start = self.alloc + HEADER;
            self.page[start..start + length].copy_from_slice(part);
            self.alloc = start + length;
            if self.full() {
                self.flush(true)?;
            }
            offset += length;
            first = false;
        }
        Ok(())
    }

    // Write the unflushed part of the page; a cleared page is zero-padded.
    fn flush(&mut self, clear: bool) -> Result<()> {
        let clear = clear || self.full();
        if clear {
            self.page[self.alloc..].fill(0);
            self.alloc = PAGE;
        }
        self.file.write_all(&self.page[self.flushed..self.alloc])?;
        self.flushed = self.alloc;
        if clear {
            self.alloc = 0;
            self.flushed = 0;
            self.done_pages += 1;
        }
        Ok(())
    }

    /// Start the next segment, like Go's `NextSegment`, and sync the
    /// finished one before returning.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn next_segment(&mut self) -> Result<()> {
        self.rotate()?;
        let result = self.sync_rotated();
        self.failed |= result.is_err();
        result
    }

    /// Start the next segment and keep the finished one in `rotated` so the
    /// caller can sync it outside the write lock via [`Self::take_rotated`].
    pub(crate) fn next_segment_deferred(&mut self) -> Result<()> {
        self.rotate()
    }

    // Start the next segment and keep the finished one in `rotated`. Like a
    // failed write, a failure leaves the segments in an unknown state, so
    // it refuses later writes; so does an earlier failure, whose partial
    // page must not be flushed.
    fn rotate(&mut self) -> Result<()> {
        if self.failed {
            return Err(ErrorKind::InvalidData("WAL writer failed earlier").into());
        }
        let result = self.start_next_segment();
        self.failed |= result.is_err();
        result
    }

    fn start_next_segment(&mut self) -> Result<()> {
        if self.alloc > 0 {
            self.flush(true)?;
        }
        let index = self
            .index
            .checked_add(1)
            .ok_or(ErrorKind::InvalidData("segment index overflow"))?;
        // A large batch can finish many segments: keep a bounded number of
        // files open, syncing the older ones now.
        if self.rotated.len() >= MAX_DEFERRED_SEGMENTS {
            self.sync_rotated()?;
        }
        self.rotated
            .try_reserve(1)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        let next = create_segment(&self.dir, index)?;
        // Go syncs the previous segment asynchronously; the caller syncs it.
        let previous = std::mem::replace(&mut self.file, next);
        self.rotated.push(previous);
        self.index = index;
        self.done_pages = 0;
        Ok(())
    }
}

/// Repair a WAL or WBL directory like Go `wlog.WL.Repair`, discarding everything
/// from the corruption on.
///
/// Every segment after `segment` is deleted, then `segment` is rewritten with
/// its records that end before `offset`, re-encoded with `compression`, and
/// its last page padded. The caller starts writing at `segment + 1`, as Go
/// does. `max_record_bytes` must be the replay's record limit.
///
/// Replay read `segment` from byte `start`, the chunk snapshot position or
/// zero, and `offset` is the absolute byte offset in `segment` where replay
/// failed. The first `start` bytes are kept as they are, and rewritten records
/// stay aligned to real 32 KiB page boundaries so the snapshot position still
/// starts the kept records. Go instead re-encodes the whole segment from zero,
/// which loses the records replay kept and can move the snapshot position.
///
/// Go renames the corrupt segment to `.repair` first, so a crash before the
/// rewrite completes loses the records it kept, and it never syncs the
/// rewritten segment. This first stages the new contents in `.repair`,
/// syncs it and reads it back; nothing is deleted until that succeeded. Then
/// the later segments are deleted, newest first so the remaining indexes
/// stay contiguous, the directory synced so they cannot reappear behind a
/// repaired segment, and `.repair` renamed over the segment and the
/// directory synced again. Every crash leaves either the corrupt segment,
/// which the next opening repairs again, or the repaired one. Like Go's
/// rename, staging replaces an existing `.repair` entry.
pub(crate) fn repair(
    dir: &Path,
    segment: i64,
    start: u64,
    offset: u64,
    compression: WalCompression,
    max_record_bytes: usize,
) -> Result<()> {
    repair_with(
        dir,
        segment,
        start,
        offset,
        compression,
        max_record_bytes,
        // Read like replay, which zero-pads a segment ending inside its last page.
        |path| {
            let segment = crate::WalSegment::open(path)?;
            Ok(Box::new(crate::WalSegmentsReader::new(vec![segment])))
        },
    )
}

/// [`repair`] reading the corrupt segment through `open`.
fn repair_with(
    dir: &Path,
    segment: i64,
    start: u64,
    offset: u64,
    compression: WalCompression,
    max_record_bytes: usize,
    open: impl FnOnce(&Path) -> Result<Box<dyn std::io::Read>>,
) -> Result<()> {
    if segment < 0 {
        return Err(ErrorKind::InvalidData("WAL corruption without a segment").into());
    }
    let later: Vec<PathBuf> = crate::wal_dir::refs_or_empty(dir)?
        .into_iter()
        .filter(|reference| reference.index > segment)
        .map(|reference| reference.path)
        .collect();
    let name = dir.join(format!("{segment:08}"));
    let mut temporary = name.clone().into_os_string();
    temporary.push(".repair");
    let temporary = PathBuf::from(temporary);
    let source = open(&name)?;
    match std::fs::symlink_metadata(&temporary) {
        Ok(_) => remove_entry(&temporary)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let staged = stage(
        &temporary,
        source,
        start,
        offset,
        compression,
        max_record_bytes,
    );
    if let Err(error) = staged {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    // Newest first, unlike Go: a crash or failure halfway leaves contiguous
    // indexes, which the next opening needs to replay and repair again.
    for path in later.iter().rev() {
        remove_entry(path)?;
    }
    crate::head::live::sync_dir(dir)?;
    // A directory segment Go read as corrupt was empty: os.Remove succeeded.
    if std::fs::symlink_metadata(&name).is_ok_and(|metadata| metadata.is_dir()) {
        std::fs::remove_dir(&name)?;
    }
    std::fs::rename(&temporary, &name)?;
    crate::head::live::sync_dir(dir)?;
    Ok(())
}

/// Repair a damaged WAL segment that was previously rewritten with legacy
/// snapshot-relative page framing after an unaligned chunk snapshot `start`:
/// keeps `[0..start]` verbatim, reads kept records ending before absolute
/// `offset` with snapshot-relative framing, rewrites them aligned to real
/// 32 KiB page boundaries, and deletes later segments.
pub(crate) fn repair_legacy_snapshot_segment(
    dir: &Path,
    segment: i64,
    start: u64,
    offset: u64,
    compression: WalCompression,
    max_record_bytes: usize,
) -> Result<()> {
    if segment < 0 {
        return Err(ErrorKind::InvalidData("WAL corruption without a segment").into());
    }
    let later: Vec<PathBuf> = crate::wal_dir::refs_or_empty(dir)?
        .into_iter()
        .filter(|reference| reference.index > segment)
        .map(|reference| reference.path)
        .collect();
    let name = dir.join(format!("{segment:08}"));
    let mut temporary = name.clone().into_os_string();
    temporary.push(".repair");
    let temporary = PathBuf::from(temporary);
    match std::fs::symlink_metadata(&temporary) {
        Ok(_) => remove_entry(&temporary)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if let Err(error) = stage_legacy_repair(
        &temporary,
        &name,
        start,
        offset,
        compression,
        max_record_bytes,
    ) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    for path in later.iter().rev() {
        remove_entry(path)?;
    }
    crate::head::live::sync_dir(dir)?;
    if std::fs::symlink_metadata(&name).is_ok_and(|metadata| metadata.is_dir()) {
        std::fs::remove_dir(&name)?;
    }
    std::fs::rename(&temporary, &name)?;
    crate::head::live::sync_dir(dir)?;
    Ok(())
}

fn stage_legacy_repair(
    temporary: &Path,
    name: &Path,
    start: u64,
    offset: u64,
    compression: WalCompression,
    max_record_bytes: usize,
) -> Result<()> {
    use std::io::{Read, Seek};
    let mut source = crate::WalSegment::open(name)?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(temporary)?;
    if std::io::copy(&mut (&mut source).take(start), &mut file)? != start {
        return Err(ErrorKind::InvalidData(
            "WAL segment ended before its chunk snapshot position during repair",
        )
        .into());
    }
    let mut reader = crate::WalReader::with_max_record_bytes(
        crate::WalSegmentsReader::new(vec![source]),
        max_record_bytes,
    );
    let mut done = false;
    let records = std::iter::from_fn(|| {
        if done {
            return None;
        }
        let next = reader.next();
        let before = start.saturating_add(reader.offset()) < offset;
        match next {
            Some(Ok(record)) if before => Some(Ok(record)),
            Some(Err(error)) if before => {
                done = true;
                Some(Err(error))
            }
            None if before => {
                done = true;
                Some(Err(ErrorKind::InvalidData(
                    "WAL segment ended before its corruption during repair",
                )
                .into()))
            }
            _ => None,
        }
    });
    let checksums = WalWriter::rewrite(
        file,
        start,
        records,
        effective_compression(compression, max_record_bytes),
    )?;
    let mut written = File::open(temporary)?;
    written.seek(std::io::SeekFrom::Start(start))?;
    let mut written = crate::WalReader::with_offset(written, start, max_record_bytes);
    let mut read = Vec::with_capacity(checksums.len());
    for record in &mut written {
        read.push(crc32c::crc32c(&record?));
    }
    if read != checksums {
        return Err(ErrorKind::InvalidData("repaired WAL segment does not read back").into());
    }
    Ok(())
}

/// Migrate a WAL segment previously rewritten with snapshot-relative page
/// framing (by an older `tsdb.rs` repair at an unaligned chunk snapshot offset
/// `start`) to real 32 KiB page alignment, preserving `[0..start]` and leaving
/// all later segments untouched.
pub(crate) fn migrate_legacy_snapshot_segment(
    dir: &Path,
    segment: i64,
    start: u64,
    compression: WalCompression,
    max_record_bytes: usize,
) -> Result<()> {
    if segment < 0 {
        return Err(ErrorKind::InvalidData("WAL migration without a segment").into());
    }
    let name = dir.join(format!("{segment:08}"));
    let mut temporary = name.clone().into_os_string();
    temporary.push(".repair");
    let temporary = PathBuf::from(temporary);
    match std::fs::symlink_metadata(&temporary) {
        Ok(_) => remove_entry(&temporary)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if let Err(error) = stage_migration(&temporary, &name, start, compression, max_record_bytes) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    std::fs::rename(&temporary, &name)?;
    crate::head::live::sync_dir(dir)?;
    Ok(())
}

fn stage_migration(
    temporary: &Path,
    name: &Path,
    start: u64,
    compression: WalCompression,
    max_record_bytes: usize,
) -> Result<()> {
    use std::io::{Read, Seek};
    let mut source = crate::WalSegment::open(name)?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(temporary)?;
    if std::io::copy(&mut (&mut source).take(start), &mut file)? != start {
        return Err(ErrorKind::InvalidData(
            "WAL segment ended before its chunk snapshot position during migration",
        )
        .into());
    }
    let reader = crate::WalReader::with_max_record_bytes(
        crate::WalSegmentsReader::new(vec![source]),
        max_record_bytes,
    );
    let checksums = WalWriter::rewrite(
        file,
        start,
        reader,
        effective_compression(compression, max_record_bytes),
    )?;
    let mut written = File::open(temporary)?;
    written.seek(std::io::SeekFrom::Start(start))?;
    let mut written = crate::WalReader::with_offset(written, start, max_record_bytes);
    let mut read = Vec::with_capacity(checksums.len());
    for record in &mut written {
        read.push(crc32c::crc32c(&record?));
    }
    if read != checksums {
        return Err(ErrorKind::InvalidData("migrated WAL segment does not read back").into());
    }
    Ok(())
}

/// Copy the first `start` bytes of `source` to `temporary`, then write the
/// records after them that end before the absolute segment `offset`, sync
/// it and check that it reads back to the same records.
fn stage(
    temporary: &Path,
    mut source: Box<dyn std::io::Read>,
    start: u64,
    offset: u64,
    compression: WalCompression,
    max_record_bytes: usize,
) -> Result<()> {
    use std::io::{Read, Seek};
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(temporary)?;
    // Replay skipped the bytes before the snapshot position without reading
    // them as records; keep them unchanged.
    if std::io::copy(&mut (&mut source).take(start), &mut file)? != start {
        return Err(ErrorKind::InvalidData(
            "WAL segment ended before its chunk snapshot position during repair",
        )
        .into());
    }
    // Replay read every record before the corruption, which is where its
    // reader failed or the record ending there that failed to decode. An
    // error or the end of the segment before it means the segment changed or
    // cannot be read now; it fails the repair instead of truncating there.
    let mut reader = crate::WalReader::with_offset(source, start, max_record_bytes);
    let mut done = false;
    let records = std::iter::from_fn(|| {
        if done {
            return None;
        }
        let next = reader.next();
        let before = reader.offset() < offset;
        match next {
            Some(Ok(record)) if before => Some(Ok(record)),
            Some(Err(error)) if before => {
                done = true;
                Some(Err(error))
            }
            None if before => {
                done = true;
                Some(Err(ErrorKind::InvalidData(
                    "WAL segment ended before its corruption during repair",
                )
                .into()))
            }
            _ => None,
        }
    });
    let checksums = WalWriter::rewrite(
        file,
        start,
        records,
        effective_compression(compression, max_record_bytes),
    )?;
    let mut written = File::open(temporary)?;
    written.seek(std::io::SeekFrom::Start(start))?;
    let mut written = crate::WalReader::with_offset(written, start, max_record_bytes);
    let mut read = Vec::with_capacity(checksums.len());
    for record in &mut written {
        read.push(crc32c::crc32c(&record?));
    }
    if read != checksums {
        return Err(ErrorKind::InvalidData("repaired WAL segment does not read back").into());
    }
    Ok(())
}

// Go's os.Remove: files and symlinks themselves, or empty directories.
fn remove_entry(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path)?.is_dir() {
        true => std::fs::remove_dir(path)?,
        false => std::fs::remove_file(path)?,
    }
    Ok(())
}

fn create_segment(dir: &Path, index: i64) -> Result<File> {
    if index < 0 {
        return Err(ErrorKind::InvalidData("negative WAL segment index").into());
    }
    Ok(OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(dir.join(format!("{index:08}")))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WalReader, WalSegmentsReader};

    fn read_all(dir: &Path) -> Vec<Vec<u8>> {
        WalReader::new(WalSegmentsReader::open(dir).unwrap())
            .map(Result::unwrap)
            .collect()
    }

    fn records() -> Vec<Vec<u8>> {
        // Sizes around page and header boundaries, an empty record and a large one.
        let mut sizes = vec![0, 1, PAGE - HEADER, PAGE - HEADER - 1, PAGE - HEADER + 1];
        sizes.extend([3 * PAGE + 17, 100, PAGE - 2 * HEADER, 5]);
        sizes
            .into_iter()
            .enumerate()
            .map(|(seed, size)| {
                (0..size)
                    .map(|byte| (byte.wrapping_mul(31) ^ (seed * 7)) as u8)
                    .collect()
            })
            .collect()
    }

    #[test]
    fn written_records_read_back_in_order_across_calls_and_compressions() -> Result<()> {
        for compression in [
            WalCompression::None,
            WalCompression::Snappy,
            WalCompression::Zstd,
        ] {
            let dir = tempdir();
            let mut writer = WalWriter::create(&dir, 0, DEFAULT_WAL_SEGMENT_SIZE, compression)?;
            let records = records();
            // Partial pages are written by each call, then continued by the next.
            for record in &records {
                writer.log(std::slice::from_ref(record))?;
                let read = read_all(&dir);
                assert_eq!(read.last(), Some(record));
            }
            writer.log(&records)?;
            writer.close()?;
            let read = read_all(&dir);
            assert_eq!(read.len(), 2 * records.len());
            assert_eq!(read[records.len()..], records[..]);
            assert_eq!(
                std::fs::metadata(dir.join("00000000"))?.len() % PAGE as u64,
                0
            );
        }
        Ok(())
    }

    // Go's `log` keeps a Snappy record only when it is strictly smaller
    // (`len(compressed) < len(rec)`); one of equal size is stored raw.
    #[test]
    fn snappy_keeps_only_records_that_shrink() -> Result<()> {
        let compressed_len = |record: &[u8]| {
            snap::raw::Encoder::new()
                .compress_vec(record)
                .unwrap()
                .len()
        };
        // Six zeros then 121..=131: Snappy (Go and `snap`) encodes these 17
        // bytes in exactly 17.
        let equal: Vec<u8> = std::iter::repeat_n(0, 6).chain(121..=131).collect();
        assert_eq!(equal.len(), 17);
        assert_eq!(compressed_len(&equal), equal.len());
        let smaller = vec![7u8; 1000];
        assert!(compressed_len(&smaller) < smaller.len());
        for (record, flag) in [(&equal, 0), (&smaller, SNAPPY)] {
            let dir = tempdir();
            let mut writer = WalWriter::create(&dir, 0, PAGE, WalCompression::Snappy)?;
            writer.log(std::slice::from_ref(record))?;
            writer.close()?;
            let segment = std::fs::read(dir.join("00000000"))?;
            assert_eq!(segment[0], FULL | flag, "record of {} bytes", record.len());
            if flag == 0 {
                assert_eq!(&segment[HEADER..HEADER + record.len()], &record[..]);
            }
            assert_eq!(read_all(&dir), vec![record.clone()]);
        }
        Ok(())
    }

    // Go's `log` keeps a Zstd record only when it is strictly smaller
    // (`len(compressed) < len(rec)`); otherwise it stores the raw bytes.
    #[test]
    fn zstd_keeps_only_records_that_shrink() -> Result<()> {
        let small_raw = b"tiny".to_vec();
        let compressible = vec![7u8; 4096];
        for (record, flag) in [(&small_raw, 0), (&compressible, ZSTD)] {
            let dir = tempdir();
            let mut writer = WalWriter::create(&dir, 0, PAGE, WalCompression::Zstd)?;
            writer.log(std::slice::from_ref(record))?;
            writer.close()?;
            let segment = std::fs::read(dir.join("00000000"))?;
            assert_eq!(segment[0], FULL | flag, "record of {} bytes", record.len());
            if flag == 0 {
                assert_eq!(&segment[HEADER..HEADER + record.len()], &record[..]);
            }
            assert_eq!(read_all(&dir), vec![record.clone()]);
        }
        // Oversized records do not pin large scratch buffers in the writer, and
        // a 128 KiB + 1 byte record followed by another compressible record
        // must not trip ruzstd's 1-slot suffix store reuse bug.
        let dir = tempdir();
        let mut writer =
            WalWriter::create(&dir, 0, DEFAULT_WAL_SEGMENT_SIZE, WalCompression::Zstd)?;
        let trailing_one: Vec<u8> = (0..ZSTD_MATCHER_SLICE_BYTES + 1)
            .map(|i| (i % 29) as u8)
            .collect();
        let oversized: Vec<u8> = (0..MAX_RETAINED_COMPRESS_BYTES + 4096)
            .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
            .collect();
        writer.log(&[
            trailing_one.clone(),
            oversized.clone(),
            compressible.clone(),
        ])?;
        assert!(writer.compressed.capacity() <= MAX_RETAINED_COMPRESS_BYTES);
        writer.close()?;
        assert_eq!(read_all(&dir), vec![trailing_one, oversized, compressible]);
        Ok(())
    }

    #[test]
    fn deferred_rotation_leaves_the_finished_segment_to_the_caller() -> Result<()> {
        let dir = tempdir();
        let mut writer = WalWriter::create(&dir, 0, PAGE, WalCompression::None)?;
        writer.log_deferred(&[vec![1; 100]])?;
        // The record does not fit in the one-page segment 0 anymore.
        writer.log_deferred(&[vec![2; PAGE - HEADER]])?;
        assert_eq!(writer.segment(), 1);
        assert_eq!(writer.unsynced_segments(), 1);
        let rotated = writer.take_rotated();
        assert_eq!(rotated.len(), 1);
        assert_eq!(writer.unsynced_segments(), 0);
        for file in &rotated {
            file.sync_all()?;
        }
        // Every other path syncs what it finished before returning.
        writer.log(&[vec![3; PAGE - HEADER]])?;
        assert_eq!(writer.segment(), 2);
        assert_eq!(writer.unsynced_segments(), 0);
        // Sync, next_segment and close sync what was not taken.
        writer.log_deferred(&[vec![4; PAGE - HEADER]])?;
        assert_eq!(writer.unsynced_segments(), 1);
        writer.sync()?;
        assert_eq!(writer.unsynced_segments(), 0);
        writer.log_deferred(&[vec![5; PAGE - HEADER]])?;
        assert_eq!(writer.unsynced_segments(), 1);
        writer.next_segment()?;
        assert_eq!(writer.segment(), 5);
        assert_eq!(writer.unsynced_segments(), 0);
        writer.log_deferred(&[vec![6; PAGE - HEADER]])?;
        writer.log_deferred(&[vec![7; PAGE - HEADER]])?;
        assert_eq!(writer.unsynced_segments(), 1);
        writer.close()?;
        assert_eq!(writer.unsynced_segments(), 0);
        let mut expected = vec![vec![1u8; 100]];
        expected.extend((2..=7).map(|byte| vec![byte; PAGE - HEADER]));
        assert_eq!(read_all(&dir), expected);
        Ok(())
    }

    // One batch finishing many segments must not keep a file open for each.
    #[test]
    fn deferred_rotation_keeps_a_bounded_number_of_files() -> Result<()> {
        let dir = tempdir();
        let mut writer = WalWriter::create(&dir, 0, PAGE, WalCompression::None)?;
        let records: Vec<Vec<u8>> = (0..20).map(|byte| vec![byte; PAGE - HEADER]).collect();
        writer.log_deferred(&records)?;
        assert!(writer.segment() >= 19);
        assert!(writer.unsynced_segments() <= MAX_DEFERRED_SEGMENTS);
        writer.close()?;
        assert_eq!(read_all(&dir), records);
        Ok(())
    }

    // Go's NextSegment fails the WAL; so must a failed cut here, or the
    // next one fails on the segment it created without disabling writes.
    #[test]
    fn a_failed_segment_cut_refuses_later_writes() -> Result<()> {
        let dir = tempdir();
        // Room for the next record in segment 0 after the cut padded a page.
        let mut writer = WalWriter::create(&dir, 0, 2 * PAGE, WalCompression::None)?;
        writer.log(&[vec![1; 10]])?;
        std::fs::write(dir.join("00000001"), b"")?;
        writer.next_segment().unwrap_err();
        assert_eq!(writer.segment(), 0);
        writer.log(&[vec![2; 10]]).unwrap_err();
        writer.next_segment().unwrap_err();
        writer.sync().unwrap_err();
        Ok(())
    }

    // After a failed write, the partial page holds bytes in an unknown
    // state: cutting a segment must not flush it.
    #[test]
    fn a_failed_write_refuses_a_segment_cut() -> Result<()> {
        let dir = tempdir();
        let segment = dir.join("00000000");
        let mut writer = WalWriter::create(&dir, 0, PAGE, WalCompression::None)?;
        writer.log(&[vec![1; 10]])?;
        // A read-only handle fails the write, then the file works again.
        writer.file = File::open(&segment)?;
        writer.log(&[vec![2; 10]]).unwrap_err();
        writer.file = OpenOptions::new().append(true).open(&segment)?;
        let written = std::fs::read(&segment)?;
        writer.next_segment().unwrap_err();
        assert!(!dir.join("00000001").exists());
        assert_eq!(std::fs::read(&segment)?, written);
        Ok(())
    }

    #[test]
    fn records_do_not_cross_segments() -> Result<()> {
        let dir = tempdir();
        let mut writer = WalWriter::create(&dir, 3, 2 * PAGE, WalCompression::None)?;
        let records = records();
        writer.log(&records)?;
        writer.close()?;
        assert!(writer.segment() > 3);
        assert_eq!(read_all(&dir), records);
        // Each segment decodes on its own: no fragment continues into the next.
        for entry in std::fs::read_dir(&dir)? {
            let segment = crate::WalSegment::open(entry?.path())?;
            for record in WalReader::new(WalSegmentsReader::new(vec![segment])) {
                record?;
            }
        }
        // A record larger than a whole segment still goes into one new segment.
        let dir = tempdir();
        let mut writer = WalWriter::create(&dir, 0, PAGE, WalCompression::None)?;
        writer.log(&[vec![1; 10], vec![2; 3 * PAGE]])?;
        assert_eq!(writer.segment(), 1);
        assert_eq!(read_all(&dir), vec![vec![1; 10], vec![2; 3 * PAGE]]);
        Ok(())
    }

    #[test]
    fn existing_segments_are_never_overwritten() {
        let dir = tempdir();
        std::fs::write(dir.join("00000000"), b"keep").unwrap();
        assert!(WalWriter::create(&dir, 0, PAGE, WalCompression::None).is_err());
        assert_eq!(std::fs::read(dir.join("00000000")).unwrap(), b"keep");
        assert!(WalWriter::create(&dir, 0, PAGE - 1, WalCompression::None).is_err());
    }

    pub(crate) fn tempdir() -> PathBuf {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "tsdb-rs-wal-writer-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Three segments of small records; returns the record end offsets of
    /// segment 1.
    fn repair_fixture(dir: &Path) -> Vec<u64> {
        for index in 0..3 {
            let mut writer = WalWriter::create(dir, index, PAGE, WalCompression::None).unwrap();
            let records: Vec<Vec<u8>> = (0..10u8).map(|i| vec![i; 100 + usize::from(i)]).collect();
            writer.log(&records).unwrap();
            writer.close().unwrap();
        }
        let mut reader = WalReader::new(File::open(dir.join("00000001")).unwrap());
        let mut ends = Vec::new();
        while let Some(record) = reader.next() {
            record.unwrap();
            ends.push(reader.offset());
        }
        ends
    }

    fn snapshot(dir: &Path) -> Vec<(std::ffi::OsString, Vec<u8>)> {
        let mut out: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), std::fs::read(entry.path()).unwrap())
            })
            .collect();
        out.sort();
        out
    }

    #[test]
    fn repair_keeps_records_before_corruption_and_deletes_later_segments() {
        let dir = tempdir();
        let ends = repair_fixture(&dir);
        repair(&dir, 1, 0, ends[4], WalCompression::None, 1 << 20).unwrap();
        let names: Vec<_> = snapshot(&dir).into_iter().map(|(name, _)| name).collect();
        assert_eq!(names, ["00000000", "00000001"]);
        let kept: Vec<_> = WalReader::new(File::open(dir.join("00000001")).unwrap())
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            kept,
            (0..4u8)
                .map(|i| vec![i; 100 + usize::from(i)])
                .collect::<Vec<_>>()
        );
    }

    // Unexpected failures while rereading the kept records fail the repair
    // before anything is deleted or renamed.
    #[test]
    fn repair_failures_before_corruption_change_nothing() {
        struct Failing(File, u64);
        impl std::io::Read for Failing {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.1 == 0 {
                    return Err(std::io::Error::other("injected read error"));
                }
                let limit = buf.len().min(self.1 as usize);
                let count = self.0.read(&mut buf[..limit])?;
                self.1 -= count as u64;
                Ok(count)
            }
        }
        let dir = tempdir();
        let ends = repair_fixture(&dir);
        let before = snapshot(&dir);
        // A read error after two records.
        let error = repair_with(&dir, 1, 0, ends[4], WalCompression::None, 1 << 20, |path| {
            Ok(Box::new(Failing(File::open(path)?, ends[1])))
        })
        .unwrap_err();
        assert!(error.to_string().contains("injected read error"), "{error}");
        assert_eq!(snapshot(&dir), before);
        // The segment ends before the corruption offset.
        let past = std::fs::metadata(dir.join("00000001")).unwrap().len() + 1;
        repair(&dir, 1, 0, past, WalCompression::None, 1 << 20).unwrap_err();
        assert_eq!(snapshot(&dir), before);
        // A record above replay's record limit.
        repair(&dir, 1, 0, ends[4], WalCompression::None, 50).unwrap_err();
        assert_eq!(snapshot(&dir), before);
        // The corrupt segment cannot be opened.
        repair(&dir, 5, 0, 0, WalCompression::None, 1 << 20).unwrap_err();
        assert_eq!(snapshot(&dir), before);
    }

    // A deletion stopped halfway, like a crash, must leave contiguous
    // segment indexes: the next opening refuses a gap before it can repair.
    #[test]
    fn repair_interrupted_deletion_keeps_segments_contiguous() {
        let dir = tempdir();
        let ends = repair_fixture(&dir);
        // A non-empty directory as segment 3 stops the deletion there.
        std::fs::create_dir(dir.join("00000003")).unwrap();
        std::fs::write(dir.join("00000003/file"), b"x").unwrap();
        repair(&dir, 0, 0, ends[4], WalCompression::None, 1 << 20).unwrap_err();
        let indexes: Vec<i64> = crate::wal_dir::wal_segment_refs(&dir)
            .unwrap()
            .into_iter()
            .map(|reference| reference.index)
            .collect();
        assert_eq!(indexes, [0, 1, 2, 3]);
    }

    #[test]
    fn snappy_writer_reuses_and_bounds_compression_buffer() {
        let dir = tempdir();
        let mut writer =
            WalWriter::create(&dir, 0, DEFAULT_WAL_SEGMENT_SIZE, WalCompression::Snappy).unwrap();
        let compressible_a = vec![b'a'; 8192];
        let compressible_b = vec![b'b'; 4096];
        let incompressible = b"xy".to_vec();
        let empty = Vec::new();
        let oversized = vec![b'z'; MAX_RETAINED_COMPRESS_BYTES + 1024];

        writer.log(std::slice::from_ref(&compressible_a)).unwrap();
        let ptr = writer.compressed.as_ptr();
        let cap = writer.compressed.capacity();
        let len = writer.compressed.len();
        assert!(cap >= snap::raw::max_compress_len(compressible_a.len()));
        // Subsequent records fitting the buffer reuse the initialized scratch without re-zeroing.
        writer
            .log(&[
                compressible_b.clone(),
                incompressible.clone(),
                empty.clone(),
            ])
            .unwrap();
        assert_eq!(writer.compressed.as_ptr(), ptr);
        assert_eq!(writer.compressed.capacity(), cap);
        assert_eq!(writer.compressed.len(), len);
        // An oversized record uses compress_vec directly without growing the reusable scratch.
        writer.log(std::slice::from_ref(&oversized)).unwrap();
        assert_eq!(writer.compressed.as_ptr(), ptr);
        assert_eq!(writer.compressed.capacity(), cap);
        // Subsequent normal records keep reusing the same scratch and round-trip cleanly.
        writer.log(std::slice::from_ref(&compressible_b)).unwrap();
        assert_eq!(writer.compressed.as_ptr(), ptr);
        writer.close().unwrap();

        assert_eq!(
            read_all(&dir),
            vec![
                compressible_a,
                compressible_b.clone(),
                incompressible,
                empty,
                oversized,
                compressible_b,
            ]
        );

        // A failed Snappy write of an oversized record also releases the scratch buffer.
        let path = dir.join("readonly");
        std::fs::write(&path, b"").unwrap();
        let mut failing = WalWriter {
            dir: dir.clone(),
            file: File::open(&path).unwrap(),
            index: 0,
            page: Box::new([0; PAGE]),
            alloc: 0,
            flushed: 0,
            done_pages: 0,
            pages_per_segment: DEFAULT_WAL_SEGMENT_SIZE / PAGE,
            compression: WalCompression::Snappy,
            encoder: Some(snap::raw::Encoder::new()),
            zstd: None,
            compressed: Vec::new(),
            failed: false,
            rotated: Vec::new(),
        };
        let huge_incompressible: Vec<u8> = (0..MAX_RETAINED_COMPRESS_BYTES + 4096)
            .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
            .collect();
        assert!(failing.log(&[huge_incompressible]).is_err());
        assert_eq!(failing.compressed.capacity(), 0);
    }
}
