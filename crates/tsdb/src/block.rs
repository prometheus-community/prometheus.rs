use crate::ErrorKind;
use std::{
    borrow::Cow,
    fs::{self, File},
    io::Read,
    iter::FusedIterator,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::storage::Bytes;

use crate::{
    ChunkMeta, ChunkRef, ChunkSamples, EncodedChunk, Error, FloatHistogram, Histogram, Index,
    Result, Sample, SampleValue, SeriesRef, ValueType,
    control::{MemoryReservation, QueryContext},
    decode::{Cursor, verify_crc},
    sample::{Held, Position},
    tombstones::{QueryIntervals, Tombstones},
};

/// Metadata from a block's `meta.json` file.
///
/// Includes all fields of the Prometheus block metadata schema. Extension fields
/// from other systems are ignored; this is not a lossless metadata rewriter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockMeta {
    /// Block's ULID in canonical uppercase form.
    pub ulid: String,
    /// Inclusive minimum timestamp, in milliseconds.
    pub min_time: i64,
    /// Exclusive maximum timestamp, in milliseconds.
    pub max_time: i64,
    /// Metadata schema version, currently 1.
    pub version: i64,
    /// Statistics recorded by the writer, before applying tombstones.
    pub stats: BlockStats,
    /// Compaction ancestry and writer-provided hints.
    pub compaction: BlockCompaction,
}

/// Writer-provided block statistics, which are not recomputed during opening.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockStats {
    /// Number of samples before deletions.
    pub num_samples: u64,
    /// Number of scalar samples before deletions.
    pub num_float_samples: u64,
    /// Number of native histogram samples before deletions.
    pub num_histogram_samples: u64,
    /// Number of series.
    pub num_series: u64,
    /// Number of chunks.
    pub num_chunks: u64,
    /// Writer-recorded number of tombstone intervals; not recomputed on opening.
    pub num_tombstones: u64,
}

/// A parent block's identity and half-open time range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockDesc {
    /// Parent block's ULID.
    pub ulid: String,
    /// Inclusive minimum timestamp, in milliseconds.
    pub min_time: i64,
    /// Exclusive maximum timestamp, in milliseconds.
    pub max_time: i64,
}

/// Writer-provided compaction history, including unknown hints in their original order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockCompaction {
    /// Maximum compaction depth among source blocks.
    pub level: i64,
    /// ULIDs of source head blocks, in the recorded order.
    pub sources: Vec<String>,
    /// Whether compaction marked this empty block for deletion.
    pub deletable: bool,
    /// Direct parent blocks, in the recorded order.
    pub parents: Vec<BlockDesc>,
    /// Whether a compaction attempt failed.
    pub failed: bool,
    /// Compaction annotations, including unrecognized strings.
    pub hints: Vec<String>,
}

impl BlockCompaction {
    /// Whether the block was created from out-of-order chunks.
    pub fn from_out_of_order(&self) -> bool {
        self.hints.iter().any(|hint| hint == "from-out-of-order")
    }

    /// Whether the block was created from stale series.
    pub fn from_stale_series(&self) -> bool {
        self.hints.iter().any(|hint| hint == "from-stale-series")
    }

    /// Whether the block was created from explicitly selected series references.
    pub fn from_selected_series(&self) -> bool {
        self.hints.iter().any(|hint| hint == "from-selected-series")
    }
}

/// A read-only, immutable Prometheus block directory.
///
/// Opening owns the index bytes and tombstones. Chunks are read on demand, one
/// chunk at a time. Files must remain unchanged while the block is in use; use
/// a snapshot or an offline copy, since concurrent changes are not coordinated.
/// Index v1/v2/v3, chunk segment v1, chunk encodings 1 through 6 and tombstones v1
/// are supported. Samples retain their value type and optional start timestamp.
#[derive(Debug)]
pub struct Block {
    path: PathBuf,
    segments: Vec<PathBuf>,
    // Buffered reads keep every segment open from `Block::open` until drop,
    // with its validated length, matching Go's `chunks.NewDirReader`.
    segment_files: Arc<[(File, u64)]>,
    size: u64,
    // Bytes of `meta.json` and `tombstones` included in `size`.
    meta_size: u64,
    tombstones_size: u64,
    meta: BlockMeta,
    // Shared with blocks that `with_tombstones` derives for deletions.
    index: Arc<Index>,
    tombstones: Tombstones,
    #[cfg(feature = "mmap")]
    mapped_segments: Option<Arc<[Bytes]>>,
}

// Bytes read at once from a chunk's offset: a typical XOR chunk with its
// length, encoding and checksum fits, so it costs one positioned read.
const BUFFERED_CHUNK_READ: usize = 512;

// The error `Read::read_exact` reports at end of file.
fn eof() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "failed to fill whole buffer",
    )
}

// Positioned `read_exact` that leaves no shared cursor, so `&File` suffices.
#[cfg(test)]
thread_local! {
    // Reads on this thread that reach this file offset fail, as a disk error
    // past the end of a chunk would.
    static FAIL_READS_FROM: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

pub(crate) fn read_exact_at(
    file: &File,
    mut buf: &mut [u8],
    mut offset: u64,
) -> std::io::Result<()> {
    #[cfg(test)]
    if FAIL_READS_FROM
        .with(std::cell::Cell::get)
        .is_some_and(|limit| offset + buf.len() as u64 > limit)
    {
        return Err(std::io::Error::other("injected read failure"));
    }
    while !buf.is_empty() {
        #[cfg(unix)]
        let read = std::os::unix::fs::FileExt::read_at(file, buf, offset);
        #[cfg(windows)]
        let read = std::os::windows::fs::FileExt::seek_read(file, buf, offset);
        match read {
            Ok(0) => return Err(eof()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

impl Block {
    fn segment_file(&self, sequence: usize) -> Result<(&File, u64)> {
        self.segment_files
            .get(sequence)
            .map(|(file, len)| (file, *len))
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, "missing chunk segment").into()
            })
    }

    /// Open one block directory containing `meta.json`, `index`, and `chunks/`.
    ///
    /// Validates metadata, chunk files and headers, index, then tombstones.
    /// Chunk payloads remain lazy. This does not replay the WAL or discover blocks.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let (meta, size) = Self::read_meta(path.as_ref())?;
        Self::open_with_meta(path.as_ref(), meta, size)
    }

    pub(crate) fn open_with_meta(path: &Path, mut meta: BlockMeta, size: u64) -> Result<Self> {
        let path = fs::canonicalize(path)?;
        let corrected_version = (meta.version == 2).then_some(2);
        meta.version = 1;
        let segments = SegmentFiles::open(&path)?;
        let data = fs::read(path.join("index"))?;
        nonempty_file(data.len() as u64)?;
        let index = Index::from_storage_version(Bytes::Owned(data), corrected_version)?;
        Self::open_with_index(path, index, meta, size, segments)
    }

    /// Open a block with memory-mapped index and chunk segments.
    ///
    /// Requires the `mmap` feature. All segment files are mapped at open; sample
    /// decoders borrow mapped bytes without copying the encoded chunk. Metadata
    /// and tombstones are read into owned memory. Mappings are released on drop.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the index and chunk segment files cannot be
    /// modified or truncated, by this or any other process, from before this
    /// call until the returned block and every value borrowing it are dropped.
    /// An offline directory alone does not enforce this requirement. File locks
    /// and permissions are not acquired by this function. Use [`Self::open`]
    /// when the caller cannot guarantee immutability.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_mmap(path: impl AsRef<Path>) -> Result<Self> {
        let (meta, size) = Self::read_meta(path.as_ref())?;
        // SAFETY: The caller guarantees mapped-file immutability.
        unsafe { Self::open_mmap_with_meta(path.as_ref(), meta, size) }
    }

    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub(crate) unsafe fn open_mmap_with_meta(
        path: &Path,
        mut meta: BlockMeta,
        size: u64,
    ) -> Result<Self> {
        let path = fs::canonicalize(path)?;
        let corrected_version = (meta.version == 2).then_some(2);
        meta.version = 1;
        // SAFETY: The caller guarantees immutability of all mapped files.
        let segments = unsafe { SegmentFiles::open_mmap(&path)? };
        // SAFETY: The caller guarantees immutability of the index file.
        let data = unsafe { Bytes::map_file(&path.join("index"))? };
        nonempty_file(data.len() as u64)?;
        let index = Index::from_storage_version(data, corrected_version)?;
        Self::open_with_index(path, index, meta, size, segments)
    }

    pub(crate) fn read_meta(path: &Path) -> Result<(BlockMeta, u64)> {
        let (meta, size) = Self::read_discovery_meta(path)?;
        if meta.version != 1 {
            return Err(ErrorKind::UnsupportedVersion {
                format: "metadata",
                version: meta.version,
            }
            .into());
        }
        Ok((meta, size))
    }

    pub(crate) fn read_discovery_meta(path: &Path) -> Result<(BlockMeta, u64)> {
        let meta_bytes = fs::read(path.join("meta.json"))?;
        let meta = BlockMeta::from_json(&meta_bytes)?;
        if meta.version != 1 && meta.version != 2 {
            return Err(ErrorKind::UnsupportedVersion {
                format: "metadata",
                version: meta.version,
            }
            .into());
        }
        Ok((meta, meta_bytes.len() as u64))
    }

    fn open_with_index(
        path: PathBuf,
        index: Index,
        meta: BlockMeta,
        size: u64,
        segments: SegmentFiles,
    ) -> Result<Self> {
        let meta_size = size;
        let mut size = add_size(add_size(index.size(), size)?, segments.size)?;
        let mut tombstones_size = 0;
        let tombstones = match fs::read(path.join("tombstones")) {
            Ok(bytes) => {
                tombstones_size = bytes.len() as u64;
                size = add_size(size, tombstones_size)?;
                Tombstones::from_bytes(&bytes)?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Tombstones::default(),
            Err(error) => return Err(error.into()),
        };
        Ok(Self {
            path,
            segment_files: Arc::from(segments.files),
            segments: segments.paths,
            size,
            meta_size,
            tombstones_size,
            meta,
            index: Arc::new(index),
            tombstones,
            #[cfg(feature = "mmap")]
            mapped_segments: segments.mapped.map(Arc::from),
        })
    }

    // Bytes of `meta.json` as loaded or last written.
    pub(crate) fn meta_size(&self) -> u64 {
        self.meta_size
    }

    /// The same block files with rewritten `meta.json` and `tombstones`, as
    /// Go's `Block.Delete` leaves its block. The index and open segment files
    /// are shared; `self` keeps what it loaded.
    pub(crate) fn with_tombstones(
        &self,
        meta: BlockMeta,
        meta_size: u64,
        tombstones: Tombstones,
        tombstones_size: u64,
    ) -> Result<Self> {
        let size = self.size - self.meta_size - self.tombstones_size;
        let size = add_size(add_size(size, meta_size)?, tombstones_size)?;
        Ok(Self {
            path: self.path.clone(),
            segment_files: Arc::clone(&self.segment_files),
            segments: self.segments.clone(),
            size,
            meta_size,
            tombstones_size,
            meta,
            index: Arc::clone(&self.index),
            tombstones,
            #[cfg(feature = "mmap")]
            mapped_segments: self.mapped_segments.clone(),
        })
    }

    /// The same block with a rewritten `meta.json`, as Go's
    /// `setCompactionFailed` leaves it.
    pub(crate) fn with_meta(&self, meta: BlockMeta, meta_size: u64) -> Result<Self> {
        self.with_tombstones(
            meta,
            meta_size,
            self.tombstones.clone(),
            self.tombstones_size,
        )
    }

    /// Canonical directory path used to open this block.
    /// The directory name may differ from the normalized metadata ULID.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Validated numeric chunk segment paths discovered when opening this block.
    pub(crate) fn segment_paths(&self) -> &[PathBuf] {
        &self.segments
    }

    /// Return the writer's block metadata with canonical ULID strings.
    ///
    /// Store discovery interprets legacy metadata version 2 as version 1,
    /// correcting the associated index header in memory without changing files.
    pub fn meta(&self) -> &BlockMeta {
        &self.meta
    }

    /// Inspect labels and chunk metadata without reading sample data.
    pub fn index(&self) -> &Index {
        &self.index
    }

    /// Go `Block.GetSymbolTableSize`, see [`Index::symbol_table_size`].
    pub fn symbol_table_size(&self) -> u64 {
        self.index().symbol_table_size()
    }

    /// Borrow the normalized deletion intervals loaded when the block opened.
    pub fn tombstones(&self) -> &Tombstones {
        &self.tombstones
    }

    /// Total bytes of the index, metadata, tombstones and numeric chunk files.
    ///
    /// Cached when opening; excludes directory entries and unrelated files.
    /// Missing optional tombstones and empty chunk directories contribute zero bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Iterate non-deleted samples in the half-open interval `start..end`.
    ///
    /// References belong to this block's index. Labels can be filtered with
    /// ordinary iterator adapters over [`Index::series`]. Chunk decoding and I/O
    /// errors are yielded once, then the iterator terminates.
    pub fn samples(&self, reference: SeriesRef, range: Range<i64>) -> Result<Samples<'_>> {
        self.samples_inner(reference, range, None, false, false)
    }

    /// Iterate samples with integer histograms converted to floating counts.
    /// Scalars and native float histograms retain their types.
    pub fn float_histogram_samples(
        &self,
        reference: SeriesRef,
        range: Range<i64>,
    ) -> Result<Samples<'_>> {
        Ok(self
            .samples(reference, range)?
            .project_float_histograms(true))
    }

    pub(crate) fn samples_with_context(
        &self,
        reference: SeriesRef,
        range: Range<i64>,
        context: QueryContext,
        count_samples: bool,
    ) -> Result<Samples<'_>> {
        self.samples_with_trimming(reference, range, context, count_samples, false)
    }

    pub(crate) fn samples_with_trimming(
        &self,
        reference: SeriesRef,
        range: Range<i64>,
        context: QueryContext,
        count_samples: bool,
        disable_trimming: bool,
    ) -> Result<Samples<'_>> {
        self.samples_inner(
            reference,
            range,
            Some(context),
            count_samples,
            disable_trimming,
        )
    }

    /// Like [`Self::samples_with_trimming`] for a series whose chunk metadata
    /// was already decoded during selection, avoiding a second index decode.
    pub(crate) fn samples_for_chunks(
        &self,
        reference: SeriesRef,
        chunks: ChunkIter,
        range: Range<i64>,
        context: Option<QueryContext>,
        count_samples: bool,
        disable_trimming: bool,
    ) -> Result<Samples<'_>> {
        check_context(context.as_ref())?;
        let query_intervals = self.tombstones.query_intervals(
            reference,
            chunks.as_slice(),
            &range,
            disable_trimming,
            context.as_ref(),
        )?;
        Ok(Samples {
            poll: 0,
            tombstones: self.tombstones.intervals(reference),
            query_intervals,
            block: self,
            float_histograms: false,
            range,
            disable_trimming,
            seek_timestamp: None,
            chunks,
            current: None,
            filter: ChunkFilter::NONE,
            memory: None,
            context,
            count_samples,
            failed: false,
            error: None,
        })
    }

    fn samples_inner(
        &self,
        reference: SeriesRef,
        range: Range<i64>,
        context: Option<QueryContext>,
        count_samples: bool,
        disable_trimming: bool,
    ) -> Result<Samples<'_>> {
        check_context(context.as_ref())?;
        let metadata_memory = match &context {
            Some(context) => Some(context.reserve(self.index.series_memory_bound(reference)?)?),
            None => None,
        };
        let series = self.index.series_by_ref(reference)?;
        self.samples_for_chunks(
            reference,
            ChunkIter::owned(series.chunks, metadata_memory),
            range,
            context,
            count_samples,
            disable_trimming,
        )
    }

    pub(crate) fn chunk_overlaps(
        &self,
        reference: SeriesRef,
        chunk: &ChunkMeta,
        range: &Range<i64>,
    ) -> bool {
        // Go's closed-interval test with maxt = end - 1, also for empty ranges.
        chunk.max_time >= range.start
            && chunk.min_time < range.end
            && !self
                .tombstones
                .covers(reference.get(), chunk.min_time, chunk.max_time)
    }

    /// Whether a decoded sample is deleted under well-formed tombstones.
    ///
    /// Go applies only the tombstone and trimming intervals overlapping the
    /// chunk's metadata bounds, so samples a corrupt chunk decodes outside those
    /// bounds escape the other intervals. Within the bounds this is the plain test.
    pub(crate) fn deleted_in_chunk(
        intervals: Option<&crate::tombstones::IntervalSet>,
        (min_time, max_time): (i64, i64),
        range: &Range<i64>,
        disable_trimming: bool,
        timestamp: i64,
    ) -> bool {
        let trimmed = !disable_trimming
            && ((min_time < range.start && timestamp < range.start)
                || (max_time >= range.end && timestamp >= range.end));
        let Some(intervals) = intervals.filter(|i| !trimmed && i.covers(timestamp, timestamp))
        else {
            return trimmed;
        };
        // In bounds, the binary lookup suffices; only corrupt samples scan.
        (min_time..=max_time).contains(&timestamp)
            || intervals.as_slice().iter().any(|interval| {
                *interval.start() <= max_time
                    && *interval.end() >= min_time
                    && interval.contains(&timestamp)
            })
    }

    /// Read a complete encoded chunk by its block-local index reference.
    ///
    /// Verifies segment framing, encoding, payload header and CRC. Sample bodies
    /// are decoded lazily. Unlike Go, references into the 8-byte segment header
    /// are rejected and the encoding is checked before the CRC. Tombstones and time ranges are not applied. Mapped
    /// reads borrow bytes; buffered reads own them. Use `into_owned` to detach.
    pub fn chunk(&self, reference: ChunkRef) -> Result<EncodedChunk<'_>> {
        Ok(self.read_encoded_chunk(reference, None, false)?.0)
    }

    fn read_chunk(
        &self,
        reference: ChunkRef,
        context: Option<&QueryContext>,
    ) -> Result<(ChunkSamples<'_>, Option<MemoryReservation>)> {
        let (chunk, memory) = self.read_encoded_chunk(reference, context, true)?;
        Ok((chunk.into_samples()?, memory))
    }

    pub(crate) fn read_encoded_chunk(
        &self,
        reference: ChunkRef,
        context: Option<&QueryContext>,
        decode_workspace: bool,
    ) -> Result<(EncodedChunk<'_>, Option<MemoryReservation>)> {
        check_context(context)?;
        let raw = reference.get();
        let sequence = (raw >> 32) as usize;
        let offset = raw & 0xffff_ffff;
        if offset < 8 {
            return Err(ErrorKind::InvalidData("chunk reference points into header").into());
        }
        #[cfg(feature = "mmap")]
        if let Some(segments) = &self.mapped_segments {
            let segment = segments.get(sequence).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, "missing mapped chunk segment")
            })?;
            return mapped_chunk(segment, offset, context, decode_workspace);
        }
        let (file, file_len) = self.segment_file(sequence)?;
        // One positioned read covers the length varint, the encoding and, for
        // typical chunks, the payload and checksum too. Reading past the end
        // fails exactly where the former byte-wise reads failed.
        let mut head = [0u8; BUFFERED_CHUNK_READ];
        let mut buffered = usize::try_from(file_len.saturating_sub(offset))
            .unwrap_or(BUFFERED_CHUNK_READ)
            .min(BUFFERED_CHUNK_READ);
        if let Err(error) = read_exact_at(file, &mut head[..buffered], offset) {
            // The first read can reach past the chunk, where a disk error must
            // not fail it: read only the prefix, then the record's own bytes.
            let prefix = buffered.min(6);
            if prefix == buffered {
                return Err(error.into());
            }
            read_exact_at(file, &mut head[..prefix], offset)?;
            buffered = prefix;
        }
        let prefix = &head[..6];
        let available = buffered.min(6);
        let mut prefix_len = 0;
        // Missing bytes are reported like mapped reads report them.
        for &byte in &prefix[..5] {
            if prefix_len == available {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            prefix_len += 1;
            if byte < 0x80 {
                break;
            }
        }
        let length = Cursor::new(&prefix[..prefix_len]).uvarint()?;
        let remaining = file_len
            .checked_sub(offset + prefix_len as u64)
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
        validate_chunk_length(length, remaining)?;
        if prefix_len == available {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let encoding = [prefix[prefix_len]];
        validate_chunk_encoding(encoding[0], length)?;
        let length = usize::try_from(length)
            .map_err(|_| ErrorKind::InvalidData("chunk exceeds address space"))?;
        let memory = reserve_chunk(context, encoding[0], length, decode_workspace)?;
        // Lengths reach 512 MiB: a failed allocation is an error, not an abort.
        let mut payload = Vec::new();
        payload
            .try_reserve_exact(length + 1)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        payload.resize(length + 1, 0);
        payload[0] = encoding[0];
        let body = offset + prefix_len as u64 + 1;
        // Copy what the first read covered and read only the rest.
        let start = prefix_len + 1;
        let copied = buffered.saturating_sub(start).min(length);
        payload[1..1 + copied].copy_from_slice(&head[start..start + copied]);
        read_exact_at(file, &mut payload[1 + copied..], body + copied as u64)?;
        let mut checksum = [0; 4];
        let checksum_start = start + length;
        if checksum_start + 4 <= buffered {
            checksum.copy_from_slice(&head[checksum_start..checksum_start + 4]);
        } else {
            read_exact_at(file, &mut checksum, body + length as u64)?;
        }
        verify_crc(&payload, u32::from_be_bytes(checksum))?;
        check_context(context)?;
        Ok((
            EncodedChunk::from_storage(encoding[0], Cow::Owned(payload), 1)?,
            memory,
        ))
    }
}

// Go opens every selected file before validating any segment header.
struct SegmentFiles {
    paths: Vec<PathBuf>,
    files: Vec<(File, u64)>,
    size: u64,
    #[cfg(feature = "mmap")]
    mapped: Option<Vec<Bytes>>,
}
impl SegmentFiles {
    fn paths(root: &Path) -> Result<Vec<PathBuf>> {
        let mut paths = Vec::new();
        for entry in fs::read_dir(root.join("chunks"))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if !name.is_empty()
                && name.bytes().all(|b| b.is_ascii_digit())
                && name.parse::<u64>().is_ok()
            {
                paths.push(entry.path());
            }
        }
        paths.sort_unstable();
        Ok(paths)
    }

    fn open(root: &Path) -> Result<Self> {
        let paths = Self::paths(root)?;
        let mut files = Vec::with_capacity(paths.len());
        let mut size = 0;
        let mut header_error = None;
        for path in &paths {
            let mut file = File::open(path)?;
            let metadata = file.metadata()?;
            if !metadata.is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "chunk segment is not a regular file",
                )
                .into());
            }
            let len = metadata.len();
            nonempty_file(len)?;
            size = add_size(size, len)?;
            // Remember format errors while still checking later file access.
            // Only eight bytes are read; payload allocation stays lazy.
            let checked = if len < 8 {
                Err(ErrorKind::UnexpectedEof.into())
            } else {
                let mut header = [0; 8];
                file.read_exact(&mut header)?;
                validate_segment_header(&header)
            };
            if let Err(error) = checked {
                header_error.get_or_insert(error);
            } else {
                files.push((file, len));
            }
        }
        if let Some(error) = header_error {
            return Err(error);
        }
        Ok(Self {
            paths,
            files,
            size,
            #[cfg(feature = "mmap")]
            mapped: None,
        })
    }

    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    unsafe fn open_mmap(root: &Path) -> Result<Self> {
        let paths = Self::paths(root)?;
        let mut mapped = Vec::with_capacity(paths.len());
        let mut size = 0;
        for path in &paths {
            // SAFETY: The caller guarantees all segment files remain immutable.
            let bytes = unsafe { Bytes::map_file(path)? };
            nonempty_file(bytes.len() as u64)?;
            size = add_size(size, bytes.len() as u64)?;
            mapped.push(bytes);
        }
        for bytes in &mapped {
            validate_segment_header(bytes)?;
        }
        Ok(Self {
            paths,
            files: Vec::new(),
            size,
            mapped: Some(mapped),
        })
    }
}

fn nonempty_file(length: u64) -> Result<()> {
    if length == 0 {
        // Go cannot map an empty index or segment file.
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty index or chunk segment",
        )
        .into())
    } else {
        Ok(())
    }
}

fn add_size(current: u64, bytes: u64) -> Result<u64> {
    current
        .checked_add(bytes)
        .ok_or_else(|| crate::Error::from(ErrorKind::InvalidData("block size overflow")))
}

/// Chunk metadata sequence owned by one iterator or shared from selection.
pub(crate) enum ChunkIter {
    Owned {
        chunks: std::vec::IntoIter<ChunkMeta>,
        _memory: Option<MemoryReservation>,
    },
    Shared {
        chunks: Arc<Vec<ChunkMeta>>,
        next: usize,
        _memory: Option<Arc<MemoryReservation>>,
    },
}

impl ChunkIter {
    pub(crate) fn empty() -> Self {
        Self::Owned {
            chunks: Vec::new().into_iter(),
            _memory: None,
        }
    }

    pub(crate) fn owned(chunks: Vec<ChunkMeta>, memory: Option<MemoryReservation>) -> Self {
        Self::Owned {
            chunks: chunks.into_iter(),
            _memory: memory,
        }
    }

    pub(crate) fn shared(
        chunks: Arc<Vec<ChunkMeta>>,
        memory: Option<Arc<MemoryReservation>>,
    ) -> Self {
        Self::Shared {
            chunks,
            next: 0,
            _memory: memory,
        }
    }

    pub(crate) fn cloned(chunks: &[ChunkMeta], context: &QueryContext) -> Result<Self> {
        let bytes = chunks
            .len()
            .checked_mul(size_of::<ChunkMeta>())
            .ok_or_else(crate::error::allocation_failed)?;
        let memory = context.reserve(bytes)?;
        let mut copy = Vec::new();
        copy.try_reserve_exact(chunks.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        copy.extend_from_slice(chunks);
        Ok(Self::owned(copy, Some(memory)))
    }

    pub(crate) fn as_slice(&self) -> &[ChunkMeta] {
        match self {
            Self::Owned { chunks, .. } => chunks.as_slice(),
            Self::Shared { chunks, next, .. } => &chunks[*next..],
        }
    }
}

impl Iterator for ChunkIter {
    type Item = ChunkMeta;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Owned { chunks, .. } => chunks.next(),
            Self::Shared { chunks, next, .. } => {
                let chunk = *chunks.get(*next)?;
                *next += 1;
                Some(chunk)
            }
        }
    }
}

/// A fallible, fused iterator of non-deleted samples from one series.
///
/// Holds one encoded chunk and its decoder state. Histogram samples own their
/// buckets, so callers may retain them independently of subsequent iteration.
pub struct Samples<'a> {
    // Deadline polling, see `QueryContext::check_polled`.
    poll: u8,
    query_intervals: Option<Box<QueryIntervals>>,
    // This series' canonical intervals, looked up once rather than per sample.
    tombstones: Option<&'a crate::tombstones::IntervalSet>,
    float_histograms: bool,
    block: &'a Block,
    range: Range<i64>,
    disable_trimming: bool,
    seek_timestamp: Option<i64>,
    chunks: ChunkIter,
    current: Option<ChunkSamples<'a>>,
    filter: ChunkFilter<'a>,
    memory: Option<MemoryReservation>,
    context: Option<QueryContext>,
    count_samples: bool,
    failed: bool,
    // The error that ended `advance_kind`, until `take_error` claims it.
    error: Option<Error>,
}

impl<'a> Samples<'a> {
    pub(crate) fn empty(block: &'a Block, context: QueryContext) -> Self {
        Self {
            poll: 0,
            query_intervals: None,
            tombstones: None,
            float_histograms: false,
            block,
            range: 0..0,
            disable_trimming: false,
            seek_timestamp: None,
            chunks: ChunkIter::empty(),
            current: None,
            filter: ChunkFilter::NONE,
            memory: None,
            context: Some(context),
            count_samples: false,
            failed: false,
            error: None,
        }
    }

    pub(crate) fn project_float_histograms(mut self, enabled: bool) -> Self {
        self.float_histograms = enabled;
        self
    }

    /// Consume and return the first remaining sample at or after `timestamp`.
    ///
    /// Seeking moves forward only. A smaller target does not rewind, and the
    /// next call continues after the returned sample. Unlike Go `Seek`, which
    /// stays on a current sample already at or after the target, this always
    /// consumes a sample. Like Go, every selected
    /// chunk before the target is read and decoded, so a corrupt chunk fails the
    /// seek. Samples stay range-trimmed unless trimming was disabled.
    /// Reversed tombstones preserve Go's ordered cursor behavior: seeking can
    /// differ from iteration and ordinary range trimming. An error is returned
    /// once and permanently ends the iterator, including subsequent seeks.
    pub fn seek(&mut self, timestamp: i64) -> Option<Result<Sample<SampleValue>>> {
        if self.query_intervals.is_some() {
            // Preserve the consuming API: Go Next, then Go Seek on that cursor.
            // Skipped samples must not consume the caller's output quota.
            let count_samples = std::mem::replace(&mut self.count_samples, false);
            self.seek_timestamp = None;
            let result = self.seek_ordered_intervals(timestamp, true);
            self.count_samples = count_samples;
            if result.as_ref().is_some_and(Result::is_ok)
                && count_samples
                && let Some(context) = &self.context
                && let Err(error) = context.sample()
            {
                return self.fail(error);
            }
            return result;
        }
        // Go's Seek reads and decodes every selected chunk up to the target,
        // so corrupt payloads before it fail the seek instead of being skipped.
        self.seek_timestamp = Some(
            self.seek_timestamp
                .map_or(timestamp, |old| old.max(timestamp)),
        );
        self.next()
    }

    /// Go Seek alone, for a cursor positioned before `timestamp` in a merge.
    ///
    /// Go's chain iterator seeks positioned sources without an extra Next.
    /// Only reversed tombstones make this differ from the consuming [`Self::seek`].
    pub(crate) fn seek_from_current(
        &mut self,
        timestamp: i64,
    ) -> Option<Result<Sample<SampleValue>>> {
        if self.query_intervals.is_none() {
            return self.seek(timestamp);
        }
        let count_samples = std::mem::replace(&mut self.count_samples, false);
        let result = self.seek_ordered_intervals(timestamp, false);
        self.count_samples = count_samples;
        if result.as_ref().is_some_and(Result::is_ok)
            && count_samples
            && let Some(context) = &self.context
            && let Err(error) = context.sample()
        {
            return self.fail(error);
        }
        result
    }

    fn seek_ordered_intervals(
        &mut self,
        timestamp: i64,
        consume: bool,
    ) -> Option<Result<Sample<SampleValue>>> {
        let mut next = consume;
        loop {
            if next {
                let sample = match self.next() {
                    Some(Ok(sample)) => sample,
                    result => return result,
                };
                if sample.timestamp >= timestamp {
                    return Some(Ok(sample));
                }
            }
            next = true;
            // Advance the raw chunk cursor before applying DeletedIterator.Seek.
            // On exhaustion, Next initializes the following selected chunk.
            loop {
                if let Err(error) = check_context(self.context.as_ref()) {
                    return self.fail(error);
                }
                match self.current.as_mut().and_then(Iterator::next) {
                    Some(Ok(sample)) => {
                        if sample.timestamp < timestamp {
                            continue;
                        }
                        if !self
                            .query_intervals
                            .as_mut()
                            .expect("active chunk intervals")
                            .deleted_after_seek(sample.timestamp)
                        {
                            return Some(Ok(sample));
                        }
                        break;
                    }
                    Some(Err(error)) => return self.fail(error),
                    None => break,
                }
            }
        }
    }

    fn clear_chunk(&mut self) {
        self.current = None;
        self.filter = ChunkFilter::NONE;
        self.memory = None;
    }

    fn stop(&mut self) {
        self.failed = true;
        self.clear_chunk();
        self.chunks = ChunkIter::empty();
        self.query_intervals = None;
    }

    fn fail<T>(&mut self, error: Error) -> Option<Result<T>> {
        self.stop();
        Some(Err(error))
    }
}

impl Samples<'_> {
    /// Advance to the next visible sample without building its value.
    #[inline]
    pub(crate) fn advance(&mut self) -> Option<Result<Position>> {
        let kind = match self.advance_raw()? {
            Ok(kind) => kind,
            Err(error) => return Some(Err(error)),
        };
        let chunk = self.current.as_ref().expect("advanced chunk");
        Some(Ok(Position {
            timestamp: chunk.current_timestamp(),
            start_timestamp: chunk.current_start(),
            kind,
            float: chunk.current_float(),
        }))
    }

    /// Advance to the next visible sample, leaving it in the current chunk's
    /// decoder; the `current_*` accessors read it.
    #[inline]
    pub(crate) fn advance_raw(&mut self) -> Option<Result<ValueType>> {
        match self.advance_kind() {
            Some(kind) => Some(Ok(kind)),
            None => self.take_error().map(Err),
        }
    }

    /// The error that ended `advance_kind`, once.
    pub(crate) fn take_error(&mut self) -> Option<Error> {
        self.error.take()
    }

    // A failure ends iteration; `take_error` returns the error.
    #[cold]
    fn fail_kind(&mut self, error: Error) -> Option<ValueType> {
        self.stop();
        self.error = Some(error);
        None
    }

    /// `advance_raw` returning only the sample type, which fits a register;
    /// a `None` that ends iteration with an error leaves it for `take_error`.
    #[inline]
    pub(crate) fn advance_kind(&mut self) -> Option<ValueType> {
        if self.failed {
            return None;
        }
        loop {
            // Visible samples check the context below; skipped ones are
            // bounded by the chunk, which is checked before it is read.
            if let Some(item) = self.current.as_mut().and_then(ChunkSamples::step) {
                let kind = match item {
                    Ok(kind) => kind,
                    Err(error) => {
                        return self.fail_kind(error);
                    }
                };
                let timestamp = self
                    .current
                    .as_ref()
                    .expect("stepped chunk")
                    .current_timestamp();
                let visible = if let Some(intervals) = &mut self.query_intervals {
                    !intervals.deleted(timestamp)
                } else {
                    self.seek_timestamp.is_none_or(|time| timestamp >= time)
                        && !self.filter.deleted(&self.range, timestamp)
                };
                if visible {
                    // Cancellation is checked for every sample, the deadline
                    // every 64; Go checks neither while iterating.
                    if let Some(context) = &self.context {
                        let result = if self.count_samples {
                            context.sample_polled(&mut self.poll)
                        } else {
                            context.check_polled(&mut self.poll)
                        };
                        if let Err(error) = result {
                            return self.fail_kind(error);
                        }
                    }
                    return Some(kind);
                }
                continue;
            }
            self.clear_chunk();
            if let Err(error) = check_context(self.context.as_ref()) {
                return self.fail_kind(error);
            }
            let Some(chunk) = self.chunks.next() else {
                self.stop();
                return None;
            };
            // Same test as `Block::chunk_overlaps`, using the series' intervals
            // looked up once instead of the block's map per chunk.
            if chunk.max_time < self.range.start
                || chunk.min_time >= self.range.end
                || self
                    .tombstones
                    .is_some_and(|i| i.covers(chunk.min_time, chunk.max_time))
            {
                continue;
            }
            if let Some(intervals) = &mut self.query_intervals
                && let Err(error) = intervals.set_chunk(&chunk, self.context.as_ref())
            {
                return self.fail_kind(error);
            }
            match self
                .block
                .read_chunk(chunk.reference, self.context.as_ref())
            {
                Ok((samples, memory)) => {
                    self.current = Some(samples.project_float_histograms(self.float_histograms));
                    // Noncanonical intervals use the ordered cursor instead.
                    self.filter = ChunkFilter::new(
                        self.tombstones.filter(|_| self.query_intervals.is_none()),
                        (chunk.min_time, chunk.max_time),
                        &self.range,
                        self.disable_trimming,
                    );
                    self.memory = memory;
                }
                Err(error) => {
                    return self.fail_kind(error);
                }
            }
        }
    }

    #[inline]
    pub(crate) fn current_timestamp(&self) -> i64 {
        self.current
            .as_ref()
            .map_or(0, ChunkSamples::current_timestamp)
    }

    #[inline]
    pub(crate) fn current_start(&self) -> Option<i64> {
        self.current.as_ref().and_then(ChunkSamples::current_start)
    }

    #[inline]
    pub(crate) fn current_float(&self) -> f64 {
        self.current
            .as_ref()
            .map_or(0.0, ChunkSamples::current_float)
    }

    /// Build the owned sample at the position the last advance returned.
    pub(crate) fn materialize(&mut self, position: Position) -> Result<Sample<SampleValue>> {
        let result = match self.current.as_mut() {
            Some(chunk) => chunk.materialize(position),
            None => Err(ErrorKind::InvalidData("no current sample").into()),
        };
        result.inspect_err(|_| self.stop())
    }

    /// Like [`Self::seek`], returning a position when no reversed tombstones
    /// apply; their ordered cursor still yields an owned sample.
    pub(crate) fn seek_held(&mut self, timestamp: i64) -> Option<Result<Held>> {
        if self.query_intervals.is_some() {
            return self.seek(timestamp).map(|r| r.map(Held::Owned));
        }
        self.seek_timestamp = Some(
            self.seek_timestamp
                .map_or(timestamp, |old| old.max(timestamp)),
        );
        self.advance().map(|r| r.map(Held::Position))
    }

    /// Like [`Self::seek_from_current`], returning a position when it can.
    pub(crate) fn seek_from_current_held(&mut self, timestamp: i64) -> Option<Result<Held>> {
        if self.query_intervals.is_none() {
            return self.seek_held(timestamp);
        }
        self.seek_from_current(timestamp)
            .map(|r| r.map(Held::Owned))
    }

    /// Write the last advanced integer histogram into a reused value.
    pub(crate) fn write_histogram(&mut self, into: &mut Histogram) -> Result<()> {
        let result = match self.current.as_mut() {
            Some(chunk) => chunk.write_histogram(into),
            None => Err(ErrorKind::InvalidData("no current sample").into()),
        };
        result.inspect_err(|_| self.stop())
    }

    /// Write the last advanced histogram as floats into a reused value.
    pub(crate) fn write_float_histogram(&mut self, into: &mut FloatHistogram) -> Result<()> {
        let result = match self.current.as_mut() {
            Some(chunk) => chunk.write_float_histogram(into),
            None => Err(ErrorKind::InvalidData("no current sample").into()),
        };
        result.inspect_err(|_| self.stop())
    }
}

impl Iterator for Samples<'_> {
    type Item = Result<Sample<SampleValue>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let position = match self.advance()? {
            Ok(position) => position,
            Err(error) => return Some(Err(error)),
        };
        let chunk = self.current.as_mut().expect("advanced chunk");
        match chunk.materialize(position) {
            Ok(sample) => Some(Ok(sample)),
            Err(error) => self.fail(error),
        }
    }
}

impl FusedIterator for Samples<'_> {}

/// Deletion state of the current chunk, derived once from its metadata bounds.
///
/// Matches [`Block::deleted_in_chunk`] for canonical intervals: only intervals
/// overlapping the chunk bounds apply, and within the bounds they are the only
/// ones that can cover a sample. Chunks with neither trimming nor overlapping
/// intervals skip the per-sample test.
struct ChunkFilter<'a> {
    trim_start: bool,
    trim_end: bool,
    intervals: &'a [std::ops::RangeInclusive<i64>],
}

impl<'a> ChunkFilter<'a> {
    const NONE: Self = Self {
        trim_start: false,
        trim_end: false,
        intervals: &[],
    };

    fn new(
        intervals: Option<&'a crate::tombstones::IntervalSet>,
        (min_time, max_time): (i64, i64),
        range: &Range<i64>,
        disable_trimming: bool,
    ) -> Self {
        let intervals = intervals.map_or(&[][..], |set| {
            let all = set.as_slice();
            let start = all.partition_point(|interval| *interval.end() < min_time);
            let end =
                start + all[start..].partition_point(|interval| *interval.start() <= max_time);
            &all[start..end]
        });
        Self {
            trim_start: !disable_trimming && min_time < range.start,
            trim_end: !disable_trimming && max_time >= range.end,
            intervals,
        }
    }

    // Go's DeletedIterator.Next: walk the intervals forward, dropping those
    // that end before the sample.
    #[inline]
    fn deleted(&mut self, range: &Range<i64>, timestamp: i64) -> bool {
        if (self.trim_start && timestamp < range.start) || (self.trim_end && timestamp >= range.end)
        {
            return true;
        }
        while let Some((first, rest)) = self.intervals.split_first() {
            if timestamp <= *first.end() {
                return timestamp >= *first.start();
            }
            self.intervals = rest;
        }
        false
    }
}

fn check_context(context: Option<&QueryContext>) -> Result<()> {
    if let Some(context) = context {
        context.check()?;
    }
    Ok(())
}

pub(crate) fn reserve_chunk(
    context: Option<&QueryContext>,
    encoding: u8,
    length: usize,
    decode_workspace: bool,
) -> Result<Option<MemoryReservation>> {
    let Some(context) = context else {
        return Ok(None);
    };
    context.check()?;
    if let Some(limit) = context.max_chunk_bytes()
        && length > limit
    {
        return Err(ErrorKind::LimitExceeded {
            resource: "chunk bytes",
            limit,
        }
        .into());
    }
    if !decode_workspace {
        return Ok(Some(context.reserve(length.checked_add(1).ok_or_else(
            || crate::Error::from(ErrorKind::AllocationFailed),
        )?)?));
    }
    // Reserve a conservative decoder workspace, including encoded copies and
    // histogram layout/count vectors, before constructing the decoder.
    let factor = if matches!(encoding, 1 | 4) { 2 } else { 512 };
    let bytes = length
        .checked_mul(factor)
        .and_then(|size| size.checked_add(4096))
        .ok_or_else(|| {
            crate::Error::from(ErrorKind::InvalidData(
                "chunk working-memory estimate overflow",
            ))
        })?;
    Ok(Some(context.reserve(bytes)?))
}

fn validate_segment_header(header: &[u8]) -> Result<()> {
    if header.len() < 8 {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    let mut cursor = Cursor::new(header);
    if cursor.be_u32()? != 0x85bd_40dd {
        return Err(ErrorKind::InvalidData("chunk segment magic").into());
    }
    let version = cursor.byte()?;
    if version != 1 {
        return Err(ErrorKind::UnsupportedVersion {
            format: "chunk segment",
            version: i64::from(version),
        }
        .into());
    }
    // Go reserves these bytes without requiring zero values.
    cursor.take(3)?;
    Ok(())
}

fn validate_chunk_length(length: u64, remaining: u64) -> Result<()> {
    if length > 512 * 1024 * 1024 || length.checked_add(5).is_none_or(|n| n > remaining) {
        return Err(ErrorKind::InvalidData("chunk length exceeds segment bounds").into());
    }
    Ok(())
}

fn validate_chunk_encoding(encoding: u8, length: u64) -> Result<()> {
    if !(1..=6).contains(&encoding) {
        return Err(ErrorKind::UnsupportedEncoding(encoding).into());
    }
    // XOR has a u16 sample count and at most 20 bytes per sample.
    if encoding == 1 && length > 2 + u64::from(u16::MAX) * 20 {
        return Err(ErrorKind::InvalidData("XOR chunk exceeds maximum encoded size").into());
    }
    if encoding == 4 && length > 3 + u64::from(u16::MAX) * 30 {
        return Err(ErrorKind::InvalidData("XOR2 chunk exceeds maximum encoded size").into());
    }
    Ok(())
}

#[cfg(feature = "mmap")]
fn mapped_chunk<'a>(
    segment: &'a [u8],
    offset: u64,
    context: Option<&QueryContext>,
    decode_workspace: bool,
) -> Result<(EncodedChunk<'a>, Option<MemoryReservation>)> {
    // `SegmentFiles::open_mmap` validated every header, and the caller of
    // `Block::open_mmap` guarantees the mapped files do not change.
    let offset = usize::try_from(offset)
        .map_err(|_| ErrorKind::InvalidData("chunk offset exceeds address space"))?;
    let record = segment
        .get(offset..)
        .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
    let prefix_bytes = &record[..record.len().min(5)];
    let mut prefix = Cursor::new(prefix_bytes);
    let length = prefix.uvarint()?;
    let prefix_len = prefix_bytes.len() - prefix.remaining();
    let mut cursor = Cursor::new(&record[prefix_len..]);
    validate_chunk_length(length, cursor.remaining() as u64)?;
    let encoding = cursor.byte()?;
    validate_chunk_encoding(encoding, length)?;
    let length = usize::try_from(length)
        .map_err(|_| ErrorKind::InvalidData("chunk exceeds address space"))?;
    let memory = reserve_chunk(context, encoding, length, decode_workspace)?;
    let payload = cursor.take(length)?;
    let checksum = cursor.be_u32()?;
    verify_crc(&record[prefix_len..prefix_len + length + 1], checksum)?;
    check_context(context)?;
    Ok((EncodedChunk::new(encoding, payload)?, memory))
}

#[cfg(test)]
mod control_tests {
    use super::*;
    use crate::control::{CancellationToken, QueryOptions};

    fn fixture() -> Block {
        Block::open(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/xor")).unwrap()
    }

    fn copy_dir(from: &Path, to: &Path) {
        fs::create_dir_all(to).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_dir(&entry.path(), &target);
            } else {
                fs::copy(entry.path(), &target).unwrap();
            }
        }
    }

    #[test]
    fn buffered_chunk_reads_fail_at_every_truncation_of_the_largest_chunk() {
        // The largest record of each fixture; at least one exceeds the first
        // read, so both the buffered and the follow-up reads meet the end.
        let mut large = false;
        for fixture in ["encodings", "histogram-projection/block", "xor"] {
            let source = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(fixture);
            let block = Block::open(&source).unwrap();
            let mut references: Vec<ChunkRef> = Vec::new();
            for series in block.index().series() {
                references.extend(series.unwrap().chunks.iter().map(|chunk| chunk.reference));
            }
            references.sort_unstable_by_key(|reference| reference.get());
            references.dedup_by_key(|reference| reference.get());
            for &reference in &references {
                block.read_encoded_chunk(reference, None, false).unwrap();
            }
            let sequence_of = |reference: ChunkRef| (reference.get() >> 32) as usize;
            let offset_of = |reference: ChunkRef| reference.get() & 0xffff_ffff;
            let lengths: Vec<u64> = block
                .segments
                .iter()
                .map(|segment| fs::metadata(segment).unwrap().len())
                .collect();
            // A record ends where the next one in its segment starts.
            let (target, record) = references
                .iter()
                .enumerate()
                .map(|(i, &reference)| {
                    let end = references
                        .get(i + 1)
                        .filter(|&&next| sequence_of(next) == sequence_of(reference))
                        .map_or(lengths[sequence_of(reference)], |&next| offset_of(next));
                    (reference, end - offset_of(reference))
                })
                .max_by_key(|&(_, record)| record)
                .unwrap();
            large |= record > BUFFERED_CHUNK_READ as u64;
            let (sequence, offset) = (sequence_of(target), offset_of(target));
            let path = std::env::temp_dir().join(format!(
                "tsdb-rs-buffered-chunk-{}-{}",
                fixture.replace('/', "-"),
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            copy_dir(&source, &path);
            let segment = Path::new("chunks").join(block.segments[sequence].file_name().unwrap());
            for truncated in (offset..offset + record).rev() {
                fs::OpenOptions::new()
                    .write(true)
                    .open(path.join(&segment))
                    .unwrap()
                    .set_len(truncated)
                    .unwrap();
                let copy = Block::open(&path).unwrap();
                assert!(
                    copy.read_encoded_chunk(target, None, false).is_err(),
                    "{fixture} truncated to {truncated}"
                );
                for &reference in &references {
                    if sequence_of(reference) == sequence && offset_of(reference) < offset {
                        copy.read_encoded_chunk(reference, None, false).unwrap();
                    }
                }
            }
            fs::remove_dir_all(&path).unwrap();
        }
        assert!(large, "no fixture record exceeds the first read");
    }

    #[test]
    fn buffered_reads_at_or_past_the_segment_end_are_short_like_mapped_ones() {
        let block = fixture();
        let len = fs::metadata(&block.segments[0]).unwrap().len();
        for offset in [len, len + 1, len + 100] {
            let error = block.chunk(ChunkRef(offset)).map(|_| ()).unwrap_err();
            assert!(
                matches!(error.kind(), ErrorKind::UnexpectedEof),
                "{offset}: {error}"
            );
        }
        #[cfg(feature = "mmap")]
        {
            let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/xor");
            // SAFETY: Fixture files remain immutable while the mapping exists.
            #[allow(unsafe_code)]
            let mapped = unsafe { Block::open_mmap(path) }.unwrap();
            for offset in [len, len + 1, len + 100] {
                let error = mapped.chunk(ChunkRef(offset)).map(|_| ()).unwrap_err();
                assert!(matches!(error.kind(), ErrorKind::UnexpectedEof), "{offset}");
            }
        }
    }

    #[test]
    fn buffered_chunk_reads_ignore_disk_errors_past_the_record() {
        let block = fixture();
        let mut references: Vec<ChunkRef> = Vec::new();
        for series in block.index().series() {
            references.extend(series.unwrap().chunks.iter().map(|chunk| chunk.reference));
        }
        references.sort_unstable_by_key(|reference| reference.get());
        references.dedup_by_key(|reference| reference.get());
        let mut prefetched = false;
        for pair in references.windows(2) {
            let (reference, next) = (pair[0].get(), pair[1].get());
            if reference >> 32 != next >> 32 {
                continue;
            }
            // The record ends where the next one starts.
            let end = next & 0xffff_ffff;
            prefetched |= end - (reference & 0xffff_ffff) < BUFFERED_CHUNK_READ as u64;
            FAIL_READS_FROM.with(|limit| limit.set(Some(end)));
            let intact = block.read_encoded_chunk(pair[0], None, false).map(|_| ());
            FAIL_READS_FROM.with(|limit| limit.set(Some(end - 1)));
            let damaged = block.read_encoded_chunk(pair[0], None, false).map(|_| ());
            FAIL_READS_FROM.with(|limit| limit.set(None));
            intact.unwrap();
            assert!(matches!(
                damaged.map_err(|e| e.into_kind()),
                Err(ErrorKind::Io(_))
            ));
        }
        assert!(prefetched, "no record is shorter than the first read");
    }

    #[test]
    fn seeking_and_presence_probes_only_charge_emitted_samples() {
        let block = fixture();
        let reference = block.index().series().next().unwrap().unwrap().reference;
        let context = QueryContext::new(QueryOptions {
            max_samples: Some(1),
            ..Default::default()
        });
        let mut probe = block
            .samples_with_context(reference, i64::MIN..i64::MAX, context.clone(), false)
            .unwrap();
        assert!(probe.next().unwrap().is_ok());
        drop(probe);
        let mut samples = block
            .samples_with_context(reference, i64::MIN..i64::MAX, context.clone(), true)
            .unwrap();
        assert_eq!(samples.seek(301).unwrap().unwrap().timestamp, 301);
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "samples",
                limit: 1
            }))
        ));
        assert!(samples.seek(1000).is_none());
        assert!(samples.next().is_none());
    }

    #[test]
    fn memory_reservations_release_on_exhaustion_error_and_drop() {
        let block = fixture();
        let reference = block.index().series().next().unwrap().unwrap().reference;
        const LIMIT: usize = 100_000;
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            ..Default::default()
        });
        let mut samples = block
            .samples_with_context(reference, 0..1, context.clone(), true)
            .unwrap();
        assert!(samples.next().unwrap().is_ok());
        assert!(context.reserve(LIMIT).is_err());
        assert!(samples.next().is_none());
        drop(context.reserve(LIMIT).unwrap());
        let samples = block
            .samples_with_context(reference, 0..1, context.clone(), true)
            .unwrap();
        assert!(context.reserve(LIMIT).is_err());
        drop(samples);
        drop(context.reserve(LIMIT).unwrap());

        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(LIMIT),
            max_chunk_bytes: Some(0),
            ..Default::default()
        });
        let mut samples = block
            .samples_with_context(reference, 0..1, context.clone(), true)
            .unwrap();
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "chunk bytes",
                limit: 0
            }))
        ));
        assert!(samples.next().is_none());
        drop(context.reserve(LIMIT).unwrap());
    }

    #[test]
    fn cancellation_fuses_and_cannot_revive_exhausted_iterators() {
        let block = fixture();
        let reference = block.index().series().next().unwrap().unwrap().reference;
        let token = CancellationToken::new();
        let context = QueryContext::new(QueryOptions {
            cancellation: token.clone(),
            ..Default::default()
        });
        let mut samples = block
            .samples_with_context(reference, 0..1, context.clone(), true)
            .unwrap();
        let mut empty = block
            .samples_with_context(reference, 0..0, context, true)
            .unwrap();
        assert!(empty.next().is_none());
        assert!(samples.next().unwrap().is_ok());
        token.cancel();
        assert!(matches!(
            samples
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::Cancelled))
        ));
        assert!(samples.next().is_none());
        assert!(samples.seek(0).is_none());
        assert!(empty.next().is_none());
    }

    #[test]
    fn buffered_block_keeps_segment_files_open_without_reopening() {
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query");
        let dir = std::env::temp_dir().join(format!(
            "tsdb-rs-block-open-segments-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("chunks")).unwrap();
        for name in ["meta.json", "index", "tombstones", "chunks/000001"] {
            fs::copy(src.join(name), dir.join(name)).unwrap();
        }
        let block = Block::open(&dir).unwrap();
        assert_eq!(block.segment_files.len(), block.segments.len());
        assert!(!block.segment_files.is_empty());
        let derived = block
            .with_meta(block.meta().clone(), block.meta_size())
            .unwrap();
        assert!(Arc::ptr_eq(&block.segment_files, &derived.segment_files));

        // On Unix, unlinking the segment after open proves reads use the handle
        // opened during `Block::open` instead of reopening by path.
        #[cfg(unix)]
        for path in &block.segments {
            fs::remove_file(path).unwrap();
        }

        let mut sample_count = 0usize;
        let mut derived_count = 0usize;
        let mut chunk_count = 0usize;
        for series in block.index().series() {
            let reference = series.unwrap().reference;
            sample_count += block
                .samples(reference, i64::MIN..i64::MAX)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len();
            derived_count += derived
                .samples(reference, i64::MIN..i64::MAX)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len();
            chunk_count += block
                .chunks(reference, i64::MIN..i64::MAX)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len();
        }
        assert!(sample_count > 0);
        assert_eq!(sample_count, derived_count);
        assert!(chunk_count > 0);

        drop((derived, block));
        let _ = fs::remove_dir_all(&dir);
    }
}
