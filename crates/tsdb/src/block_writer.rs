//! Write immutable blocks byte-compatible with Prometheus's compactor.
//!
//! Mirrors `LeveledCompactor.write` at Prometheus commit
//! bd517f6636ce1b6263dada9dfecb3fe92c84d96f: chunks are streamed to `chunks/`
//! segments by the `chunks.Writer` rules, the index is written in format v2 by
//! the `index.Writer` rules, then `meta.json` and `tombstones` are written and
//! the temporary directory is renamed into place.
//!
//! Adapted from Prometheus tsdb/chunks, tsdb/index, tsdb/tombstones, tsdb/block.go
//! and tsdb/compact.go (Apache-2.0).

use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    ops::RangeInclusive,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    BlockCompaction, BlockDesc, BlockMeta, BlockStats, EncodedChunk, Error, ErrorKind, Result,
    decode::crc32c, ulid::Ulid,
};

/// Go's `chunks.DefaultChunkSegmentSize`: 512 MiB.
pub(crate) const DEFAULT_SEGMENT_SIZE: u64 = 512 * 1024 * 1024;

/// Suffix of the directory a block is assembled in, as Go's compactor names it.
pub(crate) const TMP_FOR_CREATION_SUFFIX: &str = ".tmp-for-creation";

const SEGMENT_MAGIC: u32 = 0x85bd_40dd;
const SEGMENT_HEADER_SIZE: u64 = 8;
// The data length is a uvarint; Go budgets its maximum 32-bit length.
const MAX_CHUNK_LENGTH_FIELD_SIZE: u64 = 5;
const INDEX_MAGIC: u32 = 0xbaaa_d700;
const INDEX_FORMAT_V2: u8 = 2;
const SERIES_ALIGNMENT: u64 = 16;
const INDEX_BUFFER: usize = 1 << 22;
const SEGMENT_BUFFER: usize = 8 << 20;
const SPILL_BUFFER: usize = 1 << 20;
// Temporary files in the block's temporary directory, removed once the index
// is written: the interned labels and chunk descriptors of every series, as
// added, and then the postings list number of every label.
const SERIES_SPILL: &str = "index_tmp_series";
const POSTINGS_SPILL: &str = "index_tmp_postings";

/// Writes one immutable block, consuming itself on [`BlockWriter::finish`].
///
/// Files are assembled in `<parent>/<ulid>.tmp-for-creation` and only become
/// visible as `<parent>/<ulid>` once complete and synced. Dropping the writer
/// without finishing it, or a failed `finish`, removes the temporary directory,
/// like the deferred cleanup in Go's `LeveledCompactor.write`.
///
/// Chunk payloads are written as they are added. The index format places the
/// complete symbol table before all series, so the series wait for `finish`:
/// their interned labels and chunk descriptors are appended to a temporary
/// file, as Go's index writer spills postings, and read back while the index
/// is written. Memory grows with the distinct strings, stored once. While
/// writing the index, postings are counted per label pair and filled into one
/// flat buffer of 4 bytes per label, after a 4-byte reference per series,
/// and the symbol, postings and offset tables are streamed to the file
/// instead of being assembled in memory first.
#[derive(Debug)]
pub(crate) struct BlockWriter {
    parent: PathBuf,
    tmp: PathBuf,
    ulid: Ulid,
    min_time: i64,
    max_time: i64,
    chunks: SegmentWriter,
    // Each distinct string is allocated once and shared by both tables.
    interned: HashMap<Arc<str>, u32>,
    strings: Vec<Arc<str>>,
    // Interned (name, value) pairs of the last series, which the next one is
    // ordered against.
    previous: Vec<(u32, u32)>,
    // (min time, max time, chunk reference) of the series being added.
    metas: Vec<(i64, i64, u64)>,
    // Number of series added.
    series: usize,
    // The series spill file, open until `finish` reads it back.
    spill: Option<BufWriter<File>>,
    tombstones: BTreeMap<usize, Vec<RangeInclusive<i64>>>,
    stats: BlockStats,
    // Set after a failed write; later calls are refused.
    failed: bool,
    // Set once the temporary directory has been renamed or removed.
    done: bool,
}

impl BlockWriter {
    /// Start a block with the half-open time range `[min_time, max_time)` under
    /// the data directory `parent`, which must exist.
    ///
    /// Like Go, an existing `<ulid>.tmp-for-creation` directory is removed first
    /// and `chunks/` is created inside a fresh one. Segments are cut at
    /// [`DEFAULT_SEGMENT_SIZE`]; see [`Self::create_with_segment_size`].
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) fn create(parent: &Path, ulid: Ulid, min_time: i64, max_time: i64) -> Result<Self> {
        Self::create_with_segment_size(parent, ulid, min_time, max_time, DEFAULT_SEGMENT_SIZE)
    }

    /// Like [`Self::create`] with Go's `chunks.WithSegmentSize` option.
    ///
    /// Zero selects [`DEFAULT_SEGMENT_SIZE`], as non-positive sizes do in Go. A
    /// segment can exceed the size when one chunk alone does not fit.
    pub(crate) fn create_with_segment_size(
        parent: &Path,
        ulid: Ulid,
        min_time: i64,
        max_time: i64,
        segment_size: u64,
    ) -> Result<Self> {
        let tmp = parent.join(format!("{ulid}{TMP_FOR_CREATION_SUFFIX}"));
        match fs::remove_dir_all(&tmp) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        fs::create_dir_all(&tmp)?;
        let mut writer = Self {
            parent: parent.to_path_buf(),
            chunks: SegmentWriter::new(
                tmp.join("chunks"),
                if segment_size == 0 {
                    DEFAULT_SEGMENT_SIZE
                } else {
                    segment_size
                },
            ),
            tmp,
            ulid,
            min_time,
            max_time,
            interned: HashMap::new(),
            strings: Vec::new(),
            previous: Vec::new(),
            metas: Vec::new(),
            series: 0,
            spill: None,
            tombstones: BTreeMap::new(),
            stats: BlockStats::default(),
            failed: false,
            done: false,
        };
        // Go's head and block index readers always list the all-postings
        // label's empty name and value among their symbols, so compacted
        // blocks always contain the empty symbol.
        writer.intern("");
        fs::create_dir_all(&writer.chunks.dir)?;
        // Opened once the writer exists, so that a failure removes the
        // temporary directory like the other ones.
        let spill = File::create(writer.tmp.join(SERIES_SPILL))?;
        writer.spill = Some(BufWriter::with_capacity(SPILL_BUFFER, spill));
        Ok(writer)
    }

    /// The block's ULID.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) fn ulid(&self) -> Ulid {
        self.ulid
    }

    /// Number of series added so far, which is also the next series ordinal.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) fn num_series(&self) -> usize {
        self.series
    }

    /// Add strings to the symbol table even if no series uses them.
    ///
    /// Go's compactor writes the merged symbol tables of all source indexes,
    /// which can include strings of series that were deleted or are outside
    /// the block range. Pass those symbols here to reproduce its index byte for
    /// byte. The symbols of added series and the empty string are always
    /// included, so this is optional.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) fn add_symbols<S: AsRef<str>>(
        &mut self,
        symbols: impl IntoIterator<Item = S>,
    ) -> Result<()> {
        self.check_usable()?;
        for symbol in symbols {
            self.intern(symbol.as_ref());
        }
        Ok(())
    }

    /// Add one series and write its chunks, returning its ordinal for
    /// [`Self::add_tombstone`].
    ///
    /// Calls must be in strictly increasing label-set order as Go's
    /// `labels.Compare` defines it, which is the lexicographic order of the
    /// `(name, value)` pairs. Labels must be sorted by strictly increasing name,
    /// with nonempty names and values, and at least one label. Unlike Go's index
    /// writer, series without chunks are rejected: Go's compactor skips them
    /// before writing.
    ///
    /// Chunks are `(min_time, max_time, encoding, payload)` with inclusive
    /// bounds, encoding 1 through 6 and a payload starting with its sample
    /// header. As in Go's index writer, each chunk's minimum must exceed the
    /// previous chunk's maximum and its maximum must not be below its minimum.
    /// Chunk bounds are not checked against the block range and sample bodies are
    /// not decoded, as Go's writers do not either.
    ///
    /// Chunks are written immediately as one `chunks.Writer.WriteChunks` call, so
    /// segments are cut exactly where Go cuts them. Validation failures leave the
    /// writer unchanged; I/O failures make all later calls fail.
    pub(crate) fn add_series<'a, N: AsRef<str>, V: AsRef<str>>(
        &mut self,
        labels: &[(N, V)],
        chunks: impl IntoIterator<Item = (i64, i64, u8, &'a [u8])>,
    ) -> Result<usize> {
        self.check_usable()?;
        validate_labels(labels, &self.previous, &self.strings)?;
        let chunks: Vec<(i64, i64, u8, &[u8])> = chunks.into_iter().collect();
        let (mut float_samples, mut histogram_samples) = (0_u64, 0_u64);
        for (index, &(min_time, max_time, encoding, data)) in chunks.iter().enumerate() {
            if index > 0 && min_time <= chunks[index - 1].1 {
                return Err(invalid(
                    "chunk minimum time is not after the previous chunk",
                ));
            }
            if max_time < min_time {
                return Err(invalid("chunk maximum time is before its minimum time"));
            }
            if u32::try_from(data.len()).is_err() {
                return Err(invalid("chunk payload exceeds 4 GiB"));
            }
            let samples = EncodedChunk::new(encoding, data)?.num_samples() as u64;
            match encoding {
                1 | 4 => float_samples += samples,
                _ => histogram_samples += samples,
            }
        }
        if chunks.is_empty() {
            return Err(invalid("series has no chunks"));
        }

        self.metas.clear();
        let written = self.chunks.write_chunks(&chunks, &mut self.metas);
        if let Err(error) = written {
            self.failed = true;
            return Err(error);
        }
        self.previous.clear();
        for (name, value) in labels {
            let pair = (self.intern(name.as_ref()), self.intern(value.as_ref()));
            self.previous.push(pair);
        }
        if let Err(error) = self.spill_series() {
            self.failed = true;
            return Err(error);
        }
        self.series += 1;

        // Statistics as Go's DefaultBlockPopulator computes them.
        self.stats.num_series += 1;
        self.stats.num_chunks += chunks.len() as u64;
        self.stats.num_samples += float_samples + histogram_samples;
        self.stats.num_float_samples += float_samples;
        self.stats.num_histogram_samples += histogram_samples;
        Ok(self.series - 1)
    }

    /// Append the series in `previous` and `metas` to the spill file: label
    /// count, interned pairs, chunk count and descriptors, little endian.
    fn spill_series(&mut self) -> Result<()> {
        let spill = self
            .spill
            .as_mut()
            .expect("the spill file is open until finish");
        spill.write_all(&(self.previous.len() as u32).to_le_bytes())?;
        for &(name, value) in &self.previous {
            spill.write_all(&name.to_le_bytes())?;
            spill.write_all(&value.to_le_bytes())?;
        }
        spill.write_all(&(self.metas.len() as u32).to_le_bytes())?;
        for &(min_time, max_time, reference) in &self.metas {
            spill.write_all(&min_time.to_le_bytes())?;
            spill.write_all(&max_time.to_le_bytes())?;
            spill.write_all(&reference.to_le_bytes())?;
        }
        Ok(())
    }

    /// Delete the inclusive range `[min_time, max_time]` of the series with the
    /// given ordinal, as returned by [`Self::add_series`].
    ///
    /// Ordinals are used because series references are index offsets that are
    /// only known once `finish` lays out the index. Intervals are merged with
    /// Go's `Intervals.Add`. Go's compactor always writes an empty tombstones
    /// file; tombstones here serve blocks rewritten like `Block.Delete` does.
    // Used by tests and the planned public writer API.
    #[allow(dead_code)]
    pub(crate) fn add_tombstone(
        &mut self,
        series: usize,
        min_time: i64,
        max_time: i64,
    ) -> Result<()> {
        self.check_usable()?;
        if series >= self.num_series() {
            return Err(invalid("tombstone for a series that was not added"));
        }
        if min_time > max_time {
            return Err(invalid("tombstone maximum time is before its minimum time"));
        }
        crate::tombstones::add(
            self.tombstones.entry(series).or_default(),
            min_time..=max_time,
        );
        Ok(())
    }

    /// Write the index, `meta.json` and `tombstones`, sync everything and
    /// rename the block into place, returning its final path and metadata.
    ///
    /// `compaction` is recorded as given (level, sources, parents, deletable,
    /// failed and hints, in order); ULIDs are validated and written in canonical
    /// uppercase form. For a head block Go uses level 1 with the block's own
    /// ULID as the only source. Use [`set_hint`] to add hints the way Go's
    /// `SetOutOfOrder` does. Statistics are computed from the added chunks;
    /// `numTombstones` is the number of tombstone intervals.
    ///
    /// Like Go, a block without samples is not created: the temporary directory
    /// is removed and `None` is returned. Like Go's `fileutil.Replace`, an
    /// existing directory at the final path is removed before the rename.
    pub(crate) fn finish(
        mut self,
        compaction: BlockCompaction,
    ) -> Result<Option<(PathBuf, BlockMeta)>> {
        self.check_usable()?;
        let compaction = canonical_compaction(compaction)?;
        let result = self.finish_inner(compaction);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn finish_inner(
        &mut self,
        compaction: BlockCompaction,
    ) -> Result<Option<(PathBuf, BlockMeta)>> {
        self.chunks.finalize()?;
        if self.stats.num_samples == 0 {
            self.remove_tmp()?;
            return Ok(None);
        }
        let refs = self.write_index()?;

        let mut stats = self.stats.clone();
        stats.num_tombstones = self.tombstones.values().map(|t| t.len() as u64).sum();
        let meta = BlockMeta {
            ulid: self.ulid.to_string(),
            min_time: self.min_time,
            max_time: self.max_time,
            version: 1,
            stats,
            compaction,
        };
        write_atomically(&self.tmp, "meta.json", &meta_json(&meta))?;
        write_atomically(&self.tmp, "tombstones", &self.tombstones_file(&refs))?;
        sync_dir(&self.tmp)?;

        let dir = self.parent.join(meta.ulid.as_str());
        if fs::metadata(&dir).is_ok_and(|m| m.is_dir()) {
            fs::remove_dir_all(&dir)?;
        }
        fs::rename(&self.tmp, &dir)?;
        self.done = true;
        sync_dir(&self.parent)?;
        Ok(Some((dir, meta)))
    }

    fn check_usable(&self) -> Result<()> {
        if self.failed {
            return Err(invalid("block writer failed earlier"));
        }
        Ok(())
    }

    fn intern(&mut self, value: &str) -> u32 {
        if let Some(id) = self.interned.get(value) {
            return *id;
        }
        let id = self.strings.len() as u32;
        let value: Arc<str> = Arc::from(value);
        self.strings.push(Arc::clone(&value));
        self.interned.insert(value, id);
        id
    }

    fn remove_tmp(&mut self) -> Result<()> {
        self.done = true;
        // Windows refuses to delete an open file.
        self.spill = None;
        match fs::remove_dir_all(&self.tmp) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        }
    }

    /// Write `index` as Go's `index.Writer` does and return each series'
    /// reference in ordinal order.
    ///
    /// The series are read back from the spill file. Each label's postings
    /// list number is spilled in turn once its series is written, and read
    /// back to fill the postings, so no series can be added afterwards;
    /// `finish` consumes the writer. The symbol, postings and postings offset
    /// tables are streamed: their lengths are computed first and their CRCs
    /// while writing. Both spill files are removed before returning.
    fn write_index(&mut self) -> Result<Vec<u32>> {
        if let Some(spill) = self.spill.take() {
            spill.into_inner().map_err(|e| e.into_error())?;
        }
        // Final symbol numbers follow sorted string order.
        let mut order: Vec<u32> = (0..self.strings.len() as u32).collect();
        order.sort_unstable_by(|a, b| self.strings[*a as usize].cmp(&self.strings[*b as usize]));
        let mut remap = vec![0_u32; order.len()];
        for (rank, id) in order.iter().enumerate() {
            remap[*id as usize] = rank as u32;
        }
        let empty = remap[self.interned[""] as usize];

        let path = self.tmp.join("index");
        let mut out = PosWriter::new(File::create(&path)?, INDEX_BUFFER);
        out.write(&INDEX_MAGIC.to_be_bytes())?;
        out.write(&[INDEX_FORMAT_V2])?;

        // Symbol table: length, count, entries, CRC of count and entries.
        let toc_symbols = out.pos;
        let mut length = 4_u64;
        for id in &order {
            let size = self.strings[*id as usize].len() as u64;
            length += uvarint_len(size) + size;
        }
        let length = u32::try_from(length).map_err(|_| invalid("symbol table exceeds 4 GiB"))?;
        out.write(&length.to_be_bytes())?;
        let mut crc = 0;
        out.write_crc(&(order.len() as u32).to_be_bytes(), &mut crc)?;
        for id in &order {
            out.write_str_crc(&self.strings[*id as usize], &mut crc)?;
        }
        out.write(&crc.to_be_bytes())?;

        let toc_series = out.pos;
        let mut refs = Vec::with_capacity(self.series);
        let mut body = Vec::new();
        // Distinct (name, value) symbol pairs, numbered in order of first use,
        // and the number of series that carry each.
        let mut pair_ids: HashMap<(u32, u32), u32> = HashMap::new();
        let mut counts: Vec<u32> = Vec::new();
        let series_path = self.tmp.join(SERIES_SPILL);
        let postings_path = self.tmp.join(POSTINGS_SPILL);
        let mut series = SpillReader::open(&series_path)?;
        let mut ids = BufWriter::with_capacity(SPILL_BUFFER, File::create(&postings_path)?);
        for _ in 0..self.series {
            out.pad(SERIES_ALIGNMENT)?;
            let reference = u32::try_from(out.pos / SERIES_ALIGNMENT)
                .map_err(|_| invalid("series reference exceeds 32 bits"))?;
            refs.push(reference);

            body.clear();
            let label_count = series.u32()?;
            put_uvarint(&mut body, u64::from(label_count));
            ids.write_all(&label_count.to_le_bytes())?;
            for _ in 0..label_count {
                let (name, value) = (series.u32()?, series.u32()?);
                let key = (remap[name as usize], remap[value as usize]);
                put_uvarint(&mut body, u64::from(key.0));
                put_uvarint(&mut body, u64::from(key.1));
                let id = match pair_ids.get(&key) {
                    Some(&id) => id,
                    None => {
                        let id = counts.len() as u32;
                        counts.push(0);
                        pair_ids.insert(key, id);
                        id
                    }
                };
                counts[id as usize] += 1;
                // Only the postings list number is needed from now on.
                ids.write_all(&id.to_le_bytes())?;
            }
            let chunk_count = series.u32()?;
            put_uvarint(&mut body, u64::from(chunk_count));
            let mut previous: Option<(i64, u64)> = None;
            for _ in 0..chunk_count {
                let (min_time, max_time, chunk_ref) = (series.i64()?, series.i64()?, series.u64()?);
                match previous {
                    None => {
                        put_varint(&mut body, min_time);
                        put_uvarint(&mut body, max_time.wrapping_sub(min_time) as u64);
                        put_uvarint(&mut body, chunk_ref);
                    }
                    Some((previous_max, previous_ref)) => {
                        put_uvarint(&mut body, min_time.wrapping_sub(previous_max) as u64);
                        put_uvarint(&mut body, max_time.wrapping_sub(min_time) as u64);
                        put_varint(&mut body, chunk_ref.wrapping_sub(previous_ref) as i64);
                    }
                }
                previous = Some((max_time, chunk_ref));
            }
            let (size, size_len) = uvarint(body.len() as u64);
            out.write(&size[..size_len])?;
            out.write(&body)?;
            out.write(&crc32c(&body).to_be_bytes())?;
        }
        drop(body);
        drop(series);
        fs::remove_file(&series_path)?;
        ids.into_inner().map_err(|e| e.into_error())?;

        // Postings: lay the lists out in (name, value) order, which is the
        // order of the final symbol numbers, then fill them in series order
        // so that each list's references ascend.
        let mut pairs: Vec<((u32, u32), u32)> = pair_ids.into_iter().collect();
        pairs.sort_unstable_by_key(|&(key, _)| key);
        let mut cursors = vec![0_usize; counts.len()];
        let mut total = 0_usize;
        for &(_, id) in &pairs {
            cursors[id as usize] = total;
            total += counts[id as usize] as usize;
        }
        let mut postings = vec![0_u32; total];
        let mut ids = SpillReader::open(&postings_path)?;
        for &reference in &refs {
            for _ in 0..ids.u32()? {
                let cursor = &mut cursors[ids.u32()? as usize];
                postings[*cursor] = reference;
                *cursor += 1;
            }
        }
        drop(ids);
        fs::remove_file(&postings_path)?;
        drop(cursors);

        // Go writes no label indices; the section is empty.
        let toc_label_indices = out.pos;
        let toc_postings = out.pos;
        out.pad(4)?;
        let mut offsets = Vec::new();
        out.pad(4)?;
        offsets.push((empty, empty, out.pos));
        out.write_postings(refs.len(), refs.iter().copied())?;
        let mut start = 0;
        for &((name, value), id) in &pairs {
            let end = start + counts[id as usize] as usize;
            out.pad(4)?;
            offsets.push((name, value, out.pos));
            out.write_postings(end - start, postings[start..end].iter().copied())?;
            start = end;
        }
        drop(postings);

        // Postings offset table: length, count, entries, CRC.
        let toc_postings_table = out.pos;
        let strings = &self.strings;
        let mut length = 4_u64;
        for &(name, value, offset) in &offsets {
            let name = strings[order[name as usize] as usize].len() as u64;
            let value = strings[order[value as usize] as usize].len() as u64;
            // The entry starts with the key count, 2, which is one byte.
            length += 1 + uvarint_len(name) + name + uvarint_len(value) + value;
            length += uvarint_len(offset);
        }
        let length =
            u32::try_from(length).map_err(|_| invalid("postings offset table exceeds 4 GiB"))?;
        out.write(&length.to_be_bytes())?;
        let mut crc = 0;
        out.write_crc(&(offsets.len() as u32).to_be_bytes(), &mut crc)?;
        for &(name, value, offset) in &offsets {
            out.write_uvarint_crc(2, &mut crc)?;
            out.write_str_crc(&strings[order[name as usize] as usize], &mut crc)?;
            out.write_str_crc(&strings[order[value as usize] as usize], &mut crc)?;
            out.write_uvarint_crc(offset, &mut crc)?;
        }
        out.write(&crc.to_be_bytes())?;

        let positions = [
            toc_symbols,
            toc_series,
            toc_label_indices,
            toc_postings_table,
            toc_postings,
            toc_postings_table,
        ];
        let mut toc = [0_u8; 6 * 8];
        for (index, position) in positions.iter().enumerate() {
            toc[index * 8..(index + 1) * 8].copy_from_slice(&position.to_be_bytes());
        }
        out.write(&toc)?;
        out.write(&crc32c(&toc).to_be_bytes())?;
        if out.pos > 16 * u64::from(u32::MAX) {
            return Err(invalid("index exceeds 64 GiB"));
        }
        out.finish()?;
        Ok(refs)
    }

    fn tombstones_file(&self, refs: &[u32]) -> Vec<u8> {
        crate::tombstones::file_bytes(
            self.tombstones
                .iter()
                .map(|(ordinal, intervals)| (u64::from(refs[*ordinal]), intervals.as_slice())),
        )
    }
}

impl Drop for BlockWriter {
    fn drop(&mut self) {
        if !self.done {
            // Close the open segment and spill file first: fields are dropped
            // only after this returns, and Windows refuses to delete an open
            // file.
            self.chunks.tail = None;
            self.spill = None;
            let _ = fs::remove_dir_all(&self.tmp);
        }
    }
}

/// Add a compaction hint the way Go's `SetOutOfOrder`, `SetStaleSeries` and
/// `SetSelectedSeries` do: skip it if present, otherwise append and sort.
pub(crate) fn set_hint(compaction: &mut BlockCompaction, hint: &str) {
    if !compaction.hints.iter().any(|h| h == hint) {
        compaction.hints.push(hint.to_owned());
        compaction.hints.sort();
    }
}

fn invalid(message: &'static str) -> Error {
    ErrorKind::InvalidData(message).into()
}

fn validate_labels<N: AsRef<str>, V: AsRef<str>>(
    labels: &[(N, V)],
    previous: &[(u32, u32)],
    strings: &[Arc<str>],
) -> Result<()> {
    if labels.is_empty() {
        return Err(invalid("series has no labels"));
    }
    for (index, (name, value)) in labels.iter().enumerate() {
        let (name, value) = (name.as_ref(), value.as_ref());
        if name.is_empty() || value.is_empty() {
            return Err(invalid("label name or value is empty"));
        }
        if index > 0 && labels[index - 1].0.as_ref() >= name {
            return Err(invalid("label names are not strictly increasing"));
        }
    }
    if previous.is_empty() {
        return Ok(());
    }
    let current = labels.iter().map(|(n, v)| (n.as_ref(), v.as_ref()));
    let last = previous
        .iter()
        .map(|&(n, v)| (&*strings[n as usize], &*strings[v as usize]));
    if current.cmp(last) != std::cmp::Ordering::Greater {
        return Err(invalid(
            "series are not added in strictly increasing label order",
        ));
    }
    Ok(())
}

fn canonical_ulid(value: &str) -> Result<String> {
    Ok(value.parse::<Ulid>()?.to_string())
}

fn canonical_compaction(mut compaction: BlockCompaction) -> Result<BlockCompaction> {
    for source in &mut compaction.sources {
        *source = canonical_ulid(source)?;
    }
    for parent in &mut compaction.parents {
        parent.ulid = canonical_ulid(&parent.ulid)?;
    }
    Ok(compaction)
}

/// Sequential little-endian reads of a spill file.
struct SpillReader(BufReader<File>);

impl SpillReader {
    fn open(path: &Path) -> Result<Self> {
        Ok(Self(BufReader::with_capacity(
            SPILL_BUFFER,
            File::open(path)?,
        )))
    }

    fn u32(&mut self) -> Result<u32> {
        let mut bytes = [0; 4];
        self.0.read_exact(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64> {
        let mut bytes = [0; 8];
        self.0.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(self.u64()? as i64)
    }
}

/// Chunk segment files written with Go's `chunks.Writer` cutting rules.
#[derive(Debug)]
struct SegmentWriter {
    dir: PathBuf,
    segment_size: u64,
    files: u64,
    tail: Option<BufWriter<File>>,
    // Bytes written to the tail segment, header included; zero before the first.
    n: u64,
}

impl SegmentWriter {
    fn new(dir: PathBuf, segment_size: u64) -> Self {
        Self {
            dir,
            segment_size,
            files: 0,
            tail: None,
            n: 0,
        }
    }

    /// Go's `WriteChunks`: batch chunks so that each batch fits a segment,
    /// cutting before a batch that does not fit, and never leaving an empty
    /// segment at the end. Appends `(min, max, ref)` to `metas`.
    fn write_chunks(
        &mut self,
        chunks: &[(i64, i64, u8, &[u8])],
        metas: &mut Vec<(i64, i64, u64)>,
    ) -> Result<()> {
        let initial = self.n;
        let mut batch_size = 0_u64;
        let mut first_batch = true;
        for (index, &(min_time, max_time, encoding, data)) in chunks.iter().enumerate() {
            let chunk_size = MAX_CHUNK_LENGTH_FIELD_SIZE + 1 + data.len() as u64 + 4;
            batch_size += chunk_size;
            let mut cut = index != 0 && batch_size + SEGMENT_HEADER_SIZE > self.segment_size;
            if first_batch && initial > SEGMENT_HEADER_SIZE {
                cut = batch_size + initial > self.segment_size;
                if cut {
                    first_batch = false;
                }
            }
            if cut {
                batch_size = chunk_size;
            }
            if index == 0 && self.n == 0 {
                self.cut()?;
            }
            if cut {
                self.cut()?;
            }
            let reference = ((self.files - 1) << 32) | self.n;
            if self.n > u64::from(u32::MAX) {
                return Err(invalid("chunk offset exceeds 32 bits"));
            }
            // At most 5 length bytes (the payload fits 32 bits) and the encoding.
            let (mut header, length_size) = uvarint(data.len() as u64);
            header[length_size] = encoding;
            let header = &header[..=length_size];
            let mut crc = crc32c::crc32c(&[encoding]);
            crc = crc32c::crc32c_append(crc, data);
            let tail = self.tail.as_mut().expect("segment is open");
            tail.write_all(header)?;
            tail.write_all(data)?;
            tail.write_all(&crc.to_be_bytes())?;
            self.n += header.len() as u64 + data.len() as u64 + 4;
            metas.push((min_time, max_time, reference));
        }
        Ok(())
    }

    fn cut(&mut self) -> Result<()> {
        self.finalize()?;
        self.files += 1;
        let path = self.dir.join(format!("{:06}", self.files));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        sync_dir(&self.dir)?;
        let mut tail = BufWriter::with_capacity(SEGMENT_BUFFER, file);
        let mut header = [0_u8; SEGMENT_HEADER_SIZE as usize];
        header[..4].copy_from_slice(&SEGMENT_MAGIC.to_be_bytes());
        header[4] = 1;
        tail.write_all(&header)?;
        self.tail = Some(tail);
        self.n = SEGMENT_HEADER_SIZE;
        Ok(())
    }

    /// Flush and sync the tail segment, like Go's `finalizeTail`.
    fn finalize(&mut self) -> Result<()> {
        if let Some(tail) = self.tail.take() {
            let file = tail.into_inner().map_err(|e| e.into_error())?;
            file.sync_all()?;
        }
        Ok(())
    }
}

struct PosWriter {
    out: BufWriter<File>,
    pos: u64,
}

impl PosWriter {
    fn new(file: File, capacity: usize) -> Self {
        Self {
            out: BufWriter::with_capacity(capacity, file),
            pos: 0,
        }
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.out.write_all(bytes)?;
        self.pos += bytes.len() as u64;
        Ok(())
    }

    fn pad(&mut self, alignment: u64) -> Result<()> {
        const ZEROS: [u8; SERIES_ALIGNMENT as usize] = [0; SERIES_ALIGNMENT as usize];
        debug_assert!(alignment <= SERIES_ALIGNMENT);
        let rest = self.pos % alignment;
        if rest != 0 {
            self.write(&ZEROS[..(alignment - rest) as usize])?;
        }
        Ok(())
    }

    /// Write `bytes` and fold them into the running CRC32C `crc`.
    fn write_crc(&mut self, bytes: &[u8], crc: &mut u32) -> Result<()> {
        *crc = crc32c::crc32c_append(*crc, bytes);
        self.write(bytes)
    }

    fn write_uvarint_crc(&mut self, value: u64, crc: &mut u32) -> Result<()> {
        let (bytes, size) = uvarint(value);
        self.write_crc(&bytes[..size], crc)
    }

    fn write_str_crc(&mut self, value: &str, crc: &mut u32) -> Result<()> {
        self.write_uvarint_crc(value.len() as u64, crc)?;
        self.write_crc(value.as_bytes(), crc)
    }

    /// Write one postings list: length, count, references, CRC of count and
    /// references, as Go's `writePosting` lays it out.
    fn write_postings(&mut self, count: usize, refs: impl Iterator<Item = u32>) -> Result<()> {
        let length = u32::try_from(4 + 4 * count as u64)
            .map_err(|_| invalid("postings list exceeds 4 GiB"))?;
        self.write(&length.to_be_bytes())?;
        let mut crc = 0;
        self.write_crc(&(count as u32).to_be_bytes(), &mut crc)?;
        let mut written = 0_usize;
        for reference in refs {
            self.write_crc(&reference.to_be_bytes(), &mut crc)?;
            written += 1;
        }
        debug_assert_eq!(written, count);
        self.write(&crc.to_be_bytes())
    }

    fn finish(self) -> Result<()> {
        let file = self.out.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        Ok(())
    }
}

/// Write `name` through `name.tmp`, sync it and rename it, like Go's
/// `writeMetaFile` and `tombstones.WriteFile` with `fileutil.Replace`.
pub(crate) fn write_atomically(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    replace_file(dir, name, bytes).map_err(|(_, error)| error)
}

// Like `write_atomically`, but a failure also says whether the new file had
// already replaced the old one: only the directory sync after the rename
// failed, and readers see the new content.
pub(crate) fn replace_file(
    dir: &Path,
    name: &str,
    bytes: &[u8],
) -> std::result::Result<(), (bool, crate::Error)> {
    let path = dir.join(name);
    let tmp = dir.join(format!("{name}.tmp"));
    let written = (|| -> Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, &path)?;
        Ok(())
    })();
    if let Err(error) = written {
        let _ = fs::remove_file(&tmp);
        return Err((false, error));
    }
    sync_dir(dir).map_err(|error| (true, error))
}

/// Persist directory entries. Go syncs directories on every platform it can;
/// Rust cannot open a directory as a file on Windows, so this is a no-op there.
fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn put_uvarint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push(value as u8 | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

fn put_varint(buf: &mut Vec<u8>, value: i64) {
    put_uvarint(buf, ((value as u64) << 1) ^ ((value >> 63) as u64));
}

/// Encode `value` as a uvarint on the stack, returning the buffer and the
/// number of bytes used. Two spare bytes let callers append a byte in place.
fn uvarint(mut value: u64) -> ([u8; 12], usize) {
    let mut bytes = [0_u8; 12];
    let mut size = 0;
    while value >= 0x80 {
        bytes[size] = value as u8 | 0x80;
        value >>= 7;
        size += 1;
    }
    bytes[size] = value as u8;
    (bytes, size + 1)
}

/// Number of bytes of the uvarint encoding of `value`.
fn uvarint_len(value: u64) -> u64 {
    u64::from((64 - (value | 1).leading_zeros()).div_ceil(7))
}

enum Json<'a> {
    Int(i128),
    Str(&'a str),
    Bool(bool),
    Array(Vec<Json<'a>>),
    Object(Vec<(&'static str, Json<'a>)>),
}

/// Serialize metadata exactly like Go's `json.MarshalIndent(meta, "", "\t")`
/// of `tsdb.BlockMeta`: struct field order, `omitempty` rules, tab indentation
/// and no trailing newline.
pub(crate) fn meta_json(meta: &BlockMeta) -> Vec<u8> {
    let stats = &meta.stats;
    let mut stat_fields = Vec::new();
    for (name, value) in [
        ("numSamples", stats.num_samples),
        ("numFloatSamples", stats.num_float_samples),
        ("numHistogramSamples", stats.num_histogram_samples),
        ("numSeries", stats.num_series),
        ("numChunks", stats.num_chunks),
        ("numTombstones", stats.num_tombstones),
    ] {
        if value != 0 {
            stat_fields.push((name, Json::Int(i128::from(value))));
        }
    }
    let c = &meta.compaction;
    let mut compaction = vec![("level", Json::Int(i128::from(c.level)))];
    if !c.sources.is_empty() {
        compaction.push((
            "sources",
            Json::Array(c.sources.iter().map(|s| Json::Str(s)).collect()),
        ));
    }
    if c.deletable {
        compaction.push(("deletable", Json::Bool(true)));
    }
    if !c.parents.is_empty() {
        let parents = c.parents.iter().map(|p: &BlockDesc| {
            Json::Object(vec![
                ("ulid", Json::Str(&p.ulid)),
                ("minTime", Json::Int(i128::from(p.min_time))),
                ("maxTime", Json::Int(i128::from(p.max_time))),
            ])
        });
        compaction.push(("parents", Json::Array(parents.collect())));
    }
    if c.failed {
        compaction.push(("failed", Json::Bool(true)));
    }
    if !c.hints.is_empty() {
        compaction.push((
            "hints",
            Json::Array(c.hints.iter().map(|s| Json::Str(s)).collect()),
        ));
    }
    let root = Json::Object(vec![
        ("ulid", Json::Str(&meta.ulid)),
        ("minTime", Json::Int(i128::from(meta.min_time))),
        ("maxTime", Json::Int(i128::from(meta.max_time))),
        ("stats", Json::Object(stat_fields)),
        ("compaction", Json::Object(compaction)),
        ("version", Json::Int(i128::from(meta.version))),
    ]);
    let mut out = String::new();
    write_json(&mut out, &root, 0);
    out.into_bytes()
}

fn write_json(out: &mut String, value: &Json<'_>, depth: usize) {
    use std::fmt::Write as _;
    let newline = |out: &mut String, depth: usize| {
        out.push('\n');
        out.extend(std::iter::repeat_n('\t', depth));
    };
    match value {
        Json::Int(n) => {
            let _ = write!(out, "{n}");
        }
        Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Json::Str(s) => go_json_string(out, s),
        Json::Array(items) if items.is_empty() => out.push_str("[]"),
        Json::Object(fields) if fields.is_empty() => out.push_str("{}"),
        Json::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                newline(out, depth + 1);
                write_json(out, item, depth + 1);
            }
            newline(out, depth);
            out.push(']');
        }
        Json::Object(fields) => {
            out.push('{');
            for (index, (name, item)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                newline(out, depth + 1);
                go_json_string(out, name);
                out.push_str(": ");
                write_json(out, item, depth + 1);
            }
            newline(out, depth);
            out.push('}');
        }
    }
}

/// Go's `encoding/json` string encoding with its default HTML escaping.
fn go_json_string(out: &mut String, value: &str) {
    use std::fmt::Write as _;
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' | '\0'..='\u{1f}' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests;
