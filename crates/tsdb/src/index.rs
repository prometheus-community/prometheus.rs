//! Prometheus version 1, 2 and 3 block indexes.

use crate::ErrorKind;
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashSet, binary_heap::PeekMut},
    iter::FusedIterator,
    ops::Range,
    sync::RwLock,
};

use crate::{
    Result, Shard,
    decode::{Cursor, verify_crc},
    storage::Bytes,
};

const MAGIC: u32 = 0xbaaa_d700;
const TOC_SIZE: usize = 52;
// Matches Go's `symbolFactor = 32` (`tsdb/index/index.go`).
const SYMBOL_FACTOR: usize = 32;

/// A series identifier, meaningful only within its source block.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SeriesRef(pub(crate) u64);

impl SeriesRef {
    /// Wraps a raw reference, e.g. a seek target; index lookups validate it.
    pub fn from_raw(reference: u64) -> Self {
        Self(reference)
    }

    /// Returns the on-disk identifier: a byte offset in v1, or offset / 16 in v2/v3.
    pub fn get(self) -> u64 {
        self.0
    }
}

/// A chunk identifier, meaningful only within its source block.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ChunkRef(pub(crate) u64);

impl ChunkRef {
    /// Returns the packed segment index and byte offset.
    pub fn get(self) -> u64 {
        self.0
    }
}

/// A label borrowing its name and value strings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Label<'a> {
    /// Label name.
    pub name: &'a str,
    /// Label value.
    pub value: &'a str,
}

/// A chunk's inclusive time bounds in milliseconds and its disk location.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChunkMeta {
    /// First sample timestamp, inclusive, in Unix milliseconds.
    pub min_time: i64,
    /// Last sample timestamp, inclusive, in Unix milliseconds.
    pub max_time: i64,
    /// Location in this block's chunk segments.
    pub reference: ChunkRef,
}

/// One series with borrowed labels and owned chunk descriptors.
#[derive(Debug)]
pub struct Series<'a> {
    /// Identifier in the source block's index.
    pub reference: SeriesRef,
    /// Labels sorted by name, borrowing the source index's symbols.
    pub labels: Vec<Label<'a>>,
    /// Chunk descriptors ordered by time.
    pub chunks: Vec<ChunkMeta>,
}

/// An immutable index owning its bytes and lending label strings to callers.
///
/// Opening validates the lookup structures. Series records are decoded and
/// checksum-verified on demand. Index format versions 1, 2 and 3 are supported.
#[derive(Debug)]
pub struct Index {
    data: Bytes,
    version: u8,
    symbol_count: usize,
    symbols_end: usize,
    // Byte offset of every `SYMBOL_FACTOR`-th symbol in `data`.
    symbol_samples: Vec<usize>,
    series_range: Range<usize>,
    postings: Range<usize>,
    all_postings_offset: Option<usize>,
    postings_end: usize,
    table: PostingsTable,
    // Offsets of postings lists that already passed reference validation; the
    // bytes are immutable, so one successful check holds for later reads.
    // Failures are not cached.
    validated: RwLock<HashSet<usize>>,
}

#[derive(Debug)]
enum PostingsTable {
    /// V2/V3 postings offset table is sorted by `(name, value)` on disk.
    /// Keeps every distinct label name and every `SYMBOL_FACTOR`-th value
    /// entry offset per name.
    Sparse {
        table_end: usize,
        names: Vec<LabelNameGroup>,
        samples: Vec<usize>,
    },
    /// V1 postings offset table is unsorted on disk, so keep the full sorted
    /// list in memory like Go.
    Full(Vec<PostingsEntry>),
}

#[derive(Clone, Copy, Debug)]
struct LabelNameGroup {
    count: u32,
    samples_start: u32,
}

#[derive(Debug)]
struct PostingsEntry {
    name: Range<usize>,
    value: Range<usize>,
    offset: usize,
}

/// Byte offset of a postings list within an [`Index`], returned by
/// [`Index::entry`] and [`Index::label_value_entries`] for [`Index::postings_at`].
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct PostingsOffset(pub(crate) usize);

/// A contiguous range of values for one label name within an [`Index`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct LabelValuesSpan {
    group: usize,
    start: usize,
    end: usize,
}

impl LabelValuesSpan {
    fn empty() -> Self {
        Self {
            group: 0,
            start: 0,
            end: 0,
        }
    }

    pub(crate) fn slice(self, range: Range<usize>) -> Self {
        debug_assert!(range.start <= range.end && range.end <= self.end - self.start);
        Self {
            group: self.group,
            start: self.start + range.start,
            end: self.start + range.end,
        }
    }
}

impl Index {
    /// Opens an index from owned bytes.
    pub fn from_bytes(data: Vec<u8>) -> Result<Self> {
        Self::from_storage(Bytes::Owned(data))
    }

    pub(crate) fn from_storage(data: Bytes) -> Result<Self> {
        Self::from_storage_version(data, None)
    }

    pub(crate) fn from_storage_version(data: Bytes, corrected_version: Option<u8>) -> Result<Self> {
        if data.len() < 5 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let mut header = Cursor::new(&data);
        if header.be_u32()? != MAGIC {
            return Err(ErrorKind::InvalidData("invalid index magic").into());
        }
        let version = corrected_version.unwrap_or(header.byte()?);
        if !(1..=3).contains(&version) {
            return Err(ErrorKind::UnsupportedVersion {
                format: "index",
                version: i64::from(version),
            }
            .into());
        }
        if data.len() < 5 + TOC_SIZE {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let toc_start = data.len() - TOC_SIZE;
        let mut toc = Cursor::new(&data[toc_start..]);
        let payload = toc.take(48)?;
        verify_crc(payload, toc.be_u32()?)?;
        let mut toc = Cursor::new(payload);
        let mut offsets = [0usize; 6];
        for offset in &mut offsets {
            *offset = as_usize(toc.be_u64()?)?;
            if *offset != 0 && !(5..=toc_start).contains(offset) {
                return Err(ErrorKind::InvalidData("index section offset out of bounds").into());
            }
        }
        // The TOC field order differs from physical section order.
        let [
            symbols_start,
            series_start,
            label_indices,
            label_offset_table,
            postings_start,
            table_start,
        ] = offsets;
        let series_end = if series_start == 0 {
            0
        } else if label_indices != 0 {
            label_indices
        } else {
            section_end(series_start, &offsets, toc_start)
        };
        let postings_end = if postings_start == 0 {
            0
        } else if label_offset_table != 0 {
            label_offset_table
        } else {
            section_end(postings_start, &offsets, toc_start)
        };
        if series_start > series_end || postings_start > postings_end {
            return Err(ErrorKind::InvalidData("reversed index section bounds").into());
        }
        let mut symbol_count = 0usize;
        let mut symbols_end = 0usize;
        let mut symbol_samples = Vec::new();
        if symbols_start != 0 {
            let end = section_end(symbols_start, &offsets, toc_start);
            let range = fixed_section(&data, symbols_start, end)?;
            symbols_end = range.end;
            let mut cursor = Cursor::new(&data[range.clone()]);
            let count = cursor.be_u32()? as usize;
            if count > cursor.remaining() {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            // The count is untrusted: grow with the symbols actually decoded
            // instead of reserving up front.
            let mut previous: Option<&[u8]> = None;
            for i in 0..count {
                let offset = range.end - cursor.remaining();
                let symbol = cursor.string()?;
                if previous.is_some_and(|prev| prev >= symbol.as_bytes()) {
                    return Err(ErrorKind::InvalidData("index symbols are not sorted").into());
                }
                previous = Some(symbol.as_bytes());
                if i.is_multiple_of(SYMBOL_FACTOR) {
                    symbol_samples
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    symbol_samples.push(offset);
                }
            }
            finished(&cursor)?;
            // Drop growth slack kept for the lifetime of the index.
            symbol_samples.shrink_to_fit();
            symbol_count = count;
        }

        let mut postings = 0..0;
        let mut all_postings_offset = None;
        let table = if table_start != 0 {
            let table_range = fixed_section(&data, table_start, toc_start)?;
            let mut cursor = Cursor::new(&data[table_range.clone()]);
            let count = cursor.be_u32()? as usize;
            if count > cursor.remaining() / 4 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            let table = if version == 1 {
                let mut entries = Vec::new();
                for _ in 0..count {
                    if cursor.uvarint()? != 2 {
                        return Err(
                            ErrorKind::InvalidData("postings entry must have two keys").into()
                        );
                    }
                    let name = cursor.string()?;
                    let name_end = table_range.end - cursor.remaining();
                    let value = cursor.string()?;
                    let value_end = table_range.end - cursor.remaining();
                    let offset = as_usize(cursor.uvarint()?)?;
                    if !(postings_start..postings_end).contains(&offset) {
                        return Err(ErrorKind::InvalidData("postings offset out of bounds").into());
                    }
                    if name.is_empty() && value.is_empty() {
                        all_postings_offset = Some(offset);
                    }
                    entries
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    entries.push(PostingsEntry {
                        name: name_end - name.len()..name_end,
                        value: value_end - value.len()..value_end,
                        offset,
                    });
                }
                finished(&cursor)?;
                // V1 stores postings keys in arbitrary order.
                entries.sort_unstable_by(|a, b| {
                    (&data[a.name.clone()], &data[a.value.clone()])
                        .cmp(&(&data[b.name.clone()], &data[b.value.clone()]))
                });
                if entries.windows(2).any(|pair| {
                    data[pair[0].name.clone()] == data[pair[1].name.clone()]
                        && data[pair[0].value.clone()] == data[pair[1].value.clone()]
                }) {
                    return Err(ErrorKind::InvalidData("duplicate postings keys").into());
                }
                entries.shrink_to_fit();
                PostingsTable::Full(entries)
            } else {
                let mut names: Vec<LabelNameGroup> = Vec::new();
                let mut samples: Vec<usize> = Vec::new();
                let mut previous: Option<(&str, &str)> = None;
                for _ in 0..count {
                    let entry_offset = table_range.end - cursor.remaining();
                    if cursor.uvarint()? != 2 {
                        return Err(
                            ErrorKind::InvalidData("postings entry must have two keys").into()
                        );
                    }
                    let name = cursor.string()?;
                    let value = cursor.string()?;
                    let offset = as_usize(cursor.uvarint()?)?;
                    if previous.is_some_and(|pair| pair >= (name, value)) {
                        return Err(ErrorKind::InvalidData("postings keys are not sorted").into());
                    }
                    if !(postings_start..postings_end).contains(&offset) {
                        return Err(ErrorKind::InvalidData("postings offset out of bounds").into());
                    }
                    if name.is_empty() && value.is_empty() {
                        all_postings_offset = Some(offset);
                    }
                    let same_name = previous.is_some_and(|(prev_name, _)| prev_name == name);
                    previous = Some((name, value));
                    if !same_name {
                        let samples_start = u32::try_from(samples.len())
                            .map_err(|_| ErrorKind::InvalidData("offset exceeds address space"))?;
                        samples
                            .try_reserve(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                        samples.push(entry_offset);
                        names
                            .try_reserve(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                        names.push(LabelNameGroup {
                            count: 1,
                            samples_start,
                        });
                    } else {
                        let group = names.last_mut().expect("current label name group");
                        if (group.count as usize).is_multiple_of(SYMBOL_FACTOR) {
                            samples
                                .try_reserve(1)
                                .map_err(|_| ErrorKind::AllocationFailed)?;
                            samples.push(entry_offset);
                        }
                        group.count += 1;
                    }
                }
                finished(&cursor)?;
                names.shrink_to_fit();
                samples.shrink_to_fit();
                PostingsTable::Sparse {
                    table_end: table_range.end,
                    names,
                    samples,
                }
            };
            if let Some(offset) = all_postings_offset {
                let range = fixed_section(&data, offset, postings_end)?;
                let mut cursor = Cursor::new(&data[range.clone()]);
                let count = cursor.be_u32()? as usize;
                if count != cursor.remaining() / 4 || !cursor.remaining().is_multiple_of(4) {
                    return Err(
                        ErrorKind::InvalidData("postings count does not match length").into(),
                    );
                }
                postings = range.start + 4..range.end;
                let mut previous = None;
                for _ in 0..count {
                    let reference = cursor.be_u32()?;
                    if previous.is_some_and(|old| old >= reference) {
                        return Err(
                            ErrorKind::InvalidData("series references are not sorted").into()
                        );
                    }
                    previous = Some(reference);
                    let offset = series_offset(version, u64::from(reference))?;
                    if !(series_start..series_end).contains(&offset) {
                        return Err(ErrorKind::InvalidData("series reference out of bounds").into());
                    }
                }
            } else if series_start != series_end {
                return Err(ErrorKind::InvalidData("missing all-series postings").into());
            }
            table
        } else if series_start != series_end {
            return Err(ErrorKind::InvalidData("missing postings table").into());
        } else if version == 1 {
            PostingsTable::Full(Vec::new())
        } else {
            PostingsTable::Sparse {
                table_end: 0,
                names: Vec::new(),
                samples: Vec::new(),
            }
        };
        Ok(Self {
            data,
            version,
            symbol_count,
            symbols_end,
            symbol_samples,
            series_range: series_start..series_end,
            postings,
            all_postings_offset,
            postings_end,
            table,
            validated: RwLock::new(HashSet::new()),
        })
    }

    /// Size in bytes of the encoded index, excluding filesystem overhead.
    pub fn size(&self) -> u64 {
        self.data.len() as u64
    }

    /// Go `index.Reader.SymbolTableSize`: eight bytes per 32 symbols, in every
    /// index version. This models Go's lookup table, not Rust memory use.
    pub fn symbol_table_size(&self) -> u64 {
        self.symbol_count.div_ceil(SYMBOL_FACTOR) as u64 * 8
    }

    /// Returns the interpreted index format version.
    ///
    /// Store discovery corrects the legacy metadata-v2 index header in memory.
    pub fn version(&self) -> u8 {
        self.version
    }

    /// Returns the number of indexed series, including fully deleted series.
    pub fn len(&self) -> usize {
        self.postings.len() / 4
    }

    /// Returns whether the index contains no series.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Iterate sorted, unique symbol strings without allocating or reading series.
    /// Symbols borrow the index and were validated when it opened.
    pub fn symbols(
        &self,
    ) -> impl DoubleEndedIterator<Item = &str> + ExactSizeIterator + FusedIterator {
        SymbolsIter {
            index: self,
            front: 0,
            front_offset: self
                .symbol_samples
                .first()
                .copied()
                .unwrap_or(self.symbols_end),
            back: self.symbol_count,
            back_block: usize::MAX,
            back_offsets: [0; SYMBOL_FACTOR],
        }
    }

    /// Preserve an already ordered postings iterator, as Go's block index does.
    /// Persisted series references are in label order. This adapter does not
    /// sort, deduplicate or validate arbitrary caller-supplied references.
    pub fn sorted_postings<I: IntoIterator<Item = SeriesRef>>(&self, postings: I) -> I::IntoIter {
        postings.into_iter()
    }

    /// Return sorted unique label names from the supplied series references.
    /// Records and labels are validated; chunk descriptors are not decoded.
    pub fn label_names_for(
        &self,
        postings: impl IntoIterator<Item = SeriesRef>,
    ) -> Result<Vec<&str>> {
        self.try_label_names_for(postings.into_iter().map(Ok))
    }

    /// Discover label names from a fallible reference iterator, propagating errors.
    pub fn try_label_names_for(
        &self,
        postings: impl IntoIterator<Item = Result<SeriesRef>>,
    ) -> Result<Vec<&str>> {
        // Deduplicate up to 32 distinct symbol-table positions on the stack so
        // typical queries need zero scratch allocation and resolve each symbol
        // once. If more distinct names appear, continue directly in the sorted
        // output vector so live memory never exceeds the result itself.
        let mut small = [0usize; 32];
        let mut small_len = 0usize;
        let mut overflow: Option<Vec<&str>> = None;
        for reference in postings {
            self.visit_label_name_positions(reference?, |position| {
                if let Some(names) = &mut overflow {
                    let name = self.symbol_at(position);
                    if let Err(slot) = names.binary_search(&name) {
                        if names.try_reserve(1).is_err() {
                            names
                                .try_reserve_exact(1)
                                .map_err(|_| ErrorKind::AllocationFailed)?;
                        }
                        names.insert(slot, name);
                    }
                } else if let Err(slot) = small[..small_len].binary_search(&position) {
                    if small_len < small.len() {
                        small.copy_within(slot..small_len, slot + 1);
                        small[slot] = position;
                        small_len += 1;
                    } else {
                        let mut names = Vec::new();
                        if names.try_reserve(small_len + 1).is_err() {
                            names
                                .try_reserve_exact(small_len + 1)
                                .map_err(|_| ErrorKind::AllocationFailed)?;
                        }
                        names.extend(small.iter().map(|&p| self.symbol_at(p)));
                        names.insert(slot, self.symbol_at(position));
                        overflow = Some(names);
                    }
                }
                Ok(())
            })?;
        }
        if let Some(names) = overflow {
            return Ok(names);
        }
        let mut symbols = Vec::new();
        symbols
            .try_reserve_exact(small_len)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        symbols.extend(
            small[..small_len]
                .iter()
                .map(|&position| self.symbol_at(position)),
        );
        Ok(symbols)
    }

    /// The symbol at a table position from [`Self::visit_label_name_positions`].
    pub(crate) fn symbol_at(&self, position: usize) -> &str {
        debug_assert!(position < self.symbol_count);
        let start = self.symbol_samples[position / SYMBOL_FACTOR];
        let mut cursor = Cursor::new(&self.data[start..self.symbols_end]);
        for _ in 0..(position % SYMBOL_FACTOR) {
            let len = cursor.uvarint().expect("validated symbol length") as usize;
            cursor.take(len).expect("validated symbol bytes");
        }
        let len = cursor.uvarint().expect("validated symbol length") as usize;
        validated_str(cursor.take(len).expect("validated symbol bytes"))
    }

    /// Returns sorted, unique label names, including fully deleted series.
    ///
    /// Names borrow the postings table. This does not read series or chunks.
    pub fn label_names(&self) -> Vec<&str> {
        self.label_names_iter().collect()
    }

    pub(crate) fn label_names_iter(&self) -> impl DoubleEndedIterator<Item = &str> {
        match &self.table {
            PostingsTable::Sparse {
                table_end,
                names,
                samples,
            } => {
                // Skip leading empty-name group (the all-postings key).
                let start = usize::from(names.first().is_some_and(|group| {
                    decode_table_name(
                        &self.data,
                        samples[group.samples_start as usize],
                        *table_end,
                    )
                    .is_empty()
                }));
                LabelNamesIter::Sparse {
                    data: &self.data,
                    table_end: *table_end,
                    samples,
                    names: &names[start..],
                }
            }
            PostingsTable::Full(entries) => {
                // Entries are sorted by name, then value: skip leading
                // empty-name entries and jump from one name to the next lazily
                // without allocating.
                let start =
                    entries.partition_point(|entry| self.table_bytes(&entry.name).is_empty());
                LabelNamesIter::Full {
                    index: self,
                    entries,
                    start,
                    end: entries.len(),
                }
            }
        }
    }

    /// Returns sorted, unique values for a label, including fully deleted series.
    ///
    /// Unknown names return an empty vector. Values borrow the postings table.
    /// Unlike Go's v2 reader, this takes no cancellation; use a querier for it.
    pub fn label_values(&self, name: &str) -> Vec<&str> {
        self.label_values_iter(name).collect()
    }

    pub(crate) fn label_values_iter<'a>(
        &'a self,
        name: &str,
    ) -> impl DoubleEndedIterator<Item = &'a str> {
        self.label_value_entries(name, b"").map(|(_, value)| value)
    }

    /// Returns a compact handle covering all indexed values of `name` starting
    /// with `prefix`, for [`Self::label_value_entries_in`].
    pub(crate) fn label_values_span(&self, name: &str, prefix: &[u8]) -> LabelValuesSpan {
        // Strings were validated at open and UTF-8 orders bytewise, so the
        // searches compare bytes without validating them again.
        let name = name.as_bytes();
        match &self.table {
            PostingsTable::Sparse {
                table_end,
                names,
                samples,
            } => {
                let Ok(group_idx) = names.binary_search_by(|group| {
                    decode_table_name(
                        &self.data,
                        samples[group.samples_start as usize],
                        *table_end,
                    )
                    .cmp(name)
                }) else {
                    return LabelValuesSpan::empty();
                };
                let group = names[group_idx];
                let count = group.count as usize;
                if prefix.is_empty() {
                    return LabelValuesSpan {
                        group: group_idx,
                        start: 0,
                        end: count,
                    };
                }
                let group_samples = &samples[group.samples_start as usize
                    ..group.samples_start as usize + count.div_ceil(SYMBOL_FACTOR)];
                // Find the first entry with value >= prefix.
                let block_idx = group_samples.partition_point(|&off| {
                    decode_table_entry(&self.data, off, *table_end).1 < prefix
                });
                let start = if block_idx == 0 {
                    0
                } else {
                    let block = block_idx - 1;
                    let mut pos = group_samples[block];
                    let mut index = block * SYMBOL_FACTOR;
                    let limit = (index + SYMBOL_FACTOR).min(count);
                    while index < limit {
                        let (_, value, _, next) = decode_table_entry(&self.data, pos, *table_end);
                        if value >= prefix {
                            break;
                        }
                        pos = next;
                        index += 1;
                    }
                    index
                };
                if start == count {
                    return LabelValuesSpan::empty();
                }
                // Values are sorted bytewise, so those with `prefix` are contiguous.
                let start_block = start / SYMBOL_FACTOR;
                let rel = group_samples[start_block + 1..].partition_point(|&off| {
                    decode_table_entry(&self.data, off, *table_end)
                        .1
                        .starts_with(prefix)
                });
                let last_block = start_block + rel;
                let scan_start = start.max(last_block * SYMBOL_FACTOR);
                let limit = ((last_block + 1) * SYMBOL_FACTOR).min(count);
                let mut pos = advance_table_entries(
                    &self.data,
                    *table_end,
                    group_samples[last_block],
                    scan_start - last_block * SYMBOL_FACTOR,
                );
                let mut end = scan_start;
                while end < limit {
                    let (_, value, _, next) = decode_table_entry(&self.data, pos, *table_end);
                    if !value.starts_with(prefix) {
                        break;
                    }
                    pos = next;
                    end += 1;
                }
                LabelValuesSpan {
                    group: group_idx,
                    start,
                    end,
                }
            }
            PostingsTable::Full(entries) => {
                let start = entries.partition_point(|entry| self.table_bytes(&entry.name) < name);
                // Like Go, the empty name yields the all-postings key's empty value.
                let end = start
                    + entries[start..]
                        .partition_point(|entry| self.table_bytes(&entry.name) == name);
                let value = |entry: &PostingsEntry| self.table_bytes(&entry.value);
                let start =
                    start + entries[start..end].partition_point(|entry| value(entry) < prefix);
                let end = start
                    + entries[start..end].partition_point(|entry| value(entry).starts_with(prefix));
                LabelValuesSpan {
                    group: 0,
                    start,
                    end,
                }
            }
        }
    }

    /// Yields each value of a label starting with `prefix` with its postings
    /// list offset, for [`Self::postings_at`].
    pub(crate) fn label_value_entries<'a>(
        &'a self,
        name: &str,
        prefix: &[u8],
    ) -> impl DoubleEndedIterator<Item = (PostingsOffset, &'a str)> {
        self.label_value_entries_in(self.label_values_span(name, prefix))
    }

    /// Yields the values of a span returned by [`Self::label_values_span`].
    pub(crate) fn label_value_entries_in(
        &self,
        span: LabelValuesSpan,
    ) -> impl DoubleEndedIterator<Item = (PostingsOffset, &str)> {
        match &self.table {
            PostingsTable::Sparse {
                table_end,
                names,
                samples,
            } => {
                if span.start >= span.end {
                    LabelValueEntriesIter::Sparse(SparseLabelValueEntriesIter {
                        data: &self.data,
                        table_end: *table_end,
                        samples: &[],
                        front: 0,
                        front_offset: usize::MAX,
                        back: 0,
                        back_block: usize::MAX,
                        back_offsets: [0; SYMBOL_FACTOR],
                    })
                } else {
                    let group = names[span.group];
                    let sample_count = (group.count as usize).div_ceil(SYMBOL_FACTOR);
                    let group_samples = &samples
                        [group.samples_start as usize..group.samples_start as usize + sample_count];
                    LabelValueEntriesIter::Sparse(SparseLabelValueEntriesIter {
                        data: &self.data,
                        table_end: *table_end,
                        samples: group_samples,
                        front: span.start,
                        front_offset: usize::MAX,
                        back: span.end,
                        back_block: usize::MAX,
                        back_offsets: [0; SYMBOL_FACTOR],
                    })
                }
            }
            PostingsTable::Full(entries) => LabelValueEntriesIter::Full {
                index: self,
                entries: &entries[span.start..span.end],
            },
        }
    }

    /// Returns all indexed series references in increasing order.
    ///
    /// The list was validated when the index opened. References borrow its
    /// bytes without decoding series records or allocating a reference vector.
    pub fn all_postings(&self) -> Postings<'_> {
        Postings::new(&self.data[self.postings.clone()])
    }

    /// Looks up the series references for an exact label name and value.
    ///
    /// Unknown pairs return an empty iterator. The selected list's checksum,
    /// length, ordering and reference membership are validated before returning.
    /// Series records are decoded separately by [`Self::series_by_ref`].
    /// The reserved pair `("", "")` returns all series references.
    pub fn postings(&self, name: &str, value: &str) -> Result<Postings<'_>> {
        match self.entry(name, value) {
            Some(entry) => self.postings_at(entry),
            None => Ok(Postings::new(&[])),
        }
    }

    /// Returns the postings list offset of an exact label name and value,
    /// for [`Self::postings_at`].
    pub(crate) fn entry(&self, name: &str, value: &str) -> Option<PostingsOffset> {
        let name = name.as_bytes();
        let value = value.as_bytes();
        match &self.table {
            PostingsTable::Sparse {
                table_end,
                names,
                samples,
            } => {
                let group_idx = names
                    .binary_search_by(|group| {
                        decode_table_name(
                            &self.data,
                            samples[group.samples_start as usize],
                            *table_end,
                        )
                        .cmp(name)
                    })
                    .ok()?;
                let group = names[group_idx];
                let count = group.count as usize;
                let group_samples = &samples[group.samples_start as usize
                    ..group.samples_start as usize + count.div_ceil(SYMBOL_FACTOR)];
                let idx = group_samples.partition_point(|&off| {
                    decode_table_entry(&self.data, off, *table_end).1 <= value
                });
                if idx == 0 {
                    return None;
                }
                let block = idx - 1;
                let mut pos = group_samples[block];
                let limit = (count - block * SYMBOL_FACTOR).min(SYMBOL_FACTOR);
                for _ in 0..limit {
                    let (_, entry_value, postings_offset, next) =
                        decode_table_entry(&self.data, pos, *table_end);
                    match entry_value.cmp(value) {
                        Ordering::Equal => return Some(PostingsOffset(postings_offset)),
                        Ordering::Greater => return None,
                        Ordering::Less => pos = next,
                    }
                }
                None
            }
            PostingsTable::Full(entries) => entries
                .binary_search_by(|entry| {
                    (
                        self.table_bytes(&entry.name),
                        self.table_bytes(&entry.value),
                    )
                        .cmp(&(name, value))
                })
                .ok()
                .map(|idx| PostingsOffset(entries[idx].offset)),
        }
    }

    /// Reads the postings at an offset from [`Self::label_value_entries`] or
    /// [`Self::entry`], with the same validation as [`Self::postings`].
    pub(crate) fn postings_at(&self, entry: PostingsOffset) -> Result<Postings<'_>> {
        let offset = entry.0;
        if self.all_postings_offset == Some(offset) {
            return Ok(self.all_postings());
        }
        if self
            .validated
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&offset)
        {
            // The immutable list passed its checksum and checks on first use.
            let length = u32::from_be_bytes(
                self.data[offset..offset + 4]
                    .try_into()
                    .expect("validated length"),
            ) as usize;
            return Ok(Postings::new(&self.data[offset + 8..offset + 4 + length]));
        }
        let range = fixed_section(&self.data, offset, self.postings_end)?;
        let mut cursor = Cursor::new(&self.data[range.clone()]);
        let count = cursor.be_u32()? as usize;
        if count != cursor.remaining() / 4 || !cursor.remaining().is_multiple_of(4) {
            return Err(ErrorKind::InvalidData("postings count does not match length").into());
        }
        let mut previous = None;
        // Both lists are strictly increasing, so membership in all postings
        // is checked by galloping forward rather than searching all of it
        // for each reference.
        let mut all = self.data[self.postings.clone()].as_chunks::<4>().0;
        for _ in 0..count {
            let reference = cursor.be_u32()?;
            if previous.is_some_and(|old| old >= reference) {
                return Err(ErrorKind::InvalidData("series references are not sorted").into());
            }
            previous = Some(reference);
            let offset = series_offset(self.version, u64::from(reference))?;
            if !self.series_range.contains(&offset) {
                return Err(ErrorKind::InvalidData("series reference out of bounds").into());
            }
            all = &all[crate::query::gallop(all, |bytes| u32::from_be_bytes(*bytes) < reference)..];
            if all.first().map(|bytes| u32::from_be_bytes(*bytes)) != Some(reference) {
                return Err(
                    ErrorKind::InvalidData("posting references an unindexed series").into(),
                );
            }
        }
        let mut validated = self.validated.write().unwrap_or_else(|e| e.into_inner());
        if validated.try_reserve(1).is_ok() {
            validated.insert(offset);
        }
        Ok(Postings::new(&self.data[range.start + 4..range.end]))
    }

    /// Merge exact values into sorted unique references without materializing output.
    /// Input values may be unordered or repeated. Selected lists are validated
    /// eagerly; the merge retains one cursor per nonempty input list.
    pub fn postings_for_values<I, V>(&self, name: &str, values: I) -> Result<MergedPostings<'_>>
    where
        I: IntoIterator<Item = V>,
        V: AsRef<str>,
    {
        MergedPostings::new(
            values
                .into_iter()
                .map(|value| self.postings(name, value.as_ref())),
        )
    }

    /// Merge all indexed values for a label, including an explicitly empty value.
    /// The reserved empty label name returns all-series postings.
    pub fn postings_for_all_label_values(&self, name: &str) -> Result<MergedPostings<'_>> {
        self.postings_for_label_matching(name, |_| true)
    }

    /// Merge indexed label values accepted by a callback without reading series.
    /// The callback is used only during construction and is not retained.
    pub fn postings_for_label_matching(
        &self,
        name: &str,
        matches: impl FnMut(&str) -> bool,
    ) -> Result<MergedPostings<'_>> {
        self.postings_for_prefix_matching(name, b"", matches)
    }

    /// Like [`Self::postings_for_label_matching`], skipping values that do not
    /// start with `prefix`, which the callback must reject.
    pub(crate) fn postings_for_prefix_matching(
        &self,
        name: &str,
        prefix: &[u8],
        mut matches: impl FnMut(&str) -> bool,
    ) -> Result<MergedPostings<'_>> {
        // Each entry is read at its table position, without searching again.
        MergedPostings::new(
            self.label_value_entries(name, prefix)
                .filter(|&(_, value)| matches(value))
                .map(|(entry, _)| self.postings_at(entry)),
        )
    }

    #[cfg(test)]
    fn contains_reference(&self, reference: u32) -> bool {
        let bytes = &self.data[self.postings.clone()];
        let mut low = 0;
        let mut high = bytes.len() / 4;
        while low < high {
            let mid = low + (high - low) / 2;
            let offset = mid * 4;
            let current = u32::from_be_bytes([
                bytes[offset],
                bytes[offset + 1],
                bytes[offset + 2],
                bytes[offset + 3],
            ]);
            match current.cmp(&reference) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Equal => return true,
                std::cmp::Ordering::Greater => high = mid,
            }
        }
        false
    }

    fn table_bytes(&self, range: &Range<usize>) -> &[u8] {
        &self.data[range.clone()]
    }

    fn table_string(&self, range: &Range<usize>) -> &str {
        // Cursor::string validated each stored range while opening the index.
        std::str::from_utf8(&self.data[range.clone()]).expect("validated postings table UTF-8")
    }

    /// Lazily decodes series in label order, stopping after the first error.
    pub fn series(&self) -> SeriesIter<'_> {
        SeriesIter {
            index: self,
            refs: self.data[self.postings.clone()].as_chunks::<4>().0.iter(),
            failed: false,
        }
    }

    /// Decodes a series previously referenced by this block.
    ///
    /// Stricter than Go's decoder: unsorted or duplicate label names, touching
    /// or overlapping chunk times and trailing record bytes are errors. Chunk
    /// references decode like Go: each delta is added with wrapping and may be
    /// zero or negative, so several chunks can share one reference.
    pub fn series_by_ref(&self, reference: SeriesRef) -> Result<Series<'_>> {
        let mut cursor = self.series_cursor(reference)?;
        let labels = self.series_labels(&mut cursor)?;
        self.series_with_labels(reference, labels, cursor)
    }

    /// [`Self::series_hash`] followed, when `keep` returns a value for the
    /// hash, by [`Self::series_by_ref`], verifying the record checksum once.
    ///
    /// Nothing is allocated before `keep` runs, so it can reserve memory for
    /// the decoded series first, as selection does.
    pub(crate) fn series_by_ref_if_hash<T>(
        &self,
        reference: SeriesRef,
        keep: impl FnOnce(u64) -> Result<Option<T>>,
    ) -> Result<Option<(Series<'_>, T)>> {
        let payload = self.series_payload(reference)?;
        let mut hash = crate::shard::StableHasher::default();
        self.visit_cursor_labels(&mut Cursor::new(payload), |label| {
            hash.label(label.name, label.value);
            Ok(())
        })?;
        let Some(kept) = keep(hash.finish())? else {
            return Ok(None);
        };
        let mut cursor = Cursor::new(payload);
        let labels = self.series_labels(&mut cursor)?;
        Ok(Some((
            self.series_with_labels(reference, labels, cursor)?,
            kept,
        )))
    }

    fn series_labels<'a>(&'a self, cursor: &mut Cursor<'a>) -> Result<Vec<Label<'a>>> {
        let count = as_usize(cursor.uvarint()?)?;
        if count > cursor.remaining() / 2 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let mut labels: Vec<Label<'_>> = Vec::with_capacity(count);
        for _ in 0..count {
            let name = self.symbol(cursor.uvarint()?)?;
            let value = self.symbol(cursor.uvarint()?)?;
            if labels.last().is_some_and(|label| label.name >= name) {
                return Err(ErrorKind::InvalidData("label names are not sorted and unique").into());
            }
            labels.push(Label { name, value });
        }
        Ok(labels)
    }

    fn series_cursor(&self, reference: SeriesRef) -> Result<Cursor<'_>> {
        Ok(Cursor::new(self.series_payload(reference)?))
    }

    // The checksum-verified record of a series.
    fn series_payload(&self, reference: SeriesRef) -> Result<&[u8]> {
        let offset = series_offset(self.version, reference.0)?;
        if !self.series_range.contains(&offset) {
            return Err(ErrorKind::InvalidData("series reference out of bounds").into());
        }
        let mut cursor = Cursor::new(&self.data[offset..self.series_range.end]);
        let length = as_usize(cursor.uvarint()?)?;
        let payload = cursor.take(length)?;
        verify_crc(payload, cursor.be_u32()?)?;
        Ok(payload)
    }

    /// Hashes a series' labels using Prometheus's stable sharding algorithm.
    ///
    /// Validates the record checksum and labels without allocating label/chunk
    /// vectors. Chunk descriptors are not decoded or validated by this operation.
    pub fn series_hash(&self, reference: SeriesRef) -> Result<u64> {
        let mut hash = crate::shard::StableHasher::default();
        self.visit_labels(reference, |label| {
            hash.label(label.name, label.value);
            Ok(())
        })?;
        Ok(hash.finish())
    }

    pub(crate) fn visit_labels<'a>(
        &'a self,
        reference: SeriesRef,
        visitor: impl FnMut(Label<'a>) -> Result<()>,
    ) -> Result<()> {
        let mut cursor = self.series_cursor(reference)?;
        self.visit_cursor_labels(&mut cursor, visitor)
    }

    /// Visit the symbol table positions of a series' label names.
    ///
    /// Checks the record like [`Self::visit_labels`], without decoding or
    /// validating the strings again: Go's `LabelNamesFor` also resolves only
    /// the distinct names. Symbols are sorted and unique, so strictly
    /// increasing positions are strictly increasing names.
    pub(crate) fn visit_label_name_positions(
        &self,
        reference: SeriesRef,
        mut visitor: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        let mut cursor = self.series_cursor(reference)?;
        let count = as_usize(cursor.uvarint()?)?;
        if count > cursor.remaining() / 2 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let mut previous = None;
        for _ in 0..count {
            let name = self.symbol_position(cursor.uvarint()?)?;
            self.symbol_position(cursor.uvarint()?)?;
            if previous.is_some_and(|previous| previous >= name) {
                return Err(ErrorKind::InvalidData("label names are not sorted and unique").into());
            }
            previous = Some(name);
            visitor(name)?;
        }
        Ok(())
    }

    fn visit_cursor_labels<'a>(
        &'a self,
        cursor: &mut Cursor<'a>,
        mut visitor: impl FnMut(Label<'a>) -> Result<()>,
    ) -> Result<()> {
        let count = as_usize(cursor.uvarint()?)?;
        if count > cursor.remaining() / 2 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let mut previous = None;
        for _ in 0..count {
            let name = self.symbol(cursor.uvarint()?)?;
            let value = self.symbol(cursor.uvarint()?)?;
            if previous.is_some_and(|previous| previous >= name) {
                return Err(ErrorKind::InvalidData("label names are not sorted and unique").into());
            }
            previous = Some(name);
            visitor(Label { name, value })?;
        }
        Ok(())
    }

    /// Lazily filters postings from this index by stable label hash.
    ///
    /// Errors are yielded once and terminate iteration. No chunks are read and
    /// no reference vector is allocated. References must belong to this index.
    /// Matches before a bad reference are yielded first; Go's eager
    /// `ShardedPostings` returns only the error.
    pub fn sharded_postings<I: IntoIterator<Item = SeriesRef>>(
        &self,
        postings: I,
        shard: Shard,
    ) -> ShardedPostings<'_, I::IntoIter> {
        ShardedPostings {
            index: self,
            postings: postings.into_iter(),
            shard,
            failed: false,
        }
    }

    fn series_with_labels<'a>(
        &'a self,
        reference: SeriesRef,
        labels: Vec<Label<'a>>,
        mut cursor: Cursor<'a>,
    ) -> Result<Series<'a>> {
        #[cfg(test)]
        SERIES_DECODES.with(|count| count.set(count.get() + 1));
        let count = as_usize(cursor.uvarint()?)?;
        if count > cursor.remaining() / 3 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let mut chunks: Vec<ChunkMeta> = Vec::with_capacity(count);
        for _ in 0..count {
            let min_time = match chunks.last() {
                None => cursor.varint()?,
                Some(previous) => add_time(previous.max_time, cursor.uvarint()?)?,
            };
            let max_time = add_time(min_time, cursor.uvarint()?)?;
            // Like Go's Decoder.Series, add the signed delta with two's
            // complement wrapping and no ordering check. Go's writer emits a
            // zero delta for repeated references. A reference is not checked
            // here: reading its chunk only validates the payload it addresses.
            let chunk_ref = match chunks.last() {
                None => cursor.uvarint()?,
                Some(previous) => previous.reference.0.wrapping_add_signed(cursor.varint()?),
            };
            if chunks
                .last()
                .is_some_and(|previous| min_time <= previous.max_time)
            {
                return Err(ErrorKind::InvalidData("chunk time ranges overlap").into());
            }
            chunks.push(ChunkMeta {
                min_time,
                max_time,
                reference: ChunkRef(chunk_ref),
            });
        }
        finished(&cursor)?;
        Ok(Series {
            reference,
            labels,
            chunks,
        })
    }

    pub(crate) fn series_memory_bound(&self, reference: SeriesRef) -> Result<usize> {
        let offset = series_offset(self.version, reference.0)?;
        if !self.series_range.contains(&offset) {
            return Err(ErrorKind::InvalidData("series reference out of bounds").into());
        }
        let mut cursor = Cursor::new(&self.data[offset..self.series_range.end]);
        let length = as_usize(cursor.uvarint()?)?;
        cursor.take(length)?;
        // Label pairs need at least two bytes; chunk triples at least three.
        // This bounds both allocated vectors before decoding either count.
        length
            .checked_mul(32)
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Series<'_>>()))
            .ok_or_else(|| {
                crate::Error::from(ErrorKind::InvalidData("series allocation bound overflow"))
            })
    }

    fn symbol(&self, reference: u64) -> Result<&str> {
        Ok(self.symbol_at(self.symbol_position(reference)?))
    }

    // The position in the symbol table of a series record's symbol reference.
    fn symbol_position(&self, reference: u64) -> Result<usize> {
        let reference = as_usize(reference)?;
        if self.version != 1 {
            if reference >= self.symbol_count {
                return Err(ErrorKind::InvalidData("symbol reference out of bounds").into());
            }
            return Ok(reference);
        }
        // V1 references are byte offsets into the symbol section.
        let block = self
            .symbol_samples
            .partition_point(|&offset| offset <= reference);
        if block == 0 || reference >= self.symbols_end {
            return Err(ErrorKind::InvalidData("symbol reference out of bounds").into());
        }
        let block = block - 1;
        let mut position = block * SYMBOL_FACTOR;
        let mut offset = self.symbol_samples[block];
        let limit = (position + SYMBOL_FACTOR).min(self.symbol_count);
        while position < limit {
            if offset == reference {
                return Ok(position);
            }
            if offset > reference {
                break;
            }
            let (_, next) = decode_symbol(&self.data, offset, self.symbols_end);
            offset = next;
            position += 1;
        }
        Err(ErrorKind::InvalidData("symbol reference out of bounds").into())
    }
}

fn series_offset(version: u8, reference: u64) -> Result<usize> {
    as_usize(
        reference
            .checked_mul(if version == 1 { 1 } else { 16 })
            .ok_or_else(|| {
                crate::Error::from(ErrorKind::InvalidData("series reference overflow"))
            })?,
    )
}

/// A fused iterator over one stable-hash shard of postings.
/// The adapter allocates no storage beyond its input iterator.
pub struct ShardedPostings<'a, P = Postings<'a>> {
    index: &'a Index,
    postings: P,
    shard: Shard,
    failed: bool,
}

impl<P: Iterator<Item = SeriesRef>> ShardedPostings<'_, P> {
    /// Consume the first remaining shard member at or above the target.
    /// References before the target are skipped without reading their series.
    /// Smaller targets never rewind. Supplied references must be ordered.
    pub fn seek(&mut self, target: SeriesRef) -> Option<Result<SeriesRef>> {
        self.advance(Some(target))
    }

    fn advance(&mut self, target: Option<SeriesRef>) -> Option<Result<SeriesRef>> {
        if self.failed {
            return None;
        }
        for reference in self.postings.by_ref() {
            if target.is_some_and(|target| reference < target) {
                continue;
            }
            match self.index.series_hash(reference) {
                Ok(hash) if self.shard.contains_hash(hash) => return Some(Ok(reference)),
                Ok(_) => {}
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            }
        }
        self.failed = true;
        None
    }
}

impl<P: Iterator<Item = SeriesRef>> Iterator for ShardedPostings<'_, P> {
    type Item = Result<SeriesRef>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance(None)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (
            0,
            if self.failed {
                Some(0)
            } else {
                self.postings.size_hint().1
            },
        )
    }
}

impl<P: Iterator<Item = SeriesRef>> FusedIterator for ShardedPostings<'_, P> {}

/// An iterator borrowing its index and ending permanently after an error.
pub struct SeriesIter<'a> {
    index: &'a Index,
    refs: std::slice::Iter<'a, [u8; 4]>,
    failed: bool,
}

impl<'a> Iterator for SeriesIter<'a> {
    type Item = Result<Series<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let bytes = self.refs.next()?;
        let reference = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        let result = self.index.series_by_ref(SeriesRef(u64::from(reference)));
        self.failed = result.is_err();
        Some(result)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(if self.failed { 0 } else { self.refs.len() }))
    }
}

impl FusedIterator for SeriesIter<'_> {}

/// Borrowed, validated series references in increasing order.
#[derive(Clone, Debug)]
pub struct Postings<'a> {
    refs: std::slice::Iter<'a, [u8; 4]>,
}

impl<'a> Postings<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            refs: data.as_chunks::<4>().0.iter(),
        }
    }

    /// Returns the remaining references as big-endian bytes.
    pub(crate) fn as_bytes(&self) -> &'a [[u8; 4]] {
        self.refs.as_slice()
    }

    /// Consume and return the first remaining reference at or above the target.
    /// Smaller targets never rewind; the next call continues after this result.
    pub fn seek(&mut self, target: SeriesRef) -> Option<SeriesRef> {
        let remaining = self.refs.as_slice();
        let offset = crate::query::gallop(remaining, |bytes| {
            u64::from(u32::from_be_bytes(*bytes)) < target.0
        });
        self.refs = remaining[offset..].iter();
        self.next()
    }
}

impl Iterator for Postings<'_> {
    type Item = SeriesRef;

    fn next(&mut self) -> Option<Self::Item> {
        self.refs.next().map(|bytes| {
            SeriesRef(u64::from(u32::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3],
            ])))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.refs.size_hint()
    }
}

impl ExactSizeIterator for Postings<'_> {}
impl FusedIterator for Postings<'_> {}

#[derive(Clone, Debug)]
struct PostingHead<'a> {
    reference: SeriesRef,
    remaining: Postings<'a>,
}
impl PartialEq for PostingHead<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.reference == other.reference
    }
}
impl Eq for PostingHead<'_> {}
impl PartialOrd for PostingHead<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for PostingHead<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.reference.cmp(&self.reference)
    }
}

/// A lazy sorted union of validated postings lists, borrowing index bytes.
/// Working storage scales with input lists, not the number of output references.
#[derive(Clone, Debug)]
pub struct MergedPostings<'a> {
    heap: BinaryHeap<PostingHead<'a>>,
}
impl<'a> MergedPostings<'a> {
    fn new(lists: impl IntoIterator<Item = Result<Postings<'a>>>) -> Result<Self> {
        let mut heads = Vec::new();
        for list in lists {
            let mut remaining = list?;
            if let Some(reference) = remaining.next() {
                heads
                    .try_reserve(1)
                    .map_err(|_| ErrorKind::AllocationFailed)?;
                heads.push(PostingHead {
                    reference,
                    remaining,
                });
            }
        }
        Ok(Self {
            heap: BinaryHeap::from(heads),
        })
    }

    /// Consume the first remaining reference at or above the target without rewinding.
    /// Each input cursor skips earlier references using binary search.
    pub fn seek(&mut self, target: SeriesRef) -> Option<SeriesRef> {
        // Advance only the lists behind the target, each sifted in O(log K),
        // instead of rebuilding the heap of all K lists on every seek.
        while let Some(mut head) = self.heap.peek_mut() {
            if head.reference >= target {
                break;
            }
            if let Some(reference) = head.remaining.seek(target) {
                head.reference = reference;
            } else {
                PeekMut::pop(head);
            }
        }
        self.next()
    }
}
impl Iterator for MergedPostings<'_> {
    type Item = SeriesRef;
    fn next(&mut self) -> Option<Self::Item> {
        let reference = self.heap.peek()?.reference;
        while self
            .heap
            .peek()
            .is_some_and(|head| head.reference == reference)
        {
            let mut head = self.heap.peek_mut().expect("nonempty postings heap");
            if let Some(next) = head.remaining.next() {
                head.reference = next;
            } else {
                PeekMut::pop(head);
            }
        }
        Some(reference)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (
            usize::from(!self.heap.is_empty()),
            self.heap.iter().try_fold(0usize, |total, head| {
                total.checked_add(head.remaining.len())?.checked_add(1)
            }),
        )
    }
}
impl FusedIterator for MergedPostings<'_> {}

fn as_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .map_err(|_| ErrorKind::InvalidData("offset exceeds address space").into())
}

fn add_time(base: i64, delta: u64) -> Result<i64> {
    i64::try_from(i128::from(base) + i128::from(delta))
        .map_err(|_| ErrorKind::InvalidData("chunk timestamp overflow").into())
}

fn finished(cursor: &Cursor<'_>) -> Result<()> {
    if cursor.remaining() == 0 {
        Ok(())
    } else {
        Err(ErrorKind::InvalidData("trailing bytes in index record").into())
    }
}

fn section_end(start: usize, offsets: &[usize; 6], toc_start: usize) -> usize {
    offsets
        .iter()
        .copied()
        .filter(|&offset| offset > start)
        .min()
        .unwrap_or(toc_start)
}

fn fixed_section(data: &[u8], offset: usize, end: usize) -> Result<Range<usize>> {
    let bytes = data
        .get(offset..end)
        .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
    let mut cursor = Cursor::new(bytes);
    let length = cursor.be_u32()? as usize;
    let payload = cursor.take(length)?;
    verify_crc(payload, cursor.be_u32()?)?;
    Ok(offset + 4..offset + 4 + length)
}

fn validated_str(bytes: &[u8]) -> &str {
    // Cursor::string validated each stored string while opening the index.
    std::str::from_utf8(bytes).expect("validated index UTF-8")
}

fn decode_symbol(data: &[u8], pos: usize, symbols_end: usize) -> (&str, usize) {
    let mut cursor = Cursor::new(&data[pos..symbols_end]);
    let len = cursor.uvarint().expect("validated symbol length") as usize;
    let bytes = cursor.take(len).expect("validated symbol bytes");
    let next_pos = symbols_end - cursor.remaining();
    (validated_str(bytes), next_pos)
}

fn decode_table_name(data: &[u8], pos: usize, table_end: usize) -> &[u8] {
    let mut cursor = Cursor::new(&data[pos..table_end]);
    let key_count = cursor.uvarint().expect("validated postings key count");
    debug_assert_eq!(key_count, 2);
    let name_len = cursor.uvarint().expect("validated postings name length") as usize;
    cursor
        .take(name_len)
        .expect("validated postings name bytes")
}

fn decode_table_entry(data: &[u8], pos: usize, table_end: usize) -> (&[u8], &[u8], usize, usize) {
    let mut cursor = Cursor::new(&data[pos..table_end]);
    let key_count = cursor.uvarint().expect("validated postings key count");
    debug_assert_eq!(key_count, 2);
    let name_len = cursor.uvarint().expect("validated postings name length") as usize;
    let name = cursor
        .take(name_len)
        .expect("validated postings name bytes");
    let value_len = cursor.uvarint().expect("validated postings value length") as usize;
    let value = cursor
        .take(value_len)
        .expect("validated postings value bytes");
    let offset = cursor.uvarint().expect("validated postings offset") as usize;
    let next_pos = table_end - cursor.remaining();
    (name, value, offset, next_pos)
}

fn advance_table_entries(data: &[u8], table_end: usize, mut pos: usize, steps: usize) -> usize {
    for _ in 0..steps {
        let (_, _, _, next) = decode_table_entry(data, pos, table_end);
        pos = next;
    }
    pos
}

struct SymbolsIter<'a> {
    index: &'a Index,
    front: usize,
    front_offset: usize,
    back: usize,
    back_block: usize,
    back_offsets: [usize; SYMBOL_FACTOR],
}

impl<'a> Iterator for SymbolsIter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let (symbol, next_offset) =
            decode_symbol(&self.index.data, self.front_offset, self.index.symbols_end);
        self.front_offset = next_offset;
        self.front += 1;
        Some(symbol)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.back - self.front;
        (len, Some(len))
    }
}

impl DoubleEndedIterator for SymbolsIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let block = self.back / SYMBOL_FACTOR;
        if block != self.back_block {
            let mut pos = self.index.symbol_samples[block];
            let block_start = block * SYMBOL_FACTOR;
            let fill_len = (self.back - block_start + 1).min(SYMBOL_FACTOR);
            for slot in &mut self.back_offsets[..fill_len] {
                *slot = pos;
                let (_, next) = decode_symbol(&self.index.data, pos, self.index.symbols_end);
                pos = next;
            }
            self.back_block = block;
        }
        let pos = self.back_offsets[self.back % SYMBOL_FACTOR];
        let (symbol, _) = decode_symbol(&self.index.data, pos, self.index.symbols_end);
        Some(symbol)
    }
}

impl ExactSizeIterator for SymbolsIter<'_> {}
impl FusedIterator for SymbolsIter<'_> {}

enum LabelNamesIter<'a> {
    Sparse {
        data: &'a [u8],
        table_end: usize,
        samples: &'a [usize],
        names: &'a [LabelNameGroup],
    },
    Full {
        index: &'a Index,
        entries: &'a [PostingsEntry],
        start: usize,
        end: usize,
    },
}

impl<'a> Iterator for LabelNamesIter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Sparse {
                data,
                table_end,
                samples,
                names,
            } => {
                let (first, rest) = names.split_first()?;
                *names = rest;
                Some(validated_str(decode_table_name(
                    data,
                    samples[first.samples_start as usize],
                    *table_end,
                )))
            }
            Self::Full {
                index,
                entries,
                start,
                end,
            } => {
                if *start >= *end {
                    return None;
                }
                let name = index.table_string(&entries[*start].name);
                let bytes = name.as_bytes();
                *start += entries[*start..*end]
                    .partition_point(|entry| index.table_bytes(&entry.name) == bytes);
                Some(name)
            }
        }
    }
}

impl DoubleEndedIterator for LabelNamesIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Sparse {
                data,
                table_end,
                samples,
                names,
            } => {
                let (last, rest) = names.split_last()?;
                *names = rest;
                Some(validated_str(decode_table_name(
                    data,
                    samples[last.samples_start as usize],
                    *table_end,
                )))
            }
            Self::Full {
                index,
                entries,
                start,
                end,
            } => {
                if *start >= *end {
                    return None;
                }
                let name = index.table_string(&entries[*end - 1].name);
                let bytes = name.as_bytes();
                *end = *start
                    + entries[*start..*end]
                        .partition_point(|entry| index.table_bytes(&entry.name) < bytes);
                Some(name)
            }
        }
    }
}

impl FusedIterator for LabelNamesIter<'_> {}

struct SparseLabelValueEntriesIter<'a> {
    data: &'a [u8],
    table_end: usize,
    samples: &'a [usize],
    front: usize,
    front_offset: usize,
    back: usize,
    back_block: usize,
    back_offsets: [usize; SYMBOL_FACTOR],
}

// V2/V3 sparse iteration is the common path; boxing it would add a heap
// allocation per lookup.
#[allow(clippy::large_enum_variant)]
enum LabelValueEntriesIter<'a> {
    Sparse(SparseLabelValueEntriesIter<'a>),
    Full {
        index: &'a Index,
        entries: &'a [PostingsEntry],
    },
}

impl<'a> Iterator for LabelValueEntriesIter<'a> {
    type Item = (PostingsOffset, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Sparse(iter) => {
                if iter.front >= iter.back {
                    return None;
                }
                if iter.front_offset == usize::MAX {
                    iter.front_offset = advance_table_entries(
                        iter.data,
                        iter.table_end,
                        iter.samples[iter.front / SYMBOL_FACTOR],
                        iter.front % SYMBOL_FACTOR,
                    );
                }
                let (_, value, postings_offset, next_offset) =
                    decode_table_entry(iter.data, iter.front_offset, iter.table_end);
                iter.front_offset = next_offset;
                iter.front += 1;
                Some((PostingsOffset(postings_offset), validated_str(value)))
            }
            Self::Full { index, entries } => {
                let (first, rest) = entries.split_first()?;
                *entries = rest;
                Some((
                    PostingsOffset(first.offset),
                    index.table_string(&first.value),
                ))
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = match self {
            Self::Sparse(iter) => iter.back - iter.front,
            Self::Full { entries, .. } => entries.len(),
        };
        (len, Some(len))
    }
}

impl DoubleEndedIterator for LabelValueEntriesIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Sparse(iter) => {
                if iter.front >= iter.back {
                    return None;
                }
                iter.back -= 1;
                let block = iter.back / SYMBOL_FACTOR;
                if block != iter.back_block {
                    let mut pos = iter.samples[block];
                    let block_start = block * SYMBOL_FACTOR;
                    let fill_len = (iter.back - block_start + 1).min(SYMBOL_FACTOR);
                    for slot in &mut iter.back_offsets[..fill_len] {
                        *slot = pos;
                        let (_, _, _, next) = decode_table_entry(iter.data, pos, iter.table_end);
                        pos = next;
                    }
                    iter.back_block = block;
                }
                let pos = iter.back_offsets[iter.back % SYMBOL_FACTOR];
                let (_, value, postings_offset, _) =
                    decode_table_entry(iter.data, pos, iter.table_end);
                Some((PostingsOffset(postings_offset), validated_str(value)))
            }
            Self::Full { index, entries } => {
                let (last, rest) = entries.split_last()?;
                *entries = rest;
                Some((PostingsOffset(last.offset), index.table_string(&last.value)))
            }
        }
    }
}

impl ExactSizeIterator for LabelValueEntriesIter<'_> {}
impl FusedIterator for LabelValueEntriesIter<'_> {}

#[cfg(test)]
thread_local! {
    static SERIES_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn series_decode_count() -> usize {
    SERIES_DECODES.with(std::cell::Cell::get)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::crc32c;

    fn uvarint(mut n: u64, bytes: &mut Vec<u8>) {
        while n >= 128 {
            bytes.push(n as u8 | 128);
            n >>= 7;
        }
        bytes.push(n as u8);
    }

    fn varint(n: i64, bytes: &mut Vec<u8>) {
        uvarint(((n as u64) << 1) ^ ((n >> 63) as u64), bytes);
    }

    fn section(payload: &[u8], bytes: &mut Vec<u8>) -> usize {
        let offset = bytes.len();
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&crc32c(payload).to_be_bytes());
        offset
    }

    fn fixture() -> (Vec<u8>, SeriesRef) {
        let mut bytes = MAGIC.to_be_bytes().to_vec();
        bytes.push(2);
        let mut symbols = 2u32.to_be_bytes().to_vec();
        for symbol in ["__name__", "temperature"] {
            uvarint(symbol.len() as u64, &mut symbols);
            symbols.extend_from_slice(symbol.as_bytes());
        }
        let symbols_offset = section(&symbols, &mut bytes);
        let series_start = bytes.len();
        while !bytes.len().is_multiple_of(16) {
            bytes.push(0);
        }
        let reference = SeriesRef((bytes.len() / 16) as u64);
        let mut series = vec![1, 0, 1, 2];
        varint(-100, &mut series);
        uvarint(20, &mut series);
        uvarint(8, &mut series);
        uvarint(30, &mut series);
        uvarint(40, &mut series);
        varint(24, &mut series);
        uvarint(series.len() as u64, &mut bytes);
        bytes.extend_from_slice(&series);
        bytes.extend_from_slice(&crc32c(&series).to_be_bytes());
        let series_end = bytes.len();
        while !bytes.len().is_multiple_of(4) {
            bytes.push(0);
        }
        let mut postings = 1u32.to_be_bytes().to_vec();
        postings.extend_from_slice(&(reference.0 as u32).to_be_bytes());
        let postings_offset = section(&postings, &mut bytes);
        let mut table = 1u32.to_be_bytes().to_vec();
        table.extend_from_slice(&[2, 0, 0]);
        uvarint(postings_offset as u64, &mut table);
        let table_offset = section(&table, &mut bytes);
        let mut toc = Vec::new();
        for offset in [
            symbols_offset,
            series_start,
            series_end,
            table_offset,
            postings_offset,
            table_offset,
        ] {
            toc.extend_from_slice(&(offset as u64).to_be_bytes());
        }
        bytes.extend_from_slice(&toc);
        bytes.extend_from_slice(&crc32c(&toc).to_be_bytes());
        (bytes, reference)
    }

    // Literal v2 section assembly for cases absent from the Go-generated fixtures.
    fn wire_index(
        symbols: &[&str],
        records: &[Vec<u8>],
        pairs: &[(&str, &str, Vec<usize>)],
    ) -> (Vec<u8>, Vec<SeriesRef>) {
        wire_index_version(symbols, records, pairs, 2)
    }

    fn wire_index_version(
        symbols: &[&str],
        records: &[Vec<u8>],
        pairs: &[(&str, &str, Vec<usize>)],
        version: u8,
    ) -> (Vec<u8>, Vec<SeriesRef>) {
        let mut bytes = MAGIC.to_be_bytes().to_vec();
        bytes.push(version);
        let mut payload = (symbols.len() as u32).to_be_bytes().to_vec();
        for symbol in symbols {
            uvarint(symbol.len() as u64, &mut payload);
            payload.extend_from_slice(symbol.as_bytes());
        }
        let symbols_start = section(&payload, &mut bytes);
        let series_start = bytes.len();
        let mut references = Vec::new();
        for record in records {
            while version != 1 && !bytes.len().is_multiple_of(16) {
                bytes.push(0);
            }
            references.push(SeriesRef(
                bytes.len() as u64 / if version == 1 { 1 } else { 16 },
            ));
            uvarint(record.len() as u64, &mut bytes);
            bytes.extend_from_slice(record);
            bytes.extend_from_slice(&crc32c(record).to_be_bytes());
        }
        let series_end = bytes.len();
        while !bytes.len().is_multiple_of(4) {
            bytes.push(0);
        }
        let postings_start = bytes.len();
        let mut entries = vec![("", "", (0..records.len()).collect::<Vec<_>>())];
        entries.extend_from_slice(pairs);
        let mut table = (entries.len() as u32).to_be_bytes().to_vec();
        for (name, value, series) in entries {
            let mut postings = (series.len() as u32).to_be_bytes().to_vec();
            for position in series {
                postings.extend_from_slice(&(references[position].0 as u32).to_be_bytes());
            }
            let offset = section(&postings, &mut bytes);
            table.push(2);
            for key in [name, value] {
                uvarint(key.len() as u64, &mut table);
                table.extend_from_slice(key.as_bytes());
            }
            uvarint(offset as u64, &mut table);
        }
        let table_start = section(&table, &mut bytes);
        let mut toc = Vec::new();
        for offset in [
            symbols_start,
            series_start,
            series_end,
            table_start,
            postings_start,
            table_start,
        ] {
            toc.extend_from_slice(&(offset as u64).to_be_bytes());
        }
        bytes.extend_from_slice(&toc);
        bytes.extend_from_slice(&crc32c(&toc).to_be_bytes());
        (bytes, references)
    }

    fn record(labels: &[(u64, u64)], chunks: &[u8], count: u64) -> Vec<u8> {
        let mut payload = Vec::new();
        uvarint(labels.len() as u64, &mut payload);
        for &(name, value) in labels {
            uvarint(name, &mut payload);
            uvarint(value, &mut payload);
        }
        uvarint(count, &mut payload);
        payload.extend_from_slice(chunks);
        payload
    }

    fn toc_offset(bytes: &[u8], field: usize) -> usize {
        let offset = bytes.len() - TOC_SIZE + field * 8;
        u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize
    }

    fn fix_section_crc(bytes: &mut [u8], start: usize) {
        let length = u32::from_be_bytes(bytes[start..start + 4].try_into().unwrap()) as usize;
        let end = start + 4 + length;
        let checksum = crc32c(&bytes[start + 4..end]);
        bytes[end..end + 4].copy_from_slice(&checksum.to_be_bytes());
    }

    fn set_toc_offset(bytes: &mut [u8], field: usize, value: usize) {
        let toc = bytes.len() - TOC_SIZE;
        bytes[toc + field * 8..toc + (field + 1) * 8]
            .copy_from_slice(&(value as u64).to_be_bytes());
        let checksum = crc32c(&bytes[toc..toc + 48]);
        bytes[toc + 48..].copy_from_slice(&checksum.to_be_bytes());
    }

    fn assert_bad_series(payload: Vec<u8>, expected: &str) {
        let (bytes, references) = wire_index(&["a", "b", "v"], &[payload], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        assert!(
            matches!((index.series_by_ref(references[0])).as_ref().map_err(|e| e.kind()), Err(ErrorKind::InvalidData(actual)) if *actual == expected)
        );
    }

    #[test]
    fn empty_v2_indexes_open_and_all_iterators_are_empty() {
        let (bytes, _) = wire_index(&[], &[], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        assert!(index.is_empty());
        assert_eq!(index.len(), 0);
        assert!(index.label_names().is_empty());
        assert!(index.label_values("missing").is_empty());
        assert_eq!(index.all_postings().len(), 0);
        assert_eq!(index.postings("", "").unwrap().len(), 0);
        let mut series = index.series();
        assert_eq!(series.size_hint(), (0, Some(0)));
        assert!(series.next().is_none());
        assert!(series.next().is_none());
    }

    #[test]
    fn zero_chunk_series_retain_empty_and_unicode_label_values() {
        let payload = record(&[(1, 0), (2, 3)], &[], 0);
        let (bytes, references) = wire_index(&["", "a", "b", "東京"], &[payload], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        let series = index.series_by_ref(references[0]).unwrap();
        assert_eq!(
            series.labels,
            [
                Label {
                    name: "a",
                    value: ""
                },
                Label {
                    name: "b",
                    value: "東京"
                }
            ]
        );
        assert!(series.chunks.is_empty());
    }

    #[test]
    fn many_postings_values_cover_start_middle_end_and_missing_gaps() {
        let values: Vec<_> = (1..1000).map(|value| format!("{value:03}")).collect();
        let mut symbols: Vec<_> = values.iter().map(String::as_str).collect();
        symbols.extend(["bar", "foo", "i"]);
        let records: Vec<_> = (0..999)
            .map(|value| record(&[(1000, 999), (1001, value)], &[], 0))
            .collect();
        let mut pairs = vec![("foo", "bar", (0..999).collect::<Vec<_>>())];
        pairs.extend(
            values
                .iter()
                .enumerate()
                .map(|(position, value)| ("i", value.as_str(), vec![position])),
        );
        let (bytes, references) = wire_index(&symbols, &records, &pairs);
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.label_names(), ["foo", "i"]);
        assert_eq!(index.label_values("i"), values);
        assert_eq!(
            index.postings("foo", "bar").unwrap().collect::<Vec<_>>(),
            references
        );
        for value in [
            "001", "002", "031", "032", "033", "127", "128", "129", "998", "999",
        ] {
            let position = value.parse::<usize>().unwrap() - 1;
            let found = index.postings("i", value).unwrap().collect::<Vec<_>>();
            assert_eq!(found, [references[position]], "{value}");
            assert_eq!(
                index.series_by_ref(found[0]).unwrap().labels[1].value,
                value
            );
        }
        for value in [
            "", "000", "126a", "127a", "127b", "128a", "128b", "129a", "999a",
        ] {
            assert_eq!(index.postings("i", value).unwrap().len(), 0, "{value}");
        }
        // Go returns the all-postings key's empty value for the empty name.
        assert_eq!(index.label_values(""), [""]);
        for name in ["", "a", "fooz", "j", "東京"] {
            if !name.is_empty() {
                assert!(index.label_values(name).is_empty(), "{name}");
            }
            assert_eq!(index.postings(name, "bar").unwrap().len(), 0);
        }
    }

    #[test]
    fn symbols_include_controls_and_support_reverse_access_order() {
        let symbols: Vec<_> = (0..100).map(|n| char::from(n).to_string()).collect();
        let borrowed: Vec<_> = symbols.iter().map(String::as_str).collect();
        let (bytes, _) = wire_index(&borrowed, &[], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        for n in (0..100).rev() {
            assert_eq!(index.symbol(n).unwrap(), symbols[n as usize]);
        }
        for reference in [100, u64::MAX] {
            assert!(index.symbol(reference).is_err());
        }
    }

    #[test]
    fn symbols_reject_duplicates_reversed_order_and_invalid_utf8() {
        for symbols in [["a", "a"], ["b", "a"]] {
            let (bytes, _) = wire_index(&symbols, &[], &[]);
            assert!(matches!(
                (Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData("index symbols are not sorted"))
            ));
        }
        let (mut bytes, _) = wire_index(&["a"], &[], &[]);
        let start = toc_offset(&bytes, 0);
        bytes[start + 9] = 0xff;
        fix_section_crc(&mut bytes, start);
        assert!(matches!(
            (Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
    }

    #[test]
    fn symbol_counts_must_consume_the_complete_section() {
        for count in [0u32, 2, u32::MAX] {
            let (mut bytes, _) = wire_index(&["a"], &[], &[]);
            let start = toc_offset(&bytes, 0);
            bytes[start + 4..start + 8].copy_from_slice(&count.to_be_bytes());
            fix_section_crc(&mut bytes, start);
            assert!(Index::from_bytes(bytes).is_err(), "count {count}");
        }
    }

    #[test]
    fn series_reject_duplicate_or_reversed_label_names() {
        for labels in [vec![(0, 2), (0, 2)], vec![(1, 2), (0, 2)]] {
            assert_bad_series(
                record(&labels, &[], 0),
                "label names are not sorted and unique",
            );
        }
    }

    #[test]
    fn series_reject_impossible_counts_and_trailing_bytes() {
        for payload in [vec![127], vec![0, 127], vec![0, 1, 0, 0], vec![0x80; 10]] {
            let (bytes, references) = wire_index(&[], &[payload], &[]);
            let index = Index::from_bytes(bytes).unwrap();
            assert!(index.series_by_ref(references[0]).is_err());
        }
        assert_bad_series(vec![0, 0, 1], "trailing bytes in index record");
    }

    #[test]
    fn chunk_times_accept_zero_and_adjacent_nonoverlapping_ranges() {
        let chunks = [0, 10, 1, 1, 9, 2, 1, 9, 2];
        let (bytes, references) = wire_index(&[], &[record(&[], &chunks, 3)], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        let series = index.series_by_ref(references[0]).unwrap();
        assert_eq!(
            series.chunks,
            [
                ChunkMeta {
                    min_time: 0,
                    max_time: 10,
                    reference: ChunkRef(1)
                },
                ChunkMeta {
                    min_time: 11,
                    max_time: 20,
                    reference: ChunkRef(2)
                },
                ChunkMeta {
                    min_time: 21,
                    max_time: 30,
                    reference: ChunkRef(3)
                }
            ]
        );
    }

    #[test]
    fn chunk_time_boundaries_reject_overlap_and_overflow() {
        assert_bad_series(
            record(&[], &[0, 10, 1, 0, 10, 2], 2),
            "chunk time ranges overlap",
        );
        let mut chunks = Vec::new();
        varint(i64::MAX, &mut chunks);
        chunks.extend([1, 1]);
        assert_bad_series(record(&[], &chunks, 1), "chunk timestamp overflow");
        let mut chunks = Vec::new();
        varint(i64::MAX, &mut chunks);
        chunks.extend([0, 1, 1, 0, 2]);
        assert_bad_series(record(&[], &chunks, 2), "chunk timestamp overflow");
    }

    #[test]
    fn chunk_references_accept_any_delta_and_wrap_like_go() {
        let decode = |first: u64, delta: i64| {
            let mut chunks = vec![0, 10];
            uvarint(first, &mut chunks);
            chunks.extend([1, 9]);
            varint(delta, &mut chunks);
            let (bytes, references) = wire_index(&[], &[record(&[], &chunks, 2)], &[]);
            let index = Index::from_bytes(bytes).unwrap();
            let series = index.series_by_ref(references[0]).unwrap();
            series
                .chunks
                .iter()
                .map(|chunk| chunk.reference.get())
                .collect::<Vec<_>>()
        };
        assert_eq!(decode(100, 0), [100, 100]);
        assert_eq!(decode(100, -1), [100, 99]);
        assert_eq!(decode(100, -101), [100, u64::MAX]);
        assert_eq!(decode(100, i64::MIN), [100, (1 << 63) + 100]);
        assert_eq!(decode(u64::MAX, 2), [u64::MAX, 1]);
    }

    #[test]
    fn series_reference_arithmetic_and_region_boundaries_are_checked() {
        let (bytes, references) = wire_index(&[], &[vec![0, 0]], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        assert!(index.series_by_ref(references[0]).is_ok());
        for reference in [
            SeriesRef(0),
            SeriesRef(references[0].0 + 1),
            SeriesRef(u64::MAX),
        ] {
            assert!(index.series_by_ref(reference).is_err());
            assert!(index.series_memory_bound(reference).is_err());
        }
    }

    #[test]
    fn toc_offsets_reject_outside_file_and_reversed_regions_with_valid_crc() {
        for field in 0..6 {
            for offset in [1, 4, usize::MAX] {
                let (mut bytes, _) = fixture();
                set_toc_offset(&mut bytes, field, offset);
                assert!(
                    Index::from_bytes(bytes).is_err(),
                    "field {field}, offset {offset}"
                );
            }
        }
        for (field, value_field) in [(2, 0), (3, 0)] {
            let (mut bytes, _) = fixture();
            let offset = toc_offset(&bytes, value_field);
            set_toc_offset(&mut bytes, field, offset);
            assert!(matches!(
                (Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData("reversed index section bounds"))
            ));
        }
    }

    #[test]
    fn postings_table_keys_must_be_unique_and_lexicographically_ordered() {
        for pairs in [
            vec![("b", "v", vec![0]), ("a", "v", vec![0])],
            vec![("a", "v", vec![0]), ("a", "v", vec![0])],
            vec![("a", "z", vec![0]), ("a", "a", vec![0])],
        ] {
            let (bytes, _) = wire_index(&[], &[vec![0, 0]], &pairs);
            assert!(matches!(
                (Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidData("postings keys are not sorted"))
            ));
        }
    }

    #[test]
    fn postings_table_count_and_key_arity_are_validated_before_lookup() {
        for (position, replacement) in [(3, 0), (3, 2), (4, 1), (4, 3)] {
            let (mut bytes, _) = wire_index(&[], &[vec![0, 0]], &[]);
            let start = toc_offset(&bytes, 5);
            bytes[start + 4 + position] = replacement;
            fix_section_crc(&mut bytes, start);
            assert!(Index::from_bytes(bytes).is_err(), "position {position}");
        }
    }

    #[test]
    fn labels_borrow_symbols_and_chunks_decode_deltas() {
        let (bytes, reference) = fixture();
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.len(), 1);
        let series = index.series().next().unwrap().unwrap();
        assert_eq!(series.reference, reference);
        assert_eq!(
            series.labels,
            [Label {
                name: "__name__",
                value: "temperature"
            }]
        );
        assert_eq!(
            series.chunks,
            [
                ChunkMeta {
                    min_time: -100,
                    max_time: -80,
                    reference: ChunkRef(8)
                },
                ChunkMeta {
                    min_time: -50,
                    max_time: -10,
                    reference: ChunkRef(32)
                },
            ]
        );
        let text_pointer = series.labels[0].name.as_ptr() as usize;
        let data_start = index.data.as_ptr() as usize;
        assert!((data_start..data_start + index.data.len()).contains(&text_pointer));
    }

    #[test]
    fn truncated_indexes_are_errors() {
        let (bytes, _) = fixture();
        for end in 0..bytes.len() {
            assert!(
                Index::from_bytes(bytes[..end].to_vec()).is_err(),
                "length {end}"
            );
        }
    }

    #[test]
    fn unsupported_versions_are_explicit() {
        for version in [0, 4, 255] {
            let (mut bytes, _) = fixture();
            bytes[4] = version;
            assert!(
                matches!((Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()), Err(ErrorKind::UnsupportedVersion { format: "index", version: actual }) if *actual == i64::from(version))
            );
        }
    }

    #[test]
    fn stable_hash_validates_labels_without_decoding_chunks() {
        for payload in [
            record(&[(0, 2), (0, 2)], &[], 0),
            record(&[(1, 2), (0, 2)], &[], 0),
            record(&[(0, 99)], &[], 0),
            vec![2, 0],
        ] {
            let (bytes, refs) = wire_index(&["a", "b", "v"], &[payload], &[]);
            let index = Index::from_bytes(bytes).unwrap();
            assert!(index.series_hash(refs[0]).is_err());
        }
        let (bytes, refs) = wire_index(&["hello", "world"], &[record(&[(0, 1)], &[], 99)], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.series_hash(refs[0]).unwrap(), 0x347c_8ee7_a9e2_9708);
        assert!(index.series_by_ref(refs[0]).is_err());
    }

    #[test]
    fn merged_postings_and_seeks_match_a_materialized_union() {
        for count in 0..33 {
            let lists = (0..count)
                .map(|list| {
                    (0..97u32)
                        .filter(|value| (value + list) % (list + 2) == 0)
                        .flat_map(u32::to_be_bytes)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            let make =
                || MergedPostings::new(lists.iter().map(|list| Ok(Postings::new(list)))).unwrap();
            let mut expected = lists
                .iter()
                .flat_map(|list| Postings::new(list))
                .collect::<Vec<_>>();
            expected.sort_unstable();
            expected.dedup();
            let union = make();
            let (lower, upper) = union.size_hint();
            assert!(lower <= expected.len());
            assert!(upper.unwrap() >= expected.len());
            assert_eq!(union.clone().collect::<Vec<_>>(), expected);
            for targets in [
                vec![0, 0, 0, 17, 17, 0, 45, 96, 0, 200, 0],
                vec![200, 0],
                (0..100).collect(),
            ] {
                let mut union = make();
                let mut expected = expected.iter().copied();
                for target in targets {
                    let target = SeriesRef(target);
                    assert_eq!(
                        union.seek(target),
                        expected.find(|reference| *reference >= target)
                    );
                }
                assert_eq!(union.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
            }
        }
        let list = [1u32, 4, 8]
            .into_iter()
            .flat_map(u32::to_be_bytes)
            .collect::<Vec<_>>();
        let mut postings = Postings::new(&list);
        assert_eq!(postings.seek(SeriesRef(2)), Some(SeriesRef(4)));
        assert_eq!(postings.len(), 1);
        assert_eq!(postings.seek(SeriesRef(0)), Some(SeriesRef(8)));
        assert_eq!(postings.seek(SeriesRef(u64::MAX)), None);
        assert_eq!(postings.size_hint(), (0, Some(0)));
        assert_eq!(postings.next(), None);
    }

    #[test]
    fn empty_index_helpers_and_unknown_labels_are_empty() {
        let (bytes, _) = wire_index(&[], &[], &[]);
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.symbols().len(), 0);
        assert!(index.label_names_for([]).unwrap().is_empty());
        for name in ["", "unknown"] {
            assert!(
                index
                    .postings_for_all_label_values(name)
                    .unwrap()
                    .next()
                    .is_none()
            );
            assert!(
                index
                    .postings_for_values(name, ["", "unknown"])
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
        let mut called = false;
        index
            .postings_for_label_matching("unknown", |_| {
                called = true;
                true
            })
            .unwrap();
        assert!(!called);
    }

    #[test]
    fn label_names_for_checks_records_and_input_errors_without_decoding_chunks() {
        let records = [record(&[(1, 2)], &[], 99), record(&[(0, 2)], &[], 99)];
        let (bytes, refs) = wire_index(&["a", "b", "v"], &records, &[]);
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(
            index.label_names_for([refs[0], refs[0], refs[1]]).unwrap(),
            ["a", "b"]
        );
        assert!(index.series_by_ref(refs[0]).is_err());
        assert!(index.label_names_for([SeriesRef(0)]).is_err());
        assert!(matches!(
            (index.try_label_names_for([
                Ok(refs[0]),
                Err(ErrorKind::InvalidData("input error").into())
            ]))
            .as_ref()
            .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData("input error"))
        ));
        for record in [
            record(&[(0, 2), (0, 2)], &[], 0),
            record(&[(0, 99)], &[], 0),
        ] {
            let (bytes, refs) = wire_index(&["a", "b", "v"], &[record], &[]);
            let index = Index::from_bytes(bytes).unwrap();
            assert!(index.label_names_for(refs).is_err());
        }
        let (mut bytes, refs) = wire_index(&["a", "v"], &[record(&[(0, 1)], &[], 0)], &[]);
        bytes[refs[0].get() as usize * 16 + 2] ^= 1;
        let index = Index::from_bytes(bytes).unwrap();
        assert!(index.label_names_for(refs).is_err());
    }

    #[test]
    fn union_checks_selected_postings_before_returning_and_filters_eagerly() {
        let (mut bytes, _) = wire_index(
            &["a", "v"],
            &[record(&[(0, 1)], &[], 0)],
            &[("a", "v", vec![0])],
        );
        let index = Index::from_bytes(bytes.clone()).unwrap();
        let entry = index.entry("a", "v").unwrap();
        bytes[entry.0 + 4] ^= 1;
        let index = Index::from_bytes(bytes).unwrap();
        assert!(index.postings_for_values("a", ["absent", "v"]).is_err());
        assert!(index.postings_for_all_label_values("a").is_err());
        let mut called = 0;
        let mut postings = index
            .postings_for_label_matching("a", |_| {
                called += 1;
                false
            })
            .unwrap();
        assert_eq!(called, 1);
        assert!(postings.next().is_none());
        assert!(postings.seek(SeriesRef(0)).is_none());
    }

    #[test]
    fn sharded_generic_inputs_fuse_and_seek_skips_unread_records() {
        let (bytes, reference) = fixture();
        let index = Index::from_bytes(bytes).unwrap();
        let shard = Shard::new(0, 1).unwrap();
        let mut postings = index.sharded_postings([SeriesRef(0), reference], shard);
        assert_eq!(postings.seek(reference).unwrap().unwrap(), reference);
        assert!(postings.seek(reference).is_none());
        assert_eq!(postings.size_hint(), (0, Some(0)));
        let mut postings = index.sharded_postings([SeriesRef(0), reference], shard);
        assert!(postings.next().unwrap().is_err());
        assert!(postings.seek(reference).is_none());
        assert!(postings.next().is_none());
        let mut calls = 0;
        let input = std::iter::from_fn(|| {
            calls += 1;
            (calls > 1).then_some(reference)
        });
        let mut postings = index.sharded_postings(input, shard);
        assert!(postings.next().is_none());
        assert!(postings.next().is_none());
        assert!(postings.seek(reference).is_none());
        assert_eq!(calls, 1);
    }

    #[test]
    fn v1_byte_references_and_unordered_postings() {
        let (bytes, references) = wire_index_version(
            &["a", "b", "v"],
            &[record(&[(13, 17)], &[], 0), record(&[(15, 17)], &[], 0)],
            &[("b", "v", vec![1]), ("a", "v", vec![0])],
            1,
        );
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.version(), 1);
        assert_eq!(index.label_names(), ["a", "b"]);
        assert_eq!(index.label_values("a"), ["v"]);
        assert_eq!(index.all_postings().collect::<Vec<_>>(), references);
        for (position, name) in ["a", "b"].into_iter().enumerate() {
            assert_eq!(
                index.postings(name, "v").unwrap().collect::<Vec<_>>(),
                [references[position]]
            );
            let series = index.series_by_ref(references[position]).unwrap();
            assert_eq!(series.labels, [Label { name, value: "v" }]);
            assert!(index.series_memory_bound(references[position]).unwrap() > 0);
        }
        for reference in [0, 12, 14, 16, 18, u64::MAX] {
            assert!(index.symbol(reference).is_err(), "symbol {reference}");
        }
        for reference in [0, u64::MAX] {
            assert!(index.series_by_ref(SeriesRef(reference)).is_err());
            assert!(index.series_memory_bound(SeriesRef(reference)).is_err());
        }
    }

    #[test]
    fn v1_symbol_offsets_point_to_multibyte_length_prefixes() {
        let long = "a".repeat(128);
        let (bytes, refs) =
            wire_index_version(&[&long, "z"], &[record(&[(13, 143)], &[], 0)], &[], 1);
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.symbol(13).unwrap(), long);
        assert_eq!(index.symbol(143).unwrap(), "z");
        assert!(index.symbol(14).is_err());
        assert_eq!(
            index.series_by_ref(refs[0]).unwrap().labels,
            [Label {
                name: &long,
                value: "z"
            }]
        );
    }

    #[test]
    fn v1_rejects_duplicate_postings_keys() {
        let (bytes, _) = wire_index_version(
            &["a", "v"],
            &[record(&[(13, 15)], &[], 0)],
            &[("a", "v", vec![0]), ("a", "v", vec![0])],
            1,
        );
        assert!(matches!(
            (Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData("duplicate postings keys"))
        ));
    }

    #[test]
    fn v3_uses_v2_series_and_symbol_references() {
        let (mut bytes, reference) = fixture();
        bytes[4] = 3;
        let index = Index::from_bytes(bytes).unwrap();
        assert_eq!(index.version(), 3);
        assert_eq!(index.all_postings().collect::<Vec<_>>(), [reference]);
        let series = index.series_by_ref(reference).unwrap();
        assert_eq!(series.labels[0].value, "temperature");
        assert_eq!(series.chunks.len(), 2);
        assert_eq!(index.symbol_samples.len(), 1);
    }

    #[test]
    fn checksums_are_checked_at_open_and_during_iteration() {
        let (mut bytes, reference) = fixture();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        assert!(matches!(
            (Index::from_bytes(bytes)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::ChecksumMismatch)
        ));

        let (mut bytes, _) = fixture();
        bytes[reference.0 as usize * 16 + 1] ^= 1;
        let index = Index::from_bytes(bytes).unwrap();
        let mut series = index.series();
        assert!(matches!(
            series
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::ChecksumMismatch))
        ));
        assert!(series.next().is_none());
        assert!(series.next().is_none());
    }

    #[test]
    fn invalid_symbol_reference_is_rejected_even_with_valid_crc() {
        let (mut bytes, reference) = fixture();
        let start = reference.0 as usize * 16;
        let length = usize::from(bytes[start]);
        bytes[start + 2] = 2;
        let checksum = crc32c(&bytes[start + 1..start + 1 + length]);
        bytes[start + 1 + length..start + 5 + length].copy_from_slice(&checksum.to_be_bytes());
        let index = Index::from_bytes(bytes).unwrap();
        assert!(matches!(
            (index.series().next())
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData(
                "symbol reference out of bounds"
            )))
        ));
    }

    #[test]
    fn timestamps_allow_large_unsigned_deltas_but_reject_overflow() {
        assert_eq!(add_time(i64::MIN, u64::MAX).unwrap(), i64::MAX);
        assert!(add_time(1, i64::MAX as u64).is_err());
    }

    #[test]
    fn absent_legacy_sections_do_not_define_region_bounds() {
        for fields in [&[2][..], &[3][..], &[2, 3][..]] {
            let (mut data, reference) = fixture();
            let toc = data.len() - TOC_SIZE;
            for field in fields {
                data[toc + field * 8..toc + (field + 1) * 8].fill(0);
            }
            let crc = crc32c(&data[toc..toc + 48]);
            data[toc + 48..].copy_from_slice(&crc.to_be_bytes());
            let index = Index::from_bytes(data).unwrap();
            assert_eq!(index.len(), 1);
            assert_eq!(index.series_by_ref(reference).unwrap().chunks.len(), 2);
        }
    }

    #[test]
    fn label_lookup_matches_series_labels_without_copying_strings() {
        use std::collections::{BTreeMap, BTreeSet};

        for bytes in [
            include_bytes!("../../../testdata/tsdb/xor/index").as_slice(),
            include_bytes!("../../../testdata/tsdb/encodings/index").as_slice(),
        ] {
            let index = Index::from_bytes(bytes.to_vec()).unwrap();
            let mut expected = BTreeMap::<&str, BTreeSet<&str>>::new();
            let mut refs = BTreeMap::<(&str, &str), Vec<SeriesRef>>::new();
            for series in index.series() {
                let series = series.unwrap();
                for label in series.labels {
                    expected.entry(label.name).or_default().insert(label.value);
                    refs.entry((label.name, label.value))
                        .or_default()
                        .push(series.reference);
                }
            }
            assert_eq!(
                index.label_names(),
                expected.keys().copied().collect::<Vec<_>>()
            );
            for (name, values) in expected {
                assert_eq!(
                    index.label_values(name),
                    values.into_iter().collect::<Vec<_>>()
                );
            }
            for ((name, value), expected) in refs {
                let mut actual = index.postings(name, value).unwrap();
                assert_eq!(actual.len(), expected.len());
                assert_eq!(actual.by_ref().collect::<Vec<_>>(), expected);
                assert!(actual.next().is_none());
                assert_eq!(actual.size_hint(), (0, Some(0)));
            }
            assert_eq!(index.all_postings().len(), index.len());
            assert_eq!(
                index.postings("", "").unwrap().collect::<Vec<_>>(),
                index.all_postings().collect::<Vec<_>>()
            );
            assert_eq!(index.label_values(""), [""]);
            assert!(index.label_values("missing").is_empty());
            assert_eq!(index.postings("missing", "").unwrap().len(), 0);
            assert_eq!(index.postings("__name__", "missing").unwrap().len(), 0);
            let start = index.data.as_ptr() as usize;
            for name in index.label_names() {
                assert!((start..start + index.data.len()).contains(&(name.as_ptr() as usize)));
            }
        }
    }

    #[test]
    fn selected_postings_validate_checksums_counts_order_and_membership() {
        let original = include_bytes!("../../../testdata/tsdb/encodings/index").to_vec();
        let index = Index::from_bytes(original.clone()).unwrap();
        let entry = index.entry("__name__", "long_start_timestamps").unwrap();
        let range = fixed_section(&original, entry.0, index.postings_end).unwrap();
        let first = index.all_postings().next().unwrap().get() as u32;
        let unindexed = first + 1;
        assert!(index.series_range.contains(&(unindexed as usize * 16)));
        assert!(!index.contains_reference(unindexed));

        for (case, expected) in [
            (0, "checksum"),
            (1, "postings count does not match length"),
            (2, "series references are not sorted"),
            (3, "series reference out of bounds"),
            (4, "posting references an unindexed series"),
        ] {
            let mut bytes = original.clone();
            match case {
                0 => bytes[range.start + 4] ^= 1,
                1 => bytes[range.start..range.start + 4].copy_from_slice(&0u32.to_be_bytes()),
                2 => bytes[range.start + 8..range.start + 12].copy_from_slice(&first.to_be_bytes()),
                3 => bytes[range.start + 4..range.start + 8].copy_from_slice(&0u32.to_be_bytes()),
                4 => bytes[range.start + 4..range.start + 8]
                    .copy_from_slice(&unindexed.to_be_bytes()),
                _ => unreachable!(),
            }
            if case != 0 {
                let crc = crc32c(&bytes[range.clone()]);
                bytes[range.end..range.end + 4].copy_from_slice(&crc.to_be_bytes());
            }
            let index = Index::from_bytes(bytes).unwrap();
            assert_eq!(
                index.postings("__name__", "mixed_encodings").unwrap().len(),
                1
            );
            match (index.postings("__name__", "long_start_timestamps"))
                .as_ref()
                .map_err(|e| e.kind())
            {
                Err(ErrorKind::ChecksumMismatch) => assert_eq!(expected, "checksum"),
                Err(ErrorKind::InvalidData(reason)) => assert_eq!(expected, *reason),
                result => panic!("unexpected result for {expected}: {result:?}"),
            }
        }
    }

    #[test]
    fn postings_seek_finds_the_first_reference_at_or_after_the_target() {
        let index =
            Index::from_bytes(include_bytes!("../../../testdata/tsdb/encodings/index").to_vec())
                .unwrap();
        let all: Vec<SeriesRef> = index.all_postings().collect();
        assert!(all.len() > 1);
        let skipped = |skip: usize| {
            let mut postings = index.all_postings();
            for _ in 0..skip {
                postings.next();
            }
            postings
        };
        for skip in 0..all.len().min(64) {
            for &target in &all[skip..all.len().min(skip + 40)] {
                assert_eq!(skipped(skip).seek(target), Some(target));
                let after = SeriesRef(target.0 + 1);
                assert_eq!(
                    skipped(skip).seek(after),
                    all[skip..].iter().copied().find(|&r| r >= after)
                );
            }
            // Targets behind the position never rewind.
            assert_eq!(skipped(skip).seek(SeriesRef(0)), all.get(skip).copied());
        }
    }

    #[test]
    fn label_names_iter_supports_forward_reverse_and_alternating_steps() {
        let index =
            Index::from_bytes(include_bytes!("../../../testdata/tsdb/encodings/index").to_vec())
                .unwrap();
        let expected = index.label_names();
        assert!(expected.len() >= 2);
        let reversed: Vec<&str> = index.label_names_iter().rev().collect();
        let mut expected_rev = expected.clone();
        expected_rev.reverse();
        assert_eq!(reversed, expected_rev);

        let mut iter = index.label_names_iter();
        let mut front = Vec::new();
        let mut back = Vec::new();
        while let Some(name) = iter.next() {
            front.push(name);
            let Some(name) = iter.next_back() else {
                break;
            };
            back.push(name);
        }
        assert!(iter.next().is_none());
        assert!(iter.next_back().is_none());
        back.reverse();
        front.extend(back);
        assert_eq!(front, expected);
    }

    #[test]
    fn sparse_symbols_and_postings_match_across_block_boundaries() {
        // 100 distinct values crosses three 32-entry sampling blocks (0, 32, 64, 96).
        let values: Vec<String> = (0..100).map(|i| format!("val_{i:03}")).collect();
        let mut sym_strings = vec!["__name__".to_owned(), "k".to_owned(), "m".to_owned()];
        sym_strings.extend(values.iter().cloned());
        let sym_refs: Vec<&str> = sym_strings.iter().map(String::as_str).collect();
        let series_records: Vec<Vec<u8>> = (0..100)
            .map(|i| record(&[(0, 2), (1, 3 + i as u64)], &[], 0))
            .collect();
        let postings: Vec<(&str, &str, Vec<usize>)> =
            std::iter::once(("__name__", "m", (0..100).collect()))
                .chain(
                    values
                        .iter()
                        .enumerate()
                        .map(|(i, v)| ("k", v.as_str(), vec![i])),
                )
                .collect();
        let (bytes, refs) = wire_index(&sym_refs, &series_records, &postings);
        let index = Index::from_bytes(bytes).unwrap();

        // Symbols forward, reverse, alternating, and exact-size.
        assert_eq!(index.symbols().len(), sym_refs.len());
        assert_eq!(index.symbols().collect::<Vec<_>>(), sym_refs);
        let mut expected_rev = sym_refs.clone();
        expected_rev.reverse();
        assert_eq!(index.symbols().rev().collect::<Vec<_>>(), expected_rev);
        let mut sym_iter = index.symbols();
        let mut front = Vec::new();
        let mut back = Vec::new();
        while let Some(s) = sym_iter.next() {
            front.push(s);
            if let Some(b) = sym_iter.next_back() {
                back.push(b);
            }
        }
        back.reverse();
        front.extend(back);
        assert_eq!(front, sym_refs);

        // Label values forward, reverse, alternating, and prefix ranges across boundaries.
        assert_eq!(index.label_names(), ["__name__", "k"]);
        assert_eq!(index.label_values("k"), values);
        let mut values_rev = values.clone();
        values_rev.reverse();
        assert_eq!(
            index.label_values_iter("k").rev().collect::<Vec<_>>(),
            values_rev
        );

        // Exact lookup at every index including block boundaries (0, 31, 32, 33, 63, 64, 95, 96, 99)
        // plus misses before, between, and after.
        for (i, v) in values.iter().enumerate() {
            let found: Vec<SeriesRef> = index.postings("k", v).unwrap().collect();
            assert_eq!(found, [refs[i]], "postings mismatch at {i}");
        }
        for missing in [
            "", "val_", "val_031a", "val_032a", "val_063a", "val_099a", "zzz",
        ] {
            assert_eq!(index.postings("k", missing).unwrap().len(), 0);
        }

        // Prefix scans covering empty, single-block, multi-block, and miss cases.
        for prefix in [
            b"".as_slice(),
            b"val_00",
            b"val_03",
            b"val_06",
            b"val_09",
            b"val_1",
            b"a",
            b"z",
        ] {
            let expected: Vec<&str> = values
                .iter()
                .map(String::as_str)
                .filter(|v| v.as_bytes().starts_with(prefix))
                .collect();
            let got: Vec<&str> = index
                .label_value_entries("k", prefix)
                .map(|(_, v)| v)
                .collect();
            assert_eq!(got, expected, "prefix {:?}", std::str::from_utf8(prefix));
            let mut rev_expected = expected.clone();
            rev_expected.reverse();
            let got_rev: Vec<&str> = index
                .label_value_entries("k", prefix)
                .rev()
                .map(|(_, v)| v)
                .collect();
            assert_eq!(got_rev, rev_expected);
        }

        // Series decoding across all 100 symbols exercises sampled symbol lookups.
        for (i, &reference) in refs.iter().enumerate() {
            let series = index.series_by_ref(reference).unwrap();
            assert_eq!(series.labels[1].value, values[i]);
        }
    }

    #[test]
    fn v1_sparse_symbols_validate_exact_byte_offsets_across_blocks() {
        // 70 symbols crosses two 32-symbol sampling blocks.
        let syms: Vec<String> = (0..70).map(|i| format!("sym_{i:03}")).collect();
        let sym_refs: Vec<&str> = syms.iter().map(String::as_str).collect();
        // Symbol table starts at byte 5 (magic+ver) + 4 (section len) + 4 (count) = 13.
        // Each "sym_NNN" has 1-byte length (7) + 7 bytes = 8 bytes.
        let sym_offset = |i: usize| 13u64 + (i as u64) * 8;
        let records = [
            record(&[(sym_offset(0), sym_offset(31))], &[], 0),
            record(&[(sym_offset(32), sym_offset(69))], &[], 0),
        ];
        let (bytes, refs) = wire_index_version(&sym_refs, &records, &[], 1);
        let index = Index::from_bytes(bytes).unwrap();
        let s0 = index.series_by_ref(refs[0]).unwrap();
        assert_eq!(s0.labels[0].name, "sym_000");
        assert_eq!(s0.labels[0].value, "sym_031");
        let s1 = index.series_by_ref(refs[1]).unwrap();
        assert_eq!(s1.labels[0].name, "sym_032");
        assert_eq!(s1.labels[0].value, "sym_069");

        // Mid-symbol byte offset inside a sampled block must be rejected.
        let bad_records = [record(&[(sym_offset(0), sym_offset(35) + 1)], &[], 0)];
        let (bad_bytes, bad_refs) = wire_index_version(&sym_refs, &bad_records, &[], 1);
        let bad_index = Index::from_bytes(bad_bytes).unwrap();
        assert!(matches!(
            bad_index
                .series_by_ref(bad_refs[0])
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData("symbol reference out of bounds"))
        ));
    }
}
