# Research and reader design

Research performed on 2026-11-10 before implementing the reader. The local
Prometheus source reference was commit
[`0e62286556b1cb798d0afdde11f11689b6cfcd7a`](https://github.com/prometheus/prometheus/tree/0e62286556b1cb798d0afdde11f11689b6cfcd7a).
Compatibility is stated in terms of disk versions and encoding tags, not a broad
claim to support all blocks written by a particular Prometheus release.
The later full-directory reader was checked against Prometheus commit
[`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`](https://github.com/prometheus/prometheus/tree/bd517f6636ce1b6263dada9dfecb3fe92c84d96f).
It reconstructs an immutable head view from persisted files. The later write
path (`Db`) reproduces Go's appenders, WAL/WBL, head chunks, compaction and
retention against the same commit; see [Compaction](#compaction-and-retention).

## Existing implementations

| Project | What informed the decision |
| --- | --- |
| [`tsdb` 0.3.3](https://docs.rs/tsdb/0.3.3/tsdb/) / [tsdb-poc](https://github.com/mkrull/tsdb-poc) | Existing Rust disk reader with index, chunk and metadata modules. Its public documentation does not establish the tombstone and compatibility coverage needed here. It also occupies the crate name `tsdb`. |
| [`rusty-chunkenc` 0.1.2](https://docs.rs/rusty-chunkenc/0.1.2/rusty_chunkenc/) | Useful XOR prior art. Documentation marks folder/index support as work in progress and histograms as unimplemented; its owned chunk API differs from the desired borrowed iterator. |
| [`prometheus`](https://github.com/tikv/rust-prometheus) | A metrics instrumentation client, not a disk block reader. |

These projects are prior art, not dependencies or evidence that existing readers
cannot work. A small format reader gives this crate control over borrowing,
fallible iteration, corruption handling, and explicit unsupported versions.
The implementation does not copy Go's storage interfaces, pools, appenders,
head management, compaction, or query engine. Compatibility requires decoding
the same binary format; it does not require reproducing the TSDB architecture.

## Read and write direction

The crate's scope is reading **and writing** Prometheus data directories. The
first versions implemented the reader, with writing planned. Read-only describes the current `Block` handle,
not a permanent boundary for the crate.

The planned writer is a separate owning `BlockWriter` with a consuming finish
operation. Inputs are label strings and `Sample` values, independent of the
reader's `Index`; output references are assigned while encoding. Borrowed
`Label` views are also usable for streaming a read block into a writer, and
callers can own strings where a longer lifetime is required. No trait hierarchy,
generic storage backend, or public stub writer is needed to preserve this path.

Implementation stages:

1. Standalone XOR/XOR2 encoding is implemented through
   `EncodedChunk::from_float_samples`, sharing appender decisions with replay
   size tracking and comparing exact bytes with Go.
2. Chunk segments and index v2 output, with explicit ordering validation,
   symbol collection, alignment, references and CRC32C.
3. Metadata, tombstone output and complete immutable block finalization. Write
   into a temporary directory and publish only after successful completion;
   choose explicit durability and cleanup behavior when this is implemented.
4. Go-writer/Rust-reader and Rust-writer/Go-reader interoperability suites.

Histogram encoders should accept the existing typed histogram values and
optional start timestamps. A future block writer must reject unsupported
values instead of silently dropping ST or converting integer counts to floats.
The standalone scalar API takes an explicit encoding choice; XOR has no ST
field and intentionally omits it, as documented.

Shared format models and encoding helpers should live below the independent
reader/writer implementations as each writer is introduced. The writer remains
independent of the read-only WAL/head replay described below. No mutation or
compaction machinery is needed in an opened reader.

`BlockMeta` exposes every field of the pinned Prometheus schema, including all
statistics and compaction sources, parents, flags and hints. It ignores extension
fields from other systems and retains canonical uppercase ULIDs as strings. A writer still needs an
explicit extension-preservation and validation policy before serializing it.

`BlockMeta::from_json` applies Go's zero/default and null rules, merges duplicate
objects, and reuses earlier elements while decoding repeated arrays. A private
wire representation retains backing elements beyond an array's shortened length
until decoding finishes. Empty/null arrays clear those retained values. Keys
match case-insensitively, including Go's Unicode equivalents of ASCII letters.
Integer metadata fields reject fractions/exponents and overflow; versions use
signed 64-bit values. A preprocessing pass replaces malformed string Unicode
and enforces Go's nesting limit while borrowing valid input. Serde visitors
decode fields directly without a generic JSON DOM.

Metadata ULIDs use the pinned non-strict decoder; directory names use strict,
case-insensitive validation. Discovery retains original directory order before
the two time sorts and permits mismatched/repeated metadata identities.
Corruption, ancestry and deletion use normalized metadata IDs. `Block::path`
retains the canonical opening path. Head replay reuses loaded metadata rather
than reopening a guessed ULID directory. Explicit `Store::from_blocks` retains
its documented unique-ID validation and canonical identity ordering.

The [metadata oracle](../../../testdata/tsdb/METADATA.md) covers 4,881 JSON/ULID cases,
83 discovery layouts, exact sizes, corruption and eight WAL cutoff cases on both
backends. Inputs remain unchanged; reversed metadata bounds follow Go's opening
acceptance while query range validation remains separate.

`Block::tombstones` borrows normalized inclusive deletion intervals. `get` returns
a borrowed slice, `iter` traverses groups by increasing reference, and `total`
counts normalized intervals, independently of the writer's `numTombstones` field.
Unknown references are retained. `Tombstones::from_bytes` also reads complete
standalone files and validates their CRC and encoded records. Reversed records
follow Go's encoded-order insertion and may retain unsorted intervals. Valid
intervals use sort/coalesce normalization and binary query lookups. Noncanonical
groups use bounded, accounted buffers for Go's clipping, per-chunk insertion and
distinct iteration/seek deletion cursors. See the
[tombstone oracle](../../../testdata/tsdb/tombstone-order/README.md).

`Block::size` caches the total bytes of metadata, index, optional tombstones and
all numeric chunk files when opening. It excludes filesystem overhead and
unrelated files. `Index::size` reports the encoded index length. Numeric segment
filenames are sorted lexicographically, matching Go's ordinal chunk references;
they need not be consecutive or padded. Buffered and mapped readers share this
file list. All constructors validate chunk-directory presence and segment
headers before opening the index and tombstones. All selected segment files are
checked before the first header error is returned, matching Go's opening phases.
Buffered reads use eight header bytes per file; payload validation remains lazy.
The [opening oracle](../../../testdata/tsdb/BLOCK-OPEN.md) covers 593 cases, including
simultaneous failures. All opened files must remain unchanged.

`Block::chunk(ChunkRef)` exposes complete immutable encoded chunks. It validates
segment framing, supported encoding, minimum payload header and CRC before
returning `EncodedChunk`. Sample-body validation remains lazy. `bytes` excludes
the framing length/tag/CRC, `encoding` returns the wire tag, and `num_samples`
reads the header with the appropriate histogram/ST mask. References come from
the block index; the API applies neither tombstones nor range clipping, matching
Go's immutable block chunk reader. Encoded bytes preserve reserved resolutions
and reset headers even when decoded samples project them.

`EncodedChunk::new` borrows a standalone payload; `from_bytes` owns a vector.
Neither has a segment checksum to verify. `samples` and `float_histogram_samples`
borrow the payload. `into_samples` and `into_float_histogram_samples` move its
storage into a decoder. Buffered query iteration now uses this transfer, removing
the previous encoded-body copy. The internal bit cursor can own the complete
record buffer while starting after its tag/header; no shifting or second vector
allocation is needed. Mapped reads and consumed mapped chunks remain borrowed.
`EncodedChunk::into_owned` and `ChunkSamples::into_owned` detach either complete
chunks or partially consumed decoder state; already owned storage moves unchanged.

This exposes persisted block chunks. The query adapters below add slicing,
head/composite encoding and cross-source chunk merging.

### Encoded block chunk queries

`Block::chunks`, `Querier::chunks` and selected block `SeriesHandle::chunks`
return a fused iterator of `QueryChunk` values containing inclusive bounds and
an encoded payload. Selection reuses the sample querier's matching, sharding,
range overrides and series presence. Chunk iteration ignores the series-only
hint, as Go's chunk querier does. A single block ignores the selection limit.

The iterator filters metadata before reading payloads. When neither tombstones
nor trimming intersect a chunk, it returns the stored bytes and index bounds
without constructing a sample decoder. Mapped chunks keep borrowing their
source. Affected chunks stream through the existing scalar/histogram encoders;
no vector of all surviving samples is built. The output retains its original
encoding and obtains its bounds from surviving samples. Histogram projection
occurs while decoding, as in Go's recoding path. Empty filtered chunks disappear;
a selected series can still have no returned chunks. Iterator failures are
reported once and terminate the stream.

Query controls are shared with sample iteration. A complete output chunk charges
its header count atomically; a rejected charge consumes no sample quota. Intact
reads reserve payload bytes only. Recoding retains the source decoder allowance
and reserves `128 * sample_count + 8192` bytes for encoder state and output
growth, plus `512 * source_bytes` for two owned histogram values when the chunk
holds histograms: scalar values hold no heap memory. Cancellation is checked per
decoded sample, and both source and output payloads obey the encoded-size cap.
Reservations are dropped after work; caller-retained outputs are excluded, as
with sample results. These are conservative allowances, not RSS measurements.

The [independent oracle](../../../testdata/tsdb/BLOCK-CHUNK-QUERY.md) uses the real Go
block chunk querier. It compares 3,480 queries across seven block fixtures,
including 28,545 exact chunks and 440 iterator failures per backend. Encoded head
and merged-store queries are described below.

### Physical head chunks

`Tsdb::head_reader()` lends labels, tombstones and physical chunk metadata from
its immutable snapshot. Series follow label order. Persisted OOO chunks precede persisted
in-order chunks, each ordered by disk reference, followed by in-order replay
chunks and OOO replay chunks. The combined
iterator is not chronological and retains duplicate alternatives and deleted
samples. Bounds are actual inclusive timestamps, including for the newest
in-order chunk; this raw view does not advertise an open upper bound.

Replayed chunk metadata stores the sample range, encoding and reset header.
This retains two additional bytes per chunk, plus alignment padding; metadata
storage is charged through the replay workspace. Reset headers must be recorded before
normalizing sample hints: decoding the first counter histogram hides them.
Integer appenders distinguish unknown from not-reset; float appender splits
use unknown, while a head time/size cut with a previous float appender maps a
non-reset result to not-reset. Gauge headers survive stale samples and recodes.

`HeadChunkView::encoded` borrows persisted bytes or re-encodes one normalized
replay chunk. Histogram encoding borrows the existing bucket vectors, reserves
output fallibly and restores the recorded header. It neither clones every
histogram nor retains a second encoded copy throughout replay. Repeated calls
encode again. These low-level constructors have no query context or quotas;
query adapters must supply their own accounting, clipping and composite logic.

The [physical oracle](../../../testdata/tsdb/HEAD-READER.md) compares 71,516 exact Go
payloads and 279,376 samples across 28 scalar/in-order/OOO configurations through
both backends. Encoded head and merged Store/Tsdb queries are implemented below.

### Head index

`HeadReader::index` lends an immutable index over retained canonical series.
Replay preserves the first ID for same-label aliases. Full deletion unlinks that
identity; recreation uses its new ID. Zero-valued WAL series references request
an automatically assigned ID, following prior series/tombstone high-water marks.
Unknown aliases remain absent from the public index.

The cached index stores positions into existing labels, charging its vectors to
the replay workspace. It copies no label strings. Numerical lookup uses binary
search; exact/all postings, symbols and chunk metadata iterate without allocating.
Multi-value and predicate postings lazily merge ordered ranges with a heap,
deduplicating references. Consuming seek advances each range with binary search
and reuses the heap storage. Sorting caller postings uses label order and preserves
duplicates; unknown references are skipped.

The index includes retained OOO-only series, but chunk metadata contains only
in-order storage. Its newest replay chunk advertises an open upper bound, while
overlap selection uses actual bounds and clamps to the global head minimum.
Metadata does not apply tombstones. Label discovery is gated by global in-order
head overlap; postings and symbols are independent of reader windows.
Matcher discovery preserves Go's empty/missing-label shortcuts and same-label
direct value filtering. Limits return the smallest sorted values.

`HeadReader::chunks` resolves `HeadChunkRef` without allocation. It binary-searches
the canonical series and indexes its persisted/replayed storage directly. The
persisted OOO prefix is found with a partition search; sealed replayed OOO runs
follow it, excluding the active run. This avoids walking an in-memory chunk list
for every lookup. Reader windows reject disjoint in-order chunks using actual
bounds and the global head minimum. OOO physical references ignore the window.
No samples are clipped, decoded or re-encoded during lookup. Returned physical
views borrow the snapshot and encode replayed payloads only on demand.

The [head index oracle](../../../testdata/tsdb/head-index/README.md) checks 48 replay
configurations through both backends, including 1,717 postings operations,
56,190 chunk metadata entries and 4,608 matcher discovery cases.
`combined_label_values` and its matcher variant implement Go's combined index
value discovery. The constant-time gate uses the minimum/maximum spanning both
source bounds, including gaps. It then reuses the cached postings and matcher
path without scanning samples. Go's inherited `SortedLabelValues` and
`LabelNames` retain in-order gating; Rust's existing `label_values` and
`label_names` preserve that distinction. Both value APIs sort their output.
The [combined discovery oracle](../../../testdata/tsdb/head-discovery/README.md)
checks 358,344 value lookups across 62 configurations through both backends.
Query controls remain separate work. Broader startup-GC chunk-ID behavior is not
established by these corpora.

### Encoded head queries

`HeadReader::chunk_querier` returns a shared-budget `HeadChunkQuerier`.
Selection keeps label ordering, indexed matcher semantics and stable-hash shards.
It uses original source windows before applying selection overrides and whole-group
rejection. A selected `HeadChunkSeries` shares its metadata with independent
`HeadQueryChunks` cursors, which can outlive the selected handle.

Unchanged single chunks borrow persisted bytes or encode a replayed physical
chunk while preserving its reset header. Their output uses actual physical
bounds. Filtering streams a single chunk through the same-format block recoder.
Composites reuse the physical head sample merge and `SampleChunks`, buffering
one complete group's encoded output before returning any of it. A late decode
or encoding error discards that group's output. Previously emitted groups remain
valid. Single-chunk results need no output-queue allocation.

Sample quotas charge each returned chunk atomically. Cancellation is checked
at selection, group/output and sample boundaries, including raw replay encoding.
Both accessed source payloads and output chunks obey size caps. A capped replay
source is encoded to check its physical size before composite decoding, unless
it holds scalars whose bound of 3 header bytes and 30 bytes per sample fits.
Working-memory allowances cover selection metadata, cursors/decoders, encoder
state and pending output. Persisted recoding reserves `512 * source_bytes + 8192`
per member; replay encoding reserves 8192 plus 256 bytes and sixteen times the
histogram heap data per sample. Output-vector capacity is charged separately.
These conservative allowances release on completion, error or drop; shared
metadata remains charged while its handles survive. Caller-retained output and
the opened snapshot are excluded. These are working allowances, not RSS limits.

The [head chunk-query oracle](../../../testdata/tsdb/HEAD-CHUNK-QUERY.md) compares
9,912 Go queries, 558,979 exact chunks and 160 iterator errors through both
backends. Merged Store/Tsdb queries add the outer chunk heap described below.

### Combined raw head groups

`HeadReader::combined_chunks` collects whole in-order/OOO physical groups. Its
default in-order minimum is clamped to the head; the explicit
`combined_chunks_with_in_order_start` variant preserves independent source bounds.
Metadata construction shares the querier's physical selection and grouping code,
with query-range and tombstone rejection disabled. The explicit raw minimum can
precede a persisted chunk's replay cutoff, matching the combined Go index.

`HeadChunkGroups` owns only metadata and borrows the snapshot. Iteration produces
borrowed group handles without allocating; it computes each group's maximum
while finding its boundary. A single-member handle lends a physical chunk,
including an active OOO encoded run. Composite handles retain all members;
their representative packed reference alone is insufficient to read them.

Raw native/projected sample iterators reuse the established timestamp-only heap
and consuming-seek implementation. They borrow replay samples and open persisted
decoders lazily. They apply no tombstones or sample clipping. Cursor metadata is
copied into fallibly allocated workspace, so an iterator may outlive the group
collection while still borrowing the head. Decoder errors fuse iteration and
release workspace. Low-level readers have no caller-supplied query quotas.

The [combined oracle](../../../testdata/tsdb/HEAD-COMBINED.md) compares 59 configurations,
242,605 group results, 2,855,450 full sample tuples and 4,366,890 seek steps per
backend. Single chunks also compare exact encoded bytes. Query-time encoded
clipping/composites and Store/Tsdb chunk merging still require their adapters.

### Scalar encoding for chunk recoding

`EncodedChunk::from_float_samples` encodes ordered scalar samples into an owned
chunk. It supports XOR and XOR2, at most 65,535 samples, duplicate timestamps,
all float bit patterns and the XOR2 start-timestamp sentinel. Decreasing
observation timestamps return an error. XOR intentionally discards ST, matching
its wire format; callers needing ST must choose XOR2. Empty input emits only
the encoding's header. There is no segment framing or file output.

One generic scalar appender drives a bit counter for replay and a byte sink
for encoding. The counter allocates nothing. The byte sink fills a partial
byte, copies whole bytes and retains zero padding; it grows one owned vector.
Capacity is reserved fallibly before each sample, using a fixed upper bound
for timestamp/value/ST fields, so individual bit writes do not allocate.
Sample headers and delayed ST headers are updated in place. State arithmetic
uses explicit wrapping operations where the Go wire format requires them.

The [scalar encoding oracle](../../../testdata/tsdb/SCALAR-ENCODING.md) compares
9,500 exact byte snapshots in 64 cases. Existing replay length and chunk-cut
oracles exercise the shared counter. Composite histogram growth/splitting is
implemented below and used by head/composite and merged-store query adapters.

### Append-only histogram recoding

The two typed histogram constructors accept borrowed slices and return an owned
chunk. Integer counts remain integers; floating histogram fields retain their
bits. ST is optional, with a 16,383-sample capacity versus 65,535 for classic
chunks. Empty input produces a three-byte header. Unknown schemas, malformed
span counts and reversed timestamps return errors. Equal timestamps are valid.

They match Go's append-only appender used when a query trims a persisted chunk:
compatible counter samples can omit existing empty buckets, which are restored
in a temporary copy. Changes needing an earlier sample's layout to grow, gauge
layout insertion, schema changes and counter resets require a new/rebuilt chunk
and return errors. Equivalent span segmentation is accepted. First explicit
Reset/Gauge hints determine header bits; first NotReset becomes Unknown without
a predecessor appender. Stale histograms encode an empty layout when first,
ignore their other fields, and prohibit subsequent non-stale samples in that
chunk. Compact zero thresholds/custom bounds normalize signed zero like Go.

One generic histogram encoder drives either a bit counter for replay or the
byte sink shared with scalar encoding. Common unchanged layouts borrow input
samples; missing counter buckets are expanded without changing the input. The
byte buffer reserves the first sample's upper bound immediately and reserves
before subsequent bit writes. Temporary bucket state uses the existing checked
workspace allocator. No full-window encoding or persisted-file writing is added.
The [Go oracle](../../../testdata/tsdb/HISTOGRAM-ENCODING.md) verifies exact payloads,
all decoded fields, append-only errors and maximum capacities. General appender
recode/split behavior is implemented by `SampleChunks` and used by encoded head
queries. Merged-store chunk queries add the outer storage compactor below.


### Composite sample encoding

`SampleChunks<I>` accepts a fallible, ordered native sample iterator and emits
owned `QueryChunk` values. It matches `populateChunksFromIterable` in Go's TSDB
querier. It cuts before the next sample when type changes, a known ST cannot fit
in the current format, scalar payload bytes exceed 1,005, or histogram bytes
exceed 1,024 with more than ten samples. Once a chunk stores ST, an unknown ST
does not downgrade it. This differs from storage's separate 120-sample adapter.

`GrowingHistogram<H>` handles both histogram representations through static
specialization. Counters reset on count/bucket decreases and explicit reset
hints. Schema/threshold changes, custom-bound changes, stale transitions and
counter/gauge changes use Go's ordered compatibility decisions and reset headers.
A gauge-to-counter transition sets NotReset for integer histograms and Unknown
for floating histograms. Appender-requested splits preserve that header;
externally requested size/type/ST cuts start with the ordinary first-sample hint.

Backward insertion expands only the current sample. Forward insertion decodes
the active encoded buffer one sample at a time and writes the merged layout to
a replacement buffer, preserving the chunk header and ST. The appender keeps
only the preceding histogram and per-bucket state. It never stores all input
histograms. The header and first sample share a fallible buffer reservation.
The existing append-only APIs retain their stricter single-chunk contract.

The iterator consumes one boundary sample ahead of output. Equal timestamps
are accepted; reversed timestamps, unknown schemas, malformed layouts and input
errors stop consumption and fuse the iterator. Errors discard unreturned active
output; chunks already emitted remain valid. Go materializes a composite iterable
before returning its chunks, so source adapters must still account for error
atomicity when integrating this lazy encoder. This standalone helper has no
query accounting context; query adapters must supply their own controls.

The [independent oracle](../../../testdata/tsdb/SAMPLE-CHUNKS.md) uses the real Go
chunk-series iterator over a supplied composite iterable, checking 3,526 streams,
5,528 exact chunks and all 130,088 decoded tuples. Encoded head queries preserve
physical source grouping and composite error atomicity. Merged-store queries use
the separate storage policy when compacting overlaps.

### Storage series encoding

`SeriesChunks` uses the same scalar and growing histogram codecs with Go's
storage adapter policy. It cuts after 120 samples, with no payload byte threshold.
Type changes and appender-requested resets/schema changes can cut earlier.
Histogram ST format changes cut in either direction. Float XOR2 chunks continue
accepting unknown ST; known ST forces an open XOR chunk to cut. A caller can
choose XOR or XOR2 as the default float encoding. Layout recoding preserves the
current sample count, while appender splits reset it.

Construction eagerly consumes the entire input into an owned output vector.
Any input, timestamp-order, codec or allocation failure discards that vector.
Successful construction returns a fused, exact-size iterator with infallible
items. This matches Go's storage encoder failure boundary; the vector and codecs
use fallible reservations. The standalone adapter has no query limits and does
not recover original physical chunk boundaries.

The [direct Go oracle](../../../testdata/tsdb/SERIES-CHUNKS.md) compares 7,428 cases,
44,110 exact chunks, 343,092 decoded samples and 36 late input failures. Both
float defaults, type/ST transitions, 119/120/121 and 239/240/241 boundaries,
layout growth and reset-driven count restarts are covered.

### Merged encoded queries

`StoreSeries::chunks` and `TsdbSeries::chunks` return `MergedChunks`. It orders
chunks by minimum then maximum timestamp, removes adjacent identical bounds and
payloads, and compacts connected overlaps with this 120-sample encoder. It feeds
overlapping chunks before the original first chunk into the sample chain, then
reinserts any re-encoded remainder into the same heap. Flattening a whole series
into `SeriesChunks` would lose physical boundaries and change duplicate winners.
Store defaults to XOR when compacting; `chunks_with_float_encoding` overrides it.
Tsdb preserves `ReplayOptions::float_chunk_encoding` from opening. Known ST forces
XOR2. A single contributing series bypasses compaction and does not read ahead.
Type/ST/reset boundaries remain those of the underlying source adapters and the
storage encoder. Series-only hints do not suppress encoded output.

Original-source errors are retained while remaining sources produce chunks.
When output ends, errors are returned in original source order, followed by any
compactor error. Multiple errors use `ErrorKind::ChunkSources`; a singleton retains
its original variant. An overlapping group with no samples returns `InvalidData`
where the pinned Go compactor panics; this defensive malformed-input branch is
not in the current direct oracle. Errors fuse the iterator. Cancellation, deadlines,
allocation failures and configured limits stop work immediately and are returned
alone, discarding deferred source errors, so an enclosing merge stops too.

Source adapters retain cancellation and byte/memory limits but suppress sample
charging. Only final output charges samples, atomically for the whole chunk.
Lookahead payloads, source/cursor/heap vectors and shared head metadata are
accounted. Decoders retain their existing allowance; compaction additionally
reserves the same recoding allowance per participating chunk (`128 * sample_count
+ 8192`, plus `512 * source_bytes` for histograms) for encoding and buffered
output, plus vector capacity. Once a group is encoded, the buffers of its
pending remainders, spare capacity included, are moved from that allowance to
the pending source, which keeps them and its vector slots until consumed or
dropped; the rest of the allowance is released. Synthetic cursor slots
are reused across groups. All workspaces release on exhaustion, error or drop;
caller-retained results and opened snapshots are excluded.

Shared head metadata uses a charged `Arc`, allowing iterators to outlive selected
handles. Encoded chunk decoders reuse `ChainSamples`, preserving timestamp-only
heap ties and counter-hint clearing. No sample vectors or redundant payload
copies are introduced on the compaction path.

The [merged oracle](../../../testdata/tsdb/MERGED-CHUNKS.md) compares 18,396 queries,
90,076 series instances, 1,337,883 exact chunks and 320 error positions per backend.
A direct compactor oracle adds 500 cases, 47,262 exact chunks and ten failures,
including heap ties, unequal duplicates, malformed bodies, source failures,
encoding-tag-independent deduplication and reinserted output. Broader randomized
malformed-source testing and cross-platform validation remain.

## Incremental cost sampling

`Tsdb::cost_sampling_queryable` borrows the immutable snapshot and returns a
provider whose `querier` exposes both sample and chunk iteration. It accepts
zero sources or one native block/in-order head reader. Multiple participating
sources and any OOO head overlap return `ErrorKind::CostSamplingUnsupported` before
selection. The gate shares the ordinary query's source-participation predicates
and stops counting blocks after two. Original windows determine participation;
matchers and selection-range hints cannot make an unsupported window safe.

Native queries reuse the single-source chunk bypass and incremental source
decoders. Out-of-order data outside the original window remains excluded even
if selection hints expand it. Borrowing pins the database for all returned
handles. Each new querier has independent controls; clones retain shared state.
Opening and lazy payload errors keep their original variants. Rust's immutable
snapshot has no mutable reader factory or fallible `Close` equivalent.

The [cost-sampling oracle](../../../testdata/tsdb/COST-SAMPLING.md) checks 41,076 cases
per backend, including exact boundaries, 17,136 unsupported windows, 851,967
native chunks and 192 iterator failures. This supplies the incremental backend
capability; no density/point-size estimator or live-reload API is implemented.

## Transaction isolation direction

The current reader implements isolation through exclusive directory ownership
and an immutable opened view. `Tsdb` acquires the same nonblocking root `lock`
used by Prometheus before opening blocks or replaying the head. Contention is
an error. Its RAII guard outlives all borrowing queries and is released on
failed opening or database drop. Only the lock file lifecycle changes; data
files are never rewritten. The directory must be writable.

On Linux/macOS and supported BSD targets the lock is `flock`; on Windows an
exclusive `CreateFile` handle disables sharing, matching Go. Guard drop follows
Go's order: explicitly unlock, close, then remove on Unix; close, then remove
on Windows. Unix opens do not truncate the file; Windows uses `CREATE_ALWAYS`.
Cleanup is best-effort and can leave a stale file after failure or a crash.
Unlocking before unlinking retains Prometheus's Unix race during concurrent
handoff: another process can lock the old inode before its pathname is removed.
The lifecycle matches upstream rather than promising race-free handoff.
Unsupported platforms fail instead of substituting a different lock protocol.
All processes must honor the lock; external changes and lock bypass are
unsupported. Low-level `Block` and `Store` remain unlocked and require stable
files from their caller.

An opened `Tsdb` never publishes a new in-process version. Owned head data and
unchanged file-backed blocks give repeatable reads for its lifetime. Borrowed
handles prevent dropping the database while they remain in use. Use a stopped
database or consistent filesystem copy; locking a copy cannot make its creation
atomic. WAL records do not contain Go's process-local append IDs or transaction
history.

### Implemented: writable heads (2026-11-25)

`Db` keeps the replay state after opening (`src/head/live.rs`) and applies each
commit through the same sample rules as WAL/WBL replay, behind one mutex. Each
`Db::view` is a `Tsdb` holding an `Arc<HeadSnapshot>`: an immutable version
with every commit that finished before it. Versions share series (`Arc`),
sealed chunk payloads (`Arc<[u8]>`), label sets and, while the visible series
do not change, the postings index. Publication rebuilds only changed series, in
place when no view holds their previous version, plus one pass over all series.
Appenders (`src/append.rs`) follow Go's `headAppender`: checks at append time
against committed state and the bounds captured at creation, Go's batch split
by sample type (custom-bucket histograms separate), WAL record order, and
silent first-commit-wins conflict resolution on commit. Pending series records
are logged before any other commit's records, which avoids Go's WAL series
ordering race. Closing writes all but each series's newest in-order chunk to a
new `chunks_head` file, like Go's `Head.Close`. `tests/write_api.rs` checks every result against the Go oracle
in `testdata/tsdb/write-api` and the isolation and reopen invariants below.

When appends or refresh introduce changing state, use explicit read guards that
pin an immutable committed version. Existing queriers, label strings, series
handles and iterators can borrow that guard. An `Arc`-owned version and short
publication lock are a candidate design; no self-referential querier or manual
close is needed. Share unchanged chunks/series rather than clone the complete
head on every publication. Version ownership must also retain the backing block
resources; pinning only an `Arc` does not stop external filesystem mutation.

The intended contract is:

- A read guard observes one committed version across selection, labels, samples
  and seek. Later publications do not alter its view.
- Pending batches remain private; successful commit publishes the complete
  batch once. Failed commits, rollback and dropped batches publish nothing.
- Concurrent publication cannot lose an earlier commit; conflicting appends
  need a defined validation policy.
- Old versions remain usable until their last reader is dropped. Reclamation
  cannot invalidate borrowed labels or lazy sample reads.
- Durability, recovery, file publication and in-process visibility are separate
  requirements. An immutable `BlockWriter` can be implemented without adding
  a mutable TSDB appender or SQL-style transactions.

These guarantees are implemented by `Db`. Conflicting appends follow Go: the
first committed sample wins and later conflicts are dropped without error.
Tests cover readers opened before, during and after commits, reversed commit
order, rollback, concurrent writers with a reader checking that two-series
commits are never torn, all sample types and retained old versions. Failed
writes disable further writes rather than defining partial durability.

The Go reference is narrower than general snapshot isolation. At commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, `tsdb/isolation.go` captures the last
issued append ID and in-flight IDs at query creation. In-order iteration hides
those in-flight and later appends, including after they commit. It can stop at
the first hidden append rather than return every later visible sample. OOO
reads use separate lifetime protection and bypass that per-sample visibility
filter; a query created earlier can observe a later OOO commit. WAL replay has
no append-ID history. Therefore a future immutable-version implementation can
provide a deliberately stronger uniform contract, without copying Go's ID
rings or claiming that Go already supplies full database-wide ACID semantics.

Inspected source and regression counterparts: `tsdb/isolation.go`,
`tsdb/head_read.go`, `tsdb/head_append.go`, `TestIsolationSeek`,
`TestHeadChunkFromSeriesRetainsIsolationForInterleavedCommits`, and
`TestIsolation` at the pinned commit. `Db` implements the publication design
above. Directory locking is tested separately; isolation tests cover the
immutable reader, its ownership lifetime and published `Db` views.

## Format evidence

- [Prometheus storage documentation](https://prometheus.io/docs/prometheus/latest/storage/)
  establishes the immutable block layout and separate tombstone files.
- [Index format](https://github.com/prometheus/prometheus/blob/0e62286556b1cb798d0afdde11f11689b6cfcd7a/tsdb/docs/format/index.md)
  and `tsdb/index/index.go` define symbol IDs, aligned series records, delta
  encoding and all-series postings. The TOC field order is not physical section
  order; the reader bounds sections accordingly.
- [Chunk format](https://github.com/prometheus/prometheus/blob/0e62286556b1cb798d0afdde11f11689b6cfcd7a/tsdb/docs/format/chunks.md)
  and `tsdb/chunkenc/xor.go` define XOR timestamps and value windows. In the
  14/17/20-bit timestamp delta encodings, the midpoint denotes a positive value,
  so ordinary sign extension is incorrect. Special floating-point bits are
  preserved without normalization.
- [Tombstone implementation](https://github.com/prometheus/prometheus/blob/0e62286556b1cb798d0afdde11f11689b6cfcd7a/tsdb/tombstones/tombstones.go)
  is authoritative for its checksum scope: the payload excludes magic and
  version. The format document's introductory offset/padding description does
  not match that writer, so the executable implementation and fixture decide.

## Ownership and I/O

[`Iterator`](https://doc.rust-lang.org/std/iter/trait.Iterator.html) and `Result`
allow ordinary Rust composition and early error propagation. The index owns
bytes and stores symbol ranges; decoded labels borrow strings from those bytes.
There is no per-label string allocation. Chunk and series references are
different types and remain explicitly scoped to their block.

File-backed mapping is available behind the optional `mmap` feature. The
[`memmap2` safety documentation](https://docs.rs/memmap2/latest/memmap2/struct.MmapOptions.html#safety)
requires reasoning about concurrent changes to the underlying file. Safe
`Block::open` owns index bytes and uses short-lived handles for chunks. Unsafe
`Block::open_mmap` requires caller-enforced immutability for the lifetime of all
mapped files and borrowers. It maps the index and segments at open; decoders
borrow payload slices. A private owning enum provides either byte storage without
self-references. Only mapping entry points permit unsafe code; no performance
claim is made without benchmarks.

Chunk payload allocation is bounded by file length and a 512 MiB ceiling, with
tighter sample-count-derived bounds for XOR and XOR2. Histogram layout counts
are checked against remaining encoded bits before allocation. There is no global
memory budget. The buffered block iterator owns one encoded chunk and decodes samples
lazily, then filters deletions and time ranges. Scalar samples need no allocation;
histograms return owned bucket vectors that remain valid across iteration.
Standalone payload iterators borrow bytes and require no filesystem I/O.

Segment CRCs are checked before decoding. Semantic decoding errors may follow
previously yielded samples; iterators yield one error and then terminate. The
caller can collect into `Result<Vec<_>>` to require complete successful iteration.
Block paths are canonicalized at open so later changes to the process working
directory cannot redirect deferred chunk reads.

The implementation uses standard Rust filesystem APIs and memmap2. Only Linux
has been exercised locally. CI covers buffered/mapped modes on Linux, macOS and
Windows in the original standalone repository. The prometheus.rs workspace CI
runs on Linux only, so macOS and Windows are not exercised there. No
all-platform guarantee is made.

Serde handles metadata JSON. CRC32C uses the `crc32c` crate, which uses SSE4.2
or the aarch64 CRC instructions when available, verified against the standard
`123456789` check value and Prometheus-written checksums. Binary parsing stays
in safe Rust without a general parser framework.

## Additional chunk encodings

The reader now supports tags 1 through 6, using the pinned upstream
`xor2.go`, `histogram.go`, `float_histogram.go`, `histogram_st.go`,
`float_histogram_st.go`, `st.go`, and `varbit.go` as wire-format references.
`ChunkSamples` selects the decoder; `Sample<SampleValue>` represents scalar,
integer-histogram and float-histogram values without Go's interface hierarchy.
`Sample<T>` also supports typed standalone codec iteration.

ST is an optional start timestamp, distinct from observation time. Zero means
unknown; negative known timestamps are retained. The shared decoder handles
late starts, changes to/from unknown, and mandatory change fields at sample 127.
Integer counts stay integer and bucket deltas use wrapping arithmetic.
Floating-point histogram buckets are absolute. Exponential and custom layouts
are supported. Reserved schemas 9–52 reduce to schema 8, following Go's bucket
mapping and accumulation order. Projection compacts decoded vectors in place;
chunk iterators keep their original encoded layout and delta state. WAL decoding
projects before replay appender reconstruction and skips unknown schemas. Reset hints and stale
histogram projections follow the Go chunk iterators, so this API does not promise
lossless reconstruction of every header bit.

`float_histogram_samples` converts integer histograms at query time for blocks,
merged stores and full databases. `ChunkSamples::with_float_histograms` and the
typed integer decoder's `next_float_histogram`/`into_float_histograms` cover raw
payloads. The projection follows Go's owned `AtFloatHistogram(nil)` result:
wrapping integer prefix sums become absolute floats before reserved-schema
reduction. Converting an already reduced integer sample gives different bits in
14 extreme-count chunk cases. Go's non-nil reuse-buffer accessor and model
`Histogram.ToFloat` instead add converted deltas in floating point; those are
not the semantics of these owned-output methods.

The decoder materializes float vectors directly, keeping its original integer
delta state. Replay tails are already normalized by WAL decoding and appender
reconstruction; query conversion allocates only the returned float vectors after
reserving their working-memory allowance. Sample limits, cancellation, consuming
seek, trimming, tombstones and merge precedence remain shared with native reads.
Scalar samples and native float histograms preserve their original types.

## Query and discovery APIs

`Index` retains sorted postings-table keys as byte ranges into its owned or
mapped storage. Binary lookup validates the accessed postings CRC, size, order
and membership before returning a borrowed iterator. Label names and values are
sorted and borrowed. No full series scan is needed for index discovery.

`Querier` combines postings using intersection, union and difference, treating
Go's conjunction-dependent postings rules for missing and explicit empty labels. `select` checks overlapping chunk metadata and whole-chunk tombstones without
reading payloads. Empty sample iterators remain selected. Persisted head chunks
use the same rule. Scalar and histogram WAL/WBL tails retain reconstructed chunk bounds. Label discovery
uses metadata without sample-presence or tombstone filtering. It follows Go's
postings shortcuts for explicit empty labels; direct value filtering follows
Go's label-value fast path. Candidate reference sets are owned; returned labels
borrow the block. `LabelHints` bounds retained output while merging sources;
zero means unlimited and positive limits choose the smallest values by default.
Arbitrary-subset value limits retain the first distinct values per source, then
merge sorted source outputs with a smallest-value global limit. Name discovery
keeps the smallest-value policy in both modes. Requested-label predicates
filter values directly even when cross-label postings also participate.
Block values with cross-label matchers intersect each candidate's postings with
the matched series, like Go, without reading series records. Regex and negative
matchers may read many value postings; memory budgets and query planning beyond
these set operations remain future optimizations. Shared `QueryOptions` now
enforce cumulative series/sample output limits and accounted working-memory
allowances, plus encoded chunk caps, cancellation and deadlines.

Regex syntax is Rust's `regex` dialect. `regex-syntax` first parses patterns into
HIR; normalized output is then anchored, preventing invalid groups or trailing
verbose comments from escaping the wrapper. Dot matches newlines by default,
as in Prometheus label matching. This is not a PromQL parser or HTTP API.

## Multi-block reader and controls

`Store` owns a fixed set of immutable blocks, discovered from immediate
ULID-named directories or supplied by the caller. It rejects duplicate/invalid
identities. Its querier groups matching label sets in lexicographic order, then
merges samples lazily with one lookahead per source block. Blocks are ordered by
maximum time descending, followed by exclusion of deletable blocks and recorded
parents, then minimum time ascending, reproducing the
pinned Go database's two unstable sort passes; series grouping and sample
chaining use Go-style heaps without
source tie-breakers. Duplicate winners depend on the selection and heap history.
Tombstones remain local to each block. `Store` has
no live discovery, WAL replay, compaction or metadata rewriting; `Tsdb` adds the
separate replay layer.

`Selector` parses metric shorthand, matcher lists and quoted UTF-8 names into
existing matchers. It accepts string escapes and raw literals; it rejects
PromQL functions, arithmetic, range selectors and modifiers. Single-block
`SeriesHandle` and multi-block `StoreSeries` pair borrowed labels with sample
access, so callers do not need to move block-local references between APIs.

Both sample iterator types implement forward, consuming `seek`: return the next
surviving sample at or after the target and continue after it. They never rewind,
and chunks ending before the target can be skipped without payload reads. For
multiple contributing series, the outer chain first advances to the next output,
then performs an idempotent seek if needed. Its internal head adapter seeks from
the existing lookahead, avoiding an extra advance that would alter duplicate
winners. Single-source queries preserve native hints. A chain forgets counter
hints when it changes cursors or seeks beyond its current sample; gauges survive.

`sample_merge::ChainSamples` is shared by Store and Tsdb. It advances the current
source directly for non-overlapping runs and uses logarithmic heap updates when
sources interleave, replacing per-output scans of all sources. Cursor, heap,
decoder and head-copy reservations are released on errors/exhaustion. The
[source-merge corpus](../../../testdata/tsdb/source-merge/README.md) compares 337,708
complete output tuples and 233,728 consuming seeks per backend. The
[block-order corpus](../../../testdata/tsdb/block-order/README.md) adds 290 exact sort
permutations through 16,384 elements and 5,040 queries over up to 64 blocks.
`block_order` is a safe, allocation-free adaptation of Go 1.26's sort, used only
when opening a collection. Both sort passes matter: even two equal-minimum
blocks can have different duplicate winners after maximum-time ordering.
The [eligibility corpus](../../../testdata/tsdb/block-eligibility/README.md) adds 147
layouts and 3,216 queries, including corrupt parents/children and retained-head
cutoffs. Discovery validates segment headers before a child can replace its
parents. Metadata failures and replaced corrupt blocks appear in
`Store::open_warnings()`; unreplaced failures are grouped in
`ErrorKind::CorruptedBlocks`. Metadata is read once, and hash sets avoid quadratic
ancestry scans. Legacy metadata-v2 index headers are interpreted as v2 in memory;
metadata exposed by the discovered block is normalized to v1. No file changes
occur, and cached file sizes still describe the original input bytes.

The compatibility target here is the default Go DB startup. Its separate
`DBReadOnly` does not apply the same obsolete-block filter or maximum-time sort.
The separate `ReadOnlyDb` handle implements that policy, lazy query-dependent
WAL replay and classic head encodings without taking a directory lock.
Read-only discovery skips legacy metadata-v2 blocks, as Go does without its
default startup repair. Direct block access validates segment headers eagerly.
Its cached immutable readers borrow the handle, which serves concurrent
queriers through `&self`; direct blocks are owned by the caller. Details and
remaining parity differences are in the read-only audit.
Custom retention policy, simultaneous malformed-component error precedence and
broader metadata decoding remain separate work.

Query contexts share output counters and workspace reservations through safe
atomic state. Limits are explicit errors, not truncated success. Presence probes,
skipped samples and merged duplicate samples do not consume output allowances.
Cancellation/deadlines are cooperative and cannot interrupt a system read or
other work already in progress between checks. Discovery consumes series counts;
cloned queriers and previously returned handles share the same context.

Workspace reservations precede candidate/metadata allocation and chunk decoder
construction. Scalar chunks reserve twice their encoded length plus 4096 bytes;
histograms reserve 512 times their encoded length plus 4096 to conservatively
cover compressed spans, buckets, decoder state and current output. The allowance
excludes opened indexes/maps, matchers, allocator overhead and caller-retained
samples; it is not a process RSS limit. Handle-held merge metadata reservations
survive until the last owner is dropped. Terminal iterators release their own
storage and reservations even if the caller keeps the exhausted iterator alive.

## WAL framing and full-directory snapshots

The reader separates three tasks instead of reproducing Go storage interfaces:

1. `WalReader<R: Read>` assembles checksummed page fragments and decompresses
   complete records into owned byte vectors. It uses established pure Rust
   Snappy/Zstandard libraries, caps encoded and decoded sizes, and rejects torn
   records. Zstandard windows are capped before decoder initialization;
   concatenated frames, advertised sizes and content checksums are checked.
2. `decode_record` turns a decompressed payload into owned `WalRecord` values.
   Label strings and histogram vectors have no dependency on the input buffer.
   Record types 1–14 retain scalar bits, integer counts, schemas and explicit ST.
   Unknown tags are represented explicitly for replay compatibility.
3. `Tsdb` owns a block `Store` and reconstructed head. Opening discovers the
   latest finalized checkpoint, subsequent WAL segments, persisted head chunks
   and WBL. It applies persisted cutoffs, series generations, tombstones and mmap
   markers. The resulting head owns encoded chunks and decoded tail samples.

`TsdbQuerier` borrows this fixed snapshot, groups equal label sets and merges
block and head iterators lazily. Head samples win equal block timestamps;
within head data, all physical sources use Go's composite grouping and heap
ordering to select whole samples. Presence checks, seeking and shared query controls use the same
contracts as the block layer. Discovery chooses overlapping blocks and gates
head metadata on the global in-order head bounds recorded during replay. Head label matching currently scans
the retained series; it does not rebuild the block index or claim a Prometheus
head-index equivalent.

`head_query.rs` shares physical metadata selection between default and explicit
selection ranges. Original source windows choose members first, preserving the
open upper bound of the newest in-order chunk and all runs of an active OOO
chunk. Overlapping members form a group; range and full-tombstone rejection apply
to that group. The iterator preserves these boundaries rather than regrouping
by decoded sample bounds.

Each composite uses Go's timestamp-only heap, including equal-key insertion
behavior. Range and tombstone filtering wrap the composite. Counter hints survive
only consecutive raw samples from the same member, while gauge hints survive
switches. Single-member groups preserve decoded hints even after seek. Native
and projected reads share this state. Disk samples move into output; replayed
histograms are copied only when emitted, with their own memory reservation.
Disk decoder/lookahead state is boxed lazily, keeping borrowed-tail cursors small.
Only the active group's disk readers are initialized. Failure or exhaustion
drops all heap/cursor/decoder reservations. Consuming seeks can skip entire
older groups without decoding, preserving the existing corruption-skip contract.
The outer block/head merge retains lazy activation by metadata bounds.

The [mixed-head oracle](../../../testdata/tsdb/mixed-head/README.md) checks 18,144
queries with 156,372 complete tuples and 110,976 seek steps per backend. It proves
covered persisted/WAL/WBL combinations; block/head and block/block duplicate
semantics remain separately tracked. `HeadReader::chunk_querier` consumes these
groups with query controls and per-composite error atomicity. Merged Store/Tsdb
encoded adapters then compact overlapping groups using the storage policy.

`ReplayOptions::out_of_order_cap_max` models Go WBL chunk cuts (default 32).
OOO scalar and histogram runs retain metadata bounds, with sorted insertion
and active-chunk marker clearing. OOO runs retain duplicate alternatives and merge at query time
using the selected chunks, overlapping groups and Go's heap ordering.
Histogram layout reconciliation shares the in-order appender model, but OOO
chunks have no additional byte/time cuts and need no encoded-length tracking.
The active OOO chunk supplies all encoded runs before overlapping composites
are filtered. Composite iteration preserves counter hints only for consecutive
samples from the same cursor; single-chunk iteration preserves decoded hints.
See [OOO replay](../../../testdata/tsdb/ooo-replay/README.md),
[OOO histograms](../../../testdata/tsdb/ooo-histogram/README.md) and
[scalar WAL replay](../../../testdata/tsdb/scalar-replay/README.md).

`ReplayOptions` bounds each WAL record, Zstandard window and encoded head chunk
at 64 MiB by default; `DbOptions` lifts that cap, like Go, so a writable
database can reopen any record it wrote. An optional conservative head-working-state allowance
covers retained data and bookkeeping. Temporary decompression and record
decoding remain separately bounded, and opened block indexes are excluded.
Query allowances cover later query work independently. None is a process RSS
limit, and cooperative cancellation cannot interrupt an in-progress system call
or library decompression operation.

Full-directory opening holds the exclusive Prometheus root lock throughout
the database lifetime. All processes must honor that lock; external file changes
are unsupported. Head files are needed only during replay because retained data
is owned. Buffered block chunk reads remain lazy, so blocks must stay unchanged
throughout querying. Optional mmap affects only immutable block files and keeps
its stronger caller-enforced memory-safety contract. See the
[lock and ownership contract](wal.md#snapshot-and-ownership-contract).

In-order histogram replay reconstructs encoded length, layout changes, reset
boundaries and time/byte chunk cuts while retaining normalized flat samples.
Direct reconstructed-tail iteration returns chunk-derived hints through trimming and tombstones;
merged-source paths clear hints at source changes and seeks. Out-of-order
histogram replay shares layout normalization and retains cap/appender cuts. Low-level WAL decoding retains
recorded hints. See [histogram replay](../../../testdata/tsdb/histogram-replay/README.md).

## Lazy views

`Db::view()` builds a snapshot of every series changed since the previous
view, so a view after every scrape costs O(changed series) and is about 1.8
times Go's querier, which costs O(1) and pays when it reads. The redesign keeps
today's semantics, including hiding out-of-order samples committed after the
view (stronger than Go), and moves the work to read time or to the commits a
view outlives:

- A view records the current commit sequence and registers itself; nothing
  else is copied. Each series records the sequence of its last change.
- Reading a series builds it as of the view's sequence, with the existing
  `finish_series`/`refresh` code, under the head lock, and caches it in the
  view (and in the head while it is current).
- Before a commit changes a series, it checks whether a live view still sees
  its current state (the newest live view sequence is at or after the series'
  last change). If so it builds that state once and keeps it until no live view
  needs it. A view dropped before the next commit therefore costs the commit
  nothing; a view held across commits costs one build per changed series,
  like today. Out-of-order isolation stays exact, because kept versions are
  whole series.
- The same check runs before every head change: appends, m-mapping, out-of-order
  cuts, truncation and GC. New series are invisible to older views by their
  creation sequence.
- Head GC drops collected series' slots and renumbers the others. Truncation
  first changes every series, so every live view is older than all current
  states and reads only kept versions, which stay filed under the positions
  it was built with; appenders rebuild their position-keyed batch types.
- The postings index stays cached while the series set is unchanged; snapshot
  statistics are computed when asked rather than summed per view.

Kept versions are memory a view holds, not the head: a view held across
commits keeps one version per changed series, and one held across compaction
keeps what truncation drops, where Go's truncation waits for overlapping
queriers. `Db::memory_stats` counts them, with the shared open chunk buffers,
by walking the head when asked, so neither commits nor views pay for the
accounting. Commits are never limited by memory, as in Go.

A property test (`src/append/compaction/view_tests.rs`) compares lazy views with
eager snapshots over random appends, out-of-order samples, rollbacks,
compactions and m-mapping, read at once, later and after the database closed.
The eager snapshot remains for compaction and m-mapping, which read every
series anyway. No unsafe code was needed: series are built under the head
lock, and an unchanged head reuses the newest view.

## Compaction and retention

`Db::compact` follows Go `DB.Compact` step by step, because the order decides
what a crash leaves on disk: head blocks are written to `<ulid>.tmp-for-creation`
and renamed, the block set is reloaded (which applies retention), the head is
truncated in memory, then head chunk files, then the WAL through a checkpoint.
OOO compaction runs only after a head block was written, m-maps the active OOO
chunks and logs their WBL markers before writing blocks, like Go, so a crash
between steps replays the same data Go would. Leveled planning, block ranges
(`ExponentialBlockRanges` cut at the maximum duration), retention ordering and
graveyard deletion through `.tmp-for-deletion` are Go's.

`Db::delete` cannot change a published `Block`: views share it. It writes the
new `tombstones` and `meta.json` into the block directory, then publishes a new
`Block` value for the same directory that shares the index (`Arc<Index>`) and
mapped segments with the old one. Views keep the old value and its tombstones,
so they still see the deleted samples. Two values can then name one directory,
so the graveyard tracks paths: a replaced value marked for deletion waits until
no value for its directory is alive. Head deletions use the same change
tracking as commits, so lazy views keep the series versions they saw.

Blocks are written outside the write lock from the immutable head snapshot that
views already use, instead of Go's range head over the live head. Appenders keep
running during the write. A series referenced by an open appender is kept in the
symbol table and the checkpoint like Go's pending-commit protection.

The compaction oracle (`testdata/tsdb/write-api/compaction.json`) compares
block file digests, WAL, WBL and head chunk names and every dump with Go, and Go
reads the Rust directories back. A unit test copies the directory at every
crash point between two on-disk steps; Rust and Go open every copy with the
committed data. This models a process crash, not a power loss: what reaches
the disk after a power loss depends on the fsyncs, which follow Go's but are
not tested. Percentage retention (`DbOptions::retention_max_percentage`) is
supported via a caller-supplied `DbOptions::fs_size` probe and falls back to
`max_bytes` when `fs_size` is unset or returns zero, avoiding OS syscall
dependencies while keeping crate-wide `forbid(unsafe_code)`.

## Verification and next steps

The checked-in fixture is generated independently by upstream Go code, with its
own reader verifying the supplied sample bits. Rust tests compare labels,
timestamps, and exact floating-point bits before and after deletions. A mixed
block adds all six encodings, both histogram layouts, ST transitions and changes
of value type within one series. Its expected values come from upstream Go
iterators, and two generations are byte-identical. Additional
tests cover truncation, checksums, unknown versions, timestamp overflow and
malformed references. Fixture regeneration is documented separately.

Query tests use 4,173 direct Go postings/Select cases across blocks, Store and head,
including 120 range cases over the original query block,
covering missing/empty labels, newline and Unicode values, conjunctions, sparse
timestamps and persisted tombstones. Mapped/buffered tests compare all supported
sample types, corruption behavior and mapping cleanup.

Next steps should follow concrete consumers: the planned writer above,
larger differential corpora and fuzzing, then additional index versions.
The benchmark suite measures buffered/mapped reads, queries and
merges using `benchfmt.rs` and `benchstat`, with separate WAL and optional full
directory cases. Go-written WAL and complete-directory fixtures add framing,
record, checkpoint, persisted-head and WBL interoperability checks. These finite
fixtures and malformed-input tests are evidence for the supported formats, not
a claim to reproduce every Go TSDB behavior. Shutdown chunk snapshots are
supported via `DbOptions::enable_memory_snapshot_on_shutdown` (matching Go's
`chunk_snapshot.N.M` wire format); PromQL remains separate work.
