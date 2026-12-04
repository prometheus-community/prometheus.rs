# prometheus-tsdb

A Rust reader and head writer for Prometheus TSDB data directories, including
blocks, checkpoints, WAL, persisted head chunks and out-of-order WBL data.
`Db` appends samples through Go-compatible WAL and WBL records, with isolated
read views, and compacts and retains blocks like Go; see [Writing](#writing).
`Tsdb` creates and removes the root lock file to coordinate exclusive access;
the crate does not evaluate PromQL.

```rust,no_run
use prometheus_tsdb::{Matcher, Result, Tsdb};

fn main() -> Result<()> {
    let db = Tsdb::open("snapshot")?;
    let query = db.querier(0..1_700_000_000_000)?;
    let matchers = [Matcher::equal("__name__", "http_requests_total")];
    for series in query.select(&matchers)? {
        let series = series?;
        for sample in series.samples()? {
            let sample = sample?;
            println!("{} {:?} {:?}", sample.timestamp, sample.start_timestamp, sample.value);
        }
    }
    println!("{:?}", query.label_names(&matchers)?);
    println!("{:?}", query.label_values("instance", &matchers)?);
    Ok(())
}
```

Choose the entry point for the files you want to read:

| Entry point | Input and scope |
| --- | --- |
| `Block::open(path)` | One block directory containing `meta.json`, `index` and `chunks/` |
| `Store::open(path)` | A parent directory; reads its immutable blocks only |
| `Tsdb::open(path)` | A full data directory; combines blocks with reconstructed head data |
| `ReadOnlyDb::open(path)` | A full directory using Go DBReadOnly eligibility and query-dependent replay |
| `WalReader::new(reader)` | A WAL byte stream; returns complete decompressed record payloads |

`Tsdb::open` acquires the same exclusive root `lock` used by Prometheus,
without waiting. A running holder causes `ErrorKind::DatabaseLocked`; a stale lock
file alone does not. The writable directory remains exclusively owned until
the database and its borrowers are dropped. The opened view is immutable; all
other processes must honor the lock. Opening validates block directories and segment headers before indexes and
tombstones, without modifying TSDB data files. Persisted-head corruption recovery
virtually discards unusable head files and reconstructs samples from WAL/WBL. Dropping the database releases the OS lock and removes the lock file,
with best-effort cleanup matching Prometheus. This retains Prometheus's Unix
unlock-then-unlink race during concurrent handoff; see the
[lock contract](docs/wal.md#snapshot-and-ownership-contract).

Use a stopped database or a consistent filesystem copy. The lock does not make
copying a running database atomic or protect against tools that ignore locking.
Head data is owned after replay; buffered block chunk reads remain lazy, so
block files must stay unchanged throughout querying. Low-level `Block` and
`Store` opens do not acquire this directory lock. Neither does `ReadOnlyDb`,
like Go `OpenDBReadOnly`: it can read a running Prometheus directory, which
may then compact or delete blocks under it.

`ReadOnlyDb` lazily caches blocks and head data while preserving Go's query-end
WAL gate. Its default replay uses classic XOR and histogram chunks without ST;
healthy parents and deletable blocks remain visible. Its methods take `&self`,
so one handle, e.g. `let db = ReadOnlyDb::open("snapshot")?`, can serve several
live queriers and threads at once. See the
[read-only oracle and remaining differences](../../testdata/tsdb/READ-ONLY.md).

`ReplayStats::discarded_head_files` reports persisted-head body recovery.
`ReadOnlyDb::replay_stats()` returns observations after lazy replay succeeds.
See the [recovery oracle](../../testdata/tsdb/HEAD-RECOVERY.md).

For advisory query-cost sampling, `Tsdb::cost_sampling_queryable().querier(range)`
accepts an empty query or one native block/in-order head reader. Merged sources
and overlapping out-of-order data return `ErrorKind::CostSamplingUnsupported`.
Accepted queriers expose both samples and encoded chunks with ordinary query
controls. See the [cost-sampling oracle](../../testdata/tsdb/COST-SAMPLING.md).

## Compatibility

| Format or behavior | Support |
| --- | --- |
| Block metadata | Go JSON/ULID normalization, duplicate/null fields and Unicode replacement; v1, with legacy v2 interpretation in default Store/Tsdb without writes |
| Index v1/v2/v3 | Symbols, label postings and discovery, chunk references |
| Chunk segment v1 | Yes; checksummed chunk reads |
| Classic XOR (encoding 1) | Float samples; exact IEEE 754 bits |
| XOR2 (encoding 4) | Float samples and optional start timestamps |
| Native histograms (encodings 2, 3) | Integer and floating-point counts; exponential and custom buckets |
| Native histograms with ST (encodings 5, 6) | Both histogram types with optional start timestamps |
| Tombstones v1 | Inclusive deletions applied to sample iteration |
| Index v4, unknown chunk encodings | Explicit unsupported-format errors |
| Appends (`Db`, `Appender`) | Floats, both histogram types, start timestamps, exemplars, metadata, out-of-order window; WAL/WBL records Go replays exactly |
| Immutable block writing | Crate-internal `BlockWriter`, byte-identical to Go's compactor output; used by compaction |
| WAL framing | CRC32C, fragmentation, none/Snappy/Zstandard compression |
| WAL record types 1–14 | Series, scalar/histogram/ST samples, tombstones, metadata, exemplars, mmap markers, replay cutoff |
| Full data directory | Blocks, latest checkpoint, WAL, persisted head chunks and WBL |
| Exemplar queries | Bounded checkpoint/WAL retention, matcher unions, borrowed sorted results |
| Metric metadata queries | Low-level decoding and replay counts only |
| Compaction, head truncation, WAL checkpoints, retention | Like Go `DB.Compact` and `reloadBlocks`; see [Compaction and retention](#compaction-and-retention) |
| Deletion | Like Go `DB.Delete` and `DB.CleanTombstones`; see [Deletion](#deletion) |
| Chunk snapshots on close | Opt-in via `DbOptions::enable_memory_snapshot_on_shutdown`; writes Go-compatible `chunk_snapshot.N.M` directories on clean shutdown and deletes older snapshots |
| PromQL | Not implemented |
| Multiple blocks | Store discovery, merged series and chronological deduplication |

Query time ranges are half-open millisecond intervals (`start..end`). Chunk
metadata and tombstones use inclusive ends. Stale NaNs are returned with their
original bits; interpreting staleness belongs to the caller. Series references
are local to their source block.

`Store` and `Tsdb` exclude deletable blocks and replaced parents without deleting
files. Discovery skips invalid metadata and recoverable parent corruption;
`Store::open_warnings()` exposes these failures, including through `Tsdb::store()`.
Unreplaced corruption fails with `ErrorKind::CorruptedBlocks`. See the
[eligibility oracle](../../testdata/tsdb/block-eligibility/README.md).

`Block::meta` exposes writer statistics and compaction ancestry/hints.
`Block::size` reports cached block-file bytes, and `Index::size` reports index
bytes. `Block::tombstones` provides borrowed, normalized inclusive intervals by
series reference, sorted iteration, and a total interval count. See the
[block-reader oracle](../../testdata/tsdb/block-reader/README.md) for coverage and
the [opening oracle](../../testdata/tsdb/BLOCK-OPEN.md) for eager header validation
and lazy payload reads.

`Block::chunk(reference)` returns an immutable `EncodedChunk` with its exact
payload, encoding tag and sample count. Mapped reads borrow bytes; buffered reads
own them. `samples` borrows a decoder, `into_samples` moves storage into one, and
`into_owned` detaches bytes from the block. Raw chunks preserve tombstoned samples
and encoded histogram resolutions.

`Block::chunks(reference, range)`, `Querier::chunks(reference)` and selected block
`SeriesHandle::chunks()` return lazy `QueryChunk` results. Each has inclusive
`min_time`/`max_time` bounds and an `EncodedChunk`. Unaffected chunks retain their
exact bytes; range trimming and tombstones stream surviving samples into a new
payload of the same encoding. Selection hints and shared query controls apply.
The series-only hint suppresses sample iteration but does not suppress encoded
chunks, matching Go. Store/Tsdb series handles also expose merged `chunks()`.
See the [chunk-query oracle](../../testdata/tsdb/BLOCK-CHUNK-QUERY.md).

`EncodedChunk::from_float_samples(encoding, samples)` creates a standalone XOR
or XOR2 chunk from ordered `Sample<f64>` values. XOR2 preserves start timestamps;
XOR omits them. Equal timestamps and exact float bits are retained. The method
rejects decreasing timestamps and more than 65,535 samples. It writes no files.
Block chunk queries use this same encoder. See the [encoding oracle](../../testdata/tsdb/SCALAR-ENCODING.md).

`EncodedChunk::from_histogram_samples` and `from_float_histogram_samples` encode
one native histogram chunk from a borrowed sample slice. A boolean selects
classic or ST encoding. They follow Go's append-only rules: resets, schema
changes and layouts requiring chunk growth return errors. Counter samples may
omit existing empty buckets; encoding restores those buckets without changing
the caller's data. Classic chunks hold at most 65,535 samples; ST chunks hold
16,383. See the [histogram encoding oracle](../../testdata/tsdb/HISTOGRAM-ENCODING.md).

`Tsdb::head_reader()` exposes retained series labels, tombstones and physical
head chunks. `HeadChunkView::encoded()` borrows persisted payloads or encodes a
replayed chunk on demand, preserving its format and reset header. This low-level
view includes deleted and duplicate samples; use the querier for filtering and
merging. Metadata iteration allocates no payloads.

`head_reader().index()` exposes canonical `HeadSeriesRef` identities, symbols,
reference-ordered postings, sharding and matcher-aware label discovery.
`sorted_postings` orders head references by labels. `series(reference)` lends
labels and in-order `HeadChunkMeta` entries; the newest in-memory chunk has an
open maximum timestamp. `with_range(start..end)` limits chunk metadata and gates
discovery on head overlap. Postings remain independent of the time window.
These references are distinct from persisted block and disk segment references.
See the [head index oracle](../../testdata/tsdb/head-index/README.md).

`index().combined_label_values(name)` and its matcher variant include OOO bounds
in the discovery time gate. The gate spans the gap between in-order and OOO data.
`label_values` and `label_names` retain Go's inherited in-order gate, so they can
return different results for the same window. Values are sorted in both Rust
APIs. See the [combined discovery oracle](../../testdata/tsdb/head-discovery/README.md).

`head_reader().chunks()` returns a `HeadChunkReader`. Its `chunk(reference)`
resolves whole in-order or sealed OOO chunks without allocating. Optional
`with_range(start..end)` rejects disjoint in-order chunks; sealed OOO lookup
ignores this range, matching Go. Missing and active OOO references return `None`.
The returned physical view supports `encoded()` and actual time bounds. It does
not apply tombstones or clip samples. See the
[reference oracle](../../testdata/tsdb/HEAD-CHUNK-READER.md).

`head_reader().combined_chunks(reference, range)` collects raw in-order/OOO
chunk groups. Iterate the returned `HeadChunkGroups`; each group exposes bounds,
a reference, `chunk()` for a single physical chunk, and `samples()` or
`float_histogram_samples()` for raw iteration. Composite iterators merge duplicate
timestamps using Go's ordering and reset-hint rules. Windows select whole chunks;
tombstones and sample clipping remain query operations. Active OOO groups retain
their payload identities even when they share a packed reference. See the
[combined-reader oracle](../../testdata/tsdb/HEAD-COMBINED.md).

`head_reader().chunk_querier(range)` selects encoded head series, including OOO
data. Call `select(&matchers)` and then `chunks()` on each returned series.
`with_options` shares query limits and cancellation across handles; selection
hints support range overrides, sharding and disabled trimming. Unaffected single
chunks preserve their bytes. Filtering recodes a single chunk in its original
encoding; overlapping groups use Go's composite chunk cuts. A composite is fully
encoded before yielding output, so late errors discard the whole group. See the
[head chunk-query oracle](../../testdata/tsdb/HEAD-CHUNK-QUERY.md).

`SampleChunks::new(samples)` encodes a fallible ordered sample iterator using
Go's composite-query chunk policy. It selects scalar/histogram and ST formats,
cuts on size or type changes, and handles histogram layout growth and resets.
It retains only the active encoded chunk and histogram state. This is an encoding
adapter: it does not recover physical source boundaries or replace head/merged
chunk readers. See the [composite encoding oracle](../../testdata/tsdb/SAMPLE-CHUNKS.md).

`SeriesChunks::new(samples)` uses Go's storage series policy: at most 120 samples
per chunk, with earlier cuts for type/ST transitions and histogram resets.
`with_float_encoding` selects XOR or XOR2 as the float default. Construction
consumes the entire input and returns an error without exposing any chunks if
encoding fails. The [series encoding oracle](../../testdata/tsdb/SERIES-CHUNKS.md)
checks exact Go output. Merged queries use this policy only for overlapping groups.

`StoreSeries::chunks()` and `TsdbSeries::chunks()` return `MergedChunks` with
physical source boundaries. Untouched chunks retain exact bytes; identical
bounds/payloads deduplicate, and connected overlaps use the storage encoder.
Store defaults to XOR for compacted floats; `chunks_with_float_encoding` can
choose XOR2. Tsdb uses its opening replay option. Quotas charge only final output.
Source failures are deferred until successful chunks have been returned; multiple
failures use `ErrorKind::ChunkSources` in source order. Cancellation and resource
failures stop immediately and are returned alone, without deferred failures. See the [merged chunk oracle](../../testdata/tsdb/MERGED-CHUNKS.md).

Samples use `Sample<SampleValue>`: each value is `Float`, `Histogram`, or
`FloatHistogram`. A series can change value types between chunks. Start timestamps
are separate from observation timestamps; the encoded unknown value zero becomes
`None`, and ordinary query ranges filter observation timestamps. The optional
`SelectHints::disable_trimming` returns complete overlapping chunks instead;
[supported sources and remaining tail work](docs/selection-hints.md) are explicit.

Integer histograms retain `u64` counts and signed bucket deltas; floating-point
histograms retain absolute bucket counts. Samples own their bucket vectors.
Use `float_histogram_samples` on a block, querier or selected series to return
integer histograms as `FloatHistogram` values. Scalars and native float
histograms retain their types. `ChunkSamples::with_float_histograms` and
`HistogramSamples::into_float_histograms` expose the same conversion for payloads.
Conversion follows Go's `AtFloatHistogram(nil)`, including its integer prefix
sums before conversion and float reduction of reserved schemas.
Reserved exponential schemas 9–52 reduce to schema 8 in chunk and WAL decoding,
matching Go. Unknown WAL schemas are skipped; unknown chunk schemas are errors.
The [projection oracle](../../testdata/tsdb/histogram-projection/README.md) checks both
decoders and full queries. Like the Go
chunk iterators, the first counter histogram has an unknown reset hint, gauge
hints are retained, and stale histograms expose the stale sum with other fields
empty or zero. This describes chunk decoding. Query merges retain counter hints
only when predecessor continuity is known; source changes and seeks clear them
to unknown, while gauge hints survive. Raw WAL decoding preserves explicit hints.
In-order WAL replay reconstructs histogram layouts, chunk cuts and reset hints.
Direct queries over reconstructed in-order tails preserve these hints across range trimming and tombstones. Mixed persisted/WAL/WBL head sources form physical composites using Go's duplicate ordering and reset-hint rules; see the [mixed-head oracle](../../testdata/tsdb/mixed-head/README.md). Scalar stale WAL markers following histograms
are returned as histogram stale markers, including after persisted head chunks.
This is a decoded sample API, not a lossless chunk rewriter or a claim of
universal Go query parity.

`Index::series()` includes fully deleted series. `Block::samples()` removes
deleted samples. Missing tombstone files mean no deletions; corrupt framing,
checksums and records are errors. Reversed block tombstone intervals preserve
Go's insertion and query behavior; see the [tombstone oracle](../../testdata/tsdb/tombstone-order/README.md).
Unsupported chunk encodings fail when an intersecting chunk is read,
so index-level label inspection does not require a supported sample encoding.

## Queries and label search

`Block::querier(range)` provides `select`, `samples`, `label_names`, and
`label_values`. Matchers combine with AND; an empty matcher list selects all
series, where Go selects none. Constructors are `Matcher::equal`, `not_equal`, `regex`, and `not_regex`.
Direct `Matcher::matches` evaluates values; series selection follows Go's
postings shortcuts for missing and explicitly empty labels, and for Go's
all-postings matcher (empty name and value). Regex matches the entire
value, with dot matching newlines by default. Patterns use Rust regex syntax;
not every Go RE2 syntax extension is accepted. Invalid patterns are errors.

Selection uses label postings rather than scanning every series record. Regex
and negative matches combine postings for the relevant label values. Selection
then checks overlapping chunk metadata and excludes wholly deleted chunks.
A selected series can have an empty sample iterator, as in Go. Chunk payload
reads and their errors occur during sample iteration. Scalar and histogram
WAL/WBL chunks use reconstructed bounds; see [series presence](../../testdata/tsdb/PRESENCE.md).
Label discovery reads metadata and includes fully tombstoned series and
series with no samples in the requested interval, as Go does. Block discovery
uses the whole index; Store and Tsdb first choose overlapping sources. Results
are sorted, unique borrowed strings. See [discovery semantics](docs/discovery.md)
for head bounds and Go's special handling of explicit empty label values. All
queriers also expose scored label-name/value search with callback filters,
ascending/descending text or score ordering, and bounded result limits. Like
Go, a failing source contributes nothing and its error follows the surviving
results. See
[scored search](docs/discovery.md#scored-search).

`label_names_with_hints(matchers, LabelHints { limit: 10, ..Default::default() })` and
`label_values_with_hints(name, matchers, LabelHints { limit: 10, ..Default::default() })` retain the ten
lexicographically smallest results across all sources. Set `limit_smallest: false`
to allow an arbitrary value subset per source before merging; results remain
sorted and unique. Names always use the smallest-result policy. Zero means unlimited.
The result limit truncates output; query resource limits still return errors.
Discovery consumes working-memory allowances but no series/sample output quota
or chunk-read budget.

For example, `query.label_values("job", &[Matcher::regex("job", "api.*")?])`
searches matching job values. `block.index().label_names()`, `label_values(name)`,
and `postings(name, value)` provide direct metadata access without reading
samples or filtering tombstones/time. Series references remain block-local.

`Index::symbols()` borrows the sorted symbol table. `postings_for_values(name,
values)`, `postings_for_all_label_values(name)` and
`postings_for_label_matching(name, predicate)` return lazy sorted unions.
They validate selected lists eagerly and keep one cursor per nonempty input
list. Plain, merged and sharded postings support consuming `seek(reference)`:
it returns and consumes the first remaining reference at or above the target.
Smaller targets never rewind. `label_names_for(refs)` reads only record labels;
`try_label_names_for` also propagates errors from a fallible input iterator.
`sorted_postings` preserves caller order, matching Go's persisted-index adapter.
It does not sort or validate arbitrary input. See the
[index-reader oracle](../../testdata/tsdb/INDEX-READER.md).
`postings_for_matchers` and the `intersect`, `merge` and `without` combinators
follow Go's `PostingsForMatchers`; see the [postings oracle](../../testdata/tsdb/postings-api/README.md).

`Selector::parse(r#"http_requests_total{job="api",instance=~"web.*"}"#)`
parses metric shorthand and label matchers. Quoted UTF-8 names, single/double
quoted strings with escapes, raw backtick strings and trailing commas are
supported. `{}` selects all series. Range selectors, functions, arithmetic,
`offset` and `@` expressions are rejected; this is not PromQL evaluation.

For block queries, use `query.select_series(&matchers)` or `query.select_selector(expression)` for
handles exposing `labels()`, `metadata()` and `samples()`. Handles borrow the
block and can outlive the querier. Existing `select()` remains available for
raw series metadata.

Set `SelectHints { range: Some(start..end), ..Default::default() }` to override
selection and sample bounds for one call. The original querier range still
chooses source blocks and exposes head chunks. Overrides cannot introduce
excluded sources. Empty and reversed ranges (`start >= end`) behave like Go's
`mint > maxt`: chunks straddling the bounds stay selected, with empty trimmed
iterators, and label discovery still sees overlapping sources.

Set `SelectHints { series_only: true, ..Default::default() }` to select labels
and source metadata while returning empty sample iterators. This matches Go's
`Func="series"` hint and skips sample payload reads. Matchers, time bounds,
tombstones, sharding and series limits still apply. See [selection hints](docs/selection-hints.md).

Sample iterators support `seek(timestamp)`: it consumes and returns the first
remaining sample at or after the target. The next call continues after that
sample; smaller targets never rewind. Like Go, every selected chunk before the
target is read and decoded, so a corrupt earlier chunk fails the seek. Samples
remain range-trimmed unless trimming was disabled. Reversed block tombstones follow Go's ordered
cursor behavior, which can make seeking differ from iteration and ordinary
range trimming.

## Query sharding

Selection supports Prometheus-compatible stable-hash sharding on `Querier`,
`StoreQuerier`, `TsdbQuerier`, `HeadQuerier` and `MergeQuerier`. Like Go's
default `EnableSharding=false`, shard hints fail when the head participates
unless `ReplayOptions::enable_head_sharding` is set:

```rust,no_run
use prometheus_tsdb::{ReplayOptions, Result, SelectHints, Shard, Tsdb};

fn main() -> Result<()> {
    let options = ReplayOptions { enable_head_sharding: true, ..Default::default() };
    let db = Tsdb::open_with_options("snapshot", options)?;
    let query = db.querier(0..1_700_000_000_000)?;
    let hints = SelectHints { shard: Some(Shard::new(0, 8)?), ..Default::default() };
    for series in query.select_with_hints(&[], hints)? {
        println!("{:?}", series?.labels());
    }
    Ok(())
}
```

The partition is `labels.StableHash(labels) % shard_count`, including the metric
name. Shards reject zero counts and indexes outside the count, which Go treats
as unsharded or empty; `None` disables sharding. Filtering happens before chunk reads and merging, so identical label
sets from different blocks and the head stay together. Output limits count only
the selected shard. Hints apply to that selection call; label discovery and
direct sample access remain unchanged. Block handle selection also provides
`select_series_with_hints`.

`SelectHints::limit` truncates merged output after sharding and deduplication.
Zero is unlimited. Like Go, single-source queries ignore this optional hint;
an empty participating head can enable it. This differs from the shared
`max_series` quota, which returns an error. See [selection hints](docs/selection-hints.md)
for source rules and lazy candidate iteration. Matcher postings remain materialized.

`stable_hash` hashes sorted borrowed labels without heap allocation.
`Index::series_hash` verifies a series record and hashes its labels without
decoding chunk descriptors; `Index::sharded_postings` lazily filters postings
without allocating a reference vector. See the
[Go sharding oracle](../../testdata/tsdb/SHARDING.md).

## Multiple blocks

`Store::open(data_directory)` discovers immediate ULID-named block directories.
It ignores WAL, head and temporary directories. Metadata failures and replaced
corrupt blocks appear in `open_warnings()`; unreplaced block corruption fails
opening. Use a stable snapshot: opening neither coordinates with compaction nor
refreshes the block list. `Store::from_blocks` accepts already opened blocks;
duplicate or invalid ULIDs are errors. Optional `unsafe Store::open_mmap` has
the same immutability contract as mapped block opening.

`store.querier(range)` provides selection, selector strings, label names and
values across blocks. Returned `StoreSeries` handles provide `labels()`,
`source_count()`, `samples()` and `chunks()`. Identical label sets are grouped in label order;
samples are merged chronologically with one lookahead per source. Duplicate
choices follow Prometheus's timestamp-only series and sample heaps, preserving
the complete value and start timestamp. No source has fixed priority. The
[source-merge oracle](../../testdata/tsdb/source-merge/README.md) compares 4,608 direct
Go queries, including histogram hints and consuming seeks.
Tombstones apply independently to each block before merging. Merged samples also
support forward `seek`.

```rust,no_run
use prometheus_tsdb::{QueryOptions, Result, Store};

fn main() -> Result<()> {
    let store = Store::open("snapshot")?;
    let query = store.querier(0..1_700_000_000_000)?.with_options(QueryOptions {
        max_series: Some(1_000),
        max_samples: Some(100_000),
        max_memory_bytes: Some(64 * 1024 * 1024),
        max_chunk_bytes: Some(1024 * 1024),
        ..Default::default()
    });
    for series in query.select_selector(r#"http_requests_total{job="api"}"#)? {
        let series = series?;
        println!("{:?}", series.labels());
        for sample in series.samples()? {
            println!("{:?}", sample?);
        }
    }
    Ok(())
}
```

## Query controls

Block, Store, Tsdb, head and merge queriers accept `with_options(QueryOptions)`. Set `max_series`, `max_samples`,
`max_memory_bytes`, `max_chunk_bytes`, an optional `Instant` deadline and a shared
`CancellationToken`. Defaults are unlimited; zero permits none. Limits report
explicit errors rather than silently truncating output. Cancellation is
cooperative and cannot interrupt an OS read already in progress.

Counters are shared by cloned queriers, discovery calls, handles and iterators
created from one querier. Repeated selection or sample iteration consumes the
same allowance. Multi-block results count merged series and deduplicated samples
once; empty series consume a series count, and samples skipped by seek do not
consume sample output counts.
Calling `with_options` starts a fresh scope; existing handles keep the old one.

The memory allowance covers accounted query working state: candidate references,
metadata and merge storage, plus conservative decoder allowances reserved before
chunk loading. Scalar chunks reserve `2 * encoded_length + 4096` bytes;
histograms reserve `512 * encoded_length + 4096` to bound expansion of compressed
layouts/buckets. Small budgets can therefore reject chunks whose actual decoder
allocations would fit. Reservations release when their workspace is dropped or
exhausted; merged handles retain shared metadata reservations while needed.
Opened indexes/maps, compiled matchers, allocator overhead and caller-retained
output samples are outside this budget. It is not a process RSS limit.

## Full-directory replay

`Tsdb::open` loads the latest finalized checkpoint and subsequent WAL segments,
reads `chunks_head/`, and replays `wbl/` out-of-order samples. Replay applies
persisted cutoffs, series definitions, mmap markers and deletion intervals.
Numeric segment gaps, duplicate names, malformed recognized files and checksum
failures are errors. Opening changes only the root lock file lifecycle; TSDB
data files are never repaired or rewritten.

`db.querier(range)` provides `select`, `select_selector`, `label_names` and
`label_values`. `TsdbSeries` handles expose `labels()`, `source_count()` and
`samples()`, with forward `seek` on sample iterators. Matching labels merge
across blocks and head; duplicate timestamps follow Go's timestamp-only sample
heap, preserving the complete value and ST. `db.store()` exposes the block-only
view, `db.head_reader().querier(range)` the head alone, and `MergeQuerier`
composes caller-chosen members like Go's `NewMergeQuerier`.

Use `Tsdb::open_with_options(path, ReplayOptions { .. })` for replay controls.
The default record/chunk cap is 64 MiB (WAL records are unlimited in `DbOptions`, like Go);
`max_head_bytes` adds a conservative
replay-memory allowance. Cancellation and deadlines are cooperative. Replay
limits are separate from query limits and neither is a process RSS cap.
`db.replay_stats()` reports record/sample counts and skipped data, including
unknown record types, missing series and unsupported histogram schemas.
Metadata remains available through low-level decoding and replay counts.
`HeadReader` also exposes Go's head statistics, cardinality and time bounds.
`ReplayOptions::enable_memory_snapshot_on_shutdown` loads Go chunk snapshots
(default off). Retention, including Go's 15-day default, is deferred to
compaction: every eligible block stays visible.
Enable exemplar retention with `ReplayOptions::max_exemplars`, then use
`db.exemplar_querier(range)?.select(&[&matchers])?`. Each result borrows its
series labels and timestamp-sorted exemplar slice. Matcher groups combine with
OR; matchers within a group combine with AND. Storage defaults to disabled.
See [exemplar semantics](docs/exemplars.md) for retention and query controls.

`wal_segments`, `last_wal_checkpoint` and `WalSegmentsReader` mirror Go's
`wlog` directory helpers; see [directory tooling](docs/wal.md#directory-tooling).
See [WAL and replay semantics](docs/wal.md) and the
[full-directory example](examples/tsdb.rs). `Store` remains block-only.

## Rust design

- `Index` owns its bytes; label strings borrow them. No self-referential structs
  or manual close calls are needed.
- Standard `Iterator<Item = Result<T>>` adapters handle traversal. Iterators stop
  after their first error; `collect::<Result<Vec<_>>>()` propagates failures.
- Typed `SeriesRef` and `ChunkRef` prevent mixing different reference kinds.
- `ChunkSamples` dispatches borrowed payloads to typed XOR, XOR2 and histogram
  iterators. Scalar decoders allocate nothing. The filesystem reader buffers one
  encoded chunk and decodes samples lazily, applying time and tombstone filters.
  Mapped readers borrow chunk payloads directly from their segment mappings.
- Default builds forbid unsafe Rust in this crate. The optional mmap constructor contains the
  narrowly scoped unsafe operations needed for file mapping. Checked slice reads,
  bounded record counts, checked arithmetic, and CRC32C protect binary decoding.

Buffered readers load the index and tombstone file into memory. Opening validates the index
lookup structures; individual series and selected chunks are verified on access.
This is not a complete offline integrity checker. There are no configurable
global process memory limits. Large indexes need proportionate memory; query
working state can be limited through `QueryOptions`. The
benchmark suite uses pinned `benchfmt.rs` for timing and
allocation measurements with `benchstat` comparisons.

## Optional mmap and portability

Enable `features = ["mmap"]` to use `unsafe Block::open_mmap(path)`. It maps the
index and all numeric chunk segment files at open. Decoders borrow the mapped
payloads; Rust lifetimes keep mappings alive while borrowed labels or iterators
exist. Metadata and tombstones remain owned. Mappings are released on drop.

The caller must prevent changes or truncation of mapped files by any process
throughout the block's lifetime. The constructor does not acquire locks or set
permissions.
The mmap backend shares chunk framing, size and checksum checks with buffered I/O.

Safe buffered opening avoids mmap's memory-safety requirement; it still needs
stable block files for coherent reads. Optional `unsafe Tsdb::open_mmap` maps
blocks and reconstructs the head into owned memory. It acquires the same
exclusive directory lock as buffered `Tsdb::open`; WAL files are not mapped.
The unsafe immutability contract still applies if another process ignores the
lock.

CI is configured for Linux, macOS and Windows, with and without mmap. Local
validation has run on Linux only; other OS jobs have not yet run. The crate uses
standard filesystem APIs and memmap2's platform implementations, without claiming
support for every OS or architecture.

Checksums are verified before a chunk yields samples. Semantic decoding is lazy:
an iterator can yield valid samples before encountering malformed later data.
It yields that error once and then stops; collect into `Result<Vec<_>>` when the
caller requires the entire selected iteration to succeed.

## Writing

`Db::open(path)` opens or creates a writable directory like Go `tsdb.Open`. It
takes the directory lock, replays the head and starts new WAL (and WBL)
segments after the existing ones. An `Appender` collects one transaction:

```rust,no_run
use prometheus_tsdb::{Db, DbOptions, Result};

fn main() -> Result<()> {
    let db = Db::open_with_options("data", DbOptions {
        out_of_order_time_window_ms: 3_600_000,
        ..Default::default()
    })?;
    let mut app = db.appender();
    let series = app.append(None, &[("__name__", "up"), ("job", "api")], 1_700_000_000_000, 1.0)?;
    app.append(Some(series), &[("__name__", "up"), ("job", "api")], 1_700_000_015_000, 1.0)?;
    app.commit()?;
    let view = db.view()?;
    let query = view.querier(0..i64::MAX)?;
    for series in query.select(&[])? {
        println!("{:?}", series?.labels());
    }
    Ok(())
}
```

Appends follow Go's `headAppender`. Each append is checked against committed
data and the head bounds captured when the appender was created. Rejected
samples return `OutOfOrderSample`, `OutOfBounds`, `TooOldSample` or
`DuplicateSampleForTimestamp` and leave the batch unchanged. Exact duplicates
are accepted and stored once. Conflicts inside a batch or with concurrent
commits are resolved on commit: the first committed sample wins. Within the
out-of-order window, older samples go to capped OOO chunks and the WBL. Labels
drop empty values and must not repeat names; histograms pass Go's `Validate`.

`commit` writes new series, metadata, samples by type, then exemplars in one
WAL write, then accepted out-of-order samples to the WBL. Like Go, records
reach the operating system before `commit` returns but are synced to disk only
on segment rotation, close or `Db::sync`. `rollback` logs only created series.
A failed write disables further writes. If the WAL write fails, nothing is
applied, though part of the batch may be on disk. If the later WBL write fails,
the commit's in-order samples stay applied and its out-of-order samples are
lost; Go logs that error and reports success.

`Db::view()` returns an immutable `Tsdb` holding every finished commit and none
of the later ones. This applies to in-order and out-of-order samples, series,
labels and exemplars alike, which is stronger than Go: a Go querier sees later
OOO commits. Views share unchanged series and the postings index. Commits apply
WAL/WBL records with replay's own rules, so a view equals what reopening the
directory reconstructs, and what Go `tsdb.Open` reconstructs from it.

The [write API oracle](../../testdata/tsdb/write-api/README.md) replays 51 Go
appender sessions (4,804 operations). Results match Go except 31 classified
cases where Go is inconsistent: its weaker reader isolation, a dropped batched
stale marker that its WAL replay restores, and its WAL series-ordering race
(prometheus/prometheus#20553). Go `tsdb.Open` reads all 51 Rust-written
directories back identically.

Head chunks are written to `chunks_head` like Go's `ChunkDiskMapper`: completed
in-order chunks every minute from a background thread, like Go's `DB.run`
(`DbOptions::head_chunks_mmap_interval`), and on close, and a full
out-of-order chunk when the cap cuts it, with WBL mmap markers in Go's record
order. Files are preallocated like Go. Reopening loads
them and skips the WAL samples they cover. Apart from series-record grouping
under the race above and the stale-marker case, the WAL, WBL and `chunks_head`
bytes Rust writes for the oracle scenarios equal Go's (45 of 51 scenarios fully).

Performance, pinned to two cores, one float sample per series per scrape,
against Go at the same commit (`tools/bench-write-go.go`), both with Go's
default XOR float chunks:

| Benchmark | Rust 10k | Go 10k | Rust 100k | Go 100k |
| --- | --- | --- | --- | --- |
| Scrape: append and commit | 1.6 ms | 2.0 to 2.7 ms | 20 ms | 21 to 24 ms |
| Scrape, then open a view | 1.6 ms | 2.0 to 2.7 ms | 20 ms | 25 to 26 ms |
| Scrape, then read every series' last minute | 18 ms | 19 to 20 ms | 132 to 138 ms | 120 to 124 ms |
| View without changes | 450 ns | 1.0 µs | 1.4 µs | 1.2 µs |

At 100k series the commit time moves by about 20% with code layout alone:
two builds with identical instruction counts measure 19 and 24 ms.

A view records the head's epoch, and each series is built when first read,
as of that epoch. A view of an unchanged head reuses the newest one in O(1);
a new view allocates one cell pointer per 256 series, and when the visible
series set changed it also scans the head and rebuilds the postings index. Before a series changes, a live view that still
sees its current state keeps it, so a view dropped before the next commit
costs nothing more. Out-of-order samples committed after a view stay invisible
to it, which Go does not guarantee. Reading at 100k series stays about 1.1
times slower than Go: each read first builds the series it reads from the
head (about 28 ms at 100k), which Go does not need. Chunk snapshots on close
are opt-in via `DbOptions::enable_memory_snapshot_on_shutdown`. WAL or WBL
corruption needing repair is refused.

## Head memory

Like Go, a writable head has no memory limit: commits never fail for memory.
`ReplayOptions::max_head_bytes` bounds opening only (the replayed head, as
`Tsdb::open` charges it); `Db::open` lifts it, with replay cancellation and
deadlines, once the head is open, because a commit whose records reached the
WAL must not fail halfway. Go has no head byte limit either; compaction
bounds the head, and Go reports counts only (`prometheus_tsdb_head_series`,
`prometheus_tsdb_head_chunks`).

`Db::memory_stats()` reports, when asked, what the head and its views hold.
It walks every series and live view under the write lock (11 ms at 10k
series, one unpinned release run), so do not poll it on every scrape; it
adds no cost to commits or views. `series` counts live series, while
`head_bytes` includes a slot for every series ever created (#41). Shared allocations count
once:

| Field | What it holds |
| --- | --- |
| `head_bytes` | Labels, in-memory chunks, open chunk appenders, decoded histogram and OOO samples |
| `kept_series`, `kept_bytes` | Series versions kept for live views because the series changed after the view |
| `open_chunk_buffer_bytes` | Buffers that published open chunks share with views, one to two times each open chunk |
| `published_bytes` | The current published series' structures and chunk lists |
| `view_bytes` | Each live view's series slots, filled as it reads, and position lists |

This differs from Go in three ways, which these statistics show:

- A view outlives what it reads: a series changed after a view is kept for it,
  and data that compaction truncates stays in memory until the view is
  dropped. Go's truncation instead waits for overlapping queriers
  (`WaitForPendingReadersInTimeRange`). Drop views when done.
- A published open float chunk is a copy that views share: besides the
  appender's own buffer, each open chunk has a shared buffer of one to two
  times its size, which views read while the appender keeps writing. Go's
  queriers read the appender's chunk in place.
- Chunks written to `chunks_head` stay in the heap; Go maps them from disk.

At 10k float series, one sample every 15 s and a view read after every commit,
the head and its published series take about 1.6 KB per series after the first
scrape and 2.0 KB after 60; a view held across one more scrape keeps another
0.5 KB per series until it is dropped. The postings index, exemplar storage and
WAL buffers are not counted, so the totals are not a process RSS.

## Compaction and retention

`Db::compact` runs Go's `DB.Compact`; with `DbOptions::auto_compaction` (the
default) a background thread runs it every minute and when a commit leaves the
head compactable, like Go's `DB.run`.

- Head compaction writes each completed head range to a level-1 block once the
  head spans more than one and a half ranges, reloads the block set with
  retention, and truncates the head in memory like Go's `truncateMemory` and
  head GC. Collected series give up their head slot, as Go deletes them from
  its stripes, so head memory follows the live series under churn; their WAL
  records stay in checkpoints until Go's `walExpiries` pass.
- The WAL is then checkpointed like Go's `truncateWAL`: the lower two thirds of
  its segments go into `checkpoint.N` with the minimum valid time, written to a
  temporary directory, synced and renamed; covered segments and older
  checkpoints are deleted.
- Out-of-order compaction m-maps every active OOO chunk with WBL markers, writes
  `from-out-of-order` blocks per range and truncates compacted OOO data, head
  chunk files and WBL segments like Go's `truncateOOO`.
- Leveled compaction follows Go's planner (`DbOptions::min_block_duration_ms`,
  `max_block_duration_ms`; with Go's two-hour defaults only overlapping blocks
  merge), keeps untouched chunk bytes, and writes Go's parent and source
  metadata.
- Retention deletes blocks beyond `retention_duration_ms` (15 days by
  default, like Go) or past `max_bytes` (blocks plus WAL, WBL and head chunks),
  newest kept first. Percentage retention (`retention_max_percentage`) prevails
  over `max_bytes` when a caller supplies an `fs_size` probe returning a
  positive filesystem size, and falls back to `max_bytes` when `fs_size` is
  `None` or returns `0`, matching Go `BeyondSizeRetention`. Custom retention
  policies can also override default retention via `blocks_to_delete`. Blocks
  are deleted through `<ulid>.tmp-for-deletion` once no view uses them; opening
  deletes compacted parents and leftover temporary directories like Go.
- Size retention after a compaction counts the compacted parents still on
  disk, like Go's `reloadBlocks` (#40), so it can delete older blocks that
  fit once the parents are gone. If a parent whose maximum time ties with
  its merged child sorts first (by directory name), it can get the child
  deleted although the child alone fits. Matching Go here is the owner's decision.
- Deliberate difference, also by owner decision: `Db::open` deletes
  compacted parents a crash left on disk before size retention, so they
  never count. Go counts them and can delete the merged child with them,
  losing data only because of where the crash happened.

Blocks are written outside the write lock from an immutable head snapshot.
The [compaction oracle](../../testdata/tsdb/write-api/README.md) runs eighteen Go
sessions (22,105 operations) through on-demand and commit-triggered head chunk
m-mapping, compaction, checkpoints with series, float and histogram samples,
exemplars and metadata (plain and Snappy, with and without start
timestamps; no tombstones), OOO compaction, leveled compaction, both
retentions, size retention right after a leveled compaction, series churn
and a compaction waiting for an open appender, like Go's
`WaitForAppendersOverlapping`. Every dump, block file (index, chunk segments,
tombstones), WAL, WBL and head chunk file set, and closed directory matches Go
byte for byte, and Go reads every Rust-written directory back identically. A
crash between any two on-disk compaction steps leaves a directory that Rust and
Go both open with exactly the committed data ([crash
states](../../testdata/tsdb/write-api/README.md#crash-states)). Pinned, 10k series,
a three-hour head, seven runs: one compaction takes 178 ms at best and 194 ms
median in Rust, 166 ms and 413 ms in Go; reopening takes 192 ms and 258 ms
(`benches/compaction.rs`). Both sides show fsync outliers.

## Deletion

`Db::delete(range, matchers)` runs Go's `DB.Delete` over an inclusive range:

- Each block overlapping the range gets a tombstone for every matching series
  with a chunk in the range, clamped to the series' chunks and merged with the
  existing tombstones in Go's order. `tombstones` and then `meta.json` are
  replaced atomically, one block at a time; the index and chunks are shared
  with the previous block value, not re-read.
- When the range overlaps the head, one WAL tombstone record is logged, with
  the range clamped to the head and to each matching series' in-order chunks,
  then applied. Like Go, a series whose samples are all after the range still
  gets the reversed clamped interval, and the record is logged even when it is
  empty.
- Views created before keep the deleted samples, for blocks and the head; Go's
  open queriers lose head samples deleted after they opened.

`Db::clean_tombstones` runs Go's `DB.CleanTombstones`: each block with
tombstones is written again as a level-1 block with the old block as parent,
keeping Go's out-of-order, stale-series and selected-series hints, and the old
block is deleted once no view holds it. A block whose samples are all deleted
is dropped.

Known limitation, as in Go: out-of-order samples already compacted into a
block come back after a reopen, because replay reloads their out-of-order
chunks from `chunks_head` (#111). A deletion of them does not survive a
reopen. In-order deletions in blocks and the head do.

Deliberate differences: a range that ends before it starts is rejected, which
Go accepts. Out-of-order compaction applies head tombstones; Go's
`OOOCompactionHead` has none, so samples deleted from the out-of-order head
come back in Go's block. `clean_tombstones` leaves a block whose metadata
ULID another directory shares and returns an error once the others are clean:
parents are named by ULID, so Go's replacement retires both directories and
drops the other one's samples. For the same reason, compaction skips a plan
that leaves out a directory sharing a planned block's metadata ULID.

The [deletion oracle](../../testdata/tsdb/write-api/README.md#deletion-scenarios)
runs seven Go sessions (4,161 operations) through head and block deletions,
merges with existing tombstones, matchers selecting nothing, empty heads,
out-of-order samples, compaction after deletion and `CleanTombstones`. Every
dump, block index and chunk file, WAL, WBL and head chunk file matches Go byte
for byte, except a view read after a head deletion and the out-of-order
compaction difference above. Tombstone files with
one series match byte for byte; Go writes several series in map order, so
those are compared decoded. Go reads every Rust-written directory back
identically, and every deletion crash point reopens with the deleted data.

## Block writing

`src/block_writer.rs` holds a crate-internal `BlockWriter` that writes one
immutable block the way Go's `LeveledCompactor.write` does at Prometheus
bd517f6636ce1b6263dada9dfecb3fe92c84d96f. It is not public; compaction uses it.

- `BlockWriter::create(parent, ulid, min_time, max_time)` assembles the block in
  `<parent>/<ulid>.tmp-for-creation`. `create_with_segment_size` mirrors Go's
  `chunks.WithSegmentSize`; the default segment size is 512 MiB.
- `add_series(labels, chunks)` takes series in strictly increasing label order
  and already-encoded chunks `(min_time, max_time, encoding, payload)`. Chunks
  are written immediately and segments are cut exactly where Go's
  `chunks.Writer.WriteChunks` cuts them. It returns the series ordinal.
- `add_tombstone(ordinal, min_time, max_time)` records deletions by ordinal,
  since series references are index offsets known only at the end.
- `add_symbols` optionally adds unused strings: Go's compactor writes the merged
  source symbol tables. The empty symbol is always present, as in Go.
- `finish(compaction)` writes the v2 index, `meta.json` and `tombstones`, syncs
  files and directories, renames the directory into place and syncs the parent.
  Like Go, a block without samples is discarded and `None` is returned.

`Ulid::generate` follows `ulid.MustNew(ulid.Now(), rand.Reader)` using
`/dev/urandom`, falling back to OS-seeded `RandomState` hashing.

Validation runs both directions. A Rust test rebuilds a block written by
Prometheus's own `index.Writer`, `chunks.Writer`, tombstone writer and
`json.MarshalIndent` of `tsdb.BlockMeta`, and compares every file byte for byte.
Go's `tsdb.OpenBlock` reads a 600-series Rust-written block with all six chunk
encodings identically to the Rust reader. See
[the fixture notes](../../testdata/tsdb/block-writer/README.md).

## Development

Rust 2024 edition; the workspace `rust-version` (1.95) is the MSRV and
`rust-toolchain.toml` pins the build toolchain. Use the repository's `mise`
tasks (see the [root README](../../README.md#development-and-testing)), or plain
Cargo from the repository root:

```sh
mise run test -p prometheus-tsdb
cargo test --locked -p prometheus-tsdb --all-features
cargo run -p prometheus-tsdb --example dump -- testdata/tsdb/xor
cargo run -p prometheus-tsdb --example query -- testdata/tsdb/query
cargo run -p prometheus-tsdb --example tsdb -- testdata/tsdb/tsdb/st
```

Tests include blocks generated and verified with Prometheus's Go writers
and readers, then read by Rust. The mixed fixture covers all six encodings,
start-timestamp transitions, custom buckets and type changes within a series.
See [fixture provenance](../../testdata/tsdb/README.md),
[mixed-encoding fixture](../../testdata/tsdb/ENCODINGS.md),
[Go query oracle](../../testdata/tsdb/QUERY.md),
[index version fixtures](../../testdata/tsdb/index-versions/README.md),
[full-directory fixtures](../../testdata/tsdb/tsdb/README.md),
[Go test mapping and remaining gaps](docs/test-parity.md)
and [research and design decisions](docs/design.md). Go is only needed to
regenerate the fixture. The Rust library has no Go runtime dependency.

Licensed under Apache-2.0, with the Go-derived block-order compatibility sort
under BSD-3-Clause. See [LICENSE](../../LICENSE) and [LICENSE-Go](LICENSE-Go).
