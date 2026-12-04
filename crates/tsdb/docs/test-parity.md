# Reader test coverage and Go parity

This maps the Rust reader's edge cases to Prometheus tests and executable Go
oracles. It does not claim equal line or branch coverage across two different
implementations. Go's TSDB also includes a mutable ingestion engine, writers,
compaction and retention, which this crate does not implement.

The new generators pin Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. Older fixtures retain their own pinned
commits. Normal Rust tests use checked-in bytes and expected results; Go is needed
only for regeneration. Fixture generators use upstream encoders and readers,
not Rust encoding helpers as the compatibility oracle.

## Coverage map

| Go test family or behavior | Rust coverage |
| --- | --- |
| XOR/XOR2 `TestChunk`, large delta-of-delta, active ST fast paths, joint unchanged/changed controls | Unit tests in `xor.rs`/`xor2.rs`; 20 Go codec edge cases containing 1,085 samples in `codec-edges.json` |
| XOR2 sample 127, constant/late/zero ST, stale nonzero delta | Go edge fixtures plus ST unit vectors, signed wrapping and truncated controls |
| `DecodeFunctionsAcrossPadding` | XOR2 controls across all 64 padding positions; histogram float windows across all 64 positions |
| `WriteReadHistogramChunkLayout` | Every compact threshold encoding, explicit float bits, empty/negative spans and decimal custom bounds |
| `TestIndexRW_Create_Open`, `TestIndexRW_Postings`, `TestPostingsMany`, `TestSymbols` | Empty indexes, zero-chunk series, 999 posting values, symbol ordering/count/UTF-8, reverse lookup boundaries |
| Index format compatibility | Historical upstream v1 block and v3 reader oracle; 105 series and 120 samples, buffered/mmap querying, postings, discovery and seek; malformed v1 references and unordered/duplicate keys |
| Public block-reader metadata | Six direct Go directories compare all statistics/compaction fields, hints, file sizes and normalized tombstones; 9,612 sample tuples verify ordinal lookup across 11 canonical/renamed segments through buffered/mmap readers; 120 generated files reproduce byte-for-byte |
| Metadata JSON and identities | 4,881 Go cases compare every field, 615 decode failures, 627 opening failures and successful-open sizes; 83 layouts add directory/identity ordering, corruption and eight WAL cutoff cases; per backend, 324 Tsdb and 292 Store queries with 2,916 total sample tuples |
| Public encoded block chunks | 466 exact Go payloads across six source blocks, index v1/v2/v3 and all encodings; 30 header counts; 1,602 complete Go sample tuples through borrowed/moved decoders per backend, plus 308 owned float-projection cases; allocation transfer, detached lifetimes and fused malformed-body errors |
| Physical head chunks | 71,516 exact Go payloads / 279,376 samples across 28 scalar, in-order histogram and OOO configurations; labels, bounds, flags and all six encoding tags; borrowed persisted bytes and owned retention checked |
| Merged encoded queries | 18,396 direct Go queries per backend, 90,076 selected series, 1,337,883 exact chunks / 7,016,659 header-counted samples and 320 iterator errors; physical boundaries, shards, hints, quotas and ordered errors; 500 standalone compactor cases add 47,262 exact chunks and ten failures |
| Encoded head queries | 9,912 direct Go queries across 59 configurations; 31,028 selected series, 558,979 exact chunks with 3,146,588 samples and 160 iterator errors; clipping, tombstones, untrimmed groups, range overrides, sharding and hint behavior through buffered/mmap readers |
| Persisted index-reader helpers | 291 direct Go cases for symbols, multi-value/filter/all-value postings, identity sorting, label names for supplied refs, consuming seeks and three-way shards; v1/v2/v3, buffered/mmap; malformed records, iterator errors and heap unions independently checked |
| Optional chunk trimming | 1,008 Go queries and consuming seeks across nine sources, all six encodings, tombstones, sharding, limits and retained-head cutoff prefixes; exact iteration and seek tuples; all 32 formerly permitted duplicate-source differences resolved |
| Scalar in-order replay cuts | 27,600 Go appender byte lengths; 128 series chunk-bound/count comparisons across 16 reopen configurations; 1,536 exact queries and derived consuming seeks, buffered/mmap, including deleted chunks and negative timestamps |
| Histogram in-order replay | 104 series chunk-bound/count/byte-length comparisons across four reopen configurations; 1,248 exact queries with six direct consuming seek steps, buffered/mmap; resets, layouts, stale markers, byte/time cuts, ST and tombstones |
| Histogram OOO replay | 3,136 exact full-field queries and six direct consuming seeks across four caps and classic/ST encoding; integer/float histograms, layouts, stale markers, duplicates, mixed sample types and untrimmed composites, buffered/mmap |
| Reserved histogram schema projection | 308 Go chunks, 338 records (24 malformed) and 9,920 full-field queries with 59,232 consuming seek steps per backend; schemas 9–52 reduce to 8, unknown WAL schemas skip, buffer reuse and malformed-span bounds checked |
| Float histogram accessors | 308 Go chunks and 12,400 `AtFloatHistogram(nil)` queries across blocks, duplicate-block stores and persisted/WAL/WBL heads; 32,380 tuples and 74,016 consuming seek steps per backend; alternating typed reads, shared limits/cancellation, bounded head copies and scalar/native-float preservation checked |
| Chunk reference/time ordering | Signed reference deltas, zero and overflowing references, adjacent/overflowing times, impossible counts and trailing record bytes |
| `TestPostingsForMatchers`, `TestMergeQuerierConcurrentSelectMatchers` | 1,351 direct Go postings cases (36 predicates, 1,296 ordered pairs, 18 triple permutations and an empty query), corresponding Block/Store/head selections, shared immutable matchers across eight threads |
| `TestBlockQuerier`, deletion, tombstone trimming | 396 range/series combinations, unchanged tombstones and absent/deleted samples |
| Label discovery and limits | 7,560 original Go cases plus 14,300 cases for both limit modes: 99,818 exact value outputs, 282 arbitrary-subset contracts and exact names, including per-source merging and in-order/combined head windows, buffered and mmap |
| Combined head index label discovery | 358,344 value lookups across 62 configurations and 934 windows; 2,790 differences between combined `LabelValues` and inherited `SortedLabelValues`; OOO-only heads, disjoint source bounds, gaps, empty/missing labels and smallest-value limits through buffered/mmap readers |
| Scored metadata search | 4,032 direct Go cases: index v1/v2/v3, merged blocks and replayed heads; filtering, all three orderings, deduplication, limits and empty values; buffered/mmap. 7,568 failing-source cases check surviving results and error order ([oracle](../../../testdata/tsdb/search-errors/README.md)) |
| Empty and reversed ranges | 10,225 Go records over queriers, hints, discovery, search and exemplars ([oracle](../../../testdata/tsdb/empty-range/README.md)) |
| `PostingsForMatchers`, postings combinators | 4,932 matcher sets over v1/v2/v3 blocks and a replayed head; 4,013 combinator trees and 25,882 calls ([oracle](../../../testdata/tsdb/postings-api/README.md)) |
| Head-only querier | 2,744 queries, 12,272 label queries and 9,408 searches over 49 head-only layouts ([oracle](../../../testdata/tsdb/head-querier/README.md)) |
| `NewMergeQuerier`, `NewMergeChunkQuerier` | 20,160 queries, 98,386 exact chunks, 51,840 label queries and 103,680 searches over 12 member trees ([oracle](../../../testdata/tsdb/merge-querier/README.md)) |
| `Head.Stats`, cardinality, head bounds, `DB.StartTime` | 63 configurations and 2,205 statistics cases ([oracle](../../../testdata/tsdb/head-stats/README.md)) |
| Selection result limits | 5,280 direct Go cases: single-source shortcuts, merged truncation, sharding, duplicates, empty head participation and ordered sample timestamps; buffered/mmap |
| Series-only selection and inert hints | 3,168 direct Go queries across 11 block/store/head configurations; empty native/projected iterators and seeks, tombstones, shards, limits, untrimmed mode, payload corruption, cancellation and quota behavior |
| Lazy merged series metadata | 48 direct Go corruption cases, errors at the same output position, limited-prefix suppression; heap/source-order, cancellation and reservation-release units |
| `wlog` directory helpers, `WALReplayStatus` | 42 Go layouts, 490 ranges, 35 `DB.Open` and 38 `DBReadOnly` outcomes ([oracle](../../../testdata/tsdb/wal-tooling/README.md)) |
| WAL page framing | Official Go files using no compression, Snappy and Zstd; cross-page fragments, padding, torn writes, CRC, short/interrupted reads, decompression limits and fused errors |
| WAL record encoders/decoders | All record kinds 1–14, 36 Go oracle records, 3,299 byte-prefix acceptance checks and 5,000 malformed inputs |
| Head replay, checkpoint selection, reference aliases | Full Go directories, cutoff records, obsolete malformed WAL/checkpoint skipping, repeated-series tail reset and alias chunk replacement |
| Head index | 48 Go configurations, 1,717 postings operations, 56,190 in-order chunk metadata entries and 4,608 matcher discovery cases; canonical aliases, zero references, numeric/label order, shards and consuming seeks; buffered/mmap |
| Head chunk reference lookup | 435,444 direct Go range probes across 48 configurations; 151,650 successful payload reads, missing/active OOO references, both copy variants, exact bytes and actual maximum time; buffered/mmap |
| Raw combined head metadata/iterables | 59 settings, 242,605 groups, exact single-chunk bytes, 2,855,450 native/projected sample tuples and 4,366,890 consuming seeks; independent in-order bounds, raw tombstones and active OOO runs; buffered/mmap |
| Full deletion and recreated series | Generation reset; deleted labels/references do not leak into recreated series |
| Exemplar replay and queries | 4,050 direct Go queries per backend across 75 replay configurations; checkpoint/cutoff/aliases, ingestion-order eviction, OOO insertion and duplicates, hash/value ties, Unicode rune limits, IEEE bits, matcher unions, startup GC and memory/cancellation budgets |
| `loadChunkSnapshot`, snapshot `Head.Init` | 39 Go-written snapshot directories, 273 policies and 3,276 queries per backend: selection, offsets, outdated/invalid fallbacks, checkpoint precedence, mmap overlap, cutoffs, histogram cut headers, tombstones, exemplars, head bounds and head statistics ([oracle](../../../testdata/tsdb/chunk-snapshot/README.md)) |
| OOO replay and mmap markers | Real WBL data and markers; persisted-marker tail clearing, including a series without its own retained disk chunks; unsupported WBL records ignored |
| Head files and filesystem discovery | CRC, zero padding, truncation, bad encodings/ranges, gaps/duplicate sequence names, checkpoint temporary directories, invalid paths and read-only error handling |
| Mixed physical head composites | 18,144 direct Go queries per backend, 156,372 full native/projected sample tuples and 110,976 seek steps; persisted in-order/OOO chunks, WAL/WBL, duplicate values, gauges, tombstones, source/selection windows and small/default chunk ranges |
| Default database block eligibility | 147 Go layouts, 13 opening failures and 3,216 exact queries; deletable/parent filtering, corrupt child/parent recovery, legacy headers, retained-head cutoff, diagnostics and unchanged input bytes |
| Default database block ordering | 5,040 direct Go queries over 210 layouts through Store/Tsdb and buffered/mmap; both max-descending and min-ascending permutations, plus 290 direct sort cases up to 16,384 elements |
| Query merge and seek | 4,608 direct Go block/head queries, 337,708 full tuples and 233,728 consuming seeks; timestamp-only heaps, bounded decoder state and fusion |
| `StableHash`, `ShardedPostings`, sharded selection | 179 Go hash vectors and 48 postings/query cases across indexes v1/v2/v3; buffered/mmap parity, duplicate blocks, head/WBL partitions, excluded chunk reads and shared output limits |
| Directory ownership | Prometheus-compatible exclusive root lock; same-process/process contention, stale files, crash recovery, startup failure cleanup and mmap agreement; `ReadOnlyDb` opens a locked directory, like Go |
| Query accounting and cancellation | Exact concurrent caps, memory reservation release/failure atomicity, deadlines, scope sharing and independent queriers |

The five full-directory Go fixtures contain 449 query-oracle samples. Legacy and
ST fixtures each contain a persisted block, 47 physical head chunks (10 OOO),
WAL and WBL tails, all histogram layouts and all six chunk encodings across the
two variants. The checkpoint fixture checks three surviving samples. The counter
fixture checks all fields of 30 histogram samples, including exact reset hints;
its former ten differences are resolved. See
[full-directory provenance](../../../testdata/tsdb/tsdb/README.md).

Tests use bitwise float comparisons, including signed zero, infinities and NaN
payloads. Malformed checksum-protected structures are also rebuilt with valid
checksums so semantic validation is exercised. Regeneration of the new Go
fixture sets was byte-identical across two independent runs.

## Deliberate differences and remaining coverage

- Queries use half-open ranges and consuming `seek`; Go iterators retain a
  current sample. Tests assert the Rust contract. Other intentional API
  adaptations are listed in [semantic differences](reviews/semantic-differences.md#intentional-api-adaptations).
- Histogram query hints are conservative when predecessor continuity is lost.
  WAL/WBL tail normalization and OOO composite hints match their histogram
  replay oracles. Shared block/head chains now match the source-merge oracle.
  The semantic fixture adds 32 exact Go oracle samples for WAL/WBL interleaving,
  counter/gauge hints, both histogram types and scalar stale-marker projection.
  Unit regressions cover source changes, duplicate replacement, seek, tombstones
  and persisted predecessor types for all six encodings.
- Rust regex syntax does not implement every Go RE2 extension. Selector parsing
  is supported; PromQL evaluation is excluded.
- Fixed block/head priorities are removed. The [source-merge oracle](../../../testdata/tsdb/source-merge/README.md)
  checks native/projected output and hints through both Go-style heaps. Larger
  block sets with equal minima now match the [block-order oracle](../../../testdata/tsdb/block-order/README.md):
  5,040 queries over 210 layouts, plus 290 exact sort permutations. Malformed-source
  error precedence remains; [block eligibility](../../../testdata/tsdb/block-eligibility/README.md)
  now matches 147 layouts and 3,216 queries.
- Standalone XOR/XOR2 encoding matches 9,500 exact Go byte snapshots in
  64 cases, including ST/window boundaries and maximum sample counts. Shared
  replay size tracking remains allocation-free. See [encoding provenance](../../../testdata/tsdb/SCALAR-ENCODING.md).
- Append-only histogram encoders match 15,861 Go payload snapshots, all
  decoded fields, 232 rejection positions and all four capacity boundaries.
  Shared replay length/cut/query checks continue to pass. See
  [histogram encoding provenance](../../../testdata/tsdb/HISTOGRAM-ENCODING.md).
- Encoded block chunk queries match 3,480 direct Go cases per backend: exact
  membership, 28,545 payloads with inclusive bounds, and 440 iterator errors.
  Streaming recoding, shared quotas, lazy corruption failures and mapping
  ownership have dedicated checks. See the [chunk-query oracle](../../../testdata/tsdb/BLOCK-CHUNK-QUERY.md).
- Composite sample encoding matches 5,528 exact Go chunks and 130,088 decoded
  tuples from 3,526 streams, including layout growth, reset headers, size cuts,
  all type/ST transitions and errors on invalid input. Encoded head queries use
  this adapter with physical grouping and failure atomicity. See [encoding provenance](../../../testdata/tsdb/SAMPLE-CHUNKS.md).
- Storage series encoding matches 7,428 Go cases, 44,110 exact chunks, 343,092
  decoded samples and 36 atomic failures. Both float defaults, 120-sample cuts,
  histogram recoding/count restarts and ST transitions compare directly. See
  [series encoding provenance](../../../testdata/tsdb/SERIES-CHUNKS.md).
- Scored metadata search/ranking now matches 4,032 direct Go cases. Secondary-querier
  warning policies remain unimplemented; merged encoded Store/Tsdb queries now
  have a separate direct oracle.
  The [API audit](reader-api-parity.md) also tracks low-level reader adapters,
  selection hints, metadata and exemplars. Sample selection and metadata
  discovery share Go's explicit-empty postings shortcuts.
- Per-selection ranges preserve original source windows in 12,672 Go cases
  per backend, including full sample fields and consuming seeks. Arbitrary
  duplicate choices are validated against independently queried eligible
  sources. See [range provenance](../../../testdata/tsdb/SELECTION-RANGE.md).
- Selection limits match 5,280 direct Go cases. Lazy candidate merging matches
  48 metadata-error cases, including errors beyond a limited prefix. Matcher
  postings remain materialized. See [selection hints](selection-hints.md).
- All 59 formerly omitted empty-iterator block series and all 118 formerly
  omitted histogram tail-series occurrences now match Go. The 357-case presence
  oracle compares exactly without exceptions; chunk errors remain lazy.
  See [presence provenance](../../../testdata/tsdb/PRESENCE.md). Untrimmed scalar and histogram
  tails now work. See the [in-order histogram oracle](../../../testdata/tsdb/histogram-replay/README.md)
  and [OOO histogram oracle](../../../testdata/tsdb/ooo-histogram/README.md).
- The [819-case OOO oracle](../../../testdata/tsdb/ooo-replay/README.md) matches full
  series presence, timestamps and scalar values across seven chunk caps, with no
  exceptions. It verifies marker retention, startup tombstone GC, range-dependent
  duplicate choices and consuming seeks. Query memory reuse after completion or
  allocation failure, and cancellation/fusing, have dedicated unit tests.
- Writer append/recode/pool behavior, live append-ID isolation, file-writing
  WAL repair, compaction and retention require APIs outside this reader's
  present scope. The [repair oracle](../../../testdata/tsdb/wal-repair/README.md)
  covers Go's post-repair head without writes.
- Linux has been run locally. Pinned Windows/macOS CI is configured; local
  results do not establish those OS results. These finite malformed-input tests
  are not exhaustive fuzzing or measured coverage percentages.

## Go DBReadOnly coverage

The separate `ReadOnlyDb` mode matches 4,284 direct Go sample/chunk query cases
per backend, including 39,301 exact encoded chunks, 431,874 complete samples,
1,068 selection-error cases through each query API and 36 iterator errors.
Another 48 cases cover query-dependent WAL errors and head-file headers; five
cases check `LastBlockID`. Rust tests retain a cached handle across high-to-low
queries and verify unchanged input bytes and that opening takes no directory lock.
See the [fixture and remaining parity gaps](../../../testdata/tsdb/READ-ONLY.md).
The [read-only layout oracle](../../../testdata/tsdb/READ-ONLY-LAYOUTS.md) adds 449
layouts, 16,164 sample/chunk queries, 6,925 direct block calls, 38,476 scalar/ST
tuples, 82,140 seeks and 13,676 exact chunks per backend. Both label discovery
and scored search compare 46,476 calls. The cases exposed legacy-v2 discovery
and direct segment-header validation differences, now fixed.

## Persisted-head recovery coverage

Both Go DB entry points now have 2,916 direct recovery queries per Rust backend.
The framing corpus contributes 2,784 queries over 464 configurations; damaged
real head chunks add 132 queries covering all six codecs. Together they compare
23,780 complete scalar/histogram samples and 6,074 exact encoded chunks, with
240 expected header/gap failures. Tests verify unchanged files, discarded-file
diagnostics, WBL markers, cancellation/deadlines, resource limits and workspace
accounting after recovery. A truncated 32 MiB claim recovers with a 32 KiB head
workspace allowance. See the [recovery oracle](../../../testdata/tsdb/HEAD-RECOVERY.md).

## Block-opening coverage

Both constructors match 593 direct Go opening cases, including 574 expected
errors, 19 exact cached sizes and 19 indexed chunk lookups. Error classes cover
metadata, file access, segment/index framing and tombstone CRC/version order.
Resource cleanup and unchanged data are checked; payload failures stay lazy.
See the [opening oracle](../../../testdata/tsdb/BLOCK-OPEN.md).

## Reversed block tombstones

The [tombstone oracle](../../../testdata/tsdb/tombstone-order/README.md) compares
117,748 decoder cases and 13,728 sample/chunk queries per backend. Its 858
blocks cover all six codecs, 145,896 complete samples, 849,312 consuming seeks
and 69,270 exact chunks. Go's malformed interval insertion, clipping and distinct
Next/Seek behavior are preserved. Resource tests verify workspace accounting,
release, cancellation, output quotas and fused errors.

## Reversed WAL tombstones

The [WAL tombstone oracle](../../../testdata/tsdb/wal-tombstones/README.md) replays
1,584 Go-written WAL, checkpoint, block and WBL layouts through `tsdb.Open` in
classic and modern modes and through `OpenDBReadOnly`. Per backend it compares
16,426 retained tombstone groups, 47,520 queries, 1,217,061 complete samples,
5,805,972 consuming seeks and 376,242 exact chunks. Reverting startup
truncation to retain-by-end, or disabling the ordered head query path, fails
the corpus. Head unit tests cover workspace accounting, release and
cancellation for noncanonical intervals.

## Merged seeks with malformed tombstones

The [merge-seek oracle](../../../testdata/tsdb/merge-seek/README.md) compares
1,474 Go cases and 47,168 queries per backend through `Store`, `ReadOnlyDb`
and `Tsdb`, with 5,501,592 consuming seeks mixed with `Next`. Go seeks
positioned sources with `Seek` alone; Rust block cursors previously ran
`Next` first. Reverting the fix fails 264 checks in 93 cases.

The [merge-errors oracle](../../../testdata/tsdb/merge-errors/README.md) adds
12,012 Go queries: heads positioned before reversed gaps under every DB
policy and in `MergeQuerier` trees, and corrupt block and persisted head
chunks. Go seeks read every chunk before the target; Rust skipped them and
returned samples where Go failed. Joined chunk-merge error classes match Go's
order. Rust stays strict where Go drops decode errors of non-final chunks.

## Validation

Cost sampling matches 41,076 direct Go cases per backend: 17,136 unsupported
windows, 23,940 accepted queries, 851,967 exact chunks and 192 iterator failures.
The oracle probes exact block/head/OOO boundaries and selection-range overrides.
Public tests cover empty/reversed ranges, discovery, sample seek, shared quotas,
cancellation and lazy I/O errors. See [the fixture](../../../testdata/tsdb/COST-SAMPLING.md).

At the tombstone-order milestone the suite contained 305 library unit tests (up
from 54 before that expansion), with 490 default and 548 all-feature tests passing
on Linux Rust 1.99.1; later milestones are not recounted here.
One ignored test is a subprocess entry point invoked by the locking tests.
The tombstone-order milestone passes 354 selected release tests (305 units and
49 integrations), strict all-target Clippy in both feature modes, strict rustdoc and
formatting. See the validation record.
The earlier block-opening milestone passed 348 selected release tests; its
record remains unchanged.
The earlier read-only layout milestone passed 327 selected release tests; its
record remains unchanged.
The earlier recovery milestone passed 349 selected release tests; its
record remains unchanged.
The earlier read-only milestone passed 327 selected release tests; its
historical record remains unchanged.
The label-hint change passes all 303 release unit tests and 28 targeted release
integrations covering discovery, both label-limit modes, scored search, head
indexes/discovery, Store and TSDB queries. The prior metadata milestone passed
66 release integrations; the merged-query milestone passed 70.
These Linux checks use the CI-pinned Rust 1.99.1; hosted macOS/Windows jobs
remain unverified locally.
These counts are not coverage percentages.

Run `cargo test --locked` and `cargo test --locked --all-features`, release unit
tests, strict Clippy for all targets in both feature modes, strict rustdoc and
`cargo fmt --check`. The current execution summary is recorded in
[WAL documentation](wal.md) and the Agent Wiki. Benchmark smoke runs use the
actual pinned bwplotka benchfmt suite; see benchmarks.
