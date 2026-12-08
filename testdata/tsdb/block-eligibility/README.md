# Default database block eligibility and recovery

Generated with `tools/generate-block-eligibility-fixtures.go` against Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` and Go 1.26.10. The generator copies
the official [block-order inputs](../block-order/README.md) into private
per-case directories. It changes metadata and applies specified damage, then
records `DB.Blocks()` and `DB.Querier` results directly. Go repairs/deletes files
only in those private copies; Rust tests require their original input bytes to
remain unchanged after successful and failed opening.

## Cases and oracle

The 147 layouts include 2/12/13/16/32 blocks, equal/repeated minima and maxima,
deletable flags, replacement parents, chains, cycles, self-parent links, missing
parents and duplicate parents. Compaction sources and failed flags are tested
separately: neither alone excludes a block. A loadable child marked deletable
still replaces its parents. A corrupt child cannot replace any parent.

Damage covers invalid/missing indexes, metadata, tombstones and chunk headers,
missing chunk directories, unsupported metadata versions, and legacy metadata
version 2 with a falsely v1 index header. Go's startup repair treats the legacy
index as v2 and metadata as v1. Rust interprets these versions without writing.
An unreadable legacy repair input fails even when a healthy child replaces it.
The segment-padding case confirms that Go ignores the three reserved bytes.

Thirteen cases fail opening. Their oracle records the complete set of block IDs
reported by Go, sorted because Go's error-map traversal order is unspecified.
The other 134 cases produce 3,216 queries, 3,300 returned series, 9,280 exact
scalar/ST/time tuples and 19,800 consuming-equivalent seek steps. Six cases
include an official Go WAL with samples at 125, 150 and 200. They show how
excluding a high-maximum obsolete block changes the retained head cutoff.

`tests/block_eligibility.rs` checks Tsdb on both buffered and mmap backends.
Store checks the 3,072 block-only queries. Healthy inputs also check explicit
`Store::from_blocks` with reversed caller order. Comparisons cover block IDs and
order, opening success/failure IDs, labels, sample bits, ST, seeks, diagnostics
and unchanged input bytes. All ordinary queries come directly from Go. Only
unordered error IDs are sorted; no sample or membership exceptions are allowed.

The baseline retained deletable block 1 in `layout-2-0-1`: Rust returned block IDs
`[1,2]`, while Go returned `[2]`. Later probes exposed legacy-v2 recovery and the
need to validate a child's segment headers before using its parent ancestry.

## Implementation boundary

Directory discovery reads each metadata file once. Unreadable/invalid metadata
is skipped and recorded in `Store::open_warnings()`. Corrupt indexes, tombstones
or segment headers are tolerated only when a successfully loaded child names
the block as a parent; otherwise `ErrorKind::CorruptedBlocks` retains the failures.
Warnings and failures use deterministic directory order in Rust.

All loadable blocks participate in the descending-maximum Go sort. Deletable
blocks and all recorded parents are then excluded before the ascending-minimum
sort. Hash sets avoid quadratic ancestry lookups. No files are deleted and no
retention policy is imposed. `Tsdb` derives replay cutoffs from that retained
store. All block constructors now validate segment headers before index and
tombstones, so database discovery needs no duplicate pass. The separate
[opening oracle](../BLOCK-OPEN.md) checks error classes and ordering. Payload
checks remain lazy.

These are default writable-Go-DB selection semantics exposed by an immutable
Rust reader. Go's separate `DBReadOnly` has different filtering and ordering;
this corpus does not establish that API. Custom retention callbacks, broader
metadata JSON/ULID normalization, simultaneous malformed-component error
precedence and platform execution remain separate work.

## Reproduction

Run twice from the pinned Prometheus checkout with Go 1.26.10:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-block-eligibility-fixtures.go \
  /tmp/block-eligibility /absolute/path/to/prometheus.rs/testdata/tsdb/block-order/blocks
zstd -19 /tmp/block-eligibility/expected.json -o expected.json.zst
```

Both generations produce identical raw JSON and WAL bytes. The checked-in
compressed JSON decodes to that output. `provenance.json` records generator,
shared template, WAL and oracle hashes. Normal Rust tests do not invoke Go.
