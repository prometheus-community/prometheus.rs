# Incremental cost-sampling queries

The `--cost-sampling` mode of `tools/generate-merged-chunk-fixtures.go` calls
the real `DB.CostSamplingQueryable` at Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, using Go 1.26.10. It checks both
sample and chunk constructors against `storage.ErrCostSamplingUnsupported` and
exports the accepted chunk queries. It copies inputs before opening them.

65 configurations cover empty heads, aliases, deletions, scalar/histogram replay,
all six encodings, persisted blocks, in-order/OOO heads and mixed sources. They
reuse the merged-query corpus, excluding its block-only `Store` configurations.
In addition to seven fixed windows, each configuration probes immediately
before, at and across its block and head/OOO time boundaries. Three selection
windows, trimmed/untrimmed output, regex matching, shards, series-only hints and
limits exercise the accepted native reader. Selection overrides cannot change
the original source layout used by the gate.

Each buffered/mapped backend checks 41,076 queries: 17,136 unsupported windows
and 23,940 accepted queries. Accepted queries yield 33,004 series, 851,967 exact
chunks, 4,585,545 header-counted samples and 192 iterator failures. Tests compare
all labels/order, bounds, tags, counts and payload bytes, including empty results
and failures at their original positions. Accepted windows can coexist with OOO
data elsewhere in the same database.

Rust exposes one `CostSamplingQueryable::querier` for both sample and chunk
iteration, consistent with the existing `TsdbQuerier` API. It borrows the
immutable database and accepts zero sources or one native source. Multiple
readers and overlapping OOO data return `ErrorKind::CostSamplingUnsupported` before
selection. Empty half-open ranges remain empty; reversed ranges are invalid.
Separate public tests check discovery, consuming sample seek, shared sample/chunk
quotas, independent cancellation scopes and lazy I/O errors after fault injection.

The existing single-source chunk iterator bypasses compaction and read-ahead.
Sampling does not invoke a merged/OOO encoder over a whole window. Source indexes
and head metadata may still be materialized as in ordinary queries; this is an
encoding/reader capability, not a constant-memory estimator implementation.

Go's mutable layout changes and injected reader open/close factories have no
counterpart in this immutable Rust snapshot. Database opening errors occur at
`Tsdb::open`; payload errors remain lazy and retain their original variants.
Rust borrowing retains the selected backend, and RAII releases query resources.
No live mutation or fallible public `Close` interface is added.

Run from the pinned Go checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-merged-chunk-fixtures.go /path/to/prometheus.rs /tmp/cost-sampling.jsonl --cost-sampling
zstd -q /tmp/cost-sampling.jsonl -o /tmp/cost-sampling.jsonl.zst
```

Two independent runs produce identical 19,221,298-byte JSONL files. The
compressed fixture decompresses identically. Default generator mode still
reproduces the existing merged-query fixture byte for byte.
`cost-sampling-provenance.json` records inputs, tooling and decompressed hashes.
