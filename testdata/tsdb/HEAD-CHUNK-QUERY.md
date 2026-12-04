# Encoded head chunk-query oracle

`head-chunk-query.jsonl.zst` contains direct results from Go's
`NewBlockChunkQuerier`, with the official combined head index and chunk reader.
The generator pins Prometheus `bd517f6636ce1b6263dada9dfecb3fe92c84d96f` and
Go 1.26.10. A small `BlockReader` wrapper only supplies the official combined
readers; Go performs selection, clipping, tombstone filtering and encoding.

The 59 configurations reuse scalar, histogram and OOO replay settings;
full-directory sources; aliases, empty and zero-reference inputs; and twelve
mixed-head settings. Seven original source windows combine with three selection
windows (original, full and `[25,176)`), trimming enabled/disabled and four
selection modes. Modes cover all series, metric-regex matching with `Func="series"`
and limit one, and shards zero/two of three. Go's explicit empty-name/value
matcher selects all series, corresponding to the Rust API's empty matcher list.
Original source bounds remain independent of the selection override.

Per buffered or mmap backend, tests compare:

- 9,912 queries and 31,028 selected series, in exact label order.
- 558,979 chunks containing 3,146,588 samples by their header counts.
- Exact payload bytes, encoding, inclusive bounds and header counts.
- 160 iterator failures at their exact output positions.

The errors come from histogram and OOO histogram replay inputs. No expected
errors or empty series are skipped. The pool has 63,366 direct Go chunk results,
interned without deriving bytes from other fixtures or Rust. Two independent
generations produce identical JSONL. Provenance records generator, input,
documentation and compressed/decompressed hashes.

Unchanged single chunks retain their physical bytes. A trimmed/deleted single
chunk keeps its encoding and obtains bounds from surviving samples. Overlapping
physical groups use Go's composite encoding policy, which can change type/ST
encoding and split payloads. All chunks of one composite are built before Go
returns its first result. The Rust query adapter preserves this failure boundary;
the standalone streaming `SampleChunks` helper alone does not provide it.

Go's chunk querier ignores `Func="series"` and the single-source limit hint.
Disabled trimming still applies tombstones. A newest in-order metadata maximum
can be open, but an unchanged copied physical chunk returns its actual maximum.
Raw combined readers remain separate APIs that do not filter tombstones.

Additional Rust tests cover atomic/shared chunk sample quotas, shared series
quotas, cancellation before/during iteration, memory release after errors,
source size caps, borrowed persisted payloads, lazy malformed-body errors,
empty/reversed ranges and iterators outliving selected handles. A late synthetic
histogram encoding error proves that a composite discards all buffered chunks
while retaining previously returned groups. Cancellation also clears pending
multi-chunk output. Tests require no Go installation.

From the pinned Prometheus checkout, generate into a new file:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-head-chunk-query-fixtures.go \
  /path/to/prometheus.rs /tmp/head-chunk-query.jsonl
zstd -19 /tmp/head-chunk-query.jsonl -o /tmp/head-chunk-query.jsonl.zst
```

These tests cover an immutable reopened head. Live GC/isolation and merged
Store/Tsdb encoded queries remain separate work.
