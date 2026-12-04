# Combined head metadata and raw iterable oracle

`head-combined.jsonl.zst` contains direct `NewHeadAndOOOIndexReader.Series` and
`NewHeadAndOOOChunkReader.ChunkOrIterable` results from Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, using Go 1.26.10.

The generator opens private copies of existing replay inputs. Its 59 settings
include all scalar, histogram and OOO replay settings; eight full-directory
families; alias, empty and zero-reference inputs; and all twelve mixed-head
settings. Seven half-open source windows are combined with three independent
in-order minima: the default clamped minimum, `i64::MIN`, and the window end.
The generator supplies zero for the live OOO garbage-collection reference.

Per Rust backend, the oracle checks:

- 15,792 series metadata reads and their labels.
- 242,605 group results: 235,144 single chunks and 7,461 composites.
- Exact packed references and inclusive group bounds, including open newest chunks.
- Exact encoding, sample count and bytes for each single-chunk result.
- 2,855,450 full sample tuples across native and projected histogram reads.
- 4,366,890 consuming-equivalent seeks, including repeated/decreasing targets.

Both Go copy variants are called. Single chunks must have identical bytes;
their returned maximum is the actual physical maximum. A composite returns its
metadata maximum. The 264,556 point and 58,535 payload pool entries are interned
direct Go results; expected groups and samples are not derived by reproducing
Go's grouping or merge algorithm.

These are raw reader results. Source windows select whole physical chunks,
and tombstones do not filter the returned groups or samples. Independently
lowering the in-order minimum can expose a persisted prefix before the head
minimum. Active OOO chunks contribute all their encoded runs when the active
chunk overlaps; multiple runs can share one packed reference. Group handles
retain the distinction that a raw reference alone cannot express.

`tests/head_combined.rs` compares buffered and mmap readers exactly. Only nil
Go slices normalize to empty arrays. It checks fused consuming iterators,
missing references, reversed/empty Rust windows, and sample iteration after
the metadata collection has been dropped. Rust still borrows the head snapshot.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-head-combined-fixtures.go /absolute/path/to/prometheus.rs /tmp/head-combined.jsonl
zstd -19 /tmp/head-combined.jsonl -o /tmp/head-combined.jsonl.zst
```

Two independent generations are byte-identical. The provenance file records
input, generator and output hashes. Normal Rust tests do not require Go.
This oracle does not establish clipping, tombstone-filtered encoded queries,
cross-block encoded merging, live-head isolation, or OOO label-discovery overrides.
