# Head index oracle

`expected.jsonl.zst` contains direct `Head.Index()` and `RangeHead.Index()`
results from Prometheus `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, using Go
1.26.10. The generator opens private copies of the existing replay, TSDB,
mixed-head and source-merge fixtures. Six additional inputs use official WAL
writers to exercise aliases, full deletion, empty heads and zero references.

The 48 configurations contain 543 retained series instances, 1,717 postings
operations, 288 index windows, 56,190 in-order chunk metadata entries and 4,608
matcher discovery cases. Buffered and mmap tests compare all results exactly.
Postings checks include symbols, numerical ordering, label sorting, duplicates,
unknown references, predicate/multi-value unions, three shards, label names for
supplied references, and six consuming seeks. Discovery compares names and
values with and without smallest-value limits.

Series identities are canonical replay IDs, independent of label order. Same-label
aliases retain the first canonical ID; full deletion followed by recreation uses
the new ID. A zero-valued WAL series reference requests an automatically assigned
ID. Earlier explicit series and tombstone references advance that allocator.
The fixtures cover indexed empty values, missing labels, Unicode, OOO-only
series, and a series ID whose packed chunk reference has its high bit set.

Chunk metadata contains in-order chunks only. Selection uses actual bounds,
while the newest in-memory chunk advertises `i64::MAX` as its upper bound.
Postings and symbols ignore the reader window; label discovery only tests
overlap with the global in-order head. It does not filter individual series
by their sample times. The six windows include full and disjoint ranges.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-head-index-fixtures.go /absolute/path/to/prometheus.rs /tmp/head-index-output
zstd -19 /tmp/head-index-output/expected.jsonl -o /tmp/head-index-output/expected.jsonl.zst
```

Two independent generations produce identical JSONL and custom WAL/WBL inputs.
`provenance.json` records their hashes and every reused input file. Tests require
no Go installation. The oracle does not establish public OOO/composite indexes,
chunk-reference resolution, query-time clipping or merged encoded query parity.
Broader startup-GC chunk-ID cases remain to be checked.
