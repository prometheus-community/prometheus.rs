# Go selection-limit oracle

`select-limits.json` contains 5,280 direct Go `Querier.Select` cases from
Prometheus commit `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`: eleven source
configurations, ten ranges, four matcher sets, three shard settings and limits
0/1/3/100. Tests compare full ordered label sets and sample timestamps, including
empty iterators, through buffered and mmap access without normalization.

Sources include index versions 1–3, one-block stores, duplicate blocks, mixed
v1/v2 blocks, the three-block overlap fixture, a database with one block and an
empty head, and replayed discovery/ST/checkpoint databases. Ranges cover empty
sources, full data, sparse samples and head/block boundaries. Matcher sets
cover all series, missing/explicit-empty labels and metric-name regexes.
Head sharding is explicitly enabled in the Go options.

The oracle preserves Go's single-source shortcut: block and head-only queries
ignore the optional limit. Merged queries truncate after sharding and label
deduplication. Empty participating sources count toward enabling the limit.
Rust tests separately verify shared quota exhaustion, fused cancellation,
duplicate-source preservation, zero chunk-read budgets, and empty-head
participation at the block-end boundary. A replay unit verifies that an mmap
marker clears active samples without shrinking global OOO bounds.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-select-limit-fixtures.go /absolute/path/to/prometheus.rs /tmp/select-limits.json
```

The generator reopens private database copies and clones returned label strings
before closing readers. Two complete generations were byte-identical on
2026-11-10. `select-limits-provenance.json` records generator/output digests.
Normal Rust tests require no Go installation.

These cases test valid metadata. The separate [lazy-selection oracle](LAZY-SELECTION.md)
checks 48 first/later metadata-error cases and prefix truncation. Candidate
metadata is now lazy; matcher postings remain materialized.
