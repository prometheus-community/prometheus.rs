# Series-presence oracle

`presence.json` records actual Go `Select` output for 357 cases: 51 time ranges
across a block, a one-block Store equivalent, and five reopened databases
(`legacy`, `st`, `discovery`, `checkpoint`, `semantic`). It preserves complete
label sets and sample timestamps, including series with empty iterators.

Block selection follows chunk metadata: overlapping chunks remain selected
unless tombstones cover their entire inclusive bounds. No sample probe is
needed. Rust now follows this rule for blocks and persisted head chunks, and
skips wholly deleted chunks before decoding. The separate matcher oracle's
59 formerly omitted block series are compared exactly, without normalization.
Missing/corrupt payload and zero chunk-budget regressions check that selection
succeeds and payload errors appear during sample iteration.

## Reconstructed tails

All 357 cases now compare exact series membership and timestamps through both
buffered and mmap readers, without exceptions. Histogram in-order chunk
reconstruction resolved the former 118 missing empty-series occurrences across
30 cases: eight each in legacy/ST and 102 in the semantic fixture. Scalar OOO
reconstruction previously resolved 38 discovery-series omissions.

The [scalar WAL oracle](scalar-replay/README.md) and
[histogram WAL oracle](histogram-replay/README.md) independently check chunk cuts,
values and untrimmed queries. The [OOO oracle](ooo-replay/README.md) exercises
seven caps, markers, type changes, tombstone GC, range-dependent duplicate
values and consuming seeks. The [OOO histogram oracle](ooo-histogram/README.md)
adds exact full-field queries and seeks. Broader source-merge semantics remain
required for full parity; this finite presence corpus does not prove them.

Sample values and histogram fields remain covered by the separate full-directory
oracles; this corpus focuses on series presence and timestamp sequences.

## Reproduction

Run from Prometheus commit `bd517f6636ce1b6263dada9dfecb3fe92c84d96f` with Go 1.26.10:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-presence-fixtures.go /absolute/path/to/prometheus.rs /tmp/presence.json
```

The generator reopens private copies, uses the fixture replay settings and calls
actual queriers. Rust half-open ranges map to inclusive Go ends. An empty Rust
matcher list maps to Go's explicit all-postings matcher. Strings are copied
before mapped readers close. Two generations compared byte-for-byte on
2026-11-10. No Go installation is needed for normal Rust tests.
