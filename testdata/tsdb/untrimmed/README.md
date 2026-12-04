# Optional chunk trimming oracle

`expected.json` records 1,008 direct Go queries from Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`: nine sources, fourteen ranges,
trimming enabled/disabled, no sharding/shard zero of two, and limits zero/one.
Each returned series also has six consuming-equivalent seek steps. The source
matrix includes index versions 1–3, multi-chunk blocks, a three-block merge,
block-only databases and persisted heads with scalar OOO replay.

The generated `head/` uses official Go chunk and WAL writers. It copies all
six encodings from the encoding fixture into head chunks, defines their labels
in WAL, adds tombstones and writes overlapping scalar OOO runs into WBL.
Rust and Go replay with OOO cap two. The cutoff source copies this head and
adds the existing query block, setting the startup cutoff to 21. Go queries
use private copies; saved inputs are never opened for writing.

Tests compare complete series membership, timestamp sequences, start
timestamps, value types, scalar value bits and histogram sum bits. Existing
codec fixtures cover the other histogram fields. All seeks compare exact
presence and timestamps. The generator advances Go before `Seek` because
Rust's seek consumes the returned sample.

All iteration and seek tuples now compare exactly. The shared Go-style series
and sample heaps resolved the 32 formerly permitted duplicate-source differences.
The candidate tuples retained in the generated JSON are historical diagnostic
data; the test no longer accepts alternative values. The separate
[source-merge oracle](../source-merge/README.md) checks all histogram fields and
hints across block/block and block/head sources.

The cutoff cases exposed an existing Rust bug: per-sample clipping at the
head replay cutoff dropped prefixes of surviving chunks. Go uses that cutoff
to select retained chunks; it does not add it to the per-sample deletion
intervals. The reader now preserves those prefixes and applies the requested
range and actual tombstones. This correction affects ordinary queries too.

Additional tests cover skipped corrupt excluded chunks, tombstones outside
the query, sample/chunk budgets, terminal memory release, empty ranges,
backward seeks, replay cutoffs and an untrimmed sample at `i64::MAX`.

Reconstructed scalar and histogram WAL/WBL tails now support disabled trimming.
Their separate corpora cover [scalar replay](../scalar-replay/README.md),
[in-order histograms](../histogram-replay/README.md) and
[OOO histograms](../ooo-histogram/README.md). The former unsupported-tail test
has been replaced by exact Go field and seek comparisons in the OOO corpus.

Reproduce from the pinned Prometheus checkout into a fresh output directory:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-untrimmed-fixtures.go /absolute/path/to/prometheus.rs /tmp/untrimmed
```

Two final generations were byte-identical on 2026-11-10, including head files
and expected results. `provenance.json` records all SHA-256 digests. The finite
corpus does not establish exhaustive chunk-boundary or source-merge parity.
