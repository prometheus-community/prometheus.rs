# Intended semantic differences from Go

Go Prometheus is the reference. This page lists where the crate differs from
it on purpose. Permalinks point to Prometheus
[`bd517f6`](https://github.com/prometheus/prometheus/tree/bd517f6636ce1b6263dada9dfecb3fe92c84d96f). Behavior not listed here is
expected to match Go: a difference is a bug or a gap listed in
[test parity](../test-parity.md).

## Query contracts

- **Ranges are half-open** (`start..end`). Go queriers take inclusive
  `mint, maxt` ([`tsdb/querier.go:165`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L165)).
- **Regex syntax** is Rust `regex`, not Go `regexp`, which Prometheus compiles
  as `^(?s:pattern)$` ([`model/labels/regexp.go:76`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/model/labels/regexp.go#L76)).
  Observed differences, including Unicode-aware `\w`, `\d` and `\s`, are in
  [regex differences](regex-differences.md).
- **Float histogram projection** follows Go's `AtFloatHistogram(nil)`
  ([`tsdb/chunkenc/histogram.go:1020`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/chunkenc/histogram.go#L1020)):
  integer prefix accumulation precedes float schema reduction. Go's non-nil
  reuse-buffer path rounds differently; Rust returns owned values with the nil
  contract. The [projection oracle](../../../../testdata/tsdb/histogram-projection/README.md)
  checks it.
- **Not implemented:** the pinned Go TSDB has no public metric-metadata query
  API, so neither does the crate; low-level WAL decoding keeps those records.

## Intentional API adaptations

Verified on 2026-11-17 against the Rust sources and Prometheus `bd517f6`.
Each is also stated on the named public item.

- **`sortSeries`** (`SelectHints`): no flag; output is always label-sorted.
  Go permits that for `false`, but a Go head-only querier then returns
  creation order ([`tsdb/querier.go:208`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L208)).
- **Hint bounds** (`SelectHints::range`): non-nil Go hints always replace the
  querier bounds, so zero `Start/End` mean `[0,0]` ([`querier.go:213`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L213)). Rust
  `None` keeps the querier range.
- **Inclusive `MaxInt64`** (`SelectHints::range`, `ExemplarQuerier`): half-open
  ranges cannot express it; `end = i64::MAX` is Go `MaxInt64 - 1`.
- **Cancellation** (`QueryOptions::cancellation`): checked during series
  iteration and unfiltered head label discovery, where Go never reads the
  context ([`querier.go:588`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L588), [`index/postings.go:171`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/index/postings.go#L171)). `Index` methods take no
  cancellation; Go v2 `LabelValues` and `PostingsForAllLabelValues` check
  `ctx` while traversing postings offsets ([`index/index.go:1490-1521`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/index/index.go#L1490-L1521)).
- **Sharded postings** (`Index::sharded_postings`): lazy, so matches before a
  bad reference are yielded first; Go returns only `ErrPostings`
  ([`index/index.go:1690`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/index/index.go#L1690)).
- **Shard validation** (`Shard::new`): zero counts and indexes at or above the
  count are errors. Go treats `ShardCount = 0` as unsharded
  ([`querier.go:195`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L195)), selects nothing for a large index, and its index-level
  `ShardedPostings` panics on a zero count.
- **Malformed persisted data** (`Index::series_by_ref`, `Block::chunk`):
  series records reject unsorted or duplicate label names, touching or
  overlapping chunk times and trailing bytes; Go's decoder checks none
  ([`index/index.go:1809`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/index/index.go#L1809)). Chunk reference deltas decode like Go: they may be
  zero or negative and wrap, and Go's writer emits zero deltas for equal
  references ([`index/index.go:449`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/index/index.go#L449)). Postings lists must be sorted and
  reference indexed series. Chunk reads reject offsets inside the 8-byte
  segment header and check the encoding before the CRC; Go checks the CRC
  first ([`chunks/chunks.go:727-733`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/chunks/chunks.go#L727-L733)).
- **Search scores** (`SearchHints`): accepted scores outside finite `[0, 1]`
  fail the call; Go documents the range ([`storage/interface.go:271`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/storage/interface.go#L271)) without
  checking it. Filter call counts are unspecified. Iteration does not observe
  cancellation after collection, like Go's materialized result sets.
- **Empty matcher list** (`Querier::select`, `TsdbQuerier::select`): selects
  every series. Go's [`PostingsForMatchers`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L276) intersects no postings and selects
  none ([`tsdb/querier.go:415`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L415)).
- **Consuming seek** (`Samples::seek`, `MergeSamples::seek`,
  `HeadChunkSamples::seek`): always consumes and returns the first remaining
  sample at or after the target. Go `Seek` does not advance when the current
  sample is already at or after it ([`querier.go:858`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/querier.go#L858)), so a Go caller sees
  that sample again.
- **Corrupt blocks sharing a ULID** (`ErrorKind::CorruptedBlocks`,
  `Store::open_warnings`): one error per corrupt directory. Go's `openBlocks`
  keys corruption errors by metadata ULID
  ([`tsdb/db.go:2230`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/db.go#L2230),
  [`tsdb/db.go:2243`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/tsdb/db.go#L2243)), so a later directory with
  the same ULID replaces the earlier error. The set of corrupted ULIDs is the
  same.
