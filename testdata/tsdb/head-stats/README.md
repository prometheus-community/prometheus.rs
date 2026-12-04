# Head statistics oracle

`expected.jsonl.zst` contains direct `Head.Stats`, `PostingsCardinalityStats`,
`MinTime`, `MaxTime`, `MinOOOTime`, `MaxOOOTime`, `Meta`, `NumStaleSeries`,
`NumNativeHistogramSeries`, `NumNativeHistogramBuckets`, `Tombstones().Total()`,
`DB.StartTime` and `Block.GetSymbolTableSize` results from Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, using Go 1.26.11.

The 63 configurations reuse the replay, TSDB, mixed-head, source-merge and
head-index inputs and add two official `wlog`/`record.Encoder` inputs:

- `cardinality`: 61 retained series in equal-count groups, 20 single-series
  metrics, 254/255/256-byte label names and 300-byte values (the stringlabels
  size prefix grows from one to four bytes at 255), Unicode, indexed empty
  values, a series without samples and a fully deleted series.
- `states`: float and histogram staleness, float/integer/custom-bucket
  histograms, float stale markers converted after histograms, type changes,
  WBL samples, merged and truncated tombstones, an unknown-reference tombstone
  and a deleted then recreated series.

44 configurations open a default `tsdb.DB` (the head-index option matrix). 19
build the head that `DBReadOnly.loadDataAsQueryable` builds for a query
reaching the last block: `DefaultHeadOptions`, `NewHead` and
`Init(lastBlock.MaxTime)`. Go DBReadOnly exposes no head or start time, so
`ReadOnlyDb::head_reader` is a Rust view of that internal head.

Each configuration runs 35 statistics cases: labels `__name__`, `job`,
`instance`, `""` and `absent` with limits 0, 1, 2, 3, 5, 10 and 10,000. Go
selects ties by randomized map iteration and sorts them unstably. The generator
calls each case three times with alternating cache keys and checks every Go
result against the complete list: identical count sequence and valid names.
It then records the canonical result, count descending and name ascending,
which Rust returns. 1,292 lists split a group of equal counts at the limit.

Empty-head sentinels are recorded raw (`MinTime = MaxInt64`, `MaxTime =
MinInt64`); Rust maps them to `None`.

`NumNativeHistogramBuckets` is recorded but not exposed by Rust. Go's gauge
adds `len(new buckets) - len(previous buckets)` per in-order WAL append, using
the new histogram before it is recoded and the previous one after. Recoding
makes the gauge drift: `histogram-replay` underflows to values such as
`2^64 - 1112`. The value is not derivable from the replayed head.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-head-stats-fixtures.go /absolute/path/to/prometheus.rs /tmp/head-stats-output
zstd -19 /tmp/head-stats-output/expected.jsonl -o /tmp/head-stats-output/expected.jsonl.zst
```

Two independent generations produce identical JSONL and custom WAL/WBL inputs.
`provenance.json` records their hashes and every reused input file. Tests
compare buffered and mmap readers and need no Go installation. The oracle does
not cover live appends, chunk snapshots (see the
[chunk-snapshot oracle](../chunk-snapshot/README.md)), Go's 30-second statistics cache or
`RangeHead` bounds, which only echo their constructor arguments.
