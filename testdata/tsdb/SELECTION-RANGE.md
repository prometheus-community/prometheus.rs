# Per-selection bounds under fixed source windows

`tools/generate-selection-range-fixtures.go` queries Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` through its real block, merged and
full-directory queriers. Run from that Go checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-selection-range-fixtures.go /path/to/prometheus.rs /tmp/selection-range.json
```

The 12,672 cases cross 11 sources, six original ranges, six selection ranges,
two matcher sets, two shard settings, two limits, ordinary/series-only modes
and trimming enabled/disabled. Ranges include wide, narrow, disjoint and
out-of-data windows. Go uses inclusive ends; the fixture stores Rust half-open
ends. Empty/reversed overrides have separate Rust regressions.

Inputs reuse query/index-v1/index-v3 blocks, single/duplicate/mixed stores,
the three overlapping store-merge blocks, a block-only database with an empty
head, and discovery/ST/checkpoint head directories. Go reopens temporary copies
with four samples per in-order chunk, OOO cap two and ST encoding enabled,
as in the series-only and selection-limit generators. Inputs and the Go
repository remain unchanged.

Each case records complete ordered labels, timestamps, scalar IEEE bits,
histogram schemas, spans, buckets, counts, reset hints and start timestamps.
Six direct consuming seeks additionally check forward/backward targets and
exhaustion. Series-only handles have empty native and projected iterators with
zero sample and chunk-read budgets. Both buffered and mmap readers run the
same corpus.

Go's `storage.ChainedSeriesMerge` explicitly permits an arbitrary source value
at duplicate timestamps. The overlapping store fixture can therefore differ
from Rust's deterministic block precedence. Only differing values from that
fixture can use the exception: labels/timestamps remain exact, and both complete
points must occur in independently queried eligible source samples for the same
labels and hints. Candidate counter hints may become unknown after a source
switch, matching the chained iterator. A pure reset-hint mismatch is rejected.
All other sample comparisons are exact.

Two independent generations are byte-identical. JSON uses one case per line
to limit repeated formatting. `selection-range-provenance.json` hashes the
generator, output and inputs. Focused Rust regressions also verify original
head windows, newest-chunk open metadata, empty/reversed ranges, per-handle
range isolation, cancellation and zero-budget behavior. Broader composite
reset-hint grouping and exhaustive fuzzing remain separate work.
