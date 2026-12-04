# Label-hint modes

`label-hints.json.zst` contains 14,300 direct Go query cases covering both
`LimitSmallest` settings and limits 0, 1, 2, 3 and 100. Eleven sources include
block indexes v1/v2/v3, merged blocks, three reopened databases and explicit
in-order/combined head index readers. Ten windows and thirteen matcher
combinations cover missing/empty labels, requested-label predicates, cross-label
intersections, empty sources and in-order/OOO discovery gates.

Each buffered/mmap run checks 14,300 exact name results and 100,100 value results:
99,818 exact outputs and 282 arbitrary-subset contracts. All results must have
the Go count, be sorted and unique. The 282 cases use the full, directly queried
Go value set as their membership oracle. They occur only when a binding
arbitrary limit meets v1 map iteration or head insertion order without
cross-label predicates. Go does not guarantee a particular subset for those
calls; the fixture deliberately records the contract instead of a random choice.
The generator validates the same contract on its actual bounded Go output.

For cross-label predicates, first matching postings references determine the
subset. Those outputs compare exactly, including merged sources. 362 exact
value outputs differ between smallest and arbitrary modes. Names always select
the smallest values. Direct head-index names have no hints argument in Go;
the fixture applies the same sorted prefix used by Go's querier wrapper.

`generate-label-hints-fixtures.go` calls actual `NewBlockQuerier`,
`NewMergeQuerier`, `DB.Querier`, range-head indexes and combined head indexes.
It checks Prometheus commit `bd517f6636ce1b6263dada9dfecb3fe92c84d96f` and
Go 1.26.10. Database reopening only changes private temporary copies. Returned
strings are cloned before mapped Go readers close. Inputs are the existing
query, index-version, store-merge and TSDB discovery/ST/semantic fixtures.

Run from the pinned Prometheus checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-label-hints-fixtures.go /path/to/prometheus.rs /tmp/label-hints.json
zstd -q /tmp/label-hints.json -o /tmp/label-hints.json.zst
```

Two independent runs produce identical normalized JSON (7,101,521 bytes).
The provenance file records decompressed, local source/input and Go reference
hashes. Normal Rust tests need no Go toolchain. Query calls run with zero
series/sample/chunk-read quotas. The direct head-index APIs have no query
budget argument. Separate unit tests verify bounded source/global retention,
source failure cleanup and cancellation. Broader malformed-source error ordering
and randomized/platform coverage remain on the reader plan.
