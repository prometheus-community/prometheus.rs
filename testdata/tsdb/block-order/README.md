# Go block ordering and duplicate query values

`tools/generate-block-order-fixtures.go` pins Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` and Go 1.26.10. The latter matters:
Go's unstable sort determines the permutation of blocks with equal timestamps.
That permutation feeds both query heaps and can change duplicate sample values.

The default Go database opening path sorts twice. `deletableBlocks` orders loaded
blocks by maximum time descending even when no block expires. `reloadBlocks`
then sorts retained blocks by minimum time ascending. The first pass starts from the
ULID-sorted directory enumeration; the second uses its retained output. Both
use Go's `slices.SortFunc`. Rust now
reproduces both permutations, using an allocation-free safe Rust adaptation of
that algorithm in `src/block_order.rs`.

The baseline stable minimum-time sort disagreed for a 13-block descending-group
case: at timestamp 110 it chose value 13,110 where Go chose 12,110. Adding only
Go's minimum-time permutation still failed the two-block equal-minimum case
with unequal maxima: Rust chose 2,100 at timestamp 100, Go chose 1,100. The
complete implementation resolves both differences.

## Independent evidence

- `sort.json.zst`: 290 direct `slices.SortFunc` permutations over 248,720 elements.
  Ten patterns cover equal keys, ascending/descending repeated groups, sawtooth,
  deterministic random duplicates, organ-pipe, alternating keys, distinct sorted
  and reverse-sorted input, and mostly sorted input. Twenty-nine lengths include
  insertion/ninther thresholds and sizes through 16,384.
- `blocks/`: 64 official Go-written blocks with three scalar samples per retained
  series. Three labels have unequal membership across blocks, and each source
  has distinct values and start timestamps. Each test copies the required block
  subset into a private directory and changes only metadata time bounds as
  specified by the case. All samples remain within those declared bounds.
- `expected.json.zst`: 210 database layouts, combining 1/2/12/13/16/32/64 blocks,
  ten minimum-time patterns and three maximum-time patterns. Expectations come
  from `DB.Blocks()` and `DB.Querier`, not from a reconstructed sorting or merging
  algorithm. Four query windows, default/full selection windows and three
  matchers yield 5,040 queries, 7,542 returned series instances, 21,366 sample
  tuples and 45,252 consuming-equivalent seek steps per API/backend. Store and
  Tsdb both compare against these Go results. Repeated/decreasing seeks and
  source-window filtering exercise order after selection.

Comparisons are exact: block IDs, series presence/labels, timestamps, start
stamps and scalar values. There are no allowed alternatives. Separate source
merge fixtures cover histogram fields and reset hints. No Go runtime is needed
for Rust tests.

Two independent generations of all 194 input/raw-output files are byte-identical.
Both compressed outputs decompress to those raw files. `provenance.json` records
all input/output/generator hashes and the installed Go sort source hashes.

```sh
# Run in the pinned Prometheus checkout with Go 1.26.10.
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-block-order-fixtures.go /tmp/block-order
zstd -19 /tmp/block-order/expected.json -o expected.json.zst
zstd -19 /tmp/block-order/sort.json -o sort.json.zst
```

The Go-derived sort retains its copyright notice and BSD-3-Clause license in
`LICENSE-Go`. The crate's other code remains Apache-2.0. This is compatibility
with the pinned default database ordering, not a public guarantee of Go's future
tie-breaking. The [eligibility oracle](../block-eligibility/README.md) now covers
obsolete/compacted block filtering and recoverable parent corruption. Custom Go
retention callbacks, broader malformed-source error ordering and cross-platform
execution need separate work.
