# Combined head index label discovery

This oracle calls `NewHeadAndOOOIndexReader.LabelValues`, its inherited
`SortedLabelValues`, and `LabelNames` directly at Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` using Go 1.26.10.

The 62 configurations include the existing 59 combined-reader configurations
and three official-WAL/WBL inputs: in-order only, OOO only, and disjoint in-order
and OOO bounds. The latter has in-order samples at 100 and 200 and OOO samples at
-200 and -100. It includes explicit empty values, missing labels and Unicode.

The 934 nonempty half-open windows include each available head bound and the
timestamp immediately before it, disjoint windows, and gaps between sources.
Eighteen matcher sets and limits 0/1/2 with `LimitSmallest` produce 50,436
discovery cases and 358,344 value lookups per backend. Each lookup compares both
Go value APIs; all cases also compare label names. There are 2,790 differences
between the combined and inherited value results.

Go's combined `LabelValues` gates on the bounding interval spanning in-order and
OOO data, including gaps. It then considers all retained series. The independent
in-order chunk minimum does not affect discovery; this oracle sets it to MaxInt64.
The inherited `SortedLabelValues` calls the embedded in-order reader's method,
and `LabelNames` also retains in-order gating. They can return no values/names
where the combined lookup succeeds. Neither gate filters individual samples or
tombstones. The Rust API exposes this distinction through `combined_label_values`
and `combined_label_values_with_matchers` on `HeadIndexReader`; its existing
`label_values` and `label_names` retain in-order behavior.

Expected values are direct Go outputs, sorted deterministically before recording.
Sorting does not change the requested smallest-value subset. No expected results
are derived from Rust or from other fixture results. Nil slices normalize to empty
arrays. Buffered and mmap tests consume the same compressed JSONL without Go.
Rust checks additionally cover empty/reversed windows and the default full range.

Before implementation, the existing in-order value path failed on the
`tsdb/discovery` configuration at `[100,101)`: it returned no values for the
reserved empty label name while Go's combined reader returned the empty value.

Regenerate from the pinned Prometheus checkout into a new directory:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-head-discovery-fixtures.go \
  /path/to/prometheus.rs /tmp/head-discovery-generated
zstd -19 /tmp/head-discovery-generated/expected.jsonl \
  -o /tmp/head-discovery-generated/expected.jsonl.zst
```

Two independent generations produce identical JSONL and custom WAL/WBL bytes.
`provenance.json` records hashes of the generator, configuration inputs, reused
data, new inputs, this document and the compressed output, plus the uncompressed
output hash. These immutable snapshots do not establish live GC/isolation or
query-time encoded head adapter parity.
