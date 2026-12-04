# Distinct multi-block merge fixture

`store-merge/` contains three blocks with one common series. They have 18 source
samples across 18 single-sample chunks and all six encodings. Their timestamp
union contains 13 samples, with different scalar/histogram values and start
timestamps at overlapping times. Different sources change the value type at duplicate timestamps, exercising
complete-sample selection.

Official Go index/chunk writers generated the blocks from Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. This is a newer checkout than the
earlier fixtures; no source changes were made to Prometheus during generation.
The generator now records direct `storage.ChainedSeriesMerge` query results in
`expected.json`: eight range queries and 104 six-step consuming seek sequences.
Each result identifies the timestamp and source from the encoded value/count.
Tests compare the complete decoded sample from that source, replacing the old
Rust-derived highest-ULID map. The [larger source-merge oracle](source-merge/README.md)
independently checks all fields and reset hints with multi-sample chunks.

From that pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-store-merge-fixtures.go /tmp/store-merge
diff -r --exclude=provenance.json /absolute/path/to/prometheus.rs/testdata/tsdb/store-merge /tmp/store-merge
```

Tests exercise interleaved and disjoint intervals, conflicting histogram/ST
values, arbitrary forward/backward seek targets, and delayed corruption in a
later source chunk. Input blocks match the original fixture; two generations of the extended
fixture including direct query results compare byte-for-byte.
`store-merge/provenance.json` records generator, input and expected-output hashes.
No Go runtime is needed for normal Cargo tests.
