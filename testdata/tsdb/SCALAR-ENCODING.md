# Exact scalar chunk encoding

`tools/generate-scalar-encoding-fixtures.go` invokes the real XOR and XOR2
appenders at Prometheus commit `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`.
Run from that Go checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-scalar-encoding-fixtures.go /path/to/prometheus.rs/testdata/tsdb/scalar-replay/sizes.json /tmp/scalar-encoding.json
```

The 64 cases contain 188,136 input samples and 9,500 exact payload snapshots.
They reuse the independent scalar replay inputs and add timestamp bucket
boundaries, full unsigned timestamp deltas, minimum/maximum timestamps,
exhaustive leading/trailing value-window combinations, start-difference
varbit buckets, delayed first ST changes around index 127, empty chunks and
the maximum 65,535-sample count. Values include ordinary floats, signed zero,
infinities, stale markers and other NaN payloads. The generator also asserts
that Go panics when appending a 65,536th sample.

`tests/scalar_encoding.rs` compares Rust bytes, encoding tags and sample counts
at every recorded prefix. It also decodes complete outputs and checks exact
float bits, timestamps and ST against input values; XOR has no ST field.
Separate regressions verify that decreasing timestamps and excess samples
return errors and stop consuming the caller's iterator. Rust deliberately
rejects decreasing timestamps instead of encoding a malformed chronological
chunk. Both encodings permit equal timestamps.

Two independent generations are byte-identical. The JSON uses one case per
line to reduce formatting overhead. `scalar-encoding-provenance.json` records
the input, generator and output hashes. The existing replay size/cut/query
oracles continue checking the allocation-free counter, which now shares its
appender decisions with this encoder. This corpus establishes scalar payload
encoding; histogram recoding, chunk-query adapters, segment/block writing and
exhaustive fuzzing remain separate work.
