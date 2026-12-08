# Append-only histogram encoding

`tools/generate-histogram-encoding-fixtures.go` invokes the real append-only
integer and floating histogram appenders at Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, with classic and ST encodings.
Run from that Go checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-histogram-encoding-fixtures.go /path/to/prometheus.rs/testdata/tsdb/histogram-replay/expected.json /tmp/histogram-encoding.jsonl
zstd -q /tmp/histogram-encoding.jsonl -o /tmp/histogram-encoding.jsonl.zst
```

The 3,517 cases record 15,861 exact payload snapshots. They reuse the direct
Go replay corpus with full, trimmed and partially deleted chunks, plus runs
crossing chunk boundaries. Added cases cover first reset/gauge hints, equivalent
spans, omitted empty counter buckets, forbidden gauge insertions, stale fields,
schema boundaries including reserved resolutions, compact/custom thresholds
and custom bounds. Go reports 232 append-only failures; Rust checks the same
first failing prefix. Successful cases compare every decoded field, float bit
pattern, reset hint and ST with Go's iterator output.

Four additional cases compare complete payloads at capacity: 65,535 samples for
classic and 16,383 for ST. The generator asserts that the next Go append panics;
Rust returns a capacity error. Rust also deliberately rejects unknown schemas,
malformed spans and decreasing timestamps before producing a chunk.

The corpus is compressed JSON Lines using Zstandard 1.5.7. Tests stream one
case at a time through the existing decoder dependency and a buffered line
reader; they do not materialize the entire decompressed corpus. Two independent
Go generations and their compressed outputs are byte-identical. The provenance
manifest records generator, input and output hashes, including the decompressed
digest. Existing scalar encoding and histogram replay oracles cover the shared
bit sinks and allocation-aware length model.

This is the single-chunk recoding contract used after trimming. General
histogram appenders that grow or split chunks, head/composite chunk readers,
encoded query adapters and block/WAL writing remain separate work.
