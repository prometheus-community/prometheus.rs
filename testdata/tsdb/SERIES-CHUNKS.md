# Storage series encoding

`tools/generate-series-chunk-fixtures.go` calls
`storage.NewSeriesToChunkEncoderWithFloatEncoding` at Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. A minimal sample iterator supplies
input; the official encoder performs all cuts, layout recoding and encoding.
The generator does not reproduce those algorithms.

Run from the pinned Go checkout with Go 1.26.10:

```sh
zstd -dc /path/to/prometheus.rs/testdata/tsdb/sample-chunks.jsonl.zst > /tmp/series-chunk-input.jsonl
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-series-chunk-fixtures.go /tmp/series-chunk-input.jsonl /tmp/series-chunks.jsonl
zstd -q /tmp/series-chunks.jsonl -o /tmp/series-chunks.jsonl.zst
```

The input file supplies only sample streams from the composite encoding corpus;
its existing expected chunks are ignored. Every stream runs with both XOR and
XOR2 defaults. Extra cases cover empty inputs, 1/119/120/121/239/240/241/1,000
samples, known/unknown/alternating ST, and ST changes immediately before, at or
after a 120-sample cut. Long histogram runs exercise layout growth across the
limit and resets that restart the count. Synthetic upstream errors after 1,000
valid samples must produce no chunks.

There are 7,428 cases, 44,110 exact chunks, 343,092 decoded samples and 36 late
input errors. Rust compares all payload bytes, encoding tags, inclusive bounds,
sample fields, IEEE bits, reset hints and ST. Only nil/empty histogram slices
normalize. Error cases must fail construction without exposing earlier chunks.
Local tests also check reversed timestamps and invalid histogram schemas after
several complete chunks, no consumption after failure, empty/fused iteration,
and exact-size iteration. No Go installation is needed for Rust tests.

Two independent Go generations produce identical JSON Lines. Zstandard 1.5.7
compression round-trips to those bytes; `series-chunks-provenance.json` records
generator, input and output hashes. Relevant pinned Go sources are unchanged.

`SeriesChunks` eagerly owns the encoded result, matching the storage adapter's
failure boundary. Its 120-sample policy differs from the composite query's byte
thresholds. Histogram ST transitions cut both ways; float XOR2 chunks accept
unknown ST without cutting. The helper has no query context or physical source
boundaries. Merged Store/Tsdb queries still need outer chunk compaction, shared
controls and source/error ordering. No persisted writing is implemented.
