# Composite sample-to-chunk encoding

`tools/generate-sample-chunk-fixtures.go` invokes the real
`NewBlockChunkSeriesSet` iterator at Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. A minimal index and chunk reader supply
one composite iterable; Go's `populateChunksFromIterable` performs all chunk
creation, compatibility checks, layout recoding and splitting. The generator
does not reproduce that algorithm. Run from the pinned checkout:

```sh
zstd -dc /path/to/prometheus.rs/testdata/tsdb/histogram-encoding.jsonl.zst > /tmp/sample-chunk-input.jsonl
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-sample-chunk-fixtures.go /tmp/sample-chunk-input.jsonl /tmp/sample-chunks.jsonl
zstd -q /tmp/sample-chunks.jsonl -o /tmp/sample-chunks.jsonl.zst
```

The corpus reuses all 3,517 histogram append-only input cases, including streams
that failed the stricter append-only contract. It adds mixed-type streams, all
type transitions, four layout-evolution cases and 20,000-sample scalar streams
with constant/random bits or changing ST. Histograms cover forward/backward
insertion, gauge/counter switches, equivalent/zero-length spans, count and bucket
resets, schema/threshold/custom-bound changes, stale transitions and unusual bits.
Classic-source cases clear ST, while ST-source cases retain their recorded ST.

There are 3,526 streams, 5,528 output chunks and 130,088 decoded samples. Rust
compares exact payloads, encoding tags, inclusive bounds and every decoded field,
including IEEE bits, histogram hints and ST. Only nil/empty histogram slices are
normalized. A gauge-to-counter split uses NotReset for integer histograms and
Unknown for floating histograms; the bytes test catches this distinction.

The compressed JSON Lines fixture streams one case at a time through ruzstd.
Two independent Go generations and Zstandard 1.5.7 compressed outputs are
byte-identical. The provenance manifest records generator, input and output
hashes, including the decompressed digest. Relevant Go querier/codec/histogram
sources have no diff from the pinned commit.

Local tests cover malformed layouts, reversed timestamps, upstream errors,
fused exhaustion, bounded boundary lookahead and ownership of already-emitted
chunks after a later error. The public encoder is lazy, whereas Go's composite
query iterator materializes a composite before emitting its chunks. Integrating
source grouping, physical head boundaries, query budgets and that error
atomicity remains separate work. The storage adapter's 120-sample policy is also
separate from this TSDB composite policy. No persisted writing is implemented.
