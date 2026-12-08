# Head chunk reference oracle

`head-chunk-reader.jsonl.zst` records direct `Head.Chunks()` and
`RangeHead.Chunks()` lookups at Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, using Go 1.26.10.

The generator opens private copies of 48 existing replay configurations. It
looks up all index-provided in-order references, probes missing in-order IDs,
and enumerates sealed OOO references until the first missing/active chunk.
Six reader windows cover full, overlapping and disjoint ranges. Each successful
lookup checks both `ChunkOrIterable` and `ChunkOrIterableWithCopy`, asserting
identical bytes and encoding. Deliberately misleading metadata bounds verify
that this reader takes its range from construction, rather than the metadata.

There are 72,574 distinct reference probes and 435,444 reader-window lookups:

- 151,650 return physical chunks, stored in 61,522 per-configuration payload entries.
- 282,204 return Go `ErrNotFound`.
- 1,590 panic in Go because the series has no OOO state. Rust returns `None`.

Only Go's OOO nil-pointer panic is captured; other panics and all unexpected
errors terminate generation. Tests explicitly distinguish these outcomes in
the fixture. A panic result is not counted as a successful Go chunk lookup.

The ordinary head reader returns whole physical chunks. In-order chunks must
overlap the reader range, clamped to the head minimum. Sealed OOO chunks ignore
the range. Active OOO chunks are unavailable by reference here: combined index
metadata carries their encoded runs for the separate composite reader. Low-level
lookup applies neither clipping nor tombstones. The immutable Rust view needs
no special copy-last-chunk path; `encoded().into_owned()` detaches payloads.

Buffered and mmap tests compare presence, encoding, header count, exact bytes,
actual maximum time and OOO flags. Persisted payloads are borrowed repeatedly
from the same allocation. Rust also checks empty/reversed ranges and resolution
of every public head index chunk. Empty Rust windows exclude in-order chunks.
The Go corpus uses only nonempty windows.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-head-chunk-reader-fixtures.go /absolute/path/to/prometheus.rs /tmp/head-chunk-reader.jsonl
zstd -19 /tmp/head-chunk-reader.jsonl -o /tmp/head-chunk-reader.jsonl.zst
```

Two generations with the final generator produce identical raw output. The
fixture provenance records the generator, input and output hashes. No Go
installation is required for Rust tests. This does not prove combined OOO index,
query-time clipping/composites, merged encoded queries or live-head isolation.
