# Physical head-chunk oracle

`head-reader.jsonl.zst` records the exact bytes returned by Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. The generator opens private copies of
the existing scalar, histogram and OOO histogram replay inputs. In-order chunks
come directly from `Head.Index().Series` and `Head.Chunks().ChunkOrIterable`.
For OOO chunks, `NewOOOCompactionHead` flushes the active chunk through Go's own
encoder; after closing the database, the official disk mapper reads every OOO
payload in physical file order. No composite sample stream is flattened, and
the generator does not reproduce an encoding or chunk-cut algorithm.

| Input | Reopen configurations | Physical chunks | Samples |
| --- | ---: | ---: | ---: |
| Scalar replay | 16 | 53,567 | 220,800 |
| In-order histograms | 4 | 1,103 | 18,720 |
| OOO histograms | 8 | 16,846 | 39,856 |
| Total | 28 | 71,516 | 279,376 |

The 464 series instances cover all six wire encodings, scalar count/time/size
cuts, histogram resets and layout growth, counter/gauge modes, stale samples,
custom buckets, changing start timestamps, mixed OOO sample types and caps of
1/3/32/255. Payload comparison includes all reset-header bits, which sample
decoders deliberately hide on the first counter histogram of a chunk.

`tests/head_reader.rs` compares labels, physical chunk order, OOO flags, actual
inclusive time bounds, encoding, header sample count and every byte through
buffered/mmap databases. Every generated payload is also decoded successfully.
A separate persisted-head test verifies payload borrowing, owned retention after
closing the snapshot and access to retained tombstones. The fixture does not
claim query-time composite grouping, source precedence or clipping parity.

`HeadReader` exposes retained physical storage without filtering tombstones or
deduplicating samples. Its actual last timestamp differs deliberately from
Go's open-ended metadata for the newest in-order chunk. Replayed physical
chunks retain encoding and reset headers alongside normalized samples; encoding
borrows histogram buckets and does not copy the sample stream.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-head-reader-fixtures.go /absolute/path/to/prometheus.rs /tmp/head-reader.jsonl
zstd -19 /tmp/head-reader.jsonl -o /tmp/head-reader.jsonl.zst
```

Two independent generations on 2026-11-10 produced identical uncompressed
output. `head-reader-provenance.json` records the inputs, generator and fixture
digests. Normal Rust tests need no Go installation.
