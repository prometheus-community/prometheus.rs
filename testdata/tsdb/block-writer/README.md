# Block writer fixture

`01JBWRTFX0000000000000BKWR/` is a block written by Prometheus's own writers at
commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11, and
`input.json` is the exact input it was written from. The Rust test
`block_writer::tests::go_fixture_is_reproduced_byte_for_byte` writes the same
input with `BlockWriter` and requires every file to be byte-identical:
`index`, all 17 `chunks/` segments, `tombstones` and `meta.json`.

The block has 24 series with Unicode label names and values, HTML characters
in a value, an extra unused symbol, 1,100-byte segments (one chunk larger than
a segment, a series split across several segments), all six chunk encodings
with and without start timestamps, custom-bucket histograms, five tombstone
intervals on three series (two of them merged) and level-2 compaction metadata
with sources, parents and the `from-out-of-order` hint.

The generator mirrors `LeveledCompactor.write` and `DefaultBlockPopulator`:
symbols are every label name and value plus the empty string, as Go's head and
block index readers report them; statistics are summed per chunk by encoding;
`meta.json` is `json.MarshalIndent(meta, "", "\t")` of `tsdb.BlockMeta`. Two
differences from a real compaction are deliberate. Go's `MemTombstones`
iterates a map, so with several series its tombstone file order is random; the
generator sorts by reference, as the Rust writer does. Go's compactor always
writes empty tombstones; tombstones here cover the `Block.Delete` layout.

## Reproduce

Run from an export of the pinned commit containing `.prometheus-commit`:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-block-writer-fixtures.go generate /tmp/block-writer
```

Two generations were byte-identical.

## Go reads Rust-written blocks

`dump` opens a block with `tsdb.OpenBlock` and prints metadata, tombstones,
every series with its chunk metadata and payload, every decoded sample with all
histogram fields and exact float bits, and the sample count a `BlockQuerier`
returns after tombstones. The Rust round-trip test prints the same format from
`Block::open` when `BLOCK_WRITER_DUMP_DIR` is set:

```sh
BLOCK_WRITER_DUMP_DIR=/tmp/bw cargo test --offline --lib round_trip_through
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-block-writer-fixtures.go dump /tmp/bw/01040G2081040G2081040G2083 > /tmp/bw/go-dump.txt
cmp /tmp/bw/go-dump.txt /tmp/bw/rust-dump.txt
```

Result on 2026-11-25: identical (5,882,078 bytes). The block has 600 series,
1,501 chunks in 4,096-byte segments, 51,401 samples (16,453 float, 34,948
histogram) and three tombstone intervals.
