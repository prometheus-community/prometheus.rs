# WAL tooling oracle

`expected.json.zst` holds direct `tsdb/wlog` and `DB.Open` results from
Prometheus `bd517f6636ce1b6263dada9dfecb3fe92c84d96f` (Go 1.26.11). It embeds
hex segment blobs written by Go's WAL writer and 42 directory layouts; tests
materialize each layout in a temporary directory, including symlinks and empty
directories. Unix only.

Layouts cover a missing or empty `wal`, one and three segments, segments
starting at 5, gaps, duplicates (`1` and `00000001`), unpadded, signed (`+2`,
`-1`) and overflowing names, non-numeric noise, a numeric directory, a
symlinked segment, empty, partially flushed, torn, corrupt, fragmented and
Snappy/Zstandard segments, checkpoints (old and new format, empty, gapped,
negative, unpadded, temporary, file, symlink, multi-segment, malformed
`MinValidTime`) and WBL directories (data, empty file, empty directory, noise,
gap, start above zero).

For each layout the oracle records `wlog.Segments` for `wal` and `wbl`,
`LastCheckpoint`, `ReadMinValidTime`, `OpenReadSegment` for every entry and two
missing names (172 calls), and 490 `NewSegmentsRangeReader` ranges (open, half
open, single, reversed, beyond the end, two ranges, missing directory, the
checkpoint and checkpoint plus following WAL). Ranges compare 519 records with
`Reader.Segment()`/`Offset()` after each record, the failing segment, and the
raw padded byte stream. Rust matches all of these exactly. Error texts are only
compared for presence.

`WALReplayStatus` comes from `tsdb.Open` with `DefaultOptions` on a private
copy. Rust `Tsdb::open` matches all 31 statuses and fails in the 11 layouts
where Go fails. Go repairs `crc`, `torn-last` and `dir-segment` by deleting
data; Rust replays the same prefix without writing (see the
[repair oracle](../wal-repair/README.md)).

`read_only_error` records whether Go `OpenDBReadOnly` plus a full-range
`Querier` fails. `ReadOnlyDb` matches all 42 layouts, including Go's failure
on a `wbl` directory without segments (Go opens segment `-1`) and on a
`checkpoint.tmp` file, which `DBReadOnly` does not delete.

Regenerate from the pinned Prometheus checkout:

```sh
go run /abs/prometheus.rs/crates/tsdb/tools/generate-wal-tooling-fixtures.go /abs/prometheus.rs /tmp/wal-tooling
zstd -19 /tmp/wal-tooling/expected.json -o testdata/tsdb/wal-tooling/expected.json.zst
```

Two independent runs produced identical bytes; see `provenance.json`.
