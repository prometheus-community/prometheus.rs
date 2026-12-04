# WAL repair oracle

`cases.json.zst` holds direct `tsdb.Open` (`DefaultOptions`) and
`OpenDBReadOnly` results from Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` (Go 1.26.11), each on a private
copy. It embeds Go-written WAL, checkpoint and WBL segments and 41 layouts.
Unix only.

Layouts: healthy references; WAL CRC damage (first, later and segment-zero
records, Snappy), torn and cut records, a cut inside trailing padding,
undecodable samples and series bodies, records Go skips undecoded (unknown
type, malformed mmap marker and `MinValidTime`), directory, symlinked and
dangling-symlink segments, an existing `.repair` file or directory,
corruption followed by a WBL, checkpoint damage with and without a WAL
segment of the same index, WBL CRC, decode and directory damage, and
non-empty directories that make Go's repair fail. They also cover the
strictness layouts of the [WAL tooling oracle](../wal-tooling/README.md)
plus negative, unpadded and aliased checkpoints, a negative segment and a
symlinked WBL segment.

For `DB.Open` the oracle records the error, `WALReplayStatus`, the
`segment`/`offset` Go logs before `wlog.WL.Repair` and whether it repaired
the WBL, head series references and labels, `NumSeries`, head and OOO time
bounds, and four query windows through `Querier` (time and value bits) and
`ChunkQuerier` (bounds, encoding, bytes). It also records the directory
(`after`, without `chunks_head`) right after `DB.Open` returned, failed opens
included, then appends `{job="after-repair"}` at 10000, closes, opens again
and records the same queries (`reopened_queries`) and that series'
timestamps (`reopened`). `DBReadOnly` records its first querier error and
the same queries.

`writable_db_repairs_like_go` opens each layout with `Db`: it must fail
where Go fails, leave the directory byte-identical after both its own repair
(WAL, WBL and checkpoint bytes, symlinks) and match all queries, before and
after the write and reopening. Where Go's repair fails Rust changes nothing,
while Go has already deleted later segments. Deliberately unlike Go, `Db`
refuses the three repaired checkpoint layouts, unchanged, because Go loses
the appended sample there; `appended_samples_survive_reopen` checks that
every layout `Db` opens keeps it. Also unlike Go, `Db` replays the WBL after
a WAL repair, so for `crc-with-wbl` its head after opening must match Go's
`reopened_queries` instead.

Rust compares everything through `Tsdb` (classic XOR, like Go's defaults)
and `ReadOnlyDb`, buffered and mmap. `ReplayStats::wal_repair` must equal
Go's logged corruption. Every input entry, including symlink targets, must
be byte-identical after both opens. Per backend: 51 successful and 31 failed opens (36 and 5 for `DB.Open`, 21
repairs, 4 in the WBL), 204 queries, 582 series, 1,340 samples and 467
chunks. Making every repair succeed fails the oracle.

## Go semantics

- `Head.Init` stops at the first error. Records before a corrupt record are
  fully applied; the reader's error offset and a decode error's record end
  are `CorruptionErr.Offset`. A WAL or checkpoint error also skips the WBL.
- `DB.Open` repairs only a `wlog.CorruptionErr`: reader errors (framing,
  CRC, torn records, read errors such as a directory segment) and decoding
  failures of the record types replay decodes. Other errors (listing,
  opening `SegmentName(i)`) fail. Repair does not replay again: the partial
  head is the result. `Current` in `WALReplayStatus` is the last segment
  read completely, or the start.
- `WL.Repair` deletes every later segment, including the one Go's writer
  created, renames the corrupt one to `.repair`, rewrites the records ending
  before the offset and creates the next segment. It fails for non-empty
  directories it must remove, a missing segment name or an unreplaceable
  `.repair` entry. A checkpoint corruption reports the checkpoint's own
  segment index, which Go repairs in the WAL directory: it fails without that
  WAL segment (`checkpoint-crc`) and otherwise rewrites an unrelated WAL
  segment (`checkpoint-crc-stale-wal`). The checkpoint stays corrupt, so the
  next opening repairs again and deletes the segment written in between:
  the three repaired checkpoint layouts lose the appended sample.
- The rewrite re-encodes kept records with the configured compression (the
  Snappy layout becomes uncompressed) and always pads the last page, so a
  segment without kept records becomes one page of zeros.
- WBL errors are repaired in the WBL directory, keeping the full WAL.
- `DBReadOnly` never repairs: any replay error fails its querier.
- A segment ending inside its last page reads as zero padding.

Replay is deterministic: only completed records reach the head and Go
applies them per series in order.

## Reproduction

Run from a Prometheus checkout at the pinned commit, or from an archive
export with the commit in `.prometheus-commit`:

```sh
go run /abs/prometheus.rs/crates/tsdb/tools/generate-wal-repair-fixtures.go /abs/prometheus.rs /tmp/wal-repair
zstd -19 /tmp/wal-repair/cases.json -o testdata/tsdb/wal-repair/cases.json.zst
```

Two independent runs produced identical bytes; see `provenance.json`.

Not covered: snapshots (see the [snapshot oracle](../chunk-snapshot/README.md)
`offset-page`), persisted head chunks, histograms, Zstandard segments,
permission failures during Go's repair, replay concurrency other than Go's
default, and non-Linux hosts.
