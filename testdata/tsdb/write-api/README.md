# Write API oracle

`scenarios.json` holds scripted appender sessions and the results a real Go
TSDB (`tsdb.Open`) produced for them at Prometheus
bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11. It is the oracle
for the Rust write path: appenders, commit/rollback, WAL/WBL durability,
isolation, out-of-order ingestion, histograms, start timestamps, exemplars
and metadata. `provenance.json` records the commit, Go version, counts and
SHA-256 of the generator and of `scenarios.json`.

Generator: `tools/generate-write-api-fixtures.go`.

## Regenerating

The local Prometheus checkout may be on another commit, so export the pinned
tree instead of switching branches. The archive has no `.git`, so write the
commit next to it; the generator checks it (or `git rev-parse HEAD` when run
from a real checkout) and refuses any other commit or Go version.

```sh
C=bd517f6636ce1b6263dada9dfecb3fe92c84d96f
P=$TMPDIR/prometheus-$C
mkdir -p $P
git -C ~/dev/prometheus archive $C | tar -x -C $P
echo $C > $P/.prometheus-commit
cd $P
go run ~/dev/prometheus.rs/crates/tsdb/tools/generate-write-api-fixtures.go generate $TMPDIR/write-api
cp $TMPDIR/write-api/*.json ~/dev/prometheus.rs/testdata/tsdb/write-api/
```

The output directory must not exist. Two runs produce byte-identical files.
Each scenario runs in a fresh temporary directory under `$TMPDIR`. The script
is serialized to JSON and decoded again before running, so the fixture is
exactly what Go executed.

## Checking a Rust-written data directory

```sh
cd $P
go run ~/dev/prometheus.rs/crates/tsdb/tools/generate-write-api-fixtures.go read DATA_DIR '{"out_of_order_time_window_ms":3600000}'
```

`OPTIONS_JSON` is either a JSON object literal or a path to a file holding
one, with the same keys as a scenario's `options` (missing keys take the
defaults below; unknown keys are rejected). `read` copies `DATA_DIR`
(without `lock`) to a temporary directory, opens the copy with `tsdb.Open`,
prints one dump (shape below) to stdout and closes. The input is never
opened by Go. Compare the output with the `dump` result of the scenario's
last op.

## Crash states

The unit test `append::compaction::crash_tests` copies the data directory at
every point between two on-disk compaction steps. These points are the head
blocks, chunks_head truncation, the next WAL segment, the checkpoint in its
temporary directory and after its rename, WAL segment deletion, WBL markers,
the next WBL segment, OOO blocks, leveled blocks and the deletion renames. It
checks that Rust opens every copy with exactly the committed data. With
`TSDB_CRASH_KEEP=DIR` it keeps the copies in `DIR/NN`, with the point name in
`DIR/NN.point`, so that Go can open each of them:

```sh
cd $P
for d in $DIR/[0-9][0-9]; do
  go run ~/dev/prometheus.rs/crates/tsdb/tools/generate-write-api-fixtures.go read $d \
    '{"out_of_order_time_window_ms":10800000,"max_block_duration_ms":21600000,"wal_segment_size":32768}' > $d.json
done
```

At bd517f66, all 23 copies give the same series and samples in Go (21
series, 10,824 samples), the same data Rust reads.

The test also checks the block directories `Db::open` leaves. At the
`leveled block written` copy, the child and its three parents are on disk;
with `"compaction":true` added to the options, Go's `files` list only the
child and the out-of-order block, because `reloadBlocks` deletes every parent
of a loaded block. Rust keeps the same two. At each `block renamed for
deletion` copy, the deleted block is in `<ulid>.tmp-for-deletion`, as Go
`deleteBlocks` leaves it.

Go computes size retention at that open before it drops the parents, so a
parent whose `MaxTime` ties with the child's counts toward `max_bytes`. In
that copy, a `max_bytes` from 252,353 to 260,682 makes Go delete the child,
and its parents, so 7,200 samples from 0h to 6h are lost; the copy taken
after the deletions keeps the child. Rust drops the parents first: it keeps
the child from 252,353 in both copies, the threshold Go has after the
deletions. Rust should not copy this Go behavior, which loses data only
because of where the crash happened.

## Scenario format

`scenarios.json` is a JSON array, one scenario per line:

```json
{"name": "...", "options": {...}, "ops": [...], "results": [...]}
```

`results[i]` is the Go outcome of `ops[i]`.

### Options

All keys are always present in the fixture.

| key | default | Go option |
| --- | --- | --- |
| `out_of_order_time_window_ms` | 0 | `OutOfOrderTimeWindow` |
| `out_of_order_cap_max` | 32 | `OutOfOrderCapMax` |
| `samples_per_chunk` | 120 | `SamplesPerChunk` |
| `max_exemplars` | 0 | `MaxExemplars`; `EnableExemplarStorage` when > 0 |
| `store_st` | false | see below |

Everything else is `tsdb.DefaultOptions()`: 2h chunk range, XOR floats,
isolation enabled, default WAL segment size, no WAL compression.
`store_st: true` mirrors `--enable-feature=st-storage`: `EnableSTStorage`,
`FloatChunkEncoding = XOR2` (Go refuses to open with ST storage on XOR) and
`EnableHistogramSTEncoding`. Compactions are disabled right after every
`tsdb.Open` so results do not depend on timing; all data stays in the head.

### Ops

Appender and querier ids are positive integers, unique within a scenario.

- `{"op":"appender","app":N}`: `db.Appender(ctx)`, or `db.AppenderV2(ctx)`
  when any `append` of appender N has a nonzero `st` (see Start timestamps).
- `{"op":"append","app":N,"labels":[[name,value],...],"t":T,"st":ST,"kind":K,"value":V}`
  with optional `"discard_ooo":true`. `kind` is `float` (`value` is 16 hex
  digits of the float64 bits), `histogram` or `float_histogram` (`value` is a
  histogram object). Series ref is always 0. Floats use `Append`, histograms
  `AppendHistogram`. Labels are passed through `labels.New`, which sorts by
  name and keeps duplicates and empty values so Go can validate them.
  `discard_ooo` calls `SetOptions(&AppendOptions{DiscardOutOfOrder: true})`
  before this append and `SetOptions(nil)` after it, so it applies to this
  op only (V2: `AOptions.RejectOutOfOrder`).
- `{"op":"bulk","app":N,"labels":[...],"from":F,"count":C,"t":T,"value":HEX}`:
  one float `Append` at T to each series `labels` plus `i="F"` to `i="C-1"`,
  stopping at the first error, which is the result. It scripts more than
  16,384 series in a few ops (`head_chunks_stripe_order`).
- `{"op":"exemplar","app":N,"labels":[...],"exemplar":{"labels":[...],"value":HEX,"t":T}}`:
  `AppendExemplar(0, labels, e)` with `HasTs: true` (V2: `AppendExemplars`).
- `{"op":"metadata","app":N,"labels":[...],"metadata":{"type":"counter","unit":"...","help":"..."}}`:
  `UpdateMetadata`. Never used on a V2 appender.
- `{"op":"commit","app":N}`, `{"op":"rollback","app":N}`.
- `{"op":"querier","q":M}`: `db.Querier(math.MinInt64, math.MaxInt64)`, kept
  open.
- `{"op":"read","q":M}`: dump querier M, then close it.
- `{"op":"dump"}`: open a querier, dump, close.
- `{"op":"reopen"}`: `db.Close()` and `tsdb.Open` again with the same
  options. No appender or querier is open at that point.

### Histogram objects

Same shape as the `value` objects in `testdata/tsdb/wal-records.json`:

```json
{"hint":0,"schema":0,"zero_threshold":HEX,"zero_count":U,"count":U,"sum":HEX,
 "positive_spans":[{"offset":-1,"length":2}],"negative_spans":[],
 "positive_buckets":[1,1],"negative_buckets":[],"custom_values":[]}
```

`hint` is the counter reset hint (0 unknown, 1 counter reset, 2 not a reset,
3 gauge). Integer histograms have integer `zero_count`/`count` and
delta-encoded integer buckets; float histograms have hex floats everywhere.
Custom-bucket histograms use schema -53 with `custom_values`.

### Compaction scenarios

`compaction.json` holds eighteen more scenarios in the same format, run by
`tests/write_api.rs` against `Db::compact`. Their options add
`min_block_duration_ms`, `max_block_duration_ms`, `retention_duration_ms`,
`max_bytes`, `wal_segment_size`, `mmap_on_commit` and `wal_compression`
(`"snappy"` or absent), and `compaction: true`,
which makes every dump include `files`: each block's level, source and parent
counts, hints, stats and the SHA-256 of every block file except `meta.json`
(whose ULID is random), plus the names in `wal/` (checkpoints included), `wbl/`
and `chunks_head/`. The op `mmap` calls `DB.ForceHeadMMap`, the periodic
m-mapping of `DB.run`. With `mmap_on_commit: true`, Go also calls
`DB.ForceHeadMMap` after every successful commit, whatever it carried, and
Rust calls `Db::mmap_head_chunks` at the same points
(`commit_head_chunk_mmap`). Rust runs without `head_chunks_mmap_interval`, so
it m-maps only at those points, on `mmap` ops and on close, like Go in a run
shorter than a minute. The op `compact` calls
`DB.Compact`. `compact_start` runs it concurrently and sleeps a second, and
`compact_wait` returns its result: head compaction waits for open appenders
overlapping the block (`WaitForAppendersOverlapping`), so an appender committed
in between lands in the block.

The three `checkpoint_record_types` scenarios (plain, with start timestamps,
and Snappy) end with a checkpoint that holds series, float, integer,
custom-bucket and float histogram samples, exemplars and metadata, folded from
a previous checkpoint, plus the series that the last compaction garbage
collected (Go `walExpiries`), without those of the compaction before.
Custom-bucket float histograms and tombstones (these scenarios have no delete
op) are not covered. Go writes checkpoint
metadata in map order, so only one series has metadata.
They have no dumps, to keep their large labels out of the fixture; the closed
directory and the reopen carry the evidence. A leftover `checkpoint.N.tmp`
and a previous checkpoint's higher minimum valid time are unit tests in
`src/checkpoint.rs`: scripted `DB.Compact` calls cannot leave the first, and
always truncate at a higher time than the previous checkpoint, even after a
restart.

### Deletion scenarios

`deletion.json` holds seven scenarios with the compaction options, run by
`tests/write_api.rs` against `Db::delete` and `Db::clean_tombstones`. The op
`{"op":"delete","mint":T,"maxt":T,"matchers":[[type,name,value],...]}` calls
`DB.Delete(ctx, mint, maxt, matchers...)`, with type `=`, `!=`, `=~` or `!~`
(`[]` passes no matcher). The op `clean_tombstones` calls
`DB.CleanTombstones`. Block dumps add `num_tombstones` (meta.json
`numTombstones`) and `tombstones`, the decoded `[ref, mint, maxt]` intervals
by reference, both omitted when empty. Go writes the tombstones file in map
order, so its digest is left out of `digests` when it holds more than one
series. The older fixtures have no tombstones and are unchanged by these
fields.

### Files

`files` maps each file Go left in `wal/`, `wbl/` and `chunks_head/` after the
last op and `Close` to its SHA-256. `tests/write_api.rs` compares the files
Rust leaves; deliberate differences are listed there. Set `WRITE_API_KEEP=DIR`
when generating to keep Go's closed directories for inspection.

### Results

```json
{"error": CLASS, "dump": {...}}
```

`dump` is present only for `read` and `dump`. `error` is `""` or one of:
`out_of_order`, `out_of_bounds`, `too_old`, `duplicate`
(`storage.ErrDuplicateSampleForTimestamp`, including `NewDuplicateFloatErr`
and `NewDuplicateHistogramToFloatErr`), `out_of_order_exemplar`,
`duplicate_exemplar`, `exemplar_labels_too_long`, `exemplars_disabled`,
`empty_labels`, `duplicate_label_names`, `invalid_histogram` (any
`histogram.Error`), `series_not_found` (exemplar or metadata for a series
that no `append` created; Go returns an unwrapped formatted error) or
`other:<message>`. The fixture currently contains no `other:` result, and
no `commit`/`rollback` error.

### Dumps

```json
{"series":[{"labels":[[n,v],...],"samples":[{"t":T,"st":ST,"type":"float","value":HEX}]}],
 "head":{"min_time":T,"max_time":T},
 "exemplars":[{"labels":[...],"exemplars":[{"labels":[...],"value":HEX,"t":T}]}]}
```

`Select(ctx, true, nil, ""="")` over the querier's full range, so series are
sorted by labels. Samples come from the series iterator: `type` is
`float`, `histogram` or `float_histogram` (`ValFloat`, `ValHistogram`,
`ValFloatHistogram`), `st` is `AtST()`. Series with no visible sample are
listed with `"samples":[]` when Go returns them. `head` is
`db.Head().MinTime()/MaxTime()`, omitted when `min_time > max_time` (empty
head). `exemplars` is present only when `max_exemplars > 0`: the exemplar
querier over all time with the same matcher, sorted by series labels.

## Start timestamps

At this commit the V1 `Appender` cannot carry a sample ST: it only has
`AppendSTZeroSample`, which injects a synthetic zero sample. So any appender
with a nonzero `st` is an `AppenderV2`, and `st` goes to
`AppenderV2.Append(ref, ls, st, t, ...)`. `EnableSTAsZeroSample` is off, so no
zero samples are injected. With `store_st: false` the ST is dropped (dumps
show `st: 0`); with `store_st: true` it is stored as given, even when
`st >= t` or negative.

## Go behaviors worth knowing

These are facts observed in this fixture, not intended semantics. Some
are Go bugs; the Rust implementation may choose to differ, but should do so
explicitly.

- Errors: `out_of_bounds`, `out_of_order`, `too_old`, `duplicate`,
  label and histogram validation errors are returned by `Append`, checked
  against committed state and against the head bounds captured when the
  appender was created. Conflicts inside one appender or between concurrent
  appenders (same-batch reordering, same timestamp twice, reverse-order
  commits) are not errors: `Commit` returns nil and silently drops the
  losing sample. First committed sample wins.
- Exact duplicates (same t, same float bits or equal histogram) are accepted
  and stored once. NaN equality is bitwise: a stale NaN is a duplicate of an
  ordinary NaN. A duplicate float with the same value but different ST keeps
  the first ST.
- OOO: inside the window samples are accepted; an OOO sample whose t is
  already in the OOO head chunk is silently dropped (first wins, no error).
  `DiscardOutOfOrder` turns an otherwise accepted OOO sample into
  `out_of_order`; beyond the window it is still `too_old`.
- Isolation: an open querier does not see in-order samples committed after
  it was opened, but does see committed OOO samples (OOO is not isolated). It
  also lists series created after it was opened, with no samples
  (`isolation_inorder`). With an OOO window, such a series is left out
  instead (`isolation_ooo`, series `job=b`).
- Rollback removes series the appender created, but the first `Append` on an
  empty head already initialized the head time range, so
  `rollback_only_appender` dumps a head range with no series. That range is
  gone after reopen.
- Head range after reopen can differ from the live one: WAL replay lowers
  `min_time` for samples that were dropped at commit or that went OOO (see
  the `ooo_*`, `same_batch_reorder_*`, `start_timestamps_*` scenarios).
- `interleaved_appenders_new_series`: appender 1 creates a series, appender
  2 appends to it and commits first. Its samples reach the WAL before the
  series record, so replay drops them. Live and reopened dumps differ. This
  is the WAL series ordering race (prometheus/prometheus#20553 and #20565).
  It also happens in `random_seed_1_*`.
- `stale_marker_then_histograms_same_appender`: a float stale marker on a
  histogram series followed by a histogram in the same appender is
  dropped at commit, but appears after WAL replay, which also changes the
  following samples' reset hints.
- Exemplars: a duplicate exemplar is silently ignored. An exemplar older than
  one appended earlier in the same appender is accepted by
  `AppendExemplar` but dropped at commit. Across commits it is
  `out_of_order_exemplar`. A same-timestamp exemplar with a different value is
  stored. Label sets of exactly 128 runes are accepted, 129 are
  `exemplar_labels_too_long`. With `max_exemplars: 0` `AppendExemplar`
  returns nil, not `exemplars_disabled`.
- Labels with empty values are dropped before validation; a set that
  becomes empty is `empty_labels`.
- Deletion: a querier opened before `DB.Delete` loses head samples deleted
  after it opened (the head querier reads the live tombstones), but keeps
  block samples (`delete_head`, `delete_blocks`). Head deletions are clamped
  to the head and to each series' in-order chunks, never checked for
  overlap: `late` (samples at t0+40m and t0+45m) gets the reversed interval
  `[t0+40m, t0+15m]` from the range `[t0+5m, t0+15m]`. No matchers
  delete nothing, yet the head logs an empty tombstone record, as it does for
  an empty head when the range is the full int64 range
  (`delete_empty_head`).
- `delete_out_of_order`: out-of-order compaction uses
  `OOOCompactionHead.Tombstones`, which is empty, so out-of-order samples
  deleted from the head reappear in its block. Rust applies the tombstones;
  `tests/write_api.rs` lists the difference.
- `clean_tombstones_keeps_hints`: out-of-order samples already compacted into
  a block, deleted there and cleaned, come back after reopening. Go's
  `loadMmappedChunks` drops in-order chunks below the minimum valid time
  but reloads every out-of-order chunk in `chunks_head`, also compacted
  ones, and block tombstones do not cover the head. Rust replays the same
  (#111).
- Size retention in `reloadBlocks` runs over every block on disk. Right
  after a leveled compaction the parents are still there, so their bytes
  count next to the child's, and Go deletes the oldest level-1 block although
  it fits once they are gone (`leveled_size_retention`). If the newest parent
  ties with the child on maximum time and comes first in the retention
  order, it can push the child over `max_bytes`, and the child goes with its
  data. Rust matches Go during compaction and reload, by owner
  decision (#40); `tests/compaction.rs`
  (`size_retention_after_leveled_compaction_counts_parents_like_go`) pins the
  tie case. At open Rust deliberately differs, also by owner decision: it
  drops the parents first (see Crash states;
  `startup_size_retention_ignores_compacted_parents_left_on_disk`).
