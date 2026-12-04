# WAL and full-directory reading

`Tsdb::open(data_directory)` reads persisted blocks and reconstructs the head
from a Prometheus data directory. `Store::open` continues to read only immutable
blocks. TSDB data is never rewritten, repaired or compacted; `Tsdb` changes only
the root lock file lifecycle.

## Snapshot and ownership contract

`Tsdb::open` and `unsafe Tsdb::open_mmap` acquire an exclusive nonblocking lock
on the directory's `lock` file before reading data. This is the same lock used
by Prometheus: Linux, macOS and the supported BSD targets use `flock`, and
Windows uses an exclusive `CreateFile` handle with sharing disabled, matching
Go's Windows implementation.
A competing holder returns `ErrorKind::DatabaseLocked(path)` immediately. A stale
file without an OS lock is accepted. Other targets return an unsupported I/O
error rather than use a different lock protocol. The directory must be writable
even though the database contents are only read.

The guard lives in `Tsdb`; queriers, series and iterators borrow the database,
so the lock outlives their access. Failed opening releases an acquired guard.
Dropping the database follows Prometheus's cleanup order: explicitly unlock,
close the handle, then remove the file on Unix; close the handle, then remove
the file on Windows. Unix opening creates the file if missing without
truncation. Windows uses Go's `CREATE_ALWAYS` behavior, which truncates an
existing lock file when acquisition succeeds. Cleanup is best-effort because
`Drop` cannot report errors. A crash or failed cleanup may leave a stale file;
it does not retain the OS lock after process exit.

Matching Prometheus also retains its Unix handoff race: after unlock, another
process can lock the existing inode before removal, then a third can create and
lock a replacement inode. This lifecycle deliberately matches upstream and does
not provide a race-free release/reopen protocol during simultaneous handoff.

Use a stopped database or a consistent filesystem copy. Exclusive ownership
keeps the opened view stable while every process honors the lock. External
file changes, removal/replacement of a held lock file, and writers configured
to bypass locking are unsupported. Acquiring the lock on a copy does not make
an earlier copy of a running database atomic.

The reconstructed head owns retained chunk bytes, labels and tail samples;
those source files are not read again after opening succeeds. Buffered block
chunks are still read lazily, so block files must remain unchanged and available
until the database and its borrowers are dropped. `unsafe Tsdb::open_mmap` maps
block indexes and chunk segments only; its caller must additionally guarantee
that mapped files cannot be modified or truncated, including by processes that
ignore locking. `ReadOnlyDb`, like Go `OpenDBReadOnly`, and low-level `Block`
and `Store` constructors do not acquire a directory lock and require the caller to provide stable immutable files.

This reader has no appends, refresh or write transactions. All queries observe
the same opened state. Future publication and transaction guarantees are
separate from this implemented ownership contract; see the
[isolation design](design.md#transaction-isolation-direction).

Scalar WAL replay retains chunk bounds using Go's time prediction, sample cap
and encoded byte threshold. `ReplayOptions::samples_per_chunk` defaults to 120
and must be nonzero; `chunk_range_ms` defaults to 7,200,000 and must be positive.
`float_chunk_encoding` defaults to classic `FloatChunkEncoding::Xor`, like Go,
which discards scalar start timestamps; choose `Xor2` to preserve them, as Go
does with `EncXOR2`. These settings affect presence and untrimmed
results, even though normal trimmed scalar values are otherwise unchanged.
An allocation-free appender length tracker models XOR/XOR2 controls without
creating encoded bytes. Bounds borrow the flat sample storage during queries.
See the [scalar replay oracle](../../../testdata/tsdb/scalar-replay/README.md).

`ReplayOptions::out_of_order_cap_max` controls WBL chunk cuts, matching Go's
`OutOfOrderCapMax`. Its default is 32; accepted values are 1 through 255.
Match the intended Go reopen settings when comparing results. The appender
cuts a full chunk before checking a duplicate timestamp. Within each active
chunk, samples are sorted and the first value at a timestamp wins. Encoded runs
retain metadata bounds, split at value-type transitions and histogram appender
cuts. Histogram layouts normalize within each capped chunk, without in-order
byte/time cuts. Both histogram types support untrimmed queries. An mmap marker discards only the active replay chunk,
preserving earlier chunks cut during this replay. New series generations clear
all reconstructed tails. Sorted OOO runs remain in flat sample storage, including
cross-chunk duplicate alternatives; `ReplayStats::samples` counts those retained
samples. Bounds and sample storage are charged to the head budget. Query cursors
and the merge heap use the query budget and release it on completion or errors.
Startup GC removes normalized tombstone intervals whose end precedes the
in-order head minimum; crossing intervals retain their original start.
See the [OOO replay oracle](../../../testdata/tsdb/ooo-replay/README.md) and
[full-field histogram oracle](../../../testdata/tsdb/ooo-histogram/README.md).

## Directory replay

The reader discovers:

| Files | Treatment |
| --- | --- |
| Immediate ULID-named block directories | Open through `Store`; malformed recognized blocks fail |
| `wal/checkpoint.N/` | Select the highest numeric finalized checkpoint; ignore `.tmp` names |
| `wal/N` | Replay numeric segments after the selected checkpoint |
| `chunks_head/N` | Read checksummed head-chunk files into owned encoded buffers |
| `wbl/N` | Replay out-of-order samples and persisted chunk markers |

Discovery follows Go `wlog`: names parse like `strconv.Atoi` (others,
including overflowing numbers, are ignored), listed indexes must be
consecutive, and segments may be files, directories or symlinks. Replay then
opens Go's `SegmentName(i)` from the checkpoint index plus one (or 0) to the
last segment, so missing, unpadded or signed names in that range fail; WAL
segments may begin above zero only after a checkpoint. Checkpoints must be
directories and may be empty; their segments are read as one Go stream.
Each segment ending inside a page reads as zero padding. Older checkpoints
and superseded WAL segments are not replayed. A malformed checkpoint
`MinValidTime` record is ignored, as are WAL mmap markers.

`Tsdb` reproduces Go `DB.Open` repair without writing. Go stops replay at
the first reader or decoding error (`wlog.CorruptionErr`) of the
checkpoint, a WAL segment or a WBL segment, keeps the head built so far
(skipping the WBL after a WAL error) and then truncates that log.
`ReplayStats::wal_repair` reports Go's segment and the absolute byte offset in
that segment (matching Go when replay starts at byte 0; see below for chunk
snapshot resume). Opening fails
where Go's repair fails: a checkpoint corruption whose segment index has no
WAL segment of that name, or a non-empty directory Go must delete.
`ReadOnlyDb` fails on any such error, like Go DBReadOnly. Rust-only resource
limits, cancellation and stricter series checks remain errors. See the
[repair oracle](../../../testdata/tsdb/wal-repair/README.md).

The writable `Db` performs the repair, leaving the same files as Go: later
segments of that log are deleted, the corrupt segment is rewritten with the
records ending before the offset (re-encoded with the configured
compression, last page padded) and writing continues at the next segment.
Unlike Go, the new contents are first staged in `<segment>.repair`, synced
and read back; only then are the later segments deleted, newest first
(directory synced), and `.repair` renamed over the segment (directory synced
again), so a crash never loses the kept records and never leaves a gap in
the segment indexes, which would make the next opening fail. The kept records are reread with replay's
record limit, and any read error, or the segment ending, before the
corruption offset fails the opening before anything is deleted. Where Go's
repair would fail, `Db` fails before changing anything.

With a chunk snapshot, replay reads the snapshot's segment from the snapshot
offset using real 32 KiB segment page alignment, and `ReplayStats::wal_repair`
reports the absolute byte offset from the start of the segment (whereas Go's
`CorruptionErr.Offset` counts relative to the snapshot offset and Go's repair
re-encodes the whole segment from zero, which can keep the wrong records and
move the snapshot position). `Db` keeps the bytes before the snapshot offset
unchanged and rewrites only the records replay read after it, aligned to real
32 KiB page boundaries. Segments previously rewritten with snapshot-relative
page framing by older versions are validated on open and migrated in place
without deleting later segments.

After a WAL repair Go skips the WBL, and replays it at the next opening. If
the WBL is corrupt too, that opening repairs it and deletes the WBL segments
written in between, losing acknowledged out-of-order writes. `Db` replays
again after a WAL repair, WBL included, and repairs the WBL before any
write. Its head after such an opening is therefore Go's head at the next
clean opening, not the head Go returns from the repairing one.

A WAL repair can drop series definitions whose out-of-order samples stay in
the WBL. Go then hands their references to new series, and the next opening
replays the old WBL samples into them. A writable `Db` treats the references
of WBL samples and markers without a series as allocated.

`Db` refuses checkpoint corruption, unlike Go. Go reports the checkpoint's own
segment index and "repairs" that WAL segment, leaving the checkpoint corrupt:
every later opening repairs again and deletes the segments written since, so
a write acknowledged after a successful opening is lost on the next clean
one. `Db::open` instead fails with `UnsupportedFeature` and leaves the WAL as
it is; the checkpoint must be repaired by hand. `Tsdb` still reports Go's
virtual repair of such directories. The opening has already done the block
and temporary-file work that precedes replay, as Go's does: it removed
temporary names, compacted parents, deletable blocks and blocks beyond
retention before the corruption is found.

Like Go `DB.Open`, a writable opening removes, before replay, the temporary
names of the data directory and of `wal/`: `<ulid>.tmp-for-creation`,
`<ulid>.tmp-for-deletion` and legacy `<ulid>.tmp` directories,
`chunk_snapshot.*.tmp*` directories, and `checkpoint.*.tmp` entries. Other
names, such as `notes.tmp-for-creation`, are kept. It does not follow or
check symlinks: a live file or directory reached through a symlink into one
of these names is lost, as in Go. These names are reserved for the database.

`Db` also refuses, unlike Go, a WAL directory holding `checkpoint.N`
(`N >= 0`) and no segment, with `CheckpointWithoutWalSegments`, before
changing any file. Go's `wlog.NewSize` writes segment 0 there, below the
checkpoint, and the next opening skips it because replay starts at segment
`N + 1`: every write is lost. `Db` never leaves this layout; it comes from
segments removed or restored by hand. Writing at `N + 1` instead would let
an outdated chunk snapshot load at a later opening (`Db` deletes them only
with snapshot loading enabled, like Go, see #133). To fix the directory, keep the checkpoint, move every
`chunk_snapshot.*` directory out of the data directory, since an outdated
one would load over the checkpoint once the WAL reaches its segment, and
create an empty segment file `N + 1` (eight digits): the next opening
replays the checkpoint and writes after it. Removing the checkpoint is no
fix: an older checkpoint is refused the same way, and without any the
checkpointed head data is gone.
`Tsdb` and `ReadOnlyDb` read the layout like Go.

For the same reason `Db` refuses segments left only below the checkpoint
(last segment `L < N`), with `WalSegmentsBelowCheckpoint`. Go writes segment
`L + 1`, at or below `N`, which replay skips. A last segment equal to `N`
is accepted: writing starts at `N + 1`, as after a crash between writing a
checkpoint and deleting the segments it covers. To fix the directory, keep
the checkpoint, move every `chunk_snapshot.*` directory out of the data
directory, move every segment out of the WAL directory (replay skips them
all), and create an empty segment file `N + 1`. Writing at `N + 1` next to
the old segments would leave a gap, which Go and `Db` refuse ("segments are
not sequential").

Head-file names follow Go's numeric map: the last lexicographic alias wins and
names overflowing `u64` are ignored. Headers are checked before body loading;
an empty final positive-sequence file is omitted virtually. Framing/CRC damage
discards the failing head file and later files in memory. An in-order sequence
error discards all persisted head files. Recovery rereads only the valid prefix
once and replays WAL/WBL, preserving cancellation, resource limits and non-EOF
I/O failures. `ReplayStats::discarded_head_files` reports body-recovery discards;
`ReadOnlyDb::replay_stats()` exposes these after lazy replay succeeds. `Tsdb`
and `ReadOnlyDb` change no data file. A writable `Db::open` deletes the
discarded files, newest first, with every numeric alias of them, like Go's
`removeCorruptedMmappedChunks`, and reuses their names. See the
[recovery oracle](../../../testdata/tsdb/HEAD-RECOVERY.md).

Replay applies persisted block/checkpoint cutoffs, series references and
generations, tombstone intervals, and WBL mmap markers. It avoids replaying
in-order samples already represented by persisted chunks and skips repeated or
non-increasing in-order samples. Out-of-order samples follow the separate WBL
path. Like Go's WBL replay, whose `memSeries.insert` m-maps every out-of-order
head chunk it fills, a writable `Db::open` writes the chunks replay sealed to
`chunks_head` before any other chunk; only their order across series can
differ, as Go replays series in parallel. A WBL marker into a lost newest head
file, whose sequence is reused, then names chunks holding the same samples, as
in Go (#139). Like Go, an opening with a larger `out_of_order_cap_max` after
such a loss seals at other boundaries, and the old marker can then drop
samples.
Blocks marked as originating from out-of-order, stale or selected series
do not advance the ordinary in-order replay cutoff.

A replay cutoff selects retained head chunks and filters incoming WAL samples;
it does not delete prefixes of retained chunks. Their samples follow the query
range and tombstones, or the optional untrimmed-chunk hint. The
[cutoff oracle](../../../testdata/tsdb/untrimmed/README.md) verifies this distinction
with a persisted block ending inside a retained head chunk.

Unknown record types and unavailable series definitions are counted and skipped.
High-level replay also skips empty records. Histogram replay accepts exponential
schemas `-9..=52` and custom schema `-53`; other schemas are counted and skipped.
Low-level record decoding applies the same schema policy as Go: reduce schemas
9–52 to 8 and skip unknown schemas. Replay counts unknown schemas when decoding,
before series lookup and cutoff filtering. WBL replay consumes sample and mmap-marker records; its other
record types are counted as skipped rather than treated as WAL definitions.

`Tsdb::replay_stats()` exposes loaded checkpoint/WAL/WBL record counts,
retained head series/chunks/samples, effective cutoff, metadata/exemplar counts
and reasons for skipped data. These are replay observations, not a count of all
samples the combined block/head query will emit.

`ReplayStats::wal_replay_status` is the final Go `WALReplayStatus` that
`DB.Open` reports: `min` is the checkpoint index (or 0), `max` includes the
empty segment Go's writable WAL creates before replay, and a WBL holding data
replaces it with the WBL range. It is `None` for `ReadOnlyDb`, whose Go
counterpart does not expose it. Like Go, `Tsdb::open` fails when replay would
open a missing `%08d` segment name: segments starting above 0 without a
checkpoint, or unpadded/signed names. `checkpoint.*.tmp` entries are ignored
because Go deletes them before replay. `ReadOnlyDb` replay applies Go
`DBReadOnly`'s checks instead: temporary checkpoint files are errors, and so
is a `wbl` directory without segments. After a virtual repair, `current`
is the last segment read completely, as in Go. See the
[WAL tooling oracle](../../../testdata/tsdb/wal-tooling/README.md).

## Chunk snapshots

`ReplayOptions::enable_memory_snapshot_on_shutdown` (default false) mirrors
Go's `EnableMemorySnapshotOnShutdown` for loading; `DbOptions::enable_memory_snapshot_on_shutdown`
also writes Go-compatible `chunk_snapshot.N.M` directories on clean shutdown
and removes older snapshots (splitting aggregate tombstone and exemplar records
to stay within `ReplayOptions::max_record_bytes`, skipping publishing a
replacement when reloading it would be incompatible with the startup replay
configuration — including `max_record_bytes`, `max_head_bytes`, and exemplar
window/capacity — when live WAL series aliases exist, or when a higher
allocated series reference was removed from memory so reopening cannot reuse
that reference, while keeping any snapshot loaded at startup). `Tsdb` then restores the newest
`chunk_snapshot.N.M`: series with references, open head chunks, tombstones,
exemplars and the last series ID. It replays a checkpoint only if it is not
older than segment `N`, then the WAL from segment `N` after byte `M`, then the
WBL. Restored head chunks follow Go's appender: a later sample always cuts a
new chunk, histogram cuts compare with the restored appender, and replay skips
samples at `t <= min(covered_max, 0)` (preserving Go's `mmMaxTime = 0`
head-bound behavior when covered chunks end at or above zero while still
accepting negative-timestamp samples newer than a negative-timestamp snapshot).

Loading writes and deletes nothing. A snapshot whose segment is beyond the WAL
is reported as `Outdated` and ignored. With the option, a writable `Db::open`
then deletes every `chunk_snapshot.N.M` directory, like Go's `Head.Init`
calling `DeleteChunkSnapshots`, and ignores failures as Go only logs them;
`Tsdb` and `ReadOnlyDb` leave them. Kept, the snapshot would load once the WAL
reached its segment and skip the segments written meanwhile. Any loading error,
including checksum damage, torn or unknown records, undecodable chunks and a
non-directory `chunk_snapshot.*` entry, falls back to full WAL replay as in Go
(`Invalid`). Head chunk recovery drops a loaded snapshot (`Discarded`). Both
resets also drop the bound left by Go's pre-Init truncation, with or without
the option. Resource limits, cancellation and deadlines still fail opening.
Head statistics follow Go: restored last values count in `num_stale_series`
and `num_native_histogram_series`, and snapshot tombstones without a series
count in `tombstones_total`. Go's reset keeps the stale-series gauge, so stale
series loaded by a failed or discarded snapshot stay counted.
`ReplayStats::chunk_snapshot` reports the selection. `ReadOnlyDb` ignores the
option: Go DBReadOnly never loads snapshots. See the
[snapshot oracle](../../../testdata/tsdb/chunk-snapshot/README.md).

## Queries

`Tsdb::querier(start..end)` uses the same half-open millisecond ranges, matcher
semantics and shared `QueryOptions` as block/store queries. It offers `select`,
`select_selector`, `label_names` and `label_values`, with sharding hints for
selection (with the head participating, only when
`ReplayOptions::enable_head_sharding` is set) and result limits for discovery. Persisted chunks are selected by
metadata, including empty sample iterators; payload errors arrive during sample
iteration. In-order WAL tails and scalar WBL tails use reconstructed chunk bounds. Discovery reads metadata, including tombstoned series, when the query
overlaps a source's overall bounds. Head bounds follow Go's startup block
truncation and WAL replay behavior. Out-of-order-only ranges do not widen head
label discovery in Go's DB wrapper. Head label matching scans retained series;
block selection uses index postings. See [label discovery](discovery.md).

Each `TsdbSeries` exposes `labels()`, `source_count()` and `samples()`. Equal
label sets are grouped and samples merge chronologically using the same
timestamp-only chain as Store. There is no fixed head/block priority. Within the
head, selected persisted in-order/OOO chunks and
reconstructed WAL/WBL runs form overlapping composites before range or whole-group
tombstone filtering. Each composite uses Go's timestamp-only heap order. Duplicate
winners can change with the selected chunk set and seek state, so replay cannot
deduplicate globally or assign a fixed tail priority. The
[mixed-head oracle](../../../testdata/tsdb/mixed-head/README.md) compares 18,144
queries, 156,372 full sample tuples and 110,976 seek steps per backend.
The complete value and start timestamp travel together, including type changes.
The outer series and sample heaps now match 4,608 direct
[source-merge queries](../../../testdata/tsdb/source-merge/README.md), including
337,708 complete sample tuples and 233,728 consuming seek steps per backend.
The nested head seek preserves its current composite state.

`TsdbSamples::seek(timestamp)` consumes and returns the first remaining
surviving sample at or after the target. It never rewinds. Tombstones and query
limits still apply. Chunk decoding is lazy, so a later malformed chunk may
produce an error after earlier valid samples; fallible iterators return an
error once and then terminate.

Metric metadata is decoded and counted. The pinned Go TSDB retains it privately
for appender updates and has no public metric-metadata reader counterpart.
Exemplars
are retained when `ReplayOptions::max_exemplars` is nonzero and queried through
`Tsdb::exemplar_querier`. The checkpoint/WAL cutoff and reference aliases apply;
WBL exemplars are ignored. Retention uses a global ingestion-order ring, with
per-series timestamp ordering and optional lateness. Accepted exemplars can
preserve otherwise empty series during startup GC. See
[exemplar semantics](exemplars.md) for duplicate and query behavior.

## Histogram and ST semantics

Scalar values preserve IEEE 754 bits. Histogram values retain integer or float
counts and optional start timestamps. Exponential schemas 9–52 reduce to 8
by merging buckets, with exact Go integer wrapping and floating addition order.
Known schemas -9 through 8 and custom schema -53 keep their resolution. Unknown encoded start timestamp zero becomes `None`.

Persisted chunks use the chunk decoder's reset-hint and stale-value projection.
Low-level WAL decoding retains the explicit hints present in its records.
In-order histogram replay detects resets, reconciles bucket layouts and cuts
chunks using encoded byte length, time prediction and Go's minimum sample count.
Re-encoding a layout can add zero buckets to earlier samples. First counter
samples expose unknown, later samples not-reset and gauges retain their type.
`ReplayOptions::store_histogram_start_timestamps` defaults to true; set false to
match classic Go histogram encoding and discard histogram start timestamps.
Go configures histogram ST encoding separately from general ST storage.

Direct queries over reconstructed in-order tails retain chunk-derived hints across range trimming,
tombstones and seek, as Go does. Merged-source paths conservatively clear
counter hints on source changes and seek; broader merge equivalence remains
under audit. OOO composites preserve consecutive-cursor hints and clear them
when switching cursors or seeking ahead; single OOO chunks preserve decoded hints. The
[histogram replay oracle](../../../testdata/tsdb/histogram-replay/README.md) records
exact values, layouts, hints, chunk bounds/lengths and direct consuming seeks.

Scalar stale WAL markers use the latest in-order sample type, including a
persisted head chunk when no tail exists. A preceding integer or float histogram
produces the corresponding empty histogram stale marker with unchanged ST and
stale sum bits. An ordinary scalar switches the type back to scalar; out-of-order
samples do not change the in-order type.
Go rebuilds chunks during replay. In-order histogram reconstruction now resolves
the counter fixture's former ten hint differences. Reserved-schema projection now matches the
[chunk/record/query oracle](../../../testdata/tsdb/histogram-projection/README.md).
Broader source-merge semantics remain under audit.

## Limits and errors

`Tsdb::open_with_options` accepts `ReplayOptions`:

- `out_of_order_cap_max` defaults to 32 and accepts 1 through 255; it controls
  replay chunk cuts and marker handling.
- `max_record_bytes` defaults to 64 MiB. It caps each encoded WAL record,
  decompressed WAL record, Zstandard window and encoded head chunk. Go's
  `wlog.Reader` has no such cap, and a Go commit logs all its new series in
  one record, so a large Go commit can exceed it. `DbOptions::default()` sets
  it to `usize::MAX`: `Db` commits do not split records either, and a cap would
  make the next open refuse what `Db` wrote. Head truncation reads the WAL
  into checkpoints without a cap, including the first record of the previous
  checkpoint. Zstandard windows stay capped at 64 MiB whatever the record cap.
  A head chunk frame that claims more than 64 MiB, or more bytes than its file
  holds, is corruption: replay discards that file and the later ones, as for a
  checksum mismatch.
- `max_head_bytes` optionally caps conservatively accounted replay working
  storage, including retained chunk bytes, labels, references and sample state.
  Opened block indexes and temporary record decoding are excluded; the latter
  is bounded separately by record size. Conservative accounting may reject a
  workload whose actual live allocations would fit.
- `cancellation` and `deadline` are checked cooperatively during loading and
  replay. They cannot interrupt an active filesystem read or decompression call.

Record limits bound individual buffers, not their combined peak. Encoded data,
decoded output and decompressor workspace may coexist. Replay and query budgets
are separate allowances; neither measures process RSS. Query limits also
exclude the already opened database and caller-retained outputs.

Errors include malformed versions/encodings, invalid fragment order,
truncation, CRC failures and explicit budget exhaustion. WAL/WBL corruption
that Go `DB.Open` repairs ends `Tsdb` replay instead (see above). Error paths leave
TSDB data untouched and release any acquired directory lock. Lock-file cleanup
is best-effort, including when replay fails.

## Low-level WAL access

`WalReader<R: std::io::Read>` implements
`Iterator<Item = Result<Vec<u8>>>`. It reads 32 KiB pages with seven-byte record
headers, validates CRC32C and joins full/first/middle/last fragments. It supports
uncompressed, raw Snappy and Zstandard compression. Padding must contain zeros;
partial headers, payloads or padding and torn records are errors. It rejects
reserved/conflicting compression flags and compression changes within a record.
Zstandard processing consumes all concatenated/skippable frames and checks
content sizes, window bounds and content checksums.

The input starts at a segment boundary. Use `WalSegmentsReader` for directory
ranges. `get_ref()` exposes the underlying reader. `new` uses the 64 MiB default;
`with_max_record_bytes(reader, limit)` overrides it. `offset()` reports consumed
source bytes, including framing and padding. Returned records own their bytes.

`decode_record(&payload)` returns an owned `WalRecord`, supporting types 1–14:
series, scalar/histogram/ST samples, tombstones, exemplars, metadata, mmap
markers and checkpoint replay cutoffs. Unknown types produce `Unknown`.
Unlike high-level replay, this standalone decoder rejects an empty payload.
It performs no series lookup, replay filtering or cutoff handling.

```rust,no_run
use std::{fs::File, io::BufReader};
use prometheus_tsdb::{Result, WalReader, decode_record};

fn main() -> Result<()> {
    let source = BufReader::new(File::open("snapshot/wal/00000000")?);
    for bytes in WalReader::new(source) {
        let bytes = bytes?;
        if !bytes.is_empty() {
            println!("{:?}", decode_record(&bytes)?);
        }
    }
    Ok(())
}
```

### Directory tooling

These follow Go `tsdb/wlog` and only read:

| Go | Rust |
| --- | --- |
| `Segments`, private `listSegments` | `wal_segments` (`None` for Go's `-1, -1`), `wal_segment_refs` |
| `LastCheckpoint` | `last_wal_checkpoint` (`None` for `ErrNotFound`) |
| `ReadMinValidTime` | `read_min_valid_time` |
| `OpenReadSegment`, `Segment.Index/Dir` | `WalSegment::open`, `index`, `dir` |
| `SegmentRange`, `NewSegmentsReader`, `NewSegmentsRangeReader`, `NewSegmentBufReader` | `WalSegmentRange`, `WalSegmentsReader::open`, `open_ranges`, `new` |
| `Reader.Segment`, `Reader.Offset` | `WalSegmentsReader::segment`, `offset` via `WalReader::get_ref` |

Segment names parse like Go `strconv.Atoi`: signs and leading zeros are
accepted, other names are ignored, and directories or symlinks count. Indexes
must be consecutive. Checkpoint entries must be directories, even with a
non-numeric suffix. Range readers open every selected file up front and pad
each segment ending inside a page with zeros, as Go does. `None` bounds are
Go's negative open bounds. `segment()` is `None` without segments, where Go
panics.

```rust,no_run
use prometheus_tsdb::{Result, WalReader, WalSegmentsReader, last_wal_checkpoint};

fn main() -> Result<()> {
    if let Some(checkpoint) = last_wal_checkpoint("snapshot/wal")? {
        let mut records = WalReader::new(WalSegmentsReader::open(&checkpoint.path)?);
        while let Some(record) = records.next() {
            let segment = records.get_ref().segment();
            println!("{segment:?}: {} bytes", record?.len());
        }
    }
    Ok(())
}
```

## Block eligibility before replay

Database opening excludes deletable blocks and parents replaced by loadable
children before calculating head retention. A high-maximum obsolete block must
not suppress valid WAL samples. Discovery validates index/tombstone/segment
headers before a child can replace its parents. Invalid metadata and replaced
corrupt blocks are exposed through `Tsdb::store().open_warnings()`; unreplaced
corruption fails opening and releases the root lock.

Legacy metadata-v2 headers are interpreted without file writes. The
[eligibility oracle](../../../testdata/tsdb/block-eligibility/README.md) covers 147
layouts and 3,216 direct Go queries, including six WAL cutoff cases. Input bytes
remain unchanged through successful and failed opening. Time/size retention
policy remains unimplemented. The separate `ReadOnlyDb` handle now uses Go's
query-dependent startup policy; see the read-only audit
for its default encodings, lazy replay and remaining parity work.

Head cutoffs reuse the normalized compaction metadata already loaded by the
store. They do not reopen a path derived from the metadata ULID: directory names
can differ, and duplicate/null JSON fields must retain Go's decoded meaning.
The [metadata oracle](../../../testdata/tsdb/METADATA.md) adds eight WAL cutoff cases
within 83 identity/discovery layouts.

## Evidence and examples

Local Linux validation with the CI-pinned Rust 1.99.1 passes 305 unit tests,
490 tests in the default full suite and 548 with all features, with one
subprocess helper ignored when run directly. Block tombstone validation also passes
354 selected release tests (305 units and 49 integrations); see its
validation record. The earlier label-hint change passed
all 303 release unit tests and 28 targeted release integrations for discovery,
label hints, scored search, head indexes/discovery, Store and TSDB queries.
The earlier metadata milestone passed 66 release integrations and the
merged-query milestone passed 70. Strict all-target Clippy in both feature
modes, strict rustdoc and formatting also pass. macOS/Windows jobs have not
been run locally.


The reference implementation was inspected at Prometheus commit
[`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`](https://github.com/prometheus/prometheus/tree/bd517f6636ce1b6263dada9dfecb3fe92c84d96f):
`tsdb/wlog/reader.go`, `tsdb/record/record.go`, `tsdb/chunks/head_chunks.go` and
head replay code. [Go-written framing fixtures](../../../testdata/tsdb/wal-framing/README.md),
record-decoder fixtures and [complete-directory fixtures](../../../testdata/tsdb/tsdb/README.md)
provide differential evidence. Malformed-file tests check failure boundaries
and verify that repeated successful or failed opens do not modify TSDB data.
Lock tests cover contention and release independently of data-file checks.
[The Go lock interoperability helper](../tools/check-lock-interop.go) verified
Linux contention in both directions between Go and Rust, plus recovery from a
killed holder leaving a stale file. Windows/macOS runtime interoperability has
not been verified locally.
The [Go test mapping](test-parity.md) records covered counterparts and remaining
gaps without claiming equivalent coverage of the entire Go TSDB test suite.

Run the [full-directory example](../examples/tsdb.rs):

```sh
cargo run --example tsdb -- testdata/tsdb/tsdb/st
```

This is a synchronous data reader for supported persisted formats, with
exclusive directory ownership during its lifetime. It does
not provide live ingestion, refresh, compaction, automatic repair, writing or
PromQL evaluation. Block writing remains planned separately.
