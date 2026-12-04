# Out-of-order histogram replay oracle

`tools/generate-ooo-histogram-fixtures.go` writes official Go WAL/WBL records
and queries private copies using Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. Normal Rust tests need no Go installation.

The input contains 28 OOO series, 5,040 submitted samples and a separate two-point
in-order anchor. Integer and float histogram variants cover regular counters,
gauges, expanding and equivalent layouts, counter resets, schema/threshold
changes, stale runs, 300-bucket layouts, custom bounds, unusual sum bits,
tombstones, interleaved value types and duplicate timestamps. Most streams are
shuffled before replay. Start timestamps change, become unknown and cross the
127-sample encoding transition in large capped chunks.

Eight reopen configurations combine caps 1, 3, 32 and 255 with classic/ST
histogram encoding. Float encoding remains XOR2. Each configuration has 392
queries: 28 series, seven time ranges and both trimming modes. `expected.json`
contains 3,136 direct Go queries and six direct consuming-equivalent seek steps
for each returned series. Go calls `Next` before `Seek` to adapt its current-sample
API. The point dictionary interns complete serialized Go tuples; query and seek
indexes reference those tuples without deriving fields from Rust or other queries.

Buffered and mmap tests compare membership, sample count, timestamps, ST, sample
type, all histogram fields and reset hints exactly. Floating values compare raw
IEEE bits. Go nil slices normalize to empty arrays. There are no value or hint
exceptions. Existing scalar OOO, in-order histogram and presence corpora remain
unchanged.

Replay retains capped sorted runs and normalizes compatible histogram layouts.
OOO encoding cuts at type changes and histogram appender boundaries, without the
in-order byte/time preprocessor. It does not calculate encoded lengths. The active
OOO chunk contributes all encoded runs before overlapping composites are formed;
range and whole-composite tombstone filtering follow. Single-chunk iteration
preserves decoded hints. Composite iteration clears counter hints when the cursor
changes or a seek skips ahead, matching Go's consecutive-iterator state.

Layout growth uses the replay memory budget and cancellation checks. Query
metadata cursors and heap workspace use query reservations and release them on
exhaustion, cancellation or error. Untrimmed OOO histogram queries are supported;
the former blanket unsupported-tail error is removed.

Reproduce from the pinned Go checkout into a fresh directory:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-ooo-histogram-fixtures.go /tmp/ooo-histogram
```

Two independent generations on 2026-11-10 produced identical input and expected
bytes. Replay uses one worker, synchronous head-chunk writes, a 100000 ms OOO
window and both histogram/ST flags together for modern histogram encoding.
`provenance.json` records SHA-256 digests.

This corpus isolates OOO series from in-order data. Broader merge behavior across
persisted input chunks, in-order tails and blocks, and the remaining public
reader APIs still require work. Reserved schemas now have a separate
[projection oracle](../histogram-projection/README.md). Passing this
finite corpus does not establish full reader/querier parity.
