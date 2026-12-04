# Persisted-head recovery from actual Go queries

Both generators run against Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` with Go 1.26.10.
Every Go sample/chunk query receives a fresh damaged private copy. Rust queries
both `Tsdb` and `ReadOnlyDb` through buffered and mmap constructors, retaining
one immutable handle across each configuration's query windows.

`head-recovery.jsonl.zst` contains 464 configurations and 2,784 queries. Each
configuration records its complete head/WAL/WBL input bytes. Three persisted
files each contain two scalar chunks. Persisted values differ from WAL values,
so comparisons distinguish retained chunks from reconstructed samples. Cases
vary block cutoff, in-order/OOO chunks, complete versus series-only WAL, and WBL
mmap markers. They include:

- Checksum damage in the first, middle and final files, including damage after a
  valid chunk within the failing file.
- Short frames, payloads and trailing bytes; exact 34-byte framing boundaries.
- Zero series/time terminators with nonzero encoding or later bytes.
- Unknown encodings, reversed metadata bounds, and overlapping chunks within
  and across files. Compacted chunks are skipped before order checking.
- Unfinished/overflowing and redundant length varints; truncated 32 MiB claims.
- Last-file empty repair, malformed headers, gaps, numeric aliases, overflowing
  names, and a corrupt body followed by a malformed later header.

There are 240 opening/query errors, 1,898 selected series, 11,816 scalar samples
and 4,318 exact encoded chunks per backend. None of the Go cases panicked.

`head-recovery-modern.jsonl.zst` adds 22 configurations and 132 queries. It
modifies an actual CRC covering each distinct encoding found in four existing
input trees: `tsdb/st`, `tsdb/legacy`, `mixed-head/input`, and
`tsdb/counter-hints`. All six codecs occur. Both trimmed and untrimmed results
compare labels, every scalar/histogram field and floating-point bit, and exact
encoded chunk bytes. This adds 11,964 samples and 1,756 chunks per backend.

The Go DB options and Rust `Tsdb` replay options use classic XOR and histogram
encoding without ST for reconstructed tails, matching Go DBReadOnly defaults.
Persisted chunks retain their recorded encodings. Ordinary Rust `Tsdb` defaults
remain unchanged; `ReplayOptions::read_only()` selects the oracle's policies.

## Recovery and resource guarantees

Head headers are validated before body recovery. A framing/CRC failure discards
the whole failing file and later files. An in-order sequence callback failure
has no Go file index and discards all persisted head files. Recovery rereads
only the valid prefix once, then replays WAL/WBL. All discards are virtual.
Unknown encodings are skipped after checksum validation. Go's five-byte length
lookahead returns `(0, 0)` for an unfinished varint; CRC determines whether that
frame is recoverable. A zero series/min/max prefix ends scanning when sufficient
framing bytes remain, without checking later padding.

Rust independently verifies unchanged files, discarded-file diagnostics,
cancellation/deadlines, record/head byte limits, and release of tentative replay
accounting before rereading the prefix. A non-EOF I/O failure remains an error.
The truncated 32 MiB claim recovers with a 32 KiB head workspace limit; it does
not allocate the claimed payload. `ReplayStats::discarded_head_files` counts
files discarded by body recovery, excluding empty-last-file repair.
`ReadOnlyDb::replay_stats()` is `None` until replay succeeds.
The allocation check
records about 47 KiB per open for healthy, CRC-damaged and truncated large-claim
inputs, with reproducible workload extraction.

## Reproduction and limits

From the pinned Prometheus checkout, use fresh output names:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-head-recovery-fixtures.go /path/to/prometheus.rs /tmp/head-recovery.jsonl
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-head-recovery-modern-fixtures.go /path/to/prometheus.rs /tmp/head-recovery-modern.jsonl
zstd -f /tmp/head-recovery.jsonl -o /path/to/prometheus.rs/testdata/tsdb/head-recovery.jsonl.zst
zstd -f /tmp/head-recovery-modern.jsonl -o /path/to/prometheus.rs/testdata/tsdb/head-recovery-modern.jsonl.zst
```

Two independent runs of each final generator are byte-identical. See
[provenance](head-recovery-provenance.json) for source/input/output hashes.
The existing read-only oracle additionally checks 4,284 ordinary queries.

This is finite recovery coverage, not a full parity claim. Numeric file IDs
beyond 32-bit head references, platform execution, broader error precedence and
malformed/fuzz inputs remain. Cancellation and explicit resource limits can
reject inputs that Go accepts. The Rust reader never performs WAL repair,
snapshot-file recovery, compaction or filesystem publication.
