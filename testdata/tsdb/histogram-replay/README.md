# Histogram WAL replay oracle

The generator pins Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. It writes official Go WAL records,
opens private database copies, reads actual head chunks and queries the head
through Go's DB querier. Tests never open the checked-in WAL for writing.

The 26 series contain 4,680 input histograms: integer and floating-point variants
of regular counters, gauges, expanding layouts, resets, schema/threshold changes,
stale markers, large layouts, custom buckets, large layouts with resets, stale
gauges, tombstoned intervals, equivalent split/zero-length spans and unusual sum
bits. Timestamps cross zero. Start timestamps change, become unknown and pass
the mandatory sample-127 transition. Prefix/suffix tombstones cover entire
chunks and omit interior samples.

Four reopen configurations combine classic/ST histogram encodings and chunk
ranges of 500/7,200,000 milliseconds. Go requires both `EnableSTStorage` and
`EnableHistogramSTEncoding` for ST histogram replay. Rust uses
`ReplayOptions::store_histogram_start_timestamps`, default true; choose false
to match classic Go encoding and drop histogram start timestamps.

Unit tests compare all 104 series' chunk bounds, sample counts and encoded byte
lengths. Integration tests compare 1,248 direct Go queries per backend, using
six ranges with trimming on/off. Every selected series and every sample field
is checked, including reset hints, spans, all buckets, custom bounds and float
bits. Each returned series also has six direct consuming-equivalent seek steps.
The generator calls `Next` before each Go `Seek` to match Rust's consuming API.

`expected.json` stores each normalized chunk sample once. Queries and seeks
reference its position plus the exact query-facing hint. Before storing a
reference, the generator asserts every other field against that chunk sample.
Rust verifies the complete reconstructed tuple. Null versus empty Go slices are
normalized to empty arrays; no sample, hint or numeric difference is permitted.

The implementation tracks encoded lengths without creating encoded buffers.
Bucket-layout expansion revisits the active chunk, adding zero buckets and
recalculating its length, matching Go's recoding behavior. Unchanged layouts
need no reconciliation allocation. Temporary bucket state and retained layout
growth use the replay budget. Malformed bucket/span counts and negative gaps
are rejected before expansion.

This work also resolves all 118 former empty-series omissions in the separate
357-case presence oracle and all ten hint exceptions in the counter fixture.
Those tests now compare exactly. Direct Go head queries preserve chunk-derived
hints through range trimming, tombstones and seek; the older blanket clearing
in Rust's direct tail path was too conservative.

Out-of-order histogram reconstruction and untrimmed queries now have their own
[full-field oracle](../ooo-histogram/README.md). Reserved schemas now have a
[projection oracle](../histogram-projection/README.md). Broader source-merge hint
behavior remains under audit. This finite
corpus is not exhaustive mixed-type, extreme-time or malformed-input coverage.

Reproduce from the pinned Prometheus checkout into a fresh output directory:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-histogram-replay-fixtures.go /tmp/histogram-replay
```

Two final generations were byte-identical on 2026-11-10. `provenance.json`
records all digests. Normal Rust tests need no Go installation.
