# Encoded block/head chunk merging

Both generators use Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` with Go 1.26.10. They invoke official
query/merge implementations and do not reproduce their selection or heap logic.
Rust tests consume checked-in compressed JSON Lines without requiring Go.

## Database queries

`tools/generate-merged-chunk-fixtures.go` calls real `DB.ChunkQuerier`. Its
block-only cases use real block chunk queriers and `NewMergeChunkQuerier` with
`NewCompactingChunkSeriesMergerWithFloatEncoding`. Inputs are copied into temporary
directories before opening, so Go cannot modify checked-in fixtures.

73 configurations cover 59 existing scalar/histogram/OOO, alias/zero, mixed-head
and full-directory settings, six additional block/head merge settings, six
block-only settings and two three-block merge settings. Both float encodings,
classic/ST histogram replay and OOO caps 1/32 are included where Go permits the
combination. Go rejects XOR with global ST storage enabled.

Seven source windows, three selection windows and trimmed/untrimmed output
combine with six modes: all series, a metric regex plus series-only/limit-one,
two of three shards, all-series series-only, and limit-three. The explicit empty
name/value Go matcher is the select-all counterpart of Rust's empty matcher list.

Per buffered/mapped backend: 18,396 queries, 90,076 selected series instances,
1,337,883 chunks containing 7,016,659 header-counted samples, and 320 iterator
failures at exact output positions. The 67,588-entry chunk pool is direct Go
output. Tests compare labels/order, bounds, tags, header counts and every payload
byte. They drop selected handles before consuming chunk iterators. Empty results
and failures remain in the oracle without filtering or exceptions.

## Direct compactor

`tools/generate-chunk-merge-fixtures.go` supplies encoded chunks to the real
`NewCompactingChunkSeriesMergerWithFloatEncoding`. Single-source cases bypass
compaction, matching the series-set shortcut. Inputs use official encoders.

500 cases compare 47,262 exact output chunks and ten iterator failures. All six
encodings and both output float defaults combine with one through eight sources,
identical duplicates, unequal tied chunks, connected overlaps, disjoint chunks,
mixed value types and chunks longer than 120 samples. Error cases cover initial
and late source errors, their order, delayed malformed-body errors and preserved
earlier groups; the test only checks that an error follows. Error classes and
their joined order through real block and head queriers are compared in
[merge-errors](merge-errors/README.md). Nonoverlapping malformed payloads remain undecoded.

One case deliberately gives a chunk shorter metadata bounds than its samples,
forcing the encoded remainder back into the heap to overlap a later source
chunk. Another verifies that deduplication compares bounds and bytes without
comparing encoding tags. These cases protect observable Go behavior, including
unusual source metadata, rather than assuming ideal writers.

Local tests additionally verify shared final-output sample/series quotas,
whole-chunk atomic charges, cancellation, source/output byte limits, release of
all working reservations, single-source lack of read-ahead, grouped errors,
series-only behavior, fused/empty/reversed queries, and independent iterator
lifetimes. Output-size rejection is tested with every source below the limit.

## Regeneration

Run from the pinned Go checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-merged-chunk-fixtures.go /path/to/prometheus.rs /tmp/merged-chunks.jsonl
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-chunk-merge-fixtures.go /tmp/chunk-merge.jsonl
zstd -q /tmp/merged-chunks.jsonl -o /tmp/merged-chunks.jsonl.zst
zstd -q /tmp/chunk-merge.jsonl -o /tmp/chunk-merge.jsonl.zst
```

Two independent generations reproduce both JSONL outputs exactly: 30,445,427
database-query bytes and 10,867,918 direct-compactor bytes. Zstandard 1.5.7 outputs
decompress identically. `merged-chunks-provenance.json` records generators,
documentation, input files, compressed outputs and decompressed hashes. Root
lock files are excluded from immutable fixture inputs. Relevant pinned Go
storage/TSDB/histogram/labels/compression/module sources have no worktree diff.

Merged queries preserve source boundaries and compact only connected overlaps.
Shared quotas charge final chunks, while source adapters retain other limits.
This completes the local encoded Store/Tsdb query adapter; generic secondary
backends/warnings, broader malformed/randomized corpora and other Reader/Querier
audit items remain. No ingestion or persisted writing is implemented.
