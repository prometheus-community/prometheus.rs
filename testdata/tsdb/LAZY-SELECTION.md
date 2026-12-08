# Lazy series-selection oracle

`lazy-selection.json` records 48 direct Go queries against Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`: Block, merged Store and full Tsdb,
two query ends, four limits, and corruption in the first or last visible series.

The generator copies the `query` fixture twice, with distinct block ULIDs. It
finds the record through Go's index postings and flips one checksum byte after
that series record. It records the byte offset, emitted `id` values and whether
iteration ended with an error. The ordinary five-series query yields four
series before failing on the final corrupted record. Merged limits of one or
four suppress that later error. Direct block queries ignore the optional limit.
Corruption in the first visible series fails before any output in every mode.

Rust tests reproduce the exact byte mutations and compare output order and
error position through buffered and mmap readers. Construction succeeds;
errors are delivered by iteration and fuse the iterator. No sample payloads
are needed for these tests. Separate heap tests cover source precedence and
deduplication across up to sixteen cursors, cancellation, candidate-memory
failure and complete reservation release after a limit.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-lazy-selection-fixtures.go /absolute/path/to/prometheus.rs /tmp/lazy-selection.json
```

Two complete generations were byte-identical on 2026-11-10. Returned Go label
strings are cloned before readers close; databases use private copies.
`lazy-selection-provenance.json` records SHA-256 digests. These finite cases do
not establish exhaustive malformed-input behavior. Matcher postings remain
materialized before lazy series iteration.
