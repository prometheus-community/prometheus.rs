# Actual Go block-opening order

`tools/generate-block-open-fixtures.go` calls `tsdb.OpenBlock` at Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` with Go 1.26.10. Each of its 593 cases
records complete input file bytes and directory entries, an observed opening
error class, and (when opening succeeds) Go's cached size and a chunk lookup.
The generator rejects unclassified errors and panics. The source block is the
existing official Go `query` fixture.

The cross-product varies metadata JSON/version/presence, chunk-segment framing,
index magic/version/presence and tombstone magic/version/checksum. Other cases
cover missing/non-directory/empty chunk directories, numeric directories, zero
length files, index/segment truncation, reserved header padding, multiple failing
segments, numeric filename aliases/gaps/overflow, ignored names, and simultaneous
tombstone version/checksum damage.

## Opening behavior

Both Rust backends now follow these Go phases:

1. Decode and validate metadata.
2. Enumerate numeric segment names in lexicographic order and open each file.
3. Validate segment headers in that order.
4. Open and validate the index.
5. Read and validate optional tombstones.

A missing chunk directory fails opening. An empty directory remains valid;
references to absent segments fail when read. Empty segment/index files fail
opening, matching Go's failed zero-length mappings. Chunk payload CRC and sample
body decoding stay lazy. Reserved segment-header bytes are accepted.

All selected segment files are opened before header errors are returned. For
example, a bad magic in the first segment does not hide an inaccessible or empty
later segment. Buffered Rust remembers the first header error while checking
later file access; it reads only eight bytes from each non-short segment and
allocates no payload buffer. Mmap opens all mappings, then checks their headers.
Both paths release resources on failure. Store and ReadOnlyDb use the same block
constructor, removing their former separate header-validation pass.

Tombstone magic is checked before CRC, and CRC before the version byte. The
combined bad-version/bad-CRC case now returns a checksum error like Go.
Index and segment minimum header lengths are checked before magic/version.

## Evidence and boundaries

Each backend compares 593 opening outcomes, including 574 expected errors and
19 successful cached sizes. Successful cases perform 19 indexed chunk lookups:
13 exact encoding/payload comparisons and six expected lazy errors. Errors are
compared by normalized classes (JSON, I/O, short input, format magic/version and
checksum), not platform-dependent text or paths. Several distinct I/O failures
share a class; this is not a universal error-precedence proof.

Tests snapshot all input files, check that bytes remain unchanged, and remove
private directories after successful and failed opens to exercise resource
release. Existing mmap tests now expect eager header failures while preserving
lazy payload errors and unselected-chunk behavior. Existing metadata, eligibility,
read-only layouts, all codec fixtures and query tests remain separate regressions.

Two independent Go generations are byte-identical. The compressed fixture
reproduces the raw output. [Provenance](block-open-provenance.json) records source,
input and output hashes. Regenerate from the pinned Prometheus checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-block-open-fixtures.go /path/to/prometheus.rs /tmp/block-open.jsonl
zstd -f /tmp/block-open.jsonl -o /path/to/prometheus.rs/testdata/tsdb/block-open.jsonl.zst
```

Reversed tombstone intervals, broader malformed/fuzz inputs and cross-component
errors, live mutation, environmental failures and hosted macOS/Windows execution
remain outside this finite proof. Files must remain immutable for every block
handle's lifetime. Full Reader/Querier parity remains active.
