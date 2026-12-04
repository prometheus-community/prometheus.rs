# Metadata decoding and database identities

These oracles use Prometheus `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, Go
1.26.10 and the pinned `oklog/ulid/v2` v2.1.2. Generators invoke official JSON,
block-opening and database-query APIs. Rust tests require no Go installation.

## Metadata JSON

`generate-metadata-fixtures.go` feeds raw bytes to `json.Unmarshal` into
`tsdb.BlockMeta` and writes the same bytes into a private copy of the query
block before calling `tsdb.OpenBlock`. Expected normalized metadata, opening
acceptance and total block size all come from Go.

4,881 cases compare complete metadata, 615 decoding failures, 627 opening
failures and the original on-disk size of every successful open, for buffered
and mapped Rust backends. Coverage includes missing/null fields, integer bounds,
signed versus unsigned negative zero, fractional/exponent rejection, duplicate
fields and objects, case-insensitive keys, Unicode case folding, unknown values,
malformed UTF-8, unpaired UTF-16 escapes, nesting through Go's 10,000-level limit,
and every ASCII byte at each of the 26 ULID positions.

Repeated arrays preserve earlier elements when decoding into an existing Go
slice, including data beyond a temporarily shortened length. The corpus shrinks
and grows parent arrays of lengths 1–39, including empty-array resets. Null
scalars preserve earlier values; null arrays clear them. Missing ULIDs become
the zero identifier. ULID text uses Go's non-strict decoder, which normalizes
lowercase and has a pinned, unchecked mapping for invalid alphabet bytes.
Directory names use the separate strict parser.

`BlockMeta::from_json` supplies Go's Unicode replacement behavior while keeping
valid input borrowed during preprocessing. Direct Serde deserialization follows
the supplied parser's Unicode policy. The streaming visitors merge objects and
retain slice backing values only during decoding; no generic JSON DOM is built.
The `arbitrary_precision` Serde JSON feature preserves integer tokens such as
signed `-0` while rejecting fractions/exponents for integer fields. Metadata
versions and `ErrorKind::UnsupportedVersion.version` use `i64`, matching the pinned
64-bit Go reader. Opening still validates supported versions separately.

Go accepts reversed metadata bounds when opening a block; Rust now does too.
Query range validation remains separate. Unknown extension fields are ignored;
this is not a lossless metadata rewriter.

## Directory discovery and replay cutoffs

`generate-metadata-store-fixtures.go` creates private directories from the
existing block-order templates and calls real `tsdb.Open`, `Blocks` and
`Querier`. Its 83 layouts cover lowercase/mixed-case directory names, invalid
names, directory/metadata identity differences, repeated metadata IDs, equal
time bounds, deletions, ancestry and corruption. Eight layouts replay the
existing eligibility WAL to test head cutoffs after duplicate/null compaction
hints and metadata-v2 interpretation.

Two layouts fail with unreplaced corruption. The Go corpus contains 324 queries
and 1,584 exact scalar/ST/time tuples. Per Rust backend, `Tsdb` checks all 324;
`Store` additionally checks the 292 block-only queries and 1,332 tuples. Tests
compare actual directory order, canonical IDs, all labels and values, corrupted
identity sets, and unchanged input files after both successful and failed opens.

The `same-directory-identity` layout requires two names differing only by case.
The Rust tests detect and report a skip for this one layout when the filesystem
cannot represent both directories. All 83 layouts run on the local Linux
filesystem; macOS and Windows execution remains unverified.

Discovery retains directory order before Go's two time-sort passes, permits
repeated or mismatched metadata IDs, and groups corruption and deletion by
normalized metadata identity. Repeated corrupt IDs retain the last directory's
error, matching Go's map overwrite. Diagnostics are sorted by path in Rust.
`Store::from_blocks` keeps its separate documented unique-ID validation and
canonical identity ordering for explicitly supplied handles.

`Block::path` exposes the canonical opening directory. Head replay uses the
already loaded compaction metadata; it no longer reopens a guessed ULID path.
This avoids redundant reads and handles directory/metadata identity differences.

## Regeneration

Run from the pinned Prometheus checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-metadata-fixtures.go /path/to/prometheus.rs /tmp/metadata.jsonl
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-metadata-store-fixtures.go /path/to/prometheus.rs /tmp/metadata-store.jsonl
zstd -q /tmp/metadata.jsonl -o /tmp/metadata.jsonl.zst
zstd -q /tmp/metadata-store.jsonl -o /tmp/metadata-store.jsonl.zst
```

Both generators reproduce byte for byte across two independent runs. Compressed
files decompress identically. `metadata-provenance.json` records input/output,
source and tool hashes. Go only mutates its private temporary copies. Broader
simultaneous component-error precedence, custom retention, separate Go DBReadOnly
behavior and platform execution remain in the reader plan.
