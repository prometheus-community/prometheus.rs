# Go DBReadOnly queries and file helpers

Generated against Prometheus `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`
with Go 1.26.10. These fixtures exercise the separate `OpenDBReadOnly` API,
whose head options, block eligibility and query-dependent replay differ from
writable `tsdb.Open`.

`read-only.jsonl.zst` contains 17 input configurations and 4,284 queries.
Inputs reuse the scalar/histogram/OOO replay, full-directory, source-merge,
head-index and mixed-head fixture trees. The generator copies each source to a
private temporary directory. Each sample or chunk query opens and closes a
fresh Go read-only handle, avoiding repeated hard links in a reused sandbox.
The query windows, selection overrides, trimming flags, series-only hints,
limits and shards cover 21,612 selected series across the two query APIs,
39,301 exact encoded chunks and 431,874 complete sample tuples per Rust backend.
Histogram fields and every floating-point value are compared by their bits.
Repeated chunks and sample tuples are interned into per-configuration pools.

The cases include 1,068 selection errors (checked through each query API) and
36 chunk/sample iterator errors.

The Rust test keeps one immutable `ReadOnlyDb` per configuration. Its broad
first query loads the head; later narrow queries check that cached data does
not bypass Go's query-end gate. Both buffered and mmap constructors run the
same assertions. Selection errors include Go's disabled head sharding; blocks
can still accept shard hints when no head reader participates.

`read-only-api.json` has 48 file-layout/query cases and five `LastBlockID`
cases. It checks healthy deletable parents, nonmonotonic block ends, missing,
empty and malformed WAL, empty/short/corrupt head headers, reserved bytes,
file gaps, last-file virtual removal, numeric aliases, shadowed numeric
directories and ignored overflowing names. Helper cases cover zero timestamps,
maximum timestamps, case-sensitive tie ordering and ULID-named ordinary files.
Rust additionally checks direct block access, exclusive lock ownership,
unchanged data-file contents and earlier queries after successful/failed replay.

Regenerate from the pinned Prometheus checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-read-only-fixtures.go /path/to/prometheus.rs /tmp/read-only.jsonl
zstd -f /tmp/read-only.jsonl -o /path/to/prometheus.rs/testdata/tsdb/read-only.jsonl.zst
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-read-only-api-fixtures.go /path/to/prometheus.rs /tmp/read-only-api.json
```

[Provenance](read-only-provenance.json) records 203 local and seven Go source
hashes. Two independent query generations agree after interning repeated sample
tuples; the two API generations are byte-identical.

The fixture does not establish full parity. A separate
[449-layout oracle](READ-ONLY-LAYOUTS.md) now covers equal-minimum ordering,
cyclic/duplicate identities, direct block errors and scalar label discovery/search.
Richer-label and combined-head discovery need broader read-only evidence.
Persisted-head body recovery now has a separate [Go oracle](HEAD-RECOVERY.md)
covering both database entry points and all six codecs.
Huge numeric file sequences beyond the reader's 32-bit references remain a
separate boundary. Go sandbox/hard-link permissions and live rereads are not
reproduced: the Rust handle locks and caches an immutable directory view.
