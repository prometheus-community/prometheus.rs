# Postings API oracle

`expected.json.zst` holds direct results from Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` (Go 1.26.11) for the public
postings API in `src/postings.rs`. Tests need no Go installation.

## Combinators

4,013 postings trees (13 fixed, 4,000 seeded random, depth up to 3) built from
`NewListPostings`, `EmptyPostings`, `ErrPostings`, a lazily failing list,
`Intersect`, `Merge` and `Without`. Inputs include empty lists, zero to four
arguments, duplicates within and across lists, and sentinel shortcuts. Each
tree records 1 to 12 `Next`/`Seek` calls (25,882 in total, forward, equal,
backward and past the end) until the first false, `Err()`, and
`ExpandPostings`. 1,260 runs end with an error.

Rust replays Go's calls through its consuming seek: a Go `Seek(t)` that the
current item satisfies returns it without calling Rust. Every Go postings
satisfies this, so the mapping is exact.

`fused` and `fused_expand` repeat the calls with every Go node wrapped to stop
after it first returned false. Rust matches these in all cases and matches raw
Go in all but 5: Go's `Without.Seek` seeks inputs that already ended, which
answer from stale state and can then advance a nested lazily failing input.
Values are identical; only Go's error flag differs.

## PostingsForMatchers

4,932 matcher sets against five sources: a generated v2 block (`block/`), the
existing `query`, `index-versions/v1` and `index-versions/v3` blocks (3,912
cases, buffered and mmap) and a head replayed from `head/wal` through
`Tsdb::open` (1,020 cases). The block and head hold the same 12 label sets,
including indexed empty values, missing labels and Unicode.

Sets cover zero matchers, every single matcher over each label name (plus
`missing` and the empty name) and value (plus `""` and `nope`) for the four
match types, 11 regex patterns including `.*`, `.+` and `""`, 15 targeted
combinations, a 26-matcher set, and 600 seeded random combinations. Results
compare expanded references, a seek sequence and error presence: 174 sets fail
with Go's "unexpected all postings", including early empty results that hide
it.

Regenerate from the pinned Prometheus checkout:

```sh
go run /abs/prometheus.rs/crates/tsdb/tools/generate-postings-api-fixtures.go /abs/prometheus.rs /tmp/postings-api
zstd -19 /tmp/postings-api/expected.json -o testdata/tsdb/postings-api/expected.json.zst
```

`block/` and `head/` are copied from the same output. Two independent runs
produced identical bytes; see `provenance.json`.

Not covered: Go regex set-match fast paths are replaced by full matching
(same selected values); context cancellation; references equal to 0, which Go
treats as an unset cursor and `Merge` drops as a leading value.
