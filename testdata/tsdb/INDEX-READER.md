# Persisted index-reader helper oracle

`index-reader.json` contains 291 direct cases from Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. The four inputs are `query`,
`encodings`, `index-versions/v1` and `index-versions/v3`.

The generator exports symbols and exercises multi-value `Postings`,
`PostingsForAllLabelValues`, `PostingsForLabelMatching`, `SortedPostings`,
`LabelNamesFor` and three-way sharding of each result. Inputs include absent
names/values, the reserved empty label name, explicit empty values, reversed
and duplicate values, and byte-length/value predicates. `SortedPostings` is
an identity adapter in Go's persisted index, including for reversed or
duplicate caller-supplied references. It does not repair arbitrary input order.

Ordered results also have six direct Go seek steps, including backward targets
and exhaustion. Rust seek consumes the returned reference; Go retains a
current item. The generator calls `Next` before each Go `Seek` to compare the
same sequence. Seeking unordered caller input is outside the contract.

Rust compares exact output order, symbol strings, label names, shards and seeks
through buffered and mmap readers. Buffered tests open only the index bytes;
no chunk files are available to the helpers. Independent tests cover empty
indexes, invalid references, malformed labels and checksums, input errors,
fusion, and unions/seeks against a materialized oracle with up to 32 lists.

Rust validates selected postings before returning an iterator. Union output is
lazy, borrowing the index bytes with one heap cursor per nonempty input list.
`label_names_for` validates records and labels without decoding chunk metadata.
Its fallible variant propagates input errors; the pinned Go method omits the
final `postings.Err()` check. Rust sharding remains lazy, whereas Go builds its
filtered result eagerly. These differences matter for malformed input and
error timing; valid results agree in the recorded cases.

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-index-reader-fixtures.go /absolute/path/to/prometheus.rs /tmp/index-reader.json
```

Two complete generations were byte-identical on 2026-11-10. All strings kept
after Go readers close are cloned. `index-reader-provenance.json` records
SHA-256 digests and case counts. These finite cases do not establish exhaustive
malformed-input coverage or public head-index behavior.
