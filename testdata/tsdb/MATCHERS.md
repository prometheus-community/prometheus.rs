# Query matcher oracle

`matchers.json` contains 4,173 cases from Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. It calls `PostingsForMatchers`
and actual `Select` APIs, rather than deriving matches with `Matcher.Matches`.

Each source has 1,351 cases: an empty query, 36 individual predicates, all 1,296
ordered pairs, and 18 triple permutations. Sources are the query block, a Store
equivalent containing that block, and the reopened `tsdb/discovery` WAL/WBL
fixture. Block cases record raw postings, including tombstoned series. Query
results preserve labels, timestamps and exact float bits. All these full-range
series and samples match Rust, with buffered and mmap access.

Rust's empty matcher list means all series. The generator maps it to Go's
explicit all-postings matcher, `labels.MatchEqual, "", ""`. This is an API
convenience; calling Go `PostingsForMatchers` with no matchers returns no series.

The final 120 cases reuse the original query fixture's ranges/matchers and call
Go `Select`. They preserve 59 series with empty sample iterators: 43 in `1..10`
and 16 in `10..11`. Go selects overlapping, not wholly deleted chunks without
probing samples. Rust now selects these series too; all cases compare complete
series sets and samples without normalization. The [broader presence oracle](PRESENCE.md)
records remaining reconstructed-tail chunk-boundary differences.

Reproduce from the pinned Go checkout with Go 1.26.10:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-matcher-fixtures.go /absolute/path/to/prometheus.rs /tmp/matchers.json
```

Two independent generations compared byte-for-byte on 2026-11-10. The relevant
tracked Go `tsdb`, `model/labels` and `storage` sources matched the pinned commit.
Returned strings are cloned before closing mapped readers. Normal Rust tests
need only the saved fixture, not Go.
