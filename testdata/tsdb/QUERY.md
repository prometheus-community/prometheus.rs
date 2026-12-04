# Query interoperability fixture

`query/` contains six series written with the official Prometheus index and
chunk writers. There are 17 raw samples. Tombstones remove all samples from one
series and the middle sample of another, leaving 13 samples across five series.

Labels distinguish a missing `opt` label from an explicitly empty one, alongside
ordinary, newline and Unicode values. One label exists only on the fully deleted
series. A series with sparse timestamps checks that overlapping chunk bounds do
not imply the presence of a sample in the requested interval.

The historical `expected.json` combines six half-open ranges with twenty matcher
sets. Its results were derived from Go value matchers over decoded samples,
not the actual querier. It now supplies only the input ranges/matchers to the
[direct query oracle](MATCHERS.md); Rust tests use the new Go Select results.
The separate [discovery oracle](DISCOVERY.md) calls Go's actual label APIs.
The empty matcher list means all series. Missing labels match as empty strings.
Matchers include equality, inequality, anchored regular expressions, negated
regular expressions and conjunctions, including contradictory same-label terms.

Generated with Prometheus commit
[`0e62286556b1cb798d0afdde11f11689b6cfcd7a`](https://github.com/prometheus/prometheus/tree/0e62286556b1cb798d0afdde11f11689b6cfcd7a)
using Go 1.26.10 on Linux amd64. The generator checks the checkout commit and
requires a new output directory. From that checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-query-fixtures.go /tmp/tsdb-rs-query
diff -r /absolute/path/to/prometheus.rs/testdata/tsdb/query /tmp/tsdb-rs-query
```

Two generations compared byte-for-byte on 2026-11-10. Normal Cargo tests need
only the checked-in fixture, not Go.
