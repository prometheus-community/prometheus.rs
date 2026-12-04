# Encoded block chunk queries

`tools/generate-block-chunk-query-fixtures.go` invokes Prometheus
`NewBlockChunkQuerier` at commit `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`.
Run from that checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-block-chunk-query-fixtures.go /path/to/prometheus.rs/testdata/tsdb /tmp/block-chunk-query.jsonl
zstd -q /tmp/block-chunk-query.jsonl -o /tmp/block-chunk-query.jsonl.zst
```

Seven existing block fixtures cover index v1/v2/v3, numeric segment ordering,
all six chunk encodings, tombstones, histogram reset/gauge hints, stale runs,
custom buckets and reserved schemas. Ranges include whole blocks, narrow
windows around chunk bounds and gaps between observations. Modes cover range
overrides, disabled trimming, the ignored series-only and selection-limit
hints, all three shards and a metric-name matcher.

The 3,480 queries produce 47,082 selected series, 28,545 chunks containing
153,717 samples, and 440 iterator errors. The errors come from recoding histogram
stale transitions present in the source fixture. There are 18,705 selected
series with no returned chunk, including failures. Tests compare labels and
order, exact encoded bytes, encoding tags, sample counts, inclusive chunk bounds
and the position of every error on buffered and mapped readers. No expected
fields or errors are filtered out. Exact bytes retain more information than
sample-only comparisons, including raw reset headers and encoded resolutions.

Queries use Rust half-open ranges mapped to valid Go closed ranges. Empty Rust
ranges have a separate local test; passing an inverted closed range to Go does
not define an equivalent query. Go's series-only hint applies to sample queries
and is ignored by its chunk querier. Unchanged chunks retain original bytes;
filtered histogram chunks expose Go's normal decoded projection before encoding.

The corpus is compressed JSON Lines with Zstandard 1.5.7. Tests stream one query
at a time through the existing decoder dependency. Two independent generations
and their compressed outputs are byte-identical. The provenance manifest hashes
the generator, source block files, documentation and both output representations.
Relevant Go reader/codec/index sources have no diff from the pinned commit.

Additional Rust tests verify shared atomic sample quotas, cancellation, released
workspaces, encoded-size limits, lazy CRC/body errors, empty/reversed ranges,
unchanged mapped payload borrowing and detachment of filtered payloads. Broader
head/composite and merged-store chunk-query behavior is not covered here.
