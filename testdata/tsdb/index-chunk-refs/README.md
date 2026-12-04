# Repeated chunk references

`index` is written by the Go index writer at Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. Its two series repeat a chunk
reference (`8, 8, 8` and `16, 16, 24`). The writer rejects decreasing
references but accepts equal ones, so the record holds zero reference deltas.
`expected.json` is what the Go index reader decodes from it.

There are no chunk files: the test opens only the index bytes.

Regenerate from the pinned Prometheus checkout:

```sh
GOWORK=off go run /path/to/prometheus.rs/crates/tsdb/tools/generate-index-chunk-ref-fixtures.go /tmp/index-chunk-refs
diff -r /tmp/index-chunk-refs /path/to/prometheus.rs/testdata/tsdb/index-chunk-refs
```

`diff` reports only this README. The output directory must not exist. Two
generations were byte-identical on 2026-11-30.
