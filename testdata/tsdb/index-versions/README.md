# Index version compatibility

The fixtures pin Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`.

- `v1/` copies the historical upstream `tsdb/testdata/index_format_v1` block,
  including its original index, metadata, tombstones and chunks. It has 102
  series and 102 samples. Symbols and series use absolute byte offsets;
  postings keys are not required to be sorted.
- `v3/` copies this repository's Go-written `xor/` block and changes only the
  index version byte from 2 to 3. The pinned Go reader accepts v3 and uses the
  same decoding paths as v2. This is a reader compatibility fixture, not output
  from a v3 writer or a test of an extended postings table format. It has three
  series and 18 samples after tombstones (21 before).

`expected.json` is exported by the official Go index reader and block querier.
It records series references, labels, chunk metadata, exact scalar bits,
post-tombstone samples and sorted label discovery. Rust tests compare buffered
and mapped reads, postings, matcher queries, finite query memory accounting and
forward seek against those results.

Regenerate from the pinned Prometheus checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-index-version-fixtures.go /path/to/prometheus.rs /tmp/index-versions
diff -r /path/to/prometheus.rs/testdata/tsdb/index-versions/v1 /tmp/index-versions/v1
diff -r /path/to/prometheus.rs/testdata/tsdb/index-versions/v3 /tmp/index-versions/v3
```

The output directory must not exist. No Go runtime is needed for Cargo tests.
The copied historical block is covered by Prometheus's Apache-2.0 license.
