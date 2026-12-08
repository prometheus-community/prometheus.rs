# Label discovery oracle

`discovery.json` contains 7,560 direct Go query results: seven sources, eighteen
half-open time ranges, twenty matcher combinations and three limits (0, 1, 3).
Each case checks names and six requested value labels. Go queries use inclusive
ends converted from the Rust ranges and `LimitSmallest: true`.

Sources include the existing query block through `NewBlockQuerier`, a one-block
store equivalent that selects the block by its metadata range, and reopened
copies of the ST, legacy, semantic, checkpoint and discovery head directories.
The oracle calls `LabelNames` and `LabelValues`; it does not derive labels from
sample query output. Returned strings are cloned before closing Go mmap-backed
readers, because retaining the slices alone does not preserve their storage.

`tsdb/discovery` is written by official Go WAL/WBL encoders. It contains an
explicit empty label, a missing label, a tombstoned series, an unused definition,
and an out-of-order-only series. In-order bounds are 200–400; out-of-order
samples extend to 100 and 500. This distinguishes metadata time gating from
actual sample presence and checks startup garbage collection.

Pinned Prometheus commit: `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`.
Run from that checkout with Go 1.26.10; the output directory must not exist:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-discovery-fixtures.go /absolute/path/to/prometheus.rs /tmp/discovery-output
```

Copy `discovery.json` into this directory and `discovery-head` into
`tsdb/discovery`. Two independent generations compared byte-for-byte on
2026-11-10. Normal Rust tests use the committed fixtures without Go. Tests also
check bounded memory, cancellation, missing chunk files and zero sample/chunk
budgets.
