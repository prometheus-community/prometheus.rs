# prometheus-vortex

Local `.vortex` columnar file writer, reader, and `promql-rs` `SeriesSource` built on top of `prometheus-schema` (`chunk_hot_variant_v1`).

## Features

- `promql` (enabled by default): provides `LocalVortexSource`, implementing `promql_engine::SeriesSource` with `FileMeta` pruning, Vortex `__name__` and shredded hot-label predicate pushdown, single-pass residual Variant filtering, and contiguous per-block chunk assembly. Disable with `--no-default-features` in write-only binaries that do not need `datafusion` or `promql-engine`.
