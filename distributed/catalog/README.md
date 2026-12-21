# prometheus-catalog

Minimal `Catalog` trait and embedded `ObjectStoreCatalog` commit log for Distributed Prometheus.rs (#22).

Coordinates immutable `.vortex` files across `prom-ingester`, `prom-querier`, and `prom-compactor` directly on object storage using `PutMode::Create` numbered commits (`00000000000000000001.commit.json`, ...), periodic JSON checkpoints, and `list_with_offset` incremental tailing.
