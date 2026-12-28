# prometheus-catalog

Single `CatalogAPI` crate for Distributed Prometheus.rs (#22), providing:

- `CatalogReader` and `CatalogWriter` traits (with `CommitRequest::RegisterL0` and `CommitRequest::Compact`).
- `ObjectStoreCatalogReader` and `ObjectStoreCatalogWriter`: authoritative embedded commit log over `object_store` using `PutMode::Create` numbered commits (`00000000000000000001.commit.json`, ...), periodic JSON checkpoints, and `list_with_offset` incremental tailing.
- `CatalogView` and `run_catalog_refresh`: bounded-staleness `CatalogReader` wrapper for query paths (`prom-querier`, `prom-ruler`) with single-flight coalesced refreshes, two-phase `observe` / forward-only `publish`, and optional bounded tail-byte prewarming against a caching `ObjectStore`.
