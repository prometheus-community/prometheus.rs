# distributed

Opt-in horizontally scalable Prometheus components (such as router, ingester, catalog, querier, compactor, and ruler).

Per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md), crates here depend downward on core crates under `crates/`, never the reverse.

| Path | Scope |
| :--- | :--- |
| [`distributed/catalog`](./catalog) | `prometheus-catalog` `CatalogAPI` traits (`CatalogReader`, `CatalogWriter`), embedded object-store commit log, and `CatalogView` refresh loop. |
| [`distributed/router`](./router) | `prometheus-router` (`prom-router`) stateless Rendezvous (HRW) sharding router for multi-ingester ingest. |
