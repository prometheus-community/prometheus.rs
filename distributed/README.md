# distributed

Opt-in horizontally scalable Prometheus components (such as router, ingester, catalog, querier, compactor, and ruler).

Per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md), crates here depend downward on core crates under `crates/`, never the reverse.

| Path | Scope |
| :--- | :--- |
| [`distributed/catalog`](./catalog) | `prometheus-catalog` `CatalogAPI` traits (`CatalogReader`, `CatalogWriter`), embedded object-store commit log, and `CatalogView` refresh loop. |
| [`distributed/cli`](./cli) | `prometheus-distributed` single binary dispatching feature-gated `route`, `ingest`, `query`, and `compact` subcommands. |
| [`distributed/ingester`](./ingester) | `prometheus-ingester` WAL-less Remote Write 2.0 ingester library that cuts samples into local `.vortex` parts (run via `prometheus-distributed ingest`). |
| [`distributed/router`](./router) | `prometheus-router` stateless Rendezvous (HRW) sharding router library for multi-ingester ingest (run via `prometheus-distributed route`). |
