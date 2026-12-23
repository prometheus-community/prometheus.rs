# distributed

Opt-in horizontally scalable Prometheus components (such as router, ingester, catalog, querier, compactor, and ruler).

Per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md), crates here depend downward on core crates under `crates/`, never the reverse.

| Path | Scope |
| :--- | :--- |
| [`distributed/ingester`](./ingester) | `prometheus-ingester` (`prom-ingester`) WAL-less Remote Write 2.0 ingester that cuts samples into local `.vortex` parts. |
| [`distributed/router`](./router) | `prometheus-router` (`prom-router`) stateless Rendezvous (HRW) sharding router for multi-ingester ingest. |
