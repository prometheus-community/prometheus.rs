# prometheus-distributed

Experimental single binary for horizontally scalable Prometheus components, mirroring `prometheus-monolith` under [`monolith`](../../monolith) per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md).

Each distributed role lives in its own library crate under [`distributed`](../) and is gated behind a Cargo feature in this crate so downstream or production builds can produce slim single-role binaries without pulling unrelated dependencies into the executable.

## Commands

| Command | Cargo feature | Status |
| :--- | :--- | :--- |
| `route` | `router` | Implemented via [`distributed/router`](../router). |
| `ingest` | `ingester` | Implemented via [`distributed/ingester`](../ingester), serving the [`distributed/router`](../router) HTTP endpoints with the ingester as their only shard. |
| `query` | `querier` | Placeholder tracked in [#24](https://github.com/prometheus-community/prometheus.rs/issues/24). |
| `compact` | `compactor` | Placeholder tracked in [#25](https://github.com/prometheus-community/prometheus.rs/issues/25). |

All four features are enabled by default. Calling a command omitted at build time exits with status 2 and prints the `--features` flag needed to enable it.

## Build and run

Build with all default roles:

```sh
cargo run -p prometheus-distributed -- route --help
```

Build a slim router-only binary without compiling storage, DataFusion, or object-store dependencies:

```sh
cargo build -p prometheus-distributed --no-default-features --features router
```
