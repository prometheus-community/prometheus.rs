# prometheus-distributed

Experimental single binary for horizontally scalable Prometheus components, mirroring `prometheus-monolith` under [`monolith`](../../monolith) per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md).

Each distributed role lives in its own library crate under [`distributed`](../) and is gated behind a Cargo feature in this crate so downstream or production builds can produce slim single-role binaries without pulling unrelated dependencies into the executable.

## Commands

| Command | Cargo feature | Status |
| :--- | :--- | :--- |
| `route` | `router` | Implemented via [`distributed/router`](../router). |
| `ingest` | `ingester` | Placeholder tracked in [#23](https://github.com/prometheus-community/prometheus.rs/issues/23). |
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

## HTTP timeouts of `route`

The HTTP port of `route` serves HTTP/1. HTTP/2 without TLS (h2c) is not supported on this port: the router closes a connection that opens with the HTTP/2 preface.

`--web.idle-timeout-secs` (default 330) is the time a connection may stay idle. It runs from the moment the client connects and again from the end of each response, until the complete headers of the next request have arrived. So it is also the time a client has to send those headers: there is no separate header timeout. Prometheus sets both from one flag as well, `--web.read-timeout`, but there a request has the full time again once its first bytes arrive. Here the idle time and the headers share the one timeout. The router closes a connection that runs out of it without a response.

A client or proxy that reuses its connections to the router should close its idle ones before the router does. Otherwise it can send a request on a connection that the router is closing, and that request fails. Prometheus closes its idle connections after 5 minutes, so the default is 30 seconds longer than that.

`--web.write-timeout-secs` (default 30) is the time a response may wait for a client that does not read. The wait starts when the connection can take no more of the response, and ends when it takes more. A client that reads too slowly for the connection to take more within that time counts as one that does not read. The router's responses are short, so a connection is that full only after thousands of unread ones. Before that, a client that reads nothing and sends nothing more is idle, and the idle timeout closes it. The router closes a connection that runs out of the write timeout in the middle of the response that the client did not take.

`--web.body-read-timeout-secs` (default 30) is the time a client has to send the body of a Remote Write request. The router answers 408 when it runs out.

Each of these flags takes whole seconds, from 1 up. `0` is rejected, so a timeout cannot be switched off.
