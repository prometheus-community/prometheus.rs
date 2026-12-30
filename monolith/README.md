# monolith

Experimental single-node Prometheus binary, `prometheus-monolith`.

Per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md), single-node Prometheus is the default UX and ships as its own lean binary with local storage and zero external coordination dependencies. Crates here must never depend on `distributed/`.

## Current state

The binary validates a Prometheus configuration file and serves:

| Endpoint | Behaviour |
| :--- | :--- |
| `GET\|POST /api/v1/query` | The Prometheus instant query API, over fake data. [promql-rs](https://github.com/prometheus-community/promql-rs) evaluates the PromQL. 503 while the server is not ready. |
| `GET /-/healthy` | 200 while the process serves. |
| `GET /-/ready` | 200 when ready. 503 while starting, with `X-Prometheus-Stopping: false`. New connections are refused once the shutdown starts. |

There is no ingestion and no storage yet. The configuration is checked at startup and then not used: nothing is scraped, and rule files are not read.

SIGTERM and SIGINT stop the server. Requests in progress get up to 15s to finish.

These files are placeholders, marked with `PLACEHOLDER(#<issue>)` as [CONTRIBUTING.md](../CONTRIBUTING.md#mark-placeholders) describes:

- `src/fake.rs`: `FakeSource`, a promql-rs `SeriesSource` that generates samples on a 15s grid for exactly the range each selector asks for, then delegates to promql-rs's `MemorySeriesSource`. Queries therefore find data at any evaluation time, including now, and the same query always gives the same answer. The remote-read `SeriesSource` in [#38](https://github.com/prometheus-community/prometheus.rs/issues/38) replaces it behind the same trait.
- `src/api.rs`: the HTTP API. It reads `query` and `time` like Go's `Request.FormValue` and writes the JSON body the way Go Prometheus does, with known gaps. It moves into `crates/http-api` with [#19](https://github.com/prometheus-community/prometheus.rs/issues/19), which owns Go parity.

## Flags

| Flag | Default |
| :--- | :--- |
| `--config.file` | `prometheus.yml` |
| `--web.listen-address`, can be repeated | `0.0.0.0:9090` |
| `--web.external-url` | |
| `--web.route-prefix` | the path of `--web.external-url` |

`--web.console.templates` and `--web.console.libraries` are accepted and ignored, because prometheus.rs does not support consoles. Every other flag is an error: a Prometheus flag is added together with the feature it controls. As in Go, an unknown flag exits with 1, a repeated flag, an invalid flag value or an invalid configuration exits with 2, and other failures exit with 1.

## Run it

```sh
cargo run -p prometheus-monolith -- --config.file=monolith/tests/data/prometheus.yml --web.listen-address=127.0.0.1:9095
curl -s http://127.0.0.1:9095/-/ready
curl -sG --data-urlencode 'query=sum by (job) (rate(http_requests_total[5m]))' http://127.0.0.1:9095/api/v1/query
```

The fake series are:

| Series | Value |
| :--- | :--- |
| `up{job="prometheus",instance="localhost:9090"}` | `1` |
| `up{job="node",instance="localhost:9100"}` | `0` |
| `http_requests_total{job="api",instance="localhost:8080",code="200"}` | counter, `10`/s |
| `http_requests_total{job="api",instance="localhost:8080",code="500"}` | counter, `0.5`/s |
| `http_requests_total{job="api",instance="localhost:8081",code="200"}` | counter, `4`/s |
| `temperature_celsius{room="kitchen"}` | `21 ± 2`, 1h sine |
| `temperature_celsius{room="office"}` | `23 ± 1`, 30m sine |

## Known gaps

- No configuration reload. SIGHUP is logged and ignored, where Go reloads.
- `--web.listen-address` does not take `unix://` sockets, named ports or empty ports, and a route prefix may only contain letters, digits and `-._~/`.
- No web UI, so the route prefix itself, which `/` redirects to, is a 404.
- Only `/api/v1/query`. No `query_range`, `series`, `labels` or other endpoints.
- No `warnings` or `infos` in responses, and no `timeout`, `limit` or `stats` parameters.
- Error types: parse errors are `bad_data` (400). promql-rs reports type errors such as `rate(up)` as query errors, so they come back as `execution` (422), where Go returns `bad_data`. Parse error messages also differ from Go's; both come from promql-rs.
- PromQL coverage is whatever promql-rs supports. Unsupported features return `execution` errors that say so.
