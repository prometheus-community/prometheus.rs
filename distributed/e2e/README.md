# prometheus-e2e

End-to-end tests of Distributed Prometheus.rs. Each test runs the `prometheus-distributed` roles in
Docker containers with [testcontainers](https://docs.rs/testcontainers), writes to them the way
clients do, and reads back what they stored.

```text
test ──RW 2.0 (snappy, zstd)──▶ router ──Arrow Flight IngestAPI──▶ ingester-0 ─┐
     ──OTAP over Flight───────▶        ─────────────────────────▶ ingester-1 ─┤ cut every 1s
     ──RW 2.0 (direct)───────────────────────────────────────────▶            │
                                                                               ▼
test ◀──PromQL over the parts (promql-engine + LocalVortexSource)◀── /data/parts/<tenant>/*.vortex
```

Ingesters do not serve queries, so the harness copies the `.vortex` parts out of each ingester
container and queries them with `promql-engine`, the way a querier will read them.

## Run

```sh
mise run e2e
```

The tests need a Docker daemon and are `#[ignore]`d, so `mise run test` skips them. testcontainers
does not read Docker contexts: with a daemon that is not on `/var/run/docker.sock`, such as
colima, set `DOCKER_HOST`, for example `DOCKER_HOST=unix://$HOME/.colima/default/docker.sock`.

The first run builds the image from [`Dockerfile`](Dockerfile) with this checkout as build
context, which takes several minutes; [cargo-chef](https://github.com/LukeMathWalker/cargo-chef) keeps the dependencies
in a layer of their own, so later runs rebuild only the crates that changed. The image links with
`lld`, so that it builds in a Docker VM with 2GiB of memory.

To run a prebuilt image instead, as the `e2e` CI job does:

```sh
docker build -f distributed/e2e/Dockerfile -t prometheus-distributed-e2e:ci .
PROMETHEUS_E2E_IMAGE=prometheus-distributed-e2e:ci mise run e2e
```

## Harness

The library is the reusable part, for tests of more roles as they land:

| Item | What it does |
| :--- | :--- |
| `image::distributed_image` | Builds the image once per process, or uses `PROMETHEUS_E2E_IMAGE`. |
| `Cluster::builder()` | Starts N ingesters and a router on a network of their own and waits until they are ready. Extra flags go through `ingester_arg` and `router_arg`. |
| `write::{Series, WriteRequest}` | Builds Remote Write 2.0 requests; `Router::remote_write` and `Ingester::remote_write` send them, with a tenant and an encoding. |
| `otap::gauges`, `Router::send_otap` | Builds OTAP gauge batches from the same `Series` and sends them over Arrow Flight. |
| `Cluster::wait_for_samples`, `Parts` | Waits until the parts hold a tenant's samples, then reads them with `raw_series`, `select`, `instant_query`, and `range_query`. |
| `write::merged` | Turns what was written into what reading it back returns, to compare them. |

Clusters of one test binary start one at a time, so tests do not compete for the CPUs of the
Docker host. On a failed `wait_for_samples`, the error carries the log of every container.
