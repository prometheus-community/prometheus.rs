# prometheus-router

Stateless Rendezvous (HRW) sharding distributor library for Distributed Prometheus.rs (#26), exposed via `prometheus-distributed route` in [`distributed/cli`](../cli).

Accepts Prometheus Remote Write 2.0 over HTTP (`/api/v1/write`) and OTAP over Arrow Flight `do_put`, normalizes incoming payloads once into canonical `chunk_hot_variant_v1` Arrow batches, partitions rows across live ingester peers using Rendezvous (HRW) hashing, compacts view/list buffers per shard, and forwards shard batches concurrently over Arrow Flight `do_put` (RF=1).

Sharding follows Prometheus `queue_config.shard_by_labels` ([prometheus/prometheus#20687](https://github.com/prometheus/prometheus/pull/20687)):

- Empty `--shard.by-labels` (default): shards by canonical `(tenant_id, series_id)` so every series stays pinned to one ingester while avoiding hot shards from giant metrics or mega-targets.
- Configured `--shard.by-labels` (for example `job,instance` for target-based sharding or `__name__` for metric-name sharding): groups series by whichever configured labels are present (in sorted label-name order), falling back to `(tenant_id, series_id)` for series matching none of the configured labels.
- Stateless whale-target skew protection via `--shard.sub-shard=<label>=<value>:<buckets>` (for example `job=kube-state-metrics:8`) and optional `--shard.buckets=<n>`: splits heavy jobs/targets across `series_id % buckets` virtual shards while keeping routers 100% stateless and preserving HA replica deduplication.
- Per-batch HRW lookup caching runs the `O(N_peers)` Rendezvous scoring loop once per distinct target/bucket instead of once per series row.

## Metrics

`/metrics` on the HTTP listener serves these metrics in the Prometheus text format. Tenants are not a label, to keep the number of series bounded.

| Metric | Labels | Description |
| :--- | :--- | :--- |
| `prometheus_router_build_info` | `version` | Version of the router. |
| `prometheus_router_remote_write_requests_total` | `code` | Remote Write requests by HTTP status code. |
| `prometheus_router_remote_write_request_duration_seconds` | | Histogram of the time to handle them, including reading the body. |
| `prometheus_router_otap_batches_total` | `code` | OTAP batches and failed streams by gRPC status code. Empty flushes are not counted. |
| `prometheus_router_otap_batch_duration_seconds` | | Histogram of the time to route a decoded batch. |
| `prometheus_router_received_samples_total` | `protocol` | Valid samples received. |
| `prometheus_router_written_samples_total` | `protocol` | Samples acknowledged by ingesters. |
| `prometheus_router_ingesters` | | Ingesters currently known from discovery. |
| `prometheus_router_ingester_forwards_total` | `ingester`, `result` | Batches forwarded to each ingester. Splits and retries are not counted separately. |
| `prometheus_router_ingester_forward_duration_seconds` | `ingester` | Histogram of the time to forward them, including splits and retries. |
| `prometheus_router_discovery_lookups_total` | | DNS lookups. Only with `--ingester.dns-name`. |
| `prometheus_router_discovery_lookup_failures_total` | | Failed DNS lookups. Only with `--ingester.dns-name`. |

`code` and `result` are `canceled` when the client went away before the router was done. One exception: a Remote Write body that is cut over HTTP/2 counts as `400`. The series of an ingester go away when discovery no longer returns it.

## Peer discovery

- `--ingester.dns-name=<host:port>` polls `tokio::net::lookup_host` and keys each peer's HRW identity by its resolved IP address for the MVP (avoiding an extra SRV/PTR DNS resolver dependency). Because a recreated pod receives a new IP, HRW treats it as a new peer and remaps series on pod restarts.
- `--ingester.endpoints=<url,url,...>` hashes each configured URL as `Peer::id`. Passing per-pod StatefulSet DNS names (for example `http://ingester-0.ingester-headless:9095,http://ingester-1.ingester-headless:9095`) keeps HRW identities stable across pod restarts with zero series remapping.
