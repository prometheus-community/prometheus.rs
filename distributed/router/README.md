# prometheus-router

Stateless Rendezvous (HRW) sharding distributor library for Distributed Prometheus.rs (#26), exposed via `prometheus-distributed route` in [`distributed/cli`](../cli).

Accepts Prometheus Remote Write 2.0 over HTTP (`/api/v1/write`) and OTAP over Arrow Flight `do_put`, normalizes incoming payloads once into canonical `chunk_hot_variant_v1` Arrow batches, partitions rows across live ingester peers using Rendezvous (HRW) hashing, compacts view/list buffers per shard, and forwards shard batches concurrently over Arrow Flight `do_put` (RF=1).

## Remote Write 2.0 admission

`http_router` bounds the memory of Remote Write 2.0 requests with a `RequestBudget` from `prometheus-ingest` (default 256MiB, half of it per tenant, one decode slot per core). A request is rejected before the next step costs anything: unsupported `Content-Type` or `Content-Encoding` get 415 with `Accept` or `Accept-Encoding`, malformed headers 400, a stopping router 503, and a `Content-Length` over the body limit or the tenant's share 413. Its body is reserved as it arrives and must arrive within 30s (503 otherwise, so senders retry). Decoding reserves an estimate from the body's declared sizes and runs on a blocking thread holding a decode slot; a request that outgrows the estimate is decoded again with more reserved, up to eight times. The batch keeps its memory until the shards answer. Waiting for memory or a slot ends after 1s with 503, or with 429 when the tenant's share is full. Every negotiated response carries the `X-Prometheus-Remote-Write-*-Written` headers. Writes without `X-Scope-OrgID` go to the tenant of `HttpState::with_default_tenant`, `anonymous` by default.

A `ShardForwarder` can reject a tenant before its body is read (`admit`) and fail `/-/ready` (`readiness`). `prometheus-ingester`'s `LocalForwarder` uses both to serve one in-process ingester as the router's only shard, which is how `prometheus-distributed ingest` accepts Remote Write 2.0. With one peer, batches are not hashed or copied.

Sharding follows Prometheus `queue_config.shard_by_labels` ([prometheus/prometheus#20687](https://github.com/prometheus/prometheus/pull/20687)):

- Empty `--shard.by-labels` (default): shards by canonical `(tenant_id, series_id)` so every series stays pinned to one ingester while avoiding hot shards from giant metrics or mega-targets.
- Configured `--shard.by-labels` (for example `job,instance` for target-based sharding or `__name__` for metric-name sharding): groups series by whichever configured labels are present (in sorted label-name order), falling back to `(tenant_id, series_id)` for series matching none of the configured labels.
- Stateless whale-target skew protection via `--shard.sub-shard=<label>=<value>:<buckets>` (for example `job=kube-state-metrics:8`) and optional `--shard.buckets=<n>`: splits heavy jobs/targets across `series_id % buckets` virtual shards while keeping routers 100% stateless and preserving HA replica deduplication.
- Per-batch HRW lookup caching runs the `O(N_peers)` Rendezvous scoring loop once per distinct target/bucket instead of once per series row.

## Peer discovery

- `--ingester.dns-name=<host:port>` polls `tokio::net::lookup_host` and keys each peer's HRW identity by its resolved IP address for the MVP (avoiding an extra SRV/PTR DNS resolver dependency). Because a recreated pod receives a new IP, HRW treats it as a new peer and remaps series on pod restarts.
- `--ingester.endpoints=<url,url,...>` hashes each configured URL as `Peer::id`. Passing per-pod StatefulSet DNS names (for example `http://ingester-0.ingester-headless:9095,http://ingester-1.ingester-headless:9095`) keeps HRW identities stable across pod restarts with zero series remapping.
