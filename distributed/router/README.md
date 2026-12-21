# prometheus-router (`prom-router`)

Stateless Rendezvous (HRW) sharding distributor for Distributed Prometheus.rs (#26).

Accepts Prometheus Remote Write 2.0 over HTTP (`/api/v1/write`) and OTAP over Arrow Flight `do_put`, normalizes incoming payloads once into canonical `chunk_hot_variant_v1` Arrow batches, partitions rows across live `prom-ingester` peers using Rendezvous (HRW) hashing, compacts view/list buffers per shard, and forwards shard batches concurrently over Arrow Flight `do_put` (RF=1).

Sharding follows Prometheus `queue_config.shard_by_labels` ([prometheus/prometheus#20687](https://github.com/prometheus/prometheus/pull/20687)):

- Empty `--shard.by-labels` (default): shards by canonical `(tenant_id, series_id)` so every series stays pinned to one ingester while avoiding hot shards from giant metrics or mega-targets.
- Configured `--shard.by-labels` (for example `job,instance` for target-based sharding or `__name__` for metric-name sharding): groups series by whichever configured labels are present (in sorted label-name order), falling back to `(tenant_id, series_id)` for series matching none of the configured labels.
