# prometheus-router (`prom-router`)

Stateless Rendezvous (HRW) sharding distributor for Distributed Prometheus.rs (#26).

Accepts Prometheus Remote Write 2.0 over HTTP (`/api/v1/write`) and OTAP over Arrow Flight `do_put`, normalizes incoming payloads once into canonical `chunk_hot_variant_v1` Arrow batches, partitions contiguous `__name__` runs by `(tenant_id, __name__)` across live `prom-ingester` peers, compacts view/list buffers per shard, and forwards shard batches concurrently over Arrow Flight `do_put` (RF=1).
