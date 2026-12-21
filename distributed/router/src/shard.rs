// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Stateless Rendezvous (HRW) sharding and contiguous-metric `RecordBatch` partitioning.

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use prometheus_ingest::compact_record_batch;
use prometheus_schema::{COL_NAME, validate_schema};
use xxhash_rust::xxh3::Xxh3;

use crate::RouterError;

/// Addressable `prom-ingester` peer participating in the consistent-hash ring.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Peer {
    /// Stable peer identity hashed into HRW scores (for example pod ordinal, IP, or endpoint URL).
    pub id: String,
    /// Arrow Flight endpoint URI (for example `"http://10.0.0.1:9095"`).
    pub endpoint: String,
}

impl Peer {
    /// Creates a peer whose `id` and `endpoint` are both set to `endpoint`.
    #[must_use]
    pub fn from_endpoint(endpoint: impl Into<String>) -> Self {
        let ep = endpoint.into();
        Self {
            id: ep.clone(),
            endpoint: ep,
        }
    }

    /// Creates a peer with an explicit stable `id` and Arrow Flight `endpoint`.
    #[must_use]
    pub fn new(id: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            endpoint: endpoint.into(),
        }
    }
}

/// Strategy mapping `(tenant_id, metric_name)` onto a peer index inside `peers`.
pub trait ShardRouter: Send + Sync {
    /// Selects the owning peer index in `peers`, or `None` when `peers` is empty.
    fn route(&self, tenant_id: &str, metric_name: &str, peers: &[Peer]) -> Option<usize>;
}

/// Zero-dependency Rendezvous (Highest Random Weight) consistent hasher keyed by
/// `(tenant_id, __name__)` over `xxh3_64`.
///
/// Adding or removing a peer remaps only ~`1/N` of keys and requires zero shared ring state across
/// stateless router replicas.
#[derive(Clone, Copy, Debug, Default)]
pub struct RendezvousRouter;

impl RendezvousRouter {
    /// Computes the deterministic 64-bit HRW score for `(tenant_id, metric_name, peer_id)`.
    #[inline]
    #[must_use]
    pub fn score(tenant_id: &str, metric_name: &str, peer_id: &str) -> u64 {
        let mut h = Xxh3::new();
        h.update(tenant_id.as_bytes());
        h.update(&[0]);
        h.update(metric_name.as_bytes());
        h.update(&[0]);
        h.update(peer_id.as_bytes());
        h.digest()
    }
}

impl ShardRouter for RendezvousRouter {
    fn route(&self, tenant_id: &str, metric_name: &str, peers: &[Peer]) -> Option<usize> {
        let mut best: Option<(usize, u64, &str)> = None;
        for (idx, peer) in peers.iter().enumerate() {
            let weight = Self::score(tenant_id, metric_name, &peer.id);
            let is_better = match best {
                None => true,
                Some((_, best_weight, best_id)) => {
                    weight > best_weight || (weight == best_weight && peer.id.as_str() < best_id)
                }
            };
            if is_better {
                best = Some((idx, weight, peer.id.as_str()));
            }
        }
        best.map(|(idx, _, _)| idx)
    }
}

/// Partitions a canonical `chunk_hot_variant_v1` [`RecordBatch`] into one compacted `RecordBatch`
/// per target peer index, preserving canonical row order within each shard.
///
/// Contiguous runs of identical `__name__` values are hashed once per run rather than once per
/// row. View and list buffers are compacted so each shard only carries its own rows over Arrow
/// Flight IPC.
pub fn partition_batch_by_shard(
    tenant_id: &str,
    batch: &RecordBatch,
    peers: &[Peer],
    router: &dyn ShardRouter,
) -> Result<Vec<(usize, RecordBatch)>, RouterError> {
    if peers.is_empty() {
        return Err(RouterError::NoPeers);
    }
    validate_schema(batch.schema().as_ref())
        .map_err(|e| RouterError::InvalidBatch(e.to_string()))?;

    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(Vec::new());
    }

    let names = batch
        .column_by_name(COL_NAME)
        .ok_or_else(|| RouterError::InvalidBatch(format!("batch missing `{COL_NAME}` column")))?
        .as_string_view();
    if names.null_count() > 0 {
        return Err(RouterError::InvalidBatch(
            "`__name__` column must not contain nulls".to_owned(),
        ));
    }

    // Group contiguous `__name__` runs by target peer index in deterministic peer-index order.
    let mut slices_by_peer: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
    let mut run_start = 0usize;
    let mut run_name = names.value(0);
    for row in 1..=rows {
        let same_run = row < rows && names.value(row) == run_name;
        if !same_run {
            let peer_idx = router
                .route(tenant_id, run_name, peers)
                .ok_or(RouterError::NoPeers)?;
            let ranges = slices_by_peer.entry(peer_idx).or_default();
            // Coalesce adjacent runs that hashed to the same peer into a single slice.
            if let Some(last) = ranges.last_mut()
                && last.0 + last.1 == run_start
            {
                last.1 += row - run_start;
            } else {
                ranges.push((run_start, row - run_start));
            }
            if row < rows {
                run_start = row;
                run_name = names.value(row);
            }
        }
    }

    // Fast path: everything in the request mapped to one peer.
    if slices_by_peer.len() == 1
        && let Some((&peer_idx, ranges)) = slices_by_peer.iter().next()
        && ranges.as_slice() == [(0, rows)]
    {
        return Ok(vec![(peer_idx, batch.clone())]);
    }

    let schema = batch.schema();
    let mut out = Vec::with_capacity(slices_by_peer.len());
    for (peer_idx, ranges) in slices_by_peer {
        let shard_batch = if ranges.len() == 1 {
            let (start, len) = ranges[0];
            compact_record_batch(&batch.slice(start, len))
                .map_err(|e| RouterError::InvalidBatch(e.to_string()))?
        } else {
            let slices: Vec<RecordBatch> = ranges
                .into_iter()
                .map(|(start, len)| batch.slice(start, len))
                .collect();
            let merged = arrow_select::concat::concat_batches(&schema, &slices)
                .map_err(|e| RouterError::InvalidBatch(e.to_string()))?;
            compact_record_batch(&merged).map_err(|e| RouterError::InvalidBatch(e.to_string()))?
        };
        out.push((peer_idx, shard_batch));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};

    use super::*;

    fn test_peers(n: usize) -> Vec<Peer> {
        (0..n)
            .map(|i| Peer::new(format!("ingester-{i}"), format!("http://10.0.0.{i}:9095")))
            .collect()
    }

    #[test]
    fn rendezvous_router_is_deterministic_order_independent_and_minimal_remap() {
        let router = RendezvousRouter;
        let peers_a = test_peers(5);
        let mut peers_b = peers_a.clone();
        peers_b.reverse();

        // Peer slice order must not change which peer owns a metric.
        for i in 0..200 {
            let metric = format!("metric_{i}");
            let idx_a = router.route("team-a", &metric, &peers_a).unwrap();
            let idx_b = router.route("team-a", &metric, &peers_b).unwrap();
            assert_eq!(peers_a[idx_a].id, peers_b[idx_b].id);
        }

        // Adding a 6th peer should remap roughly 1/6 of keys (well under 30%).
        let peers_6 = test_peers(6);
        let mut moved = 0usize;
        for i in 0..1000 {
            let metric = format!("http_requests_total_{i}");
            let old = &peers_a[router.route("prod", &metric, &peers_a).unwrap()].id;
            let new = &peers_6[router.route("prod", &metric, &peers_6).unwrap()].id;
            if old != new {
                moved += 1;
            }
        }
        assert!(
            (100..=250).contains(&moved),
            "expected ~167 remapped keys out of 1000 when scaling 5 -> 6 peers, got {moved}"
        );
    }

    #[test]
    fn partition_batch_groups_all_series_of_a_metric_onto_one_shard() {
        let cfg = SchemaConfig::default();
        let mut builder = ChunkBatchBuilder::new(cfg);
        for metric in ["alpha", "beta", "gamma", "delta", "epsilon"] {
            for inst in ["i1", "i2", "i3"] {
                builder
                    .push_series(
                        metric,
                        [("job", "api"), ("instance", inst)],
                        [Sample::new(1_000, 1.0)],
                    )
                    .unwrap();
            }
        }
        let batch = builder.finish().unwrap().batch;
        let peers = test_peers(3);
        let parts =
            partition_batch_by_shard("tenant-1", &batch, &peers, &RendezvousRouter).unwrap();

        let mut seen_metrics = HashSet::new();
        let mut total_rows = 0usize;
        for (peer_idx, shard) in &parts {
            let names = shard.column_by_name(COL_NAME).unwrap().as_string_view();
            let mut shard_metrics = HashSet::new();
            for r in 0..shard.num_rows() {
                let name = names.value(r).to_owned();
                assert_eq!(
                    RendezvousRouter.route("tenant-1", &name, &peers),
                    Some(*peer_idx)
                );
                shard_metrics.insert(name);
            }
            for m in shard_metrics {
                assert!(
                    seen_metrics.insert(m.clone()),
                    "metric {m} appeared on more than one shard"
                );
            }
            total_rows += shard.num_rows();
        }
        assert_eq!(total_rows, 15);
        assert_eq!(seen_metrics.len(), 5);
    }
}
