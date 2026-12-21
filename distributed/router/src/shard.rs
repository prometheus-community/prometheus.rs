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

//! Stateless Rendezvous (HRW) sharding and `chunk_hot_variant_v1` `RecordBatch` partitioning.
//!
//! Mirrors Prometheus `queue_config.shard_by_labels` (`prometheus/prometheus#20687`):
//! - Empty by default: shards by canonical `(tenant_id, series_id)`.
//! - When configured with label names (for example `["job", "instance"]` or `["__name__"]`),
//!   groups series by whichever configured labels are present (in sorted label-name order).
//! - Series matching none of the configured labels fall back to `(tenant_id, series_id)` so
//!   unmatched series spread across shards instead of collapsing onto one ingester.

use std::collections::{BTreeMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, BinaryViewArray, RecordBatch, StringViewArray, StructArray, UInt32Array};
use parquet_variant::Variant;
use prometheus_ingest::compact_record_batch;
use prometheus_schema::{COL_LABELS, COL_NAME, COL_SERIES_ID, validate_schema};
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

/// Validated, sorted label-sharding configuration mirroring Prometheus
/// `queue_config.shard_by_labels` (`prometheus/prometheus#20687`).
///
/// Empty by default (sharding by canonical `(tenant_id, series_id)`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardByLabels {
    /// Sorted unique label names used to form a shard key.
    labels: Vec<String>,
}

impl ShardByLabels {
    /// Creates a validated [`ShardByLabels`] configuration, rejecting empty or duplicate label
    /// names and sorting label names in ascending order so label order does not affect hashing.
    pub fn new<I, S>(labels: I) -> Result<Self, RouterError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for label in labels {
            let label = label.into();
            if label.is_empty() {
                return Err(RouterError::InvalidConfig(
                    "shard_by_labels must not contain empty label names".to_owned(),
                ));
            }
            if !seen.insert(label.clone()) {
                return Err(RouterError::InvalidConfig(format!(
                    "duplicate label name {label:?} in shard_by_labels"
                )));
            }
            out.push(label);
        }
        out.sort();
        Ok(Self { labels: out })
    }

    /// Returns `true` when no shard labels are configured (default `series_id` sharding).
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }

    /// Returns the sorted configured shard label names.
    #[inline]
    #[must_use]
    pub fn labels(&self) -> &[String] {
        &self.labels
    }

    /// Returns `true` when sharding is configured strictly on `["__name__"]`.
    #[inline]
    #[must_use]
    pub fn is_metric_name_only(&self) -> bool {
        self.labels.len() == 1 && self.labels[0] == COL_NAME
    }
}

/// Sharding key extracted for one series row within a tenant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardKey<'a> {
    /// Default and unmatched-label fallback key: canonical 64-bit `series_id`.
    SeriesId(u64),
    /// Non-empty `(label_name, label_value)` pairs in ascending `label_name` order.
    Labels(&'a [(&'a str, &'a str)]),
}

/// Strategy mapping `(tenant_id, ShardKey)` onto a peer index inside `peers`.
pub trait ShardRouter: Send + Sync {
    /// Selects the owning peer index in `peers`, or `None` when `peers` is empty.
    fn route(&self, tenant_id: &str, key: ShardKey<'_>, peers: &[Peer]) -> Option<usize>;
}

/// Zero-dependency Rendezvous (Highest Random Weight) consistent hasher over `xxh3_64`.
///
/// Adding or removing a peer remaps only ~`1/N` of keys and requires zero shared ring state across
/// stateless router replicas.
#[derive(Clone, Copy, Debug, Default)]
pub struct RendezvousRouter;

impl RendezvousRouter {
    /// Computes the deterministic 64-bit HRW score for `(tenant_id, key, peer_id)`.
    #[inline]
    #[must_use]
    pub fn score(tenant_id: &str, key: ShardKey<'_>, peer_id: &str) -> u64 {
        let mut h = Xxh3::new();
        match key {
            ShardKey::SeriesId(series_id) => {
                h.update(&[1]);
                h.update(tenant_id.as_bytes());
                h.update(&[0]);
                h.update(&series_id.to_le_bytes());
            }
            ShardKey::Labels(pairs) => {
                h.update(&[2]);
                h.update(tenant_id.as_bytes());
                for &(k, v) in pairs {
                    h.update(&[0]);
                    h.update(k.as_bytes());
                    h.update(&[0xff]);
                    h.update(v.as_bytes());
                }
            }
        }
        h.update(&[0]);
        h.update(peer_id.as_bytes());
        h.digest()
    }
}

impl ShardRouter for RendezvousRouter {
    fn route(&self, tenant_id: &str, key: ShardKey<'_>, peers: &[Peer]) -> Option<usize> {
        let mut best: Option<(usize, u64, &str)> = None;
        for (idx, peer) in peers.iter().enumerate() {
            let weight = Self::score(tenant_id, key, &peer.id);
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

/// Source column handle for one configured shard label.
enum LabelSource<'a> {
    MetricName(&'a StringViewArray),
    Hot {
        name: &'a str,
        typed_struct: &'a StructArray,
        hot_struct: &'a StructArray,
        fallback: Option<&'a BinaryViewArray>,
        values: &'a StringViewArray,
    },
    Residual {
        name: &'a str,
    },
}

/// Partitions a canonical `chunk_hot_variant_v1` [`RecordBatch`] into one compacted `RecordBatch`
/// per target peer index, preserving canonical row order within each shard.
///
/// - When `shard_by_labels` is empty (default, matching Prometheus #20687), routes each row by
///   `(tenant_id, series_id)`.
/// - When `shard_by_labels` is `["__name__"]`, hashes once per contiguous `__name__` run and
///   slices runs directly.
/// - For any other label list (such as target sharding `["job", "instance"]`), reads shredded hot
///   labels directly from `Utf8View` (falling back to residual `Variant` only for non-hot labels)
///   and falls back to `(tenant_id, series_id)` for rows matching none of the configured labels.
pub fn partition_batch_by_shard(
    tenant_id: &str,
    batch: &RecordBatch,
    peers: &[Peer],
    router: &dyn ShardRouter,
    shard_by_labels: &ShardByLabels,
) -> Result<Vec<(usize, RecordBatch)>, RouterError> {
    if peers.is_empty() {
        return Err(RouterError::NoPeers);
    }
    let hot_labels = validate_schema(batch.schema().as_ref())
        .map_err(|e| RouterError::InvalidBatch(e.to_string()))?;

    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(Vec::new());
    }

    if shard_by_labels.is_metric_name_only() {
        return partition_by_metric_name(tenant_id, batch, peers, router);
    }

    let series_ids_arr = batch
        .column_by_name(COL_SERIES_ID)
        .ok_or_else(|| {
            RouterError::InvalidBatch(format!("batch missing `{COL_SERIES_ID}` column"))
        })?
        .as_primitive::<UInt64Type>();
    if series_ids_arr.null_count() > 0 {
        return Err(RouterError::InvalidBatch(
            "`series_id` column must not contain nulls".to_owned(),
        ));
    }
    let series_ids = series_ids_arr.values();

    let mut rows_by_peer: BTreeMap<usize, Vec<u32>> = BTreeMap::new();

    if shard_by_labels.is_empty() {
        // Default path (matching Prometheus #20687): route by canonical `(tenant_id, series_id)`.
        for (row, &sid) in series_ids.iter().enumerate() {
            let peer_idx = router
                .route(tenant_id, ShardKey::SeriesId(sid), peers)
                .ok_or(RouterError::NoPeers)?;
            rows_by_peer.entry(peer_idx).or_default().push(row as u32);
        }
        return gather_shard_batches(batch, rows_by_peer);
    }

    // Label-based sharding path (for example `["job", "instance"]` or `["cluster", "job"]`).
    let names = batch
        .column_by_name(COL_NAME)
        .ok_or_else(|| RouterError::InvalidBatch(format!("batch missing `{COL_NAME}` column")))?
        .as_string_view();
    let labels_col = batch
        .column_by_name(COL_LABELS)
        .ok_or_else(|| RouterError::InvalidBatch(format!("batch missing `{COL_LABELS}` column")))?;
    if names.null_count() > 0 || labels_col.null_count() > 0 {
        return Err(RouterError::InvalidBatch(
            "`__name__` and `labels` columns must not contain nulls".to_owned(),
        ));
    }
    let labels_struct = labels_col.as_struct();
    let metadata = labels_struct
        .column_by_name("metadata")
        .ok_or_else(|| RouterError::InvalidBatch("`labels` missing `metadata` column".to_owned()))?
        .as_binary_view();
    let residual = labels_struct
        .column_by_name("value")
        .ok_or_else(|| RouterError::InvalidBatch("`labels` missing `value` column".to_owned()))?
        .as_binary_view();
    let typed_struct = if hot_labels.is_empty() {
        None
    } else {
        Some(
            labels_struct
                .column_by_name("typed_value")
                .ok_or_else(|| {
                    RouterError::InvalidBatch(
                        "`labels` missing shredded `typed_value` struct".to_owned(),
                    )
                })?
                .as_struct(),
        )
    };

    let mut sources = Vec::with_capacity(shard_by_labels.labels().len());
    let mut needs_residual = false;
    for target in shard_by_labels.labels() {
        if target == COL_NAME {
            sources.push(LabelSource::MetricName(names));
        } else if let Some(typed) = typed_struct
            && hot_labels.iter().any(|h| h == target)
        {
            let hot_struct = typed
                .column_by_name(target)
                .ok_or_else(|| {
                    RouterError::InvalidBatch(format!(
                        "`labels.typed_value` missing hot label `{target}`"
                    ))
                })?
                .as_struct();
            let fallback = hot_struct
                .column_by_name("value")
                .map(|c| c.as_binary_view());
            let values = hot_struct
                .column_by_name("typed_value")
                .ok_or_else(|| {
                    RouterError::InvalidBatch(format!("hot label `{target}` missing `typed_value`"))
                })?
                .as_string_view();
            sources.push(LabelSource::Hot {
                name: target.as_str(),
                typed_struct: typed,
                hot_struct,
                fallback,
                values,
            });
        } else {
            needs_residual = true;
            sources.push(LabelSource::Residual {
                name: target.as_str(),
            });
        }
    }

    let mut borrowed_pairs: Vec<(&str, &str)> = Vec::with_capacity(sources.len());
    let mut owned_buf = String::new();
    let mut owned_spans: Vec<(usize, usize, usize)> = Vec::new();

    for (row, &sid) in series_ids.iter().enumerate() {
        borrowed_pairs.clear();
        owned_buf.clear();
        owned_spans.clear();

        // Decode residual Variant object at most once per row if any configured shard label is
        // outside `hot_labels`.
        let residual_obj = if needs_residual && !residual.is_null(row) {
            let v = Variant::try_new(metadata.value(row), residual.value(row)).map_err(|e| {
                RouterError::InvalidBatch(format!("invalid residual Variant at row {row}: {e}"))
            })?;
            match v {
                Variant::Object(obj) => Some(obj),
                Variant::Null => None,
                other => {
                    return Err(RouterError::InvalidBatch(format!(
                        "expected residual Variant object at row {row}, got {other:?}"
                    )));
                }
            }
        } else {
            None
        };

        for src in &sources {
            match src {
                LabelSource::MetricName(sv) => {
                    let val = sv.value(row);
                    if !val.is_empty() {
                        borrowed_pairs.push((COL_NAME, val));
                    }
                }
                LabelSource::Hot {
                    name,
                    typed_struct,
                    hot_struct,
                    fallback,
                    values,
                } => {
                    if typed_struct.is_null(row) || hot_struct.is_null(row) {
                        continue;
                    }
                    if !values.is_null(row) {
                        let val = values.value(row);
                        if !val.is_empty() {
                            borrowed_pairs.push((*name, val));
                        }
                    } else if let Some(fb) = fallback
                        && !fb.is_null(row)
                    {
                        let v =
                            Variant::try_new(metadata.value(row), fb.value(row)).map_err(|e| {
                                RouterError::InvalidBatch(format!(
                                    "invalid Variant fallback for `{name}` at row {row}: {e}"
                                ))
                            })?;
                        if let Some(val) = v.as_string()
                            && !val.is_empty()
                        {
                            let s = owned_buf.len();
                            owned_buf.push_str(name);
                            let k_end = owned_buf.len();
                            owned_buf.push_str(val);
                            owned_spans.push((s, k_end, owned_buf.len()));
                        }
                    }
                }
                LabelSource::Residual { name } => {
                    if let Some(obj) = &residual_obj
                        && let Some(val) = obj.get(name)
                        && let Some(s_val) = val.as_string()
                        && !s_val.is_empty()
                    {
                        let s = owned_buf.len();
                        owned_buf.push_str(name);
                        let k_end = owned_buf.len();
                        owned_buf.push_str(s_val);
                        owned_spans.push((s, k_end, owned_buf.len()));
                    }
                }
            }
        }

        let peer_idx = if borrowed_pairs.is_empty() && owned_spans.is_empty() {
            // Unmatched series fall back to canonical `series_id`, matching Prometheus #20687.
            router
                .route(tenant_id, ShardKey::SeriesId(sid), peers)
                .ok_or(RouterError::NoPeers)?
        } else if owned_spans.is_empty() {
            // Fast path: all configured labels were hot / `__name__` (zero heap alloc).
            router
                .route(tenant_id, ShardKey::Labels(&borrowed_pairs), peers)
                .ok_or(RouterError::NoPeers)?
        } else {
            // Merge borrowed hot pairs and owned residual pairs in sorted label-name order.
            let mut merged: Vec<(&str, &str)> =
                Vec::with_capacity(borrowed_pairs.len() + owned_spans.len());
            merged.extend_from_slice(&borrowed_pairs);
            merged.extend(
                owned_spans
                    .iter()
                    .map(|&(s, k_end, e)| (&owned_buf[s..k_end], &owned_buf[k_end..e])),
            );
            merged.sort_unstable_by_key(|&(k, _)| k);
            router
                .route(tenant_id, ShardKey::Labels(&merged), peers)
                .ok_or(RouterError::NoPeers)?
        };
        rows_by_peer.entry(peer_idx).or_default().push(row as u32);
    }

    gather_shard_batches(batch, rows_by_peer)
}

/// Fast path when `shard_by_labels == ["__name__"]`: scans contiguous `__name__` runs once per
/// distinct metric name and slices runs directly.
fn partition_by_metric_name(
    tenant_id: &str,
    batch: &RecordBatch,
    peers: &[Peer],
    router: &dyn ShardRouter,
) -> Result<Vec<(usize, RecordBatch)>, RouterError> {
    let rows = batch.num_rows();
    let names = batch
        .column_by_name(COL_NAME)
        .ok_or_else(|| RouterError::InvalidBatch(format!("batch missing `{COL_NAME}` column")))?
        .as_string_view();
    if names.null_count() > 0 {
        return Err(RouterError::InvalidBatch(
            "`__name__` column must not contain nulls".to_owned(),
        ));
    }

    let mut slices_by_peer: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
    let mut run_start = 0usize;
    let mut run_name = names.value(0);
    for row in 1..=rows {
        let same_run = row < rows && names.value(row) == run_name;
        if !same_run {
            let pair = [(COL_NAME, run_name)];
            let peer_idx = router
                .route(tenant_id, ShardKey::Labels(&pair), peers)
                .ok_or(RouterError::NoPeers)?;
            let ranges = slices_by_peer.entry(peer_idx).or_default();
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

fn gather_shard_batches(
    batch: &RecordBatch,
    rows_by_peer: BTreeMap<usize, Vec<u32>>,
) -> Result<Vec<(usize, RecordBatch)>, RouterError> {
    let rows = batch.num_rows();
    if rows_by_peer.len() == 1
        && let Some((&peer_idx, indices)) = rows_by_peer.iter().next()
        && indices.len() == rows
    {
        return Ok(vec![(peer_idx, batch.clone())]);
    }

    let mut out = Vec::with_capacity(rows_by_peer.len());
    for (peer_idx, indices) in rows_by_peer {
        let is_contiguous = indices.windows(2).all(|w| w[1] == w[0] + 1);
        let shard_batch = if is_contiguous {
            let start = indices[0] as usize;
            let len = indices.len();
            compact_record_batch(&batch.slice(start, len))
                .map_err(|e| RouterError::InvalidBatch(e.to_string()))?
        } else {
            let idx_arr = UInt32Array::from(indices);
            let taken = arrow_select::take::take_record_batch(batch, &idx_arr)
                .map_err(|e| RouterError::InvalidBatch(e.to_string()))?;
            compact_record_batch(&taken).map_err(|e| RouterError::InvalidBatch(e.to_string()))?
        };
        out.push((peer_idx, shard_batch));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig, compute_series_id};

    use super::*;

    fn test_peers(n: usize) -> Vec<Peer> {
        (0..n)
            .map(|i| Peer::new(format!("ingester-{i}"), format!("http://10.0.0.{i}:9095")))
            .collect()
    }

    #[test]
    fn shard_by_labels_validation_and_sorting_matches_prometheus_20687() {
        assert!(ShardByLabels::default().is_empty());

        let a = ShardByLabels::new(["instance", "job"]).unwrap();
        let b = ShardByLabels::new(["job", "instance"]).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.labels(), &["instance", "job"]);

        // UTF-8 label names are supported.
        let utf8 = ShardByLabels::new(["service.name", "job"]).unwrap();
        assert_eq!(utf8.labels(), &["job", "service.name"]);

        // Empty and duplicate label names are rejected.
        assert!(matches!(
            ShardByLabels::new([""]),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            ShardByLabels::new(["job", "instance", "job"]),
            Err(RouterError::InvalidConfig(_))
        ));
    }

    #[test]
    fn rendezvous_router_is_deterministic_order_independent_and_minimal_remap() {
        let router = RendezvousRouter;
        let peers_a = test_peers(5);
        let mut peers_b = peers_a.clone();
        peers_b.reverse();

        for i in 0..200u64 {
            let idx_a = router
                .route("team-a", ShardKey::SeriesId(i + 1), &peers_a)
                .unwrap();
            let idx_b = router
                .route("team-a", ShardKey::SeriesId(i + 1), &peers_b)
                .unwrap();
            assert_eq!(peers_a[idx_a].id, peers_b[idx_b].id);
        }

        // Adding a 6th peer remaps roughly 1/6 of keys.
        let peers_6 = test_peers(6);
        let mut moved = 0usize;
        for i in 0..1000u64 {
            let old = &peers_a[router
                .route("prod", ShardKey::SeriesId(i + 1), &peers_a)
                .unwrap()]
            .id;
            let new = &peers_6[router
                .route("prod", ShardKey::SeriesId(i + 1), &peers_6)
                .unwrap()]
            .id;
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
    fn partition_by_target_labels_groups_targets_handles_partial_and_unmatched_fallback() {
        let cfg = SchemaConfig::default();
        let mut builder = ChunkBatchBuilder::new(cfg);

        // Two targets with multiple metrics each -> all metrics of one (job, instance) must share
        // one shard.
        for metric in ["cpu_seconds", "mem_bytes", "up"] {
            for (job, inst) in [("api", "10.0.0.1:8080"), ("web", "10.0.0.2:8080")] {
                builder
                    .push_series(
                        metric,
                        [("job", job), ("instance", inst)],
                        [Sample::new(1_000, 1.0)],
                    )
                    .unwrap();
            }
        }
        // Partial match: only `job` present (no `instance`).
        builder
            .push_series(
                "partial_a",
                [("job", "only-job")],
                [Sample::new(1_000, 1.0)],
            )
            .unwrap();
        builder
            .push_series(
                "partial_b",
                [("job", "only-job")],
                [Sample::new(1_000, 2.0)],
            )
            .unwrap();
        // Unmatched: neither `job` nor `instance` present -> must fall back to `series_id`.
        for i in 0..10 {
            let name = format!("unmatched_{i}");
            builder
                .push_series(&name, [("env", "prod")], [Sample::new(1_000, i as f64)])
                .unwrap();
        }
        let batch = builder.finish().unwrap().batch;
        let peers = test_peers(4);
        let shard_cfg = ShardByLabels::new(["job", "instance"]).unwrap();
        let parts =
            partition_batch_by_shard("tenant-1", &batch, &peers, &RendezvousRouter, &shard_cfg)
                .unwrap();

        let owner_for = |pairs: &[(&str, &str)]| {
            RendezvousRouter
                .route("tenant-1", ShardKey::Labels(pairs), &peers)
                .unwrap()
        };
        let expected_api = owner_for(&[("instance", "10.0.0.1:8080"), ("job", "api")]);
        let expected_web = owner_for(&[("instance", "10.0.0.2:8080"), ("job", "web")]);
        let expected_partial = owner_for(&[("job", "only-job")]);

        let mut total_rows = 0usize;
        let mut unmatched_shards = HashSet::new();
        for (peer_idx, shard) in &parts {
            let names = shard.column_by_name(COL_NAME).unwrap().as_string_view();
            let sids = shard
                .column_by_name(COL_SERIES_ID)
                .unwrap()
                .as_primitive::<UInt64Type>();
            // Verify canonical `__name__` non-decreasing order is preserved inside each shard.
            for r in 1..shard.num_rows() {
                assert!(names.value(r - 1) <= names.value(r));
            }
            for r in 0..shard.num_rows() {
                let name = names.value(r);
                if name.starts_with("partial_") {
                    assert_eq!(*peer_idx, expected_partial);
                } else if name.starts_with("unmatched_") {
                    let expected = RendezvousRouter
                        .route("tenant-1", ShardKey::SeriesId(sids.value(r)), &peers)
                        .unwrap();
                    assert_eq!(*peer_idx, expected);
                    unmatched_shards.insert(*peer_idx);
                } else {
                    let sid = sids.value(r);
                    let api_sid =
                        compute_series_id(name, [("job", "api"), ("instance", "10.0.0.1:8080")]);
                    let web_sid =
                        compute_series_id(name, [("job", "web"), ("instance", "10.0.0.2:8080")]);
                    if sid == api_sid {
                        assert_eq!(*peer_idx, expected_api);
                    } else if sid == web_sid {
                        assert_eq!(*peer_idx, expected_web);
                    }
                }
            }
            total_rows += shard.num_rows();
        }
        assert_eq!(total_rows, 18);
        assert!(
            unmatched_shards.len() >= 2,
            "unmatched series should fall back to series_id and spread across shards"
        );
    }

    #[test]
    fn partition_by_rare_residual_label_and_metric_name() {
        let cfg = SchemaConfig::default();
        let mut builder = ChunkBatchBuilder::new(cfg);
        for metric in ["alpha", "beta", "gamma"] {
            for team in ["payments", "search"] {
                builder
                    .push_series(
                        metric,
                        [("job", "api"), ("team", team)],
                        [Sample::new(1_000, 1.0)],
                    )
                    .unwrap();
            }
        }
        let batch = builder.finish().unwrap().batch;
        let peers = test_peers(3);

        // Residual (non-hot) label sharding: `team` is stored in Variant residual `value`.
        let by_team = ShardByLabels::new(["team"]).unwrap();
        let parts =
            partition_batch_by_shard("t1", &batch, &peers, &RendezvousRouter, &by_team).unwrap();
        let pay_owner = RendezvousRouter
            .route("t1", ShardKey::Labels(&[("team", "payments")]), &peers)
            .unwrap();
        let search_owner = RendezvousRouter
            .route("t1", ShardKey::Labels(&[("team", "search")]), &peers)
            .unwrap();
        let total_rows: usize = parts.iter().map(|(_, b)| b.num_rows()).sum();
        assert_eq!(total_rows, 6);
        for (peer_idx, _) in &parts {
            assert!(*peer_idx == pay_owner || *peer_idx == search_owner);
        }

        // Metric-name fast path (`["__name__"]`).
        let by_name = ShardByLabels::new(["__name__"]).unwrap();
        let name_parts =
            partition_batch_by_shard("t1", &batch, &peers, &RendezvousRouter, &by_name).unwrap();
        let mut seen_metrics = HashSet::new();
        for (peer_idx, shard) in &name_parts {
            let names = shard.column_by_name(COL_NAME).unwrap().as_string_view();
            let mut shard_metrics = HashSet::new();
            for r in 0..shard.num_rows() {
                let m = names.value(r);
                let expected = RendezvousRouter
                    .route("t1", ShardKey::Labels(&[(COL_NAME, m)]), &peers)
                    .unwrap();
                assert_eq!(*peer_idx, expected);
                shard_metrics.insert(m.to_owned());
            }
            for m in shard_metrics {
                assert!(seen_metrics.insert(m));
            }
        }
        assert_eq!(seen_metrics.len(), 3);
    }
}
