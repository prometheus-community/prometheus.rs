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
//! Mirrors Prometheus `queue_config.shard_by_labels` (`prometheus/prometheus#20687`) with
//! stateless whale-target skew protection:
//! - Empty by default: shards by canonical `(tenant_id, series_id)`.
//! - When configured with label names (for example `["job", "instance"]` or `["__name__"]`),
//!   groups series by whichever configured labels are present (in sorted label-name order).
//! - Series matching none of the configured labels fall back to `(tenant_id, series_id)` so
//!   unmatched series spread across shards instead of collapsing onto one ingester.
//! - Stateless sub-sharding (`--shard.sub-shard=job=kube-state-metrics:8` or `--shard.buckets=N`)
//!   appends `bucket = series_id % B` for heavy jobs/targets, splitting whale targets across up to
//!   `B` ingesters without any coordinator while keeping HA replica pairs on the exact same shard.

use std::collections::{BTreeMap, HashMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, BinaryViewArray, RecordBatch, StringViewArray, StructArray, UInt32Array};
use parquet_variant::Variant;
use prometheus_ingest::compact_record_batch;
use prometheus_schema::{COL_LABELS, COL_NAME, COL_SERIES_ID, validate_schema};
use xxhash_rust::xxh3::{Xxh3, Xxh3Default, xxh3_64};

use crate::RouterError;

/// Addressable `prom-ingester` peer participating in the consistent-hash ring.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Peer {
    /// Stable peer identity hashed into HRW scores (for example pod ordinal, StatefulSet DNS name,
    /// or endpoint URL). Changing a peer's `id` remaps HRW keys as if the old peer left and a new
    /// peer joined.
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

/// Stateless sub-sharding rule splitting a heavy label group (such as `job="kube-state-metrics"`)
/// across `buckets` virtual shards via `series_id % buckets`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubShardRule {
    /// Label name to match (for example `"job"` or `"__name__"`).
    pub label: String,
    /// Exact label value triggering sub-sharding (for example `"kube-state-metrics"`).
    pub value: String,
    /// Number of virtual buckets (`series_id % buckets`); `1` means no split.
    pub buckets: u32,
}

/// Validated, sorted label-sharding configuration mirroring Prometheus
/// `queue_config.shard_by_labels` (`prometheus/prometheus#20687`), plus optional stateless
/// sub-sharding rules to split whale targets without losing statelessness.
///
/// Empty by default (sharding by canonical `(tenant_id, series_id)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardByLabels {
    /// Sorted unique label names used to form a shard key.
    labels: Vec<String>,
    /// Default bucket count applied to every label group (`1` = pin each group to one shard).
    default_buckets: u32,
    /// Per-label-value sub-sharding overrides (when multiple match, the largest bucket count wins).
    sub_shard_rules: Vec<SubShardRule>,
}

impl Default for ShardByLabels {
    fn default() -> Self {
        Self {
            labels: Vec::new(),
            default_buckets: 1,
            sub_shard_rules: Vec::new(),
        }
    }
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
        Ok(Self {
            labels: out,
            default_buckets: 1,
            sub_shard_rules: Vec::new(),
        })
    }

    /// Sets the default number of virtual buckets (`series_id % buckets`) applied to every
    /// label-sharded group. Must be `>= 1`; setting `> 1` requires non-empty `shard_by_labels`.
    pub fn with_default_buckets(mut self, buckets: u32) -> Result<Self, RouterError> {
        if buckets == 0 {
            return Err(RouterError::InvalidConfig(
                "shard default_buckets must be >= 1".to_owned(),
            ));
        }
        if buckets > 1 && self.labels.is_empty() {
            return Err(RouterError::InvalidConfig(
                "shard default_buckets > 1 requires non-empty shard_by_labels".to_owned(),
            ));
        }
        self.default_buckets = buckets;
        Ok(self)
    }

    /// Adds a stateless sub-sharding rule splitting series where `label == value` across `buckets`
    /// virtual shards via `series_id % buckets`. Requires non-empty `shard_by_labels`.
    pub fn with_sub_shard(
        mut self,
        label: impl Into<String>,
        value: impl Into<String>,
        buckets: u32,
    ) -> Result<Self, RouterError> {
        if self.labels.is_empty() {
            return Err(RouterError::InvalidConfig(
                "sub-shard rules require non-empty shard_by_labels".to_owned(),
            ));
        }
        let label = label.into();
        let value = value.into();
        if label.is_empty() {
            return Err(RouterError::InvalidConfig(
                "sub-shard rule label name must not be empty".to_owned(),
            ));
        }
        if value.is_empty() {
            return Err(RouterError::InvalidConfig(
                "sub-shard rule label value must not be empty".to_owned(),
            ));
        }
        if buckets == 0 {
            return Err(RouterError::InvalidConfig(
                "sub-shard rule buckets must be >= 1".to_owned(),
            ));
        }
        self.sub_shard_rules.push(SubShardRule {
            label,
            value,
            buckets,
        });
        Ok(self)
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

    /// Returns the default virtual bucket count per label group (`1` when unbucketed).
    #[inline]
    #[must_use]
    pub const fn default_buckets(&self) -> u32 {
        self.default_buckets
    }

    /// Returns configured stateless sub-sharding rules.
    #[inline]
    #[must_use]
    pub fn sub_shard_rules(&self) -> &[SubShardRule] {
        &self.sub_shard_rules
    }

    /// Returns `true` when sharding is strictly on `["__name__"]` with no bucketing or sub-shard
    /// overrides (enabling the zero-take contiguous run fast path).
    #[inline]
    #[must_use]
    pub fn is_unbucketed_metric_name_only(&self) -> bool {
        self.labels.len() == 1
            && self.labels[0] == COL_NAME
            && self.default_buckets == 1
            && self.sub_shard_rules.is_empty()
    }
}

/// Sharding key extracted for one series row within a tenant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardKey<'a> {
    /// Default and unmatched-label fallback key: canonical 64-bit `series_id`.
    SeriesId(u64),
    /// Non-empty `(label_name, label_value)` pairs in ascending `label_name` order, with an
    /// optional deterministic virtual bucket (`series_id % B`) when sub-sharding heavy groups.
    Labels {
        /// Sorted present `(label_name, label_value)` pairs.
        pairs: &'a [(&'a str, &'a str)],
        /// Optional `series_id % B` bucket when sub-sharding is active (`None` when `B == 1`).
        bucket: Option<u32>,
    },
}

impl<'a> ShardKey<'a> {
    /// Convenience constructor for an unbucketed label-pair shard key.
    #[inline]
    #[must_use]
    pub const fn labels(pairs: &'a [(&'a str, &'a str)]) -> Self {
        Self::Labels {
            pairs,
            bucket: None,
        }
    }

    /// Computes a collision-resistant 128-bit `xxh3` digest of `(tenant_id, self)` with unambiguous
    /// domain and field separators so `(ab, c)` never collides with `(a, bc)`.
    #[inline]
    #[must_use]
    pub fn digest_128(self, tenant_id: &str) -> u128 {
        let mut h = Xxh3Default::new();
        match self {
            Self::SeriesId(series_id) => {
                h.update(&[1]);
                h.update(tenant_id.as_bytes());
                h.update(&[0xff]);
                h.update(&series_id.to_le_bytes());
            }
            Self::Labels { pairs, bucket } => {
                h.update(&[2]);
                h.update(tenant_id.as_bytes());
                for &(k, v) in pairs {
                    h.update(&[0xff]);
                    h.update(k.as_bytes());
                    h.update(&[0xfe]);
                    h.update(v.as_bytes());
                }
                if let Some(b) = bucket {
                    h.update(&[0xfd]);
                    h.update(&b.to_le_bytes());
                }
            }
        }
        h.digest128()
    }
}

/// Strategy mapping `(tenant_id, ShardKey)` onto a peer index inside `peers`.
pub trait ShardRouter: Send + Sync {
    /// Selects the owning peer index in `peers`, or `None` when `peers` is empty.
    fn route(&self, tenant_id: &str, key: ShardKey<'_>, peers: &[Peer]) -> Option<usize>;
}

/// Zero-dependency Rendezvous (Highest Random Weight) consistent hasher over `xxh3`.
///
/// Pre-hashes `(tenant_id, key)` once into a 128-bit digest before the `O(N_peers)` loop so
/// scoring each peer hashes only 16 bytes + `peer.id`. Adding or removing a peer remaps only
/// ~`1/N` of keys and requires zero shared ring state across stateless router replicas.
#[derive(Clone, Copy, Debug, Default)]
pub struct RendezvousRouter;

impl RendezvousRouter {
    /// Computes the deterministic 64-bit HRW score for `(tenant_id, key, peer_id)`.
    #[inline]
    #[must_use]
    pub fn score(tenant_id: &str, key: ShardKey<'_>, peer_id: &str) -> u64 {
        Self::score_digest(key.digest_128(tenant_id), peer_id)
    }

    #[inline]
    fn score_digest(key_digest: u128, peer_id: &str) -> u64 {
        let mut h = Xxh3::new();
        h.update(&key_digest.to_le_bytes());
        h.update(&[0xff]);
        h.update(peer_id.as_bytes());
        h.digest()
    }
}

impl ShardRouter for RendezvousRouter {
    fn route(&self, tenant_id: &str, key: ShardKey<'_>, peers: &[Peer]) -> Option<usize> {
        let digest = key.digest_128(tenant_id);
        let mut best: Option<(usize, u64, &str)> = None;
        for (idx, peer) in peers.iter().enumerate() {
            let weight = Self::score_digest(digest, &peer.id);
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

/// Source column handle for one label name used during shard-key extraction or sub-shard matching.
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

impl<'a> LabelSource<'a> {
    fn resolve(
        target: &'a str,
        names: &'a StringViewArray,
        hot_labels: &[String],
        typed_struct: Option<&'a StructArray>,
        needs_residual: &mut bool,
    ) -> Result<Self, RouterError> {
        if target == COL_NAME {
            return Ok(Self::MetricName(names));
        }
        if let Some(typed) = typed_struct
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
            return Ok(Self::Hot {
                name: target,
                typed_struct: typed,
                hot_struct,
                fallback,
                values,
            });
        }
        *needs_residual = true;
        Ok(Self::Residual { name: target })
    }

    fn read_row_value(
        &self,
        row: usize,
        metadata: &'a BinaryViewArray,
        residual_obj: &Option<parquet_variant::VariantObject<'a, 'a>>,
        owned_buf: &mut String,
        owned_spans: &mut Vec<(usize, usize, usize)>,
        borrowed_out: &mut Vec<(&'a str, &'a str)>,
    ) -> Result<(), RouterError> {
        match self {
            Self::MetricName(sv) => {
                let val = sv.value(row);
                if !val.is_empty() {
                    borrowed_out.push((COL_NAME, val));
                }
            }
            Self::Hot {
                name,
                typed_struct,
                hot_struct,
                fallback,
                values,
            } => {
                if typed_struct.is_null(row) || hot_struct.is_null(row) {
                    return Ok(());
                }
                if !values.is_null(row) {
                    let val = values.value(row);
                    if !val.is_empty() {
                        borrowed_out.push((*name, val));
                    }
                } else if let Some(fb) = fallback
                    && !fb.is_null(row)
                {
                    let v = Variant::try_new(metadata.value(row), fb.value(row)).map_err(|e| {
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
            Self::Residual { name } => {
                if let Some(obj) = residual_obj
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
        Ok(())
    }

    fn matches_value(
        &self,
        row: usize,
        expected: &str,
        metadata: &'a BinaryViewArray,
        residual_obj: &Option<parquet_variant::VariantObject<'a, 'a>>,
    ) -> Result<bool, RouterError> {
        match self {
            Self::MetricName(sv) => Ok(sv.value(row) == expected),
            Self::Hot {
                name,
                typed_struct,
                hot_struct,
                fallback,
                values,
            } => {
                if typed_struct.is_null(row) || hot_struct.is_null(row) {
                    return Ok(false);
                }
                if !values.is_null(row) {
                    return Ok(values.value(row) == expected);
                }
                if let Some(fb) = fallback
                    && !fb.is_null(row)
                {
                    let v = Variant::try_new(metadata.value(row), fb.value(row)).map_err(|e| {
                        RouterError::InvalidBatch(format!(
                            "invalid Variant fallback for `{name}` at row {row}: {e}"
                        ))
                    })?;
                    return Ok(v.as_string() == Some(expected));
                }
                Ok(false)
            }
            Self::Residual { name } => {
                if let Some(obj) = residual_obj
                    && let Some(val) = obj.get(name)
                {
                    return Ok(val.as_string() == Some(expected));
                }
                Ok(false)
            }
        }
    }
}

/// Partitions a canonical `chunk_hot_variant_v1` [`RecordBatch`] into one compacted `RecordBatch`
/// per target peer index, preserving canonical row order within each shard.
///
/// - When `shard_by_labels` is empty (default, matching Prometheus #20687), routes each row by
///   `(tenant_id, series_id)`.
/// - When `shard_by_labels` is `["__name__"]` with no bucketing/sub-sharding, hashes once per
///   contiguous `__name__` run and slices runs directly.
/// - For any other label list (such as target sharding `["job", "instance"]`), reads shredded hot
///   labels directly from `Utf8View`, applies stateless sub-sharding (`series_id % B`) when
///   configured, caches `ShardKey -> peer_idx` per batch so repeating targets run the `O(N_peers)`
///   HRW loop only once per target/bucket, and falls back to `(tenant_id, series_id)` for rows
///   matching none of the configured labels.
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
    // With one peer every row goes to it, so skip hashing and copying them.
    if peers.len() == 1 {
        return Ok(vec![(0, batch.clone())]);
    }

    if shard_by_labels.is_unbucketed_metric_name_only() {
        return partition_by_metric_name(tenant_id, batch, peers, router);
    }

    let series_ids = series_ids_values(batch)?;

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

    let mut needs_residual = false;
    let mut sources = Vec::with_capacity(shard_by_labels.labels().len());
    for target in shard_by_labels.labels() {
        sources.push(LabelSource::resolve(
            target.as_str(),
            names,
            &hot_labels,
            typed_struct,
            &mut needs_residual,
        )?);
    }

    let mut rule_sources = Vec::with_capacity(shard_by_labels.sub_shard_rules().len());
    for rule in shard_by_labels.sub_shard_rules() {
        let src = LabelSource::resolve(
            rule.label.as_str(),
            names,
            &hot_labels,
            typed_struct,
            &mut needs_residual,
        )?;
        rule_sources.push((src, rule.value.as_str(), rule.buckets));
    }

    // Per-batch `key_digest -> peer_idx` cache so batches with thousands of series from one target
    // execute the `O(N_peers)` HRW loop only once per distinct target/bucket.
    let mut route_cache: HashMap<u128, usize> = HashMap::new();
    let mut borrowed_pairs: Vec<(&str, &str)> = Vec::with_capacity(sources.len());
    let mut owned_buf = String::new();
    let mut owned_spans: Vec<(usize, usize, usize)> = Vec::new();
    let default_buckets = shard_by_labels.default_buckets();

    for (row, &sid) in series_ids.iter().enumerate() {
        borrowed_pairs.clear();
        owned_buf.clear();
        owned_spans.clear();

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
            src.read_row_value(
                row,
                metadata,
                &residual_obj,
                &mut owned_buf,
                &mut owned_spans,
                &mut borrowed_pairs,
            )?;
        }

        let peer_idx = if borrowed_pairs.is_empty() && owned_spans.is_empty() {
            // Unmatched series fall back to canonical `series_id`, matching Prometheus #20687.
            router
                .route(tenant_id, ShardKey::SeriesId(sid), peers)
                .ok_or(RouterError::NoPeers)?
        } else {
            // Explicit sub-shard rules override `default_buckets` (taking the largest matching
            // rule if more than one matches); unmatched rows use `default_buckets`.
            let mut matched_buckets: Option<u32> = None;
            for (src, expected_val, rule_buckets) in &rule_sources {
                if matched_buckets.is_none_or(|b| *rule_buckets > b)
                    && src.matches_value(row, expected_val, metadata, &residual_obj)?
                {
                    matched_buckets = Some(*rule_buckets);
                }
            }
            let buckets = matched_buckets.unwrap_or(default_buckets);
            let bucket = if buckets > 1 {
                // Mix `series_id` via xxh3_64 before modulo so sequential/correlated hashes
                // distribute uniformly across virtual buckets while staying deterministic across
                // stateless routers.
                Some((xxh3_64(&sid.to_le_bytes()) % u64::from(buckets)) as u32)
            } else {
                None
            };

            if owned_spans.is_empty() {
                let key = ShardKey::Labels {
                    pairs: &borrowed_pairs,
                    bucket,
                };
                route_cached(&mut route_cache, router, tenant_id, key, peers)?
            } else {
                let mut merged: Vec<(&str, &str)> =
                    Vec::with_capacity(borrowed_pairs.len() + owned_spans.len());
                merged.extend_from_slice(&borrowed_pairs);
                merged.extend(
                    owned_spans
                        .iter()
                        .map(|&(s, k_end, e)| (&owned_buf[s..k_end], &owned_buf[k_end..e])),
                );
                merged.sort_unstable_by_key(|&(k, _)| k);
                let key = ShardKey::Labels {
                    pairs: &merged,
                    bucket,
                };
                route_cached(&mut route_cache, router, tenant_id, key, peers)?
            }
        };
        rows_by_peer.entry(peer_idx).or_default().push(row as u32);
    }

    gather_shard_batches(batch, rows_by_peer)
}

#[inline]
fn route_cached(
    cache: &mut HashMap<u128, usize>,
    router: &dyn ShardRouter,
    tenant_id: &str,
    key: ShardKey<'_>,
    peers: &[Peer],
) -> Result<usize, RouterError> {
    let digest = key.digest_128(tenant_id);
    if let Some(&idx) = cache.get(&digest) {
        return Ok(idx);
    }
    let idx = router
        .route(tenant_id, key, peers)
        .ok_or(RouterError::NoPeers)?;
    cache.insert(digest, idx);
    Ok(idx)
}

fn series_ids_values(batch: &RecordBatch) -> Result<&[u64], RouterError> {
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
    Ok(series_ids_arr.values())
}

fn push_slice_range(
    slices_by_peer: &mut BTreeMap<usize, Vec<(usize, usize)>>,
    peer_idx: usize,
    start: usize,
    len: usize,
) {
    let ranges = slices_by_peer.entry(peer_idx).or_default();
    if let Some(last) = ranges.last_mut()
        && last.0 + last.1 == start
    {
        last.1 += len;
    } else {
        ranges.push((start, len));
    }
}

fn internal_err(err: impl std::fmt::Display) -> RouterError {
    RouterError::Internal(err.to_string())
}

/// Fast path when `shard_by_labels == ["__name__"]` with no bucketing/sub-shard rules: scans
/// contiguous `__name__` runs once per distinct metric name and slices runs directly.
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
    let mut series_ids: Option<&[u64]> = None;
    let mut run_start = 0usize;
    let mut run_name = names.value(0);
    for row in 1..=rows {
        let same_run = row < rows && names.value(row) == run_name;
        if !same_run {
            if run_name.is_empty() {
                // Match the general path's fallback for empty metric names when callers pass a
                // manually built batch bypassing the RW 2.0 and OTAP decoders.
                let sids = match series_ids {
                    Some(sids) => sids,
                    None => {
                        let sids = series_ids_values(batch)?;
                        series_ids = Some(sids);
                        sids
                    }
                };
                for (offset, &sid) in sids[run_start..row].iter().enumerate() {
                    let peer_idx = router
                        .route(tenant_id, ShardKey::SeriesId(sid), peers)
                        .ok_or(RouterError::NoPeers)?;
                    push_slice_range(&mut slices_by_peer, peer_idx, run_start + offset, 1);
                }
            } else {
                let pair = [(COL_NAME, run_name)];
                let peer_idx = router
                    .route(tenant_id, ShardKey::labels(&pair), peers)
                    .ok_or(RouterError::NoPeers)?;
                push_slice_range(&mut slices_by_peer, peer_idx, run_start, row - run_start);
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
            compact_record_batch(&batch.slice(start, len)).map_err(internal_err)?
        } else {
            let slices: Vec<RecordBatch> = ranges
                .into_iter()
                .map(|(start, len)| batch.slice(start, len))
                .collect();
            let merged =
                arrow_select::concat::concat_batches(&schema, &slices).map_err(internal_err)?;
            compact_record_batch(&merged).map_err(internal_err)?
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
            compact_record_batch(&batch.slice(start, len)).map_err(internal_err)?
        } else {
            let idx_arr = UInt32Array::from(indices);
            let taken =
                arrow_select::take::take_record_batch(batch, &idx_arr).map_err(internal_err)?;
            compact_record_batch(&taken).map_err(internal_err)?
        };
        out.push((peer_idx, shard_batch));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        assert_eq!(ShardByLabels::default().default_buckets(), 1);

        let a = ShardByLabels::new(["instance", "job"]).unwrap();
        let b = ShardByLabels::new(["job", "instance"]).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.labels(), &["instance", "job"]);

        let utf8 = ShardByLabels::new(["service.name", "job"]).unwrap();
        assert_eq!(utf8.labels(), &["job", "service.name"]);

        assert!(matches!(
            ShardByLabels::new([""]),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            ShardByLabels::new(["job", "instance", "job"]),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            a.clone().with_default_buckets(0),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            a.clone().with_sub_shard("", "ksm", 8),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            a.clone().with_sub_shard("job", "", 8),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            a.with_sub_shard("job", "ksm", 0),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            ShardByLabels::default().with_default_buckets(4),
            Err(RouterError::InvalidConfig(_))
        ));
        assert!(matches!(
            ShardByLabels::default().with_sub_shard("job", "ksm", 4),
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

        // Unambiguous separators keep ("ab", "c") distinct from ("a", "bc").
        let k1 = ShardKey::labels(&[("a", "bc")]);
        let k2 = ShardKey::labels(&[("ab", "c")]);
        assert_ne!(k1.digest_128("t1"), k2.digest_128("t1"));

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
                .route("tenant-1", ShardKey::labels(pairs), &peers)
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
    fn stateless_sub_sharding_splits_whale_target_while_pinning_normal_targets_and_caching_hrw() {
        struct CountingRouter(AtomicUsize);
        impl ShardRouter for CountingRouter {
            fn route(&self, tenant_id: &str, key: ShardKey<'_>, peers: &[Peer]) -> Option<usize> {
                self.0.fetch_add(1, Ordering::Relaxed);
                RendezvousRouter.route(tenant_id, key, peers)
            }
        }

        let cfg = SchemaConfig::default();
        let mut builder = ChunkBatchBuilder::new(cfg);

        // Normal target: 100 distinct metrics from one (job, instance) -> stays pinned to 1 shard
        // and triggers only ONE HRW lookup via the per-batch cache.
        for i in 0..100 {
            let m = format!("api_metric_{i:03}");
            builder
                .push_series(
                    &m,
                    [("job", "api"), ("instance", "10.0.0.1:8080")],
                    [Sample::new(1_000, 1.0)],
                )
                .unwrap();
        }
        // Whale target: 200 series under job="kube-state-metrics" -> split across 8 deterministic
        // virtual buckets (`series_id % 8`), spreading load across multiple ingesters.
        for i in 0..200 {
            let pod = format!("pod-{i:04}");
            builder
                .push_series(
                    "kube_pod_status_phase",
                    [
                        ("job", "kube-state-metrics"),
                        ("instance", "ksm-0:8080"),
                        ("pod", pod.as_str()),
                    ],
                    [Sample::new(1_000, 1.0)],
                )
                .unwrap();
        }
        let batch = builder.finish().unwrap().batch;
        let peers = test_peers(6);
        let shard_cfg = ShardByLabels::new(["job", "instance"])
            .unwrap()
            .with_sub_shard("job", "kube-state-metrics", 8)
            .unwrap();

        let counting = CountingRouter(AtomicUsize::new(0));
        let parts =
            partition_batch_by_shard("prod", &batch, &peers, &counting, &shard_cfg).unwrap();

        // 1 HRW lookup for normal target + at most 8 lookups for the 8 whale buckets (9 total for
        // 300 rows!).
        let calls = counting.0.load(Ordering::Relaxed);
        assert!(
            calls <= 9,
            "expected <= 9 cached HRW lookups for 300 rows (1 normal + 8 whale buckets), got {calls}"
        );

        let mut api_shards = HashSet::new();
        let mut ksm_shards = HashSet::new();
        let mut ksm_series_owner = HashMap::new();
        for (peer_idx, shard) in &parts {
            let names = shard.column_by_name(COL_NAME).unwrap().as_string_view();
            let sids = shard
                .column_by_name(COL_SERIES_ID)
                .unwrap()
                .as_primitive::<UInt64Type>();
            for r in 0..shard.num_rows() {
                if names.value(r) == "kube_pod_status_phase" {
                    ksm_shards.insert(*peer_idx);
                    ksm_series_owner.insert(sids.value(r), peers[*peer_idx].id.clone());
                } else {
                    api_shards.insert(*peer_idx);
                }
            }
        }
        assert_eq!(api_shards.len(), 1, "normal target must stay on 1 shard");
        assert!(
            ksm_shards.len() >= 3,
            "whale target should spread across >= 3 shards with 8 buckets, landed on {:?}",
            ksm_shards
        );

        // Determinism across routers with different peer ordering (HA dedup invariant).
        let mut rev_peers = peers.clone();
        rev_peers.reverse();
        let parts_rev =
            partition_batch_by_shard("prod", &batch, &rev_peers, &RendezvousRouter, &shard_cfg)
                .unwrap();
        for (peer_idx, shard) in &parts_rev {
            let names = shard.column_by_name(COL_NAME).unwrap().as_string_view();
            let sids = shard
                .column_by_name(COL_SERIES_ID)
                .unwrap()
                .as_primitive::<UInt64Type>();
            for r in 0..shard.num_rows() {
                if names.value(r) == "kube_pod_status_phase" {
                    assert_eq!(
                        ksm_series_owner.get(&sids.value(r)),
                        Some(&rev_peers[*peer_idx].id)
                    );
                }
            }
        }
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

        let by_team = ShardByLabels::new(["team"]).unwrap();
        let parts =
            partition_batch_by_shard("t1", &batch, &peers, &RendezvousRouter, &by_team).unwrap();
        let pay_owner = RendezvousRouter
            .route("t1", ShardKey::labels(&[("team", "payments")]), &peers)
            .unwrap();
        let search_owner = RendezvousRouter
            .route("t1", ShardKey::labels(&[("team", "search")]), &peers)
            .unwrap();
        let total_rows: usize = parts.iter().map(|(_, b)| b.num_rows()).sum();
        assert_eq!(total_rows, 6);
        for (peer_idx, _) in &parts {
            assert!(*peer_idx == pay_owner || *peer_idx == search_owner);
        }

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
                    .route("t1", ShardKey::labels(&[(COL_NAME, m)]), &peers)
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

    #[test]
    fn metric_name_fast_path_falls_back_to_series_id_for_empty_names() {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        for i in 0..10 {
            let inst = format!("10.0.0.{i}:8080");
            builder
                .push_series(
                    "placeholder",
                    [("job", "api"), ("instance", inst.as_str())],
                    [Sample::new(1_000, i as f64)],
                )
                .unwrap();
        }
        builder
            .push_series(
                "up",
                [("job", "api"), ("instance", "10.0.0.99:8080")],
                [Sample::new(1_000, 1.0)],
            )
            .unwrap();
        let built = builder.finish().unwrap().batch;

        // Replace `"placeholder"` rows with empty `""` metric names to simulate a hand-built
        // batch bypassing the RW 2.0 / OTAP decoders.
        let name_col_idx = built.schema().index_of(COL_NAME).unwrap();
        let orig_names = built.column(name_col_idx).as_string_view();
        let replaced_names: Vec<&str> = (0..orig_names.len())
            .map(|r| {
                let v = orig_names.value(r);
                if v == "placeholder" { "" } else { v }
            })
            .collect();
        let mut cols = built.columns().to_vec();
        cols[name_col_idx] = std::sync::Arc::new(StringViewArray::from(replaced_names));
        let batch = RecordBatch::try_new(built.schema(), cols).unwrap();

        let peers = test_peers(4);
        let fast_cfg = ShardByLabels::new([COL_NAME]).unwrap();
        assert!(fast_cfg.is_unbucketed_metric_name_only());
        // Adding a non-matching sub-shard rule routes via the general path with identical semantics.
        let general_cfg = ShardByLabels::new([COL_NAME])
            .unwrap()
            .with_sub_shard("job", "nonexistent", 2)
            .unwrap();
        assert!(!general_cfg.is_unbucketed_metric_name_only());

        let fast_parts =
            partition_batch_by_shard("t1", &batch, &peers, &RendezvousRouter, &fast_cfg).unwrap();
        let general_parts =
            partition_batch_by_shard("t1", &batch, &peers, &RendezvousRouter, &general_cfg)
                .unwrap();

        let owners = |parts: &[(usize, RecordBatch)]| -> BTreeMap<u64, usize> {
            let mut map = BTreeMap::new();
            for (peer_idx, shard) in parts {
                let sids = shard
                    .column_by_name(COL_SERIES_ID)
                    .unwrap()
                    .as_primitive::<UInt64Type>();
                for r in 0..shard.num_rows() {
                    map.insert(sids.value(r), *peer_idx);
                }
            }
            map
        };

        let fast_owners = owners(&fast_parts);
        let general_owners = owners(&general_parts);
        assert_eq!(fast_owners, general_owners);

        let empty_row_peers: HashSet<usize> = fast_parts
            .iter()
            .filter_map(|(peer_idx, shard)| {
                let names = shard.column_by_name(COL_NAME).unwrap().as_string_view();
                (0..shard.num_rows())
                    .any(|r| names.value(r).is_empty())
                    .then_some(*peer_idx)
            })
            .collect();
        assert!(
            empty_row_peers.len() >= 2,
            "empty metric-name rows should fall back to series_id and spread across peers"
        );
    }

    #[test]
    fn one_peer_gets_the_whole_batch_without_hashing_or_copying() {
        struct NeverRouter;
        impl ShardRouter for NeverRouter {
            fn route(&self, _: &str, _: ShardKey<'_>, _: &[Peer]) -> Option<usize> {
                panic!("one peer needs no hashing");
            }
        }
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        for job in ["api", "web"] {
            builder
                .push_series("up", [("job", job)], [Sample::new(1_000, 1.0)])
                .unwrap();
        }
        let batch = builder.finish().unwrap().batch;
        for shard_cfg in [
            ShardByLabels::default(),
            ShardByLabels::new(["__name__"]).unwrap(),
            ShardByLabels::new(["job"]).unwrap(),
        ] {
            let parts =
                partition_batch_by_shard("t1", &batch, &test_peers(1), &NeverRouter, &shard_cfg)
                    .unwrap();
            assert_eq!(parts.len(), 1);
            let (peer, part) = &parts[0];
            assert_eq!(*peer, 0);
            assert_eq!(part.num_rows(), batch.num_rows());
            // The same buffers, not a copy.
            for (got, want) in part.columns().iter().zip(batch.columns()) {
                assert!(Arc::ptr_eq(got, want));
            }
        }
        // An invalid batch is still rejected.
        let invalid = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
        assert!(matches!(
            partition_batch_by_shard(
                "t1",
                &invalid,
                &test_peers(1),
                &NeverRouter,
                &ShardByLabels::default()
            ),
            Err(RouterError::InvalidBatch(_))
        ));
    }

    #[test]
    fn gather_shard_batches_maps_arrow_take_error_to_internal() {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
            .unwrap();
        let batch = builder.finish().unwrap().batch;
        // Non-contiguous out-of-bounds indices force `take_record_batch` to fail without panicking.
        let rows_by_peer = BTreeMap::from([(0, vec![0, 99])]);
        let err = gather_shard_batches(&batch, rows_by_peer).unwrap_err();
        assert!(matches!(err, RouterError::Internal(_)), "got {err:?}");
        assert_eq!(err.http_status_code(), 500);
    }
}
