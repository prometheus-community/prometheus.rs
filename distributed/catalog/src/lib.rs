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

//! Minimal `CatalogAPI` contract ([`CatalogReader`], [`CatalogWriter`]) and embedded object-store
//! commit log for Distributed Prometheus.rs.
//!
//! Tracks active and retired `.vortex` file descriptors directly on object storage via
//! `PutMode::Create` numbered commits, periodic checkpoints, and `list_with_offset` incremental
//! tailing, without requiring an external database or standalone catalog service for MVP.

mod object_store_catalog;
mod view;

pub use object_store_catalog::{
    DEFAULT_CATALOG_PREFIX, DEFAULT_CHECKPOINT_INTERVAL, DEFAULT_MAX_COMMIT_RETRIES,
    DEFAULT_MAX_OBJECT_BYTES, ObjectStoreCatalogConfig, ObjectStoreCatalogReader,
    ObjectStoreCatalogWriter,
};
pub use view::{
    CatalogObservation, CatalogRefreshConfig, CatalogView, DEFAULT_MAX_PREWARM_FILES,
    DEFAULT_PREWARM_CONCURRENCY, run_catalog_refresh,
};

use std::sync::Arc;

use async_trait::async_trait;
use object_store::path::Path as ObjectPath;
use prometheus_schema::FileMeta;
use serde::{Deserialize, Serialize};
use thiserror::Error;

// TODO(bwplotka): Add is_retryable() and outcome() helpers once prom-ingester (#23) and
// prom-compactor (#25) wire up retry loops.
/// Errors returned by `CatalogAPI` implementations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CatalogError {
    /// Input descriptor, compaction request, or configuration violated catalog invariants; the
    /// request was rejected without writing.
    #[error("invalid catalog input: {0}")]
    InvalidInput(String),

    /// Optimistic compare-and-swap failed because one or more expected active inputs were already
    /// retired or missing and none of this compaction's outputs are active or retired in the
    /// catalog.
    ///
    /// Callers may safely delete their unreferenced compaction output objects only on this error.
    /// [`Self::InvalidInput`] means the request was rejected without writing, though an output
    /// `file_id` may already be active or retired in the catalog (for example on a mismatched
    /// retry or after input tombstones were purged), so callers must still not delete outputs
    /// automatically on `InvalidInput`. Any other error means the commit outcome is unknown and
    /// outputs must not be deleted.
    #[error(
        "compaction conflict: expected active inputs missing or retired: {missing_or_retired:?}"
    )]
    Conflict {
        /// File IDs from `expected_active_inputs` that were no longer active.
        missing_or_retired: Vec<String>,
    },

    /// Commit failed after exhausting optimistic `PutMode::Create` retries under contention.
    #[error("commit retries exhausted after {attempts} attempts: {last_error}")]
    RetriesExhausted {
        /// Number of attempts executed.
        attempts: usize,
        /// Last error observed.
        last_error: String,
    },

    /// Commit log listing jumped past an expected contiguous sequence version.
    #[error("missing commit log version {expected} (next observed: {found})")]
    MissingCommit {
        /// Next contiguous commit version expected by the reader.
        expected: u64,
        /// Lowest higher commit version observed in the listing.
        found: u64,
    },

    /// Commit or checkpoint file uses an unknown on-disk `format_version`.
    #[error("unsupported catalog format version {found} (supported: {supported})")]
    UnsupportedFormatVersion {
        /// `format_version` read from the commit or checkpoint object.
        found: u32,
        /// Format version supported by this binary.
        supported: u32,
    },

    /// Persisted catalog commit, checkpoint, or sequence state violated format invariants.
    #[error("corrupt catalog object `{path}`: {reason}")]
    Corrupt {
        /// Object path (or commit path at the failing version) where corruption was detected.
        path: String,
        /// Description of the violated invariant.
        reason: String,
    },

    /// Commit or checkpoint object is larger than
    /// [`ObjectStoreCatalogConfig::max_object_bytes`], so it was not read or not written.
    #[error("catalog object `{path}` is {size} bytes, above max_object_bytes ({limit})")]
    ObjectTooLarge {
        /// Path of the commit, checkpoint, or checkpoint pointer.
        path: String,
        /// Size of the object in bytes.
        size: u64,
        /// Configured limit in bytes.
        limit: u64,
    },

    /// Object store accepted a duplicate `PutMode::Create` instead of returning `AlreadyExists`.
    #[error(
        "object store does not enforce conditional PutMode::Create writes (probe `{path}` was overwritten)"
    )]
    UnsupportedConditionalPut {
        /// Probe object path that was unexpectedly overwritten.
        path: String,
    },

    /// Underlying `object_store` I/O failure.
    #[error("object store error: {0}")]
    ObjectStore(#[from] object_store::Error),

    /// JSON serialization or deserialization failure in commit log or checkpoint files.
    #[error("catalog codec error: {0}")]
    Codec(#[from] serde_json::Error),
}

/// Convenience result alias for [`CatalogError`].
pub type Result<T> = std::result::Result<T, CatalogError>;

/// Time-series resolution tier stored in the catalog.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    /// Raw scraped or ingested samples (`res=raw`).
    #[default]
    Raw,
    /// 5-minute downsampled rollup (`res=5m`).
    FiveMin,
    /// 1-hour downsampled rollup (`res=1h`).
    OneHour,
}

/// Compact metadata describing one immutable `.vortex` file tracked by the catalog.
///
/// Heavy per-column label min/max statistics stay inside `.vortex` footers rather than catalog
/// commits so manifest size and querier RAM stay bounded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDescriptor {
    /// Globally unique file identifier (for example a ULID).
    pub file_id: String,
    /// Canonical `object_store::path::Path` string relative to the bucket root (already encoded
    /// as returned by `Path::as_ref()` / `Path::to_string()`, parsed with `Path::parse` without
    /// re-encoding).
    pub path: String,
    /// Tenant owning this file.
    pub tenant_id: String,
    /// Compaction level (`0` = L0, `1` = L1, `2` = L2, ...).
    pub level: u8,
    /// Resolution tier (`raw`, `five_min`, `one_hour`).
    #[serde(default)]
    pub resolution: Resolution,
    /// Minimum sample timestamp in Unix milliseconds (inclusive).
    pub min_ts: i64,
    /// Maximum sample timestamp in Unix milliseconds (inclusive).
    pub max_ts: i64,
    /// File size in bytes on object storage.
    pub size_bytes: u64,
    /// Number of chunk rows in the file.
    pub row_count: u64,
    /// Total number of individual samples across all chunk rows.
    pub sample_count: u64,
    /// Sorted unique metric names (`__name__`) present in the file.
    pub metric_names: Vec<String>,
    /// Columnar schema version (matching `prometheus_schema::FileMeta::schema_version`).
    pub schema_version: String,
    /// Physical layout identifier (for example `chunk_hot_variant_v1`).
    pub layout: String,
    /// Shredded hot label names in schema sort-key order.
    pub hot_labels: Vec<String>,
}

impl FileDescriptor {
    /// Builds a [`FileDescriptor`] from a finalized [`FileMeta`] produced by `prometheus-schema`
    /// or `prometheus-vortex`.
    #[must_use]
    pub fn from_file_meta(
        file_id: impl Into<String>,
        path: impl Into<String>,
        tenant_id: impl Into<String>,
        level: u8,
        resolution: Resolution,
        meta: &FileMeta,
    ) -> Self {
        Self {
            file_id: file_id.into(),
            path: path.into(),
            tenant_id: tenant_id.into(),
            level,
            resolution,
            min_ts: meta.min_ts,
            max_ts: meta.max_ts,
            size_bytes: meta.size_bytes,
            row_count: meta.row_count,
            sample_count: meta.sample_count,
            metric_names: meta.metric_names.clone(),
            schema_version: meta.schema_version.clone(),
            layout: meta.layout.clone(),
            hot_labels: meta.hot_labels.clone(),
        }
    }

    /// Validates required fields, non-zero row count, and timestamp bounds.
    pub fn validate(&self) -> Result<()> {
        if self.file_id.is_empty() {
            return Err(CatalogError::InvalidInput(
                "file_id must not be empty".to_owned(),
            ));
        }
        if self.path.is_empty() {
            return Err(CatalogError::InvalidInput(
                "path must not be empty".to_owned(),
            ));
        }
        match ObjectPath::parse(&self.path) {
            Ok(parsed) if !parsed.as_ref().is_empty() => {}
            Ok(_) => {
                return Err(CatalogError::InvalidInput(format!(
                    "file `{}` has empty object path",
                    self.file_id
                )));
            }
            Err(err) => {
                return Err(CatalogError::InvalidInput(format!(
                    "file `{}` has invalid object path `{}`: {err}",
                    self.file_id, self.path
                )));
            }
        }
        if self.tenant_id.is_empty() {
            return Err(CatalogError::InvalidInput(
                "tenant_id must not be empty".to_owned(),
            ));
        }
        if self.row_count == 0 {
            return Err(CatalogError::InvalidInput(format!(
                "file `{}` must have row_count > 0",
                self.file_id
            )));
        }
        if self.min_ts > self.max_ts {
            return Err(CatalogError::InvalidInput(format!(
                "file `{}` has min_ts {} > max_ts {}",
                self.file_id, self.min_ts, self.max_ts
            )));
        }
        if self.schema_version.is_empty() {
            return Err(CatalogError::InvalidInput(format!(
                "file `{}` has empty schema_version",
                self.file_id
            )));
        }
        if self.metric_names.windows(2).any(|w| w[0] >= w[1]) {
            return Err(CatalogError::InvalidInput(format!(
                "file `{}` metric_names must be sorted and unique",
                self.file_id
            )));
        }
        Ok(())
    }

    /// Returns `true` if this file contains rows and overlaps `[start_ms, end_ms]` inclusive.
    #[inline]
    #[must_use]
    pub fn overlaps_time(&self, start_ms: i64, end_ms: i64) -> bool {
        self.row_count > 0 && self.max_ts >= start_ms && self.min_ts <= end_ms
    }

    /// Returns `true` if `metric_name` appears in [`Self::metric_names`].
    #[inline]
    #[must_use]
    pub fn may_match_name(&self, metric_name: &str) -> bool {
        self.metric_names
            .binary_search_by(|m| m.as_str().cmp(metric_name))
            .is_ok()
    }
}

/// Tombstone recorded when a compaction retires an active file, retained for asynchronous GC grace
/// periods so in-flight queriers finish reading safely.
///
/// The GC grace period must exceed the largest [`CatalogView::max_staleness`] across queriers plus
/// the longest query duration, because a view can still return retired files until it refreshes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredFile {
    /// Retired file identifier.
    pub file_id: String,
    /// Canonical `object_store::path::Path` string of the retired file (matching
    /// [`FileDescriptor::path`]).
    pub path: String,
    /// Tenant owning the retired file.
    pub tenant_id: String,
    /// Unix millisecond timestamp when the file was retired.
    pub retired_at_ms: i64,
}

/// Query predicate passed to [`CatalogReader::prune_files`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneQuery {
    /// Tenant whose active files should be pruned.
    pub tenant_id: String,
    /// Inclusive lower bound timestamp in Unix milliseconds.
    pub min_ts: i64,
    /// Inclusive upper bound timestamp in Unix milliseconds.
    pub max_ts: i64,
    /// Optional set of target metric names (`__name__`); `None` matches all metric names, and an
    /// empty `Some` matches no files.
    pub metric_names: Option<Vec<String>>,
    /// Resolution tier to query.
    pub resolution: Resolution,
    /// Optional schema version filter so compactors or queriers skip incompatible files.
    pub schema_version: Option<String>,
}

impl PruneQuery {
    /// Creates a raw-resolution pruning query covering `[min_ts, max_ts]` for `tenant_id`.
    #[must_use]
    pub fn new(tenant_id: impl Into<String>, min_ts: i64, max_ts: i64) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            min_ts,
            max_ts,
            metric_names: None,
            resolution: Resolution::Raw,
            schema_version: None,
        }
    }

    /// Restricts pruning to files containing at least one metric in `names`.
    ///
    /// Passing an empty iterator sets [`Self::metric_names`] to `Some(vec![])`, which matches no
    /// files (for example when a selector's `__name__` matcher resolves to an empty set). Omit
    /// this call or leave `metric_names` as `None` to match all metric names.
    #[must_use]
    pub fn with_metric_names<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.metric_names = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the target [`Resolution`].
    #[must_use]
    pub const fn with_resolution(mut self, resolution: Resolution) -> Self {
        self.resolution = resolution;
        self
    }

    /// Restricts pruning to files matching `schema_version`.
    #[must_use]
    pub fn with_schema_version(mut self, schema_version: impl Into<String>) -> Self {
        self.schema_version = Some(schema_version.into());
        self
    }
}

/// Optimistic compare-and-swap request retiring compacted inputs and activating new outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionCommit {
    /// Active file IDs that must still be active for the commit to succeed.
    pub expected_active_inputs: Vec<String>,
    /// Newly uploaded non-empty compacted files (`row_count > 0`) to activate atomically. Omit
    /// empty outputs instead of registering a zero-row file.
    pub new_outputs: Vec<FileDescriptor>,
    /// Unix millisecond timestamp stamped onto retired tombstones for GC grace periods.
    ///
    /// The GC grace period must exceed the largest [`CatalogView::max_staleness`] across queriers
    /// plus the longest query duration, because a [`CatalogView`] can still return retired files
    /// until its cached snapshot refreshes and in-flight queries finish.
    pub retired_at_ms: i64,
}

/// Mutation submitted to [`CatalogWriter::commit`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommitRequest {
    /// Appends one or more newly uploaded L0 `.vortex` file descriptors (all must have `level == 0`
    /// and `row_count > 0`).
    ///
    /// Because L0 registration stays blind-append across separate commits, every `file_id` must be
    /// globally unique forever (for example a ULID, never derived from time range or content that
    /// could repeat after compaction). Duplicates within the same request return
    /// [`CatalogError::InvalidInput`], whereas a `RegisterL0` reusing an already-active or retired
    /// `file_id` from an earlier commit still returns `Ok(version)` and is silently skipped during
    /// replay.
    RegisterL0(Vec<FileDescriptor>),
    /// Atomically verifies `expected_active_inputs` are active, retires them with `retired_at_ms`,
    /// and activates `new_outputs`. All inputs and outputs must share one tenant and resolution.
    Compact(CompactionCommit),
}

/// Validates `query` before hitting a backend. Returns `Ok(false)` for an inverted time range.
pub(crate) fn validate_prune_query(query: &PruneQuery) -> Result<bool> {
    if query.tenant_id.is_empty() {
        return Err(CatalogError::InvalidInput(
            "prune_files tenant_id must not be empty".to_owned(),
        ));
    }
    Ok(query.min_ts <= query.max_ts)
}

/// Backend-agnostic read contract for `CatalogAPI`.
///
/// Authoritative readers such as [`ObjectStoreCatalogReader`] synchronize to the latest committed
/// state before returning and should be used by `prom-compactor` planning and garbage collection.
/// Bounded-staleness query paths (such as `prom-querier` and `prom-ruler`) should wrap the reader
/// in [`CatalogView`].
#[async_trait]
pub trait CatalogReader: Send + Sync {
    /// Returns active file descriptors overlapping `query`.
    async fn prune_files(&self, query: &PruneQuery) -> Result<Vec<Arc<FileDescriptor>>>;

    // TODO(bwplotka): #93 Move retired_files() into a dedicated GC trait alongside tombstone
    // purging so CatalogView cannot be passed to GC.
    /// Returns retired file tombstones for garbage collection.
    async fn retired_files(&self) -> Result<Vec<RetiredFile>>;
}

/// Backend-agnostic write contract for `CatalogAPI`, shared by `prom-ingester` and
/// `prom-compactor`.
#[async_trait]
pub trait CatalogWriter: Send + Sync {
    /// Applies `request` to the catalog and returns the committed log sequence version.
    ///
    /// For [`CommitRequest::RegisterL0`], `file_id` values must be globally unique forever:
    /// duplicate IDs that are already active or retired from an earlier commit are committed as
    /// blind appends (`Ok(version)`) and ignored on replay rather than rejected.
    ///
    /// For [`CommitRequest::Compact`]:
    /// - Returns [`CatalogError::Conflict`] only when one or more expected inputs were already
    ///   retired or missing and none of this compaction's `new_outputs` are active or retired in
    ///   the catalog; only then may the caller delete its unreferenced output objects.
    /// - If a prior attempt already landed before a client timeout or transient I/O error, retrying
    ///   the same [`CompactionCommit`] (with non-empty `new_outputs`) succeeds idempotently once
    ///   all expected inputs are retired and all outputs are already active or retired.
    /// - Returns [`CatalogError::InvalidInput`] when the request is rejected without writing (for
    ///   example invalid descriptors, mixed tenant or resolution, or a mismatched retry where an
    ///   output `file_id` is already active or retired). Do not retry unchanged, and do not delete
    ///   output objects automatically because one of them may already belong to the catalog.
    /// - Any other error (or a caller-side timeout cancelling the future) means the commit outcome
    ///   is unknown: the write may have persisted, so callers must not delete output objects and
    ///   should retry instead.
    async fn commit(&self, request: CommitRequest) -> Result<u64>;
}
