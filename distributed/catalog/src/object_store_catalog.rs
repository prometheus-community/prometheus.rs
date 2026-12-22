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

//! Embedded Delta-Lake-style append-only commit log over `object_store` (`PutMode::Create`).

use std::collections::{BTreeMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};

use crate::{
    Catalog, CatalogError, CompactionCommit, FileDescriptor, PruneQuery, Resolution, Result,
    RetiredFile,
};

/// Default object-store key prefix for catalog commit logs and checkpoints.
pub const DEFAULT_CATALOG_PREFIX: &str = "v1/catalog";
/// Default number of commits between compacted JSON checkpoints.
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 50;
/// Default maximum `PutMode::Create` retry attempts under concurrent commit contention.
pub const DEFAULT_MAX_COMMIT_RETRIES: usize = 32;

const COMMIT_SUFFIX: &str = ".commit.json";
const CHECKPOINT_SUFFIX: &str = ".checkpoint.json";
const LAST_CHECKPOINT_NAME: &str = "_last_checkpoint";

static COMMIT_ID_SEQ: AtomicU64 = AtomicU64::new(0);

/// Generates a 128-bit hex commit identifier using OS-seeded `RandomState`, process ID, wall time,
/// and a process-local monotonic counter without adding a random/UUID crate dependency.
fn next_commit_id() -> String {
    let seq = COMMIT_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let pid = std::process::id();
    let hi = RandomState::new().hash_one((nanos, pid, seq, 0u8));
    let lo = RandomState::new().hash_one((nanos, pid, seq, 1u8));
    format!("{hi:016x}{lo:016x}")
}

/// Configuration for [`ObjectStoreCatalog`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectStoreCatalogConfig {
    /// Prefix under which commits (`commits/`) and checkpoints (`checkpoints/`) are stored.
    pub prefix: String,
    /// Write a compacted JSON checkpoint after `commit_compaction` whenever
    /// `version - last_checkpoint >= checkpoint_interval`.
    /// Set to `0` to disable automatic checkpoints.
    ///
    /// `register_l0` stays blind-append and never triggers automatic checkpoints; callers without
    /// a compactor can call [`ObjectStoreCatalog::write_checkpoint`] explicitly.
    pub checkpoint_interval: u64,
    /// Maximum optimistic `PutMode::Create` attempts on `AlreadyExists` contention.
    pub max_commit_retries: usize,
    /// Base delay for jittered exponential backoff between retries.
    pub base_retry_backoff: Duration,
    /// Upper bound on backoff delay between retries.
    pub max_retry_backoff: Duration,
}

impl Default for ObjectStoreCatalogConfig {
    fn default() -> Self {
        Self {
            prefix: DEFAULT_CATALOG_PREFIX.to_owned(),
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            max_commit_retries: DEFAULT_MAX_COMMIT_RETRIES,
            base_retry_backoff: Duration::from_millis(5),
            max_retry_backoff: Duration::from_millis(250),
        }
    }
}

impl ObjectStoreCatalogConfig {
    /// Validates configuration parameters.
    pub fn validate(&self) -> Result<()> {
        if self.prefix.trim_matches('/').is_empty() {
            return Err(CatalogError::InvalidInput(
                "catalog prefix must not be empty".to_owned(),
            ));
        }
        if self.max_commit_retries == 0 {
            return Err(CatalogError::InvalidInput(
                "max_commit_retries must be greater than 0".to_owned(),
            ));
        }
        Ok(())
    }
}

/// On-disk JSON representation of one numbered commit log entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CommitLogEntry {
    version: u64,
    /// Unique identifier for the logical commit so writers recognize their own entry on a retried
    /// conditional PUT that returns `AlreadyExists`.
    commit_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    add: Vec<FileDescriptor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retire: Vec<RetiredFile>,
}

/// On-disk JSON representation of a compacted catalog checkpoint at `version`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct CatalogSnapshot {
    version: u64,
    /// Active files keyed by `file_id` for O(log N) lookup and deterministic serialization.
    active: BTreeMap<String, FileDescriptor>,
    /// Retired tombstones keyed by `file_id` for asynchronous garbage collection.
    retired: BTreeMap<String, RetiredFile>,
}

impl CatalogSnapshot {
    fn apply(&mut self, entry: CommitLogEntry) -> Result<()> {
        if entry.version <= self.version {
            return Ok(());
        }
        for retired in entry.retire {
            self.active.remove(&retired.file_id);
            self.retired.insert(retired.file_id.clone(), retired);
        }
        for file in entry.add {
            // File IDs are immutable and unique; skip late adds of already-retired files so a
            // blind-append `register_l0` retry cannot resurrect a tombstoned file.
            if self.retired.contains_key(&file.file_id) {
                continue;
            }
            self.active.insert(file.file_id.clone(), file);
        }
        self.version = entry.version;
        Ok(())
    }
}

/// Pointer stored at `<prefix>/_last_checkpoint`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LastCheckpoint {
    version: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct RefreshState {
    /// Incremented whenever a new snapshot sync starts executing object-store I/O.
    started_seq: u64,
    /// Set to the sync's `started_seq` once it completes successfully.
    completed_seq: u64,
}

#[derive(Debug, Clone, Copy)]
enum RefreshPolicy {
    /// Reuse any refresh that succeeds after this call began, including one already in flight.
    Coalesce,
    /// Require a snapshot at or beyond `min_version`, or a refresh that started after this call
    /// began, so compaction retries do not reuse a listing started before a conflicting commit.
    Fresh { min_version: u64 },
}

/// Embedded [`Catalog`] persisted directly on `object_store` via `PutMode::Create` numbered commits
/// (`00000000000000000001.commit.json`, ...), periodic JSON checkpoints, and `list_with_offset`
/// incremental tailing.
///
/// Avoiding `PutMode::Update` (`If-Match`) lets the exact same implementation run on S3, GCS,
/// Azure, `LocalFileSystem`, and `InMemory` stores.
///
/// Read methods ([`Catalog::prune_files`] and [`Catalog::retired_files`]) read the locally cached
/// snapshot without performing object-store I/O, so callers such as `prom-querier` should invoke
/// [`Catalog::refresh`] on startup and on a periodic interval.
#[derive(Debug)]
pub struct ObjectStoreCatalog {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    config: ObjectStoreCatalogConfig,
    /// Cached in-memory snapshot wrapped in `Arc` so reads release the lock immediately and sync
    /// I/O runs without holding the write lock.
    snapshot: RwLock<Arc<CatalogSnapshot>>,
    /// Serializes remote snapshot sync I/O so concurrent callers coalesce on one refresh and
    /// cancelled callers automatically release leadership.
    refresh_mu: Mutex<()>,
    /// Tracks refresh generations across `refresh_mu` waiters (never held across `.await`).
    refresh_state: std::sync::Mutex<RefreshState>,
    /// Highest commit version known to blind-append writers (`register_l0`), avoiding full replay.
    latest_known_version: RwLock<u64>,
    /// Highest checkpoint version observed in storage or written by this instance.
    last_checkpoint_version: AtomicU64,
    /// Number of best-effort automatic checkpoints that failed after a commit succeeded.
    checkpoint_failures: AtomicU64,
}

impl ObjectStoreCatalog {
    /// Creates an [`ObjectStoreCatalog`] backed by `store`.
    pub fn new(store: Arc<dyn ObjectStore>, config: ObjectStoreCatalogConfig) -> Result<Self> {
        config.validate()?;
        let prefix = config.prefix.trim_matches('/').to_owned();
        Ok(Self {
            store,
            prefix,
            config,
            snapshot: RwLock::new(Arc::new(CatalogSnapshot::default())),
            refresh_mu: Mutex::new(()),
            refresh_state: std::sync::Mutex::new(RefreshState::default()),
            latest_known_version: RwLock::new(0),
            last_checkpoint_version: AtomicU64::new(0),
            checkpoint_failures: AtomicU64::new(0),
        })
    }

    /// Returns how many best-effort automatic checkpoints failed after a commit succeeded.
    #[must_use]
    pub fn checkpoint_failures(&self) -> u64 {
        self.checkpoint_failures.load(Ordering::Relaxed)
    }

    fn commits_prefix(&self) -> ObjectPath {
        ObjectPath::from(format!("{}/commits", self.prefix))
    }

    fn commit_path(&self, version: u64) -> ObjectPath {
        ObjectPath::from(format!(
            "{}/commits/{version:020}{COMMIT_SUFFIX}",
            self.prefix
        ))
    }

    fn checkpoint_path(&self, version: u64) -> ObjectPath {
        ObjectPath::from(format!(
            "{}/checkpoints/{version:020}{CHECKPOINT_SUFFIX}",
            self.prefix
        ))
    }

    fn last_checkpoint_path(&self) -> ObjectPath {
        ObjectPath::from(format!("{}/{LAST_CHECKPOINT_NAME}", self.prefix))
    }

    fn parse_commit_version(path: &ObjectPath) -> Option<u64> {
        let filename = path.filename()?;
        let num = filename.strip_suffix(COMMIT_SUFFIX)?;
        num.parse::<u64>().ok()
    }

    async fn advance_latest_known_version(&self, version: u64) -> u64 {
        let mut known = self.latest_known_version.write().await;
        if version > *known {
            *known = version;
        }
        *known
    }

    /// Discovers the highest committed version without downloading or replaying commit contents.
    async fn discover_latest_version(&self) -> Result<u64> {
        let mut high = *self.latest_known_version.read().await;
        if high == 0
            && let Some(cp) = self.read_last_checkpoint().await?
        {
            high = high.max(cp.version);
        }

        let commits_prefix = self.commits_prefix();
        let mut stream = if high > 0 {
            let offset = self.commit_path(high);
            self.store.list_with_offset(Some(&commits_prefix), &offset)
        } else {
            self.store.list(Some(&commits_prefix))
        };

        while let Some(meta) = stream.try_next().await? {
            if let Some(v) = Self::parse_commit_version(&meta.location) {
                high = high.max(v);
            }
        }

        Ok(self.advance_latest_known_version(high).await)
    }

    async fn read_last_checkpoint(&self) -> Result<Option<LastCheckpoint>> {
        match self.store.get(&self.last_checkpoint_path()).await {
            Ok(resp) => {
                let bytes = resp.bytes().await?;
                let cp: LastCheckpoint = serde_json::from_slice(&bytes)?;
                self.last_checkpoint_version
                    .fetch_max(cp.version, Ordering::Relaxed);
                Ok(Some(cp))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn read_commit(&self, path: &ObjectPath) -> Result<CommitLogEntry> {
        let bytes = self.store.get(path).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn load_checkpoint_at_least(&self, min_version: u64) -> Result<Option<CatalogSnapshot>> {
        let Some(last_cp) = self.read_last_checkpoint().await? else {
            return Ok(None);
        };
        if last_cp.version < min_version {
            return Ok(None);
        }
        // Derive the path from `version` rather than deserializing a stored string so
        // percent-encoded prefixes (such as `team~a/catalog`) are not encoded twice.
        let cp_path = self.checkpoint_path(last_cp.version);
        match self.store.get(&cp_path).await {
            Ok(resp) => {
                let bytes = resp.bytes().await?;
                let loaded: CatalogSnapshot = serde_json::from_slice(&bytes)?;
                if loaded.version != last_cp.version {
                    return Err(CatalogError::InvalidInput(format!(
                        "checkpoint `{cp_path}` reports version {}, expected {}",
                        loaded.version, last_cp.version
                    )));
                }
                Ok(Some(loaded))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn list_commits_after(&self, version: u64) -> Result<Vec<(u64, ObjectPath)>> {
        let commits_prefix = self.commits_prefix();
        let mut stream = if version > 0 {
            let offset = self.commit_path(version);
            self.store.list_with_offset(Some(&commits_prefix), &offset)
        } else {
            self.store.list(Some(&commits_prefix))
        };

        let mut pending: Vec<(u64, ObjectPath)> = Vec::new();
        while let Some(meta) = stream.try_next().await? {
            if let Some(v) = Self::parse_commit_version(&meta.location)
                && v > version
            {
                pending.push((v, meta.location));
            }
        }
        // `LocalFileSystem::list_with_offset` does not guarantee sorted order on every OS, so sort
        // and deduplicate by sequence number before applying.
        pending.sort_unstable_by_key(|(v, _)| *v);
        pending.dedup_by_key(|(v, _)| *v);
        Ok(pending)
    }

    fn read_refresh_state(&self) -> RefreshState {
        *self
            .refresh_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn sync_snapshot(&self) -> Result<u64> {
        self.sync_snapshot_with(RefreshPolicy::Coalesce).await
    }

    async fn sync_snapshot_fresh(&self, min_version: u64) -> Result<u64> {
        self.sync_snapshot_with(RefreshPolicy::Fresh { min_version })
            .await
    }

    /// Synchronizes the cached snapshot while coalescing concurrent callers behind `refresh_mu`
    /// and running all object-store I/O outside `snapshot`.
    async fn sync_snapshot_with(&self, policy: RefreshPolicy) -> Result<u64> {
        let observed = self.read_refresh_state();
        let _guard = self.refresh_mu.lock().await;

        let current_version = self.snapshot.read().await.version;
        let after = self.read_refresh_state();
        let satisfied = match policy {
            RefreshPolicy::Coalesce => after.completed_seq > observed.completed_seq,
            RefreshPolicy::Fresh { min_version } => {
                current_version >= min_version || after.completed_seq > observed.started_seq
            }
        };
        if satisfied {
            return Ok(current_version);
        }

        let my_seq = {
            let mut st = self
                .refresh_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.started_seq += 1;
            st.started_seq
        };

        // Only advance `completed_seq` on success so failed or cancelled callers let the next
        // waiter retry instead of inheriting an outdated snapshot.
        let version = self.run_snapshot_sync().await?;
        {
            let mut st = self
                .refresh_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.completed_seq = my_seq;
        }
        Ok(version)
    }

    /// Loads the latest checkpoint (when cold or when a gap is covered by a newer checkpoint) and
    /// tails contiguous commits via `list_with_offset` without holding `snapshot`.
    async fn run_snapshot_sync(&self) -> Result<u64> {
        let base = Arc::clone(&*self.snapshot.read().await);
        // Lazily clone `base` only when a checkpoint or new commit is fetched so no-op refreshes
        // avoid copying the snapshot and never acquire the write lock.
        let mut working: Option<CatalogSnapshot> = None;
        let cur_version = |working: &Option<CatalogSnapshot>| {
            working.as_ref().map_or(base.version, |s| s.version)
        };

        // On cold start (version 0), jump straight to the latest checkpoint if one exists so
        // readers never replay from commit 1.
        if base.version == 0
            && let Some(loaded) = self.load_checkpoint_at_least(1).await?
        {
            working = Some(loaded);
        }

        let mut retried_gap_at: Option<u64> = None;
        loop {
            let pending = self.list_commits_after(cur_version(&working)).await?;
            let mut gap: Option<(u64, u64)> = None;
            for (version, path) in pending {
                let expected = cur_version(&working).checked_add(1).ok_or_else(|| {
                    CatalogError::InvalidInput("catalog sequence version overflowed u64".to_owned())
                })?;
                if version != expected {
                    gap = Some((expected, version));
                    break;
                }
                let entry = self.read_commit(&path).await?;
                if entry.version != expected {
                    return Err(CatalogError::InvalidInput(format!(
                        "commit `{path}` reports version {}, expected {expected}",
                        entry.version
                    )));
                }
                working
                    .get_or_insert_with(|| (*base).clone())
                    .apply(entry)?;
            }

            let Some((expected, found)) = gap else {
                break;
            };
            // Re-list once before failing in case a listing raced with a concurrent writer (for
            // example a `LocalFileSystem` directory walk).
            if retried_gap_at != Some(expected) {
                retried_gap_at = Some(expected);
                continue;
            }
            // If the gap persists, jump forward when a newer checkpoint covers `expected` (for
            // example after older commits were pruned while this reader lagged behind).
            if let Some(loaded) = self.load_checkpoint_at_least(expected).await? {
                working = Some(loaded);
                retried_gap_at = None;
                continue;
            }
            return Err(CatalogError::MissingCommit { expected, found });
        }

        let version = if let Some(updated) = working {
            let mut snap = self.snapshot.write().await;
            // Only swap forward so a concurrent `commit_compaction` that already applied a newer
            // version locally is never overwritten.
            if updated.version > snap.version {
                *snap = Arc::new(updated);
            }
            snap.version
        } else {
            self.snapshot.read().await.version
        };

        self.advance_latest_known_version(version).await;
        Ok(version)
    }

    /// Attempts to write `entry` with `PutMode::Create`.
    ///
    /// Returns `Ok(true)` if the write created the object or if `AlreadyExists` was caused by our
    /// own earlier write persisting before a transient error and internal retry. Returns `Ok(false)`
    /// if a different writer won `entry.version`.
    async fn put_commit_idempotent(&self, entry: &CommitLogEntry) -> Result<bool> {
        let bytes = serde_json::to_vec(entry)?;
        let path = self.commit_path(entry.version);
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(bytes),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self.read_commit(&path).await?;
                Ok(existing.commit_id == entry.commit_id)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Writes a compacted checkpoint at the current synced version and updates `_last_checkpoint`.
    pub async fn write_checkpoint(&self) -> Result<u64> {
        self.sync_snapshot().await?;
        // Read `version` and payload from the same snapshot `Arc` outside the read lock so the
        // checkpoint filename always matches its serialized body.
        let snap = Arc::clone(&*self.snapshot.read().await);
        let version = snap.version;
        if version == 0 {
            return Ok(0);
        }
        let payload = serde_json::to_vec(&*snap)?;
        let cp_path = self.checkpoint_path(version);
        // Ignore AlreadyExists if another writer wrote the exact same immutable version checkpoint.
        match self
            .store
            .put_opts(
                &cp_path,
                PutPayload::from(payload),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(e) => return Err(e.into()),
        }

        // Best-effort update: the read and `put` are separate, so a slow writer can overwrite
        // `_last_checkpoint` with an older version (costing only extra commit replay today).
        // Future commit pruning must not rely on this pointer moving monotonically.
        let should_update = match self.read_last_checkpoint().await? {
            Some(existing) => version > existing.version,
            None => true,
        };
        if should_update {
            let pointer = LastCheckpoint { version };
            let ptr_bytes = serde_json::to_vec(&pointer)?;
            self.store
                .put(&self.last_checkpoint_path(), PutPayload::from(ptr_bytes))
                .await?;
            self.last_checkpoint_version
                .fetch_max(version, Ordering::Relaxed);
        }
        Ok(version)
    }

    async fn maybe_checkpoint(&self, committed_version: u64) {
        let interval = self.config.checkpoint_interval;
        if interval == 0 {
            return;
        }
        let known_cp = self.last_checkpoint_version.load(Ordering::Relaxed);
        if committed_version.saturating_sub(known_cp) < interval {
            return;
        }
        // Re-check `_last_checkpoint` before writing so a recent checkpoint from another compactor
        // suppresses a duplicate checkpoint here.
        match self.read_last_checkpoint().await {
            Ok(Some(existing)) if committed_version.saturating_sub(existing.version) < interval => {
                return;
            }
            Ok(_) => {}
            Err(_) => {
                self.checkpoint_failures.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        // Checkpointing is a read optimization; never fail an already-committed log write if the
        // best-effort checkpoint races or hits a transient error, but count the failure so callers
        // can surface persistent write errors (for example via metrics or alerts).
        if self.write_checkpoint().await.is_err() {
            self.checkpoint_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn backoff(&self, attempt: usize) {
        let shift = (attempt as u32).min(10);
        let base_ms = self.config.base_retry_backoff.as_millis() as u64;
        let max_ms = self.config.max_retry_backoff.as_millis() as u64;
        let cap_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms).max(1);
        let jitter = RandomState::new().hash_one(attempt as u64) % cap_ms;
        tokio::time::sleep(Duration::from_millis(jitter.max(1))).await;
    }
}

#[async_trait]
impl Catalog for ObjectStoreCatalog {
    async fn register_l0(&self, files: Vec<FileDescriptor>) -> Result<u64> {
        if files.is_empty() {
            return Err(CatalogError::InvalidInput(
                "register_l0 requires at least one file descriptor".to_owned(),
            ));
        }
        let mut seen_ids = HashSet::with_capacity(files.len());
        for f in &files {
            f.validate()?;
            if !seen_ids.insert(f.file_id.as_str()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate file_id `{}` in register_l0 request",
                    f.file_id
                )));
            }
        }

        // Blind-append at N+1 after discovering the latest version N without replaying older
        // commit payloads.
        let commit_id = next_commit_id();
        let mut last_err = String::new();
        for attempt in 0..self.config.max_commit_retries {
            let latest = self.discover_latest_version().await?;
            let next_version = latest.checked_add(1).ok_or_else(|| {
                CatalogError::InvalidInput("catalog sequence version overflowed u64".to_owned())
            })?;
            let entry = CommitLogEntry {
                version: next_version,
                commit_id: commit_id.clone(),
                add: files.clone(),
                retire: Vec::new(),
            };
            if self.put_commit_idempotent(&entry).await? {
                self.advance_latest_known_version(next_version).await;
                return Ok(next_version);
            }
            last_err = format!("commit version {next_version} already exists");
            self.advance_latest_known_version(next_version).await;
            self.backoff(attempt).await;
        }

        Err(CatalogError::RetriesExhausted {
            attempts: self.config.max_commit_retries,
            last_error: last_err,
        })
    }

    async fn prune_files(&self, query: &PruneQuery) -> Result<Vec<FileDescriptor>> {
        if query.tenant_id.is_empty() {
            return Err(CatalogError::InvalidInput(
                "prune_files tenant_id must not be empty".to_owned(),
            ));
        }
        if query.min_ts > query.max_ts {
            return Ok(Vec::new());
        }

        // Read from the cached snapshot without triggering remote I/O; callers refresh explicitly.
        let snap = Arc::clone(&*self.snapshot.read().await);
        let mut matched: Vec<FileDescriptor> = snap
            .active
            .values()
            .filter(|f| {
                if f.tenant_id != query.tenant_id || f.resolution != query.resolution {
                    return false;
                }
                if !f.overlaps_time(query.min_ts, query.max_ts) {
                    return false;
                }
                if let Some(sv) = &query.schema_version
                    && f.schema_version != *sv
                {
                    return false;
                }
                if let Some(names) = &query.metric_names
                    && !names.iter().any(|n| f.may_match_name(n))
                {
                    return false;
                }
                true
            })
            .cloned()
            .collect();
        matched.sort_by(|a, b| {
            a.min_ts
                .cmp(&b.min_ts)
                .then_with(|| a.file_id.cmp(&b.file_id))
        });
        Ok(matched)
    }

    async fn commit_compaction(&self, commit: CompactionCommit) -> Result<u64> {
        if commit.expected_active_inputs.is_empty() {
            return Err(CatalogError::InvalidInput(
                "commit_compaction requires at least one expected_active_input".to_owned(),
            ));
        }
        let mut unique_inputs = HashSet::with_capacity(commit.expected_active_inputs.len());
        for id in &commit.expected_active_inputs {
            if id.is_empty() {
                return Err(CatalogError::InvalidInput(
                    "expected_active_inputs must not contain empty file IDs".to_owned(),
                ));
            }
            if !unique_inputs.insert(id.as_str()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate file_id `{id}` in expected_active_inputs"
                )));
            }
        }
        let mut unique_outputs = HashSet::with_capacity(commit.new_outputs.len());
        for out in &commit.new_outputs {
            out.validate()?;
            if !unique_outputs.insert(out.file_id.as_str()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate file_id `{}` in new_outputs",
                    out.file_id
                )));
            }
            if unique_inputs.contains(out.file_id.as_str()) {
                return Err(CatalogError::InvalidInput(format!(
                    "file_id `{}` appears in both expected_active_inputs and new_outputs",
                    out.file_id
                )));
            }
        }

        let commit_id = next_commit_id();
        let mut last_err = String::new();
        let mut retry_min_version: Option<u64> = None;
        for attempt in 0..self.config.max_commit_retries {
            match retry_min_version {
                Some(min_version) => self.sync_snapshot_fresh(min_version).await?,
                None => self.sync_snapshot().await?,
            };
            let snap = Arc::clone(&*self.snapshot.read().await);
            let current_version = snap.version;
            let (retire_entries, missing_or_retired, invalid_reason) = {
                let mut missing = Vec::new();
                let mut retire = Vec::with_capacity(commit.expected_active_inputs.len());
                let mut scope: Option<(&str, Resolution)> = None;
                let mut invalid: Option<String> = None;
                for id in &commit.expected_active_inputs {
                    match snap.active.get(id) {
                        Some(active) => {
                            match scope {
                                None => {
                                    scope = Some((active.tenant_id.as_str(), active.resolution))
                                }
                                Some((tenant, res))
                                    if invalid.is_none()
                                        && (active.tenant_id != tenant
                                            || active.resolution != res) =>
                                {
                                    invalid = Some(format!(
                                        "compaction inputs mix tenant/resolution: `{id}` has (`{}`, {:?}), expected (`{tenant}`, {res:?})",
                                        active.tenant_id, active.resolution
                                    ));
                                }
                                _ => {}
                            }
                            retire.push(RetiredFile {
                                file_id: active.file_id.clone(),
                                path: active.path.clone(),
                                tenant_id: active.tenant_id.clone(),
                                retired_at_ms: commit.retired_at_ms,
                            });
                        }
                        None => missing.push(id.clone()),
                    }
                }
                if invalid.is_none() {
                    invalid = commit.new_outputs.iter().find_map(|o| {
                        if snap.active.contains_key(&o.file_id) {
                            Some(format!(
                                "output file_id `{}` is already active in catalog",
                                o.file_id
                            ))
                        } else if snap.retired.contains_key(&o.file_id) {
                            Some(format!(
                                "output file_id `{}` is already retired in catalog",
                                o.file_id
                            ))
                        } else if let Some((tenant, res)) = scope
                            && (o.tenant_id != tenant || o.resolution != res)
                        {
                            Some(format!(
                                "output `{}` has (`{}`, {:?}), expected (`{tenant}`, {res:?})",
                                o.file_id, o.tenant_id, o.resolution
                            ))
                        } else {
                            None
                        }
                    });
                }
                (retire, missing, invalid)
            };

            if !missing_or_retired.is_empty() {
                return Err(CatalogError::Conflict { missing_or_retired });
            }
            if let Some(reason) = invalid_reason {
                return Err(CatalogError::InvalidInput(reason));
            }

            let next_version = current_version.checked_add(1).ok_or_else(|| {
                CatalogError::InvalidInput("catalog sequence version overflowed u64".to_owned())
            })?;
            let entry = CommitLogEntry {
                version: next_version,
                commit_id: commit_id.clone(),
                add: commit.new_outputs.clone(),
                retire: retire_entries,
            };

            if self.put_commit_idempotent(&entry).await? {
                {
                    let mut snap = self.snapshot.write().await;
                    if snap.version + 1 == next_version {
                        Arc::make_mut(&mut *snap).apply(entry)?;
                    }
                }
                self.advance_latest_known_version(next_version).await;
                self.maybe_checkpoint(next_version).await;
                return Ok(next_version);
            }
            last_err = format!("commit version {next_version} already exists");
            self.advance_latest_known_version(next_version).await;
            retry_min_version = Some(next_version);
            self.backoff(attempt).await;
        }

        Err(CatalogError::RetriesExhausted {
            attempts: self.config.max_commit_retries,
            last_error: last_err,
        })
    }

    async fn retired_files(&self) -> Result<Vec<RetiredFile>> {
        // Read from the cached snapshot without triggering remote I/O; callers refresh explicitly.
        let snap = Arc::clone(&*self.snapshot.read().await);
        Ok(snap.retired.values().cloned().collect())
    }

    async fn refresh(&self) -> Result<u64> {
        self.sync_snapshot().await
    }
}
