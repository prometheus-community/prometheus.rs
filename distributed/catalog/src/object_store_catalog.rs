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
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{GetResult, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    CatalogError, CatalogReader, CatalogWriter, CommitRequest, CompactionCommit, FileDescriptor,
    PruneQuery, Resolution, Result, RetiredFile, validate_prune_query,
};

/// Default object-store key prefix for catalog commit logs and checkpoints.
pub const DEFAULT_CATALOG_PREFIX: &str = "v1/catalog";
/// Default number of commits between compacted JSON checkpoints.
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 50;
/// Default maximum `PutMode::Create` retry attempts under concurrent commit contention.
pub const DEFAULT_MAX_COMMIT_RETRIES: usize = 32;
/// Default maximum size in bytes of one commit or checkpoint object (256 MiB).
pub const DEFAULT_MAX_OBJECT_BYTES: u64 = 256 * 1024 * 1024;

const COMMIT_SUFFIX: &str = ".commit.json";
const CHECKPOINT_SUFFIX: &str = ".checkpoint.json";
const LAST_CHECKPOINT_NAME: &str = "_last_checkpoint";
const FORMAT_VERSION: u32 = 1;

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

/// Configuration shared by [`ObjectStoreCatalogReader`] and [`ObjectStoreCatalogWriter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectStoreCatalogConfig {
    /// Prefix under which commits (`commits/`) and checkpoints (`checkpoints/`) are stored.
    pub prefix: String,
    /// Write a compacted JSON checkpoint after [`CommitRequest::Compact`] whenever
    /// `version - last_checkpoint >= checkpoint_interval`. A checkpoint above
    /// [`Self::max_object_bytes`] is tried again by the same writer after another
    /// `checkpoint_interval` versions.
    /// Set to `0` to disable automatic checkpoints.
    ///
    /// [`CommitRequest::RegisterL0`] stays blind-append and never triggers automatic checkpoints;
    /// callers without a compactor can call [`ObjectStoreCatalogWriter::write_checkpoint`]
    /// explicitly.
    pub checkpoint_interval: u64,
    /// Maximum optimistic `PutMode::Create` attempts on `AlreadyExists` contention.
    pub max_commit_retries: usize,
    /// Base delay for jittered exponential backoff between retries.
    pub base_retry_backoff: Duration,
    /// Upper bound on backoff delay between retries.
    pub max_retry_backoff: Duration,
    /// Maximum size in bytes of one commit or checkpoint object.
    ///
    /// Reads check the size before buffering the body and fail with
    /// [`CatalogError::ObjectTooLarge`]. Writes above the limit are rejected before the PUT,
    /// because readers cannot skip a commit that they refuse to load.
    ///
    /// Readers must use a limit at least as large as every writer on the same prefix.
    pub max_object_bytes: u64,
}

impl Default for ObjectStoreCatalogConfig {
    fn default() -> Self {
        Self {
            prefix: DEFAULT_CATALOG_PREFIX.to_owned(),
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            max_commit_retries: DEFAULT_MAX_COMMIT_RETRIES,
            base_retry_backoff: Duration::from_millis(5),
            max_retry_backoff: Duration::from_millis(250),
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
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
        if self.max_object_bytes == 0 {
            return Err(CatalogError::InvalidInput(
                "max_object_bytes must be greater than 0".to_owned(),
            ));
        }
        Ok(())
    }
}

/// On-disk JSON representation of one numbered commit log entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CommitLogEntry {
    format_version: u32,
    version: u64,
    /// Unique identifier for the logical commit so writers recognize their own entry on a retried
    /// conditional PUT that returns `AlreadyExists`.
    commit_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    add: Vec<FileDescriptor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retire: Vec<RetiredFile>,
}

mod arc_btreemap {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use serde::ser::SerializeMap;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S, T>(
        map: &BTreeMap<String, Arc<T>>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
        T: Serialize,
    {
        let mut s = serializer.serialize_map(Some(map.len()))?;
        for (k, v) in map {
            s.serialize_entry(k, v.as_ref())?;
        }
        s.end()
    }

    pub(super) fn deserialize<'de, D, T>(
        deserializer: D,
    ) -> std::result::Result<BTreeMap<String, Arc<T>>, D::Error>
    where
        D: Deserializer<'de>,
        T: Deserialize<'de>,
    {
        let raw = BTreeMap::<String, T>::deserialize(deserializer)?;
        Ok(raw.into_iter().map(|(k, v)| (k, Arc::new(v))).collect())
    }
}

// TODO(bwplotka): Consider Arc<str> interning for repeated metric_names/tenant_id and a non-JSON
// checkpoint format if catalog scale warrants it.
/// On-disk JSON representation of a compacted catalog checkpoint at `version`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CatalogSnapshot {
    pub(crate) format_version: u32,
    pub(crate) version: u64,
    /// Active files keyed by `file_id` for O(log N) lookup, shallow snapshot clones, and
    /// deterministic serialization.
    #[serde(with = "arc_btreemap")]
    pub(crate) active: BTreeMap<String, Arc<FileDescriptor>>,
    // TODO(bwplotka): #93 Purge expired tombstones once the purge commit variant and retention
    // window land.
    /// Retired tombstones keyed by `file_id` for asynchronous garbage collection.
    #[serde(with = "arc_btreemap")]
    pub(crate) retired: BTreeMap<String, Arc<RetiredFile>>,
}

impl Default for CatalogSnapshot {
    fn default() -> Self {
        Self {
            format_version: FORMAT_VERSION,
            version: 0,
            active: BTreeMap::new(),
            retired: BTreeMap::new(),
        }
    }
}

#[derive(Deserialize)]
struct FormatHeader {
    format_version: u32,
}

/// Deserializes a versioned commit or checkpoint object and rejects any unknown `format_version`.
///
/// Parses once on the happy path; if deserialization fails because a newer format changed or
/// removed fields, inspects `format_version` so callers still get
/// [`CatalogError::UnsupportedFormatVersion`] instead of a generic codec error.
fn decode_versioned<T: for<'de> Deserialize<'de>>(
    bytes: &[u8],
    version_of: impl FnOnce(&T) -> u32,
) -> Result<T> {
    match serde_json::from_slice::<T>(bytes) {
        Ok(value) => {
            let found = version_of(&value);
            if found != FORMAT_VERSION {
                return Err(CatalogError::UnsupportedFormatVersion {
                    found,
                    supported: FORMAT_VERSION,
                });
            }
            Ok(value)
        }
        Err(err) => {
            if let Ok(header) = serde_json::from_slice::<FormatHeader>(bytes)
                && header.format_version != FORMAT_VERSION
            {
                return Err(CatalogError::UnsupportedFormatVersion {
                    found: header.format_version,
                    supported: FORMAT_VERSION,
                });
            }
            Err(err.into())
        }
    }
}

impl CatalogSnapshot {
    fn apply(&mut self, entry: CommitLogEntry) {
        if entry.version <= self.version {
            return;
        }
        for retired in entry.retire {
            self.active.remove(&retired.file_id);
            self.retired
                .insert(retired.file_id.clone(), Arc::new(retired));
        }
        for file in entry.add {
            // File IDs are immutable and unique; keep the first active descriptor and skip late
            // adds of already-retired files so a blind-append `RegisterL0` retry cannot overwrite
            // an active file or resurrect a tombstoned one.
            if self.retired.contains_key(&file.file_id) || self.active.contains_key(&file.file_id) {
                continue;
            }
            self.active.insert(file.file_id.clone(), Arc::new(file));
        }
        self.version = entry.version;
    }

    pub(crate) fn prune(&self, query: &PruneQuery) -> Vec<Arc<FileDescriptor>> {
        let mut matched: Vec<Arc<FileDescriptor>> = self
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
        matched
    }

    pub(crate) fn retired_files(&self) -> Vec<RetiredFile> {
        self.retired.values().map(|r| (**r).clone()).collect()
    }
}

/// Pointer stored at `<prefix>/_last_checkpoint`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LastCheckpoint {
    version: u64,
}

/// Stateless helper encapsulating commit log and checkpoint paths and I/O.
#[derive(Debug, Clone)]
struct CommitLog {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    max_object_bytes: u64,
}

impl CommitLog {
    fn new(store: Arc<dyn ObjectStore>, config: &ObjectStoreCatalogConfig) -> Self {
        Self {
            store,
            prefix: config.prefix.trim_matches('/').to_owned(),
            max_object_bytes: config.max_object_bytes,
        }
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

    fn probe_path(&self, id: &str) -> ObjectPath {
        ObjectPath::from(format!("{}/_probes/{id}.probe", self.prefix))
    }

    fn parse_commit_version(path: &ObjectPath) -> Option<u64> {
        let filename = path.filename()?;
        let num = filename.strip_suffix(COMMIT_SUFFIX)?;
        num.parse::<u64>().ok()
    }

    fn next_version(&self, current: u64) -> Result<u64> {
        current.checked_add(1).ok_or_else(|| CatalogError::Corrupt {
            path: self.commit_path(current).to_string(),
            reason: "catalog sequence version overflowed u64".to_owned(),
        })
    }

    fn check_object_size(&self, path: &ObjectPath, size: u64) -> Result<()> {
        if size > self.max_object_bytes {
            return Err(CatalogError::ObjectTooLarge {
                path: path.to_string(),
                size,
                limit: self.max_object_bytes,
            });
        }
        Ok(())
    }

    /// Buffers the body of `resp`, unless the store reports a size above `max_object_bytes`.
    async fn read_body(
        &self,
        path: &ObjectPath,
        resp: GetResult,
    ) -> Result<impl Deref<Target = [u8]>> {
        self.check_object_size(path, resp.meta.size)?;
        Ok(resp.bytes().await?)
    }

    // TODO(bwplotka): #96 Offload JSON decoding to spawn_blocking across read_last_checkpoint,
    // read_commit, and load_checkpoint_at_least.
    async fn read_last_checkpoint(&self) -> Result<Option<LastCheckpoint>> {
        let path = self.last_checkpoint_path();
        match self.store.get(&path).await {
            Ok(resp) => {
                let bytes = self.read_body(&path, resp).await?;
                Ok(Some(serde_json::from_slice(&bytes)?))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn read_commit(&self, path: &ObjectPath) -> Result<CommitLogEntry> {
        let resp = self.store.get(path).await?;
        let bytes = self.read_body(path, resp).await?;
        decode_versioned(&bytes, |entry: &CommitLogEntry| entry.format_version)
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
                let bytes = self.read_body(&cp_path, resp).await?;
                let loaded =
                    decode_versioned(&bytes, |snap: &CatalogSnapshot| snap.format_version)?;
                if loaded.version != last_cp.version {
                    return Err(CatalogError::Corrupt {
                        path: cp_path.to_string(),
                        reason: format!(
                            "checkpoint reports version {}, expected {}",
                            loaded.version, last_cp.version
                        ),
                    });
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

    // TODO(bwplotka): #95 Fetch pending commits concurrently with buffered(k), keep the applied
    // contiguous prefix on error, and support an optional sync_timeout.
    /// Advances past `base` by loading the latest checkpoint (when cold or when a gap is covered by
    /// a newer checkpoint) and tailing contiguous commits via `list_with_offset`.
    ///
    /// Clones `base` lazily so already up-to-date callers return `Ok(None)` without copying, and
    /// errors or cancellation leave `base` untouched.
    async fn sync_snapshot(&self, base: &CatalogSnapshot) -> Result<Option<CatalogSnapshot>> {
        let mut working: Option<CatalogSnapshot> = None;

        // On cold start (version 0), jump straight to the latest checkpoint if one exists so
        // readers never replay from commit 1.
        if base.version == 0
            && let Some(loaded) = self.load_checkpoint_at_least(1).await?
        {
            working = Some(loaded);
        }

        let mut retried_gap_at: Option<u64> = None;
        loop {
            let start_version = working.as_ref().map_or(base.version, |s| s.version);
            let pending = self.list_commits_after(start_version).await?;
            let mut gap: Option<(u64, u64)> = None;
            for (version, path) in pending {
                let current_version = working.as_ref().map_or(base.version, |s| s.version);
                let expected = self.next_version(current_version)?;
                if version != expected {
                    gap = Some((expected, version));
                    break;
                }
                let entry = self.read_commit(&path).await?;
                if entry.version != expected {
                    return Err(CatalogError::Corrupt {
                        path: path.to_string(),
                        reason: format!(
                            "commit reports version {}, expected {expected}",
                            entry.version
                        ),
                    });
                }
                working.get_or_insert_with(|| base.clone()).apply(entry);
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

        Ok(working)
    }

    // TODO(bwplotka): Consider storing commit_id in object metadata and checking it via head() on
    // AlreadyExists if metric_names bloat L0 commits, with a fallback for stores that reject
    // custom attributes.
    /// Attempts to write `entry` with `PutMode::Create`.
    ///
    /// Returns `Ok(true)` if the write created the object or if `AlreadyExists` was caused by our
    /// own earlier write persisting before a transient error and internal retry. Returns `Ok(false)`
    /// if a different writer won `entry.version`. An entry above `max_object_bytes` is rejected
    /// with [`CatalogError::InvalidInput`] without writing.
    async fn put_commit_idempotent(&self, entry: &CommitLogEntry) -> Result<bool> {
        let bytes = serde_json::to_vec(entry)?;
        let path = self.commit_path(entry.version);
        // `InvalidInput` tells callers that nothing was written, unlike `ObjectTooLarge`.
        self.check_object_size(&path, bytes.len() as u64)
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?;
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
}

/// Authoritative [`CatalogReader`] persisted directly on `object_store` via numbered commits and
/// periodic JSON checkpoints.
///
/// Keeps a private incremental snapshot behind a single mutex so each call tails only new commits
/// via `list_with_offset` without re-downloading prior checkpoints. Use directly in
/// `prom-compactor` (planning and GC), and wrap in [`crate::CatalogView`] for bounded-staleness
/// query reads in `prom-querier` or `prom-ruler`.
#[derive(Debug)]
pub struct ObjectStoreCatalogReader {
    log: CommitLog,
    snapshot: Mutex<Arc<CatalogSnapshot>>,
}

impl ObjectStoreCatalogReader {
    /// Creates an [`ObjectStoreCatalogReader`] backed by `store`.
    ///
    /// Configure request timeouts on `store` (for example via `object_store::ClientOptions`).
    /// Sync operations impose no built-in timeout and hold the internal snapshot mutex (and
    /// [`crate::CatalogView`]'s refresh lock) across listings and commit reads, so an unbounded
    /// request blocks subsequent readers behind it until the future is cancelled.
    pub fn new(store: Arc<dyn ObjectStore>, config: ObjectStoreCatalogConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self::from_log(CommitLog::new(store, &config)))
    }

    fn from_log(log: CommitLog) -> Self {
        Self {
            log,
            snapshot: Mutex::new(Arc::new(CatalogSnapshot::default())),
        }
    }

    /// Synchronizes the incremental tail cursor to the latest commit and returns the resulting
    /// snapshot `Arc`.
    pub(crate) async fn sync_latest(&self) -> Result<Arc<CatalogSnapshot>> {
        let mut guard = self.snapshot.lock().await;
        if let Some(updated) = self.log.sync_snapshot(&guard).await? {
            *guard = Arc::new(updated);
        }
        Ok(Arc::clone(&guard))
    }

    /// Synchronizes to the latest commit in object storage and returns its sequence version.
    pub async fn latest_version(&self) -> Result<u64> {
        self.sync_latest().await.map(|snap| snap.version)
    }
}

#[async_trait]
impl CatalogReader for ObjectStoreCatalogReader {
    async fn prune_files(&self, query: &PruneQuery) -> Result<Vec<Arc<FileDescriptor>>> {
        if !validate_prune_query(query)? {
            return Ok(Vec::new());
        }
        let snap = self.sync_latest().await?;
        Ok(snap.prune(query))
    }

    async fn retired_files(&self) -> Result<Vec<RetiredFile>> {
        let snap = self.sync_latest().await?;
        Ok(snap.retired_files())
    }
}

/// Authoritative [`CatalogWriter`] persisted directly on `object_store` via `PutMode::Create`
/// numbered commits (`00000000000000000001.commit.json`, ...) and periodic JSON checkpoints.
///
/// Avoiding `PutMode::Update` (`If-Match`) lets the exact same implementation run on S3, GCS,
/// Azure, `LocalFileSystem`, and `InMemory` stores. [`CommitRequest::RegisterL0`] stays
/// blind-append and never loads commit payloads, while [`CommitRequest::Compact`] uses a private
/// [`ObjectStoreCatalogReader`] for CAS validation and checkpointing without sharing state with
/// query readers.
#[derive(Debug)]
pub struct ObjectStoreCatalogWriter {
    log: CommitLog,
    config: ObjectStoreCatalogConfig,
    /// Private reader used solely by compaction CAS validation and `write_checkpoint`.
    compaction_reader: ObjectStoreCatalogReader,
    /// Highest commit version known to blind-append writers (`RegisterL0`), avoiding full replay.
    latest_known_version: AtomicU64,
    /// Highest checkpoint version observed in storage or written by this instance.
    last_checkpoint_version: AtomicU64,
    /// Number of best-effort automatic checkpoints that failed after a commit succeeded.
    checkpoint_failures: AtomicU64,
    /// Highest version at which this instance found the checkpoint above `max_object_bytes`.
    checkpoint_too_large_at: AtomicU64,
}

impl ObjectStoreCatalogWriter {
    /// Creates an [`ObjectStoreCatalogWriter`] backed by `store`.
    ///
    /// Configure request timeouts on `store` (for example via `object_store::ClientOptions`), as
    /// catalog reads and conditional writes impose no built-in timeout. Call
    /// [`Self::check_conditional_put`] once at startup to verify the backend enforces
    /// `PutMode::Create` before appending commits.
    pub fn new(store: Arc<dyn ObjectStore>, config: ObjectStoreCatalogConfig) -> Result<Self> {
        config.validate()?;
        let log = CommitLog::new(store, &config);
        let compaction_reader = ObjectStoreCatalogReader::from_log(log.clone());
        Ok(Self {
            log,
            config,
            compaction_reader,
            latest_known_version: AtomicU64::new(0),
            last_checkpoint_version: AtomicU64::new(0),
            checkpoint_failures: AtomicU64::new(0),
            checkpoint_too_large_at: AtomicU64::new(0),
        })
    }

    /// Probes `store` once to verify that `PutMode::Create` rejects overwrites with
    /// `AlreadyExists`.
    ///
    /// Some S3-compatible stores and proxies ignore `If-None-Match: *` and silently overwrite
    /// existing commits, causing concurrent writes to lose entries. Call this once during startup
    /// (for example in `prom-ingester` and `prom-compactor`) to fail fast instead.
    ///
    /// Writes a unique 1-byte probe object under `<prefix>/_probes/` twice and issues a
    /// best-effort delete afterwards. If the caller lacks delete permission or crashes mid-probe,
    /// the marker stays under `<prefix>/_probes/` without affecting commit listing.
    pub async fn check_conditional_put(&self) -> Result<()> {
        let probe_path = self.log.probe_path(&next_commit_id());
        // Ignore `AlreadyExists` because an internal retry after a 5xx can hit our own persisted
        // probe object. The second write still confirms that overwrites are rejected.
        match self
            .log
            .store
            .put_opts(
                &probe_path,
                PutPayload::from_static(b"1"),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(e) => return Err(e.into()),
        }
        let result = match self
            .log
            .store
            .put_opts(
                &probe_path,
                PutPayload::from_static(b"2"),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => Err(CatalogError::UnsupportedConditionalPut {
                path: probe_path.to_string(),
            }),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        };
        let _ = self.log.store.delete(&probe_path).await;
        result
    }

    /// Returns how many best-effort automatic checkpoints failed after a commit succeeded.
    #[must_use]
    pub fn checkpoint_failures(&self) -> u64 {
        self.checkpoint_failures.load(Ordering::Relaxed)
    }

    fn advance_latest_known_version(&self, version: u64) -> u64 {
        self.latest_known_version
            .fetch_max(version, Ordering::Relaxed)
            .max(version)
    }

    async fn read_last_checkpoint(&self) -> Result<Option<LastCheckpoint>> {
        let cp = self.log.read_last_checkpoint().await?;
        if let Some(cp) = &cp {
            self.last_checkpoint_version
                .fetch_max(cp.version, Ordering::Relaxed);
        }
        Ok(cp)
    }

    /// Discovers the highest committed version without downloading or replaying commit contents.
    async fn discover_latest_version(&self) -> Result<u64> {
        let mut high = self.latest_known_version.load(Ordering::Relaxed);
        if high == 0
            && let Some(cp) = self.read_last_checkpoint().await?
        {
            high = high.max(cp.version);
        }

        let commits_prefix = self.log.commits_prefix();
        let mut stream = if high > 0 {
            let offset = self.log.commit_path(high);
            self.log
                .store
                .list_with_offset(Some(&commits_prefix), &offset)
        } else {
            self.log.store.list(Some(&commits_prefix))
        };

        while let Some(meta) = stream.try_next().await? {
            if let Some(v) = CommitLog::parse_commit_version(&meta.location) {
                high = high.max(v);
            }
        }

        Ok(self.advance_latest_known_version(high))
    }

    // TODO(bwplotka): #96 Offload large checkpoint JSON encoding to spawn_blocking.
    /// Writes a compacted checkpoint at the latest committed version and updates
    /// `_last_checkpoint`.
    ///
    /// Fails with [`CatalogError::ObjectTooLarge`] without writing when the checkpoint is above
    /// [`ObjectStoreCatalogConfig::max_object_bytes`]. Readers then keep replaying commits from
    /// the previous checkpoint.
    pub async fn write_checkpoint(&self) -> Result<u64> {
        let snap = self.compaction_reader.sync_latest().await?;
        let version = snap.version;
        self.advance_latest_known_version(version);
        if version == 0 {
            return Ok(0);
        }
        let payload = serde_json::to_vec(&*snap)?;
        let cp_path = self.log.checkpoint_path(version);
        self.log
            .check_object_size(&cp_path, payload.len() as u64)
            .inspect_err(|_| {
                self.checkpoint_too_large_at
                    .fetch_max(version, Ordering::Relaxed);
            })?;
        // Ignore AlreadyExists if another writer wrote the exact same immutable version checkpoint.
        match self
            .log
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
        // TODO(bwplotka): #93 Do not rely on this pointer moving monotonically when pruning old
        // commits and checkpoints.
        let should_update = match self.read_last_checkpoint().await? {
            Some(existing) => version > existing.version,
            None => true,
        };
        if should_update {
            let pointer = LastCheckpoint { version };
            let ptr_bytes = serde_json::to_vec(&pointer)?;
            self.log
                .store
                .put(
                    &self.log.last_checkpoint_path(),
                    PutPayload::from(ptr_bytes),
                )
                .await?;
            self.last_checkpoint_version
                .fetch_max(version, Ordering::Relaxed);
        }
        Ok(version)
    }

    // TODO(bwplotka): #25 Move automatic checkpointing into a dedicated prom-compactor maintenance
    // loop once prom-compactor lands.
    async fn maybe_checkpoint(&self, committed_version: u64) {
        let interval = self.config.checkpoint_interval;
        if interval == 0 {
            return;
        }
        // Finding out that a checkpoint is above `max_object_bytes` costs a full serialization, so
        // wait for another interval instead of trying on every commit. Do not give up for good:
        // compaction can shrink the snapshot below the limit again.
        let last_attempt = self
            .last_checkpoint_version
            .load(Ordering::Relaxed)
            .max(self.checkpoint_too_large_at.load(Ordering::Relaxed));
        if committed_version.saturating_sub(last_attempt) < interval {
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

    async fn register_l0(&self, files: Vec<FileDescriptor>) -> Result<u64> {
        if files.is_empty() {
            return Err(CatalogError::InvalidInput(
                "register_l0 requires at least one file descriptor".to_owned(),
            ));
        }
        let mut seen_ids = HashSet::with_capacity(files.len());
        for f in &files {
            f.validate()?;
            if f.level != 0 {
                return Err(CatalogError::InvalidInput(format!(
                    "register_l0 file `{}` must have level 0, got {}",
                    f.file_id, f.level
                )));
            }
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
            let next_version = self.log.next_version(latest)?;
            let entry = CommitLogEntry {
                format_version: FORMAT_VERSION,
                version: next_version,
                commit_id: commit_id.clone(),
                add: files.clone(),
                retire: Vec::new(),
            };
            if self.log.put_commit_idempotent(&entry).await? {
                self.advance_latest_known_version(next_version);
                return Ok(next_version);
            }
            last_err = format!("commit version {next_version} already exists");
            self.advance_latest_known_version(next_version);
            self.backoff(attempt).await;
        }

        Err(CatalogError::RetriesExhausted {
            attempts: self.config.max_commit_retries,
            last_error: last_err,
        })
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
        for attempt in 0..self.config.max_commit_retries {
            let snap = self.compaction_reader.sync_latest().await?;
            let current_version = snap.version;
            self.advance_latest_known_version(current_version);

            let mut missing_or_retired = Vec::new();
            let mut retire_entries = Vec::with_capacity(commit.expected_active_inputs.len());
            let mut scope: Option<(&str, Resolution)> = None;
            let mut invalid_reason: Option<String> = None;
            for id in &commit.expected_active_inputs {
                match snap.active.get(id) {
                    Some(active) => {
                        match scope {
                            None => scope = Some((active.tenant_id.as_str(), active.resolution)),
                            Some((tenant, res))
                                if invalid_reason.is_none()
                                    && (active.tenant_id != tenant || active.resolution != res) =>
                            {
                                invalid_reason = Some(format!(
                                    "compaction inputs mix tenant/resolution: `{id}` has (`{}`, {:?}), expected (`{tenant}`, {res:?})",
                                    active.tenant_id, active.resolution
                                ));
                            }
                            _ => {}
                        }
                        retire_entries.push(RetiredFile {
                            file_id: active.file_id.clone(),
                            path: active.path.clone(),
                            tenant_id: active.tenant_id.clone(),
                            retired_at_ms: commit.retired_at_ms,
                        });
                    }
                    None => missing_or_retired.push(id.clone()),
                }
            }
            let existing_output_error = commit.new_outputs.iter().find_map(|o| {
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
                } else {
                    None
                }
            });
            if invalid_reason.is_none()
                && let Some((tenant, res)) = scope
            {
                invalid_reason = commit.new_outputs.iter().find_map(|o| {
                    (o.tenant_id != tenant || o.resolution != res).then(|| {
                        format!(
                            "output `{}` has (`{}`, {:?}), expected (`{tenant}`, {res:?})",
                            o.file_id, o.tenant_id, o.resolution
                        )
                    })
                });
            }

            if !missing_or_retired.is_empty() {
                if compaction_already_landed(&snap, &commit) {
                    return Ok(current_version);
                }
                if let Some(reason) = existing_output_error {
                    return Err(CatalogError::InvalidInput(reason));
                }
                return Err(CatalogError::Conflict { missing_or_retired });
            }
            if let Some(reason) = existing_output_error.or(invalid_reason) {
                return Err(CatalogError::InvalidInput(reason));
            }

            let next_version = self.log.next_version(current_version)?;
            let entry = CommitLogEntry {
                format_version: FORMAT_VERSION,
                version: next_version,
                commit_id: commit_id.clone(),
                add: commit.new_outputs.clone(),
                retire: retire_entries,
            };

            if self.log.put_commit_idempotent(&entry).await? {
                // Leave `compaction_reader` unmodified so readers and writers never race on a
                // shared snapshot; the next sync tails `next_version` directly from object storage.
                self.advance_latest_known_version(next_version);
                self.maybe_checkpoint(next_version).await;
                return Ok(next_version);
            }
            last_err = format!("commit version {next_version} already exists");
            self.advance_latest_known_version(next_version);
            self.backoff(attempt).await;
        }

        Err(CatalogError::RetriesExhausted {
            attempts: self.config.max_commit_retries,
            last_error: last_err,
        })
    }
}

/// Returns `true` when `snap` already reflects that `commit` landed: `new_outputs` is non-empty
/// and shares one `(tenant_id, resolution)`, every expected input is retired under that tenant,
/// and every output is already active (with matching metadata) or retired (with matching path and
/// tenant).
///
/// This makes caller-level compaction retries idempotent after a timeout or transport error that
/// occurred after the conditional PUT persisted, so callers never receive a false
/// [`CatalogError::Conflict`] and delete live output files.
fn compaction_already_landed(snap: &CatalogSnapshot, commit: &CompactionCommit) -> bool {
    let Some(first_output) = commit.new_outputs.first() else {
        return false;
    };
    let expected_tenant = first_output.tenant_id.as_str();
    let expected_res = first_output.resolution;
    if !commit
        .new_outputs
        .iter()
        .all(|o| o.tenant_id == expected_tenant && o.resolution == expected_res)
    {
        return false;
    }
    let all_inputs_retired = commit.expected_active_inputs.iter().all(|id| {
        !snap.active.contains_key(id)
            && snap
                .retired
                .get(id)
                .is_some_and(|r| r.tenant_id == expected_tenant)
    });
    if !all_inputs_retired {
        return false;
    }
    commit.new_outputs.iter().all(|o| {
        snap.active
            .get(&o.file_id)
            .is_some_and(|cur| cur.as_ref() == o)
            || snap
                .retired
                .get(&o.file_id)
                .is_some_and(|r| r.path == o.path && r.tenant_id == o.tenant_id)
    })
}

#[async_trait]
impl CatalogWriter for ObjectStoreCatalogWriter {
    async fn commit(&self, request: CommitRequest) -> Result<u64> {
        match request {
            CommitRequest::RegisterL0(files) => self.register_l0(files).await,
            CommitRequest::Compact(commit) => self.commit_compaction(commit).await,
        }
    }
}

const _: fn() = || {
    fn assert_reader<T: CatalogReader>() {}
    fn assert_writer<T: CatalogWriter>() {}
    assert_reader::<ObjectStoreCatalogReader>();
    assert_writer::<ObjectStoreCatalogWriter>();
};
