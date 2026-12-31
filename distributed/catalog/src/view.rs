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

//! Bounded-staleness [`CatalogView`] and background [`run_catalog_refresh`] loop for query paths.

use std::cmp::Ordering as CmpOrdering;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::sync::Mutex;
use tokio::time::{Instant, MissedTickBehavior};

use crate::object_store_catalog::CatalogSnapshot;
use crate::{
    CatalogReader, FileDescriptor, ObjectStoreCatalogReader, PruneQuery, Result, RetiredFile,
    validate_prune_query,
};

/// Default concurrency for tail-byte prewarming requests in [`run_catalog_refresh`].
pub const DEFAULT_PREWARM_CONCURRENCY: usize = 4;
/// Default maximum number of newly added files prewarmed per tick in [`run_catalog_refresh`].
pub const DEFAULT_MAX_PREWARM_FILES: usize = 256;

/// Point-in-time snapshot fetched by [`CatalogView::observe`] or [`CatalogView::refresh`].
#[derive(Debug, Clone)]
pub struct CatalogObservation {
    snapshot: Arc<CatalogSnapshot>,
    fetched_at: Instant,
}

impl CatalogObservation {
    /// Returns the committed catalog sequence version captured by this observation.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.snapshot.version
    }

    /// Returns the monotonic timestamp recorded right before syncing this observation.
    #[must_use]
    pub fn fetched_at(&self) -> Instant {
        self.fetched_at
    }

    /// Returns active files present in this observation that were not active in `previous`.
    #[must_use]
    pub fn added_since(&self, previous: Option<&Self>) -> Vec<Arc<FileDescriptor>> {
        let Some(prev) = previous else {
            return self.snapshot.active.values().cloned().collect();
        };
        if prev.snapshot.version == self.snapshot.version {
            return Vec::new();
        }
        self.snapshot
            .active
            .iter()
            .filter(|(id, _)| !prev.snapshot.active.contains_key(*id))
            .map(|(_, file)| Arc::clone(file))
            .collect()
    }

    fn order_key(&self) -> (u64, Instant) {
        (self.snapshot.version, self.fetched_at)
    }
}

#[derive(Debug, Default)]
struct ViewState {
    current: Option<CatalogObservation>,
    /// Bumped whenever a fresh observation is installed so concurrent `refresh` callers coalesce
    /// without accepting an already-expired `publish` result.
    generation: u64,
    /// Bumped whenever a sync ends, so that `refresh` callers waiting for it use `last_sync`
    /// instead of repeating it.
    syncs: u64,
    last_sync: Option<Result<CatalogObservation>>,
}

/// Bounded-staleness [`CatalogReader`] for query paths (such as `prom-querier` and `prom-ruler`),
/// never for compaction writes or garbage collection.
///
/// Wraps an [`ObjectStoreCatalogReader`] and serves reads within `max_staleness` directly from the
/// cached `Arc` without issuing object-store I/O or blocking on an in-flight refresh or
/// [`Self::observe`]. When the cached observation is missing or older than `max_staleness`,
/// concurrent callers coalesce onto a single sync and share its result or its error. A cancelled
/// leader has neither, so a waiting caller takes over.
#[derive(Debug)]
pub struct CatalogView {
    reader: ObjectStoreCatalogReader,
    max_staleness: Duration,
    state: RwLock<ViewState>,
    refresh_mu: Mutex<()>,
    refresh_failures: AtomicU64,
    prewarm_failures: AtomicU64,
}

impl CatalogView {
    /// Creates a [`CatalogView`] serving snapshots cached for up to `max_staleness`.
    ///
    /// Passing [`Duration::ZERO`] disables cache reuse so every sequential read refreshes while
    /// concurrent callers still coalesce.
    #[must_use]
    pub fn new(reader: ObjectStoreCatalogReader, max_staleness: Duration) -> Self {
        Self {
            reader,
            max_staleness,
            state: RwLock::new(ViewState::default()),
            refresh_mu: Mutex::new(()),
            refresh_failures: AtomicU64::new(0),
            prewarm_failures: AtomicU64::new(0),
        }
    }

    /// Returns the configured maximum age of a cached observation.
    #[must_use]
    pub const fn max_staleness(&self) -> Duration {
        self.max_staleness
    }

    /// Returns the currently published observation without performing remote I/O.
    #[must_use]
    pub fn current(&self) -> Option<CatalogObservation> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .current
            .clone()
    }

    /// Returns how many background refresh attempts in [`run_catalog_refresh`] failed.
    #[must_use]
    pub fn refresh_failures(&self) -> u64 {
        self.refresh_failures.load(Ordering::Relaxed)
    }

    pub(crate) fn record_refresh_failure(&self) {
        self.refresh_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns how many tail-byte prewarm reads failed in [`run_catalog_refresh`] (excluding reads
    /// cancelled by `prewarm_timeout`).
    #[must_use]
    pub fn prewarm_failures(&self) -> u64 {
        self.prewarm_failures.load(Ordering::Relaxed)
    }

    fn record_prewarm_failure(&self) {
        self.prewarm_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Refreshes and publishes a snapshot observation, coalescing concurrent callers onto a single
    /// object-store listing.
    ///
    /// Callers that waited for a sync, including one started by [`Self::observe`], use its result
    /// instead of repeating it. If it failed, they return the same error, unless a new observation
    /// was published while they waited. Later callers start a new sync.
    ///
    /// Because a caller joining an already in-flight sync receives that sync's observation,
    /// `refresh` is not guaranteed to include commits that landed after the sync started listing.
    /// Callers that need a strictly fresh view after a known commit should use
    /// [`ObjectStoreCatalogReader`] directly.
    pub async fn refresh(&self) -> Result<CatalogObservation> {
        let (seen_gen, seen_syncs) = {
            let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
            (state.generation, state.syncs)
        };
        let _guard = self.refresh_mu.lock().await;
        let waited_for = {
            let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
            if state.generation != seen_gen
                && let Some(obs) = &state.current
            {
                return Ok(obs.clone());
            }
            if state.syncs != seen_syncs {
                state.last_sync.clone()
            } else {
                None
            }
        };

        let obs = match waited_for {
            Some(result) => result?,
            None => self.sync().await?,
        };
        Ok(self.publish_inner(obs, true).0)
    }

    /// Fetches the latest observation and records the result for the callers waiting on
    /// `refresh_mu`, which the caller must hold.
    async fn sync(&self) -> Result<CatalogObservation> {
        // Capture `fetched_at` before listing so staleness is bounded from when sync began.
        let fetched_at = Instant::now();
        let result = self
            .reader
            .sync_latest()
            .await
            .map(|snapshot| CatalogObservation {
                snapshot,
                fetched_at,
            });
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        state.syncs = state.syncs.wrapping_add(1);
        state.last_sync = Some(result.clone());
        result
    }

    /// Fetches the latest observation without publishing it to [`CatalogReader`] callers.
    ///
    /// Pair with [`Self::publish`] (and optional prewarming in between) so query callers continue
    /// reading the previous observation while new files are warmed.
    pub async fn observe(&self) -> Result<CatalogObservation> {
        let _guard = self.refresh_mu.lock().await;
        self.sync().await
    }

    /// Publishes `observation` only if its `(version, fetched_at)` is strictly newer than the
    /// currently cached observation. Returns `true` when installed.
    pub fn publish(&self, observation: CatalogObservation) -> bool {
        let is_fresh = observation.fetched_at.elapsed() < self.max_staleness;
        self.publish_inner(observation, is_fresh).1
    }

    fn publish_inner(
        &self,
        observation: CatalogObservation,
        counts_as_fresh: bool,
    ) -> (CatalogObservation, bool) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let cmp = state.current.as_ref().map_or(CmpOrdering::Greater, |cur| {
            observation.order_key().cmp(&cur.order_key())
        });
        let installed = cmp == CmpOrdering::Greater;
        if installed {
            state.current = Some(observation.clone());
        }
        // Bump generation on exact ties too when called from `refresh` so concurrent callers still
        // coalesce when the clock has not advanced (for example under `tokio::time::pause`).
        if counts_as_fresh && cmp != CmpOrdering::Less {
            state.generation = state.generation.wrapping_add(1);
        }
        let current = state.current.clone().unwrap_or(observation);
        (current, installed)
    }

    // TODO(bwplotka): #94 Support an optional max_stale_on_error cap for transient refresh errors.
    async fn ensure_fresh(&self) -> Result<Arc<CatalogSnapshot>> {
        if let Some(obs) = self.current()
            && obs.fetched_at.elapsed() < self.max_staleness
        {
            return Ok(obs.snapshot);
        }
        self.refresh().await.map(|obs| obs.snapshot)
    }
}

#[async_trait]
impl CatalogReader for CatalogView {
    async fn prune_files(&self, query: &PruneQuery) -> Result<Vec<Arc<FileDescriptor>>> {
        if !validate_prune_query(query)? {
            return Ok(Vec::new());
        }
        let snap = self.ensure_fresh().await?;
        Ok(snap.prune(query))
    }

    async fn retired_files(&self) -> Result<Vec<RetiredFile>> {
        let snap = self.ensure_fresh().await?;
        Ok(snap.retired_files())
    }
}

/// Configuration for [`run_catalog_refresh`].
#[derive(Debug, Clone)]
pub struct CatalogRefreshConfig {
    /// Interval between refresh attempts. When `None`, defaults to `view.max_staleness() / 2` so
    /// each cycle keeps half the staleness budget to observe and prewarm before reads expire.
    pub interval: Option<Duration>,
    /// Optional caching `ObjectStore` to warm by reading the trailing `prewarm_tail_bytes` of each
    /// newly added file between [`CatalogView::observe`] and [`CatalogView::publish`].
    ///
    /// Must wrap a cache (such as `foyer`); passing an uncached store fetches and discards the
    /// bytes without warming subsequent reads. Skipped on the initial tick when
    /// [`CatalogView::current`] is `None` so cold-starting readers publish immediately instead of
    /// prewarming the entire catalog.
    pub prewarm_store: Option<Arc<dyn ObjectStore>>,
    /// Number of trailing bytes to read per newly added file (matching the reader's footer initial
    /// read size). `0` disables prewarming.
    pub prewarm_tail_bytes: u64,
    /// Maximum concurrent tail `get_range` requests during prewarming.
    pub prewarm_concurrency: usize,
    /// Optional cap on newly added files prewarmed per tick so large compaction bursts do not flood
    /// the cache. Defaults to `Some(DEFAULT_MAX_PREWARM_FILES)`; `None` disables the count cap
    /// (still bounded by [`Self::prewarm_timeout`]).
    ///
    /// Newly added files are prewarmed newest-first by `(max_ts, file_id)` descending so recent
    /// files are warmed first when capped or truncated by timeout.
    pub max_prewarm_files: Option<usize>,
    /// Maximum time spent prewarming a single tick before publishing anyway. When `None`, defaults
    /// to half of the remaining budget before `observation.fetched_at() + view.max_staleness()` so
    /// the published observation stays fresh even when prewarming times out.
    pub prewarm_timeout: Option<Duration>,
}

impl Default for CatalogRefreshConfig {
    fn default() -> Self {
        Self {
            interval: None,
            prewarm_store: None,
            prewarm_tail_bytes: 0,
            prewarm_concurrency: DEFAULT_PREWARM_CONCURRENCY,
            max_prewarm_files: Some(DEFAULT_MAX_PREWARM_FILES),
            prewarm_timeout: None,
        }
    }
}

/// Periodically refreshes `view` using two-phase [`CatalogView::observe`], optional bounded
/// tail-byte prewarming, and forward-only [`CatalogView::publish`] until `shutdown` resolves.
///
/// If the effective refresh interval is zero (for example `config.interval` is `None` and
/// `view.max_staleness() < 2ns`), this task waits for `shutdown` without polling or pinning a
/// snapshot.
pub async fn run_catalog_refresh(
    view: Arc<CatalogView>,
    config: CatalogRefreshConfig,
    shutdown: impl Future<Output = ()> + Send,
) {
    tokio::pin!(shutdown);
    let period = config.interval.unwrap_or(view.max_staleness() / 2);
    if period.is_zero() {
        shutdown.await;
        return;
    }

    let mut previous = view.current();
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    if previous.is_some() {
        // Startup already loaded an observation; wait one interval before the first tick.
        ticks.tick().await;
    }

    loop {
        let next = tokio::select! {
            biased;
            () = &mut shutdown => return,
            obs = refresh_once(view.as_ref(), &config, previous.as_ref(), &mut ticks) => obs,
        };
        if let Some(obs) = next {
            previous = Some(obs);
        }
    }
}

async fn refresh_once(
    view: &CatalogView,
    config: &CatalogRefreshConfig,
    previous: Option<&CatalogObservation>,
    ticks: &mut tokio::time::Interval,
) -> Option<CatalogObservation> {
    ticks.tick().await;
    let next = match view.observe().await {
        Ok(obs) => obs,
        Err(_) => {
            view.record_refresh_failure();
            return None;
        }
    };
    if previous.is_some()
        && let Some(store) = &config.prewarm_store
        && config.prewarm_tail_bytes > 0
    {
        let added = next.added_since(previous);
        if !added.is_empty() {
            let budget = config.prewarm_timeout.unwrap_or_else(|| {
                view.max_staleness()
                    .saturating_sub(next.fetched_at().elapsed())
                    / 2
            });
            if !budget.is_zero() {
                let _ = tokio::time::timeout(
                    budget,
                    prewarm_tails(
                        view,
                        store.as_ref(),
                        added,
                        config.prewarm_tail_bytes,
                        config.prewarm_concurrency.max(1),
                        config.max_prewarm_files,
                    ),
                )
                .await;
            }
        }
    }
    view.publish(next.clone());
    Some(next)
}

async fn prewarm_tails(
    view: &CatalogView,
    store: &dyn ObjectStore,
    mut files: Vec<Arc<FileDescriptor>>,
    tail_bytes: u64,
    concurrency: usize,
    max_files: Option<usize>,
) {
    if files.len() > 1 {
        files.sort_by(|a, b| {
            b.max_ts
                .cmp(&a.max_ts)
                .then_with(|| b.file_id.cmp(&a.file_id))
        });
    }
    if let Some(limit) = max_files {
        files.truncate(limit);
    }
    stream::iter(files)
        .for_each_concurrent(concurrency, |file| async move {
            if file.size_bytes == 0 {
                return;
            }
            // `FileDescriptor::path` stores a canonical `ObjectPath` string; parse without
            // re-encoding so percent-encoded segments (such as `team%7Ea`) are preserved.
            let Ok(path) = ObjectPath::parse(file.path.as_str()) else {
                view.record_prewarm_failure();
                return;
            };
            let end = file.size_bytes;
            let start = end.saturating_sub(tail_bytes);
            if store.get_range(&path, start..end).await.is_err() {
                view.record_prewarm_failure();
            }
        })
        .await;
}

const _: fn() = || {
    fn assert_reader<T: CatalogReader>() {}
    assert_reader::<CatalogView>();
};
