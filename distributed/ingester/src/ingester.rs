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

//! The [`Ingester`]: Remote Write into memory, memory into local parts.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use prometheus_ingest::admission::RequestBudget;
use prometheus_ingest::{
    Rw2Decoder, Rw2ResponseHeaders, parse_content_encoding, parse_rw2_content_type,
};
use prometheus_storage::{MemTable, PartialAppend, SealedTable, Tenants};
use prometheus_vortex::{CompressionPreset, VortexSession, default_session, write_vortex_file};
use tokio::sync::{OwnedMutexGuard, RwLock, Semaphore};

use crate::parts::LocalParts;
use crate::{Error, IngesterConfig, Part, Result, validate_tenant_id};

/// Least time between recounts of local parts while they are at
/// [`IngesterConfig::max_local_bytes`].
const RECOUNT_INTERVAL: Duration = Duration::from_secs(5);

/// A request is rejected before it is decoded once less than this part of a memory limit is
/// left. Memory is reserved about 20 KiB at a time, so usage stops just below a limit and an exact
/// comparison would almost never reject anything early.
const HEADROOM_DIVISOR: usize = 32;

/// Returns the memory below `limit` at which requests are rejected before they are decoded.
fn headroom(limit: usize) -> usize {
    limit / HEADROOM_DIVISOR
}

/// What one [`Ingester::cut_parts`] call wrote.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CutReport {
    /// Parts written.
    pub parts: usize,
    /// Samples in those parts.
    pub samples: u64,
    /// Bytes of those parts on disk.
    pub bytes: u64,
    /// Samples given up because their table could not be built into a batch, which retrying
    /// cannot fix. See [`SealedTable::build`](prometheus_storage::SealedTable::build).
    pub dropped_samples: u64,
}

impl CutReport {
    fn add(&mut self, other: Self) {
        self.parts += other.parts;
        self.samples += other.samples;
        self.bytes += other.bytes;
        self.dropped_samples += other.dropped_samples;
    }
}

/// Accepts Remote Write 2.0 requests and cuts their samples into local `.vortex` parts.
///
/// All methods take `&self`, so it can be shared in an [`Arc`](std::sync::Arc) between the HTTP
/// server and the background loop of [`run_ingester_cut`](crate::run_ingester_cut).
///
/// # Durability
///
/// [`push_rw2`](Self::push_rw2) acknowledges a request once its samples are committed to memory.
/// [`cut_parts`](Self::cut_parts) writes every committed sample to a part with `write`, `fsync`,
/// and rename before releasing it from memory, so a crash loses only what was committed since the
/// last cut. Once a tenant's samples have waited longer than
/// [`IngesterConfig::unflushed_age_limit`] for a part, because cuts fail or fall behind, its writes
/// are rejected until they catch up, which bounds that loss. [`open`](Self::open) recovers the
/// parts on disk. They are never replayed into memory; they wait on disk for the uploader that
/// ships them to object storage.
///
/// # Tenants
///
/// Tenants are cut independently: each one's sealed tables are written in order by a task of its
/// own, and up to [`IngesterConfig::max_concurrent_cuts`] tasks write at a time, so one tenant's
/// large or slow part does not hold up the others.
pub struct Ingester {
    config: IngesterConfig,
    tenants: Tenants,
    parts: Arc<LocalParts>,
    /// Recounts local parts once they reach [`IngesterConfig::max_local_bytes`].
    recount: Arc<Recount>,
    /// Resolves its runtime when a task is spawned, so the compression of a part runs on
    /// [`cut_runtime`](Self::cut_runtime), where parts are written.
    session: VortexSession,
    /// Runs part writes, see [`IngesterConfig::cut_threads`].
    cut_runtime: CutRuntime,
    /// Idle decoders, at most [`IngesterConfig::max_concurrent_decodes`]. Each keeps scratch buffers
    /// sized by recent requests and trims them to [`DECODER_RETAINED_BYTES`] after spikes.
    ///
    /// [`DECODER_RETAINED_BYTES`]: crate::DECODER_RETAINED_BYTES
    decoders: Mutex<Vec<Rw2Decoder>>,
    /// Memory and decode slots of write requests, which the server that reads them takes from.
    requests: Arc<RequestBudget>,
    /// Woken when sealed tables are waiting or memory runs low, so that they are written before the
    /// next tick.
    flush_needed: Arc<tokio::sync::Notify>,
    /// The cut state of each tenant.
    tenant_cuts: Mutex<HashMap<Arc<str>, Arc<TenantCut>>>,
    /// One permit for each part that is built and written, see
    /// [`IngesterConfig::max_concurrent_cuts`].
    writers: Arc<Semaphore>,
    /// One permit for each tenant whose idle series are evicted, [`IngesterConfig::cut_threads`]
    /// in all, so that a tick over many tenants without samples does not scan their series on
    /// more blocking threads than the cut runtime has workers.
    evictions: Arc<Semaphore>,
    /// Held for reading while a part is written, so that a recount of local parts does not run at
    /// the same time.
    writing: Arc<RwLock<()>>,
    /// `false` once [`close`](Self::close) was called. Held for reading across the commit of
    /// every push, so that no push commits after `close` returns.
    open: StdRwLock<bool>,
    /// Flushes running, see [`request_flush_for_memory`](Self::request_flush_for_memory).
    flushes: Arc<Flushes>,
    /// Tenant cut tasks spawned.
    #[cfg(test)]
    cut_tasks: AtomicUsize,
}

/// The cut state of one tenant.
#[derive(Debug, Default)]
pub(crate) struct TenantCut {
    /// Held while the tenant's sealed tables are written, so that its parts get sequence numbers in
    /// the order in which its tables were sealed. Held until the last part write finishes, even if
    /// the cut that started it was cancelled. Taken through [`lock`](Self::lock) and
    /// [`try_lock`](Self::try_lock) only, so that `busy` stays right.
    lock: Arc<tokio::sync::Mutex<()>>,
    /// `true` while a [`CutGuard`] holds `lock`. Pushes read it, so that they need not try the
    /// lock, which would make a cut that tries it at the same time skip the tenant.
    busy: AtomicBool,
}

impl TenantCut {
    /// Takes the tenant's lock if no cut holds it.
    fn try_lock(self: &Arc<Self>) -> Option<CutGuard> {
        let guard = Arc::clone(&self.lock).try_lock_owned().ok()?;
        Some(CutGuard::new(Arc::clone(self), guard))
    }

    /// Waits for the tenant's lock.
    pub(crate) async fn lock(self: &Arc<Self>) -> CutGuard {
        let guard = Arc::clone(&self.lock).lock_owned().await;
        CutGuard::new(Arc::clone(self), guard)
    }

    /// Returns `true` while a cut holds the tenant's lock.
    fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }
}

/// Holds the lock of a [`TenantCut`] and marks it busy.
pub(crate) struct CutGuard {
    cut: Arc<TenantCut>,
    _guard: OwnedMutexGuard<()>,
}

impl CutGuard {
    fn new(cut: Arc<TenantCut>, guard: OwnedMutexGuard<()>) -> Self {
        cut.busy.store(true, Ordering::SeqCst);
        Self { cut, _guard: guard }
    }
}

impl Drop for CutGuard {
    fn drop(&mut self) {
        // Before the lock is released, which happens after this, so that the next holder's `true`
        // is not overwritten.
        self.cut.busy.store(false, Ordering::SeqCst);
    }
}

/// The flushes that run, see [`Ingester::request_flush_for_memory`].
#[derive(Debug)]
struct Flushes {
    /// Flushes running, each counted by a [`Flushing`].
    running: AtomicUsize,
    /// Set when memory pressure asked for a flush while one ran.
    requested: AtomicBool,
    /// See [`Ingester::flush_needed`].
    flush_needed: Arc<tokio::sync::Notify>,
}

impl Flushes {
    /// Wakes the cut loop if no flush runs, and otherwise leaves it to the last one to end.
    fn request(&self) {
        if self.running.load(Ordering::SeqCst) == 0 {
            self.flush_needed.notify_one();
            return;
        }
        self.requested.store(true, Ordering::SeqCst);
        // The last flush may have ended before the request was recorded.
        if self.running.load(Ordering::SeqCst) == 0 && self.requested.swap(false, Ordering::SeqCst)
        {
            self.flush_needed.notify_one();
        }
    }
}

/// Marks a flush as running until dropped, see [`Ingester::request_flush_for_memory`]. The cut
/// and each of its tenant tasks hold it, so that a flush runs until its last part is written, also
/// if the cut was cancelled. When the last flush ends, it wakes the cut loop only if memory
/// pressure asked for a flush meanwhile, so that a flush that frees nothing, for example because
/// it skips a busy tenant, does not start the next one right away.
struct Flushing(Arc<Flushes>);

impl Drop for Flushing {
    fn drop(&mut self) {
        let flushes = &self.0;
        if flushes.running.fetch_sub(1, Ordering::SeqCst) == 1
            && flushes.requested.swap(false, Ordering::SeqCst)
        {
            flushes.flush_needed.notify_one();
        }
    }
}

/// Returns `true` if a cut of the tenant of `table` has something to do: a table was sealed since
/// `sealed_before`, a [`next_sealed_id`](MemTable::next_sealed_id) read earlier, or its committed
/// samples hold `half_samples`, half of its sample memory. Samples staged in appenders count in
/// [`sample_bytes`](MemTable::sample_bytes) but cannot be sealed, so only a table with committed
/// samples counts.
fn needs_flush(table: &MemTable, sealed_before: u64, half_samples: usize) -> bool {
    table.next_sealed_id() > sealed_before
        || (half_samples > 0 && !table.is_empty() && table.sample_bytes() >= half_samples)
}

/// Recounts local parts from disk, in case parts were deleted without
/// [`Ingester::remove_part`].
#[derive(Debug)]
struct Recount {
    parts: Arc<LocalParts>,
    /// See [`Ingester::writing`].
    writing: Arc<RwLock<()>>,
    /// When local parts were last recounted.
    last: Mutex<Option<Instant>>,
    /// Set while a recount in the background is scheduled or running.
    scheduled: AtomicBool,
    /// Recounts started in the background.
    #[cfg(test)]
    spawned: std::sync::atomic::AtomicUsize,
}

impl Recount {
    /// Returns `true` unless a recount ran within [`RECOUNT_INTERVAL`].
    fn is_due(&self) -> bool {
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        last.is_none_or(|last| last.elapsed() >= RECOUNT_INTERVAL)
    }

    /// Recounts on the calling thread, unless one ran within [`RECOUNT_INTERVAL`] or a part is
    /// being written, which could be missed or counted twice. This walks the parts directory.
    fn run(&self) {
        let Ok(_idle) = self.writing.try_write() else {
            return;
        };
        {
            let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
            if last.is_some_and(|last| last.elapsed() < RECOUNT_INTERVAL) {
                return;
            }
            *last = Some(Instant::now());
        }
        self.parts.recount();
    }
}

impl std::fmt::Debug for Ingester {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ingester")
            .field("config", &self.config)
            .field("parts", &self.parts)
            .finish_non_exhaustive()
    }
}

impl Ingester {
    /// Opens the data directory of `config` and recovers the parts left in it.
    ///
    /// Must not be called while another ingester uses the same data directory.
    pub fn open(config: IngesterConfig) -> Result<Self> {
        config.validate()?;
        let parts = LocalParts::open(&config.data_dir)?;
        let tenants = Tenants::new(config.rw2.ingest().schema().clone(), config.limits);
        let cut_runtime = CutRuntime::new(config.cut_threads)?;
        let requests = Arc::new(RequestBudget::new(&config.request_limits()));
        let writers = Arc::new(Semaphore::new(config.max_concurrent_cuts));
        let evictions = Arc::new(Semaphore::new(config.cut_threads));
        let parts = Arc::new(parts);
        let writing = Arc::default();
        let flush_needed = Arc::<tokio::sync::Notify>::default();
        let flushes = Arc::new(Flushes {
            running: AtomicUsize::new(0),
            requested: AtomicBool::new(false),
            flush_needed: Arc::clone(&flush_needed),
        });
        let recount = Arc::new(Recount {
            parts: Arc::clone(&parts),
            writing: Arc::clone(&writing),
            last: Mutex::new(None),
            scheduled: AtomicBool::new(false),
            #[cfg(test)]
            spawned: std::sync::atomic::AtomicUsize::new(0),
        });
        Ok(Self {
            requests,
            config,
            tenants,
            parts,
            recount,
            session: default_session(),
            cut_runtime,
            decoders: Mutex::default(),
            flush_needed,
            tenant_cuts: Mutex::default(),
            writers,
            evictions,
            writing,
            open: StdRwLock::new(true),
            flushes,
            #[cfg(test)]
            cut_tasks: AtomicUsize::new(0),
        })
    }

    /// Returns the configuration.
    #[must_use]
    pub fn config(&self) -> &IngesterConfig {
        &self.config
    }

    /// Decodes a Remote Write 2.0 HTTP request body and commits its samples for `tenant_id`.
    ///
    /// `content_type` and `content_encodings` are the values of the request's `Content-Type` and
    /// `Content-Encoding` headers. They are checked first, so that an unsupported protocol or
    /// encoding fails with an ingest error that maps to 415 before any other rejection. This decodes and copies the whole request on the calling
    /// thread, so async callers should run it with [`tokio::task::spawn_blocking`].
    ///
    /// Commits all samples of the request or none, with one exception: new series that do not fit
    /// in the tenant's series memory are left out, the samples of the other series are committed,
    /// and it fails with [`Error::SeriesLimit`], which says what was written.
    ///
    /// Fails before decoding with [`Error::LocalPartsFull`] when local parts reach
    /// [`IngesterConfig::max_local_bytes`], with a storage error when memory is (nearly) full or a
    /// new tenant would exceed
    /// [`TenantLimits::max_tenants`](prometheus_storage::TenantLimits::max_tenants), with
    /// [`Error::TenantOverShare`] when memory runs low and the tenant uses more than its share, and
    /// with [`Error::FlushBehind`] when the tenant's samples wait too long for a part. After
    /// [`close`](Self::close), it fails with [`Error::Closed`]. [`Error::http_status_code`] maps
    /// rejections that pass once cuts or uploads catch up to 503, which senders retry, and those
    /// that a tenant's own writes cause, including `max_tenants`, to 429.
    ///
    /// This does not bound the memory of requests: the caller that reads request bodies enforces
    /// [`IngesterConfig::max_request_bytes`] and [`IngesterConfig::max_tenant_request_bytes`], and
    /// limits how many requests are decoded at a time, see [`requests`](Self::requests). Here,
    /// [`IngesterConfig::max_concurrent_decodes`] only bounds the decoders kept between requests.
    pub fn push_rw2<'a>(
        &self,
        tenant_id: &str,
        content_type: &str,
        content_encodings: impl IntoIterator<Item = &'a str>,
        body: &[u8],
    ) -> Result<Rw2ResponseHeaders> {
        // Negotiate the protocol first, so that an unsupported `Content-Type` or
        // `Content-Encoding` gets 415 also for an invalid tenant or while writes are rejected.
        parse_rw2_content_type(content_type)?;
        let encoding = parse_content_encoding(content_encodings)?;
        validate_tenant_id(tenant_id)?;
        // Reject before decoding when there is no room, so that a backlog costs no CPU. This runs
        // on a blocking thread, so it can recount local parts right away.
        self.room(tenant_id, true)?;

        let mut decoder = self
            .decoders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_else(|| Rw2Decoder::new(self.config.rw2.clone()));
        let decoded = decoder.decode_compressed(encoding, body);
        {
            let mut pool = self.decoders.lock().unwrap_or_else(PoisonError::into_inner);
            if pool.len() < self.config.max_concurrent_decodes {
                pool.push(decoder);
            }
        }
        let (batch, stats) = decoded?;
        // PLACEHOLDER(#58): native histograms and exemplars that the decoder skips are reported as
        // 0 written and the request still succeeds, until they are materialized and a request
        // that drops some returns the status Remote Write 2.0 asks for.
        let mut written = Rw2ResponseHeaders::from(stats);
        let staged = self.commit_chunk_batch(tenant_id, &batch.batch)?;
        if staged.rejected_series > 0 {
            written.written_samples = staged.accepted_samples as u64;
            return Err(Error::SeriesLimit {
                tenant_id: tenant_id.to_owned(),
                rejected_series: staged.rejected_series,
                rejected_samples: staged.rejected_samples,
                written,
            });
        }
        Ok(written)
    }

    /// Commits the samples of a `chunk_hot_variant_v1` batch for `tenant_id`, such as one that
    /// `prom-router` decoded and routed to this ingester, and returns how many were written.
    ///
    /// The batch is written as it is: unlike [`push_rw2`](Self::push_rw2), no labels are dropped,
    /// so HA replica labels must already be removed by whoever built it. Its schema is checked
    /// first, even if it has no rows, and its rows as they are committed. An invalid batch fails
    /// with a storage error that [`Error::http_status_code`] maps to 400.
    ///
    /// Like [`push_rw2`](Self::push_rw2), it commits all samples of the batch or none, with one
    /// exception: new series that do not fit in the tenant's series memory are left out, the
    /// samples of the other series are committed, and it fails with [`Error::SeriesLimit`], whose
    /// [`written`](Error::written) count says how many were. It also fails before committing in
    /// the same cases as [`push_rw2`](Self::push_rw2), and takes no request memory and no decode
    /// slot either. It copies the samples on the calling thread, so async callers should run it
    /// with [`tokio::task::spawn_blocking`].
    pub fn push_chunk_batch(&self, tenant_id: &str, batch: &RecordBatch) -> Result<u64> {
        validate_tenant_id(tenant_id)?;
        // A schema error of the storage maps to 500, as it means a batch that the ingester built
        // is wrong. This batch came from the caller.
        prometheus_schema::validate_schema(batch.schema().as_ref())
            .map_err(|e| prometheus_storage::Error::InvalidBatch(e.to_string()))?;
        self.room(tenant_id, true)?;
        let staged = self.commit_chunk_batch(tenant_id, batch)?;
        let written = staged.accepted_samples as u64;
        if staged.rejected_series > 0 {
            return Err(Error::SeriesLimit {
                tenant_id: tenant_id.to_owned(),
                rejected_series: staged.rejected_series,
                rejected_samples: staged.rejected_samples,
                written: Rw2ResponseHeaders {
                    written_samples: written,
                    ..Rw2ResponseHeaders::default()
                },
            });
        }
        Ok(written)
    }

    /// Commits `batch` to the table of `tenant_id`, leaving out new series that do not fit in its
    /// series memory.
    fn commit_chunk_batch(&self, tenant_id: &str, batch: &RecordBatch) -> Result<PartialAppend> {
        self.commit_chunk_batch_with(tenant_id, batch, || {})
    }

    /// Like [`commit_chunk_batch`](Self::commit_chunk_batch), calling `before_commit` between
    /// staging the batch and committing it, where tests close the ingester.
    fn commit_chunk_batch_with(
        &self,
        tenant_id: &str,
        batch: &RecordBatch,
        before_commit: impl FnOnce(),
    ) -> Result<PartialAppend> {
        if batch.num_rows() == 0 {
            return Ok(PartialAppend::default());
        }
        if self.is_closed() {
            return Err(Error::Closed);
        }
        // Memory may have filled up while the request was decoded. Check before a new tenant's
        // table is created, so that a rejected request does not leave an empty tenant behind,
        // which would count toward `max_tenants` and lower every tenant's share until the next
        // cut.
        let existing = self.tenants.get(tenant_id);
        self.check_memory(tenant_id, existing.as_deref())?;
        let created = existing.is_none();
        let table = match existing {
            Some(table) => table,
            None => self.table(tenant_id)?,
        };
        let sealed_before = table.next_sealed_id();
        let mut appender = table.appender();
        let staged = match appender.append_chunk_batch_partial(batch) {
            Ok(staged) => staged,
            Err(e) => {
                drop(appender);
                if matches!(
                    e,
                    prometheus_storage::Error::SamplesFull | prometheus_storage::Error::TotalFull
                ) {
                    // The committed samples may be too few to be sealed early, if this request
                    // alone needed much of the memory. Seal them, so that the next flush frees
                    // their memory instead of finding nothing to write. With nothing to seal, a
                    // flush frees something only under memory pressure.
                    if table.seal() {
                        self.flush_needed.notify_one();
                    } else {
                        self.request_flush_for_memory();
                    }
                }
                self.forget_if_created(created, table);
                return Err(e.into());
            }
        };
        before_commit();
        // Checked again and held only across the commit, so that `close` waits for no more than
        // that and no push commits after `close` returns. Dropping the appender discards what it
        // staged.
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        if !*open {
            drop(open);
            drop(appender);
            self.forget_if_created(created, table);
            return Err(Error::Closed);
        }
        // Every row was left out because its series did not fit, so there is nothing to commit,
        // and a new tenant would hold a `max_tenants` slot without samples until the next cut.
        if staged.accepted_samples == 0 {
            drop(open);
            drop(appender);
            self.forget_if_created(created, table);
            return Ok(staged);
        }
        appender.commit();
        drop(open);
        self.maybe_request_flush(tenant_id, &table, sealed_before);
        Ok(staged)
    }

    /// Removes the tenant of `table` if this push `created` it and it is still unused, so that a
    /// first write that fails does not count toward `max_tenants` and lower every tenant's share
    /// until the next cut.
    ///
    /// Batches register their series only after memory for their samples is reserved, so a batch
    /// rejected for sample memory leaves nothing behind. Registering a series can still fail with
    /// [`TotalFull`](prometheus_storage::Error::TotalFull), and the series of the batch registered
    /// before that keep the tenant until they are idle.
    fn forget_if_created(&self, created: bool, table: Arc<MemTable>) {
        if created {
            drop(table);
            self.tenants.remove_unused();
        }
    }

    /// Returns the table of `tenant_id`, creating it with the tenant's limits if necessary.
    fn table(&self, tenant_id: &str) -> Result<Arc<MemTable>> {
        if let Some(table) = self.tenants.get(tenant_id) {
            return Ok(table);
        }
        Ok(self
            .tenants
            .table_with_limits(tenant_id, self.config.limits_for(tenant_id))?)
    }

    /// Fails with the error that a push would return right away because local parts or memory are
    /// full, or because the tenant's samples wait too long for a part, so that callers can reject a
    /// request before reading it.
    ///
    /// It does not block, so async code can call it: local parts that need a recount are recounted
    /// in the background, and until then the request is rejected.
    pub fn check_room(&self, tenant_id: &str) -> Result<()> {
        self.room(tenant_id, false)
    }

    /// Like [`check_room`](Self::check_room), but recounts local parts on the calling thread if
    /// `recount_now`.
    fn room(&self, tenant_id: &str, recount_now: bool) -> Result<()> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if let Some(used) = self.local_full(recount_now) {
            return Err(Error::LocalPartsFull {
                used,
                limit: self.config.max_local_bytes,
            });
        }
        let table = self.tenants.get(tenant_id);
        // A new tenant would fail only once its request is read and decoded.
        if table.is_none() && self.tenants.len() >= self.config.limits.max_tenants {
            return Err(prometheus_storage::Error::TooManyTenants.into());
        }
        // Before the memory checks: when cuts stall, the tenant's memory fills up too, and its
        // 429 would make senders that do not retry 429 drop the writes that this 503 keeps.
        let limit = self.config.unflushed_age_limit();
        if let Some(age) = table.as_deref().and_then(MemTable::unflushed_age)
            && age > limit
        {
            return Err(Error::FlushBehind {
                tenant_id: tenant_id.to_owned(),
                age,
                limit,
            });
        }
        self.check_memory(tenant_id, table.as_deref())
    }

    /// Fails if the memory of all tenants, or the sample memory of `tenant_id`, is within
    /// [`headroom`] of its limit, or if memory runs low and the tenant uses more than its share.
    fn check_memory(&self, tenant_id: &str, table: Option<&MemTable>) -> Result<()> {
        let max_total = self.config.limits.max_total_bytes;
        let total = self.tenants.total_bytes();
        if total.saturating_add(headroom(max_total)) > max_total {
            // Flushing frees samples only, so with series alone in memory it would find nothing.
            self.request_flush_for_memory();
            return Err(prometheus_storage::Error::TotalFull.into());
        }
        let Some(table) = table else {
            return Ok(());
        };
        let max_samples = self.config.limits_for(tenant_id).max_sample_bytes;
        let samples = table.sample_bytes();
        if samples.saturating_add(headroom(max_samples)) > max_samples {
            self.request_flush_for_tenant(tenant_id);
            return Err(prometheus_storage::Error::SamplesFull.into());
        }
        // Once three quarters are used, keep the last quarter for tenants below an equal share,
        // and reject the large tenants first.
        if total >= max_total - max_total / 4 {
            let share = max_total / self.tenants.len().max(1);
            let used = samples.saturating_add(table.series_bytes());
            if used > share {
                // Only if a flush would write something, rather than find too little memory used
                // to seal any table.
                if samples >= max_samples / 2 {
                    self.request_flush_for_tenant(tenant_id);
                }
                self.request_flush_for_memory();
                return Err(Error::TenantOverShare {
                    tenant_id: tenant_id.to_owned(),
                    used,
                    share,
                });
            }
        }
        Ok(())
    }

    /// Returns the memory and decode slots of write requests, of
    /// [`IngesterConfig::request_limits`]. A server that reads requests for this ingester takes
    /// their memory from it, so that requests and samples stay within
    /// [`IngesterConfig::set_memory_bytes`] together.
    #[must_use]
    pub fn requests(&self) -> &Arc<RequestBudget> {
        &self.requests
    }

    /// Returns `true` while local parts take up [`IngesterConfig::max_local_bytes`], so that the
    /// ingester rejects every write until parts are removed.
    ///
    /// It does not block: once local parts are full, they are recounted from disk in the
    /// background at most every few seconds, in case parts were deleted without
    /// [`remove_part`](Self::remove_part), and this keeps returning `true` until a recount finds
    /// room.
    #[must_use]
    pub fn is_local_full(&self) -> bool {
        self.local_full(false).is_some()
    }

    /// Returns the bytes local parts take up if that is at least
    /// [`IngesterConfig::max_local_bytes`]. If so, it recounts them first if `recount_now`, or
    /// otherwise schedules a recount on the cut runtime's blocking threads.
    fn local_full(&self, recount_now: bool) -> Option<u64> {
        let max = self.config.max_local_bytes;
        if self.parts.bytes() >= max {
            if recount_now {
                self.recount.run();
            } else {
                self.recount_in_background();
            }
        }
        let used = self.parts.bytes();
        (used >= max).then_some(used)
    }

    /// Starts a recount of local parts on the cut runtime, unless one is due later, already
    /// scheduled, or a part is being written, which the recount would skip.
    fn recount_in_background(&self) {
        if !self.recount.is_due()
            || self.recount.writing.try_write().is_err()
            || self.recount.scheduled.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let recount = Arc::clone(&self.recount);
        #[cfg(test)]
        recount.spawned.fetch_add(1, Ordering::Relaxed);
        drop(self.cut_runtime.handle().spawn_blocking(move || {
            /// Lets the next recount be scheduled, even if this one panics.
            struct Done(Arc<Recount>);
            impl Drop for Done {
                fn drop(&mut self) {
                    self.0.scheduled.store(false, Ordering::Release);
                }
            }
            let done = Done(recount);
            done.0.run();
        }));
    }

    /// Stops accepting writes: pushes that have not committed yet fail with [`Error::Closed`],
    /// which returns 503. Waits for pushes that are committing, which takes microseconds, so that
    /// a [`cut_parts`](Self::cut_parts) after this writes every acknowledged sample.
    pub fn close(&self) {
        *self.open.write().unwrap_or_else(PoisonError::into_inner) = false;
    }

    /// Returns `true` once [`close`](Self::close) was called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        !*self.open.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wakes the cut loop if a table was sealed since `sealed_before`, the
    /// [`next_sealed_id`](MemTable::next_sealed_id) read before the commit, which means the commit
    /// sealed one by size, or if `table` holds half of its sample memory, or if the samples of all
    /// tenants hold half of the memory that series leave them.
    ///
    /// Only a new seal counts, not a [`len`](MemTable::len) of a full table: that counts sealed
    /// tables until their part is written, so every push during the write would wake the loop.
    /// Tables sealed, and samples committed, while the tenant's cut runs are left to the end of
    /// that cut, see [`TenantCutTask::run`], and memory pressure to the end of a running flush,
    /// see [`request_flush_for_memory`](Self::request_flush_for_memory).
    fn maybe_request_flush(&self, tenant_id: &str, table: &MemTable, sealed_before: u64) {
        let max_samples = self.config.limits_for(tenant_id).max_sample_bytes;
        if needs_flush(table, sealed_before, max_samples / 2) {
            self.request_flush_for_tenant(tenant_id);
        }
        self.request_flush_for_memory();
    }

    /// Wakes the cut loop for `tenant_id`, unless a cut of the tenant runs: an early flush would
    /// skip the tenant, and the running cut wakes the loop when it ends if the tenant still needs
    /// a flush.
    fn request_flush_for_tenant(&self, tenant_id: &str) {
        let busy = self
            .lock_tenant_cuts()
            .get(tenant_id)
            .is_some_and(|cut| cut.is_busy());
        if !busy {
            self.flush_needed.notify_one();
        }
    }

    /// Wakes the cut loop if [`flush_frees_memory`](Self::flush_frees_memory), unless a flush or
    /// a tick's cut is running. The memory of the tables that cut writes still counts until they
    /// are written, so a second flush would seal the tables of more tenants than needed, into
    /// small parts. The request is kept instead, and the last running cut wakes the loop when it
    /// ends, see [`Flushing`].
    fn request_flush_for_memory(&self) {
        if self.flush_frees_memory() {
            self.flushes.request();
        }
    }

    /// Marks a flush as running until the returned guard is dropped.
    fn start_flushing(&self) -> Flushing {
        self.flushes.running.fetch_add(1, Ordering::SeqCst);
        Flushing(Arc::clone(&self.flushes))
    }

    /// Returns `true` if the samples of all tenants hold at least
    /// [`half_of_sample_memory`](Self::half_of_sample_memory), so that
    /// [`flush_sealed`](Self::flush_sealed) seals active tables early to free memory.
    fn flush_frees_memory(&self) -> bool {
        let samples = self.tenants.sample_bytes();
        samples > 0 && samples >= self.half_of_sample_memory()
    }

    /// Returns half of the memory of all tenants that their series and its [`headroom`] leave to
    /// samples. Flushing frees samples, but not series, so memory pressure is measured against
    /// this. Leaving out the headroom makes all memory that is full enough to reject requests count
    /// as pressure, so that the flush those requests ask for writes something.
    fn half_of_sample_memory(&self) -> usize {
        let max_total = self.config.limits.max_total_bytes;
        max_total
            .saturating_sub(self.tenants.series_bytes())
            .saturating_sub(headroom(max_total))
            / 2
    }

    /// Waits until a push asks for sealed tables to be written early, see
    /// [`flush_sealed`](Self::flush_sealed).
    pub(crate) async fn flush_requested(&self) {
        self.flush_needed.notified().await;
    }

    /// Returns how long the oldest samples that are acknowledged but not in a part have waited,
    /// over all tenants, or zero if all are in parts.
    ///
    /// It counts from the first commit to the oldest table of a tenant that is not written yet, so
    /// samples whose table is being written still count.
    #[must_use]
    pub fn unflushed_age(&self) -> Duration {
        self.tenants
            .tables()
            .iter()
            .filter_map(|(_, table)| table.unflushed_age())
            .max()
            .unwrap_or_default()
    }

    /// Returns `true` if some tenant's samples have waited longer than
    /// [`IngesterConfig::unflushed_age_limit`] for a part, so that the ingester should not get
    /// writes.
    #[must_use]
    pub fn is_flush_behind(&self) -> bool {
        self.unflushed_age() > self.config.unflushed_age_limit()
    }

    fn lock_tenant_cuts(&self) -> std::sync::MutexGuard<'_, HashMap<Arc<str>, Arc<TenantCut>>> {
        self.tenant_cuts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the cut state of `tenant_id`, creating it if necessary.
    pub(crate) fn tenant_cut(&self, tenant_id: &str) -> Arc<TenantCut> {
        let mut cuts = self.lock_tenant_cuts();
        if let Some(cut) = cuts.get(tenant_id) {
            return Arc::clone(cut);
        }
        let cut = Arc::new(TenantCut::default());
        cuts.insert(tenant_id.into(), Arc::clone(&cut));
        cut
    }

    /// Seals the samples committed so far and writes them to local parts, one per sealed table.
    ///
    /// Samples leave memory only after their part is durable. If writing a part fails, its table
    /// stays in memory and is written by a later call; other tenants are still cut, and the first
    /// error is returned. Waits for cuts of the same tenant that are still running; those may write
    /// some of the tables sealed by this call, which this call's report then does not count.
    /// Cancelling the future is safe: the tenants' cuts finish in the background, and tables that were not reached
    /// stay in memory.
    ///
    /// A table that cannot be built into a batch at all, because its labels exceed what one batch
    /// holds, would fail on every retry. Its samples are dropped and counted in
    /// [`CutReport::dropped_samples`].
    pub async fn cut_parts(&self) -> Result<CutReport> {
        self.cut(true, false).await
    }

    /// Like [`cut_parts`](Self::cut_parts), but writes only tables that are already sealed, for
    /// example because they reached [`Limits::max_table_samples`](prometheus_storage::Limits),
    /// and seals active tables only where memory is at least half full. This avoids cutting
    /// small parts.
    ///
    /// When the samples of all tenants use at least half of what their series and its headroom
    /// leave of [`max_total_bytes`](prometheus_storage::TenantLimits::max_total_bytes), it seals the active
    /// tables of the tenants with the most samples first, only until those hold enough to bring
    /// samples back below half, so that quiet tenants are not cut into small parts.
    pub async fn flush_sealed(&self) -> Result<CutReport> {
        self.cut(false, false).await
    }

    /// Like [`cut_parts`](Self::cut_parts) or [`flush_sealed`](Self::flush_sealed), but skips
    /// tenants that an earlier cut still writes, without sealing their tables. A later cut seals
    /// and writes them.
    pub(crate) async fn cut_in_background(&self, rotate_all: bool) -> Result<CutReport> {
        self.cut(rotate_all, true).await
    }

    async fn cut(&self, rotate_all: bool, skip_busy: bool) -> Result<CutReport> {
        self.cut_with(rotate_all, skip_busy, |_| {}).await
    }

    /// Like [`cut`](Self::cut), calling `nothing_claimed` with a tenant's table while the tenant's
    /// lock is held and it had no sealed table to claim, where tests seal one.
    async fn cut_with(
        &self,
        rotate_all: bool,
        skip_busy: bool,
        nothing_claimed: impl Fn(&MemTable),
    ) -> Result<CutReport> {
        // Ticks count too: they seal every table, so memory pressure needs no flush until they
        // are written.
        let flushing = Arc::new(self.start_flushing());
        // Each table's samples, taken once: writers and other cuts change them meanwhile, and a
        // sort whose keys change while it runs may panic.
        let mut tables: Vec<_> = self
            .tenants
            .tables()
            .into_iter()
            .map(|(tenant_id, table)| {
                let samples = table.sample_bytes();
                (tenant_id, table, samples)
            })
            .collect();
        // Memory can run out before any table is full enough to be sealed by size. Then seal active
        // tables early, because nothing else frees memory: those of the tenants with the most
        // samples, until they hold what samples are over half of the memory series leave them.
        // Series are not counted, because writing parts does not free them.
        let mut excess = self
            .tenants
            .sample_bytes()
            .saturating_add(1)
            .saturating_sub(self.half_of_sample_memory());
        if excess > 0 && !rotate_all {
            tables.sort_by_key(|&(_, _, samples)| std::cmp::Reverse(samples));
        }
        let mut cuts = Vec::new();
        let mut evicted = false;
        for (tenant_id, table, samples) in tables {
            let max_samples = self.config.limits_for(&tenant_id).max_sample_bytes;
            // Sealing a table without committed samples frees nothing, so memory pressure skips
            // those, also if appenders have staged samples in it.
            let rotate =
                rotate_all || (!table.is_empty() && (excess > 0 || samples >= max_samples / 2));
            // Nothing to seal, write, or evict.
            if !rotate && table.is_empty() {
                continue;
            }
            let cut = self.tenant_cut(&tenant_id);
            let guard = if skip_busy {
                match cut.try_lock() {
                    Some(guard) => Some(guard),
                    None => continue,
                }
            } else {
                None
            };
            // Without a seal, there is something to write only if a table is sealed already. It is
            // claimed while the tenant's lock is held, so that its parts keep their order. Without
            // the lock, the task finds out once it has it.
            let first = if guard.is_some() && !rotate {
                let sealed_before = table.next_sealed_id();
                match table.next_flush() {
                    Some(sealed) => Some(sealed),
                    None => {
                        nothing_claimed(&table);
                        // Pushes do not wake the cut loop for the tenant while its lock is held,
                        // so check for what they sealed or committed meanwhile, as a task does
                        // when it ends.
                        drop(guard);
                        if needs_flush(&table, sealed_before, max_samples / 2) {
                            self.flush_needed.notify_one();
                        }
                        continue;
                    }
                }
            } else {
                None
            };
            // Counted only for tenants this cut seals. A busy tenant that is skipped keeps its
            // active table, because its running cut writes only tables sealed before it started,
            // so other tenants must make up for it.
            excess = excess.saturating_sub(samples);
            // If the active table has no samples to seal, the task evicts idle series instead.
            // That scans all of them, so it runs on a blocking thread of the cut runtime rather
            // than on this thread, which may serve HTTP. The task seals nothing, so samples
            // committed meanwhile are left to the next cut.
            let evict = rotate && !table.seal();
            evicted |= evict;
            // Only the tables sealed so far, so that a tenant whose writers keep sealing tables
            // cannot keep its task, and the cut, from finishing.
            let sealed_before = table.next_sealed_id();
            let task = TenantCutTask {
                tenant_id,
                table,
                cut,
                guard,
                first,
                evict,
                sealed_before,
                half_samples: max_samples / 2,
                writer: self.part_writer(),
                flush_needed: Arc::clone(&self.flush_needed),
                _flushing: Arc::clone(&flushing),
            };
            #[cfg(test)]
            self.cut_tasks.fetch_add(1, Ordering::Relaxed);
            // A task of its own, so that cancelling this future cannot stop a cut between the
            // rename of a part and the bookkeeping, which would write the samples into a second
            // part. Dropping the handle detaches the task.
            //
            // The task runs on the cut runtime. `self.session` finds the runtime of the task that
            // polls the write, so vortex compresses chunks there too, instead of on the workers
            // that serve HTTP.
            cuts.push(self.cut_runtime.handle().spawn(task.run()));
        }
        let mut report = CutReport::default();
        let mut first_error = None;
        for cut in cuts {
            match cut.await.map_err(Error::from).and_then(|cut| cut) {
                Ok(cut) => report.add(cut),
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        // Tenants become unused only once samples are written or dropped, or series are evicted,
        // which a flush that wrote nothing did not do. Removing them takes the write lock of all
        // tenants.
        if rotate_all
            || evicted
            || first_error.is_some()
            || report.parts > 0
            || report.dropped_samples > 0
        {
            self.remove_unused();
        }
        first_error.map_or(Ok(report), Err)
    }

    fn part_writer(&self) -> PartWriter {
        PartWriter {
            parts: Arc::clone(&self.parts),
            session: self.session.clone(),
            preset: self.config.preset,
            writers: Arc::clone(&self.writers),
            evictions: Arc::clone(&self.evictions),
            writing: Arc::clone(&self.writing),
        }
    }

    /// Removes tenants without samples or series, and the cut state of tenants that are gone.
    fn remove_unused(&self) {
        self.tenants.remove_unused();
        // A tenant created meanwhile is found by `get`, or creates its state after this.
        self.lock_tenant_cuts().retain(|tenant_id, cut| {
            self.tenants.get(tenant_id).is_some() || Arc::strong_count(cut) > 1
        });
    }

    /// Returns all local parts, sorted by tenant and then by sequence number.
    pub fn list_parts(&self) -> Result<Vec<Part>> {
        self.parts.list()
    }

    /// Deletes a local part, for example once it is uploaded. Deleting a part that is already gone
    /// succeeds. This does blocking file I/O, so async callers should run it with
    /// [`tokio::task::spawn_blocking`].
    ///
    /// Fails with [`Error::InvalidTenant`] if the part's tenant ID is not valid, and with
    /// [`Error::UnknownPart`] unless `part` is one that [`list_parts`](Self::list_parts) can
    /// return: its path must be where its tenant and sequence number put it, its sequence number
    /// must have been issued and not still be written, and it and its tenant's entry must be a
    /// file and a directory, not symlinks. The bytes it frees are taken from the file's metadata,
    /// not from [`Part::size_bytes`].
    pub fn remove_part(&self, part: &Part) -> Result<()> {
        self.parts.remove(part)
    }

    /// Returns the bytes local parts take up on disk.
    #[must_use]
    pub fn local_bytes(&self) -> u64 {
        self.parts.bytes()
    }

    /// Returns the memory that write requests have reserved while they are read and decoded, see
    /// [`IngesterConfig::max_request_bytes`].
    #[must_use]
    pub fn request_bytes(&self) -> usize {
        self.requests.reserved_bytes()
    }

    /// Returns the memory used by the samples and series of all tenants.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.tenants.total_bytes()
    }
}

/// What writing parts needs, shared by the cuts of all tenants.
struct PartWriter {
    parts: Arc<LocalParts>,
    session: VortexSession,
    preset: CompressionPreset,
    writers: Arc<Semaphore>,
    evictions: Arc<Semaphore>,
    writing: Arc<RwLock<()>>,
}

/// Writes the sealed tables of one tenant, oldest first.
struct TenantCutTask {
    tenant_id: Arc<str>,
    table: Arc<MemTable>,
    cut: Arc<TenantCut>,
    /// The tenant's lock if already taken, or `None` to wait for it.
    guard: Option<CutGuard>,
    /// The oldest sealed table, if claimed while `guard` was taken.
    first: Option<SealedTable>,
    /// Whether to evict idle series, because the table had no samples to seal.
    evict: bool,
    /// Tables with this id or higher were sealed after the task started and are left for the next
    /// cut.
    sealed_before: u64,
    /// Half of the tenant's sample memory, at which the task wakes the cut loop when it ends.
    half_samples: usize,
    writer: PartWriter,
    /// See [`Ingester::flush_needed`].
    flush_needed: Arc<tokio::sync::Notify>,
    /// Keeps the flush running until the task ends, see [`Flushing`].
    _flushing: Arc<Flushing>,
}

impl TenantCutTask {
    async fn run(self) -> Result<CutReport> {
        let Self {
            tenant_id,
            table,
            cut,
            guard,
            mut first,
            evict,
            sealed_before,
            half_samples,
            writer,
            flush_needed,
            _flushing,
        } = self;
        if evict {
            let Ok(_eviction) = Arc::clone(&writer.evictions).acquire_owned().await else {
                unreachable!("the eviction semaphore is never closed");
            };
            let table = Arc::clone(&table);
            tokio::task::spawn_blocking(move || table.evict_idle()).await?;
        }
        let guard = match guard {
            Some(guard) => guard,
            None => cut.lock().await,
        };
        let mut report = CutReport::default();
        while let Some(sealed) = first.take().or_else(|| table.next_flush()) {
            // Tables are claimed oldest first, so all that are left are newer.
            if sealed.id() >= sealed_before {
                break;
            }
            let Ok(_writer) = Arc::clone(&writer.writers).acquire_owned().await else {
                unreachable!("the writer semaphore is never closed");
            };
            // Building copies and sorts the whole table, so keep it off the async workers.
            let (sealed, built) = tokio::task::spawn_blocking(move || {
                let built = sealed.build();
                (sealed, built)
            })
            .await?;
            let built = match built {
                Ok(built) => built,
                Err(e) => {
                    // The table fails the same way on every retry and would block the tables
                    // behind it forever, so give up its samples.
                    eprintln!(
                        "error: dropping {} samples of tenant {tenant_id}: {e}",
                        sealed.sample_count()
                    );
                    report.dropped_samples += sealed.sample_count() as u64;
                    // Finishing evicts idle series, which scans all of them.
                    tokio::task::spawn_blocking(move || sealed.finish()).await?;
                    continue;
                }
            };
            let writing = Arc::clone(&writer.writing).read_owned().await;
            // Creating the tenant's directory and raising the sequence high-water mark `fsync`.
            let part = {
                let parts = Arc::clone(&writer.parts);
                let tenant_id = Arc::clone(&tenant_id);
                tokio::task::spawn_blocking(move || parts.next(&tenant_id)).await??
            };
            match write_vortex_file(&writer.session, part.path(), &built, writer.preset).await {
                Ok(meta) => {
                    part.added(meta.size_bytes);
                    // The part is counted, so recounts need not wait for the rest.
                    drop(writing);
                    // Freeing the samples touches all of them, and evicting idle series scans
                    // every series, so keep both off the cut runtime's workers, which write the
                    // parts of other tenants.
                    tokio::task::spawn_blocking(move || sealed.finish()).await?;
                    report.parts += 1;
                    report.samples += meta.sample_count;
                    report.bytes += meta.size_bytes;
                }
                Err(e) => {
                    // A failed `fsync` after the rename leaves a file that may not be durable.
                    // Remove it, so that the retry writes the table into a new part. It was never
                    // listed, so no uploader has it, and if it cannot be removed it stays unlisted.
                    tokio::task::spawn_blocking(move || part.discard()).await?;
                    return Err(e.into());
                }
            }
        }
        drop(guard);
        // Pushes do not wake the cut loop for the tenant while this runs, because an early flush
        // would skip it. Write the tables sealed meanwhile now rather than at the next tick, and
        // seal the samples if they reached half of the tenant's memory.
        if needs_flush(&table, sealed_before, half_samples) {
            flush_needed.notify_one();
        }
        Ok(report)
    }
}

/// The Tokio runtime that writes parts, with a fixed number of worker threads.
///
/// A plain [`Runtime`](tokio::runtime::Runtime) panics when dropped in async code, which is where
/// the last [`Ingester`] reference is usually dropped. This one shuts down in the background
/// instead. Writes still in flight are cancelled, and their temporary files are removed.
struct CutRuntime(Option<tokio::runtime::Runtime>);

impl CutRuntime {
    fn new(threads: usize) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("prom-ingester-cut")
            .enable_all()
            .build()?;
        Ok(Self(Some(runtime)))
    }

    fn handle(&self) -> &tokio::runtime::Handle {
        self.0
            .as_ref()
            .expect("the cut runtime is only taken on drop")
            .handle()
    }
}

impl Drop for CutRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use prometheus_ingest::RW2_CONTENT_TYPE;
    use prometheus_schema::Sample;
    use prometheus_storage::{Limits, TenantLimits};

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("prom-ingester-unit-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Commits one sample for `tenant_id`, without going through Remote Write.
    fn commit(ingester: &Ingester, tenant_id: &str, ts: i64) {
        let table = ingester.table(tenant_id).unwrap();
        let up = table.register("up", [("job", "api")]).unwrap();
        let mut appender = table.appender();
        appender.append(up, Sample::new(ts, 1.0)).unwrap();
        appender.commit();
    }

    /// Commits `n` samples for `tenant_id` at once.
    fn commit_many(
        ingester: &Ingester,
        tenant_id: &str,
        from_ts: i64,
        n: usize,
    ) -> prometheus_storage::Result<()> {
        let table = ingester.table(tenant_id).unwrap();
        let up = table.register("up", [("job", "api")])?;
        let mut appender = table.appender();
        for i in 0..n {
            appender.append(up, Sample::new(from_ts + i as i64, 1.0))?;
        }
        appender.commit();
        Ok(())
    }

    /// Returns whether the cut loop was woken since the last call, without waiting.
    async fn flush_was_requested(ingester: &Ingester) -> bool {
        tokio::time::timeout(Duration::ZERO, ingester.flush_requested())
            .await
            .is_ok()
    }

    /// Samples per memory segment, the unit in which sample memory is reserved.
    const SEGMENT: usize = 1024;
    /// Bytes reserved per segment.
    const SEGMENT_BYTES: usize = SEGMENT * 20 + 256;

    /// Tenants that may each use all sample memory, which is 16 segments.
    fn shared_memory(dir: &TempDir) -> IngesterConfig {
        let mut config = IngesterConfig::new(&dir.0);
        let per_tenant = Limits::new(16 * SEGMENT_BYTES, 16 * SEGMENT, 4 << 10);
        config.limits = TenantLimits::new(16 * SEGMENT_BYTES + (4 << 10), 10, per_tenant);
        config
    }

    fn tenants_with_parts(ingester: &Ingester) -> Vec<String> {
        let mut tenants: Vec<_> = ingester
            .list_parts()
            .unwrap()
            .into_iter()
            .map(|p| p.tenant_id)
            .collect();
        tenants.dedup();
        tenants
    }

    #[tokio::test]
    async fn a_tenant_that_is_still_written_does_not_hold_up_others() {
        let dir = TempDir::new("busy");
        let ingester = Ingester::open(IngesterConfig::new(&dir.0)).unwrap();
        commit(&ingester, "a", 1_000);
        commit(&ingester, "b", 1_000);

        // As if a large part of `a` were still being written.
        let busy = ingester.tenant_cut("a").lock().await;
        let report = ingester.cut_in_background(true).await.unwrap();
        assert_eq!(report.parts, 1);
        assert_eq!(tenants_with_parts(&ingester), ["b"]);

        // A cut that must write everything waits for the tenant.
        let (report, ()) = tokio::join!(ingester.cut_parts(), async {
            tokio::task::yield_now().await;
            drop(busy);
        });
        assert_eq!(report.unwrap().parts, 1);
        assert_eq!(tenants_with_parts(&ingester), ["a", "b"]);
    }

    #[tokio::test]
    async fn half_full_memory_seals_the_largest_tenants_only() {
        let dir = TempDir::new("pressure");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        let half = ingester.config.limits.max_total_bytes / 2;

        // Below half of its own sample memory, and of all tenants'.
        commit_many(&ingester, "noisy", 0, 7 * SEGMENT).unwrap();
        assert!(ingester.memory_bytes() < half);
        let noisy = ingester.tenants.get("noisy").unwrap();
        let _ = flush_was_requested(&ingester).await;
        ingester.maybe_request_flush("noisy", &noisy, noisy.next_sealed_id());
        assert!(!flush_was_requested(&ingester).await);

        // Quiet tenants, each far below their own limit, take all tenants over half.
        let mut quiet = Vec::new();
        while ingester.memory_bytes() < half {
            let tenant = format!("quiet-{}", quiet.len());
            commit(&ingester, &tenant, 1_000);
            quiet.push(tenant);
        }
        let table = ingester.tenants.get(&quiet[0]).unwrap();
        ingester.maybe_request_flush(&quiet[0], &table, table.next_sealed_id());
        assert!(
            flush_was_requested(&ingester).await,
            "woken by all tenants' memory"
        );

        // Writing the noisy tenant is enough to get below half, so the quiet ones are not cut
        // into tiny parts.
        let report = ingester.flush_sealed().await.unwrap();
        assert_eq!(report.samples, 7 * SEGMENT as u64);
        assert_eq!(tenants_with_parts(&ingester), ["noisy"]);
        assert!(ingester.memory_bytes() < half);
    }

    #[tokio::test]
    async fn full_memory_of_all_tenants_returns_503_and_wakes_the_cut_loop() {
        let dir = TempDir::new("total-full");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        for i in 0..16 {
            if commit_many(&ingester, "a", i * 10_000, SEGMENT).is_err() {
                break;
            }
        }
        let _ = flush_was_requested(&ingester).await;
        // A tenant without samples is rejected before decoding, because all tenants' memory is
        // within its headroom.
        let err = ingester.check_room("b").unwrap_err();
        assert!(
            matches!(err, Error::Storage(prometheus_storage::Error::TotalFull)),
            "{err}"
        );
        assert_eq!(err.http_status_code(), 503);
        assert!(flush_was_requested(&ingester).await);
    }

    #[tokio::test]
    async fn a_tenant_over_its_share_wakes_the_cut_loop_only_if_a_flush_frees_memory() {
        let dir = TempDir::new("share-no-flush");
        let mut config = IngesterConfig::new(&dir.0);
        let max_total = 4 << 20;
        let per_tenant = Limits::new(512 << 10, 16 * SEGMENT, 3584 << 10);
        config.limits = TenantLimits::new(max_total, 10, per_tenant);
        let ingester = Ingester::open(config).unwrap();
        commit(&ingester, "a", 1_000);
        commit(&ingester, "b", 1_000);
        // Series of `a` take three quarters of the memory, which flushing does not free.
        let table = ingester.table("a").unwrap();
        for i in 0.. {
            if ingester.memory_bytes() >= max_total - max_total / 4 {
                break;
            }
            let job = i.to_string();
            table.register("up", [("job", job.as_str())]).unwrap();
        }
        let _ = flush_was_requested(&ingester).await;
        let err = ingester.check_room("a").unwrap_err();
        assert!(matches!(err, Error::TenantOverShare { .. }), "{err}");
        assert!(
            !flush_was_requested(&ingester).await,
            "woke the cut loop for a flush that writes nothing"
        );
        assert_eq!(ingester.flush_sealed().await.unwrap().parts, 0);
    }

    #[tokio::test]
    async fn a_cut_writes_only_the_tables_sealed_before_it_started() {
        let dir = TempDir::new("bounded");
        let ingester = Ingester::open(IngesterConfig::new(&dir.0)).unwrap();
        commit(&ingester, "a", 1_000);

        // As if a part of `a` were still being written.
        let busy = ingester.tenant_cut("a").lock().await;
        let (report, ()) = tokio::join!(ingester.cut_parts(), async {
            // The cut has sealed the first table and waits for the tenant. Writers keep sealing.
            commit(&ingester, "a", 2_000);
            assert!(ingester.tenants.get("a").unwrap().rotate());
            drop(busy);
        });
        assert_eq!(
            report.unwrap().parts,
            1,
            "a busy tenant cannot keep a cut going"
        );
        assert_eq!(ingester.cut_parts().await.unwrap().parts, 1);
        assert_eq!(ingester.unflushed_age(), Duration::ZERO);
    }

    #[tokio::test]
    async fn writes_fail_while_samples_wait_too_long_for_a_part() {
        let dir = TempDir::new("behind");
        let mut config = IngesterConfig::new(&dir.0);
        config.part_interval = Duration::from_millis(10);
        config.max_unflushed_age = Some(Duration::from_millis(50));
        let ingester = Ingester::open(config).unwrap();

        commit(&ingester, "a", 1_000);
        ingester.check_room("a").unwrap();
        assert!(!ingester.is_flush_behind());

        // No cut ran, as if every one had failed.
        std::thread::sleep(Duration::from_millis(100));
        let err = ingester.check_room("a").unwrap_err();
        assert!(matches!(err, Error::FlushBehind { .. }), "{err}");
        assert_eq!(err.http_status_code(), 503);
        // Tenants without samples waiting are not affected.
        ingester.check_room("b").unwrap();
        assert!(ingester.is_flush_behind());

        ingester.cut_parts().await.unwrap();
        ingester.check_room("a").unwrap();
        assert_eq!(ingester.unflushed_age(), Duration::ZERO);
        assert!(!ingester.is_flush_behind());
    }

    #[tokio::test]
    async fn a_tenant_whose_samples_wait_too_long_gets_503_rather_than_429_for_its_memory() {
        let dir = TempDir::new("behind-and-full");
        let mut config = IngesterConfig::new(&dir.0);
        config.part_interval = Duration::from_millis(10);
        config.max_unflushed_age = Some(Duration::from_millis(50));
        config.limits.per_tenant.max_sample_bytes = 2 * SEGMENT_BYTES;
        let ingester = Ingester::open(config).unwrap();
        for i in 0..4 {
            if commit_many(&ingester, "a", i * 10_000, SEGMENT).is_err() {
                break;
            }
        }
        let err = ingester.room("a", false).unwrap_err();
        assert!(
            matches!(err, Error::Storage(prometheus_storage::Error::SamplesFull)),
            "{err}"
        );
        assert_eq!(err.http_status_code(), 429);

        // No cut ran, as if every one had stalled, so the tenant's memory stays full. Senders
        // retry the 503 by default, but drop writes on a 429.
        std::thread::sleep(Duration::from_millis(100));
        let err = ingester.room("a", false).unwrap_err();
        assert!(matches!(err, Error::FlushBehind { .. }), "{err}");
        assert_eq!(err.http_status_code(), 503);
    }

    #[tokio::test]
    async fn series_do_not_count_as_memory_that_flushing_frees() {
        let dir = TempDir::new("series-pressure");
        let mut config = IngesterConfig::new(&dir.0);
        let per_tenant = Limits::new(4 * SEGMENT_BYTES, 4 * SEGMENT, 16 << 10);
        config.limits = TenantLimits::new(3 * SEGMENT_BYTES + (48 << 10), 10, per_tenant);
        let ingester = Ingester::open(config).unwrap();
        // Active series of four tenants take more than half of all memory.
        for tenant in ["s0", "s1", "s2", "s3"] {
            let table = ingester.table(tenant).unwrap();
            for i in 0.. {
                let pod = format!("pod-{i}");
                if table.register("up", [("pod", pod.as_str())]).is_err() {
                    break;
                }
            }
        }
        let max_total = ingester.config.limits.max_total_bytes;
        assert!(ingester.tenants.series_bytes() > max_total / 2);

        // A tenant far below its own limits writes a few samples.
        commit(&ingester, "w", 1_000);
        let table = ingester.tenants.get("w").unwrap();
        let _ = flush_was_requested(&ingester).await;
        ingester.maybe_request_flush("w", &table, table.next_sealed_id());
        assert!(!flush_was_requested(&ingester).await, "woken by series");
        let report = ingester.flush_sealed().await.unwrap();
        assert_eq!(report.parts, 0, "cut a tiny part because of series");

        // Samples over half of what series leave them are flushed, although they are far from
        // half of all memory.
        commit(&ingester, "w2", 1_000);
        assert!(ingester.tenants.sample_bytes() < max_total / 2);
        let table = ingester.tenants.get("w2").unwrap();
        ingester.maybe_request_flush("w2", &table, table.next_sealed_id());
        assert!(flush_was_requested(&ingester).await, "not woken by samples");
        assert_eq!(ingester.flush_sealed().await.unwrap().parts, 1);
    }

    #[tokio::test]
    async fn cuts_evict_idle_series_of_tenants_without_samples() {
        let dir = TempDir::new("evict");
        let mut config = IngesterConfig::new(&dir.0);
        config.limits.per_tenant.series_idle_timeout = Duration::ZERO;
        let ingester = Ingester::open(config).unwrap();
        // A series without samples, so that no flush evicts it.
        let table = ingester.table("a").unwrap();
        table.register("up", [("job", "api")]).unwrap();
        drop(table);
        assert!(ingester.tenants.get("a").unwrap().series_bytes() > 0);

        // The table has no samples, so the cut only evicts, on the cut runtime.
        for _ in 0..3 {
            let report = ingester.cut_parts().await.unwrap();
            assert_eq!(report.parts, 0);
        }
        assert!(
            ingester.tenants.get("a").is_none(),
            "the idle tenant is removed once its series are evicted"
        );
    }

    #[tokio::test]
    async fn at_most_cut_threads_tenants_evict_idle_series_at_a_time() {
        let dir = TempDir::new("evict-bounded");
        let mut config = IngesterConfig::new(&dir.0);
        config.limits.per_tenant.series_idle_timeout = Duration::ZERO;
        config.cut_threads = 1;
        let ingester = Ingester::open(config).unwrap();
        let table = ingester.table("a").unwrap();
        table.register("up", [("job", "api")]).unwrap();
        drop(table);

        // As if another tenant's series were being evicted.
        let eviction = Arc::clone(&ingester.evictions).acquire_owned().await;
        let (report, ()) = tokio::join!(ingester.cut_parts(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                ingester
                    .tenants
                    .get("a")
                    .is_some_and(|table| table.series_bytes() > 0),
                "evicted without a permit"
            );
            drop(eviction);
        });
        assert_eq!(report.unwrap().parts, 0);
        assert!(
            ingester.tenants.get("a").is_none(),
            "the idle tenant is removed once its series are evicted"
        );
    }

    #[tokio::test]
    async fn a_tenant_that_writes_again_after_a_pause_is_not_behind() {
        let dir = TempDir::new("pause");
        let mut config = IngesterConfig::new(&dir.0);
        config.part_interval = Duration::from_millis(10);
        config.max_unflushed_age = Some(Duration::from_millis(50));
        let ingester = Ingester::open(config).unwrap();
        commit(&ingester, "a", 1_000);
        ingester.cut_parts().await.unwrap();

        // No cut runs while the tenant writes nothing, and then it writes again.
        std::thread::sleep(Duration::from_millis(100));
        commit(&ingester, "a", 2_000);
        ingester.check_room("a").unwrap();
        assert!(ingester.unflushed_age() < Duration::from_millis(50));
    }

    #[tokio::test]
    async fn samples_written_by_size_sealed_flushes_stop_counting() {
        let dir = TempDir::new("sealed-age");
        let mut config = IngesterConfig::new(&dir.0);
        config.part_interval = Duration::from_millis(10);
        config.max_unflushed_age = Some(Duration::from_millis(50));
        config.limits.per_tenant = Limits::new(64 << 20, SEGMENT, 1 << 20);
        let ingester = Ingester::open(config).unwrap();
        // A full table, sealed by size, and written by an early flush that seals nothing else.
        commit_many(&ingester, "a", 0, SEGMENT).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(ingester.is_flush_behind());
        assert_eq!(ingester.flush_sealed().await.unwrap().parts, 1);
        assert_eq!(ingester.unflushed_age(), Duration::ZERO);
        ingester.check_room("a").unwrap();
    }

    #[tokio::test]
    async fn a_recount_skipped_during_a_part_write_runs_right_after() {
        let dir = TempDir::new("recount");
        let mut config = IngesterConfig::new(&dir.0);
        config.max_local_bytes = 1;
        let ingester = Ingester::open(config).unwrap();
        commit(&ingester, "a", 1_000);
        ingester.cut_parts().await.unwrap();
        for part in ingester.list_parts().unwrap() {
            std::fs::remove_file(&part.path).unwrap();
        }

        // As if a part were being written: nothing is recounted, and nothing waits for it.
        let writing = Arc::clone(&ingester.writing).read_owned().await;
        assert!(ingester.local_full(true).is_some());
        drop(writing);
        assert_eq!(ingester.local_full(true), None, "the recount was put off");
    }

    #[tokio::test]
    async fn no_recount_is_scheduled_while_a_part_is_written() {
        let dir = TempDir::new("recount-writing");
        let mut config = IngesterConfig::new(&dir.0);
        config.max_local_bytes = 1;
        let ingester = Ingester::open(config).unwrap();
        commit(&ingester, "a", 1_000);
        ingester.cut_parts().await.unwrap();

        // As if a part were being written, which the recount would skip.
        let writing = Arc::clone(&ingester.writing).read_owned().await;
        let spawned = || ingester.recount.spawned.load(Ordering::Relaxed);
        for _ in 0..3 {
            assert!(ingester.is_local_full());
            assert_eq!(spawned(), 0, "scheduled a recount that cannot run");
        }
        // Once the part is written, the next check schedules one.
        drop(writing);
        assert!(ingester.is_local_full());
        assert_eq!(spawned(), 1);
    }

    #[tokio::test]
    async fn memory_full_of_series_does_not_wake_the_cut_loop() {
        let dir = TempDir::new("series-full");
        let mut config = IngesterConfig::new(&dir.0);
        let per_tenant = Limits::new(SEGMENT_BYTES, SEGMENT, 16 << 10);
        config.limits = TenantLimits::new(SEGMENT_BYTES + (16 << 10), 10, per_tenant);
        let ingester = Ingester::open(config).unwrap();
        // Series alone fill all memory, so flushing would free nothing.
        for tenant in ["s0", "s1", "s2"] {
            let table = ingester.table(tenant).unwrap();
            for i in 0.. {
                let pod = format!("pod-{i}");
                if table.register("up", [("pod", pod.as_str())]).is_err() {
                    break;
                }
            }
        }
        assert_eq!(ingester.tenants.sample_bytes(), 0);
        let _ = flush_was_requested(&ingester).await;
        for tenant in ["s0", "b"] {
            let err = ingester.check_room(tenant).unwrap_err();
            assert!(
                matches!(err, Error::Storage(prometheus_storage::Error::TotalFull)),
                "{err}"
            );
        }
        assert!(!flush_was_requested(&ingester).await, "woken by series");
    }

    /// Decodes the Go fixture, as a push does before it commits.
    fn fixture_batch(ingester: &Ingester) -> RecordBatch {
        // Encoded by Go Prometheus `writev2`, see crates/ingest/tools/rw2-fixtures.
        let body = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../testdata/ingest/rw2/basic.snappy.bin"
        ));
        let mut decoder = Rw2Decoder::new(ingester.config.rw2.clone());
        let (batch, _) = decoder
            .decode_http(RW2_CONTENT_TYPE, ["snappy"], body)
            .unwrap();
        batch.batch
    }

    #[tokio::test]
    async fn a_batch_decoded_while_closing_is_not_committed() {
        let dir = TempDir::new("close-while-decoding");
        let ingester = Ingester::open(IngesterConfig::new(&dir.0)).unwrap();
        let batch = fixture_batch(&ingester);

        // Closed after the batch is staged, right before it would be committed.
        let committed = ingester.commit_chunk_batch_with("team-a", &batch, || ingester.close());
        assert!(matches!(committed, Err(Error::Closed)), "{committed:?}");
        // Closed while the request was decoded, before the batch is staged.
        let committed = ingester.commit_chunk_batch("team-b", &batch);
        assert!(matches!(committed, Err(Error::Closed)), "{committed:?}");
        // The last cut after closing would not write them.
        assert_eq!(ingester.cut_parts().await.unwrap().samples, 0);
    }

    #[tokio::test]
    async fn a_push_rejected_for_memory_does_not_create_its_tenant() {
        let dir = TempDir::new("reject-new-tenant");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        let max_total = ingester.config.limits.max_total_bytes;
        let batch = fixture_batch(&ingester);

        // Memory fills up while the request is decoded.
        let mut ts = 0;
        while ingester.memory_bytes() + headroom(max_total) <= max_total {
            if commit_many(&ingester, "a", ts, SEGMENT).is_err() {
                break;
            }
            ts += SEGMENT as i64;
        }
        let committed = ingester.commit_chunk_batch("new", &batch);
        assert!(
            matches!(
                committed,
                Err(Error::Storage(prometheus_storage::Error::TotalFull))
            ),
            "{committed:?}"
        );
        assert!(
            ingester.tenants.get("new").is_none(),
            "left an empty tenant"
        );
        assert_eq!(ingester.tenants.len(), 1);
    }

    #[tokio::test]
    async fn a_new_tenant_whose_first_batch_does_not_fit_is_removed() {
        let dir = TempDir::new("first-batch-fails");
        let mut config = IngesterConfig::new(&dir.0);
        // Less than the one segment of sample memory that any batch needs.
        config.limits.per_tenant.max_sample_bytes = SEGMENT_BYTES - 1;
        config.limits.max_tenants = 1;
        let ingester = Ingester::open(config).unwrap();
        let batch = fixture_batch(&ingester);

        let committed = ingester.commit_chunk_batch("new", &batch);
        assert!(
            matches!(
                committed,
                Err(Error::Storage(prometheus_storage::Error::SamplesFull))
            ),
            "{committed:?}"
        );
        assert!(
            ingester.tenants.get("new").is_none(),
            "left an empty tenant"
        );
        // It does not take the only tenant slot.
        ingester.room("other", false).unwrap();
    }

    #[tokio::test]
    async fn an_early_flush_spawns_no_task_for_tenants_with_nothing_sealed() {
        let dir = TempDir::new("noop-tasks");
        let ingester = Ingester::open(IngesterConfig::new(&dir.0)).unwrap();
        commit(&ingester, "a", 1_000);
        let tasks = || ingester.cut_tasks.load(Ordering::Relaxed);

        // Only active samples, far from any limit: nothing to write.
        assert_eq!(ingester.cut_in_background(false).await.unwrap().parts, 0);
        assert_eq!(tasks(), 0, "spawned a task that writes nothing");
        assert!(ingester.tenant_cut("a").try_lock().is_some());

        // A sealed table is written.
        assert!(ingester.tenants.get("a").unwrap().seal());
        assert_eq!(ingester.cut_in_background(false).await.unwrap().parts, 1);
        assert_eq!(tasks(), 1);
    }

    #[tokio::test]
    async fn a_busy_tenant_wakes_the_cut_loop_when_its_cut_ends() {
        let dir = TempDir::new("busy-wake");
        let mut config = IngesterConfig::new(&dir.0);
        // Half of one tenant's sample memory is far below half of all tenants'.
        let per_tenant = Limits::new(16 * SEGMENT_BYTES, 16 * SEGMENT, 4 << 10);
        config.limits = TenantLimits::new(10 * 16 * SEGMENT_BYTES, 10, per_tenant);
        let ingester = Ingester::open(config).unwrap();
        commit(&ingester, "a", 1_000);
        let table = ingester.tenants.get("a").unwrap();
        // As if an earlier cut of `a` were still writing.
        let busy = ingester.tenant_cut("a").lock().await;
        let _ = flush_was_requested(&ingester).await;
        let (report, ()) = tokio::join!(ingester.cut_parts(), async {
            tokio::task::yield_now().await;
            // Over half of the tenant's sample memory, committed after the cut sealed.
            commit_many(&ingester, "a", 10_000, 9 * SEGMENT).unwrap();
            assert!(!ingester.flush_frees_memory());
            ingester.maybe_request_flush("a", &table, table.next_sealed_id());
            assert!(
                !flush_was_requested(&ingester).await,
                "woken for a tenant that is being cut"
            );
            drop(busy);
        });
        assert_eq!(report.unwrap().parts, 1);
        assert!(
            flush_was_requested(&ingester).await,
            "left to the next tick"
        );
        assert_eq!(
            ingester.flush_sealed().await.unwrap().samples,
            9 * SEGMENT as u64
        );
    }

    #[tokio::test]
    async fn memory_pressure_wakes_the_cut_loop_once_the_running_flush_ends() {
        let dir = TempDir::new("flushing-wake");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        commit_many(&ingester, "a", 0, 9 * SEGMENT).unwrap();
        assert!(ingester.flush_frees_memory());
        let _ = flush_was_requested(&ingester).await;

        let flushing = ingester.start_flushing();
        // A tenant far below its own limits writes while memory is under pressure.
        commit(&ingester, "b", 1_000);
        let b = ingester.tenants.get("b").unwrap();
        ingester.maybe_request_flush("b", &b, b.next_sealed_id());
        assert!(
            !flush_was_requested(&ingester).await,
            "woken for memory while a flush runs"
        );
        drop(flushing);
        assert!(flush_was_requested(&ingester).await, "not woken after it");
    }

    #[tokio::test]
    async fn a_flush_that_skips_a_busy_tenant_does_not_wake_the_cut_loop_when_it_ends() {
        let dir = TempDir::new("flushing-noop");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        commit_many(&ingester, "a", 0, 9 * SEGMENT).unwrap();
        assert!(ingester.flush_frees_memory());
        let _ = flush_was_requested(&ingester).await;

        // `a` is busy, so the flush frees nothing, and memory stays under pressure.
        let busy = ingester.tenant_cut("a").lock().await;
        assert_eq!(ingester.cut_in_background(false).await.unwrap().parts, 0);
        assert!(ingester.flush_frees_memory());
        assert!(
            !flush_was_requested(&ingester).await,
            "woken again by a flush that freed nothing"
        );
        drop(busy);
    }

    #[tokio::test]
    async fn memory_pressure_during_a_tick_wakes_the_cut_loop_once_it_ends() {
        let dir = TempDir::new("tick-flushing");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        commit_many(&ingester, "a", 0, 9 * SEGMENT).unwrap();
        let _ = flush_was_requested(&ingester).await;

        // As if an earlier cut of `a` were still writing, so that the tick waits for it.
        let busy = ingester.tenant_cut("a").lock().await;
        let (report, ()) = tokio::join!(ingester.cut_parts(), async {
            tokio::task::yield_now().await;
            // A tenant far below its own limits writes while memory is under pressure.
            commit(&ingester, "b", 1_000);
            let b = ingester.tenants.get("b").unwrap();
            ingester.maybe_request_flush("b", &b, b.next_sealed_id());
            assert!(
                !flush_was_requested(&ingester).await,
                "woken for memory while a tick runs"
            );
            drop(busy);
        });
        assert_eq!(report.unwrap().parts, 1);
        assert!(flush_was_requested(&ingester).await, "not woken after it");
    }

    #[tokio::test]
    async fn a_cancelled_flush_runs_until_its_tenant_tasks_end() {
        let dir = TempDir::new("flushing-cancel");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        commit_many(&ingester, "a", 0, 9 * SEGMENT).unwrap();
        let running = || ingester.flushes.running.load(Ordering::SeqCst);

        // The flush seals `a` and its task waits for the tenant when the flush is cancelled.
        let busy = ingester.tenant_cut("a").lock().await;
        let cut = tokio::time::timeout(Duration::from_millis(20), ingester.flush_sealed()).await;
        assert!(cut.is_err());
        assert_eq!(running(), 1, "the flush ended with its cut");
        let _ = flush_was_requested(&ingester).await;
        ingester.request_flush_for_memory();
        assert!(
            !flush_was_requested(&ingester).await,
            "woken for memory while the task writes"
        );

        drop(busy);
        // The task's guard counts the flush as ended before it wakes the loop, so wait for the
        // wakeup rather than for the count.
        tokio::time::timeout(Duration::from_secs(10), ingester.flush_requested())
            .await
            .expect("not woken after the task ended");
        assert_eq!(running(), 0);
        assert_eq!(tenants_with_parts(&ingester), ["a"]);
    }

    #[tokio::test]
    async fn a_table_sealed_while_an_early_flush_holds_the_tenant_wakes_the_cut_loop() {
        let dir = TempDir::new("claim-window");
        let ingester = Ingester::open(IngesterConfig::new(&dir.0)).unwrap();
        commit(&ingester, "a", 1_000);
        let _ = flush_was_requested(&ingester).await;

        // The flush holds the lock of `a` and found nothing sealed, when a push seals a table.
        let report = ingester
            .cut_with(false, true, |table| {
                commit(&ingester, "a", 2_000);
                assert!(table.seal());
                ingester.request_flush_for_tenant("a");
            })
            .await
            .unwrap();
        assert_eq!(report.parts, 0);
        assert!(
            flush_was_requested(&ingester).await,
            "left to the next tick"
        );
        assert_eq!(ingester.flush_sealed().await.unwrap().parts, 1);
    }

    #[tokio::test]
    async fn samples_staged_in_an_appender_do_not_start_cuts() {
        let dir = TempDir::new("staged");
        let mut config = IngesterConfig::new(&dir.0);
        // Half of one tenant's sample memory is far below half of all tenants'.
        let per_tenant = Limits::new(16 * SEGMENT_BYTES, 16 * SEGMENT, 4 << 10);
        config.limits = TenantLimits::new(10 * 16 * SEGMENT_BYTES, 10, per_tenant);
        let ingester = Ingester::open(config).unwrap();
        let tasks = || ingester.cut_tasks.load(Ordering::Relaxed);
        // A large request is being staged into an empty table.
        let table = ingester.table("a").unwrap();
        let up = table.register("up", [("job", "api")]).unwrap();
        let mut appender = table.appender();
        for i in 0..9 * SEGMENT {
            appender.append(up, Sample::new(i as i64, 1.0)).unwrap();
        }
        assert!(table.is_empty());
        assert!(table.sample_bytes() >= 8 * SEGMENT_BYTES);
        let _ = flush_was_requested(&ingester).await;

        assert_eq!(ingester.cut_in_background(false).await.unwrap().parts, 0);
        assert_eq!(tasks(), 0, "spawned a task for staged samples");
        assert!(!flush_was_requested(&ingester).await);

        // A committed sample is written, and the staged ones do not wake the loop after it.
        commit(&ingester, "a", 1_000_000);
        assert_eq!(ingester.cut_parts().await.unwrap().samples, 1);
        assert!(
            !flush_was_requested(&ingester).await,
            "woken for staged samples"
        );
        appender.commit();
    }

    #[tokio::test]
    async fn a_new_tenant_whose_series_all_do_not_fit_is_removed() {
        let dir = TempDir::new("first-batch-no-series");
        let mut config = IngesterConfig::new(&dir.0);
        // Too little series memory for any series.
        config.limits.per_tenant.max_series_bytes = 1;
        config.limits.max_tenants = 1;
        let ingester = Ingester::open(config).unwrap();
        let batch = fixture_batch(&ingester);

        let staged = ingester.commit_chunk_batch("new", &batch).unwrap();
        assert_eq!(staged.accepted_samples, 0);
        assert!(staged.rejected_series > 0);
        assert!(
            ingester.tenants.get("new").is_none(),
            "left an empty tenant"
        );
        // It does not take the only tenant slot.
        ingester.room("other", false).unwrap();
    }

    #[tokio::test]
    async fn a_table_being_written_does_not_wake_the_cut_loop_on_every_push() {
        let dir = TempDir::new("sealed-wake");
        let mut config = IngesterConfig::new(&dir.0);
        config.limits.per_tenant.max_table_samples = 2 * SEGMENT;
        let ingester = Ingester::open(config).unwrap();
        let table = ingester.table("a").unwrap();
        let sealed_before = table.next_sealed_id();
        commit_many(&ingester, "a", 0, 2 * SEGMENT).unwrap();
        let _ = flush_was_requested(&ingester).await;
        ingester.maybe_request_flush("a", &table, sealed_before);
        assert!(flush_was_requested(&ingester).await, "not woken by a seal");

        // The sealed table still counts in `len` until its part is written.
        commit(&ingester, "a", 1_000_000);
        assert!(table.len() >= table.max_table_samples());
        ingester.maybe_request_flush("a", &table, table.next_sealed_id());
        assert!(
            !flush_was_requested(&ingester).await,
            "woken without a seal"
        );
    }

    #[tokio::test]
    async fn tables_sealed_while_a_tenant_is_cut_are_flushed_after_it() {
        let dir = TempDir::new("sealed-during-cut");
        let ingester = Ingester::open(IngesterConfig::new(&dir.0)).unwrap();
        commit(&ingester, "a", 1_000);
        let table = ingester.tenants.get("a").unwrap();
        // As if an earlier cut of `a` were still writing.
        let busy = ingester.tenant_cut("a").lock().await;
        let _ = flush_was_requested(&ingester).await;
        let (report, ()) = tokio::join!(ingester.cut_parts(), async {
            tokio::task::yield_now().await;
            // Sealed after the cut started, as by a push that fills a table.
            commit(&ingester, "a", 2_000);
            assert!(table.seal());
            drop(busy);
        });
        assert_eq!(report.unwrap().parts, 1);
        assert!(
            flush_was_requested(&ingester).await,
            "left to the next tick"
        );
        assert_eq!(ingester.flush_sealed().await.unwrap().parts, 1);
        assert!(
            !flush_was_requested(&ingester).await,
            "woken with nothing sealed meanwhile"
        );
        assert!(table.is_empty());
    }

    #[tokio::test]
    async fn memory_pressure_does_not_count_a_busy_tenants_active_table_as_freed() {
        let dir = TempDir::new("pressure-busy");
        let ingester = Ingester::open(shared_memory(&dir)).unwrap();
        commit_many(&ingester, "big", 0, 6 * SEGMENT).unwrap();
        commit_many(&ingester, "q1", 0, 3 * SEGMENT).unwrap();
        commit_many(&ingester, "q2", 0, 3 * SEGMENT).unwrap();
        assert!(ingester.flush_frees_memory());

        // `big` is busy writing an earlier part, so its active table stays in memory.
        let busy = ingester.tenant_cut("big").lock().await;
        let report = ingester.cut_in_background(false).await.unwrap();
        drop(busy);
        assert_eq!(report.parts, 2);
        assert_eq!(tenants_with_parts(&ingester), ["q1", "q2"]);
    }

    #[tokio::test]
    async fn readiness_recounts_local_parts_in_the_background() {
        let dir = TempDir::new("recount-ready");
        let mut config = IngesterConfig::new(&dir.0);
        config.max_local_bytes = 1;
        let ingester = Ingester::open(config).unwrap();
        commit(&ingester, "a", 1_000);
        ingester.cut_parts().await.unwrap();
        for part in ingester.list_parts().unwrap() {
            std::fs::remove_file(&part.path).unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while ingester.is_local_full() {
            assert!(Instant::now() < deadline, "never recounted");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(ingester.local_bytes(), 0);
    }
}
