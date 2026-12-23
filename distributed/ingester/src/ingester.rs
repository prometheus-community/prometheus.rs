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

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use prometheus_ingest::{DecodeLimits, Rw2Decoder, Rw2ResponseHeaders};
use prometheus_storage::{MemTable, Tenants};
use prometheus_vortex::{VortexSession, default_session, write_vortex_file};

use crate::admission::RequestBudget;
use crate::parts::LocalParts;
use crate::{Error, IngesterConfig, Part, Result, validate_tenant_id};

/// Least time between recounts of local parts while they are at
/// [`IngesterConfig::max_local_bytes`].
const RECOUNT_INTERVAL: Duration = Duration::from_secs(5);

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
/// last cut. [`open`](Self::open) recovers the parts on disk. They are never replayed into memory;
/// they wait on disk for the uploader that ships them to object storage.
pub struct Ingester {
    config: IngesterConfig,
    tenants: Tenants,
    parts: Arc<LocalParts>,
    /// When local parts were last recounted after reaching
    /// [`IngesterConfig::max_local_bytes`].
    last_recount: Mutex<Option<Instant>>,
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
    /// Memory and decode slots of write requests.
    requests: Arc<RequestBudget>,
    /// Woken when sealed tables are waiting or memory runs low, so that they are written before the
    /// next tick.
    flush_needed: tokio::sync::Notify,
    /// Serializes cuts so that sequence numbers follow the order in which tables were sealed. Held
    /// until the last part write of a cut finishes, even if the cut was cancelled.
    cut: Arc<tokio::sync::Mutex<()>>,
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
        let requests = Arc::new(RequestBudget::new(&config));
        Ok(Self {
            requests,
            config,
            tenants,
            parts: Arc::new(parts),
            last_recount: Mutex::new(None),
            session: default_session(),
            cut_runtime,
            decoders: Mutex::default(),
            flush_needed: tokio::sync::Notify::new(),
            cut: Arc::new(tokio::sync::Mutex::const_new(())),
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
    /// `Content-Encoding` headers. This decodes and copies the whole request on the calling
    /// thread, so async callers should run it with [`tokio::task::spawn_blocking`].
    ///
    /// Commits all samples of the request or none. Fails with [`Error::LocalPartsFull`] when local
    /// parts reach [`IngesterConfig::max_local_bytes`], and with a storage error when memory is
    /// full; [`Error::http_status_code`] maps both to 429 so that senders retry.
    ///
    /// This takes no memory from [`IngesterConfig::max_request_bytes`] and no decode slot; the
    /// HTTP handler of [`http::router`](crate::http::router) does that before it calls this.
    pub fn push_rw2<'a>(
        &self,
        tenant_id: &str,
        content_type: &str,
        content_encodings: impl IntoIterator<Item = &'a str>,
        body: &[u8],
    ) -> Result<Rw2ResponseHeaders> {
        self.push_rw2_with_limits(
            tenant_id,
            content_type,
            content_encodings,
            body,
            self.config.rw2.decode_limits(),
        )
    }

    /// Like [`push_rw2`](Self::push_rw2), with `limits` tightening the decoder's limits.
    pub(crate) fn push_rw2_with_limits<'a>(
        &self,
        tenant_id: &str,
        content_type: &str,
        content_encodings: impl IntoIterator<Item = &'a str>,
        body: &[u8],
        limits: DecodeLimits,
    ) -> Result<Rw2ResponseHeaders> {
        validate_tenant_id(tenant_id)?;
        // Reject before decoding when there is no room, so that a backlog costs no CPU.
        self.check_room()?;

        let mut decoder = self
            .decoders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_else(|| Rw2Decoder::new(self.config.rw2.clone()));
        let decoded =
            decoder.decode_http_with_limits(content_type, content_encodings, body, limits);
        {
            let mut pool = self.decoders.lock().unwrap_or_else(PoisonError::into_inner);
            if pool.len() < self.config.max_concurrent_decodes {
                pool.push(decoder);
            }
        }
        let (batch, stats) = decoded?;

        if batch.batch.num_rows() > 0 {
            let table = self.tenants.table(tenant_id)?;
            let mut appender = table.appender();
            if let Err(e) = appender.append_chunk_batch(&batch.batch) {
                if matches!(
                    e,
                    prometheus_storage::Error::SamplesFull | prometheus_storage::Error::TotalFull
                ) {
                    self.flush_needed.notify_one();
                }
                return Err(e.into());
            }
            appender.commit();
            self.maybe_request_flush(&table);
        }
        Ok(Rw2ResponseHeaders::from(stats))
    }

    /// Fails with the error that a push would return right away because local parts or the
    /// memory of all tables are full, so that callers can reject a request before reading it.
    pub(crate) fn check_room(&self) -> Result<()> {
        let mut used = self.parts.bytes();
        if used >= self.config.max_local_bytes {
            used = self.recount_local_bytes(used);
        }
        if used >= self.config.max_local_bytes {
            return Err(Error::LocalPartsFull {
                used,
                limit: self.config.max_local_bytes,
            });
        }
        if self.tenants.total_bytes() >= self.config.limits.max_total_bytes {
            self.flush_needed.notify_one();
            return Err(prometheus_storage::Error::TotalFull.into());
        }
        Ok(())
    }

    /// Returns the memory and decode slots of write requests.
    pub(crate) fn requests(&self) -> &Arc<RequestBudget> {
        &self.requests
    }

    /// Recounts local parts from disk, at most once per [`RECOUNT_INTERVAL`] and never during a
    /// cut, in case parts were deleted without [`remove_part`](Self::remove_part). Returns the
    /// bytes they take up.
    fn recount_local_bytes(&self, used: u64) -> u64 {
        {
            let mut last = self
                .last_recount
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            if last.is_some_and(|last| now.duration_since(last) < RECOUNT_INTERVAL) {
                return used;
            }
            *last = Some(now);
        }
        // A cut adds parts while it runs, which the count could miss or count twice.
        let Ok(_cutting) = self.cut.try_lock() else {
            return used;
        };
        self.parts.recount()
    }

    /// Wakes the cut loop if `table` holds a full table's worth of samples, which means a table
    /// was sealed by size, or half of its sample memory.
    fn maybe_request_flush(&self, table: &MemTable) {
        let limits = &self.config.limits.per_tenant;
        if table.len() >= table.max_table_samples()
            || table.sample_bytes() >= limits.max_sample_bytes / 2
        {
            self.flush_needed.notify_one();
        }
    }

    /// Waits until a push asks for sealed tables to be written early, see
    /// [`flush_sealed`](Self::flush_sealed).
    pub(crate) async fn flush_requested(&self) {
        self.flush_needed.notified().await;
    }

    /// Seals the samples committed so far and writes them to local parts, one per sealed table.
    ///
    /// Samples leave memory only after their part is durable. If writing a part fails, its table
    /// stays in memory and is written by a later call; other tenants are still cut, and the first
    /// error is returned. Cancelling the future is safe: a part whose write has started is still
    /// finished and accounted for in the background, and the tables not reached yet stay in memory.
    ///
    /// A table that cannot be built into a batch at all, because its labels exceed what one batch
    /// holds, would fail on every retry. Its samples are dropped and counted in
    /// [`CutReport::dropped_samples`].
    pub async fn cut_parts(&self) -> Result<CutReport> {
        self.cut(true).await
    }

    /// Like [`cut_parts`](Self::cut_parts), but writes only tables that are already sealed, for
    /// example because they reached [`Limits::max_table_samples`](prometheus_storage::Limits),
    /// and seals active tables only where memory is at least half full. This avoids cutting
    /// small parts.
    pub async fn flush_sealed(&self) -> Result<CutReport> {
        self.cut(false).await
    }

    async fn cut(&self, rotate_all: bool) -> Result<CutReport> {
        let cutting = Arc::new(Arc::clone(&self.cut).lock_owned().await);
        let mut report = CutReport::default();
        let mut first_error = None;
        let limits = &self.config.limits;
        // Memory can run out before any table is full enough to be sealed by size. Then seal the
        // active tables early, because nothing else frees memory.
        let total_low = self.tenants.total_bytes() >= limits.max_total_bytes / 2;
        for (tenant_id, table) in self.tenants.tables() {
            if rotate_all
                || total_low
                || table.sample_bytes() >= limits.per_tenant.max_sample_bytes / 2
            {
                table.rotate();
            }
            if let Err(e) = self
                .cut_tenant(&tenant_id, &table, &cutting, &mut report)
                .await
            {
                first_error.get_or_insert(e);
            }
        }
        self.tenants.remove_unused();
        first_error.map_or(Ok(report), Err)
    }

    async fn cut_tenant(
        &self,
        tenant_id: &str,
        table: &MemTable,
        cutting: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        report: &mut CutReport,
    ) -> Result<()> {
        while let Some(sealed) = table.next_flush() {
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
                    sealed.finish();
                    continue;
                }
            };
            let (_, path) = self.parts.next(tenant_id)?;
            let parts = Arc::clone(&self.parts);
            let session = self.session.clone();
            let preset = self.config.preset;
            let cutting = Arc::clone(cutting);
            // Write in a task of its own, so that cancelling this future cannot stop between the
            // rename and the bookkeeping, which would write the samples into a second part.
            //
            // The task runs on the cut runtime. `self.session` finds the runtime of the task that
            // polls the write, so vortex compresses chunks there too, instead of on the workers
            // that serve HTTP.
            let written = self.cut_runtime.handle().spawn(async move {
                let _cutting = cutting;
                match write_vortex_file(&session, &path, &built, preset).await {
                    Ok(meta) => {
                        parts.added(meta.size_bytes);
                        sealed.finish();
                        Ok(meta)
                    }
                    Err(e) => {
                        // A failed directory `fsync` after the rename leaves a file that may not be
                        // durable. Remove it, so that the retry writes the table into a new part.
                        let _ = std::fs::remove_file(&path);
                        Err(e)
                    }
                }
            });
            let meta = written.await??;
            report.parts += 1;
            report.samples += meta.sample_count;
            report.bytes += meta.size_bytes;
        }
        Ok(())
    }

    /// Returns all local parts, sorted by tenant and then by sequence number.
    pub fn list_parts(&self) -> Result<Vec<Part>> {
        self.parts.list()
    }

    /// Deletes a local part, for example once it is uploaded. Deleting a part that is already gone
    /// succeeds.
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
