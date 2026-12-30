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

//! Admission of write requests: the memory they may use while they are read and decoded, and how
//! many are decoded at once.
//!
//! A request first reserves its compressed size, as its body arrives, and then the memory that
//! decoding it is expected to use, before it is decoded. Both come out of one [`RequestBudget`],
//! of [`RequestLimits::max_bytes`], of which one tenant may hold at most
//! [`RequestLimits::max_tenant_bytes`]. A request that cannot get its bytes, within the budget and
//! within its tenant's share, or a decode slot within [`RequestLimits::queue_timeout`] is
//! rejected, so that a burst or a few slow clients make other requests fail fast instead of piling
//! up: with 503 when the budget or the decode slots are taken, limits of the whole server that
//! senders retry, and with 429 when its tenant's share is, see [`AdmissionError`].
//!
//! [`DecodeReservation`] estimates what decoding one Remote Write 2.0 request takes, and grows the
//! estimate when the decoder hits it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use thiserror::Error;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::{
    Compression, DecodeLimit, DecodeLimits, IngestError, Rw2Config, decoded_len_hint,
    zstd_content_len_hint,
};

/// Convenience result alias for [`AdmissionError`].
type Result<T> = std::result::Result<T, AdmissionError>;

/// Memory an idle pooled decoder keeps between requests, rounded up. Decoders trim their scratch
/// buffers after each request to about 1 MiB of decompressed bytes, a zstd window of at most
/// 1 MiB, and a few hundred KiB of symbols, series spans, and samples.
pub const DECODER_RETAINED_BYTES: usize = 4 << 20;

/// Bytes a request is expected to use per decompressed byte on top of the decompressed bytes
/// themselves: samples staged by the decoder and the decoded batch, both 16 bytes per sample. A
/// typical Remote Write 2.0 sample takes 15 to 20 bytes on the wire, so this leaves room for twice
/// as many samples. Expanded labels are reserved separately.
///
/// What decoding uses follows the numbers of series and samples rather than their bytes: about
/// 0.5 to 1.7 KiB per series and 37 to 53 bytes per sample while the batch is built. Ordinary
/// requests fit, but a request of many tiny series or samples can use several times what it
/// reserves, for example 789 MiB for 1.5 million series of one sample in 17 MiB decompressed.
const BATCH_BYTES_PER_DECODED_BYTE: usize = 4;

/// Expanded label bytes reserved per decompressed byte. A request that expands to more is decoded
/// again with more reserved, see [`DecodeReservation::widen`].
const LABEL_BYTES_PER_DECODED_BYTE: usize = 16;

/// Least expanded label bytes reserved for a request, so that small requests with long labels do
/// not need a second decode.
const MIN_LABEL_BYTES: usize = 1 << 20;

/// Decompressed bytes reserved per compressed byte of a zstd body, whose size is not known before
/// decompressing it. A body that decompresses to more is decoded again with more reserved, see
/// [`DecodeReservation::widen`].
const ZSTD_EXPANSION: usize = 16;

/// How much a limit of a [`DecodeReservation`] grows each time a request hits it. Each step decodes
/// the request again. Labels reach the default [`Rw2Config::max_expanded_label_bytes`] from
/// the least 1 MiB in four steps, and zstd decompressed bytes reach the default
/// [`Rw2Config::max_decoded_bytes`] from their estimate in up to six, but the two limits grow
/// independently, so [`MAX_DECODES`] bounds the total.
pub const WIDEN_FACTOR: usize = 4;

/// Most times one request is decoded, so that a request that keeps hitting its limits cannot hold
/// a decode slot for long. A request that hits a limit on its last decode fails with 413.
pub const MAX_DECODES: usize = 8;

/// Default [`RequestLimits::max_bytes`]: a quarter of the default 1 GiB of an ingester.
pub const DEFAULT_MAX_REQUEST_BYTES: usize = 256 << 20;

/// Default [`RequestLimits::queue_timeout`].
pub const DEFAULT_QUEUE_TIMEOUT: Duration = Duration::from_secs(1);

/// The limits of a [`RequestBudget`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestLimits {
    /// Memory of all requests being read and decoded, including the pooled decoders,
    /// [`DECODER_RETAINED_BYTES`] for each of the [`decode_slots`](Self::decode_slots).
    pub max_bytes: usize,
    /// Part of [`max_bytes`](Self::max_bytes) that the requests of one tenant may hold, so that a
    /// few slow clients of one tenant cannot take all of it. Capped at `max_bytes` less the pooled
    /// decoders.
    pub max_tenant_bytes: usize,
    /// Requests decoded at once, and decoders kept between requests.
    pub decode_slots: usize,
    /// Longest time a request waits for memory or a decode slot.
    pub queue_timeout: Duration,
}

impl Default for RequestLimits {
    /// [`DEFAULT_MAX_REQUEST_BYTES`], see [`with_max_bytes`](Self::with_max_bytes).
    fn default() -> Self {
        Self::with_max_bytes(DEFAULT_MAX_REQUEST_BYTES)
    }
}

impl RequestLimits {
    /// Limits of `max_bytes` of memory: half of it for one tenant, one decode slot per core but
    /// pooled decoders in at most a quarter of the memory, and [`DEFAULT_QUEUE_TIMEOUT`].
    #[must_use]
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        let decode_slots = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .min(max_bytes / 4 / DECODER_RETAINED_BYTES)
            .max(1);
        Self {
            max_bytes,
            max_tenant_bytes: max_bytes / 2,
            decode_slots,
            queue_timeout: DEFAULT_QUEUE_TIMEOUT,
        }
    }

    /// Memory of the decoders kept between requests, one per decode slot.
    #[must_use]
    pub fn pooled_decoder_bytes(&self) -> usize {
        self.decode_slots.saturating_mul(DECODER_RETAINED_BYTES)
    }
}

/// A request that a [`RequestBudget`] did not admit.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AdmissionError {
    /// Requests hold all of [`RequestLimits::max_bytes`], and none was freed within
    /// [`RequestLimits::queue_timeout`].
    #[error("write requests use all of the {limit} bytes of request memory, retry later")]
    MemoryFull {
        /// Bytes of request memory, without the pooled decoders.
        limit: usize,
    },
    /// The requests of one tenant hold all of [`RequestLimits::max_tenant_bytes`].
    #[error(
        "write requests of tenant {tenant_id:?} use all of its {limit} bytes of request memory, \
         retry later"
    )]
    TenantMemoryFull {
        /// The tenant.
        tenant_id: String,
        /// Bytes of request memory one tenant may hold.
        limit: usize,
    },
    /// All [`RequestLimits::decode_slots`] stayed busy for [`RequestLimits::queue_timeout`].
    #[error("all decoders are busy, retry later")]
    DecodersBusy,
    /// One request needs more memory than a tenant may hold, so it can never be admitted.
    #[error(
        "the request needs {bytes} bytes of request memory, more than the {limit} bytes one tenant may hold"
    )]
    TooLarge {
        /// Bytes the request needs.
        bytes: usize,
        /// Bytes of request memory one tenant may hold.
        limit: usize,
    },
}

impl AdmissionError {
    /// Maps the error to the HTTP status code of a Remote Write response: 503 for the limits of
    /// the whole server, which senders retry, 429 for the share of one tenant, which Prometheus
    /// retries only with `retry_on_http_429`, and 413 for a request that can never fit.
    #[must_use]
    pub fn http_status_code(&self) -> u16 {
        match self {
            Self::MemoryFull { .. } | Self::DecodersBusy => 503,
            Self::TenantMemoryFull { .. } => 429,
            Self::TooLarge { .. } => 413,
        }
    }
}

impl From<AdmissionError> for IngestError {
    /// Keeps the status: [`Unavailable`](IngestError::Unavailable) for 503,
    /// [`RateLimited`](IngestError::RateLimited) for 429, and
    /// [`PayloadTooLarge`](IngestError::PayloadTooLarge) for 413.
    fn from(e: AdmissionError) -> Self {
        match e {
            AdmissionError::MemoryFull { .. } | AdmissionError::DecodersBusy => {
                Self::Unavailable(e.to_string())
            }
            AdmissionError::TenantMemoryFull { .. } => Self::RateLimited(e.to_string()),
            AdmissionError::TooLarge { limit, .. } => Self::PayloadTooLarge { limit },
        }
    }
}

/// A slot to decode one request, see [`RequestBudget::decode_slot`]. Dropping it frees the slot.
#[derive(Debug)]
pub struct DecodeSlot {
    _permit: OwnedSemaphorePermit,
}

/// The memory budget and decode slots of write requests, shared by all requests of a server.
///
/// Memory is not handed out in order of arrival: a request takes it as soon as its bytes fit, so
/// that a large request that waits never holds up smaller ones, of its own or of other tenants,
/// that fit. A large request may then wait while smaller ones keep taking memory, but only up to
/// [`RequestLimits::queue_timeout`], after which it fails: with 503 if the memory of all requests
/// or the decode slots are taken, which senders retry, and with 429 if its tenant's share is.
#[derive(Debug)]
pub struct RequestBudget {
    /// Bytes requests can reserve in total.
    capacity: usize,
    /// Bytes one tenant can reserve.
    tenant_limit: usize,
    /// What is reserved, in total and by each tenant.
    state: Mutex<BudgetState>,
    /// Woken whenever reservations shrink, for requests that wait for memory or for their
    /// tenant's share.
    freed: Notify,
    /// Slots of requests being decoded.
    decodes: Arc<Semaphore>,
    /// Number of decode slots.
    decode_slots: usize,
    /// Longest wait for memory or a decode slot.
    wait: Duration,
}

/// What a [`RequestBudget`] has handed out.
#[derive(Debug, Default)]
struct BudgetState {
    /// Bytes reserved by all requests.
    reserved: usize,
    /// Bytes reserved by the requests of each tenant. Tenants without reservations are removed.
    tenants: HashMap<String, usize>,
}

impl RequestBudget {
    /// Creates the budget of `limits`, minus the memory of the decoders it pools.
    #[must_use]
    pub fn new(limits: &RequestLimits) -> Self {
        let capacity = limits
            .max_bytes
            .saturating_sub(limits.pooled_decoder_bytes());
        Self {
            capacity,
            tenant_limit: limits.max_tenant_bytes.min(capacity),
            state: Mutex::default(),
            freed: Notify::new(),
            decodes: Arc::new(Semaphore::new(limits.decode_slots)),
            decode_slots: limits.decode_slots,
            wait: limits.queue_timeout,
        }
    }

    /// Returns an empty reservation of `tenant_id`, to grow with [`Reservation::resize`].
    #[must_use]
    pub fn reservation(self: &Arc<Self>, tenant_id: &str) -> Reservation {
        Reservation {
            budget: Arc::clone(self),
            tenant_id: tenant_id.to_owned(),
            bytes: 0,
        }
    }

    /// Waits up to [`RequestLimits::queue_timeout`] for a slot to decode a request.
    pub async fn decode_slot(&self) -> Result<DecodeSlot> {
        match tokio::time::timeout(self.wait, Arc::clone(&self.decodes).acquire_owned()).await {
            Ok(Ok(permit)) => Ok(DecodeSlot { _permit: permit }),
            Ok(Err(_)) | Err(_) => Err(AdmissionError::DecodersBusy),
        }
    }

    /// Requests decoded at once, see [`RequestLimits::decode_slots`].
    #[must_use]
    pub fn decode_slots(&self) -> usize {
        self.decode_slots
    }

    /// Bytes one tenant can reserve.
    #[must_use]
    pub fn tenant_limit(&self) -> usize {
        self.tenant_limit
    }

    /// Bytes reserved by all requests.
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        self.lock().reserved
    }

    /// Bytes reserved by all requests of `tenant_id`.
    #[must_use]
    pub fn tenant_bytes(&self, tenant_id: &str) -> usize {
        self.lock().tenants.get(tenant_id).copied().unwrap_or(0)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BudgetState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes `delta` more bytes for `tenant_id` if they fit both its share and the budget, and
    /// otherwise takes nothing.
    fn take(&self, tenant_id: &str, delta: usize) -> Result<()> {
        let mut state = self.lock();
        let used = state.tenants.get(tenant_id).copied().unwrap_or(0);
        if used.saturating_add(delta) > self.tenant_limit {
            return Err(AdmissionError::TenantMemoryFull {
                tenant_id: tenant_id.to_owned(),
                limit: self.tenant_limit,
            });
        }
        if state.reserved.saturating_add(delta) > self.capacity {
            return Err(AdmissionError::MemoryFull {
                limit: self.capacity,
            });
        }
        state.reserved += delta;
        state.tenants.insert(tenant_id.to_owned(), used + delta);
        Ok(())
    }

    /// Returns `delta` bytes of `tenant_id`, and wakes the requests that wait for memory.
    fn give_back(&self, tenant_id: &str, delta: usize) {
        if delta == 0 {
            return;
        }
        {
            let mut state = self.lock();
            state.reserved = state.reserved.saturating_sub(delta);
            if let Some(used) = state.tenants.get_mut(tenant_id) {
                *used = used.saturating_sub(delta);
                if *used == 0 {
                    state.tenants.remove(tenant_id);
                }
            }
        }
        self.freed.notify_waiters();
    }
}

/// Request memory held by one request. Dropping it returns the memory to the budget.
#[derive(Debug)]
pub struct Reservation {
    budget: Arc<RequestBudget>,
    tenant_id: String,
    bytes: usize,
}

impl Reservation {
    /// Changes the reservation to `bytes`. Shrinking never waits. Growing waits up to
    /// [`RequestLimits::queue_timeout`] for memory and, if the tenant would hold more than
    /// [`RequestLimits::max_tenant_bytes`], for the tenant's other requests to return
    /// theirs. On failure the reservation is unchanged.
    pub async fn resize(&mut self, bytes: usize) -> Result<()> {
        let budget = Arc::clone(&self.budget);
        if bytes <= self.bytes {
            budget.give_back(&self.tenant_id, self.bytes - bytes);
            self.bytes = bytes;
            return Ok(());
        }
        let limit = budget.tenant_limit;
        if bytes > limit {
            return Err(AdmissionError::TooLarge { bytes, limit });
        }
        let delta = bytes - self.bytes;
        let deadline = tokio::time::Instant::now() + budget.wait;
        // Bytes are taken without an `await` in between, so that dropping this future, when the
        // client goes away, never leaves any taken.
        loop {
            // Listen before looking, so that memory returned in between wakes this one.
            let freed = budget.freed.notified();
            let mut freed = std::pin::pin!(freed);
            freed.as_mut().enable();
            match budget.take(&self.tenant_id, delta) {
                Ok(()) => {
                    self.bytes = bytes;
                    return Ok(());
                }
                Err(e) => {
                    if tokio::time::timeout_at(deadline, freed).await.is_err() {
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Bytes reserved.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.give_back(&self.tenant_id, self.bytes);
    }
}

/// What decoding one request may use, and the memory reserved for it.
///
/// Decompressed bytes and expanded labels are limits the decoder enforces, so the memory reserved
/// for them is what the request may use at most. The memory of staged samples and of the batch is
/// an estimate the decoder does not enforce, so it is the first to be cut down when the request has
/// little room, and a request is never rejected for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeReservation {
    /// Limits the decoder enforces, so that the request cannot use more than was reserved for its
    /// decompressed bytes and expanded labels.
    limits: DecodeLimits,
    /// Decompressed bytes reserved for.
    decoded: usize,
    /// Bytes reserved for staged samples and the decoded batch, at most
    /// [`BATCH_BYTES_PER_DECODED_BYTE`] per decompressed byte.
    batch: usize,
    /// Memory reserved for decoding, on top of the body.
    bytes: usize,
    /// Times the request is decoded with this reservation, counting this one.
    decodes: usize,
}

impl DecodeReservation {
    /// Estimates what decoding `body` needs from the size its header declares, or, for zstd, from
    /// the size of the body and the content size its first frame declares, within the `room`
    /// bytes the request may still reserve: its tenant's share,
    /// [`RequestLimits::max_tenant_bytes`] capped at the request memory, less its body.
    ///
    /// What is speculative, the batch, the decompressed size of zstd, and the expanded labels, is
    /// cut down to fit `room`, so that a request is not rejected for an estimate. If decoding hits
    /// a limit that was cut down, [`widen`](Self::widen) grows it. The least labels are at most
    /// half of what is left after the decompressed bytes. Only a request whose body and declared
    /// decompressed size do not fit the share fails at once, with 413, and so does one whose
    /// declared size is over [`Rw2Config::max_decoded_bytes`]. A request whose labels outgrow
    /// what fits fails with 413 once [`widen`](Self::widen) cannot grow them, see [`exhausted`].
    ///
    /// A request reserves up front at most half of `room`, or its declared decompressed size and
    /// the least labels if those are more, so that it leaves room for the tenant's other requests
    /// and for widening whichever limit it hits.
    #[must_use]
    pub fn estimate(config: &Rw2Config, encoding: Compression, body: &[u8], room: usize) -> Self {
        let max = config.decode_limits();
        let (decoded, decoded_limit) = match decoded_len_hint(encoding, body) {
            // The declared size is exact, and the decoder checks it before it allocates.
            Some(len) if len <= max.max_decoded_bytes => (len, max.max_decoded_bytes),
            // The decoder rejects a size over its limit before it allocates.
            Some(_) => (0, max.max_decoded_bytes),
            // And it rejects a malformed or impossible Snappy header before it allocates.
            None if encoding == Compression::Snappy => (0, max.max_decoded_bytes),
            None => return Self::estimate_zstd(config, body, room),
        };
        let after = room.saturating_sub(decoded);
        let least = least_labels(&max, after);
        // The batch and the labels beyond the least are guesses: keep them within half of the
        // room, so that a large request does not claim the whole share before it knows it needs
        // it. Labels grow if decoding reaches them.
        let speculative = (room / 2).saturating_sub(decoded).max(least).min(after);
        let batch = decoded
            .saturating_mul(BATCH_BYTES_PER_DECODED_BYTE)
            .min(speculative - least);
        let labels = decoded
            .saturating_mul(LABEL_BYTES_PER_DECODED_BYTE)
            .max(MIN_LABEL_BYTES)
            .min(max.max_expanded_label_bytes)
            .min(speculative - batch);
        Self::new(DecodeLimits::new(decoded_limit, labels), decoded, batch, 1)
    }

    fn estimate_zstd(config: &Rw2Config, body: &[u8], room: usize) -> Self {
        let max = config.decode_limits();
        let expanded = body.len().saturating_mul(ZSTD_EXPANSION);
        // A content size the first frame declares is what it decompresses to at least. The
        // window is not added: the decoder checks the bytes a frame has produced against the
        // limit, whatever its window. Headers that the decoder rejects declare nothing here.
        let floor = match zstd_content_len_hint(body, config.max_zstd_window_bytes()) {
            // The decoder rejects a size over its limit before it allocates.
            Some(content) if content > max.max_decoded_bytes => {
                let labels = least_labels(&max, room);
                return Self::new(DecodeLimits::new(max.max_decoded_bytes, labels), 0, 0, 1);
            }
            Some(content) => content,
            None => 0,
        };
        // As for Snappy, the declared size is honored whatever the room: a request whose body
        // and declared size do not fit its tenant's share fails with 413 when it reserves them.
        // Only the guesses, the expansion and the batch, are kept within half of the room.
        let labels = least_labels(&max, room.saturating_sub(floor));
        let decoded = expanded
            .min(room / 2 / (1 + BATCH_BYTES_PER_DECODED_BYTE))
            .max(floor)
            .min(max.max_decoded_bytes);
        let batch = decoded
            .saturating_mul(BATCH_BYTES_PER_DECODED_BYTE)
            .min((room / 2).saturating_sub(decoded));
        Self::new(DecodeLimits::new(decoded, labels), decoded, batch, 1)
    }

    /// Limits the decoder enforces, to pass to
    /// [`Rw2Decoder::decode_http_with_limits`](crate::Rw2Decoder::decode_http_with_limits).
    #[must_use]
    pub fn limits(&self) -> DecodeLimits {
        self.limits
    }

    /// Memory to reserve for decoding, on top of the body.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    fn new(limits: DecodeLimits, decoded: usize, batch: usize, decodes: usize) -> Self {
        let bytes = decoded
            .saturating_add(batch)
            .saturating_add(limits.max_expanded_label_bytes);
        Self {
            limits,
            decoded,
            batch,
            bytes,
            decodes,
        }
    }

    /// Returns a larger reservation if decoding failed with `error` only because it hit a limit
    /// of this reservation that is tighter than `config`, and the request has been decoded fewer
    /// than [`MAX_DECODES`] times. The limit that was hit grows [`WIDEN_FACTOR`] times, up to
    /// `config` and to what fits into `room` bytes. Growing the decompressed bytes may give back
    /// labels down to the least, because decoding did not reach them, and growing either may cut
    /// down the batch. Returns `None` if it cannot grow; callers pass `error` through [`exhausted`].
    #[must_use]
    pub fn widen(&self, config: &Rw2Config, error: &IngestError, room: usize) -> Option<Self> {
        let IngestError::DecodeLimitExceeded { kind, .. } = error else {
            return None;
        };
        if self.decodes >= MAX_DECODES {
            return None;
        }
        let max = config.decode_limits();
        let mut limits = self.limits;
        let mut decoded = self.decoded;
        let batch;
        let grow = |current: usize, max: usize| current.saturating_mul(WIDEN_FACTOR).min(max);
        if *kind == DecodeLimit::DecodedBytes && limits.max_decoded_bytes < max.max_decoded_bytes {
            // Decoding stopped while decompressing, before it expanded any labels, so the labels
            // reserved so far are a guess: give decompressed bytes all the room down to the least
            // labels, then the batch, and keep the labels that are left.
            let least = least_labels(&max, room).min(limits.max_expanded_label_bytes);
            let fits = room.saturating_sub(least);
            // Grow from at least one byte, so that a limit of zero grows too.
            let grown = grow(decoded.max(1), max.max_decoded_bytes).min(fits);
            // Like `estimate`, the batch is a guess the decoder does not enforce: keep the
            // decompressed bytes and it within half of the room, so that widening does not take
            // the tenant's whole share from its other requests.
            let grown_batch = grown
                .saturating_mul(BATCH_BYTES_PER_DECODED_BYTE)
                .min((room / 2).saturating_sub(grown))
                .min(fits - grown);
            let labels = limits
                .max_expanded_label_bytes
                .min(room.saturating_sub(grown.saturating_add(grown_batch)));
            if grown <= limits.max_decoded_bytes {
                return None;
            }
            decoded = grown;
            batch = grown_batch;
            limits.max_decoded_bytes = grown;
            limits.max_expanded_label_bytes = labels;
        } else if *kind == DecodeLimit::ExpandedLabelBytes
            && limits.max_expanded_label_bytes < max.max_expanded_label_bytes
        {
            // Labels are a limit the decoder enforces, so they may take the room of the batch.
            let fits = room.saturating_sub(decoded);
            // Grow from at least one byte, so that a limit of zero grows too.
            let labels = grow(
                limits.max_expanded_label_bytes.max(1),
                max.max_expanded_label_bytes,
            )
            .min(fits);
            if labels <= limits.max_expanded_label_bytes {
                return None;
            }
            batch = self
                .batch
                .min((room / 2).saturating_sub(decoded).saturating_sub(labels))
                .min(fits - labels);
            limits.max_expanded_label_bytes = labels;
        } else {
            return None;
        }
        Some(Self::new(limits, decoded, batch, self.decodes + 1))
    }
}

/// Returns the least expanded label bytes that a request reserves within `room`: at most half of
/// it, so that the rest is left for decompressed bytes.
fn least_labels(max: &DecodeLimits, room: usize) -> usize {
    MIN_LABEL_BYTES
        .min(max.max_expanded_label_bytes)
        .min(room / 2)
}

/// Returns the error that a request fails with once [`DecodeReservation::widen`] cannot grow its
/// reservation. The decoder reports a limit tighter than the config as
/// [`DecodeLimitExceeded`](IngestError::DecodeLimitExceeded), a retryable 429, but `widen` grew it
/// as far as the tenant's share and [`MAX_DECODES`] allow, so retrying cannot help: return the
/// [`PayloadTooLarge`](IngestError::PayloadTooLarge) with the limit it reached, 413.
#[must_use]
pub fn exhausted(error: IngestError) -> IngestError {
    match error {
        IngestError::DecodeLimitExceeded { limit, .. } => IngestError::PayloadTooLarge { limit },
        error => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The error of the decoder hitting `kind` of a reservation at `limit`, below the config.
    fn hit(kind: DecodeLimit, limit: usize) -> IngestError {
        IngestError::DecodeLimitExceeded { kind, limit }
    }

    fn budget(capacity: usize, tenant_limit: usize) -> Arc<RequestBudget> {
        let mut limits = RequestLimits {
            max_bytes: capacity,
            max_tenant_bytes: tenant_limit,
            decode_slots: 1,
            // Tests run on Tokio's paused clock, so this is never reached by accident on a slow
            // host.
            queue_timeout: Duration::from_secs(1),
        };
        // Leave the whole budget to requests.
        limits.max_bytes += limits.pooled_decoder_bytes();
        Arc::new(RequestBudget::new(&limits))
    }

    #[tokio::test(start_paused = true)]
    async fn reservations_share_the_budget_and_return_it_on_drop() {
        let budget = budget(1 << 20, 1 << 20);
        let mut a = budget.reservation("a");
        a.resize(600 << 10).await.unwrap();
        let mut b = budget.reservation("b");
        assert!(matches!(
            b.resize(600 << 10).await,
            Err(AdmissionError::MemoryFull { .. })
        ));
        assert_eq!(b.bytes(), 0);
        assert_eq!(budget.tenant_bytes("b"), 0);

        // Shrinking frees memory without waiting.
        a.resize(100 << 10).await.unwrap();
        b.resize(600 << 10).await.unwrap();
        drop(a);
        assert_eq!(budget.tenant_bytes("a"), 0);
        let mut c = budget.reservation("c");
        c.resize(400 << 10).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn one_tenant_holds_at_most_its_share() {
        let budget = budget(1 << 20, 512 << 10);
        let mut a1 = budget.reservation("a");
        a1.resize(400 << 10).await.unwrap();
        let mut a2 = budget.reservation("a");
        assert!(matches!(
            a2.resize(200 << 10).await,
            Err(AdmissionError::TenantMemoryFull { .. })
        ));
        // Other tenants still get the rest.
        let mut b = budget.reservation("b");
        b.resize(500 << 10).await.unwrap();
        // A request larger than one tenant's share can never be admitted.
        let mut big = budget.reservation("c");
        assert!(matches!(
            big.resize(600 << 10).await,
            Err(AdmissionError::TooLarge { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_the_tenants_share_until_the_queue_timeout() {
        let budget = budget(1 << 20, 512 << 10);
        let mut a1 = budget.reservation("a");
        a1.resize(400 << 10).await.unwrap();

        // The tenant's share is taken, though the budget is not: wait for the tenant.
        let waiter = tokio::spawn({
            let budget = Arc::clone(&budget);
            async move {
                let mut a2 = budget.reservation("a");
                a2.resize(200 << 10).await.map(|()| a2)
            }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !waiter.is_finished(),
            "a request over its tenant's share waits"
        );
        // Shrinking returns enough of the share.
        a1.resize(300 << 10).await.unwrap();
        let a2 = waiter
            .await
            .unwrap()
            .expect("admitted once the tenant has room");
        assert_eq!(a2.bytes(), 200 << 10);
        assert_eq!(budget.tenant_bytes("a"), 500 << 10);

        // Without room, it fails after the queue timeout, not at once.
        let started = tokio::time::Instant::now();
        let mut a3 = budget.reservation("a");
        assert!(matches!(
            a3.resize(100 << 10).await,
            Err(AdmissionError::TenantMemoryFull { .. })
        ));
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert_eq!(a3.bytes(), 0);
        assert_eq!(budget.tenant_bytes("a"), 500 << 10);
        assert_eq!(budget.reserved_bytes(), 500 << 10);
    }

    #[tokio::test(start_paused = true)]
    async fn reservations_count_exact_bytes() {
        let budget = budget(1 << 20, 512 << 10);
        let mut held = Vec::new();
        for _ in 0..512 {
            let mut a = budget.reservation("a");
            a.resize(1).await.unwrap();
            held.push(a);
        }
        assert_eq!(budget.tenant_bytes("a"), 512);
        assert_eq!(budget.reserved_bytes(), 512);
        let mut c = budget.reservation("c");
        c.resize(1025).await.unwrap();
        c.resize(1024).await.unwrap();
        assert_eq!(budget.tenant_bytes("c"), 1024);
        drop((held, c));
        assert_eq!(budget.tenant_bytes("a"), 0);
        assert_eq!(budget.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_large_waiter_does_not_hold_up_smaller_requests() {
        let budget = budget(1 << 20, 1 << 20);
        let mut a = budget.reservation("a");
        a.resize(600 << 10).await.unwrap();
        // A request that needs more than is free waits.
        let waiter = tokio::spawn({
            let budget = Arc::clone(&budget);
            async move {
                let mut big = budget.reservation("big");
                big.resize(800 << 10).await.map(|()| big)
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!waiter.is_finished());
        // Requests of other tenants that fit what is free still get it at once.
        let mut small = budget.reservation("small");
        let started = tokio::time::Instant::now();
        small.resize(100 << 10).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        drop((a, small));
        let big = waiter
            .await
            .unwrap()
            .expect("admitted once memory is freed");
        assert_eq!(big.bytes(), 800 << 10);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_memory_ends_when_it_is_freed() {
        let budget = budget(1 << 20, 1 << 20);
        let mut a = budget.reservation("a");
        a.resize(1 << 20).await.unwrap();
        let waiter = {
            let budget = Arc::clone(&budget);
            tokio::spawn(async move {
                let mut b = budget.reservation("b");
                b.resize(1 << 20).await.map(|()| b.bytes())
            })
        };
        tokio::task::yield_now().await;
        drop(a);
        assert_eq!(waiter.await.unwrap().unwrap(), 1 << 20);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_a_wait_leaves_nothing_reserved() {
        let budget = budget(1 << 20, 1 << 20);
        let mut a = budget.reservation("a");
        a.resize(1 << 20).await.unwrap();
        let mut b = budget.reservation("b");
        // The client goes away while the request waits for memory.
        assert!(
            tokio::time::timeout(Duration::from_millis(1), b.resize(1 << 20))
                .await
                .is_err()
        );
        assert_eq!(budget.tenant_bytes("b"), 0);
        drop(a);
        assert_eq!(budget.reserved_bytes(), 0);
        b.resize(1 << 20).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn decode_slots_time_out() {
        let budget = budget(1 << 20, 1 << 20);
        let slot = budget.decode_slot().await.unwrap();
        assert!(matches!(
            budget.decode_slot().await,
            Err(AdmissionError::DecodersBusy)
        ));
        drop(slot);
        let _slot = budget.decode_slot().await.unwrap();
    }

    #[test]
    fn decode_estimates_follow_the_declared_size() {
        let config = Rw2Config::default();
        let max = config.decode_limits();
        let raw = vec![7u8; 100 << 10];
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let estimate =
            DecodeReservation::estimate(&config, Compression::Snappy, &snappy, usize::MAX);
        assert_eq!(estimate.limits.max_decoded_bytes, max.max_decoded_bytes);
        assert_eq!(estimate.limits.max_expanded_label_bytes, 16 * raw.len());
        assert_eq!(estimate.bytes, 5 * raw.len() + 16 * raw.len());

        // Small requests reserve room for long labels, and none reserve more than the config.
        let tiny = DecodeReservation::estimate(&config, Compression::Snappy, &[1, 0], usize::MAX);
        assert_eq!(tiny.limits.max_expanded_label_bytes, MIN_LABEL_BYTES);
        let forged =
            DecodeReservation::estimate(&config, Compression::Snappy, &[0xff; 5], usize::MAX);
        assert_eq!(forged.bytes, MIN_LABEL_BYTES);

        let zstd = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], usize::MAX);
        assert_eq!(zstd.limits.max_decoded_bytes, 16_000);
        let huge =
            DecodeReservation::estimate(&config, Compression::Zstd, &vec![0; 4 << 20], usize::MAX);
        assert_eq!(huge.limits.max_decoded_bytes, max.max_decoded_bytes);
    }

    #[test]
    fn widening_raises_only_the_limit_that_was_hit() {
        let config = Rw2Config::default();
        let max = config.decode_limits();
        let room = usize::MAX;
        let zstd = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], usize::MAX);

        let wide = zstd
            .widen(&config, &hit(DecodeLimit::DecodedBytes, 16_000), room)
            .unwrap();
        assert_eq!(wide.limits.max_decoded_bytes, 64_000);
        assert_eq!(
            wide.limits.max_expanded_label_bytes,
            zstd.limits.max_expanded_label_bytes
        );
        assert_eq!(wide.bytes, 5 * 64_000 + MIN_LABEL_BYTES);

        let wider = wide
            .widen(
                &config,
                &hit(DecodeLimit::ExpandedLabelBytes, MIN_LABEL_BYTES),
                room,
            )
            .unwrap();
        assert_eq!(wider.limits.max_expanded_label_bytes, 4 * MIN_LABEL_BYTES);
        assert_eq!(wider.limits.max_decoded_bytes, 64_000);
        let busy = IngestError::Unavailable("busy".into());
        assert!(zstd.widen(&config, &busy, room).is_none());

        // Limits stop at the config and at the room the tenant has.
        let mut at_max = wider;
        while let Some(next) = at_max.widen(
            &config,
            &hit(
                DecodeLimit::ExpandedLabelBytes,
                at_max.limits.max_expanded_label_bytes,
            ),
            room,
        ) {
            at_max = next;
        }
        assert_eq!(
            at_max.limits.max_expanded_label_bytes,
            max.max_expanded_label_bytes
        );
        let capped = wide
            .widen(
                &config,
                &hit(DecodeLimit::ExpandedLabelBytes, MIN_LABEL_BYTES),
                5 * 64_000 + 2 * MIN_LABEL_BYTES,
            )
            .unwrap();
        // Labels the decoder reached take the room of the batch.
        assert_eq!(
            capped.limits.max_expanded_label_bytes,
            4 * 64_000 + 2 * MIN_LABEL_BYTES
        );
        assert_eq!(capped.bytes, 5 * 64_000 + 2 * MIN_LABEL_BYTES);
        assert!(
            capped
                .widen(
                    &config,
                    &hit(
                        DecodeLimit::ExpandedLabelBytes,
                        capped.limits.max_expanded_label_bytes
                    ),
                    capped.bytes
                )
                .is_none()
        );
    }

    #[test]
    fn decode_estimates_fit_the_room_left() {
        let config = Rw2Config::default();
        // The share of one tenant with the default 1 GiB of memory.
        let share = 128 << 20;

        // Any zstd body of up to the compressed limit can be decoded within the share.
        for len in [400 << 10, 1 << 20, 8 << 20] {
            let body = vec![0; len];
            let room = share - len;
            let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &body, room);
            assert!(estimate.bytes <= room, "{len}: {} > {room}", estimate.bytes);
            assert!(estimate.limits.max_decoded_bytes > 0, "{len}");
            assert!(
                estimate.limits.max_expanded_label_bytes >= MIN_LABEL_BYTES,
                "{len}"
            );
        }

        // A Snappy body that declares 7 MiB reserves that, and labels only for the rest.
        let raw = vec![7u8; 7 << 20];
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let room = share - snappy.len();
        let estimate = DecodeReservation::estimate(&config, Compression::Snappy, &snappy, room);
        assert_eq!(estimate.decoded, raw.len());
        assert!(estimate.bytes <= room, "{} > {room}", estimate.bytes);

        // A forged header that declares more than the body can expand to reserves nothing for it.
        let forged = [0x80, 0x80, 0x80, 0x03];
        let estimate = DecodeReservation::estimate(&config, Compression::Snappy, &forged, room);
        assert_eq!(estimate.bytes, MIN_LABEL_BYTES);
    }

    #[test]
    fn zstd_estimates_leave_room_to_widen_either_limit() {
        let config = Rw2Config::default();
        let max = config.decode_limits();
        // The share of one tenant with the default 1 GiB of memory.
        let share = 128 << 20;

        for len in [400 << 10, 2 << 20, 8 << 20] {
            let room = share - len;
            let estimate =
                DecodeReservation::estimate(&config, Compression::Zstd, &vec![0; len], room);
            // Half of the room is left for the tenant's other requests and for widening.
            assert!(estimate.bytes <= room / 2 + MIN_LABEL_BYTES, "{len}");
            assert_eq!(estimate.limits.max_expanded_label_bytes, MIN_LABEL_BYTES);

            // Decompressing to more than estimated takes the room up to the least labels.
            let mut wide = estimate;
            while let Some(next) = wide.widen(
                &config,
                &hit(DecodeLimit::DecodedBytes, wide.limits.max_decoded_bytes),
                room,
            ) {
                assert!(next.bytes <= room, "{len}");
                wide = next;
            }
            assert!(
                wide.limits.max_decoded_bytes > estimate.limits.max_decoded_bytes,
                "{len}: decompressed bytes did not grow"
            );
            assert!(
                wide.limits.max_decoded_bytes
                    >= max.max_decoded_bytes.min((room - MIN_LABEL_BYTES) / 5 - 1),
                "{len}: {}",
                wide.limits.max_decoded_bytes
            );

            // Expanding to more labels than estimated grows the labels.
            let wider = estimate
                .widen(
                    &config,
                    &hit(DecodeLimit::ExpandedLabelBytes, MIN_LABEL_BYTES),
                    room,
                )
                .unwrap_or_else(|| panic!("{len}: labels did not grow"));
            assert_eq!(wider.limits.max_expanded_label_bytes, 4 * MIN_LABEL_BYTES);
            assert!(wider.bytes <= room, "{len}");
        }

        // Growing decompressed bytes gives back labels that decoding did not reach. The room is
        // small enough that the labels have to shrink even with the batch kept within half of it.
        let room = 24 << 20;
        let labels = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], room)
            .widen(
                &config,
                &hit(DecodeLimit::ExpandedLabelBytes, MIN_LABEL_BYTES),
                room,
            )
            .unwrap()
            .widen(
                &config,
                &hit(DecodeLimit::ExpandedLabelBytes, 4 * MIN_LABEL_BYTES),
                room,
            )
            .unwrap();
        assert_eq!(labels.limits.max_expanded_label_bytes, 16 * MIN_LABEL_BYTES);
        let mut wide = labels;
        while let Some(next) = wide.widen(
            &config,
            &hit(DecodeLimit::DecodedBytes, wide.limits.max_decoded_bytes),
            room,
        ) {
            wide = next;
        }
        assert!(wide.bytes <= room);
        assert!(wide.limits.max_decoded_bytes > (room - 16 * MIN_LABEL_BYTES) / 5);
        assert!(wide.limits.max_expanded_label_bytes >= MIN_LABEL_BYTES);
        assert!(wide.limits.max_expanded_label_bytes < 16 * MIN_LABEL_BYTES);
    }

    #[test]
    fn widening_keeps_the_batch_within_half_of_the_room() {
        let config = Rw2Config::default();
        let room = 128 << 20;
        // A zstd body without a content size that decompresses to far more than its estimate.
        let body = vec![0; 406 << 10];
        let mut wide = DecodeReservation::estimate(&config, Compression::Zstd, &body, room);
        assert!(wide.decoded + wide.batch <= room / 2);
        while let Some(next) = wide.widen(
            &config,
            &hit(DecodeLimit::DecodedBytes, wide.limits.max_decoded_bytes),
            room,
        ) {
            wide = next;
            // The decompressed bytes may take more than half, as the decoder enforces them, but
            // the batch, which it does not, only what is left of half of the room.
            assert!(
                wide.batch <= (room / 2).saturating_sub(wide.decoded),
                "batch {} with {} decompressed bytes",
                wide.batch,
                wide.decoded
            );
            assert!(wide.bytes <= room);
        }
        assert!(wide.bytes < room, "widening took the whole share");

        // Growing labels does not let the batch past what they leave of half of the room either.
        let mut labels = DecodeReservation::estimate(&config, Compression::Zstd, &body, room);
        let mut steps = 0;
        while let Some(next) = labels.widen(
            &config,
            &hit(
                DecodeLimit::ExpandedLabelBytes,
                labels.limits.max_expanded_label_bytes,
            ),
            room,
        ) {
            labels = next;
            steps += 1;
            assert!(
                labels.batch
                    <= (room / 2)
                        .saturating_sub(labels.decoded)
                        .saturating_sub(labels.limits.max_expanded_label_bytes),
                "batch {} with {} bytes of labels",
                labels.batch,
                labels.limits.max_expanded_label_bytes
            );
        }
        assert!(steps > 1);
        assert!(labels.limits.max_expanded_label_bytes > room / 2 - labels.decoded);
        assert_eq!(labels.batch, 0);
    }

    #[test]
    fn zstd_limits_grow_from_almost_no_room() {
        let config = Rw2Config::default();
        // Less room than the least labels still decodes small requests.
        let room = 512 << 10;
        let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], room);
        assert_eq!(estimate.limits.max_decoded_bytes, 16_000);
        assert_eq!(estimate.limits.max_expanded_label_bytes, room / 2);

        // And a limit of zero grows.
        let room = 9;
        let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], room);
        assert_eq!(estimate.limits.max_decoded_bytes, 0);
        let wide = estimate
            .widen(&config, &hit(DecodeLimit::DecodedBytes, 0), room)
            .unwrap();
        assert!(wide.limits.max_decoded_bytes > 0);
        assert!(wide.bytes <= room);
    }

    #[test]
    fn the_limit_the_decoder_names_grows() {
        let config = Rw2Config::default();
        let room = usize::MAX;
        // Decompressed bytes start at 64 KiB and labels at `MIN_LABEL_BYTES`, so widening the
        // former twice makes them equal.
        let mut decode =
            DecodeReservation::estimate(&config, Compression::Zstd, &[0; 4 << 10], room);
        assert_eq!(decode.limits.max_expanded_label_bytes, MIN_LABEL_BYTES);
        for _ in 0..2 {
            let limit = decode.limits.max_decoded_bytes;
            decode = decode
                .widen(&config, &hit(DecodeLimit::DecodedBytes, limit), room)
                .unwrap();
        }
        assert_eq!(decode.limits.max_decoded_bytes, MIN_LABEL_BYTES);
        // A hit of the labels grows the labels, not the decompressed bytes.
        let wider = decode
            .widen(
                &config,
                &hit(DecodeLimit::ExpandedLabelBytes, MIN_LABEL_BYTES),
                room,
            )
            .unwrap();
        assert_eq!(wider.limits.max_expanded_label_bytes, 4 * MIN_LABEL_BYTES);
        assert_eq!(wider.limits.max_decoded_bytes, MIN_LABEL_BYTES);
        // And a hit of the decompressed bytes grows those.
        let wider = decode
            .widen(
                &config,
                &hit(DecodeLimit::DecodedBytes, MIN_LABEL_BYTES),
                room,
            )
            .unwrap();
        assert_eq!(wider.limits.max_decoded_bytes, 4 * MIN_LABEL_BYTES);
    }

    #[test]
    fn configured_limits_are_not_widened_and_exhausted_ones_return_413() {
        let config = Rw2Config::default();
        let zstd = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], usize::MAX);
        // The decoder returns `PayloadTooLarge` only for a limit of the config, which no
        // reservation can raise.
        let configured = IngestError::PayloadTooLarge { limit: 16_000 };
        assert!(zstd.widen(&config, &configured, usize::MAX).is_none());
        assert_eq!(exhausted(configured).http_status_code(), 413);

        let tightened = hit(DecodeLimit::ExpandedLabelBytes, MIN_LABEL_BYTES);
        assert_eq!(tightened.http_status_code(), 429);
        assert!(matches!(
            exhausted(tightened),
            IngestError::PayloadTooLarge {
                limit: MIN_LABEL_BYTES
            }
        ));
        assert!(matches!(
            exhausted(IngestError::Unavailable("busy".into())),
            IngestError::Unavailable(_)
        ));
    }

    #[test]
    fn large_snappy_requests_fit_the_tenant_share() {
        let config = Rw2Config::default();
        let max = config.decode_limits();
        // The share of one tenant with the default 1 GiB of memory.
        let share = 128 << 20;
        // Close to the most a Snappy request may declare, five times the share with its batch.
        let raw: Vec<u8> = (0..max.max_decoded_bytes - (1 << 20))
            .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[3])
            .collect();
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let room = share - snappy.len();
        let estimate = DecodeReservation::estimate(&config, Compression::Snappy, &snappy, room);
        assert_eq!(estimate.decoded, raw.len());
        assert_eq!(estimate.limits.max_decoded_bytes, max.max_decoded_bytes);
        assert!(estimate.bytes <= room, "{} > {room}", estimate.bytes);
        assert!(estimate.limits.max_expanded_label_bytes >= MIN_LABEL_BYTES);
        // The batch is what gives way.
        assert!(estimate.batch < raw.len() * BATCH_BYTES_PER_DECODED_BYTE);
    }

    #[test]
    fn snappy_estimates_leave_room_for_other_requests() {
        let config = Rw2Config::default();
        // The share of one tenant with the default 1 GiB of memory.
        let share = 128 << 20;
        // 8 MiB that do not compress, so the body is as large as what it declares.
        let raw: Vec<u8> = (0..8u32 << 20)
            .map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes()[3])
            .collect();
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let room = share - snappy.len();
        let estimate = DecodeReservation::estimate(&config, Compression::Snappy, &snappy, room);
        assert_eq!(estimate.decoded, raw.len());
        // At most half of the room, so that while another such request of the tenant holds its
        // body, this one still gets its reservation, instead of both waiting for each other.
        assert!(
            estimate.bytes <= room / 2,
            "{} > {}",
            estimate.bytes,
            room / 2
        );
        assert!(2 * snappy.len() + estimate.bytes <= share);
        assert!(estimate.limits.max_expanded_label_bytes >= MIN_LABEL_BYTES);

        // Labels that outgrow the estimate take the rest of the room.
        let wider = estimate
            .widen(
                &config,
                &hit(
                    DecodeLimit::ExpandedLabelBytes,
                    estimate.limits.max_expanded_label_bytes,
                ),
                room,
            )
            .unwrap();
        assert!(wider.limits.max_expanded_label_bytes > estimate.limits.max_expanded_label_bytes);
        assert!(wider.bytes <= room);
    }

    #[test]
    fn a_label_limit_of_zero_grows() {
        let config = Rw2Config::default();
        let raw = vec![7u8; 100 << 10];
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        // One byte of room beyond the declared size leaves none for labels.
        let room = raw.len() + 1;
        let estimate = DecodeReservation::estimate(&config, Compression::Snappy, &snappy, room);
        assert_eq!(estimate.limits.max_expanded_label_bytes, 0);
        let wide = estimate
            .widen(&config, &hit(DecodeLimit::ExpandedLabelBytes, 0), room)
            .unwrap();
        assert_eq!(wide.limits.max_expanded_label_bytes, 1);
        assert!(wide.bytes <= room);
    }

    #[test]
    fn zstd_estimates_cover_the_content_size_of_the_first_frame() {
        let config = Rw2Config::default();
        // A small body whose first frame declares an 8 MiB window and no content size reserves
        // for its size alone: a frame smaller than its window decodes within its content.
        let mut body = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x68, // Window_Descriptor: 8 MiB
        ];
        body.resize(1000, 0);
        let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &body, usize::MAX);
        assert_eq!(estimate.limits.max_decoded_bytes, 16_000);

        // A declared content size beyond the usual expansion is reserved at once.
        let mut declared = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0xe0, // FHD: Single_Segment=1, 8-byte FCS
        ];
        declared.extend_from_slice(&(2u64 << 20).to_le_bytes());
        declared.resize(1000, 0);
        let estimate =
            DecodeReservation::estimate(&config, Compression::Zstd, &declared, usize::MAX);
        assert_eq!(estimate.limits.max_decoded_bytes, 2 << 20);

        // A declared content size is honored whatever the room, as for Snappy, and the least
        // labels come from what is left after it.
        let declaring = |content: u64| {
            let mut body = vec![
                0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
                0xc0, // FHD: Single_Segment=0, 8-byte FCS
                0x50, // Window_Descriptor: 1 MiB
            ];
            body.extend_from_slice(&content.to_le_bytes());
            body.resize(4096, 0);
            body
        };
        // More than a tenth of the default share decodes the first time.
        let room = 128 << 20;
        let estimate =
            DecodeReservation::estimate(&config, Compression::Zstd, &declaring(20 << 20), room);
        assert_eq!(estimate.limits.max_decoded_bytes, 20 << 20);
        assert!(estimate.bytes <= room);
        // More than half of the room, but less than all of it, fits with its labels.
        let room = 90 << 10;
        let estimate =
            DecodeReservation::estimate(&config, Compression::Zstd, &declaring(50 << 10), room);
        assert_eq!(estimate.limits.max_decoded_bytes, 50 << 10);
        assert_eq!(estimate.limits.max_expanded_label_bytes, 20 << 10);
        assert_eq!(estimate.batch, 0);
        assert!(estimate.bytes <= room);
        // More than the room reserves more than the room, which fails with 413 at once.
        let estimate =
            DecodeReservation::estimate(&config, Compression::Zstd, &declaring(100 << 10), room);
        assert_eq!(estimate.limits.max_decoded_bytes, 100 << 10);
        assert!(estimate.bytes > room);

        // A declared content size over the limit is rejected at once, not widened. The frame is
        // not single-segment, whose window would be its content size, over the window limit.
        let mut over = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0xc0, // FHD: Single_Segment=0, 8-byte FCS
            0x50, // Window_Descriptor: 1 MiB
        ];
        over.extend_from_slice(&(64u64 << 20).to_le_bytes());
        // Enough bytes for 64 MiB of blocks, or the decoder rejects the header as malformed.
        over.resize(4096, 0);
        let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &over, usize::MAX);
        assert_eq!(estimate.decoded, 0);
        assert_eq!(estimate.bytes, MIN_LABEL_BYTES);
        let max = config.decode_limits().max_decoded_bytes;
        assert_eq!(estimate.limits.max_decoded_bytes, max);
        let too_large = IngestError::PayloadTooLarge { limit: max };
        assert!(estimate.widen(&config, &too_large, usize::MAX).is_none());
    }

    #[test]
    fn a_request_is_decoded_at_most_max_decodes_times() {
        let config = Rw2Config::default();
        let mut decode =
            DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], usize::MAX);
        let mut decodes = 1;
        // Alternate the two limits, so that neither reaches the config before the cap.
        loop {
            let error = if decodes % 2 == 0 {
                hit(
                    DecodeLimit::ExpandedLabelBytes,
                    decode.limits.max_expanded_label_bytes,
                )
            } else {
                hit(DecodeLimit::DecodedBytes, decode.limits.max_decoded_bytes)
            };
            let Some(next) = decode.widen(&config, &error, usize::MAX) else {
                break;
            };
            decode = next;
            decodes += 1;
        }
        assert_eq!(decodes, MAX_DECODES);
    }
}
