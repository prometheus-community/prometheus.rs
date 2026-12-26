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
//! A request first reserves its compressed size, before its body is read, and then the memory that
//! decoding it is expected to use, before it is decoded. Both come out of one byte budget,
//! [`IngesterConfig::max_request_bytes`], of which one tenant may hold at most
//! [`IngesterConfig::max_tenant_request_bytes`]. A request that cannot get its bytes or a decode
//! slot within [`IngesterConfig::queue_timeout`] is rejected with 429, so that a burst or a few
//! slow clients make other requests fail fast instead of piling up.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use prometheus_ingest::{Compression, DecodeLimits, Rw2Config, decoded_len_hint};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{Error, IngesterConfig, Result};

/// Memory an idle pooled decoder keeps between requests, rounded up. Decoders trim their scratch
/// buffers after each request to about 1 MiB of decompressed bytes, a zstd window of at most
/// 1 MiB, and a few hundred KiB of symbols, series spans, and samples.
pub(crate) const DECODER_RETAINED_BYTES: usize = 4 << 20;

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
/// the request again, so a request is decoded at most four times before it reaches the default
/// [`Rw2Config::max_expanded_label_bytes`] from [`MIN_LABEL_BYTES`].
const WIDEN_FACTOR: usize = 4;

/// The memory budget and decode slots of write requests. Shared by all requests of an
/// [`Ingester`](crate::Ingester).
#[derive(Debug)]
pub(crate) struct RequestBudget {
    /// Free memory of requests, in KiB, because a permit acquisition counts at most `u32::MAX`.
    kib: Arc<Semaphore>,
    /// Bytes requests can reserve in total.
    capacity: usize,
    /// Bytes one tenant can reserve, in whole KiB.
    tenant_limit: usize,
    /// Bytes each tenant has reserved, each reservation rounded up to whole KiB like the permits it
    /// holds, so that many small reservations cannot take more of `kib` than of the tenant's
    /// limit. Tenants without reservations are removed.
    tenants: Mutex<HashMap<String, usize>>,
    /// Slots of requests being decoded and committed.
    decodes: Arc<Semaphore>,
    /// Longest wait for memory or a decode slot.
    wait: Duration,
}

impl RequestBudget {
    /// Creates the budget of `config`, minus the memory of the decoders it pools, in whole KiB.
    pub(crate) fn new(config: &IngesterConfig) -> Self {
        // Whole KiB, like the permits, so that a reservation of the whole tenant limit, rounded up
        // to whole KiB, fits.
        let capacity = config
            .max_request_bytes
            .saturating_sub(config.pooled_decoder_bytes())
            / 1024
            * 1024;
        Self {
            kib: Arc::new(Semaphore::new(capacity / 1024)),
            capacity,
            tenant_limit: config.max_tenant_request_bytes.min(capacity) / 1024 * 1024,
            tenants: Mutex::default(),
            decodes: Arc::new(Semaphore::new(config.max_concurrent_decodes)),
            wait: config.queue_timeout,
        }
    }

    /// Returns an empty reservation of `tenant_id`, to grow with [`Reservation::resize`].
    pub(crate) fn reservation(self: &Arc<Self>, tenant_id: &str) -> Reservation {
        Reservation {
            budget: Arc::clone(self),
            tenant_id: tenant_id.to_owned(),
            bytes: 0,
            permit: None,
        }
    }

    /// Waits up to [`IngesterConfig::queue_timeout`] for a slot to decode and commit a request.
    pub(crate) async fn decode_slot(&self) -> Result<OwnedSemaphorePermit> {
        match tokio::time::timeout(self.wait, Arc::clone(&self.decodes).acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) | Err(_) => Err(Error::DecodersBusy),
        }
    }

    /// Bytes one tenant can reserve.
    pub(crate) fn tenant_limit(&self) -> usize {
        self.tenant_limit
    }

    /// Bytes reserved by all requests, rounded up to whole KiB per request.
    pub(crate) fn reserved_bytes(&self) -> usize {
        (self.capacity / 1024 - self.kib.available_permits()) * 1024
    }

    /// Bytes reserved by all requests of `tenant_id`, rounded up to whole KiB per request.
    #[cfg(test)]
    fn tenant_bytes(&self, tenant_id: &str) -> usize {
        self.lock_tenants().get(tenant_id).copied().unwrap_or(0)
    }

    fn lock_tenants(&self) -> std::sync::MutexGuard<'_, HashMap<String, usize>> {
        self.tenants.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fails if `delta` more bytes would take the reservations of `tenant_id` past its limit.
    fn check_tenant_bytes(&self, tenant_id: &str, delta: usize) -> Result<()> {
        let used = self.lock_tenants().get(tenant_id).copied().unwrap_or(0);
        self.tenant_room(tenant_id, used, delta)
    }

    /// Adds `delta` bytes to the reservations of `tenant_id`, unless that takes it past its limit.
    fn add_tenant_bytes(&self, tenant_id: &str, delta: usize) -> Result<()> {
        let mut tenants = self.lock_tenants();
        let used = tenants.get(tenant_id).copied().unwrap_or(0);
        self.tenant_room(tenant_id, used, delta)?;
        tenants.insert(tenant_id.to_owned(), used + delta);
        Ok(())
    }

    fn tenant_room(&self, tenant_id: &str, used: usize, delta: usize) -> Result<()> {
        if used.saturating_add(delta) > self.tenant_limit {
            return Err(Error::TenantRequestMemoryFull {
                tenant_id: tenant_id.to_owned(),
                limit: self.tenant_limit,
            });
        }
        Ok(())
    }

    fn sub_tenant_bytes(&self, tenant_id: &str, delta: usize) {
        if delta == 0 {
            return;
        }
        let mut tenants = self.lock_tenants();
        if let Some(used) = tenants.get_mut(tenant_id) {
            *used = used.saturating_sub(delta);
            if *used == 0 {
                tenants.remove(tenant_id);
            }
        }
    }
}

/// Request memory held by one request. Dropping it returns the memory to the budget.
#[derive(Debug)]
pub(crate) struct Reservation {
    budget: Arc<RequestBudget>,
    tenant_id: String,
    bytes: usize,
    permit: Option<OwnedSemaphorePermit>,
}

impl Reservation {
    /// Changes the reservation to `bytes`. Shrinking never waits. Growing waits up to
    /// [`IngesterConfig::queue_timeout`] for memory, and fails at once if the tenant would hold
    /// more than [`IngesterConfig::max_tenant_request_bytes`]. On failure the reservation is
    /// unchanged.
    pub(crate) async fn resize(&mut self, bytes: usize) -> Result<()> {
        let budget = Arc::clone(&self.budget);
        let want_kib = bytes.div_ceil(1024);
        let held_kib = self
            .permit
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        if bytes <= self.bytes {
            if want_kib < held_kib
                && let Some(permit) = &mut self.permit
                && let Some(excess) = permit.split(held_kib - want_kib)
            {
                drop(excess);
            }
            budget.sub_tenant_bytes(&self.tenant_id, (held_kib - want_kib) * 1024);
            self.bytes = bytes;
            return Ok(());
        }

        let limit = budget.tenant_limit;
        if bytes > limit {
            return Err(Error::RequestTooLarge { bytes, limit });
        }
        // What the tenant is charged, in whole KiB like the permits.
        let delta = (want_kib - held_kib) * 1024;
        // Fail at once if the tenant has no room, but take its bytes only once the memory is
        // acquired: nothing may change before the `await`, which is dropped if the client goes
        // away.
        budget.check_tenant_bytes(&self.tenant_id, delta)?;
        let more_kib = want_kib - held_kib;
        let more = if more_kib == 0 {
            None
        } else {
            // `bytes` is at most the tenant limit, whose KiB fit in a `u32` on any real host.
            let Ok(more_kib) = u32::try_from(more_kib) else {
                return Err(Error::RequestTooLarge { bytes, limit });
            };
            let acquired = tokio::time::timeout(
                budget.wait,
                Arc::clone(&budget.kib).acquire_many_owned(more_kib),
            )
            .await;
            match acquired {
                Ok(Ok(more)) => Some(more),
                Ok(Err(_)) | Err(_) => {
                    return Err(Error::RequestMemoryFull {
                        limit: budget.capacity,
                    });
                }
            }
        };
        // Other requests of the tenant may have taken its room while this one waited. Dropping
        // `more` then returns the memory.
        budget.add_tenant_bytes(&self.tenant_id, delta)?;
        if let Some(more) = more {
            match &mut self.permit {
                Some(permit) => permit.merge(more),
                None => self.permit = Some(more),
            }
        }
        self.bytes = bytes;
        Ok(())
    }

    /// Bytes reserved.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        // The tenant is charged for the permits.
        let kib = self
            .permit
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        self.budget.sub_tenant_bytes(&self.tenant_id, kib * 1024);
    }
}

/// What decoding one request may use, and the memory reserved for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DecodeReservation {
    /// Limits the decoder enforces, so that the request cannot use more than was reserved for its
    /// decompressed bytes and expanded labels.
    pub(crate) limits: DecodeLimits,
    /// Decompressed bytes reserved for.
    decoded: usize,
    /// Memory reserved for decoding, on top of the body.
    pub(crate) bytes: usize,
}

impl DecodeReservation {
    /// Estimates what decoding `body` needs from the size its header declares, or, for zstd, from
    /// the size of the body, within the `room` bytes the request may still reserve.
    ///
    /// What is speculative, the decompressed size of zstd and the expanded labels, is cut down to
    /// fit `room`, so that a request is not rejected for an estimate. If decoding hits a limit that
    /// was cut down, [`widen`](Self::widen) grows it.
    ///
    /// A zstd request reserves at most half of `room` for its decompressed bytes, and the least
    /// labels, so that it leaves room for the tenant's other requests and for widening whichever
    /// limit it hits.
    pub(crate) fn estimate(
        config: &Rw2Config,
        encoding: Compression,
        body: &[u8],
        room: usize,
    ) -> Self {
        let max = config.decode_limits();
        let (decoded, decoded_limit) = match decoded_len_hint(encoding, body) {
            // The declared size is exact, and the decoder checks it before it allocates.
            Some(len) if len <= max.max_decoded_bytes => (len, max.max_decoded_bytes),
            // The decoder rejects a size over its limit before it allocates.
            Some(_) => (0, max.max_decoded_bytes),
            // And it rejects a malformed or impossible Snappy header before it allocates.
            None if encoding == Compression::Snappy => (0, max.max_decoded_bytes),
            None => {
                let labels = least_labels(&max, room);
                let decoded = body
                    .len()
                    .saturating_mul(ZSTD_EXPANSION)
                    .min(max.max_decoded_bytes)
                    .min(room / 2 / (1 + BATCH_BYTES_PER_DECODED_BYTE));
                let decoded = apart(decoded, labels);
                return Self::new(DecodeLimits::new(decoded, labels), decoded);
            }
        };
        let fits = room.saturating_sub(decoded.saturating_mul(1 + BATCH_BYTES_PER_DECODED_BYTE));
        let labels = decoded
            .saturating_mul(LABEL_BYTES_PER_DECODED_BYTE)
            .max(MIN_LABEL_BYTES)
            .min(max.max_expanded_label_bytes)
            .min(fits);
        let labels = apart(labels, decoded_limit);
        Self::new(DecodeLimits::new(decoded_limit, labels), decoded)
    }

    fn new(limits: DecodeLimits, decoded: usize) -> Self {
        let bytes = decoded
            .saturating_mul(1 + BATCH_BYTES_PER_DECODED_BYTE)
            .saturating_add(limits.max_expanded_label_bytes);
        Self {
            limits,
            decoded,
            bytes,
        }
    }

    /// Returns a larger reservation if decoding failed with `error` only because it hit a limit
    /// of this reservation that is tighter than `config`. The limit that was hit grows
    /// [`WIDEN_FACTOR`] times, up to `config` and to what fits into `room` bytes. Growing the
    /// decompressed bytes may give back labels down to the least, because decoding did not reach
    /// them. Returns `None` if it cannot grow, so that the request fails with `error`.
    pub(crate) fn widen(&self, config: &Rw2Config, error: &Error, room: usize) -> Option<Self> {
        let Error::Ingest(prometheus_ingest::IngestError::PayloadTooLarge { limit }) = error else {
            return None;
        };
        let max = config.decode_limits();
        let mut limits = self.limits;
        let mut decoded = self.decoded;
        let grow = |current: usize, max: usize| current.saturating_mul(WIDEN_FACTOR).min(max);
        // The two limits are never equal, see `apart`, so `limit` names the one that was hit.
        if *limit == limits.max_decoded_bytes && limits.max_decoded_bytes < max.max_decoded_bytes {
            // Decoding stopped while decompressing, before it expanded any labels, so the labels
            // reserved so far are a guess: give decompressed bytes all the room down to the least
            // labels, and keep the labels that are left.
            let least = least_labels(&max, room).min(limits.max_expanded_label_bytes);
            let fits = room.saturating_sub(least) / (1 + BATCH_BYTES_PER_DECODED_BYTE);
            // Grow from at least one byte, so that a limit of zero grows too.
            let grown = grow(decoded.max(1), max.max_decoded_bytes).min(fits);
            let labels = limits
                .max_expanded_label_bytes
                .min(room.saturating_sub(grown.saturating_mul(1 + BATCH_BYTES_PER_DECODED_BYTE)));
            let grown = apart(grown, labels);
            if grown <= limits.max_decoded_bytes {
                return None;
            }
            decoded = grown;
            limits.max_decoded_bytes = grown;
            limits.max_expanded_label_bytes = labels;
        } else if *limit == limits.max_expanded_label_bytes
            && limits.max_expanded_label_bytes < max.max_expanded_label_bytes
        {
            let fits =
                room.saturating_sub(decoded.saturating_mul(1 + BATCH_BYTES_PER_DECODED_BYTE));
            let labels = apart(
                grow(
                    limits.max_expanded_label_bytes,
                    max.max_expanded_label_bytes,
                )
                .min(fits),
                limits.max_decoded_bytes,
            );
            if labels <= limits.max_expanded_label_bytes {
                return None;
            }
            limits.max_expanded_label_bytes = labels;
        } else {
            return None;
        }
        Some(Self::new(limits, decoded))
    }
}

/// Returns the least expanded label bytes that a request reserves within `room`: at most half of
/// it, so that the rest is left for decompressed bytes.
fn least_labels(max: &DecodeLimits, room: usize) -> usize {
    MIN_LABEL_BYTES
        .min(max.max_expanded_label_bytes)
        .min(room / 2)
}

/// Returns `limit`, or one byte less if it equals `other`. The decoder fails with the same
/// [`PayloadTooLarge`](prometheus_ingest::IngestError::PayloadTooLarge) for both of its limits,
/// so keeping them apart tells [`DecodeReservation::widen`] which one to grow.
fn apart(limit: usize, other: usize) -> usize {
    if limit == other {
        limit.saturating_sub(1)
    } else {
        limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(capacity: usize, tenant_limit: usize) -> Arc<RequestBudget> {
        let mut config = IngesterConfig::new("data");
        config.max_request_bytes = capacity;
        config.max_tenant_request_bytes = tenant_limit;
        config.max_concurrent_decodes = 1;
        // Tests run on Tokio's paused clock, so this is never reached by accident on a slow host.
        config.queue_timeout = Duration::from_secs(1);
        // Leave the whole budget to requests.
        config.max_request_bytes += config.pooled_decoder_bytes();
        Arc::new(RequestBudget::new(&config))
    }

    #[tokio::test(start_paused = true)]
    async fn reservations_share_the_budget_and_return_it_on_drop() {
        let budget = budget(1 << 20, 1 << 20);
        let mut a = budget.reservation("a");
        a.resize(600 << 10).await.unwrap();
        let mut b = budget.reservation("b");
        assert!(matches!(
            b.resize(600 << 10).await,
            Err(Error::RequestMemoryFull { .. })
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
            Err(Error::TenantRequestMemoryFull { .. })
        ));
        // Other tenants still get the rest.
        let mut b = budget.reservation("b");
        b.resize(500 << 10).await.unwrap();
        // A request larger than one tenant's share can never be admitted.
        let mut big = budget.reservation("c");
        assert!(matches!(
            big.resize(600 << 10).await,
            Err(Error::RequestTooLarge { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn small_reservations_count_as_whole_kib_against_the_tenant() {
        let budget = budget(1 << 20, 512 << 10);
        // Each takes a whole KiB of the budget, so it counts as one against the tenant too.
        let mut held = Vec::new();
        for _ in 0..512 {
            let mut a = budget.reservation("a");
            a.resize(1).await.unwrap();
            held.push(a);
        }
        assert_eq!(budget.tenant_bytes("a"), 512 << 10);
        let mut a = budget.reservation("a");
        assert!(matches!(
            a.resize(1).await,
            Err(Error::TenantRequestMemoryFull { .. })
        ));
        // Other tenants still get the rest.
        let mut b = budget.reservation("b");
        b.resize(512 << 10).await.unwrap();
        drop(b);

        // Growing within a KiB charges nothing more, and shrinking returns only whole KiB.
        let mut c = budget.reservation("c");
        c.resize(1).await.unwrap();
        c.resize(1024).await.unwrap();
        assert_eq!(budget.tenant_bytes("c"), 1024);
        c.resize(1025).await.unwrap();
        c.resize(1024).await.unwrap();
        assert_eq!(budget.tenant_bytes("c"), 1024);
        drop((held, c));
        assert_eq!(budget.tenant_bytes("a"), 0);
        assert_eq!(budget.tenant_bytes("c"), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_tenant_limit_is_whole_kib() {
        let budget = budget(1 << 20, (512 << 10) + 512);
        assert_eq!(budget.tenant_limit(), 512 << 10);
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
    async fn a_tenant_can_reserve_its_whole_limit_of_a_capacity_in_part_kib() {
        let budget = budget((1 << 20) + 512, (1 << 20) + 512);
        let mut a = budget.reservation("a");
        let limit = budget.tenant_limit();
        assert_eq!(limit, 1 << 20);
        a.resize(limit).await.unwrap();
        assert_eq!(budget.reserved_bytes(), limit);
    }

    #[tokio::test(start_paused = true)]
    async fn decode_slots_time_out() {
        let budget = budget(1 << 20, 1 << 20);
        let slot = budget.decode_slot().await.unwrap();
        assert!(matches!(
            budget.decode_slot().await,
            Err(Error::DecodersBusy)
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
        let too_large =
            |limit| Error::Ingest(prometheus_ingest::IngestError::PayloadTooLarge { limit });

        let wide = zstd.widen(&config, &too_large(16_000), room).unwrap();
        assert_eq!(wide.limits.max_decoded_bytes, 64_000);
        assert_eq!(
            wide.limits.max_expanded_label_bytes,
            zstd.limits.max_expanded_label_bytes
        );
        assert_eq!(wide.bytes, 5 * 64_000 + MIN_LABEL_BYTES);

        let wider = wide
            .widen(&config, &too_large(MIN_LABEL_BYTES), room)
            .unwrap();
        assert_eq!(wider.limits.max_expanded_label_bytes, 4 * MIN_LABEL_BYTES);
        assert_eq!(wider.limits.max_decoded_bytes, 64_000);
        assert!(zstd.widen(&config, &Error::DecodersBusy, room).is_none());

        // Limits stop at the config and at the room the tenant has.
        let mut at_max = wider;
        while let Some(next) = at_max.widen(
            &config,
            &too_large(at_max.limits.max_expanded_label_bytes),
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
                &too_large(MIN_LABEL_BYTES),
                5 * 64_000 + 2 * MIN_LABEL_BYTES,
            )
            .unwrap();
        assert_eq!(capped.limits.max_expanded_label_bytes, 2 * MIN_LABEL_BYTES);
        assert!(
            capped
                .widen(&config, &too_large(2 * MIN_LABEL_BYTES), capped.bytes)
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
        let too_large =
            |limit| Error::Ingest(prometheus_ingest::IngestError::PayloadTooLarge { limit });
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
            while let Some(next) =
                wide.widen(&config, &too_large(wide.limits.max_decoded_bytes), room)
            {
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
                .widen(&config, &too_large(MIN_LABEL_BYTES), room)
                .unwrap_or_else(|| panic!("{len}: labels did not grow"));
            assert_eq!(wider.limits.max_expanded_label_bytes, 4 * MIN_LABEL_BYTES);
            assert!(wider.bytes <= room, "{len}");
        }

        // Growing decompressed bytes gives back labels that decoding did not reach.
        let room = 64 << 20;
        let labels = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], room)
            .widen(&config, &too_large(MIN_LABEL_BYTES), room)
            .unwrap()
            .widen(&config, &too_large(4 * MIN_LABEL_BYTES), room)
            .unwrap();
        assert_eq!(labels.limits.max_expanded_label_bytes, 16 * MIN_LABEL_BYTES);
        let mut wide = labels;
        while let Some(next) = wide.widen(&config, &too_large(wide.limits.max_decoded_bytes), room)
        {
            wide = next;
        }
        assert!(wide.bytes <= room);
        assert!(wide.limits.max_decoded_bytes > (room - 16 * MIN_LABEL_BYTES) / 5);
        assert!(wide.limits.max_expanded_label_bytes >= MIN_LABEL_BYTES);
    }

    #[test]
    fn zstd_limits_grow_from_almost_no_room() {
        let config = Rw2Config::default();
        let too_large =
            |limit| Error::Ingest(prometheus_ingest::IngestError::PayloadTooLarge { limit });
        // Less room than the least labels still decodes small requests.
        let room = 512 << 10;
        let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], room);
        assert_eq!(estimate.limits.max_decoded_bytes, 16_000);
        assert_eq!(estimate.limits.max_expanded_label_bytes, room / 2);

        // And a limit of zero grows.
        let room = 9;
        let estimate = DecodeReservation::estimate(&config, Compression::Zstd, &[0; 1000], room);
        assert_eq!(estimate.limits.max_decoded_bytes, 0);
        let wide = estimate.widen(&config, &too_large(0), room).unwrap();
        assert_eq!(wide.limits.max_decoded_bytes, 1);
        assert!(wide.bytes <= room);
    }

    #[test]
    fn the_two_limits_stay_apart() {
        let config = Rw2Config::default();
        let room = usize::MAX;
        let too_large =
            |limit| Error::Ingest(prometheus_ingest::IngestError::PayloadTooLarge { limit });
        // Decompressed bytes start at 64 KiB and labels at `MIN_LABEL_BYTES`, so widening the
        // former twice would make them equal.
        let mut decode =
            DecodeReservation::estimate(&config, Compression::Zstd, &[0; 4 << 10], room);
        assert_eq!(decode.limits.max_expanded_label_bytes, MIN_LABEL_BYTES);
        for _ in 0..2 {
            let hit = decode.limits.max_decoded_bytes;
            decode = decode.widen(&config, &too_large(hit), room).unwrap();
            assert_ne!(
                decode.limits.max_decoded_bytes,
                decode.limits.max_expanded_label_bytes
            );
        }
        assert_eq!(decode.limits.max_decoded_bytes, MIN_LABEL_BYTES - 1);
        // A hit of the labels grows the labels, not the decompressed bytes.
        let wider = decode
            .widen(&config, &too_large(MIN_LABEL_BYTES), room)
            .unwrap();
        assert_eq!(wider.limits.max_expanded_label_bytes, 4 * MIN_LABEL_BYTES);
        assert_eq!(wider.limits.max_decoded_bytes, MIN_LABEL_BYTES - 1);
    }
}
