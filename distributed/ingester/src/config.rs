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

//! Ingester configuration.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use prometheus_ingest::Rw2Config;
use prometheus_storage::{Limits, TenantLimits};
use prometheus_vortex::CompressionPreset;

use crate::{Error, Result, validate_tenant_id};

/// Configuration of an [`Ingester`](crate::Ingester).
///
/// Create it with [`new`](Self::new) and change fields as needed, so that adding a field later
/// does not break callers.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IngesterConfig {
    /// Directory for local `.vortex` parts. Created if missing.
    pub data_dir: PathBuf,
    /// Remote Write 2.0 decoding limits and the schema of all batches. Its
    /// [`SchemaConfig`](prometheus_schema::SchemaConfig) also configures the in-memory tables,
    /// and must not set
    /// [`max_samples_per_chunk`](prometheus_schema::SchemaConfig::max_samples_per_chunk), see
    /// [`validate`](Self::validate).
    pub rw2: Rw2Config,
    /// Memory limits of the in-memory tables, per tenant and for all tenants together.
    ///
    /// The per-tenant limits may add up to more than
    /// [`max_total_bytes`](TenantLimits::max_total_bytes). Once tables use three quarters of it,
    /// tenants that use more than an equal share of it are rejected with 429, so that the last
    /// quarter stays with the tenants below their share.
    pub limits: TenantLimits,
    /// Limits of specific tenants, in place of [`TenantLimits::per_tenant`].
    ///
    /// Their [`Limits::max_table_samples`] must not exceed that of
    /// [`per_tenant`](TenantLimits::per_tenant), which sets the memory kept for building parts,
    /// see [`build_bytes`](Self::build_bytes).
    pub tenant_limits: BTreeMap<String, Limits>,
    /// How often committed samples are cut into a local part. Samples that are acknowledged but
    /// not yet cut are lost on a crash.
    pub part_interval: Duration,
    /// How long a tenant's samples may stay acknowledged but not cut, because cuts fail or fall
    /// behind, before its writes are rejected with 503 and `/-/ready` fails. This bounds what a
    /// crash loses. `None` means three [`part_interval`](Self::part_interval)s.
    pub max_unflushed_age: Option<Duration>,
    /// Writes are rejected with HTTP 503 once local parts take up this many bytes.
    pub max_local_bytes: u64,
    /// Tenant of requests without a tenant header, and of Arrow Flight streams that name no tenant
    /// in their header or descriptor either.
    ///
    /// `prom-router` names a tenant in both, `anonymous` if its write had no `x-scope-orgid`
    /// header, so this applies only to writes that go straight to the ingester.
    pub default_tenant_id: String,
    /// Compression of local parts.
    pub preset: CompressionPreset,
    /// Memory of write requests that are being read and decoded, together. Includes the pooled
    /// decoders, [`DECODER_RETAINED_BYTES`] each for [`max_concurrent_decodes`] of them.
    ///
    /// A request reserves its compressed size as its body arrives, and the memory decoding it is
    /// expected to use before it is decoded, estimated from the decompressed size its header
    /// declares. The decoder rejects requests whose decompressed bytes or expanded labels would
    /// exceed what was reserved; such a request is decoded again with four times as much reserved,
    /// up to [`Rw2Config::max_decoded_bytes`], [`Rw2Config::max_expanded_label_bytes`], and
    /// [`max_tenant_request_bytes`](Self::max_tenant_request_bytes), and at most eight times in
    /// all.
    /// A request that cannot reserve its memory within [`queue_timeout`] returns 429.
    ///
    /// Enforced by the server that reads request bodies, not by
    /// [`Ingester::push_rw2`](crate::Ingester::push_rw2): callers of the library must bound the
    /// memory of their requests themselves.
    ///
    /// [`max_concurrent_decodes`]: Self::max_concurrent_decodes
    /// [`queue_timeout`]: Self::queue_timeout
    pub max_request_bytes: usize,
    /// Part of [`max_request_bytes`](Self::max_request_bytes) that the requests of one tenant may
    /// hold together, so that a few slow or large requests of one tenant cannot block all others.
    /// It is capped at `max_request_bytes` less the memory of the pooled decoders.
    ///
    /// A request that needs more than this on its own returns 413: one whose body, or whose body
    /// and declared decompressed size, do not fit. Its room for expanded labels shrinks to what is
    /// left, and a request whose labels outgrow that even after widening fails with 413.
    ///
    /// Enforced by the server that reads request bodies, not by
    /// [`Ingester::push_rw2`](crate::Ingester::push_rw2).
    pub max_tenant_request_bytes: usize,
    /// Most requests that are decoded and committed at the same time. Decoding is CPU-bound, so
    /// more requests than cores do not add throughput. Requests take a slot only after their body
    /// is read.
    ///
    /// The server that reads request bodies enforces this.
    /// [`Ingester::push_rw2`](crate::Ingester::push_rw2) only keeps this many decoders between
    /// requests, and decodes any number of requests at a time.
    pub max_concurrent_decodes: usize,
    /// Longest time to read a request body. A request that takes longer returns 503, so that slow
    /// clients cannot hold request memory for long. Senders such as Prometheus give up after 30s.
    pub body_timeout: Duration,
    /// Longest time a request waits for request memory or a decode slot before it returns 429.
    pub queue_timeout: Duration,
    /// Worker threads of the runtime that builds, compresses, and writes parts.
    ///
    /// Cuts run on a runtime of their own, so that compressing a large table never occupies the
    /// workers that accept connections, read request bodies, and answer health checks. Fewer
    /// threads leave more CPU for decoding requests but make each cut take longer.
    pub cut_threads: usize,
    /// Most parts written at the same time, each of a different tenant. One tenant's large or
    /// slow part then does not hold up the others. Each writer needs
    /// [`build_bytes`](Self::build_bytes) of memory.
    pub max_concurrent_cuts: usize,
    /// Most IPC payload bytes of one `chunk_hot_variant_v1` batch received over Arrow Flight,
    /// see [`flight`](crate::flight). A larger batch is rejected with `RESOURCE_EXHAUSTED` that
    /// names this limit, and `prom-router` splits it and sends it again.
    ///
    /// Before it reads each frame, a Flight stream reserves twice this much, plus twice
    /// [`FLIGHT_FRAME_OVERHEAD`], from [`max_request_bytes`](Self::max_request_bytes): enough to
    /// read and decode the largest frame without asking for more. Once the frame arrived it keeps
    /// only what the frame needs. A larger limit takes fewer round trips but lets fewer streams
    /// read at once. It is capped by [`flight_batch_bytes`](Self::flight_batch_bytes).
    pub flight_max_batch_bytes: usize,
}

/// Default [`IngesterConfig::part_interval`].
pub const DEFAULT_PART_INTERVAL: Duration = Duration::from_secs(10);
/// Default [`IngesterConfig::max_local_bytes`], 10 GiB.
pub const DEFAULT_MAX_LOCAL_BYTES: u64 = 10 << 30;
/// Default [`IngesterConfig::default_tenant_id`], the tenant of writes without a tenant header.
pub const DEFAULT_TENANT_ID: &str = "anonymous";
/// Default memory of the ingester, see [`IngesterConfig::set_memory_bytes`], 1 GiB.
pub const DEFAULT_MEMORY_BYTES: usize = 1 << 30;
/// Default [`IngesterConfig::body_timeout`], matching the default `remote_timeout` of Prometheus.
pub const DEFAULT_BODY_TIMEOUT: Duration = Duration::from_secs(30);
/// Default [`IngesterConfig::queue_timeout`].
pub const DEFAULT_QUEUE_TIMEOUT: Duration = Duration::from_secs(1);
/// Most [`Limits::max_series_bytes`] of one tenant, 1 GiB.
///
/// A table is cut into one batch, which holds at most 2 GiB of labels that are not shredded. The
/// labels of a table's series come from the tenant's series memory, so keeping that well below
/// the batch limit means [`SealedTable::build`](prometheus_storage::SealedTable::build) cannot fail
/// for it, and the ingester never has to drop a table's samples.
pub const MAX_TENANT_SERIES_BYTES: usize = 1 << 30;
/// Default [`IngesterConfig::flight_max_batch_bytes`], 4 MiB.
///
/// `prom-router` splits a write by ingester, so its batches are usually much smaller than this.
pub const DEFAULT_FLIGHT_MAX_BATCH_BYTES: usize = 4 << 20;
/// Bytes of an Arrow Flight frame on top of its IPC payload that the ingester accepts and
/// reserves: the protobuf framing, the `FlightDescriptor`, and `app_metadata`.
pub const FLIGHT_FRAME_OVERHEAD: usize = 64 << 10;
/// Smallest request memory of one tenant that admits Arrow Flight frames: twice a frame of a
/// 1-byte batch and [`FLIGHT_FRAME_OVERHEAD`].
const MIN_FLIGHT_TENANT_REQUEST_BYTES: usize = 2 * (FLIGHT_FRAME_OVERHEAD + 1);
/// Default [`IngesterConfig::max_concurrent_cuts`].
pub const DEFAULT_MAX_CONCURRENT_CUTS: usize = 2;
/// Default [`TenantLimits::max_tenants`].
pub const DEFAULT_MAX_TENANTS: usize = 1_000;
/// Default [`Limits::max_table_samples`].
const DEFAULT_TABLE_SAMPLES: usize = 4 << 20;
/// Fewest samples per table: smaller [`Limits::max_table_samples`] are raised to this.
const MIN_TABLE_SAMPLES: usize = 1024;
/// Memory one pooled decoder keeps between requests, which
/// [`IngesterConfig::max_request_bytes`] includes.
pub const DECODER_RETAINED_BYTES: usize = crate::admission::DECODER_RETAINED_BYTES;
/// Memory kept for building one part per sample of its table: 16 bytes of timestamp and value in
/// the built batch, and as much again for sorting and for vortex's compression buffers. Up to
/// [`IngesterConfig::max_concurrent_cuts`] parts are written at a time.
///
/// This is an estimate, and it is low. Compressing can add up to about 49 more bytes per sample,
/// the labels of the table's series are not counted, and the peak grows with
/// [`IngesterConfig::cut_threads`]. Building a part of a full default table was measured at 129 to
/// 289 MiB on top of the table, against the 128 MiB this keeps, which can take the whole ingester
/// up to about 14% over its memory when nearly full tables are cut while many requests are read.
pub const BUILD_BYTES_PER_SAMPLE: usize = 32;

impl IngesterConfig {
    /// Returns the default configuration for parts in `data_dir`.
    ///
    /// The ingester uses about [`DEFAULT_MEMORY_BYTES`] in total, split as in
    /// [`set_memory_bytes`](Self::set_memory_bytes). Tables seal after 4 Mi samples, and series
    /// idle for 15 minutes are evicted.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        let per_tenant = Limits::new(0, DEFAULT_TABLE_SAMPLES, 0)
            .with_series_idle_timeout(Duration::from_secs(15 * 60));
        let mut config = Self {
            data_dir: data_dir.into(),
            rw2: Rw2Config::default(),
            limits: TenantLimits::new(0, DEFAULT_MAX_TENANTS, per_tenant),
            tenant_limits: BTreeMap::new(),
            part_interval: DEFAULT_PART_INTERVAL,
            max_unflushed_age: None,
            max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
            default_tenant_id: DEFAULT_TENANT_ID.to_owned(),
            preset: CompressionPreset::default(),
            max_request_bytes: 0,
            max_tenant_request_bytes: 0,
            max_concurrent_decodes: 0,
            body_timeout: DEFAULT_BODY_TIMEOUT,
            queue_timeout: DEFAULT_QUEUE_TIMEOUT,
            cut_threads: default_cut_threads(),
            max_concurrent_cuts: DEFAULT_MAX_CONCURRENT_CUTS,
            flight_max_batch_bytes: DEFAULT_FLIGHT_MAX_BATCH_BYTES,
        };
        config.set_memory_bytes(DEFAULT_MEMORY_BYTES);
        config
    }

    /// Splits `bytes` of memory between requests, building parts, and in-memory tables:
    ///
    /// - A quarter goes to [`max_request_bytes`](Self::max_request_bytes), of which one tenant may
    ///   hold half.
    /// - [`build_bytes`](Self::build_bytes) is kept for each of the
    ///   [`max_concurrent_cuts`](Self::max_concurrent_cuts) parts written at a time.
    /// - The rest goes to the tables of all tenants, of which one tenant may use half for samples
    ///   and a quarter for series, at most [`MAX_TENANT_SERIES_BYTES`]. Use
    ///   [`set_tenant_shares`](Self::set_tenant_shares) to split differently.
    ///
    /// Also sets [`max_concurrent_decodes`](Self::max_concurrent_decodes) to the number of cores,
    /// but to no more decoders than fit into a quarter of the request memory. Set the fields after
    /// calling this to split differently.
    pub fn set_memory_bytes(&mut self, bytes: usize) {
        self.max_request_bytes = bytes / 4;
        self.max_tenant_request_bytes = self.max_request_bytes / 2;
        self.max_concurrent_decodes = std::thread::available_parallelism()
            .map_or(8, std::num::NonZero::get)
            .min(self.max_request_bytes / 4 / DECODER_RETAINED_BYTES)
            .max(1);
        let tables = bytes
            .saturating_sub(self.max_request_bytes)
            .saturating_sub(self.cut_bytes());
        self.limits.max_total_bytes = tables;
        self.set_tenant_shares(50, 25);
    }

    /// Lets one tenant use `samples_percent` of the memory of all tables for samples, and
    /// `series_percent` for series, at most [`MAX_TENANT_SERIES_BYTES`].
    pub fn set_tenant_shares(&mut self, samples_percent: usize, series_percent: usize) {
        let tables = self.limits.max_total_bytes;
        let share = |percent: usize| tables / 100 * percent + tables % 100 * percent / 100;
        self.limits.per_tenant.max_sample_bytes = share(samples_percent);
        self.limits.per_tenant.max_series_bytes =
            share(series_percent).min(MAX_TENANT_SERIES_BYTES);
    }

    /// Memory building one part is expected to use: [`BUILD_BYTES_PER_SAMPLE`] for each of the
    /// [`Limits::max_table_samples`] of a table, at least 1024 as for the tables themselves.
    /// [`validate`](Self::validate) rejects [`tenant_limits`](Self::tenant_limits) with larger
    /// tables than [`per_tenant`](TenantLimits::per_tenant), so this covers every tenant.
    #[must_use]
    pub fn build_bytes(&self) -> usize {
        self.limits
            .per_tenant
            .max_table_samples
            .max(MIN_TABLE_SAMPLES)
            .saturating_mul(BUILD_BYTES_PER_SAMPLE)
    }

    /// Memory of all parts written at a time: [`build_bytes`](Self::build_bytes) for each of
    /// [`max_concurrent_cuts`](Self::max_concurrent_cuts).
    #[must_use]
    pub fn cut_bytes(&self) -> usize {
        self.build_bytes().saturating_mul(self.max_concurrent_cuts)
    }

    /// Memory the ingester is expected to use at most: the tables of all tenants, the requests
    /// being read and decoded, and the parts being written.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.limits
            .max_total_bytes
            .saturating_add(self.max_request_bytes)
            .saturating_add(self.cut_bytes())
    }

    /// Returns the limits of `tenant_id`'s table.
    #[must_use]
    pub fn limits_for(&self, tenant_id: &str) -> Limits {
        self.tenant_limits
            .get(tenant_id)
            .copied()
            .unwrap_or(self.limits.per_tenant)
    }

    /// Returns [`max_unflushed_age`](Self::max_unflushed_age), or three part intervals.
    #[must_use]
    pub fn unflushed_age_limit(&self) -> Duration {
        self.max_unflushed_age
            .unwrap_or_else(|| self.part_interval.saturating_mul(3))
    }

    /// Most IPC payload bytes of one batch received over Arrow Flight:
    /// [`flight_max_batch_bytes`](Self::flight_max_batch_bytes), but no more than lets a stream
    /// hold one frame and its decoded copy, twice [`FLIGHT_FRAME_OVERHEAD`] more, within the
    /// request memory one tenant may hold: [`max_tenant_request_bytes`](Self::max_tenant_request_bytes),
    /// or less if [`max_request_bytes`](Self::max_request_bytes) without the pooled decoders is
    /// smaller.
    #[must_use]
    pub fn flight_batch_bytes(&self) -> usize {
        self.flight_max_batch_bytes
            .min((self.tenant_request_limit() / 2).saturating_sub(FLIGHT_FRAME_OVERHEAD))
    }

    /// Bytes of request memory that requests can reserve in total: `max_request_bytes` without
    /// the memory of the pooled decoders.
    pub(crate) fn request_capacity(&self) -> usize {
        self.max_request_bytes
            .saturating_sub(self.pooled_decoder_bytes())
    }

    /// Bytes of request memory that the requests of one tenant can reserve.
    pub(crate) fn tenant_request_limit(&self) -> usize {
        self.max_tenant_request_bytes.min(self.request_capacity())
    }

    /// Memory of the decoders kept between requests, one per decode slot.
    pub(crate) fn pooled_decoder_bytes(&self) -> usize {
        self.max_concurrent_decodes
            .saturating_mul(DECODER_RETAINED_BYTES)
    }

    /// Checks the configuration for values the ingester cannot run with.
    ///
    /// Rejects [`max_samples_per_chunk`](prometheus_schema::SchemaConfig::max_samples_per_chunk):
    /// a table is then cut into one row per chunk, each with its own copy of the series' labels,
    /// so the labels of a table could exceed what one part holds even within
    /// [`MAX_TENANT_SERIES_BYTES`], and its acknowledged samples would be dropped.
    pub fn validate(&self) -> Result<()> {
        if self.data_dir.as_os_str().is_empty() {
            return Err(Error::InvalidConfig(
                "data_dir must not be empty".to_owned(),
            ));
        }
        if self.rw2.ingest().schema().max_samples_per_chunk().is_some() {
            return Err(Error::InvalidConfig(
                "max_samples_per_chunk is not supported, because it copies the labels of a \
                 series into every chunk of a part"
                    .to_owned(),
            ));
        }
        if self.part_interval.is_zero() {
            return Err(Error::InvalidConfig(
                "part_interval must be greater than zero".to_owned(),
            ));
        }
        if self.max_concurrent_decodes == 0 {
            return Err(Error::InvalidConfig(
                "max_concurrent_decodes must be greater than zero".to_owned(),
            ));
        }
        if self.unflushed_age_limit() <= self.part_interval {
            return Err(Error::InvalidConfig(
                "max_unflushed_age must be longer than part_interval".to_owned(),
            ));
        }
        if self.max_concurrent_cuts == 0 {
            return Err(Error::InvalidConfig(
                "max_concurrent_cuts must be greater than zero".to_owned(),
            ));
        }
        if self.limits.max_total_bytes == 0 {
            return Err(Error::InvalidConfig(format!(
                "no memory is left for samples and series after {} bytes for requests and {} \
                 bytes for writing parts",
                self.max_request_bytes,
                self.cut_bytes()
            )));
        }
        // Leave at least as much for requests as the decoders keep between them.
        let decoders = self.pooled_decoder_bytes();
        if decoders.saturating_mul(2) > self.max_request_bytes {
            return Err(Error::InvalidConfig(format!(
                "max_request_bytes of {} bytes must be at least twice the {decoders} bytes that \
                 {} pooled decoders keep",
                self.max_request_bytes, self.max_concurrent_decodes
            )));
        }
        if self.max_tenant_request_bytes == 0
            || self.max_tenant_request_bytes > self.max_request_bytes
        {
            return Err(Error::InvalidConfig(
                "max_tenant_request_bytes must be greater than zero and at most max_request_bytes"
                    .to_owned(),
            ));
        }
        if self.flight_max_batch_bytes == 0 {
            return Err(Error::InvalidConfig(
                "flight_max_batch_bytes must be greater than zero".to_owned(),
            ));
        }
        // Each Flight stream reserves twice a frame, and a frame is a batch of at least one byte
        // and the overhead.
        if self.flight_batch_bytes() == 0 {
            return Err(Error::InvalidConfig(format!(
                "the request memory of one tenant, the smaller of max_tenant_request_bytes and \
                 max_request_bytes without the pooled decoders, is {} bytes, less than the {} \
                 bytes that reading an Arrow Flight frame takes",
                self.tenant_request_limit(),
                MIN_FLIGHT_TENANT_REQUEST_BYTES
            )));
        }
        if self.body_timeout.is_zero() || self.queue_timeout.is_zero() {
            return Err(Error::InvalidConfig(
                "body_timeout and queue_timeout must be greater than zero".to_owned(),
            ));
        }
        if self.cut_threads == 0 {
            return Err(Error::InvalidConfig(
                "cut_threads must be greater than zero".to_owned(),
            ));
        }
        if self.max_local_bytes == 0 {
            return Err(Error::InvalidConfig(
                "max_local_bytes must be greater than zero".to_owned(),
            ));
        }
        // Each would reject every write while `/-/ready` reports success.
        if self.limits.max_tenants == 0 {
            return Err(Error::InvalidConfig(
                "max_tenants must be greater than zero".to_owned(),
            ));
        }
        let tenants = std::iter::once((None, &self.limits.per_tenant))
            .chain(self.tenant_limits.iter().map(|(id, l)| (Some(id), l)));
        for (tenant_id, limits) in tenants {
            if let Some(id) = tenant_id {
                validate_tenant_id(id)
                    .map_err(|e| Error::InvalidConfig(format!("tenant_limits: {e}")))?;
            }
            let tenant =
                || tenant_id.map_or_else(|| "one tenant".to_owned(), |id| format!("{id:?}"));
            if limits.max_sample_bytes == 0 || limits.max_series_bytes == 0 {
                return Err(Error::InvalidConfig(format!(
                    "the samples and series of {} must each be allowed more than zero bytes",
                    tenant()
                )));
            }
            if limits.max_table_samples == 0 {
                return Err(Error::InvalidConfig(format!(
                    "the tables of {} must hold more than zero samples",
                    tenant()
                )));
            }
            // `build_bytes` keeps memory for tables of `per_tenant`'s size only.
            if tenant_id.is_some()
                && limits.max_table_samples > self.limits.per_tenant.max_table_samples
            {
                return Err(Error::InvalidConfig(format!(
                    "the tables of {} may hold {} samples, more than the {} samples of one \
                     tenant that memory for writing parts is kept for",
                    tenant(),
                    limits.max_table_samples,
                    self.limits.per_tenant.max_table_samples
                )));
            }
            if limits.max_series_bytes > MAX_TENANT_SERIES_BYTES {
                let tenant = tenant();
                return Err(Error::InvalidConfig(format!(
                    "the series of {tenant} may use {} bytes, more than the \
                     {MAX_TENANT_SERIES_BYTES} bytes whose labels fit in one part",
                    limits.max_series_bytes
                )));
            }
            let tenant_bytes = limits
                .max_sample_bytes
                .saturating_add(limits.max_series_bytes);
            if tenant_bytes > self.limits.max_total_bytes {
                let tenant = tenant();
                return Err(Error::InvalidConfig(format!(
                    "the samples and series of {tenant} may use {tenant_bytes} bytes, more than \
                     the {} bytes of all tenants",
                    self.limits.max_total_bytes
                )));
            }
        }
        validate_tenant_id(&self.default_tenant_id)
            .map_err(|e| Error::InvalidConfig(format!("default_tenant_id: {e}")))
    }
}

/// A quarter of the available cores, at least one, so that most cores stay with decoding requests.
fn default_cut_threads() -> usize {
    std::thread::available_parallelism().map_or(2, |n| (n.get() / 4).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::RequestBudget;

    #[test]
    fn default_config_is_valid() {
        let mut config = IngesterConfig::new("data");
        config.validate().unwrap();
        assert_eq!(config.unflushed_age_limit(), Duration::from_secs(30));
        config.part_interval = Duration::from_secs(60);
        assert_eq!(config.unflushed_age_limit(), Duration::from_secs(180));

        let small = Limits::new(1 << 20, 1 << 20, 1 << 20);
        config.tenant_limits.insert("small".to_owned(), small);
        config.validate().unwrap();
        assert_eq!(config.limits_for("small"), small);
        assert_eq!(config.limits_for("other"), config.limits.per_tenant);
    }

    #[test]
    fn memory_is_split_between_requests_builds_and_tables() {
        let config = IngesterConfig::new("data");
        assert_eq!(config.memory_bytes(), DEFAULT_MEMORY_BYTES);
        assert_eq!(config.max_request_bytes, 256 << 20);
        assert_eq!(config.max_tenant_request_bytes, 128 << 20);
        assert_eq!(config.build_bytes(), 128 << 20);
        assert_eq!(config.cut_bytes(), 256 << 20);
        assert_eq!(config.limits.max_total_bytes, 512 << 20);
        assert_eq!(config.limits.per_tenant.max_sample_bytes, 256 << 20);
        assert_eq!(config.limits.per_tenant.max_series_bytes, 128 << 20);
        assert!(config.pooled_decoder_bytes() <= config.max_request_bytes / 4);

        // Too little memory for writing parts leaves nothing for tables.
        let mut small = IngesterConfig::new("data");
        small.set_memory_bytes(256 << 20);
        assert!(matches!(small.validate(), Err(Error::InvalidConfig(_))));
        small.limits.per_tenant.max_table_samples = 1 << 20;
        small.set_memory_bytes(256 << 20);
        small.validate().unwrap();
        assert_eq!(small.memory_bytes(), 256 << 20);

        // Tables hold at least 1024 samples, so building one needs memory for that many.
        small.limits.per_tenant.max_table_samples = 1;
        assert_eq!(small.build_bytes(), 1024 * BUILD_BYTES_PER_SAMPLE);
    }

    #[test]
    fn tenant_shares_split_table_memory_and_cap_series() {
        let mut config = IngesterConfig::new("data");
        config.set_tenant_shares(30, 10);
        let tables = config.limits.max_total_bytes;
        assert_eq!(config.limits.per_tenant.max_sample_bytes, tables * 3 / 10);
        assert_eq!(config.limits.per_tenant.max_series_bytes, tables / 10);
        config.validate().unwrap();

        // A large ingester keeps the series of one tenant to what one part can hold.
        let mut large = IngesterConfig::new("data");
        large.set_memory_bytes(64 << 30);
        assert_eq!(
            large.limits.per_tenant.max_series_bytes,
            MAX_TENANT_SERIES_BYTES
        );
        large.validate().unwrap();
    }

    #[test]
    fn caps_flight_batches_by_a_tenants_request_memory() {
        let mut config = IngesterConfig::new("data");
        config.max_tenant_request_bytes = 1 << 20;
        // Twice the largest frame is reserved while it is decoded, and must fit.
        assert_eq!(
            config.flight_batch_bytes(),
            (1 << 19) - FLIGHT_FRAME_OVERHEAD
        );
        config.validate().unwrap();

        // No room for a batch at all, up to the smallest that fits a frame of one byte.
        for bytes in [
            2 * FLIGHT_FRAME_OVERHEAD,
            MIN_FLIGHT_TENANT_REQUEST_BYTES - 1,
        ] {
            config.max_tenant_request_bytes = bytes;
            assert_eq!(config.flight_batch_bytes(), 0);
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains(&format!(
                    "is {bytes} bytes, less than the {MIN_FLIGHT_TENANT_REQUEST_BYTES} bytes"
                )),
                "{err}"
            );
        }
        config.max_tenant_request_bytes = MIN_FLIGHT_TENANT_REQUEST_BYTES;
        assert_eq!(config.flight_batch_bytes(), 1);
        config.validate().unwrap();

        // A tenant may hold all request memory, but the pooled decoders take part of it, so
        // batches are capped by what is left.
        let mut whole = IngesterConfig::new("data");
        whole.max_tenant_request_bytes = whole.max_request_bytes;
        whole.flight_max_batch_bytes = usize::MAX;
        whole.validate().unwrap();
        let limit = whole.tenant_request_limit();
        assert!(limit < whole.max_tenant_request_bytes);
        assert!(2 * (whole.flight_batch_bytes() + FLIGHT_FRAME_OVERHEAD) <= limit);
        assert_eq!(limit, RequestBudget::new(&whole).tenant_limit());

        let mut zero = IngesterConfig::new("data");
        zero.flight_max_batch_bytes = 0;
        let err = zero.validate().unwrap_err().to_string();
        assert!(
            err.contains("flight_max_batch_bytes must be greater than zero"),
            "{err}"
        );
    }

    #[test]
    fn rejects_invalid_values() {
        let empty_dir = IngesterConfig::new("");
        let mut zero_interval = IngesterConfig::new("data");
        zero_interval.part_interval = Duration::ZERO;
        let mut zero_bytes = IngesterConfig::new("data");
        zero_bytes.max_local_bytes = 0;
        let mut zero_decodes = IngesterConfig::new("data");
        zero_decodes.max_concurrent_decodes = 0;
        let mut tenant_over_requests = IngesterConfig::new("data");
        tenant_over_requests.max_tenant_request_bytes = tenant_over_requests.max_request_bytes + 1;
        let mut decoders_over_requests = IngesterConfig::new("data");
        decoders_over_requests.max_request_bytes = DECODER_RETAINED_BYTES;
        decoders_over_requests.max_tenant_request_bytes = 1;
        let mut zero_timeout = IngesterConfig::new("data");
        zero_timeout.body_timeout = Duration::ZERO;
        let mut zero_cut_threads = IngesterConfig::new("data");
        zero_cut_threads.cut_threads = 0;
        let mut bad_tenant = IngesterConfig::new("data");
        bad_tenant.default_tenant_id = "a/b".to_owned();
        let mut tenant_over_total = IngesterConfig::new("data");
        tenant_over_total.limits.max_total_bytes = 256 << 20;
        let mut override_over_total = IngesterConfig::new("data");
        override_over_total
            .tenant_limits
            .insert("big".to_owned(), Limits::new(usize::MAX, 1 << 20, 1 << 20));
        let mut bad_override = IngesterConfig::new("data");
        bad_override
            .tenant_limits
            .insert("A".to_owned(), Limits::new(1 << 20, 1 << 20, 1 << 20));
        let mut short_age = IngesterConfig::new("data");
        short_age.max_unflushed_age = Some(short_age.part_interval);
        let mut zero_cuts = IngesterConfig::new("data");
        zero_cuts.max_concurrent_cuts = 0;
        let mut zero_tenants = IngesterConfig::new("data");
        zero_tenants.limits.max_tenants = 0;
        let mut zero_samples = IngesterConfig::new("data");
        zero_samples.limits.per_tenant.max_sample_bytes = 0;
        let mut zero_series = IngesterConfig::new("data");
        zero_series.limits.per_tenant.max_series_bytes = 0;
        let mut zero_override = IngesterConfig::new("data");
        zero_override
            .tenant_limits
            .insert("small".to_owned(), Limits::new(0, 1 << 20, 1 << 20));
        let mut override_over_tables = IngesterConfig::new("data");
        let big_tables = override_over_tables.limits.per_tenant.max_table_samples * 4;
        override_over_tables
            .tenant_limits
            .insert("big".to_owned(), Limits::new(1 << 20, big_tables, 1 << 20));
        let mut too_many_series = IngesterConfig::new("data");
        too_many_series.limits.max_total_bytes = 4 << 30;
        too_many_series.limits.per_tenant.max_series_bytes = MAX_TENANT_SERIES_BYTES + 1;
        let mut zero_table = IngesterConfig::new("data");
        zero_table.limits.per_tenant.max_table_samples = 0;
        let mut zero_table_override = IngesterConfig::new("data");
        zero_table_override
            .tenant_limits
            .insert("small".to_owned(), Limits::new(1 << 20, 0, 1 << 20));
        let mut chunked = IngesterConfig::new("data");
        let schema = prometheus_schema::SchemaConfig::default()
            .with_max_samples_per_chunk(Some(120))
            .unwrap();
        chunked.rw2 = Rw2Config::default().with_ingest(
            prometheus_ingest::IngestConfig::default()
                .with_schema(schema)
                .unwrap(),
        );
        for (config, want) in [
            (empty_dir, "data_dir must not be empty"),
            (zero_interval, "part_interval must be greater than zero"),
            (zero_bytes, "max_local_bytes must be greater than zero"),
            (
                zero_decodes,
                "max_concurrent_decodes must be greater than zero",
            ),
            (
                tenant_over_requests,
                "max_tenant_request_bytes must be greater than zero",
            ),
            (decoders_over_requests, "pooled decoders keep"),
            (zero_timeout, "body_timeout and queue_timeout"),
            (zero_cut_threads, "cut_threads must be greater than zero"),
            (bad_tenant, "default_tenant_id: invalid tenant ID"),
            (tenant_over_total, "of one tenant may use"),
            (override_over_total, "of \"big\" may use"),
            (bad_override, "tenant_limits: invalid tenant ID"),
            (short_age, "max_unflushed_age must be longer"),
            (zero_cuts, "max_concurrent_cuts must be greater than zero"),
            (zero_tenants, "max_tenants must be greater than zero"),
            (zero_samples, "of one tenant must each be allowed"),
            (zero_series, "of one tenant must each be allowed"),
            (zero_override, "of \"small\" must each be allowed"),
            (override_over_tables, "the tables of \"big\" may hold"),
            (too_many_series, "whose labels fit in one part"),
            (
                zero_table,
                "the tables of one tenant must hold more than zero",
            ),
            (
                zero_table_override,
                "the tables of \"small\" must hold more than zero",
            ),
            (chunked, "max_samples_per_chunk is not supported"),
        ] {
            match config.validate() {
                Err(Error::InvalidConfig(message)) => {
                    assert!(message.contains(want), "{message:?} does not say {want:?}");
                }
                other => panic!("{config:?}: {other:?}"),
            }
        }
    }
}
