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
    /// [`SchemaConfig`](prometheus_schema::SchemaConfig) also configures the in-memory tables.
    pub rw2: Rw2Config,
    /// Memory limits of the in-memory tables, per tenant and for all tenants together.
    pub limits: TenantLimits,
    /// How often committed samples are cut into a local part. Samples that are acknowledged but
    /// not yet cut are lost on a crash, so this bounds the data loss.
    pub part_interval: Duration,
    /// Writes are rejected with HTTP 429 once local parts take up this many bytes.
    pub max_local_bytes: u64,
    /// Tenant of requests without a tenant header.
    pub default_tenant_id: String,
    /// Compression of local parts.
    pub preset: CompressionPreset,
    /// Memory of write requests that are being read and decoded, together. Includes the pooled
    /// decoders, [`DECODER_RETAINED_BYTES`] each for [`max_concurrent_decodes`] of them.
    ///
    /// A request reserves its compressed size before its body is read, and the memory decoding it
    /// is expected to use before it is decoded, estimated from the decompressed size its header
    /// declares. The decoder rejects requests whose decompressed bytes or expanded labels would
    /// exceed what was reserved; such a request is decoded again with four times as much reserved,
    /// up to [`Rw2Config::max_decoded_bytes`], [`Rw2Config::max_expanded_label_bytes`], and
    /// [`max_tenant_request_bytes`](Self::max_tenant_request_bytes).
    /// A request that cannot reserve its memory within [`queue_timeout`] returns 429.
    ///
    /// [`max_concurrent_decodes`]: Self::max_concurrent_decodes
    /// [`queue_timeout`]: Self::queue_timeout
    pub max_request_bytes: usize,
    /// Part of [`max_request_bytes`](Self::max_request_bytes) that the requests of one tenant may
    /// hold together, so that a few slow or large requests of one tenant cannot block all others.
    /// A request that needs more than this on its own returns 413.
    pub max_tenant_request_bytes: usize,
    /// Most requests that are decoded and committed at the same time. Decoding is CPU-bound, so
    /// more requests than cores do not add throughput. Requests take a slot only after their body
    /// is read.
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
}

/// Default [`IngesterConfig::part_interval`].
pub const DEFAULT_PART_INTERVAL: Duration = Duration::from_secs(10);
/// Default [`IngesterConfig::max_local_bytes`], 10 GiB.
pub const DEFAULT_MAX_LOCAL_BYTES: u64 = 10 << 30;
/// Default [`IngesterConfig::default_tenant_id`], matching Cortex and Mimir with multi-tenancy off.
pub const DEFAULT_TENANT_ID: &str = "anonymous";
/// Default memory of the ingester, see [`IngesterConfig::set_memory_bytes`], 1 GiB.
pub const DEFAULT_MEMORY_BYTES: usize = 1 << 30;
/// Default [`IngesterConfig::body_timeout`], matching the default `remote_timeout` of Prometheus.
pub const DEFAULT_BODY_TIMEOUT: Duration = Duration::from_secs(30);
/// Default [`IngesterConfig::queue_timeout`].
pub const DEFAULT_QUEUE_TIMEOUT: Duration = Duration::from_secs(1);
/// Default [`Limits::max_table_samples`].
const DEFAULT_TABLE_SAMPLES: usize = 4 << 20;
/// Memory one pooled decoder keeps between requests, which
/// [`IngesterConfig::max_request_bytes`] includes.
pub const DECODER_RETAINED_BYTES: usize = crate::admission::DECODER_RETAINED_BYTES;
/// Memory building one part is expected to use per sample of its table, for the built batch and
/// for compressing it: 16 bytes of timestamp and value in the batch, and as much again for sorting
/// and for vortex's compression buffers. Parts are built one at a time.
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
            limits: TenantLimits::new(0, 1_000, per_tenant),
            part_interval: DEFAULT_PART_INTERVAL,
            max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
            default_tenant_id: DEFAULT_TENANT_ID.to_owned(),
            preset: CompressionPreset::default(),
            max_request_bytes: 0,
            max_tenant_request_bytes: 0,
            max_concurrent_decodes: 0,
            body_timeout: DEFAULT_BODY_TIMEOUT,
            queue_timeout: DEFAULT_QUEUE_TIMEOUT,
            cut_threads: default_cut_threads(),
        };
        config.set_memory_bytes(DEFAULT_MEMORY_BYTES);
        config
    }

    /// Splits `bytes` of memory between requests, building parts, and in-memory tables:
    ///
    /// - A quarter goes to [`max_request_bytes`](Self::max_request_bytes), of which one tenant may
    ///   hold half.
    /// - [`build_bytes`](Self::build_bytes) is kept for building one part.
    /// - The rest goes to the tables of all tenants, of which one tenant may use half for samples
    ///   and a quarter for series.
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
            .saturating_sub(self.build_bytes());
        self.limits.max_total_bytes = tables;
        self.limits.per_tenant.max_sample_bytes = tables / 2;
        self.limits.per_tenant.max_series_bytes = tables / 4;
    }

    /// Memory building one part is expected to use: [`BUILD_BYTES_PER_SAMPLE`] for each of the
    /// [`Limits::max_table_samples`] of a table.
    #[must_use]
    pub fn build_bytes(&self) -> usize {
        self.limits
            .per_tenant
            .max_table_samples
            .saturating_mul(BUILD_BYTES_PER_SAMPLE)
    }

    /// Memory the ingester is expected to use at most: the tables of all tenants, the requests
    /// being read and decoded, and building one part.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.limits
            .max_total_bytes
            .saturating_add(self.max_request_bytes)
            .saturating_add(self.build_bytes())
    }

    /// Memory of the decoders kept between requests, one per decode slot.
    pub(crate) fn pooled_decoder_bytes(&self) -> usize {
        self.max_concurrent_decodes
            .saturating_mul(DECODER_RETAINED_BYTES)
    }

    /// Checks the configuration for values the ingester cannot run with.
    pub fn validate(&self) -> Result<()> {
        if self.data_dir.as_os_str().is_empty() {
            return Err(Error::InvalidConfig(
                "data_dir must not be empty".to_owned(),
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
        if self.limits.max_total_bytes == 0 {
            return Err(Error::InvalidConfig(format!(
                "no memory is left for samples and series after {} bytes for requests and {} \
                 bytes for building a part",
                self.max_request_bytes,
                self.build_bytes()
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
        let per_tenant = &self.limits.per_tenant;
        let tenant_bytes = per_tenant
            .max_sample_bytes
            .saturating_add(per_tenant.max_series_bytes);
        if tenant_bytes > self.limits.max_total_bytes {
            return Err(Error::InvalidConfig(format!(
                "the samples and series of one tenant may use {tenant_bytes} bytes, more than the \
                 {} bytes of all tenants",
                self.limits.max_total_bytes
            )));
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

    #[test]
    fn default_config_is_valid() {
        IngesterConfig::new("data").validate().unwrap();
    }

    #[test]
    fn memory_is_split_between_requests_builds_and_tables() {
        let config = IngesterConfig::new("data");
        assert_eq!(config.memory_bytes(), DEFAULT_MEMORY_BYTES);
        assert_eq!(config.max_request_bytes, 256 << 20);
        assert_eq!(config.max_tenant_request_bytes, 128 << 20);
        assert_eq!(config.build_bytes(), 128 << 20);
        assert_eq!(config.limits.max_total_bytes, 640 << 20);
        assert_eq!(config.limits.per_tenant.max_sample_bytes, 320 << 20);
        assert_eq!(config.limits.per_tenant.max_series_bytes, 160 << 20);
        assert!(config.pooled_decoder_bytes() <= config.max_request_bytes / 4);

        // Too little memory for a part build leaves nothing for tables.
        let mut small = IngesterConfig::new("data");
        small.set_memory_bytes(128 << 20);
        assert!(matches!(small.validate(), Err(Error::InvalidConfig(_))));
        small.limits.per_tenant.max_table_samples = 1 << 20;
        small.set_memory_bytes(128 << 20);
        small.validate().unwrap();
        assert_eq!(small.memory_bytes(), 128 << 20);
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
        for config in [
            empty_dir,
            zero_interval,
            zero_bytes,
            zero_decodes,
            tenant_over_requests,
            decoders_over_requests,
            zero_timeout,
            zero_cut_threads,
            bad_tenant,
            tenant_over_total,
        ] {
            assert!(
                matches!(config.validate(), Err(Error::InvalidConfig(_))),
                "{config:?}"
            );
        }
    }
}
