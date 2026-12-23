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
    /// Most write requests that are read and decoded at the same time. Later requests wait without
    /// their bodies being read.
    ///
    /// Each request in flight holds up to [`Rw2Config::max_compressed_bytes`],
    /// [`Rw2Config::max_decoded_bytes`], and [`Rw2Config::max_expanded_label_bytes`], plus the
    /// decoded batch, so this bounds the memory of requests that are not committed yet. Decoding
    /// is CPU-bound, so more requests than cores do not add throughput.
    pub max_inflight_requests: usize,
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

impl IngesterConfig {
    /// Returns the default configuration for parts in `data_dir`.
    ///
    /// The tables of all tenants use at most 1 GiB together, at most 512 MiB of it for one tenant,
    /// and seal after 4 Mi samples. Series idle for 15 minutes are evicted.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        let per_tenant = Limits::new(512 << 20, 4 << 20, 256 << 20)
            .with_series_idle_timeout(Duration::from_secs(15 * 60));
        Self {
            data_dir: data_dir.into(),
            rw2: Rw2Config::default(),
            limits: TenantLimits::new(1 << 30, 1_000, per_tenant),
            part_interval: DEFAULT_PART_INTERVAL,
            max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
            default_tenant_id: DEFAULT_TENANT_ID.to_owned(),
            preset: CompressionPreset::default(),
            max_inflight_requests: default_max_inflight_requests(),
            cut_threads: default_cut_threads(),
        }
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
        if self.max_inflight_requests == 0 {
            return Err(Error::InvalidConfig(
                "max_inflight_requests must be greater than zero".to_owned(),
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

/// Twice the available cores, so that requests that are being read overlap with decoding.
fn default_max_inflight_requests() -> usize {
    std::thread::available_parallelism().map_or(8, |n| n.get() * 2)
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
    fn rejects_invalid_values() {
        let empty_dir = IngesterConfig::new("");
        let mut zero_interval = IngesterConfig::new("data");
        zero_interval.part_interval = Duration::ZERO;
        let mut zero_bytes = IngesterConfig::new("data");
        zero_bytes.max_local_bytes = 0;
        let mut zero_inflight = IngesterConfig::new("data");
        zero_inflight.max_inflight_requests = 0;
        let mut zero_cut_threads = IngesterConfig::new("data");
        zero_cut_threads.cut_threads = 0;
        let mut bad_tenant = IngesterConfig::new("data");
        bad_tenant.default_tenant_id = "a/b".to_owned();
        let mut tenant_over_total = IngesterConfig::new("data");
        tenant_over_total.limits.max_total_bytes = 512 << 20;
        for config in [
            empty_dir,
            zero_interval,
            zero_bytes,
            zero_inflight,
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
