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

//! Ingester errors and their HTTP status codes.

use std::path::PathBuf;
use std::time::Duration;

use prometheus_ingest::{IngestError, Rw2ResponseHeaders};
use thiserror::Error;

/// Errors returned by [`Ingester`](crate::Ingester).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// The tenant ID of a request is not usable, see
    /// [`validate_tenant_id`](crate::validate_tenant_id).
    #[error("invalid tenant ID {tenant_id:?}: {reason}")]
    InvalidTenant {
        /// The rejected tenant ID.
        tenant_id: String,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// The [`IngesterConfig`](crate::IngesterConfig) is invalid.
    #[error("invalid ingester config: {0}")]
    InvalidConfig(String),
    /// Local parts take up [`IngesterConfig::max_local_bytes`](crate::IngesterConfig::max_local_bytes)
    /// or more, so new samples are rejected until parts are removed.
    #[error("local parts use {used} bytes, reaching the limit of {limit} bytes")]
    LocalPartsFull {
        /// Bytes of local parts on disk.
        used: u64,
        /// The configured limit.
        limit: u64,
    },
    /// Tables use three quarters of
    /// [`TenantLimits::max_total_bytes`](prometheus_storage::TenantLimits::max_total_bytes), and
    /// this tenant uses more than an equal share of it, so it is rejected before tenants that use
    /// less.
    #[error(
        "memory is low and tenant {tenant_id:?} uses {used} bytes, more than its share of \
         {share} bytes, retry later"
    )]
    TenantOverShare {
        /// The tenant.
        tenant_id: String,
        /// Bytes of samples and series the tenant uses.
        used: usize,
        /// Bytes of an equal share.
        share: usize,
    },
    /// Some of the tenant's samples were acknowledged longer ago than
    /// [`IngesterConfig::unflushed_age_limit`](crate::IngesterConfig::unflushed_age_limit) and
    /// are still not in a part, so new ones are rejected until cuts catch up.
    #[error(
        "samples of tenant {tenant_id:?} have waited {age:?} to be written to a part, more than \
         {limit:?}, retry later"
    )]
    FlushBehind {
        /// The tenant.
        tenant_id: String,
        /// How long the oldest unwritten samples may have waited.
        age: Duration,
        /// The configured limit.
        limit: Duration,
    },
    /// Some series of a request are new and do not fit in the tenant's
    /// [`Limits::max_series_bytes`](prometheus_storage::Limits::max_series_bytes). The samples
    /// of the other series were committed, as `written` says.
    #[error(
        "{rejected_series} series of tenant {tenant_id:?} with {rejected_samples} samples were \
         rejected because the tenant reached its series memory limit; the other samples were \
         written"
    )]
    SeriesLimit {
        /// The tenant.
        tenant_id: String,
        /// Series rejected.
        rejected_series: usize,
        /// Samples of those series.
        rejected_samples: usize,
        /// What was written, for the Remote Write 2.0 response headers.
        written: Rw2ResponseHeaders,
    },
    /// The ingester was [closed](crate::Ingester::close) for shutdown and accepts no more writes.
    #[error("the ingester is shutting down and accepts no more writes")]
    Closed,
    /// Another ingester, possibly in another process, has the data directory open.
    #[error("data directory is in use by another ingester: {0} is locked")]
    DataDirLocked(PathBuf),
    /// A file in the data directory that the ingester relies on is not what it expects, such as a
    /// corrupted sequence high-water mark.
    #[error("unexpected file in the data directory: {0}")]
    UnexpectedFile(PathBuf),
    /// [`Ingester::remove_part`](crate::Ingester::remove_part) was given a part that is not a
    /// listed part of this ingester, such as one of another ingester or one whose path was
    /// changed.
    #[error("not a local part of this ingester: {0}")]
    UnknownPart(PathBuf),
    /// Decoding a Remote Write request failed.
    #[error(transparent)]
    Ingest(#[from] IngestError),
    /// Committing samples to memory or building a batch failed.
    #[error(transparent)]
    Storage(#[from] prometheus_storage::Error),
    /// Writing a `.vortex` part failed.
    #[error(transparent)]
    Vortex(#[from] prometheus_vortex::Error),
    /// Local filesystem I/O failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A blocking task panicked or was cancelled.
    #[error("background task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
}

/// Convenience result alias for [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// Maps the error to the HTTP status code of a Remote Write response.
    ///
    /// Remote Write 2.0 senders must retry 5xx responses and may retry 429, and drop the request
    /// on other 4xx responses, except that a 415 may be retried with another protocol. Prometheus
    /// retries 429 only with `retry_on_http_429`, which is off by default.
    ///
    /// So rejections that pass once cuts or uploads catch up return 503: full memory of all
    /// tenants, full local parts, shutdown, and a tenant whose samples wait too long for a part,
    /// because cuts fail or fall behind. The sender, or a router, can write elsewhere meanwhile.
    /// Limits that a tenant's own writes reach return 429: its sample memory, its share of memory,
    /// and [`max_tenants`](prometheus_storage::TenantLimits::max_tenants). That last one caps the
    /// tenants of the whole ingester, but a cut does not lift it, because a tenant's slot is freed
    /// only once its series are idle. Senders that do not retry 429 drop those writes, as they do
    /// for the rate limits of other Remote Write receivers.
    ///
    /// A tenant's series limit returns 400: retrying cannot help until series go idle, and would
    /// stall the sender's whole queue.
    #[must_use]
    pub fn http_status_code(&self) -> u16 {
        use prometheus_storage::Error as S;
        match self {
            Self::InvalidTenant { .. } => 400,
            Self::FlushBehind { .. } | Self::Closed | Self::LocalPartsFull { .. } => 503,
            Self::TenantOverShare { .. } => 429,
            Self::SeriesLimit { .. } => 400,
            Self::Ingest(e) => e.http_status_code(),
            Self::Storage(e) => match e {
                S::TotalFull => 503,
                S::SamplesFull | S::TooManyTenants => 429,
                // One request has more samples than a table can hold, or a label set larger than
                // 4 GiB, so retrying cannot help. Running out of series references needs about
                // 4 billion series, which no tenant's series memory holds.
                S::AppenderFull | S::LimitExceeded(_) => 413,
                S::SeriesFull
                | S::EmptyMetricName
                | S::InvalidBatch(_)
                | S::SeriesIdCollision { .. } => 400,
                _ => 500,
            },
            _ => 500,
        }
    }

    /// Returns what was written despite the error, for the Remote Write 2.0 response headers.
    #[must_use]
    pub fn written(&self) -> Option<Rw2ResponseHeaders> {
        match self {
            Self::SeriesLimit { written, .. } => Some(*written),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_to_remote_write_status_codes() {
        use prometheus_storage::Error as S;
        let cases = [
            (
                Error::InvalidTenant {
                    tenant_id: "a/b".into(),
                    reason: "",
                },
                400,
            ),
            (Error::Ingest(IngestError::InvalidRequest("x".into())), 400),
            (
                Error::Ingest(IngestError::UnsupportedContentType("x".into())),
                415,
            ),
            (Error::LocalPartsFull { used: 2, limit: 1 }, 503),
            (Error::Closed, 503),
            (Error::Storage(S::SamplesFull), 429),
            (Error::Storage(S::SeriesFull), 400),
            (
                Error::TenantOverShare {
                    tenant_id: "a".into(),
                    used: 2,
                    share: 1,
                },
                429,
            ),
            (
                Error::FlushBehind {
                    tenant_id: "a".into(),
                    age: Duration::from_secs(60),
                    limit: Duration::from_secs(30),
                },
                503,
            ),
            (
                Error::SeriesLimit {
                    tenant_id: "a".into(),
                    rejected_series: 1,
                    rejected_samples: 1,
                    written: Rw2ResponseHeaders::default(),
                },
                400,
            ),
            (Error::Storage(S::TotalFull), 503),
            (Error::Storage(S::TooManyTenants), 429),
            (Error::Storage(S::AppenderFull), 413),
            (Error::Storage(S::LimitExceeded("label set size")), 413),
            (Error::Storage(S::InvalidBatch("x".into())), 400),
            (Error::Storage(S::UnknownSeries), 500),
            (Error::Io(std::io::Error::other("x")), 500),
        ];
        for (error, code) in cases {
            assert_eq!(error.http_status_code(), code, "{error}");
        }
    }
}
