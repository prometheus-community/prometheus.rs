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
    /// Write requests hold all of
    /// [`IngesterConfig::max_request_bytes`](crate::IngesterConfig::max_request_bytes), and none
    /// was freed within [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout).
    #[error("write requests use all of the {limit} bytes of request memory, retry later")]
    RequestMemoryFull {
        /// Bytes of request memory, without the pooled decoders.
        limit: usize,
    },
    /// The requests of one tenant hold all of
    /// [`IngesterConfig::max_tenant_request_bytes`](crate::IngesterConfig::max_tenant_request_bytes).
    #[error(
        "write requests of tenant {tenant_id:?} use all of its {limit} bytes of request memory, \
         retry later"
    )]
    TenantRequestMemoryFull {
        /// The tenant.
        tenant_id: String,
        /// Bytes of request memory one tenant may hold.
        limit: usize,
    },
    /// All [`IngesterConfig::max_concurrent_decodes`](crate::IngesterConfig::max_concurrent_decodes)
    /// slots stayed busy for [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout).
    #[error("all decoders are busy, retry later")]
    DecodersBusy,
    /// One request needs more request memory than a tenant may hold, so it can never be
    /// admitted.
    #[error(
        "the request needs {bytes} bytes of request memory, more than the {limit} bytes one tenant may hold"
    )]
    RequestTooLarge {
        /// Bytes the request needs.
        bytes: usize,
        /// Bytes of request memory one tenant may hold.
        limit: usize,
    },
    /// Reading the request body took longer than
    /// [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout).
    #[error("reading the request body took longer than {0:?}")]
    BodyTimeout(std::time::Duration),
    /// The ingester was [closed](crate::Ingester::close) for shutdown and accepts no more writes.
    #[error("the ingester is shutting down and accepts no more writes")]
    Closed,
    /// The ingester has not finished starting and accepts no writes yet.
    #[error("the ingester is not ready to accept writes yet")]
    NotReady,
    /// A header of a write request is malformed.
    #[error("{0}")]
    InvalidHeader(String),
    /// Reading the request body failed, for example because the client went away.
    #[error("reading the request body failed: {0}")]
    BodyRead(String),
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
    /// So limits of the whole ingester return 503: full memory of all tenants, full local parts,
    /// cuts that fell behind, and shutdown. They pass once cuts or uploads catch up, and the
    /// sender, or a router, can write elsewhere meanwhile. Limits of one tenant return 429: its
    /// sample memory, its share of memory, and the number of tenants. Senders that do not retry
    /// 429 drop those writes, as they do for the rate limits of other Remote Write receivers.
    ///
    /// A tenant's series limit returns 400: retrying cannot help until series go idle, and would
    /// stall the sender's whole queue.
    #[must_use]
    pub fn http_status_code(&self) -> u16 {
        use prometheus_storage::Error as S;
        match self {
            Self::InvalidTenant { .. } | Self::InvalidHeader(_) | Self::BodyRead(_) => 400,
            Self::RequestMemoryFull { .. }
            | Self::TenantRequestMemoryFull { .. }
            | Self::DecodersBusy => 429,
            Self::RequestTooLarge { .. } => 413,
            Self::BodyTimeout(_)
            | Self::FlushBehind { .. }
            | Self::Closed
            | Self::NotReady
            | Self::LocalPartsFull { .. } => 503,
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

    /// Maps the error to the gRPC status of an Arrow Flight write, see [`flight`](crate::flight).
    ///
    /// It follows [`http_status_code`](Self::http_status_code) the way `prom-router` maps gRPC
    /// statuses back to HTTP: 429 becomes `RESOURCE_EXHAUSTED`, 503 `UNAVAILABLE`, other 4xx
    /// `INVALID_ARGUMENT`, and 5xx `INTERNAL`. Only an [`IngestError::PayloadTooLarge`] carries
    /// the limit that makes `prom-router` split its batches, so other 413s, such as one batch with
    /// more samples than a table holds, become `INVALID_ARGUMENT` instead of a retry.
    ///
    /// An error that says what was written despite it, such as [`Error::SeriesLimit`], carries
    /// the written samples in the
    /// [`WRITTEN_SAMPLES_HEADER`](prometheus_ingest::WRITTEN_SAMPLES_HEADER) metadata.
    #[must_use]
    pub fn grpc_status(&self) -> tonic::Status {
        if let Self::Ingest(e) = self {
            return e.grpc_status();
        }
        let message = self.to_string();
        let mut status = match self.http_status_code() {
            429 => tonic::Status::resource_exhausted(message),
            503 => tonic::Status::unavailable(message),
            400..=499 => tonic::Status::invalid_argument(message),
            _ => tonic::Status::internal(message),
        };
        if let Some(written) = self.written() {
            status.metadata_mut().insert(
                prometheus_ingest::WRITTEN_SAMPLES_HEADER,
                tonic::metadata::MetadataValue::from(written.written_samples),
            );
        }
        status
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
            (Error::RequestMemoryFull { limit: 1 }, 429),
            (
                Error::TenantRequestMemoryFull {
                    tenant_id: "a".into(),
                    limit: 1,
                },
                429,
            ),
            (Error::DecodersBusy, 429),
            (Error::RequestTooLarge { bytes: 2, limit: 1 }, 413),
            (Error::BodyTimeout(Duration::from_secs(1)), 503),
            (Error::BodyRead("x".into()), 400),
            (Error::InvalidHeader("x".into()), 400),
            (Error::Closed, 503),
            (Error::NotReady, 503),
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

    #[test]
    fn grpc_status_says_what_was_written() {
        let status = Error::SeriesLimit {
            tenant_id: "a".into(),
            rejected_series: 1,
            rejected_samples: 2,
            written: Rw2ResponseHeaders {
                written_samples: 7,
                ..Rw2ResponseHeaders::default()
            },
        }
        .grpc_status();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let written = status
            .metadata()
            .get(prometheus_ingest::WRITTEN_SAMPLES_HEADER)
            .expect("written samples");
        assert_eq!(written.to_str().unwrap(), "7");

        let status = Error::DecodersBusy.grpc_status();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(
            status
                .metadata()
                .get(prometheus_ingest::WRITTEN_SAMPLES_HEADER)
                .is_none()
        );
    }

    #[test]
    fn maps_to_grpc_statuses_the_way_the_router_maps_them_back() {
        use prometheus_storage::Error as S;
        use tonic::Code;
        const MAX_BATCH_BYTES_HEADER: &str = "x-prometheus-max-batch-bytes";

        let cases = [
            // 429.
            (
                Error::RequestMemoryFull { limit: 1 },
                Code::ResourceExhausted,
            ),
            (Error::DecodersBusy, Code::ResourceExhausted),
            (Error::Storage(S::TooManyTenants), Code::ResourceExhausted),
            // 503.
            (Error::Closed, Code::Unavailable),
            (
                Error::LocalPartsFull { used: 2, limit: 1 },
                Code::Unavailable,
            ),
            (
                Error::BodyTimeout(Duration::from_secs(1)),
                Code::Unavailable,
            ),
            (
                Error::FlushBehind {
                    tenant_id: "a".into(),
                    age: Duration::from_secs(60),
                    limit: Duration::from_secs(30),
                },
                Code::Unavailable,
            ),
            // Other 4xx, and 413s that splitting cannot fix.
            (Error::BodyRead("x".into()), Code::InvalidArgument),
            (Error::Storage(S::SeriesFull), Code::InvalidArgument),
            (
                Error::RequestTooLarge { bytes: 2, limit: 1 },
                Code::InvalidArgument,
            ),
            (Error::Storage(S::AppenderFull), Code::InvalidArgument),
            (
                Error::Storage(S::LimitExceeded("label set size")),
                Code::InvalidArgument,
            ),
            // 5xx.
            (Error::Storage(S::UnknownSeries), Code::Internal),
            (Error::Io(std::io::Error::other("x")), Code::Internal),
            // Ingest errors map themselves.
            (
                Error::Ingest(IngestError::InvalidRequest("x".into())),
                Code::InvalidArgument,
            ),
            (
                Error::Ingest(IngestError::RateLimited("x".into())),
                Code::ResourceExhausted,
            ),
        ];
        for (error, code) in cases {
            let status = error.grpc_status();
            assert_eq!(status.code(), code, "{error}");
            assert!(
                status.metadata().get(MAX_BATCH_BYTES_HEADER).is_none(),
                "{error}"
            );
            assert!(
                status
                    .metadata()
                    .get(prometheus_ingest::WRITTEN_SAMPLES_HEADER)
                    .is_none(),
                "{error}"
            );
        }

        // Only a batch over the limit names it, so that `prom-router` splits its batches.
        let status = Error::Ingest(IngestError::PayloadTooLarge { limit: 4096 }).grpc_status();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(
            status.metadata().get(MAX_BATCH_BYTES_HEADER).unwrap(),
            "4096"
        );
    }
}
