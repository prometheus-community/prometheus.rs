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

//! Error types for ingestion framing, decoding, and Arrow batch assembly.

use thiserror::Error;

use crate::rw2::DecodeLimit;

/// gRPC metadata header carrying the exceeded byte limit for [`IngestError::PayloadTooLarge`].
///
/// Both `PayloadTooLarge` and `RateLimited` map to `RESOURCE_EXHAUSTED` on the wire so `IngestAPI`
/// Flight clients use this header to recover a non-retryable 413 instead of a retryable 429.
#[cfg(feature = "flight")]
pub(crate) const GRPC_PAYLOAD_LIMIT_HEADER: &str = "x-prometheus-max-batch-bytes";

/// Error returned while validating or decoding an ingestion payload.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum IngestError {
    /// HTTP `Content-Type` is missing, malformed, or unsupported.
    #[error("unsupported content type: {0}")]
    UnsupportedContentType(String),

    /// HTTP `Content-Encoding` is malformed, repeated, or unsupported.
    #[error("unsupported content encoding: {0}")]
    UnsupportedContentEncoding(String),

    /// Compressed or decompressed request payload exceeded the configured byte limit.
    #[error("payload exceeds maximum size of {limit} bytes")]
    PayloadTooLarge {
        /// Configured byte limit that was exceeded.
        limit: usize,
    },

    /// The request can never be written, for example because it holds more samples than one
    /// table of the receiver, but no byte limit says how to split it, unlike
    /// [`PayloadTooLarge`](Self::PayloadTooLarge). Maps to 413, which senders do not retry.
    #[error("request too large: {0}")]
    TooLarge(String),

    /// Decoding needed more than a limit that the caller tightened for this request, below the
    /// configured one, allows. See [`DecodeLimits`](crate::DecodeLimits).
    ///
    /// The request may fit once the caller allows more, so this maps to a retryable 429, unlike
    /// [`PayloadTooLarge`](Self::PayloadTooLarge).
    #[error("{kind} exceeds the limit of {limit} bytes for this request")]
    DecodeLimitExceeded {
        /// The limit that was exceeded.
        kind: DecodeLimit,
        /// Its value for this request.
        limit: usize,
    },

    /// Decompression of a compressed wire payload failed.
    #[error("decompression failed: {0}")]
    Decompress(String),

    /// Protobuf wire decoding failed.
    #[error("protobuf decode failed: {0}")]
    ProtoDecode(String),

    /// Payload violated protocol validation rules (for example invalid symbol index or missing `__name__`).
    #[error("invalid request: {0}")]
    InvalidRequest(String),

    /// Ingestion configuration is invalid (for example invalid or overlapping replica labels).
    #[error("invalid ingest config: {0}")]
    InvalidConfig(String),

    /// Downstream sink rejected the write due to memory, rate, or disk backpressure.
    #[error("ingestion rate limited: {0}")]
    RateLimited(String),

    /// Downstream sink is temporarily unavailable (for example shutting down or unreachable).
    #[error("ingestion service unavailable: {0}")]
    Unavailable(String),

    /// Unexpected internal or downstream failure that callers should not retry blindly.
    #[error("internal ingestion error: {0}")]
    Internal(String),

    /// Canonical schema or batch construction error from [`prometheus_schema`].
    #[error("schema error: {0}")]
    Schema(#[from] prometheus_schema::Error),
}

impl IngestError {
    /// Maps this error to the corresponding HTTP status code for remote-write receivers.
    #[must_use]
    pub const fn http_status_code(&self) -> u16 {
        match self {
            Self::UnsupportedContentType(_) | Self::UnsupportedContentEncoding(_) => 415,
            Self::PayloadTooLarge { .. } | Self::TooLarge(_) => 413,
            Self::RateLimited(_) | Self::DecodeLimitExceeded { .. } => 429,
            Self::Unavailable(_) => 503,
            Self::Decompress(_) | Self::ProtoDecode(_) | Self::InvalidRequest(_) => 400,
            Self::Schema(prometheus_schema::Error::InvalidData(_)) => 400,
            Self::InvalidConfig(_) | Self::Internal(_) | Self::Schema(_) => 500,
        }
    }

    /// Maps this error to the corresponding gRPC [`tonic::Status`] for Arrow Flight receivers,
    /// mirroring [`Self::http_status_code`].
    #[cfg(feature = "flight")]
    #[must_use]
    pub fn grpc_status(&self) -> tonic::Status {
        match self {
            Self::PayloadTooLarge { limit } => {
                let mut status = tonic::Status::resource_exhausted(self.to_string());
                status.metadata_mut().insert(
                    GRPC_PAYLOAD_LIMIT_HEADER,
                    tonic::metadata::MetadataValue::from(*limit as u64),
                );
                status
            }
            Self::RateLimited(_) | Self::DecodeLimitExceeded { .. } => {
                tonic::Status::resource_exhausted(self.to_string())
            }
            Self::Unavailable(_) => tonic::Status::unavailable(self.to_string()),
            Self::UnsupportedContentType(_)
            | Self::UnsupportedContentEncoding(_)
            | Self::Decompress(_)
            | Self::ProtoDecode(_)
            | Self::InvalidRequest(_)
            | Self::TooLarge(_)
            | Self::Schema(prometheus_schema::Error::InvalidData(_)) => {
                tonic::Status::invalid_argument(self.to_string())
            }
            Self::InvalidConfig(_) | Self::Internal(_) | Self::Schema(_) => {
                tonic::Status::internal(self.to_string())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_every_variant_to_expected_http_status_code() {
        let cases = [
            (
                IngestError::UnsupportedContentType("text/plain".into()),
                415,
            ),
            (IngestError::UnsupportedContentEncoding("br".into()), 415),
            (IngestError::PayloadTooLarge { limit: 128 }, 413),
            (
                IngestError::TooLarge("more samples than a table".into()),
                413,
            ),
            (
                IngestError::DecodeLimitExceeded {
                    kind: DecodeLimit::DecodedBytes,
                    limit: 128,
                },
                429,
            ),
            (IngestError::Decompress("corrupt".into()), 400),
            (IngestError::ProtoDecode("bad wire".into()), 400),
            (IngestError::InvalidRequest("missing __name__".into()), 400),
            (IngestError::InvalidConfig("bad config".into()), 500),
            (IngestError::RateLimited("memtable full".into()), 429),
            (IngestError::Unavailable("draining".into()), 503),
            (IngestError::Internal("boom".into()), 500),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidData("empty".into())),
                400,
            ),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidConfig("bad".into())),
                500,
            ),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidSchema("bad".into())),
                500,
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.http_status_code(), expected, "for error: {err}");
        }
    }

    #[cfg(feature = "flight")]
    #[test]
    fn maps_every_variant_to_expected_grpc_status_code() {
        use tonic::Code;

        let cases = [
            (
                IngestError::UnsupportedContentType("text/plain".into()),
                Code::InvalidArgument,
            ),
            (
                IngestError::UnsupportedContentEncoding("br".into()),
                Code::InvalidArgument,
            ),
            (
                IngestError::PayloadTooLarge { limit: 128 },
                Code::ResourceExhausted,
            ),
            (
                IngestError::DecodeLimitExceeded {
                    kind: DecodeLimit::ExpandedLabelBytes,
                    limit: 128,
                },
                Code::ResourceExhausted,
            ),
            (
                IngestError::TooLarge("more samples than a table".into()),
                Code::InvalidArgument,
            ),
            (
                IngestError::Decompress("corrupt".into()),
                Code::InvalidArgument,
            ),
            (
                IngestError::ProtoDecode("bad wire".into()),
                Code::InvalidArgument,
            ),
            (
                IngestError::InvalidRequest("missing __name__".into()),
                Code::InvalidArgument,
            ),
            (
                IngestError::InvalidConfig("bad config".into()),
                Code::Internal,
            ),
            (
                IngestError::RateLimited("memtable full".into()),
                Code::ResourceExhausted,
            ),
            (
                IngestError::Unavailable("draining".into()),
                Code::Unavailable,
            ),
            (IngestError::Internal("boom".into()), Code::Internal),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidData("empty".into())),
                Code::InvalidArgument,
            ),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidConfig("bad".into())),
                Code::Internal,
            ),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidSchema("bad".into())),
                Code::Internal,
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.grpc_status().code(), expected, "for error: {err}");
        }

        let too_large = IngestError::PayloadTooLarge { limit: 128 }.grpc_status();
        assert_eq!(
            too_large
                .metadata()
                .get(GRPC_PAYLOAD_LIMIT_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("128")
        );
        // Clients read a status without the header as retryable.
        for retryable in [
            IngestError::RateLimited("busy".into()),
            IngestError::DecodeLimitExceeded {
                kind: DecodeLimit::DecodedBytes,
                limit: 128,
            },
        ] {
            let status = retryable.grpc_status();
            assert!(status.metadata().get(GRPC_PAYLOAD_LIMIT_HEADER).is_none());
        }
    }
}
