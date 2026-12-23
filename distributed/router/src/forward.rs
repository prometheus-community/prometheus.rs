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

//! Arrow Flight shard forwarding with per-peer connection pooling.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::FlightData;
use arrow_flight::flight_service_client::FlightServiceClient;
use prometheus_ingest::{
    DEFAULT_MAX_CANONICAL_BATCH_BYTES, IngestError, TENANT_HEADER, compact_record_batch,
    encode_canonical_flight_data,
};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};

use crate::Peer;

/// Default connect and per-request timeout for Arrow Flight forwarding to `prom-ingester`.
pub const DEFAULT_FORWARD_TIMEOUT: Duration = Duration::from_secs(10);

/// Default interval between HTTP/2 keepalive pings on pooled ingester channels.
const DEFAULT_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Default timeout waiting for an HTTP/2 keepalive acknowledgment before treating a peer as dead.
const DEFAULT_HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// gRPC metadata header set by `prometheus-ingest`'s `IngestError::grpc_status` for
/// `PayloadTooLarge` responses (disambiguating 413 from `RateLimited` 429 on `ResourceExhausted`).
const GRPC_PAYLOAD_LIMIT_HEADER: &str = "x-prometheus-max-batch-bytes";

/// Validates a plaintext `http://` Arrow Flight `prom-ingester` endpoint URI.
///
/// Rejects malformed URIs, missing schemes (such as `127.0.0.1:9095`), empty hosts, and `https://`
/// (workspace `tonic` is built without TLS, so `https://` would silently write in plaintext).
pub fn validate_ingester_endpoint(endpoint: &str) -> Result<(), IngestError> {
    parse_ingester_endpoint(endpoint).map(|_| ())
}

fn parse_ingester_endpoint(endpoint: &str) -> Result<Endpoint, IngestError> {
    let ep = Endpoint::from_shared(endpoint.to_owned()).map_err(|e| {
        IngestError::InvalidConfig(format!("invalid ingester endpoint {endpoint:?}: {e}"))
    })?;
    match ep.uri().scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case("http") => {}
        Some(scheme) if scheme.eq_ignore_ascii_case("https") => {
            return Err(IngestError::InvalidConfig(format!(
                "invalid ingester endpoint {endpoint:?}: https:// is not supported (TLS is not enabled); use http://"
            )));
        }
        Some(other) => {
            return Err(IngestError::InvalidConfig(format!(
                "invalid ingester endpoint {endpoint:?}: unsupported scheme {other:?}, expected http://"
            )));
        }
        None => {
            return Err(IngestError::InvalidConfig(format!(
                "invalid ingester endpoint {endpoint:?}: missing http:// scheme"
            )));
        }
    }
    if ep.uri().host().is_none_or(str::is_empty) {
        return Err(IngestError::InvalidConfig(format!(
            "invalid ingester endpoint {endpoint:?}: missing host"
        )));
    }
    Ok(ep)
}

/// Async transport seam sending one partitioned canonical `chunk_hot_variant_v1` batch to a peer.
pub trait ShardForwarder: Send + Sync {
    /// Forwards `batch` belonging to `tenant_id` to `peer` and returns the acknowledged written
    /// sample count.
    fn forward<'a>(
        &'a self,
        peer: &'a Peer,
        tenant_id: &'a str,
        batch: RecordBatch,
    ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + 'a>>;
}

/// Pooled tonic Arrow Flight `do_put` forwarder maintaining one multiplexed HTTP/2 [`Channel`] per
/// `prom-ingester` endpoint.
#[derive(Debug)]
pub struct FlightForwarder {
    timeout: Duration,
    max_batch_bytes: usize,
    channels: RwLock<HashMap<String, Channel>>,
}

impl Default for FlightForwarder {
    fn default() -> Self {
        Self::new(DEFAULT_FORWARD_TIMEOUT)
    }
}

impl FlightForwarder {
    /// Creates a [`FlightForwarder`] with per-RPC and connect timeout `timeout`.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            max_batch_bytes: DEFAULT_MAX_CANONICAL_BATCH_BYTES,
            channels: RwLock::new(HashMap::new()),
        }
    }

    /// Sets the maximum encoded canonical Flight batch size sent to a peer before splitting.
    ///
    /// Defaults to [`DEFAULT_MAX_CANONICAL_BATCH_BYTES`] (32 MiB).
    pub fn with_max_batch_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_batch_bytes must be greater than 0".to_owned(),
            ));
        }
        self.max_batch_bytes = max_bytes;
        Ok(self)
    }

    fn channel(&self, endpoint: &str) -> Result<Channel, IngestError> {
        if let Some(ch) = self
            .channels
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(endpoint)
            .cloned()
        {
            return Ok(ch);
        }

        let ep = parse_ingester_endpoint(endpoint)?
            .connect_timeout(self.timeout)
            .timeout(self.timeout)
            .http2_keep_alive_interval(DEFAULT_HTTP2_KEEPALIVE_INTERVAL)
            .keep_alive_timeout(DEFAULT_HTTP2_KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true);

        // Create one lazy `Channel` under the write lock so concurrent callers share a single
        // dial instead of bursting connections; tonic's `Channel` reconnects automatically on
        // transport errors without needing eager eviction.
        let mut map = self
            .channels
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(map
            .entry(endpoint.to_owned())
            .or_insert_with(|| ep.connect_lazy())
            .clone())
    }
}

impl ShardForwarder for FlightForwarder {
    fn forward<'a>(
        &'a self,
        peer: &'a Peer,
        tenant_id: &'a str,
        batch: RecordBatch,
    ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + 'a>> {
        Box::pin(async move {
            let frames = encode_bounded_flight_chunks(tenant_id, &batch, self.max_batch_bytes)?;
            let channel = self.channel(&peer.endpoint)?;
            let mut client = FlightServiceClient::new(channel);
            // `Endpoint::timeout` only bounds waiting for initial response headers, whereas
            // `CanonicalFlightService::do_put` returns headers immediately and runs ingestion while
            // the client drains the ack stream. Wrap the whole call to bound stuck ingesters.
            match tokio::time::timeout(
                self.timeout,
                send_flight_frames(
                    &mut client,
                    tenant_id,
                    frames,
                    self.max_batch_bytes,
                    self.timeout,
                ),
            )
            .await
            {
                Ok(inner) => inner,
                Err(_) => Err(IngestError::Unavailable(format!(
                    "forwarding to ingester {} ({}) timed out after {:?}",
                    peer.id, peer.endpoint, self.timeout
                ))),
            }
        })
    }
}

fn flight_data_wire_upper_bound(msg: &FlightData) -> usize {
    let desc_bytes = msg.flight_descriptor.as_ref().map_or(0, |d| {
        let path_bytes: usize = d.path.iter().map(|p| p.len().saturating_add(6)).sum();
        d.cmd.len().saturating_add(path_bytes).saturating_add(16)
    });
    desc_bytes
        .saturating_add(msg.data_header.len())
        .saturating_add(msg.app_metadata.len())
        .saturating_add(msg.data_body.len())
        .saturating_add(24)
}

fn frames_fit_limit(frames: &[FlightData], max_batch_bytes: usize) -> bool {
    let ipc_total = frames.iter().fold(0usize, |acc, f| {
        acc.saturating_add(f.data_header.len())
            .saturating_add(f.data_body.len())
    });
    ipc_total <= max_batch_bytes
        && frames
            .iter()
            .all(|f| flight_data_wire_upper_bound(f) <= max_batch_bytes)
}

fn encode_bounded_flight_chunks(
    tenant_id: &str,
    batch: &RecordBatch,
    max_batch_bytes: usize,
) -> Result<Vec<FlightData>, IngestError> {
    let initial = encode_canonical_flight_data(tenant_id, batch)?;
    if frames_fit_limit(&initial, max_batch_bytes) {
        return Ok(initial);
    }

    let total_rows = batch.num_rows();
    if total_rows <= 1 {
        return Err(IngestError::PayloadTooLarge {
            limit: max_batch_bytes,
        });
    }

    // Split and validate every piece before transmitting so an unsplittable single row fails
    // cleanly with 413 without partially writing earlier rows.
    let mut out = Vec::new();
    let mid = total_rows / 2;
    let mut stack = vec![(mid, total_rows - mid), (0, mid)];
    while let Some((start, len)) = stack.pop() {
        let compacted = compact_record_batch(&batch.slice(start, len))?;
        let frames = encode_canonical_flight_data(tenant_id, &compacted)?;
        if frames_fit_limit(&frames, max_batch_bytes) {
            out.extend(frames);
        } else if len <= 1 {
            return Err(IngestError::PayloadTooLarge {
                limit: max_batch_bytes,
            });
        } else {
            let half = len / 2;
            stack.push((start + half, len - half));
            stack.push((start, half));
        }
    }
    Ok(out)
}

async fn send_flight_frames(
    client: &mut FlightServiceClient<Channel>,
    tenant_id: &str,
    frames: Vec<FlightData>,
    max_batch_bytes: usize,
    timeout: Duration,
) -> Result<u64, IngestError> {
    let mut request = Request::new(futures_util::stream::iter(frames));
    if let Ok(val) = tenant_id.parse() {
        request.metadata_mut().insert(TENANT_HEADER, val);
    }
    request.set_timeout(timeout);

    let response = client
        .do_put(request)
        .await
        .map_err(|s| map_flight_status(s, max_batch_bytes))?;
    let mut acks = response.into_inner();
    let mut total_written = 0u64;
    while let Some(ack) = acks
        .message()
        .await
        .map_err(|s| map_flight_status(s, max_batch_bytes))?
    {
        if ack.app_metadata.len() == 8 {
            let bytes: [u8; 8] = ack.app_metadata.as_ref().try_into().expect("checked len 8");
            total_written = total_written.saturating_add(u64::from_le_bytes(bytes));
        }
    }
    Ok(total_written)
}

fn map_flight_status(status: Status, max_batch_bytes: usize) -> IngestError {
    match status.code() {
        Code::ResourceExhausted => {
            if let Some(limit) = status
                .metadata()
                .get(GRPC_PAYLOAD_LIMIT_HEADER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&limit| limit > 0)
            {
                return IngestError::PayloadTooLarge { limit };
            }
            IngestError::RateLimited(status.message().to_owned())
        }
        // Tonic returns `OutOfRange` when a received frame exceeds `max_decoding_message_size`.
        // Map it to 413 instead of 503 so clients do not retry poison pills.
        Code::OutOfRange => IngestError::PayloadTooLarge {
            limit: max_batch_bytes,
        },
        // Match `prometheus-ingest` canonical Flight client status mapping: tonic uses `Cancelled`
        // and `Unknown` for transport failures and client-side disconnects.
        Code::Unavailable
        | Code::DeadlineExceeded
        | Code::Aborted
        | Code::Cancelled
        | Code::Unknown => IngestError::Unavailable(status.message().to_owned()),
        Code::InvalidArgument => IngestError::InvalidRequest(status.message().to_owned()),
        Code::FailedPrecondition | Code::AlreadyExists | Code::NotFound => {
            IngestError::InvalidRequest(format!("{}: {}", status.code(), status.message()))
        }
        // Preserve `Code::Internal` and other permanent gRPC failures as non-retryable internal
        // errors (HTTP 500 / gRPC Internal) instead of turning them into retryable 503s.
        _ => IngestError::Internal(format!("{}: {}", status.code(), status.message())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_flight_status_preserves_permanent_internal_and_payload_limit_errors() {
        let too_large = map_flight_status(
            IngestError::PayloadTooLarge { limit: 16 * 1024 }.grpc_status(),
            DEFAULT_MAX_CANONICAL_BATCH_BYTES,
        );
        assert!(matches!(
            too_large,
            IngestError::PayloadTooLarge { limit: 16_384 }
        ));

        let rate_limited = map_flight_status(
            IngestError::RateLimited("disk 85%".to_owned()).grpc_status(),
            DEFAULT_MAX_CANONICAL_BATCH_BYTES,
        );
        assert!(matches!(rate_limited, IngestError::RateLimited(_)));

        let out_of_range = map_flight_status(Status::out_of_range("message too large"), 65_536);
        assert!(matches!(
            out_of_range,
            IngestError::PayloadTooLarge { limit: 65_536 }
        ));

        let from_invalid_cfg = map_flight_status(
            IngestError::InvalidConfig("bad ingester config".to_owned()).grpc_status(),
            DEFAULT_MAX_CANONICAL_BATCH_BYTES,
        );
        assert!(matches!(from_invalid_cfg, IngestError::Internal(_)));
        assert_eq!(from_invalid_cfg.http_status_code(), 500);
        assert_eq!(from_invalid_cfg.grpc_status().code(), Code::Internal);

        let from_internal = map_flight_status(
            IngestError::Internal("corrupt chunk".to_owned()).grpc_status(),
            DEFAULT_MAX_CANONICAL_BATCH_BYTES,
        );
        assert!(matches!(from_internal, IngestError::Internal(_)));

        for retryable in [
            Status::unavailable("draining"),
            Status::deadline_exceeded("timeout"),
            Status::aborted("aborted"),
            Status::cancelled("reset"),
            Status::unknown("transport error"),
        ] {
            let mapped = map_flight_status(retryable, DEFAULT_MAX_CANONICAL_BATCH_BYTES);
            assert!(
                matches!(mapped, IngestError::Unavailable(_)),
                "expected Unavailable, got {mapped:?}"
            );
        }

        let invalid_arg = map_flight_status(
            IngestError::InvalidRequest("bad schema".to_owned()).grpc_status(),
            DEFAULT_MAX_CANONICAL_BATCH_BYTES,
        );
        assert!(matches!(invalid_arg, IngestError::InvalidRequest(_)));
    }

    #[test]
    fn validate_ingester_endpoint_requires_http_scheme_and_host() {
        for valid in [
            "http://127.0.0.1:9095",
            "http://[::1]:9095",
            "http://prom-ingester-0.prom-ingester-headless:9095",
            "HTTP://10.0.0.1:9095",
        ] {
            assert!(
                validate_ingester_endpoint(valid).is_ok(),
                "expected {valid:?} to be valid"
            );
        }

        for invalid in [
            "127.0.0.1:9095",
            "localhost:9095",
            "https://127.0.0.1:9095",
            "HTTPS://ingester-0:9095",
            "not a url",
            "http://",
            "http:///path",
            "grpc://127.0.0.1:9095",
        ] {
            let err = validate_ingester_endpoint(invalid).unwrap_err();
            assert!(
                matches!(err, IngestError::InvalidConfig(_)),
                "expected InvalidConfig for {invalid:?}, got {err:?}"
            );
        }
    }
}
