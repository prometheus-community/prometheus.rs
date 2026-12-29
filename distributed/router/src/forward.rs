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

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{FlightData, PutResult};
use futures_util::{Stream, StreamExt};
use prometheus_ingest::{
    DEFAULT_MAX_INGEST_BATCH_BYTES, IngestError, TENANT_HEADER, WRITTEN_SAMPLES_HEADER,
    compact_record_batch, encode_ingest_flight_data,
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

/// Maximum split-and-retry rounds when adapting to a peer with a smaller batch byte limit.
const MAX_LIMIT_ADAPT_RETRIES: usize = 16;

/// Learned per-peer batch size limit.
#[derive(Debug, Clone, Copy)]
enum PeerBatchLimit {
    /// Exact limit reported by the peer via `x-prometheus-max-batch-bytes`; rejects oversized
    /// single rows upfront without an extra RPC.
    Hard(usize),
    /// Soft split target inferred after tonic `OutOfRange`; splits multi-row batches without
    /// rejecting single rows locally before probing the peer.
    SoftTarget(usize),
}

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

/// Error returned by [`ShardForwarder::forward`], preserving any samples already acknowledged by
/// the target peer before the failure (for example when an earlier split chunk succeeded).
#[derive(Debug)]
pub struct ForwardError {
    /// Underlying forwarding or ingester error.
    pub error: IngestError,
    /// Samples acknowledged by the target peer before the failure occurred.
    pub written_samples: u64,
}

impl ForwardError {
    /// Creates a [`ForwardError`] carrying `written_samples` already acknowledged by the peer.
    #[must_use]
    pub const fn with_written(error: IngestError, written_samples: u64) -> Self {
        Self {
            error,
            written_samples,
        }
    }
}

impl From<IngestError> for ForwardError {
    fn from(error: IngestError) -> Self {
        Self {
            error,
            written_samples: 0,
        }
    }
}

impl std::fmt::Display for ForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for ForwardError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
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
    ) -> Pin<Box<dyn Future<Output = Result<u64, ForwardError>> + Send + 'a>>;

    /// Prunes cached per-peer transport state (such as pooled channels and learned batch limits)
    /// for endpoints no longer present in `peers`.
    fn retain_peers(&self, _peers: &[Peer]) {}
}

fn prune_stale_endpoints<V>(map: &RwLock<HashMap<String, V>>, is_live: &impl Fn(&str) -> bool) {
    // Check under a shared read lock first so steady-state batches avoid write-lock contention.
    let has_stale = map
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .any(|ep| !is_live(ep));
    if has_stale {
        map.write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|ep, _| is_live(ep));
    }
}

/// Pooled tonic Arrow Flight `do_put` forwarder maintaining one multiplexed HTTP/2 [`Channel`] per
/// `prom-ingester` endpoint.
#[derive(Debug)]
pub struct FlightForwarder {
    timeout: Duration,
    max_batch_bytes: usize,
    channels: RwLock<HashMap<String, Channel>>,
    peer_limits: RwLock<HashMap<String, PeerBatchLimit>>,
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
            max_batch_bytes: DEFAULT_MAX_INGEST_BATCH_BYTES,
            channels: RwLock::new(HashMap::new()),
            peer_limits: RwLock::new(HashMap::new()),
        }
    }

    /// Sets the maximum encoded canonical Flight batch size sent to a peer before splitting.
    ///
    /// Defaults to [`DEFAULT_MAX_INGEST_BATCH_BYTES`] (32 MiB). If a peer rejects a batch with
    /// a lower limit, the forwarder also adapts and caches that peer's smaller limit automatically.
    pub fn with_max_batch_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_batch_bytes must be greater than 0".to_owned(),
            ));
        }
        self.max_batch_bytes = max_bytes;
        Ok(self)
    }

    fn effective_limits(&self, endpoint: &str) -> (usize, usize) {
        let learned = self
            .peer_limits
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(endpoint)
            .copied();
        match learned {
            Some(PeerBatchLimit::Hard(limit)) => {
                let capped = limit.min(self.max_batch_bytes);
                (capped, capped)
            }
            Some(PeerBatchLimit::SoftTarget(target)) => {
                (target.min(self.max_batch_bytes), self.max_batch_bytes)
            }
            None => (self.max_batch_bytes, self.max_batch_bytes),
        }
    }

    // TODO(bwplotka): #98 Replace or clear cached peer limits from `x-prometheus-max-batch-bytes`
    // response metadata instead of only shrinking via `min`, once `prometheus-ingest` sends it.
    fn record_peer_limit(&self, endpoint: &str, new_limit: PeerBatchLimit) {
        let mut map = self
            .peer_limits
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        match (map.get(endpoint).copied(), new_limit) {
            (_, PeerBatchLimit::Hard(limit)) if limit > 0 && limit < self.max_batch_bytes => {
                let merged = match map.get(endpoint).copied() {
                    Some(PeerBatchLimit::Hard(prev)) => prev.min(limit),
                    _ => limit,
                };
                map.insert(endpoint.to_owned(), PeerBatchLimit::Hard(merged));
            }
            (Some(PeerBatchLimit::Hard(_)), PeerBatchLimit::SoftTarget(_)) => {}
            (Some(PeerBatchLimit::SoftTarget(prev)), PeerBatchLimit::SoftTarget(target))
                if target > 0 && target < self.max_batch_bytes =>
            {
                map.insert(
                    endpoint.to_owned(),
                    PeerBatchLimit::SoftTarget(prev.min(target)),
                );
            }
            (None, PeerBatchLimit::SoftTarget(target))
                if target > 0 && target < self.max_batch_bytes =>
            {
                map.insert(endpoint.to_owned(), PeerBatchLimit::SoftTarget(target));
            }
            _ => {}
        }
    }

    /// Drops cached channels and learned per-peer batch limits for endpoints not in `peers`.
    pub fn retain_peers(&self, peers: &[Peer]) {
        if peers.len() <= 32 {
            let is_live = |ep: &str| peers.iter().any(|p| p.endpoint == ep);
            prune_stale_endpoints(&self.channels, &is_live);
            prune_stale_endpoints(&self.peer_limits, &is_live);
        } else {
            let live: HashSet<&str> = peers.iter().map(|p| p.endpoint.as_str()).collect();
            let is_live = |ep: &str| live.contains(ep);
            prune_stale_endpoints(&self.channels, &is_live);
            prune_stale_endpoints(&self.peer_limits, &is_live);
        }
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
    ) -> Pin<Box<dyn Future<Output = Result<u64, ForwardError>> + Send + 'a>> {
        Box::pin(async move {
            let channel = self.channel(&peer.endpoint)?;
            let mut client = FlightServiceClient::new(channel);
            let deadline = tokio::time::Instant::now() + self.timeout;
            let (mut target_limit, mut hard_limit) = self.effective_limits(&peer.endpoint);
            let mut shrunk_from_out_of_range = false;
            let mut offset = 0usize;
            let mut total_written = 0u64;

            for attempt in 0..=MAX_LIMIT_ADAPT_RETRIES {
                // TODO(bwplotka): #102 Offload compaction and Flight IPC encoding off Tokio worker
                // threads once measured with `benchfmt`.
                let remaining = if offset == 0 {
                    batch.clone()
                } else {
                    // Compact the sliced tail so already-acknowledged rows' buffers are dropped.
                    compact_record_batch(&batch.slice(offset, batch.num_rows() - offset))
                        .map_err(|e| ForwardError::with_written(e, total_written))?
                };
                let encoded =
                    encode_bounded_flight_chunks(tenant_id, &remaining, target_limit, hard_limit)
                        .map_err(|e| ForwardError::with_written(e, total_written))?;
                let remaining_timeout =
                    deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining_timeout.is_zero() {
                    return Err(ForwardError::with_written(
                        IngestError::Unavailable(format!(
                            "forwarding to ingester {} ({}) timed out after {:?}",
                            peer.id, peer.endpoint, self.timeout
                        )),
                        total_written,
                    ));
                }

                // `Endpoint::timeout` only bounds waiting for initial response headers, whereas
                // `IngestFlightService::do_put` returns headers immediately and runs ingestion
                // while the client drains the ack stream. Wrap the whole call under one shared
                // deadline across any adaptive re-splits, updating `round_written` per ack so
                // already-acked chunks are preserved on any subsequent error or timeout.
                let mut round_written = 0u64;
                let send_res = tokio::time::timeout(
                    remaining_timeout,
                    send_flight_frames(
                        &mut client,
                        tenant_id,
                        encoded.frames,
                        hard_limit,
                        remaining_timeout,
                        &mut round_written,
                    ),
                )
                .await;
                total_written = total_written.saturating_add(round_written);

                match send_res {
                    Err(_) => {
                        return Err(ForwardError::with_written(
                            IngestError::Unavailable(format!(
                                "forwarding to ingester {} ({}) timed out after {:?}",
                                peer.id, peer.endpoint, self.timeout
                            )),
                            total_written,
                        ));
                    }
                    Ok(Ok(())) => {
                        if shrunk_from_out_of_range {
                            self.record_peer_limit(
                                &peer.endpoint,
                                PeerBatchLimit::SoftTarget(target_limit),
                            );
                        }
                        return Ok(total_written);
                    }
                    Ok(Err(SendError::Other(err))) => {
                        return Err(ForwardError::with_written(err, total_written));
                    }
                    Ok(Err(SendError::PeerLimit {
                        limit,
                        acked_chunks,
                    })) => {
                        self.record_peer_limit(&peer.endpoint, PeerBatchLimit::Hard(limit));
                        let acked_rows: usize = encoded
                            .chunks
                            .iter()
                            .take(acked_chunks)
                            .map(|c| c.row_len)
                            .sum();
                        let remaining_rows = remaining.num_rows().saturating_sub(acked_rows);
                        if attempt == MAX_LIMIT_ADAPT_RETRIES
                            || limit == 0
                            || limit >= hard_limit
                            || remaining_rows <= 1
                        {
                            return Err(ForwardError::with_written(
                                IngestError::PayloadTooLarge { limit },
                                total_written,
                            ));
                        }
                        offset = offset.saturating_add(acked_rows);
                        hard_limit = limit;
                        target_limit = target_limit.min(limit);
                        shrunk_from_out_of_range = false;
                    }
                    Ok(Err(SendError::FrameTooLarge { acked_chunks })) => {
                        let acked_rows: usize = encoded
                            .chunks
                            .iter()
                            .take(acked_chunks)
                            .map(|c| c.row_len)
                            .sum();
                        let remaining_rows = remaining.num_rows().saturating_sub(acked_rows);
                        let failed_chunk = encoded.chunks.get(acked_chunks);
                        let failed_chunk_rows = failed_chunk.map_or(0, |c| c.row_len);
                        let failed_chunk_bytes = failed_chunk.map_or(target_limit, |c| c.max_bytes);
                        let next_target =
                            (failed_chunk_bytes / 2).min(target_limit.saturating_sub(1));
                        if attempt == MAX_LIMIT_ADAPT_RETRIES
                            || remaining_rows <= 1
                            || failed_chunk_rows <= 1
                            || next_target == 0
                        {
                            return Err(ForwardError::with_written(
                                IngestError::PayloadTooLarge { limit: hard_limit },
                                total_written,
                            ));
                        }
                        offset = offset.saturating_add(acked_rows);
                        target_limit = next_target;
                        shrunk_from_out_of_range = true;
                    }
                }
            }

            Err(ForwardError::with_written(
                IngestError::PayloadTooLarge { limit: hard_limit },
                total_written,
            ))
        })
    }

    fn retain_peers(&self, peers: &[Peer]) {
        FlightForwarder::retain_peers(self, peers);
    }
}

struct EncodedChunkMeta {
    row_len: usize,
    max_bytes: usize,
}

struct EncodedFlightChunks {
    frames: Vec<FlightData>,
    chunks: Vec<EncodedChunkMeta>,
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

fn chunk_size_bytes(frames: &[FlightData]) -> usize {
    let ipc_total = frames.iter().fold(0usize, |acc, f| {
        acc.saturating_add(f.data_header.len())
            .saturating_add(f.data_body.len())
    });
    let max_wire = frames
        .iter()
        .map(flight_data_wire_upper_bound)
        .max()
        .unwrap_or(0);
    ipc_total.max(max_wire)
}

fn encode_bounded_flight_chunks(
    tenant_id: &str,
    batch: &RecordBatch,
    target_limit: usize,
    hard_limit: usize,
) -> Result<EncodedFlightChunks, IngestError> {
    let total_rows = batch.num_rows();
    let initial = encode_ingest_flight_data(tenant_id, batch)?;
    let initial_bytes = chunk_size_bytes(&initial);
    if initial_bytes <= target_limit {
        return Ok(EncodedFlightChunks {
            frames: initial,
            chunks: vec![EncodedChunkMeta {
                row_len: total_rows,
                max_bytes: initial_bytes,
            }],
        });
    }

    if total_rows <= 1 {
        if initial_bytes <= hard_limit {
            return Ok(EncodedFlightChunks {
                frames: initial,
                chunks: vec![EncodedChunkMeta {
                    row_len: total_rows,
                    max_bytes: initial_bytes,
                }],
            });
        }
        return Err(IngestError::PayloadTooLarge { limit: hard_limit });
    }

    // Split and validate every piece before transmitting so an unsplittable single row exceeding
    // `hard_limit` fails cleanly with 413 without partially writing earlier rows.
    let mut frames_out = Vec::new();
    let mut chunks_out = Vec::new();
    let mid = total_rows / 2;
    let mut stack = vec![(mid, total_rows - mid), (0, mid)];
    while let Some((start, len)) = stack.pop() {
        let compacted = compact_record_batch(&batch.slice(start, len))?;
        let frames = encode_ingest_flight_data(tenant_id, &compacted)?;
        let size_bytes = chunk_size_bytes(&frames);
        if size_bytes <= target_limit || (len <= 1 && size_bytes <= hard_limit) {
            frames_out.extend(frames);
            chunks_out.push(EncodedChunkMeta {
                row_len: len,
                max_bytes: size_bytes,
            });
        } else if len <= 1 {
            return Err(IngestError::PayloadTooLarge { limit: hard_limit });
        } else {
            let half = len / 2;
            stack.push((start + half, len - half));
            stack.push((start, half));
        }
    }
    Ok(EncodedFlightChunks {
        frames: frames_out,
        chunks: chunks_out,
    })
}

enum SendError {
    PeerLimit { limit: usize, acked_chunks: usize },
    FrameTooLarge { acked_chunks: usize },
    Other(IngestError),
}

fn classify_send_status(status: Status, hard_limit: usize, acked_chunks: usize) -> SendError {
    match status.code() {
        Code::ResourceExhausted => {
            if let Some(limit) = parse_payload_limit_header(&status) {
                return SendError::PeerLimit {
                    limit,
                    acked_chunks,
                };
            }
            SendError::Other(IngestError::RateLimited(status.message().to_owned()))
        }
        Code::OutOfRange => SendError::FrameTooLarge { acked_chunks },
        _ => SendError::Other(map_flight_status(status, hard_limit)),
    }
}

/// Sends `frames` as one `do_put` stream and adds the samples that each acknowledgment reports
/// to `written_samples`, see [`read_acks`].
async fn send_flight_frames(
    client: &mut FlightServiceClient<Channel>,
    tenant_id: &str,
    frames: Vec<FlightData>,
    hard_limit: usize,
    timeout: Duration,
    written_samples: &mut u64,
) -> Result<(), SendError> {
    let mut request = Request::new(futures_util::stream::iter(frames));
    let tenant_header = tenant_id.parse().map_err(|_| {
        SendError::Other(IngestError::InvalidRequest(format!(
            "tenant_id must be valid visible ASCII for `{TENANT_HEADER}` header"
        )))
    })?;
    request.metadata_mut().insert(TENANT_HEADER, tenant_header);
    request.set_timeout(timeout);

    // TODO(bwplotka): #98 Read `x-prometheus-max-batch-bytes` from the `do_put` response metadata
    // so raised limits on static endpoints or reused IPs take effect without restarting.
    let response = client
        .do_put(request)
        .await
        .map_err(|s| classify_send_status(s, hard_limit, 0))?;
    read_acks(response.into_inner(), hard_limit, written_samples).await
}

/// Reads the acknowledgments of a `do_put` stream until it ends, and adds the samples that each
/// acknowledgment reports to `written_samples`.
///
/// A status that ends the stream fails the write. If the batch it failed was partly written, the
/// status says how many of its samples were in [`WRITTEN_SAMPLES_HEADER`], and they are added too.
async fn read_acks(
    mut acks: impl Stream<Item = Result<PutResult, Status>> + Unpin,
    hard_limit: usize,
    written_samples: &mut u64,
) -> Result<(), SendError> {
    let mut acked_chunks = 0usize;
    loop {
        let ack = match acks.next().await {
            Some(Ok(ack)) => ack,
            None => break,
            Some(Err(status)) => {
                *written_samples = written_samples.saturating_add(parse_written_samples(&status));
                return Err(classify_send_status(status, hard_limit, acked_chunks));
            }
        };
        acked_chunks = acked_chunks.saturating_add(1);
        if ack.app_metadata.len() == 8 {
            let bytes: [u8; 8] = ack.app_metadata.as_ref().try_into().expect("checked len 8");
            *written_samples = written_samples.saturating_add(u64::from_le_bytes(bytes));
        }
    }
    Ok(())
}

/// Samples of a partly written batch that `status` reports, 0 if none.
fn parse_written_samples(status: &Status) -> u64 {
    status
        .metadata()
        .get(WRITTEN_SAMPLES_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
}

fn parse_payload_limit_header(status: &Status) -> Option<usize> {
    status
        .metadata()
        .get(GRPC_PAYLOAD_LIMIT_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&limit| limit > 0)
}

fn map_flight_status(status: Status, max_batch_bytes: usize) -> IngestError {
    match status.code() {
        Code::ResourceExhausted => {
            if let Some(limit) = parse_payload_limit_header(&status) {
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
        // TODO(bwplotka): #99 Keep this aligned with `crates/ingest/src/ingest_api.rs` if pinned
        // `expected_schema` mismatches switch to `FailedPrecondition` as a retryable error.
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
            DEFAULT_MAX_INGEST_BATCH_BYTES,
        );
        assert!(matches!(
            too_large,
            IngestError::PayloadTooLarge { limit: 16_384 }
        ));

        let rate_limited = map_flight_status(
            IngestError::RateLimited("disk 85%".to_owned()).grpc_status(),
            DEFAULT_MAX_INGEST_BATCH_BYTES,
        );
        assert!(matches!(rate_limited, IngestError::RateLimited(_)));

        let out_of_range = map_flight_status(Status::out_of_range("message too large"), 65_536);
        assert!(matches!(
            out_of_range,
            IngestError::PayloadTooLarge { limit: 65_536 }
        ));

        let from_invalid_cfg = map_flight_status(
            IngestError::InvalidConfig("bad ingester config".to_owned()).grpc_status(),
            DEFAULT_MAX_INGEST_BATCH_BYTES,
        );
        assert!(matches!(from_invalid_cfg, IngestError::Internal(_)));
        assert_eq!(from_invalid_cfg.http_status_code(), 500);
        assert_eq!(from_invalid_cfg.grpc_status().code(), Code::Internal);

        let from_internal = map_flight_status(
            IngestError::Internal("corrupt chunk".to_owned()).grpc_status(),
            DEFAULT_MAX_INGEST_BATCH_BYTES,
        );
        assert!(matches!(from_internal, IngestError::Internal(_)));

        for retryable in [
            Status::unavailable("draining"),
            Status::deadline_exceeded("timeout"),
            Status::aborted("aborted"),
            Status::cancelled("reset"),
            Status::unknown("transport error"),
        ] {
            let mapped = map_flight_status(retryable, DEFAULT_MAX_INGEST_BATCH_BYTES);
            assert!(
                matches!(mapped, IngestError::Unavailable(_)),
                "expected Unavailable, got {mapped:?}"
            );
        }

        let invalid_arg = map_flight_status(
            IngestError::InvalidRequest("bad schema".to_owned()).grpc_status(),
            DEFAULT_MAX_INGEST_BATCH_BYTES,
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

    #[tokio::test]
    async fn send_flight_frames_rejects_invalid_tenant_header() {
        let ch = Endpoint::from_static("http://127.0.0.1:9095").connect_lazy();
        let mut client = FlightServiceClient::new(ch);
        let mut written = 0;
        for invalid in ["équipe-a", "team-a\nbad"] {
            let res = send_flight_frames(
                &mut client,
                invalid,
                Vec::new(),
                DEFAULT_MAX_INGEST_BATCH_BYTES,
                DEFAULT_FORWARD_TIMEOUT,
                &mut written,
            )
            .await;
            assert!(
                matches!(res, Err(SendError::Other(IngestError::InvalidRequest(_)))),
                "expected InvalidRequest for {invalid:?}"
            );
        }
        assert_eq!(written, 0);
    }

    fn ack(written: u64) -> Result<PutResult, Status> {
        Ok(PutResult {
            app_metadata: written.to_le_bytes().to_vec().into(),
        })
    }

    #[tokio::test]
    async fn a_status_fails_the_write_and_keeps_what_was_written() {
        // A status after the last chunk was acknowledged still fails the write, and keeps what
        // was acknowledged.
        let mut written = 0;
        let acks = futures_util::stream::iter([
            ack(3),
            ack(4),
            Err(Status::internal("the ingester failed")),
        ]);
        let res = read_acks(acks, DEFAULT_MAX_INGEST_BATCH_BYTES, &mut written).await;
        assert!(matches!(
            res,
            Err(SendError::Other(IngestError::Internal(_)))
        ));
        assert_eq!(written, 7);

        // A batch that was partly written says how much in the status.
        let mut written = 0;
        let mut partly = Status::invalid_argument("series limit");
        partly.metadata_mut().insert(
            WRITTEN_SAMPLES_HEADER,
            tonic::metadata::MetadataValue::from(5u64),
        );
        let acks = futures_util::stream::iter([ack(3), Err(partly)]);
        let res = read_acks(acks, DEFAULT_MAX_INGEST_BATCH_BYTES, &mut written).await;
        assert!(res.is_err());
        assert_eq!(written, 8);

        // A stream that ends without a status succeeds.
        let mut written = 0;
        let acks = futures_util::stream::iter([ack(3), ack(4)]);
        let res = read_acks(acks, DEFAULT_MAX_INGEST_BATCH_BYTES, &mut written).await;
        assert!(res.is_ok());
        assert_eq!(written, 7);
    }

    #[tokio::test]
    async fn retain_peers_prunes_stale_channels_and_learned_limits() {
        let forwarder = FlightForwarder::default();
        let peer_a = Peer::new("10.0.0.1", "http://10.0.0.1:9095");
        let peer_b = Peer::new("10.0.0.2", "http://10.0.0.2:9095");

        let _ = forwarder.channel(&peer_a.endpoint).unwrap();
        let _ = forwarder.channel(&peer_b.endpoint).unwrap();
        forwarder.record_peer_limit(&peer_a.endpoint, PeerBatchLimit::Hard(64 * 1024));
        forwarder.record_peer_limit(&peer_b.endpoint, PeerBatchLimit::Hard(32 * 1024));

        assert_eq!(forwarder.channels.read().unwrap().len(), 2);
        assert_eq!(forwarder.peer_limits.read().unwrap().len(), 2);

        forwarder.retain_peers(std::slice::from_ref(&peer_a));
        assert_eq!(forwarder.channels.read().unwrap().len(), 1);
        assert!(
            forwarder
                .channels
                .read()
                .unwrap()
                .contains_key(&peer_a.endpoint)
        );
        assert_eq!(
            forwarder.effective_limits(&peer_a.endpoint),
            (64 * 1024, 64 * 1024)
        );
        assert_eq!(
            forwarder.effective_limits(&peer_b.endpoint),
            (
                DEFAULT_MAX_INGEST_BATCH_BYTES,
                DEFAULT_MAX_INGEST_BATCH_BYTES
            )
        );

        forwarder.retain_peers(&[]);
        assert!(forwarder.channels.read().unwrap().is_empty());
        assert!(forwarder.peer_limits.read().unwrap().is_empty());
        assert_eq!(
            forwarder.effective_limits(&peer_a.endpoint),
            (
                DEFAULT_MAX_INGEST_BATCH_BYTES,
                DEFAULT_MAX_INGEST_BATCH_BYTES
            )
        );
    }
}
