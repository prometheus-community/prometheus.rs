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

//! Arrow Flight `IngestAPI` endpoint: `do_put` of `chunk_hot_variant_v1` batches, as `prom-router`
//! sends them.
//!
//! `prom-router` decodes Remote Write 2.0 and OTAP once, at the edge, and forwards each ingester
//! its share as Arrow IPC batches in the layout the in-memory tables take. Such a batch is not
//! decoded again: its IPC buffers are read into Arrow arrays and committed with
//! [`Ingester::push_chunk_batch`], which skips decompression, protobuf decoding, symbol lookups,
//! and building a batch. The wire format is the one of
//! [`IngestFlightService`](prometheus_ingest::IngestFlightService): a schema frame whose
//! `FlightDescriptor` path is [`INGEST_API_PATH`](prometheus_ingest::INGEST_API_PATH) and the
//! tenant, then record batch frames, each acknowledged by a `PutResult` with the written sample
//! count as 8 little-endian bytes.
//!
//! # Memory
//!
//! Flight streams share the request memory of HTTP writes,
//! [`IngesterConfig::max_request_bytes`](crate::IngesterConfig::max_request_bytes), and the
//! per-tenant part of it. Each stream reads one frame at a time, and before it reads one it
//! reserves the largest frame it accepts,
//! [`IngesterConfig::flight_batch_bytes`](crate::IngesterConfig::flight_batch_bytes) plus
//! [`FLIGHT_FRAME_OVERHEAD`]. Once the frame arrived, it keeps twice the frame while decoding it,
//! then once the frame for the decoded batch until the batch is committed. A frame is committed
//! on a blocking thread holding one of
//! [`IngesterConfig::max_concurrent_decodes`](crate::IngesterConfig::max_concurrent_decodes)
//! slots, the same ones HTTP writes take, so committing never runs on the workers that serve
//! connections.
//!
//! A stream that cannot get its memory or a slot within
//! [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout) fails with
//! `RESOURCE_EXHAUSTED`, which `prom-router` answers with 429, and a frame that takes longer than
//! [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout) to arrive fails it with
//! `UNAVAILABLE`. A frame larger than the limit fails with `RESOURCE_EXHAUSTED` and the
//! `x-prometheus-max-batch-bytes` metadata, from which `prom-router` learns the limit and splits
//! its batches.
//!
//! Outside of the request memory, each connection buffers at most
//! [`CONNECTION_WINDOW_BYTES`] that HTTP/2 flow control lets the peer send before a stream reads
//! it.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures_util::{Stream, StreamExt};
use prometheus_ingest::{IngestError, IngestStreamDecoder, parse_tenant_header};
use tokio::net::{TcpListener, TcpStream};
use tonic::{Request, Response, Status, Streaming};

use crate::http::AppState;
use crate::{Error, FLIGHT_FRAME_OVERHEAD, Ingester, validate_tenant_id};

/// Most streams one connection may have open at once (HTTP/2 `SETTINGS_MAX_CONCURRENT_STREAMS`).
/// Streams beyond what request memory admits wait for it, holding none, and fail after
/// [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout).
pub const DEFAULT_MAX_CONCURRENT_STREAMS: u32 = 64;

/// HTTP/2 flow-control window of one stream: how much a peer may send before the stream reads it.
pub const STREAM_WINDOW_BYTES: u32 = 1 << 20;

/// HTTP/2 flow-control window of one connection, shared by its streams. This bounds the memory
/// a connection holds outside of request memory.
pub const CONNECTION_WINDOW_BYTES: u32 = 8 << 20;

/// Interval of HTTP/2 pings, so that connections to peers that went away are closed.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// How long a ping may go unanswered before the connection is closed.
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Pause after a failed `accept`, such as when the process runs out of file descriptors, so that
/// the accept loop does not spin.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Bytes of the largest message sent: a `PutResult` with 8 bytes of metadata.
const MAX_ENCODED_MESSAGE_BYTES: usize = 1 << 10;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Arrow Flight service that writes `IngestAPI` batches into an [`Ingester`]. Only `do_put` is
/// implemented.
#[derive(Debug, Clone)]
pub struct FlightIngest {
    state: Arc<AppState>,
}

impl FlightIngest {
    /// Creates the service. Like the HTTP endpoints, it rejects writes with `UNAVAILABLE` while
    /// `state` is not ready.
    #[must_use]
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }

    /// Wraps the service into a tonic server that rejects messages larger than a frame of
    /// [`IngesterConfig::flight_batch_bytes`](crate::IngesterConfig::flight_batch_bytes) before it
    /// reads them.
    #[must_use]
    pub fn into_server(self) -> FlightServiceServer<Self> {
        let max_frame = frame_limit(self.state.ingester());
        FlightServiceServer::new(self)
            .max_decoding_message_size(max_frame)
            .max_encoding_message_size(MAX_ENCODED_MESSAGE_BYTES)
    }
}

/// Bytes of the largest frame accepted.
fn frame_limit(ingester: &Ingester) -> usize {
    ingester
        .config()
        .flight_batch_bytes()
        .saturating_add(FLIGHT_FRAME_OVERHEAD)
}

/// Serves [`FlightIngest`] on `listener` until `shutdown` resolves, then stops accepting
/// connections and waits for open streams to finish.
///
/// Connections have at most `max_concurrent_streams` streams open, and flow-control windows of
/// [`STREAM_WINDOW_BYTES`] and [`CONNECTION_WINDOW_BYTES`]. They are pinged every 30s and closed
/// if a ping goes unanswered for 10s.
pub async fn serve(
    listener: TcpListener,
    state: Arc<AppState>,
    max_concurrent_streams: u32,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), tonic::transport::Error> {
    tonic::transport::Server::builder()
        .max_concurrent_streams(max_concurrent_streams)
        .initial_stream_window_size(STREAM_WINDOW_BYTES)
        .initial_connection_window_size(CONNECTION_WINDOW_BYTES)
        .http2_adaptive_window(Some(false))
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
        .add_service(FlightIngest::new(state).into_server())
        .serve_with_incoming_shutdown(incoming(listener), shutdown)
        .await
}

/// Accepts connections with `TCP_NODELAY`, so that small acknowledgments are not delayed.
fn incoming(listener: TcpListener) -> impl Stream<Item = std::io::Result<TcpStream>> {
    futures_util::stream::unfold(listener, |listener| async move {
        let accepted = match listener.accept().await {
            Ok((stream, _)) => {
                // Without it acknowledgments are only slower.
                let _ = stream.set_nodelay(true);
                Ok(stream)
            }
            Err(e) => {
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                Err(e)
            }
        };
        Some((accepted, listener))
    })
}

/// The state of one `do_put` stream.
struct PutStream {
    frames: Streaming<FlightData>,
    decoder: IngestStreamDecoder,
    ingester: Arc<Ingester>,
    /// Tenant that the memory of the next frame is reserved for: the one of the last batch, or of
    /// the tenant header, or the default tenant.
    tenant_id: String,
}

impl PutStream {
    /// Reads, decodes, and commits frames until one yields a batch, and returns its
    /// acknowledgment, or `None` at the end of the stream.
    async fn next_ack(&mut self) -> Option<Result<PutResult, Status>> {
        let config = self.ingester.config();
        let requests = self.ingester.requests();
        let max_frame = frame_limit(&self.ingester);
        loop {
            // Reserve the largest frame before reading one: once tonic reads a frame, its memory
            // is taken.
            let mut reservation = requests.reservation(&self.tenant_id);
            if let Err(e) = reservation.resize(max_frame).await {
                return Some(Err(e.grpc_status()));
            }
            let frame = match tokio::time::timeout(config.body_timeout, self.frames.next()).await {
                Err(_) => return Some(Err(Error::BodyTimeout(config.body_timeout).grpc_status())),
                Ok(None) => return None,
                Ok(Some(Err(status))) => return Some(Err(self.stream_status(status))),
                Ok(Some(Ok(frame))) => frame,
            };
            let frame_bytes = frame_bytes(&frame);
            // The frame and the copy that decoding makes of its body.
            if let Err(e) = reservation.resize(frame_bytes.saturating_mul(2)).await {
                return Some(Err(e.grpc_status()));
            }
            let decoded = self.decoder.push_frame(&frame);
            drop(frame);
            let request = match decoded {
                Ok(Some(request)) => request,
                // A schema frame.
                Ok(None) => continue,
                Err(e) => return Some(Err(e.grpc_status())),
            };
            if let Err(e) = validate_tenant_id(&request.tenant_id) {
                return Some(Err(e.grpc_status()));
            }
            // The decoded batch, charged to its tenant.
            if request.tenant_id == self.tenant_id {
                if let Err(e) = reservation.resize(frame_bytes).await {
                    return Some(Err(e.grpc_status()));
                }
            } else {
                let mut charged = requests.reservation(&request.tenant_id);
                if let Err(e) = charged.resize(frame_bytes).await {
                    return Some(Err(e.grpc_status()));
                }
                reservation = charged;
                self.tenant_id.clone_from(&request.tenant_id);
            }
            if let Err(e) = self.ingester.check_room(&request.tenant_id) {
                return Some(Err(e.grpc_status()));
            }
            let slot = match requests.decode_slot().await {
                Ok(slot) => slot,
                Err(e) => return Some(Err(e.grpc_status())),
            };
            // The blocking task holds the memory and the slot until the batch is committed, even
            // if the peer goes away and this future is dropped.
            let ingester = Arc::clone(&self.ingester);
            let committed = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                let _reservation = reservation;
                ingester.push_chunk_batch(&request.tenant_id, &request.batch)
            })
            .await;
            return Some(match committed {
                Ok(Ok(written)) => Ok(PutResult {
                    app_metadata: written.to_le_bytes().to_vec().into(),
                }),
                Ok(Err(e)) => Err(e.grpc_status()),
                Err(e) => Err(Error::Task(e).grpc_status()),
            });
        }
    }

    /// Maps an error reading the stream. Tonic rejects a message over its decoding limit with
    /// `OUT_OF_RANGE`; answer it with the limit, so that the peer splits its batches.
    fn stream_status(&self, status: Status) -> Status {
        if status.code() == tonic::Code::OutOfRange {
            return IngestError::PayloadTooLarge {
                limit: self.decoder.max_batch_bytes(),
            }
            .grpc_status();
        }
        status
    }
}

/// Bytes of `frame` held in memory.
fn frame_bytes(frame: &FlightData) -> usize {
    let descriptor = frame.flight_descriptor.as_ref().map_or(0, |d| {
        d.cmd
            .len()
            .saturating_add(d.path.iter().map(String::len).sum::<usize>())
    });
    frame
        .data_header
        .len()
        .saturating_add(frame.data_body.len())
        .saturating_add(frame.app_metadata.len())
        .saturating_add(descriptor)
}

#[tonic::async_trait]
impl FlightService for FlightIngest {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoActionStream = BoxStream<arrow_flight::Result>;
    type ListActionsStream = BoxStream<ActionType>;
    type DoExchangeStream = BoxStream<FlightData>;

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let ingester = Arc::clone(self.state.ingester());
        if !self.state.is_ready() {
            return Err(Error::Closed.grpc_status());
        }
        let header_tenant = parse_tenant_header(request.metadata())?;
        let tenant_id = match &header_tenant {
            Some(tenant_id) => {
                // Reject before reading anything when the tenant has no room.
                validate_tenant_id(tenant_id)
                    .and_then(|()| ingester.check_room(tenant_id))
                    .map_err(|e| e.grpc_status())?;
                tenant_id.clone()
            }
            None => ingester.config().default_tenant_id.clone(),
        };
        // Batches of any hot labels are accepted, so that `prom-router` and the ingester need not
        // agree on them: the tables read the hot labels of each batch from its schema.
        let decoder =
            IngestStreamDecoder::new(ingester.config().flight_batch_bytes(), None, header_tenant)
                .map_err(|e| e.grpc_status())?;
        let state = (
            PutStream {
                frames: request.into_inner(),
                decoder,
                ingester,
                tenant_id,
            },
            false,
        );
        let acks = futures_util::stream::unfold(state, |(mut put, failed)| async move {
            if failed {
                return None;
            }
            let ack = put.next_ack().await?;
            let failed = ack.is_err();
            Some((ack, (put, failed)))
        });
        Ok(Response::new(Box::pin(acks)))
    }

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake is not supported"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights is not supported"))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("get_flight_info is not supported"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info is not supported"))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema is not supported"))
    }

    async fn do_get(
        &self,
        _request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        Err(Status::unimplemented("do_get is not supported"))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange is not supported"))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action is not supported"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions is not supported"))
    }
}

#[cfg(test)]
mod tests {
    use prometheus_ingest::{connect_ingest_client, send_ingest_batch};
    use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};

    use super::*;
    use crate::IngesterConfig;

    fn batch() -> arrow_array::RecordBatch {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
            .unwrap();
        builder.finish().unwrap().batch
    }

    #[tokio::test]
    async fn sheds_streams_when_request_memory_is_taken() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-flight-shed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = IngesterConfig::new(&dir);
        config.queue_timeout = Duration::from_millis(50);
        let ingester = Arc::new(Ingester::open(config).unwrap());
        let state = Arc::new(AppState::new(Arc::clone(&ingester)));
        state.set_ready(true);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(serve(
            listener,
            state,
            DEFAULT_MAX_CONCURRENT_STREAMS,
            std::future::pending(),
        ));
        let mut client = connect_ingest_client(endpoint).await.unwrap();

        // Two tenants hold all request memory, as slow HTTP bodies would.
        let requests = ingester.requests();
        let config = ingester.config();
        let capacity = config
            .max_request_bytes
            .saturating_sub(config.pooled_decoder_bytes())
            / 1024
            * 1024;
        let limit = requests.tenant_limit();
        let mut hogs = Vec::new();
        for (tenant_id, bytes) in [("hog-a", limit), ("hog-b", capacity - limit)] {
            let mut hog = requests.reservation(tenant_id);
            hog.resize(bytes).await.unwrap();
            hogs.push(hog);
        }
        assert_eq!(requests.reserved_bytes(), capacity);
        let err = send_ingest_batch(&mut client, "team-a", &batch())
            .await
            .unwrap_err();
        assert!(
            matches!(err, IngestError::RateLimited(_)),
            "a stream without memory is shed with 429: {err:?}"
        );

        drop(hogs);
        assert_eq!(requests.reserved_bytes(), 0);
        let written = send_ingest_batch(&mut client, "team-a", &batch())
            .await
            .unwrap();
        assert_eq!(written, 1);
        assert_eq!(requests.reserved_bytes(), 0);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
