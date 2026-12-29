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
//! reserves enough to read and decode the largest frame it accepts: twice
//! [`IngesterConfig::flight_batch_bytes`](crate::IngesterConfig::flight_batch_bytes) and
//! [`FLIGHT_FRAME_OVERHEAD`] together. Once the frame arrived, it keeps twice the frame while decoding it,
//! then once the frame for the decoded batch until the batch is committed. It never asks for more
//! memory while it holds a frame. The memory of the first frame is charged to the tenant of the
//! tenant header, or to the default tenant, and the memory of later frames to the tenant that the
//! schema frame names. A frame is committed on a blocking thread holding one of
//! [`IngesterConfig::max_concurrent_decodes`](crate::IngesterConfig::max_concurrent_decodes)
//! slots, the same ones HTTP writes take, so committing never runs on the workers that serve
//! connections.
//!
//! When memory is short after a batch was acknowledged, a stream first looks, without waiting,
//! whether the client ended it, so that a client that waits for the end of the stream does not
//! get an error for batches that were written.
//!
//! A stream that cannot get its memory or a slot within
//! [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout) fails with
//! `RESOURCE_EXHAUSTED`, which `prom-router` answers with 429. A batch that arrives once the
//! ingester is no longer ready fails it with `UNAVAILABLE`, and so does a frame that takes longer
//! than [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout) to arrive. A frame larger than the limit fails with `RESOURCE_EXHAUSTED` and the
//! `x-prometheus-max-batch-bytes` metadata, from which `prom-router` learns the limit and splits
//! its batches.
//!
//! Outside of the request memory, each connection buffers at most
//! [`CONNECTION_WINDOW_BYTES`] that HTTP/2 flow control lets the peer send before a stream reads
//! it. The window of each stream is that divided by the streams a connection may have open, so
//! that streams waiting for memory, which do not read, cannot fill the connection window and
//! starve the streams that hold memory of their frames.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures_util::{FutureExt, Stream, StreamExt};
use prometheus_ingest::{IngestError, IngestStreamDecoder, parse_tenant_header};
use tokio::net::{TcpListener, TcpStream};
use tonic::{Request, Response, Status, Streaming};

use crate::http::AppState;
use crate::{Error, FLIGHT_FRAME_OVERHEAD, Ingester, validate_tenant_id};

/// Most streams one connection may have open at once (HTTP/2 `SETTINGS_MAX_CONCURRENT_STREAMS`).
/// Streams beyond what request memory admits wait for it, holding none, and fail after
/// [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout).
pub const DEFAULT_MAX_CONCURRENT_STREAMS: u32 = 64;

/// HTTP/2 flow-control window of one connection, shared by its streams. This bounds the memory
/// a connection holds outside of request memory, unless the streams it may have open need more
/// for windows of [`MIN_STREAM_WINDOW_BYTES`].
pub const CONNECTION_WINDOW_BYTES: u32 = 8 << 20;

/// Smallest HTTP/2 flow-control window of one stream: the HTTP/2 default.
pub const MIN_STREAM_WINDOW_BYTES: u32 = 65_535;

/// Largest HTTP/2 flow-control window (RFC 9113, section 6.9.1).
const MAX_WINDOW_BYTES: u32 = (1 << 31) - 1;

/// HTTP/2 flow-control windows of one stream and of one connection that may have
/// `max_concurrent_streams` streams open.
///
/// The windows of all streams together fit in the connection window. A stream waiting for
/// request memory does not read, so what the peer sent it stays in both windows; were the stream
/// windows larger, such streams could take the whole connection window and leave the streams that
/// hold memory without frames until they all time out.
fn flow_control_windows(max_concurrent_streams: u32) -> (u32, u32) {
    let streams = max_concurrent_streams.max(1);
    let stream = (CONNECTION_WINDOW_BYTES / streams).max(MIN_STREAM_WINDOW_BYTES);
    // Only past 32,768 streams does the window they need exceed the largest one HTTP/2 allows.
    let connection = stream
        .saturating_mul(streams)
        .clamp(CONNECTION_WINDOW_BYTES, MAX_WINDOW_BYTES);
    (stream, connection)
}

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
/// Connections have at most `max_concurrent_streams` streams open, and a flow-control window of
/// [`CONNECTION_WINDOW_BYTES`] split evenly between them, but no less than
/// [`MIN_STREAM_WINDOW_BYTES`] per stream. They are pinged every 30s and closed if a ping goes
/// unanswered for 10s.
pub async fn serve(
    listener: TcpListener,
    state: Arc<AppState>,
    max_concurrent_streams: u32,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), tonic::transport::Error> {
    let (stream_window, connection_window) = flow_control_windows(max_concurrent_streams);
    tonic::transport::Server::builder()
        .max_concurrent_streams(max_concurrent_streams)
        .initial_stream_window_size(stream_window)
        .initial_connection_window_size(connection_window)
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
    state: Arc<AppState>,
    ingester: Arc<Ingester>,
    /// Tenant that the memory of the next frame is reserved for: the stream's tenant once its
    /// schema frame was decoded, and before that the one of the tenant header, or the default
    /// tenant.
    tenant_id: String,
    /// Whether a batch of the stream was committed and acknowledged.
    acked: bool,
}

impl PutStream {
    /// Reads, decodes, and commits frames until one yields a batch, and returns its
    /// acknowledgment, or `None` at the end of the stream.
    async fn next_ack(&mut self) -> Option<Result<PutResult, Status>> {
        let config = self.ingester.config();
        let requests = self.ingester.requests();
        // Enough to read the largest frame and to decode it. A stream that holds a frame then
        // never waits for more memory: streams that each held a frame while they waited for more
        // could take all of it and wait for each other until they all fail.
        let read_bytes = frame_limit(&self.ingester).saturating_mul(2);
        loop {
            // Reserve before reading a frame: once tonic reads a frame, its memory is taken.
            let mut reservation = requests.reservation(&self.tenant_id);
            let mut peeked = None;
            if reservation.try_resize(read_bytes).is_err() {
                if self.acked {
                    // A stream whose batches were acknowledged usually has only its end left,
                    // which takes no memory. Look for it without waiting, so that a client that
                    // waits for the end gets no error for batches that were written. A frame
                    // found here was read without a reservation, but it is at most one frame.
                    match self.frames.next().now_or_never() {
                        Some(None) => return None,
                        Some(Some(Err(status))) => return Some(Err(self.stream_status(status))),
                        Some(Some(Ok(frame))) => peeked = Some(frame),
                        None => {}
                    }
                }
                if let Err(e) = reservation.resize(read_bytes).await {
                    return Some(Err(e.grpc_status()));
                }
            }
            let frame = match peeked {
                Some(frame) => frame,
                None => match tokio::time::timeout(config.body_timeout, self.frames.next()).await {
                    Err(_) => {
                        return Some(Err(Error::BodyTimeout(config.body_timeout).grpc_status()));
                    }
                    Ok(None) => return None,
                    Ok(Some(Err(status))) => return Some(Err(self.stream_status(status))),
                    Ok(Some(Ok(frame))) => frame,
                },
            };
            let frame_bytes = frame_bytes(&frame);
            // The frame and the copy that decoding makes of its body. Tonic rejects frames larger
            // than the limit, so this only shrinks the reservation.
            if let Err(e) = reservation.try_resize(frame_bytes.saturating_mul(2)) {
                return Some(Err(e.grpc_status()));
            }
            let decoded = self.decoder.push_frame(&frame);
            drop(frame);
            let request = match decoded {
                Ok(Some(request)) => request,
                // A schema frame, which names the stream's tenant. Reserve the next frames for it.
                Ok(None) => {
                    if let Some(tenant_id) = self.decoder.tenant_id()
                        && tenant_id != self.tenant_id
                    {
                        if let Err(e) = validate_tenant_id(tenant_id)
                            .and_then(|()| self.ingester.check_room(tenant_id))
                        {
                            return Some(Err(e.grpc_status()));
                        }
                        self.tenant_id = tenant_id.to_owned();
                    }
                    continue;
                }
                Err(e) => return Some(Err(e.grpc_status())),
            };
            // Like HTTP writes, batches are refused once the ingester stops being ready, so that
            // open streams do not hold up a shutdown.
            if !self.state.is_ready() {
                return Some(Err(Error::Closed.grpc_status()));
            }
            // The decoder took the tenant of the batch from the schema frame, which the
            // reservation is charged to.
            debug_assert_eq!(request.tenant_id, self.tenant_id);
            // The decoded batch.
            if let Err(e) = reservation.try_resize(frame_bytes) {
                return Some(Err(e.grpc_status()));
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
                Ok(Ok(written)) => {
                    self.acked = true;
                    Ok(PutResult {
                        app_metadata: written.to_le_bytes().to_vec().into(),
                    })
                }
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
        // A stream that names no tenant writes to the configured default tenant, like HTTP.
        let decoder =
            IngestStreamDecoder::new(ingester.config().flight_batch_bytes(), None, header_tenant)
                .map_err(|e| e.grpc_status())?
                .with_default_tenant(ingester.config().default_tenant_id.clone());
        let state = (
            PutStream {
                frames: request.into_inner(),
                decoder,
                state: Arc::clone(&self.state),
                ingester,
                tenant_id,
                acked: false,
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

    type Client =
        arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>;
    type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

    /// An ingester serving Flight on a free local port, and a client of it.
    async fn start(
        name: &str,
        configure: impl FnOnce(&mut IngesterConfig),
    ) -> (Arc<Ingester>, Client, Server, std::path::PathBuf) {
        let (state, client, server, dir) = start_with_state(name, configure).await;
        (Arc::clone(state.ingester()), client, server, dir)
    }

    /// Like [`start`], returning the server's state instead of its ingester.
    async fn start_with_state(
        name: &str,
        configure: impl FnOnce(&mut IngesterConfig),
    ) -> (Arc<AppState>, Client, Server, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "prom-ingester-flight-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = IngesterConfig::new(&dir);
        configure(&mut config);
        let ingester = Arc::new(Ingester::open(config).unwrap());
        let state = Arc::new(AppState::new(Arc::clone(&ingester)));
        state.set_ready(true);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(serve(
            listener,
            Arc::clone(&state),
            DEFAULT_MAX_CONCURRENT_STREAMS,
            std::future::pending(),
        ));
        let client = connect_ingest_client(endpoint).await.unwrap();
        (state, client, server, dir)
    }

    /// A `do_put` request whose frames the test sends one at a time.
    fn manual(
        tenant_id: Option<&str>,
    ) -> (
        tokio::sync::mpsc::Sender<FlightData>,
        Request<impl Stream<Item = FlightData> + Send + 'static>,
    ) {
        let (send, receive) = tokio::sync::mpsc::channel::<FlightData>(2);
        let sent = futures_util::stream::unfold(receive, |mut receive| async move {
            receive.recv().await.map(|frame| (frame, receive))
        });
        let mut request = Request::new(sent);
        if let Some(tenant_id) = tenant_id {
            request
                .metadata_mut()
                .insert(prometheus_ingest::TENANT_HEADER, tenant_id.parse().unwrap());
        }
        (send, request)
    }

    /// Waits until the request memory reserved is `bytes`.
    async fn reserved(ingester: &Ingester, bytes: usize) {
        for _ in 0..500 {
            if ingester.requests().reserved_bytes() == bytes {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "{} bytes of request memory are reserved, expected {bytes}",
            ingester.requests().reserved_bytes()
        );
    }

    /// Waits until the request memory reserved by `tenant_id` satisfies `done`, and returns it.
    async fn wait_for_tenant_bytes(
        ingester: &Ingester,
        tenant_id: &str,
        done: impl Fn(usize) -> bool,
    ) -> usize {
        for _ in 0..500 {
            let bytes = ingester.requests().tenant_bytes(tenant_id);
            if done(bytes) {
                return bytes;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "tenant {tenant_id:?} reserved {} bytes of request memory",
            ingester.requests().tenant_bytes(tenant_id)
        );
    }

    #[tokio::test]
    async fn holds_memory_before_each_frame_and_until_the_batch_is_committed() {
        let (ingester, mut client, server, dir) = start("holds", |config| {
            config.max_concurrent_decodes = 1;
            config.queue_timeout = Duration::from_secs(30);
        })
        .await;
        // The only slot, so that the stream stops right before it commits.
        let slot = ingester.requests().decode_slot().await.unwrap();
        let mut frames = prometheus_ingest::encode_ingest_flight_data("team-a", &batch())
            .unwrap()
            .into_iter();
        let (send, request) = manual(Some("team-a"));
        send.send(frames.next().unwrap()).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();

        // The largest frame and its decoded copy, before the batch frame arrives.
        let read_bytes = 2 * (ingester.config().flight_batch_bytes() + FLIGHT_FRAME_OVERHEAD);
        reserved(&ingester, read_bytes).await;

        // The frame itself, while its batch waits to be committed.
        let frame = frames.next().unwrap();
        let frame_bytes =
            frame.data_header.len() + frame.data_body.len() + frame.app_metadata.len();
        send.send(frame).await.unwrap();
        reserved(&ingester, frame_bytes).await;

        drop(slot);
        let ack = acks.message().await.unwrap().expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), 1u64.to_le_bytes().as_slice());
        // The largest frame again, before the next frame.
        reserved(&ingester, read_bytes).await;
        drop(send);
        assert!(matches!(acks.message().await, Ok(None)));
        reserved(&ingester, 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ends_an_acknowledged_stream_cleanly_when_memory_is_short() {
        let (ingester, mut client, server, dir) = start("eof", |config| {
            config.max_concurrent_decodes = 1;
            // Long enough that waiting for memory would fail the test's timeout.
            config.queue_timeout = Duration::from_secs(30);
        })
        .await;
        // The only slot, so that the stream stops right before it commits.
        let slot = ingester.requests().decode_slot().await.unwrap();
        let frames = prometheus_ingest::encode_ingest_flight_data("team-a", &batch()).unwrap();
        let (send, request) = manual(Some("team-a"));
        for frame in frames {
            send.send(frame).await.unwrap();
        }
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let requests = ingester.requests();
        let batch_bytes = wait_for_tenant_bytes(&ingester, "team-a", |bytes| {
            bytes > 0 && bytes < ingester.config().flight_batch_bytes()
        })
        .await;

        // The rest of request memory is taken, and the client ends the stream.
        let config = ingester.config();
        let capacity = config.request_capacity();
        let limit = requests.tenant_limit();
        let mut hog_a = requests.reservation("hog-a");
        hog_a.resize(limit).await.unwrap();
        let mut hog_b = requests.reservation("hog-b");
        hog_b.resize(capacity - limit - batch_bytes).await.unwrap();
        drop(send);
        tokio::time::sleep(Duration::from_millis(100)).await;

        drop(slot);
        let ack = acks.message().await.unwrap().expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), 1u64.to_le_bytes().as_slice());
        let end = tokio::time::timeout(Duration::from_secs(5), acks.message())
            .await
            .expect("the end is read without waiting for memory");
        assert!(matches!(end, Ok(None)), "{end:?}");
        drop((hog_a, hog_b));
        reserved(&ingester, 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn charges_frames_after_the_schema_to_the_descriptor_tenant() {
        let (ingester, mut client, server, dir) = start("descriptor-tenant", |_| {}).await;
        let mut frames = prometheus_ingest::encode_ingest_flight_data("team-a", &batch())
            .unwrap()
            .into_iter();
        // No tenant header: the tenant comes from the schema frame's descriptor.
        let (send, request) = manual(None);
        send.send(frames.next().unwrap()).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let read_bytes = 2 * (ingester.config().flight_batch_bytes() + FLIGHT_FRAME_OVERHEAD);
        wait_for_tenant_bytes(&ingester, "team-a", |bytes| bytes == read_bytes).await;
        assert_eq!(
            ingester
                .requests()
                .tenant_bytes(&ingester.config().default_tenant_id),
            0
        );

        send.send(frames.next().unwrap()).await.unwrap();
        drop(send);
        let ack = acks.message().await.unwrap().expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), 1u64.to_le_bytes().as_slice());
        assert!(matches!(acks.message().await, Ok(None)));
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_batches_of_open_streams_once_not_ready() {
        let (state, mut client, server, dir) = start_with_state("not-ready", |_| {}).await;
        let frames = prometheus_ingest::encode_ingest_flight_data("team-a", &batch()).unwrap();
        let (send, request) = manual(Some("team-a"));
        send.send(frames[0].clone()).await.unwrap();
        send.send(frames[1].clone()).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let ack = acks.message().await.unwrap().expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), 1u64.to_le_bytes().as_slice());

        // Shutdown starts while the stream is open.
        state.set_ready(false);
        send.send(frames[1].clone()).await.unwrap();
        let status = acks
            .message()
            .await
            .expect_err("a batch after shutdown started is refused");
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
        drop(send);
        reserved(state.ingester(), 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ends_a_stream_whose_frame_does_not_arrive() {
        let (ingester, mut client, server, dir) = start("slow", |config| {
            config.body_timeout = Duration::from_millis(200);
        })
        .await;
        let mut frames = prometheus_ingest::encode_ingest_flight_data("team-a", &batch())
            .unwrap()
            .into_iter();
        // `send` stays open, so the stream does not end: its batch frame just never comes.
        let (send, request) = manual(Some("team-a"));
        send.send(frames.next().unwrap()).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let end = tokio::time::timeout(Duration::from_secs(10), acks.message())
            .await
            .expect("the stream ends");
        let status = end.expect_err("a frame that does not arrive is an error");
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
        reserved(&ingester, 0).await;
        drop(send);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn writes_a_stream_without_a_tenant_to_the_default_tenant() {
        let (ingester, mut client, server, dir) = start("default-tenant", |config| {
            config.default_tenant_id = "team-a".to_owned();
        })
        .await;
        // No tenant header, and no tenant in the descriptor either.
        let mut frames = prometheus_ingest::encode_ingest_flight_data("unused", &batch()).unwrap();
        frames[0]
            .flight_descriptor
            .as_mut()
            .expect("the schema frame has a descriptor")
            .path
            .truncate(1);
        let (send, request) = manual(None);
        for frame in frames {
            send.send(frame).await.unwrap();
        }
        drop(send);
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let ack = acks.message().await.unwrap().expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), 1u64.to_le_bytes().as_slice());
        assert!(matches!(acks.message().await, Ok(None)));

        ingester.cut_parts().await.unwrap();
        let tenants: Vec<String> = ingester
            .list_parts()
            .unwrap()
            .into_iter()
            .map(|part| part.tenant_id)
            .collect();
        assert_eq!(tenants, ["team-a"]);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_a_tenant_over_max_tenants_before_reading_a_frame() {
        let (ingester, mut client, server, dir) = start("tenants", |config| {
            config.limits.max_tenants = 1;
        })
        .await;
        assert_eq!(
            send_ingest_batch(&mut client, "team-a", &batch())
                .await
                .unwrap(),
            1
        );
        let err = send_ingest_batch(&mut client, "team-b", &batch())
            .await
            .unwrap_err();
        assert!(
            matches!(err, prometheus_ingest::IngestError::RateLimited(_)),
            "{err:?}"
        );
        // And before any of its frames is read: this stream sends none.
        let (send, request) = manual(Some("team-b"));
        let refused = tokio::time::timeout(Duration::from_secs(10), client.do_put(request))
            .await
            .expect("refused without waiting for a frame");
        assert_eq!(refused.unwrap_err().code(), tonic::Code::ResourceExhausted);
        drop(send);
        ingester.cut_parts().await.unwrap();
        let tenants: Vec<String> = ingester
            .list_parts()
            .unwrap()
            .into_iter()
            .map(|part| part.tenant_id)
            .collect();
        assert_eq!(tenants, ["team-a"]);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stream_windows_fit_in_the_connection_window() {
        // The default: 64 streams of 128 KiB.
        assert_eq!(
            flow_control_windows(DEFAULT_MAX_CONCURRENT_STREAMS),
            (128 << 10, CONNECTION_WINDOW_BYTES)
        );
        // One stream may take the whole connection window.
        assert_eq!(
            flow_control_windows(1),
            (CONNECTION_WINDOW_BYTES, CONNECTION_WINDOW_BYTES)
        );
        // Past 128 streams, the connection window grows to keep stream windows of the minimum.
        assert_eq!(
            flow_control_windows(1_000),
            (MIN_STREAM_WINDOW_BYTES, MIN_STREAM_WINDOW_BYTES * 1_000)
        );
        // Up to the largest window HTTP/2 allows.
        assert_eq!(
            flow_control_windows(u32::MAX),
            (MIN_STREAM_WINDOW_BYTES, MAX_WINDOW_BYTES)
        );
        for streams in [1, 2, 3, 7, 64, 100, 128, 129, 1_000, 32_768] {
            let (stream, connection) = flow_control_windows(streams);
            assert!(
                u64::from(stream) * u64::from(streams) <= u64::from(connection),
                "{streams} streams of {stream} bytes over a connection window of {connection}"
            );
            assert!(stream >= MIN_STREAM_WINDOW_BYTES);
            assert!(connection <= MAX_WINDOW_BYTES);
        }
    }

    #[tokio::test]
    async fn streams_waiting_for_memory_do_not_stall_a_stream_that_holds_it() {
        let (ingester, client, server, dir) = start("window", |config| {
            // Longer than the test waits, so that only a stall can end the streams.
            config.queue_timeout = Duration::from_secs(30);
            config.body_timeout = Duration::from_secs(30);
        })
        .await;
        let config = ingester.config();
        let requests = ingester.requests();
        let read_bytes = 2 * (config.flight_batch_bytes() + FLIGHT_FRAME_OVERHEAD);
        let limit = requests.tenant_limit();
        let mut frames = prometheus_ingest::encode_ingest_flight_data("team-a", &batch())
            .unwrap()
            .into_iter();

        // Only `team-a`'s stream gets memory, and holds it while it waits for its batch frame.
        let (send_a, request_a) = manual(Some("team-a"));
        send_a.send(frames.next().unwrap()).await.unwrap();
        let mut acks_a = client.clone().do_put(request_a).await.unwrap().into_inner();
        wait_for_tenant_bytes(&ingester, "team-a", |bytes| bytes == read_bytes).await;
        let mut hogs = Vec::new();
        let mut left = config.request_capacity() - read_bytes;
        while left > 0 {
            let mut hog = requests.reservation(&format!("hog-{}", hogs.len()));
            let bytes = left.min(limit);
            hog.resize(bytes).await.unwrap();
            left -= bytes;
            hogs.push(hog);
        }

        // Streams on the same connection that wait for memory, and so do not read, each with a
        // frame larger than any stream window ready to send.
        let waiting = DEFAULT_MAX_CONCURRENT_STREAMS as usize - 1;
        let mut waiters = Vec::new();
        for _ in 0..waiting {
            let (send, request) = manual(Some("team-b"));
            send.send(FlightData {
                data_body: vec![0; 2 << 20].into(),
                ..FlightData::default()
            })
            .await
            .unwrap();
            let acks = client.clone().do_put(request).await.unwrap().into_inner();
            waiters.push((send, acks));
        }
        // Long enough for their frames to take what flow control lets them.
        tokio::time::sleep(Duration::from_millis(200)).await;

        send_a.send(frames.next().unwrap()).await.unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(5), acks_a.message())
            .await
            .expect("the batch frame of the stream that holds memory arrives")
            .unwrap()
            .expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), 1u64.to_le_bytes().as_slice());
        drop((send_a, acks_a, waiters, hogs));
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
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
            .saturating_sub(config.pooled_decoder_bytes());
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
