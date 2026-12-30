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
//! Only `DoPut` is served. Every other Flight method fails with `UNIMPLEMENTED` before its request
//! is read.
//!
//! # Memory
//!
//! Flight streams share the request memory of HTTP writes,
//! [`IngesterConfig::max_request_bytes`](crate::IngesterConfig::max_request_bytes), and the
//! per-tenant part of it. Each stream reads one frame at a time, and before it reads one it
//! reserves enough to read and decode the largest frame it accepts: twice
//! [`IngesterConfig::flight_batch_bytes`](crate::IngesterConfig::flight_batch_bytes) and
//! [`FLIGHT_FRAME_OVERHEAD`] together. Once the frame arrived, it keeps the frame, and as much
//! again for the copies that decoding makes of its buffers, until its batch is committed. The
//! read buffer of a stream keeps the size of its largest frame until the stream ends, so a frame
//! smaller than an earlier one keeps that one's size instead of its own copy. It never asks for
//! more memory while it holds a frame. The memory of the first frame is charged to the tenant of
//! the tenant header, or to the default tenant, and the memory of later frames to the tenant that
//! the schema frame names. A frame is decoded and committed on a blocking thread holding one of
//! [`IngesterConfig::max_concurrent_decodes`](crate::IngesterConfig::max_concurrent_decodes)
//! slots, the same ones HTTP writes take, so neither runs on the workers that serve connections.
//!
//! When memory is short after a batch was acknowledged, a stream first looks, without waiting,
//! whether the client ended it, and looks again if no memory was freed in time, so that a client
//! that waits for the end of the stream does not get an error for batches that were written.
//!
//! A stream that cannot get its memory or a slot within
//! [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout) fails with
//! `RESOURCE_EXHAUSTED`, which `prom-router` answers with 429. A frame that arrives once the
//! ingester is no longer ready fails it with `UNAVAILABLE`, and so does a frame that takes longer
//! than [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout) to arrive, or an
//! acknowledgment that the client does not read for as long. A frame larger than the limit fails
//! with `RESOURCE_EXHAUSTED` and the `x-prometheus-max-batch-bytes` metadata, from which
//! `prom-router` learns the limit and splits its batches.
//!
//! Each stream runs on a task of its own, so that its timeouts fire and its memory is returned
//! even when the client stops reading acknowledgments, and HTTP/2 flow control stops sending them.
//!
//! Outside of the request memory, each connection buffers at most
//! [`CONNECTION_WINDOW_BYTES`] that HTTP/2 flow control lets the peer send before a stream reads
//! it. The window of each stream is that divided by the streams a connection may have open, so
//! that streams waiting for memory, which do not read, cannot fill the connection window and
//! starve the streams that hold memory of their frames.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_flight::{FlightData, PutResult};
use futures_util::{FutureExt, Stream, StreamExt};
use prometheus_ingest::{IngestError, IngestStreamDecoder, parse_tenant_header};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder};
use tonic::codegen::{Body, BoxFuture, Service, StdError, http};
use tonic::server::NamedService;
use tonic::transport::server::Connected;
use tonic::{Request, Response, Status, Streaming};
use tonic_prost::prost::bytes::Buf;
use tonic_prost::{ProstDecoder, ProstEncoder};

use crate::http::{AppState, Readiness};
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

/// gRPC path of `DoPut`, the only method served.
const DO_PUT_PATH: &str = "/arrow.flight.protocol.FlightService/DoPut";

/// Most `FlightDescriptor` path segments of a frame: the `IngestAPI` path and a tenant.
const MAX_DESCRIPTOR_PATHS: usize = 2;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Arrow Flight service that writes `IngestAPI` batches into an [`Ingester`]. Only `do_put` is
/// served.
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

    /// Wraps the service into a tonic service, see [`FlightIngestServer`].
    #[must_use]
    pub fn into_server(self) -> FlightIngestServer {
        let max_frame = frame_limit(self.state.ingester());
        FlightIngestServer {
            ingest: self,
            max_frame,
        }
    }

    /// Starts a `do_put` stream: checks its tenant header and runs it on a task of its own.
    fn do_put<F>(&self, request: Request<F>) -> Result<Response<BoxStream<PutResult>>, Status>
    where
        F: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
    {
        match self.state.readiness() {
            Readiness::Ready => {}
            Readiness::NotReady => return Err(Error::NotReady.grpc_status()),
            Readiness::Stopping => return Err(Error::Closed.grpc_status()),
        }
        let header_tenant = parse_tenant_header(request.metadata())?;
        let put = PutStream::new(Arc::clone(&self.state), request.into_inner(), header_tenant)?;
        Ok(Response::new(put.spawn()))
    }
}

/// Tonic service of [`FlightIngest`], the Arrow Flight `FlightService` with only `DoPut`.
///
/// Other methods fail with `UNIMPLEMENTED` before their request is read, so that they take no
/// memory: tonic would otherwise read and decode a whole request message of theirs before
/// calling the service. `DoPut` messages larger than a frame of
/// [`IngesterConfig::flight_batch_bytes`](crate::IngesterConfig::flight_batch_bytes) are rejected
/// before they are read, and frames whose `FlightDescriptor` has more path segments than the
/// `IngestAPI` path and a tenant before they are decoded.
#[derive(Debug, Clone)]
pub struct FlightIngestServer {
    ingest: FlightIngest,
    max_frame: usize,
}

impl NamedService for FlightIngestServer {
    const NAME: &'static str = "arrow.flight.protocol.FlightService";
}

impl<B> Service<http::Request<B>> for FlightIngestServer
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        if request.uri().path() != DO_PUT_PATH {
            let status = Status::unimplemented("only DoPut is supported");
            return Box::pin(std::future::ready(Ok(status.into_http())));
        }
        let ingest = self.ingest.clone();
        let max_frame = self.max_frame;
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(FlightDataCodec)
                .apply_max_message_size_config(Some(max_frame), Some(MAX_ENCODED_MESSAGE_BYTES));
            Ok(grpc.streaming(DoPut(ingest), request).await)
        })
    }
}

/// The `DoPut` method of [`FlightIngest`].
struct DoPut(FlightIngest);

impl tonic::server::StreamingService<FlightData> for DoPut {
    type Response = PutResult;
    type ResponseStream = BoxStream<PutResult>;
    type Future = std::future::Ready<Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<Streaming<FlightData>>) -> Self::Future {
        std::future::ready(self.0.do_put(request))
    }
}

/// Codec of `DoPut`: prost's, but frames whose `FlightDescriptor` has more than
/// [`MAX_DESCRIPTOR_PATHS`] path segments are rejected before prost decodes them.
#[derive(Debug, Clone, Copy, Default)]
struct FlightDataCodec;

impl Codec for FlightDataCodec {
    type Encode = PutResult;
    type Decode = FlightData;
    type Encoder = ProstEncoder<PutResult>;
    type Decoder = FlightDataDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        ProstEncoder::default()
    }

    fn decoder(&mut self) -> Self::Decoder {
        FlightDataDecoder(ProstDecoder::default())
    }
}

/// Decoder of [`FlightDataCodec`].
#[derive(Debug)]
struct FlightDataDecoder(ProstDecoder<FlightData>);

impl Decoder for FlightDataDecoder {
    type Item = FlightData;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<FlightData>, Status> {
        // Prost allocates a `String` of 24 bytes for each path segment, which takes as little as
        // 2 bytes of the message, so that a message within the size limit could take many times
        // that once decoded. Tonic hands over each message in one buffer.
        debug_assert_eq!(buf.chunk().len(), buf.remaining());
        match descriptor_paths(buf.chunk()) {
            Some(paths) if paths <= MAX_DESCRIPTOR_PATHS => self.0.decode(buf),
            Some(paths) => Err(Status::invalid_argument(format!(
                "FlightDescriptor.path has {paths} segments, more than {MAX_DESCRIPTOR_PATHS}"
            ))),
            None => Err(Status::invalid_argument("malformed FlightData message")),
        }
    }

    fn buffer_settings(&self) -> BufferSettings {
        self.0.buffer_settings()
    }
}

/// Field number of `FlightData.flight_descriptor`.
const FLIGHT_DATA_DESCRIPTOR: u64 = 1;

/// Field number of `FlightDescriptor.path`.
const FLIGHT_DESCRIPTOR_PATH: u64 = 3;

/// Counts the `FlightDescriptor` path segments of an encoded `FlightData` message, across all its
/// descriptor fields, which protobuf merges into one. Returns `None` for a malformed message, and
/// for one with groups, which no Flight message has, so that no field is left unchecked.
fn descriptor_paths(message: &[u8]) -> Option<usize> {
    let mut paths = 0usize;
    for field in ProtoFields(message) {
        let (number, value) = field?;
        if number == FLIGHT_DATA_DESCRIPTOR
            && let Some(descriptor) = value
        {
            for field in ProtoFields(descriptor) {
                let (number, value) = field?;
                if number == FLIGHT_DESCRIPTOR_PATH && value.is_some() {
                    paths = paths.saturating_add(1);
                }
            }
        }
    }
    Some(paths)
}

/// Fields of an encoded protobuf message: the number of each, and the value of a
/// length-delimited one. A malformed field, or a group, yields `None` and ends the iteration.
struct ProtoFields<'a>(&'a [u8]);

impl<'a> Iterator for ProtoFields<'a> {
    type Item = Option<(u64, Option<&'a [u8]>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let field = self.field();
        if field.is_none() {
            self.0 = &[];
        }
        Some(field)
    }
}

impl<'a> ProtoFields<'a> {
    fn field(&mut self) -> Option<(u64, Option<&'a [u8]>)> {
        let key = self.varint()?;
        let value = match key & 0b111 {
            0 => {
                self.varint()?;
                None
            }
            1 => {
                self.0 = self.0.get(8..)?;
                None
            }
            2 => {
                let len = usize::try_from(self.varint()?).ok()?;
                let (value, rest) = self.0.split_at_checked(len)?;
                self.0 = rest;
                Some(value)
            }
            5 => {
                self.0 = self.0.get(4..)?;
                None
            }
            _ => return None,
        };
        Some((key >> 3, value))
    }

    fn varint(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for (i, &byte) in self.0.iter().enumerate().take(10) {
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte & 0x80 == 0 {
                self.0 = &self.0[i + 1..];
                return Some(value);
            }
        }
        None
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
    serve_incoming(incoming(listener), state, max_concurrent_streams, shutdown).await
}

/// Like [`serve`], on the connections of `incoming`.
async fn serve_incoming<IO, IE>(
    incoming: impl Stream<Item = Result<IO, IE>>,
    state: Arc<AppState>,
    max_concurrent_streams: u32,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), tonic::transport::Error>
where
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    IE: Into<StdError>,
{
    let (stream_window, connection_window) = flow_control_windows(max_concurrent_streams);
    tonic::transport::Server::builder()
        .max_concurrent_streams(max_concurrent_streams)
        .initial_stream_window_size(stream_window)
        .initial_connection_window_size(connection_window)
        .http2_adaptive_window(Some(false))
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
        .add_service(FlightIngest::new(state).into_server())
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
}

/// Accepts connections with `TCP_NODELAY`, so that small acknowledgments are not delayed.
fn incoming(listener: TcpListener) -> impl Stream<Item = std::io::Result<TcpStream>> {
    futures_util::stream::unfold(listener, |listener| async move {
        let accepted = loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    // Without it acknowledgments are only slower.
                    let _ = stream.set_nodelay(true);
                    break Ok(stream);
                }
                // Only that connection failed: accept the next one right away.
                Err(e) if is_connection_error(&e) => {}
                Err(e) => {
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    break Err(e);
                }
            }
        };
        Some((accepted, listener))
    })
}

/// Whether an `accept` error is one of the connection being accepted, rather than of the listener
/// or the process, such as running out of file descriptors. These are the errors that tonic's own
/// accept loop retries right away.
fn is_connection_error(e: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        e.kind(),
        ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::BrokenPipe
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::TimedOut
    )
}

/// The state of one `do_put` stream, whose frames come from `frames`.
struct PutStream<F> {
    frames: F,
    /// `None` only while a frame is decoded, and after that failed.
    decoder: Option<IngestStreamDecoder>,
    max_batch_bytes: usize,
    state: Arc<AppState>,
    ingester: Arc<Ingester>,
    /// Tenant that the memory of the next frame is reserved for: the stream's tenant once its
    /// schema frame was decoded, and before that the one of the tenant header, or the default
    /// tenant.
    tenant_id: String,
    /// Whether a batch of the stream was committed and acknowledged.
    acked: bool,
    /// Bytes of the largest frame of the stream. Tonic's read buffer grew to hold it, and keeps
    /// that size until the stream ends.
    largest_frame: usize,
}

/// What a frame was, once decoded and committed.
enum Step {
    /// A schema frame.
    Schema,
    /// A batch frame, whose batch wrote this many samples.
    Written(u64),
}

impl<F> PutStream<F>
where
    F: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
{
    /// Creates the state of a stream whose tenant header names `header_tenant`, rejecting it
    /// right away if that tenant is invalid or has no room.
    fn new(state: Arc<AppState>, frames: F, header_tenant: Option<String>) -> Result<Self, Status> {
        let ingester = Arc::clone(state.ingester());
        let config = ingester.config();
        let tenant_id = match &header_tenant {
            Some(tenant_id) => {
                // Reject before reading anything when the tenant has no room.
                validate_tenant_id(tenant_id)
                    .and_then(|()| ingester.check_room(tenant_id))
                    .map_err(|e| e.grpc_status())?;
                tenant_id.clone()
            }
            None => config.default_tenant_id.clone(),
        };
        // Batches of any hot labels are accepted, so that `prom-router` and the ingester need not
        // agree on them: the tables read the hot labels of each batch from its schema.
        // A stream that names no tenant writes to the configured default tenant, like HTTP.
        let decoder = IngestStreamDecoder::new(config.flight_batch_bytes(), None, header_tenant)
            .and_then(|decoder| decoder.with_default_tenant(config.default_tenant_id.clone()))
            .map_err(|e| e.grpc_status())?;
        Ok(Self {
            frames,
            max_batch_bytes: decoder.max_batch_bytes(),
            decoder: Some(decoder),
            state,
            ingester,
            tenant_id,
            acked: false,
            largest_frame: 0,
        })
    }

    /// Runs the stream on a task of its own, and returns its acknowledgments, then its error, if
    /// it failed.
    fn spawn(self) -> BoxStream<PutResult> {
        let (acks, received) = mpsc::channel(1);
        let (end, ended) = oneshot::channel();
        tokio::spawn(self.run(acks, end));
        let acks = futures_util::stream::unfold(received, |mut received| async move {
            received.recv().await.map(|ack| (Ok(ack), received))
        });
        let end = ended
            .into_stream()
            .filter_map(|end| std::future::ready(end.ok().map(Err)));
        Box::pin(acks.chain(end))
    }

    /// Reads, decodes, and commits frames, sending an acknowledgment for each batch to `acks`,
    /// until the stream ends, fails, or `acks` is closed. Sends the error to `end` if it fails.
    async fn run(mut self, acks: mpsc::Sender<PutResult>, end: oneshot::Sender<Status>) {
        let body_timeout = self.ingester.config().body_timeout;
        let put = async {
            loop {
                // Room for the acknowledgment first, so that a stream whose client does not read
                // them holds no memory while it waits, and fails after the body timeout.
                let permit = match tokio::time::timeout(body_timeout, acks.reserve()).await {
                    Ok(Ok(permit)) => permit,
                    // The response is gone, and `closed` ends the stream.
                    Ok(Err(_)) => return None,
                    Err(_) => {
                        return Some(Status::unavailable(format!(
                            "acknowledgments were not read for {body_timeout:?}"
                        )));
                    }
                };
                match self.next_ack().await {
                    None => return None,
                    Some(Ok(ack)) => permit.send(ack),
                    Some(Err(status)) => return Some(status),
                }
            }
        };
        tokio::select! {
            // The client went away: stop reading. A batch being committed keeps its memory until
            // it is committed.
            () = acks.closed() => {}
            status = put => {
                if let Some(status) = status {
                    let _ = end.send(status);
                }
            }
        }
    }

    /// Reads, decodes, and commits frames until one yields a batch, and returns its
    /// acknowledgment, or `None` at the end of the stream.
    async fn next_ack(&mut self) -> Option<Result<PutResult, Status>> {
        let body_timeout = self.ingester.config().body_timeout;
        let requests = Arc::clone(self.ingester.requests());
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
                    // found here was read without a reservation. Looking reads at most what the
                    // stream's flow-control window let the peer send.
                    match self.frames.next().now_or_never() {
                        Some(None) => return None,
                        Some(Some(Err(status))) => return Some(Err(self.stream_status(status))),
                        Some(Some(Ok(frame))) => peeked = Some(frame),
                        None => {}
                    }
                }
                // A frame found is read already, and needs only what it holds.
                let bytes = match &peeked {
                    Some(frame) => self.held_bytes(frame_bytes(frame), read_bytes),
                    None => read_bytes,
                };
                if let Err(e) = reservation.resize(bytes).await {
                    // The end may have arrived while this waited, separately from the last frame.
                    if self.acked
                        && peeked.is_none()
                        && matches!(self.frames.next().now_or_never(), Some(None))
                    {
                        return None;
                    }
                    return Some(Err(e.grpc_status()));
                }
            }
            let frame = match peeked {
                Some(frame) => frame,
                None => match tokio::time::timeout(body_timeout, self.frames.next()).await {
                    Err(_) => {
                        return Some(Err(Error::BodyTimeout(body_timeout).grpc_status()));
                    }
                    Ok(None) => return None,
                    Ok(Some(Err(status))) => return Some(Err(self.stream_status(status))),
                    Ok(Some(Ok(frame))) => frame,
                },
            };
            // Tonic rejects frames larger than the limit, so this only shrinks the reservation.
            let held = self.held_bytes(frame_bytes(&frame), read_bytes);
            if let Err(e) = reservation.try_resize(held) {
                return Some(Err(e.grpc_status()));
            }
            // Like HTTP writes, frames are refused once the ingester stops being ready, so that
            // open streams do not hold up a shutdown.
            if !matches!(self.state.readiness(), Readiness::Ready) {
                return Some(Err(Error::Closed.grpc_status()));
            }
            // After the schema frame, the tenant is known: reject before taking a slot when it
            // has no room.
            if self
                .decoder
                .as_ref()
                .is_some_and(|d| d.tenant_id().is_some())
                && let Err(e) = self.ingester.check_room(&self.tenant_id)
            {
                return Some(Err(e.grpc_status()));
            }
            let slot = match requests.decode_slot().await {
                Ok(slot) => slot,
                Err(e) => return Some(Err(e.grpc_status())),
            };
            let Some(mut decoder) = self.decoder.take() else {
                return Some(Err(Status::internal("the stream failed already")));
            };
            // The blocking task holds the memory and the slot until the frame is decoded and its
            // batch committed, even if the peer goes away and this future is dropped. Decoding
            // runs there too, because validating a crafted batch can take long.
            let ingester = Arc::clone(&self.ingester);
            let done = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                let _reservation = reservation;
                let decoded = decoder.push_frame(&frame);
                drop(frame);
                let step = match decoded {
                    Ok(None) => Ok(Step::Schema),
                    // The decoder took the tenant of the batch from the schema frame, which the
                    // reservation is charged to.
                    Ok(Some(request)) => ingester
                        .push_chunk_batch(&request.tenant_id, &request.batch)
                        .map(Step::Written),
                    Err(e) => Err(Error::Ingest(e)),
                };
                (decoder, step)
            })
            .await;
            let step = match done {
                Ok((decoder, step)) => {
                    self.decoder = Some(decoder);
                    step
                }
                Err(e) => return Some(Err(Error::Task(e).grpc_status())),
            };
            match step {
                Ok(Step::Written(written)) => {
                    self.acked = true;
                    return Some(Ok(PutResult {
                        app_metadata: written.to_le_bytes().to_vec().into(),
                    }));
                }
                // A schema frame, which names the stream's tenant. Reserve the next frames for it.
                Ok(Step::Schema) => {
                    if let Some(tenant_id) = self.decoder.as_ref().and_then(|d| d.tenant_id())
                        && tenant_id != self.tenant_id
                    {
                        if let Err(e) = validate_tenant_id(tenant_id)
                            .and_then(|()| self.ingester.check_room(tenant_id))
                        {
                            return Some(Err(e.grpc_status()));
                        }
                        self.tenant_id = tenant_id.to_owned();
                    }
                }
                Err(e) => return Some(Err(e.grpc_status())),
            }
        }
    }

    /// Request memory to hold, from reading a frame of `frame_bytes` until its batch is
    /// committed: the frame, and the larger of the frame and the stream's read buffer.
    ///
    /// Decoding copies the IPC buffers that are not aligned, at most the frame's body, and the
    /// batch keeps the copies and the frame until it is committed. Tonic's read buffer keeps the
    /// size of the stream's largest frame, and the frame is part of it. The result is capped at
    /// `read_bytes`, which the descriptor's `String`s, counted with their 24 bytes each, could
    /// otherwise exceed by a few bytes.
    fn held_bytes(&mut self, frame_bytes: usize, read_bytes: usize) -> usize {
        self.largest_frame = self.largest_frame.max(frame_bytes);
        frame_bytes
            .saturating_add(self.largest_frame)
            .min(read_bytes)
    }

    /// Maps an error reading the stream. Tonic rejects a message over its decoding limit with
    /// `OUT_OF_RANGE`; answer it with the limit, so that the peer splits its batches.
    fn stream_status(&self, status: Status) -> Status {
        if status.code() == tonic::Code::OutOfRange {
            return IngestError::PayloadTooLarge {
                limit: self.max_batch_bytes,
            }
            .grpc_status();
        }
        status
    }
}

/// Bytes of `frame` held in memory.
fn frame_bytes(frame: &FlightData) -> usize {
    let descriptor = frame.flight_descriptor.as_ref().map_or(0, |d| {
        let paths = d.path.capacity().saturating_mul(size_of::<String>());
        d.path
            .iter()
            .map(String::capacity)
            .fold(paths, usize::saturating_add)
            .saturating_add(d.cmd.len())
    });
    frame
        .data_header
        .len()
        .saturating_add(frame.data_body.len())
        .saturating_add(frame.app_metadata.len())
        .saturating_add(descriptor)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_flight::FlightDescriptor;
    use prometheus_ingest::{connect_ingest_client, send_ingest_batch};
    use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
    use tokio::io::ReadBuf;

    use super::*;
    use crate::IngesterConfig;

    fn batch() -> arrow_array::RecordBatch {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
            .unwrap();
        builder.finish().unwrap().batch
    }

    /// The schema frame and the batch frame of [`batch`] for `tenant_id`.
    fn frames(tenant_id: &str) -> (FlightData, FlightData) {
        let mut frames = prometheus_ingest::encode_ingest_flight_data(tenant_id, &batch())
            .unwrap()
            .into_iter();
        let schema = frames.next().unwrap();
        let batch = frames.next().unwrap();
        assert!(frames.next().is_none());
        (schema, batch)
    }

    type Client =
        arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>;
    type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

    /// A fresh data directory for the test `name`.
    fn data_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "prom-ingester-flight-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// A ready ingester that serves nothing.
    fn open(
        name: &str,
        configure: impl FnOnce(&mut IngesterConfig),
    ) -> (Arc<AppState>, std::path::PathBuf) {
        let dir = data_dir(name);
        let mut config = IngesterConfig::new(&dir);
        configure(&mut config);
        let ingester = Arc::new(Ingester::open(config).unwrap());
        let state = Arc::new(AppState::new(ingester));
        state.set_ready(true);
        (state, dir)
    }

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
        let (state, endpoint, server, dir, _) = start_counting(name, configure).await;
        let client = connect_ingest_client(endpoint).await.unwrap();
        (state, client, server, dir)
    }

    /// Like [`start_with_state`], returning the endpoint instead of a client, and the bytes the
    /// server read from all connections.
    async fn start_counting(
        name: &str,
        configure: impl FnOnce(&mut IngesterConfig),
    ) -> (
        Arc<AppState>,
        String,
        Server,
        std::path::PathBuf,
        Arc<AtomicUsize>,
    ) {
        let (state, dir) = open(name, configure);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let read = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn(serve_incoming(
            counting(listener, Arc::clone(&read)),
            Arc::clone(&state),
            DEFAULT_MAX_CONCURRENT_STREAMS,
            std::future::pending(),
        ));
        (state, endpoint, server, dir, read)
    }

    /// Accepts connections that count the bytes read from them into `read`.
    fn counting(
        listener: TcpListener,
        read: Arc<AtomicUsize>,
    ) -> impl Stream<Item = std::io::Result<CountingIo>> {
        incoming(listener).map(move |io| {
            io.map(|io| CountingIo {
                io,
                read: Arc::clone(&read),
            })
        })
    }

    /// A connection that counts the bytes read from it.
    struct CountingIo {
        io: TcpStream,
        read: Arc<AtomicUsize>,
    }

    impl Connected for CountingIo {
        type ConnectInfo = ();

        fn connect_info(&self) -> Self::ConnectInfo {}
    }

    impl AsyncRead for CountingIo {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            let before = buf.filled().len();
            let polled = Pin::new(&mut this.io).poll_read(cx, buf);
            this.read
                .fetch_add(buf.filled().len() - before, Ordering::Relaxed);
            polled
        }
    }

    impl AsyncWrite for CountingIo {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.get_mut().io).poll_write(cx, buf)
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().io).poll_flush(cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
        }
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

    type Frames = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;

    /// A stream driven directly, without a server, whose frames the test sends one at a time.
    fn put_stream(
        state: &Arc<AppState>,
        tenant_id: Option<&str>,
    ) -> (
        mpsc::UnboundedSender<Result<FlightData, Status>>,
        PutStream<Frames>,
    ) {
        let (send, mut receive) = mpsc::unbounded_channel();
        let frames: Frames = Box::pin(futures_util::stream::poll_fn(move |cx| {
            receive.poll_recv(cx)
        }));
        let put = PutStream::new(Arc::clone(state), frames, tenant_id.map(str::to_owned)).unwrap();
        (send, put)
    }

    /// Reserves all request memory but `left` bytes, with as many tenants as that takes.
    async fn hog(ingester: &Ingester, left: usize) -> Vec<crate::admission::Reservation> {
        let requests = ingester.requests();
        let mut hogs = Vec::new();
        let mut bytes = ingester.config().request_capacity() - requests.reserved_bytes() - left;
        while bytes > 0 {
            let mut hog = requests.reservation(&format!("hog-{}", hogs.len()));
            let take = bytes.min(requests.tenant_limit());
            hog.resize(take).await.unwrap();
            bytes -= take;
            hogs.push(hog);
        }
        hogs
    }

    /// Request memory reserved before reading a frame.
    fn read_bytes(ingester: &Ingester) -> usize {
        2 * (ingester.config().flight_batch_bytes() + FLIGHT_FRAME_OVERHEAD)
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

    fn assert_acks(ack: Option<Result<PutResult, Status>>, samples: u64) {
        let ack = ack.expect("an acknowledgment").expect("an acknowledgment");
        assert_eq!(ack.app_metadata.as_ref(), samples.to_le_bytes().as_slice());
    }

    #[tokio::test]
    async fn holds_memory_before_each_frame_and_until_the_batch_is_committed() {
        let (ingester, mut client, server, dir) = start("holds", |config| {
            config.max_concurrent_decodes = 1;
            config.queue_timeout = Duration::from_secs(30);
        })
        .await;
        let (schema, batch) = frames("team-a");
        let (send, request) = manual(Some("team-a"));
        send.send(schema.clone()).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();

        // The largest frame and its decoded copy, before the batch frame arrives.
        let read_bytes = read_bytes(&ingester);
        reserved(&ingester, read_bytes).await;

        // The only slot, so that the stream stops right before it decodes the batch frame.
        let slot = ingester.requests().decode_slot().await.unwrap();
        // The frame, and the larger of the frame and the schema frame, which tonic's read buffer
        // grew to hold.
        let held = frame_bytes(&batch) + frame_bytes(&batch).max(frame_bytes(&schema));
        send.send(batch).await.unwrap();
        reserved(&ingester, held).await;

        drop(slot);
        assert_acks(acks.message().await.transpose(), 1);
        // The largest frame again, before the next frame.
        reserved(&ingester, read_bytes).await;
        drop(send);
        assert!(matches!(acks.message().await, Ok(None)));
        reserved(&ingester, 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn holds_each_frame_with_the_largest_frame_of_the_stream() {
        let (state, dir) = open("held-bytes", |_| {});
        let (_send, mut put) = put_stream(&state, None);
        let read_bytes = read_bytes(state.ingester());
        assert_eq!(put.held_bytes(100, read_bytes), 200);
        assert_eq!(put.held_bytes(1_000, read_bytes), 2_000);
        // A smaller frame comes in the read buffer that the larger one grew.
        assert_eq!(put.held_bytes(100, read_bytes), 1_100);
        // Never more than what was reserved to read the frame.
        assert_eq!(put.held_bytes(read_bytes, read_bytes), read_bytes);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn counts_the_descriptor_paths_as_allocated() {
        let mut descriptor = FlightDescriptor::new_path(vec![String::new(); 3]);
        descriptor.path.reserve_exact(1);
        let paths = descriptor.path.capacity();
        let frame = FlightData {
            flight_descriptor: Some(descriptor),
            ..FlightData::default()
        };
        assert_eq!(frame_bytes(&frame), paths * size_of::<String>());
    }

    #[tokio::test]
    async fn ends_an_acknowledged_stream_cleanly_when_memory_is_short() {
        let (ingester, mut client, server, dir) = start("eof", |config| {
            config.max_concurrent_decodes = 1;
            // The end may arrive after the stream started to wait for memory, and is then found
            // once that times out.
            config.queue_timeout = Duration::from_secs(1);
        })
        .await;
        let (schema, batch) = frames("team-a");
        let (send, request) = manual(Some("team-a"));
        send.send(schema).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        reserved(&ingester, read_bytes(&ingester)).await;
        // The only slot, so that the stream stops right before it decodes the batch frame.
        let slot = ingester.requests().decode_slot().await.unwrap();
        send.send(batch).await.unwrap();
        let batch_bytes = wait_for_tenant_bytes(&ingester, "team-a", |bytes| {
            bytes > 0 && bytes < ingester.config().flight_batch_bytes()
        })
        .await;
        assert_eq!(ingester.requests().reserved_bytes(), batch_bytes);

        // The rest of request memory is taken, and the client ends the stream.
        let hogs = hog(&ingester, 0).await;
        drop(send);

        drop(slot);
        assert_acks(acks.message().await.transpose(), 1);
        let end = tokio::time::timeout(Duration::from_secs(10), acks.message())
            .await
            .expect("the stream ends");
        assert!(matches!(end, Ok(None)), "{end:?}");
        drop(hogs);
        reserved(&ingester, 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A stream whose batch was acknowledged, with all request memory taken.
    async fn acked_without_memory(
        name: &str,
        queue_timeout: Duration,
    ) -> (
        Arc<AppState>,
        std::path::PathBuf,
        mpsc::UnboundedSender<Result<FlightData, Status>>,
        PutStream<Frames>,
        Vec<crate::admission::Reservation>,
    ) {
        let (state, dir) = open(name, |config| config.queue_timeout = queue_timeout);
        let (send, mut put) = put_stream(&state, Some("team-a"));
        let (schema, batch) = frames("team-a");
        send.send(Ok(schema)).unwrap();
        send.send(Ok(batch)).unwrap();
        assert_acks(put.next_ack().await, 1);
        let hogs = hog(state.ingester(), 0).await;
        (state, dir, send, put, hogs)
    }

    #[tokio::test]
    async fn ends_without_waiting_for_memory_when_the_end_is_there() {
        let (_state, dir, send, mut put, _hogs) =
            acked_without_memory("end-there", Duration::from_secs(30)).await;
        drop(send);
        let end = tokio::time::timeout(Duration::from_secs(5), put.next_ack())
            .await
            .expect("the end is read without waiting for memory");
        assert!(end.is_none(), "{end:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ends_cleanly_when_the_end_arrives_while_waiting_for_memory() {
        let (_state, dir, send, mut put, _hogs) =
            acked_without_memory("end-later", Duration::from_millis(200)).await;
        let (end, ()) = tokio::join!(put.next_ack(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(send);
        });
        assert!(end.is_none(), "{end:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn fails_when_no_memory_is_freed_and_the_stream_goes_on() {
        let (state, dir, send, mut put, _hogs) =
            acked_without_memory("no-end", Duration::from_millis(200)).await;
        let status = put.next_ack().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        assert_eq!(
            state.ingester().requests().tenant_bytes("team-a"),
            0,
            "nothing was read"
        );
        drop(send);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reads_a_frame_found_with_the_memory_it_holds() {
        let (state, dir, send, mut put, hogs) =
            acked_without_memory("peek-fits", Duration::from_millis(200)).await;
        let (schema, batch) = frames("team-a");
        // Room for the frame that is there, but not for a frame of the limit.
        let held = frame_bytes(&batch) + frame_bytes(&batch).max(frame_bytes(&schema));
        drop(hogs);
        let _hogs = hog(state.ingester(), held).await;
        send.send(Ok(batch)).unwrap();
        assert_acks(put.next_ack().await, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn fails_a_frame_found_without_memory_for_it() {
        let (_state, dir, send, mut put, _hogs) =
            acked_without_memory("peek-full", Duration::from_millis(200)).await;
        send.send(Ok(frames("team-a").1)).unwrap();
        let status = put.next_ack().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn answers_a_frame_found_over_the_limit_with_the_limit() {
        let (state, dir, send, mut put, _hogs) =
            acked_without_memory("peek-too-large", Duration::from_secs(30)).await;
        send.send(Err(Status::out_of_range("too large"))).unwrap();
        let status = tokio::time::timeout(Duration::from_secs(5), put.next_ack())
            .await
            .expect("answered without waiting for memory")
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        let limit = state.ingester().config().flight_batch_bytes().to_string();
        assert_eq!(
            status
                .metadata()
                .get("x-prometheus-max-batch-bytes")
                .unwrap(),
            limit.as_str()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_a_descriptor_tenant_that_the_ingester_does_not_accept() {
        let (state, dir) = open("descriptor-invalid", |_| {});
        // Valid for the Flight framing, but not as a tenant the ingester stores.
        let (send, mut put) = put_stream(&state, None);
        let (schema, _) = frames("Team-A");
        send.send(Ok(schema)).unwrap();
        let status = put.next_ack().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_a_descriptor_tenant_without_room() {
        let (state, dir) = open("descriptor-full", |config| config.limits.max_tenants = 1);
        state
            .ingester()
            .push_chunk_batch("team-a", &batch())
            .unwrap();
        let (send, mut put) = put_stream(&state, None);
        send.send(Ok(frames("team-b").0)).unwrap();
        let status = put.next_ack().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_a_batch_whose_tenant_lost_its_room_before_taking_a_slot() {
        let (state, dir) = open("batch-full", |config| {
            config.limits.max_tenants = 1;
            config.max_concurrent_decodes = 1;
            // Longer than the test waits, so that only the room check can end the stream.
            config.queue_timeout = Duration::from_secs(30);
        });
        let ingester = Arc::clone(state.ingester());
        let (send, mut put) = put_stream(&state, None);
        let (schema, batch) = frames("team-b");
        send.send(Ok(schema)).unwrap();
        let (status, slot) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(5), put.next_ack()),
            async {
                // The schema frame was decoded, and the stream waits for the batch frame.
                let read_bytes = read_bytes(&ingester);
                wait_for_tenant_bytes(&ingester, "team-b", |bytes| bytes == read_bytes).await;
                // Another tenant takes the only room, and the only slot is busy.
                let slot = ingester.requests().decode_slot().await.unwrap();
                ingester.push_chunk_batch("team-a", &self::batch()).unwrap();
                send.send(Ok(batch)).unwrap();
                slot
            }
        );
        let status = status
            .expect("refused without waiting for a slot")
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        drop(slot);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn fails_a_frame_that_gets_no_slot() {
        let (state, dir) = open("no-slot", |config| {
            config.max_concurrent_decodes = 1;
            config.queue_timeout = Duration::from_millis(100);
        });
        let _slot = state.ingester().requests().decode_slot().await.unwrap();
        let (send, mut put) = put_stream(&state, Some("team-a"));
        send.send(Ok(frames("team-a").0)).unwrap();
        let status = put.next_ack().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        reserved(state.ingester(), 0).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn charges_frames_after_the_schema_to_the_descriptor_tenant() {
        let (ingester, mut client, server, dir) = start("descriptor-tenant", |_| {}).await;
        let (schema, batch) = frames("team-a");
        // No tenant header: the tenant comes from the schema frame's descriptor.
        let (send, request) = manual(None);
        send.send(schema).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let read_bytes = read_bytes(&ingester);
        wait_for_tenant_bytes(&ingester, "team-a", |bytes| bytes == read_bytes).await;
        assert_eq!(
            ingester
                .requests()
                .tenant_bytes(&ingester.config().default_tenant_id),
            0
        );

        send.send(batch).await.unwrap();
        drop(send);
        assert_acks(acks.message().await.transpose(), 1);
        assert!(matches!(acks.message().await, Ok(None)));
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_batches_of_open_streams_once_not_ready() {
        let (state, mut client, server, dir) = start_with_state("not-ready", |_| {}).await;
        let (schema, batch) = frames("team-a");
        let (send, request) = manual(Some("team-a"));
        send.send(schema).await.unwrap();
        send.send(batch.clone()).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        assert_acks(acks.message().await.transpose(), 1);

        // Shutdown starts while the stream is open.
        state.set_ready(false);
        send.send(batch).await.unwrap();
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
        // `send` stays open, so the stream does not end: its batch frame just never comes.
        let (send, request) = manual(Some("team-a"));
        send.send(frames("team-a").0).await.unwrap();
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
    async fn returns_the_memory_of_a_stream_whose_acknowledgments_are_not_read() {
        let (state, endpoint, server, dir, _) = start_counting("unread", |config| {
            config.body_timeout = Duration::from_secs(1);
        })
        .await;
        let ingester = Arc::clone(state.ingester());
        // A window that one acknowledgment fills: 5 bytes of gRPC framing and 10 of `PutResult`.
        // The client does not read it, so the window stays full. HTTP/2 then holds the second
        // acknowledgment, and the server sends nothing more.
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .initial_stream_window_size(15)
            .connect()
            .await
            .unwrap();
        let mut client = Client::new(channel);
        let (schema, batch) = frames("team-a");
        let mut later = ChunkBatchBuilder::new(SchemaConfig::default());
        later
            .push_series("up", [("job", "api")], [Sample::new(2_000, 1.0)])
            .unwrap();
        let later =
            prometheus_ingest::encode_ingest_flight_data("team-a", &later.finish().unwrap().batch)
                .unwrap()
                .pop()
                .unwrap();
        // `send` stays open, so the stream does not end: its next frame just never comes.
        let (send, request) = manual(Some("team-a"));
        let acks = client.do_put(request).await.unwrap().into_inner();
        for frame in [schema, batch, later] {
            send.send(frame).await.unwrap();
        }

        // Both batches are written, and the memory reserved for the next frame is returned once
        // that does not arrive in time, although HTTP/2 holds the stream's acknowledgments.
        let read_bytes = read_bytes(&ingester);
        wait_for_tenant_bytes(&ingester, "team-a", |bytes| bytes == read_bytes).await;
        reserved(&ingester, 0).await;
        assert_eq!(ingester.cut_parts().await.unwrap().samples, 2);
        drop((send, acks));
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
        let (mut schema, batch) = frames("unused");
        schema
            .flight_descriptor
            .as_mut()
            .expect("the schema frame has a descriptor")
            .path
            .truncate(1);
        let (send, request) = manual(None);
        send.send(schema).await.unwrap();
        send.send(batch).await.unwrap();
        drop(send);
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        assert_acks(acks.message().await.transpose(), 1);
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

    #[tokio::test]
    async fn refuses_other_methods_without_reading_their_request() {
        let (_state, endpoint, server, dir, read) = start_counting("unimplemented", |_| {}).await;
        let mut client = connect_ingest_client(endpoint).await.unwrap();
        // Within the message limit, so that tonic would read and decode all of it.
        let request = FlightDescriptor::new_cmd(vec![0; 3 << 20]);
        let status = client.get_flight_info(request).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unimplemented, "{status:?}");
        let read = read.load(Ordering::Relaxed);
        assert!(read < 1 << 20, "{read} bytes were read");
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn refuses_a_descriptor_with_more_paths_than_a_tenant_before_decoding_it() {
        let (ingester, mut client, server, dir) = start("paths", |_| {}).await;
        let (mut schema, _) = frames("team-a");
        schema
            .flight_descriptor
            .as_mut()
            .unwrap()
            .path
            .extend(std::iter::repeat_n(String::new(), 100_000));
        let (send, request) = manual(Some("team-a"));
        send.send(schema).await.unwrap();
        let mut acks = client.do_put(request).await.unwrap().into_inner();
        let status = acks.message().await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
        assert!(status.message().contains("100002 segments"), "{status:?}");
        drop(send);
        reserved(&ingester, 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn counts_the_paths_of_every_descriptor_field() {
        use tonic_prost::prost::Message;

        let frame = |paths: usize| {
            FlightData {
                flight_descriptor: Some(FlightDescriptor::new_path(vec!["p".to_owned(); paths])),
                data_header: vec![1; 3].into(),
                data_body: vec![2; 300].into(),
                ..FlightData::default()
            }
            .encode_to_vec()
        };
        assert_eq!(descriptor_paths(&frame(0)), Some(0));
        assert_eq!(descriptor_paths(&frame(2)), Some(2));
        // Protobuf merges repeated message fields, appending their paths.
        let merged = [frame(2), frame(1)].concat();
        assert_eq!(
            FlightData::decode(merged.as_slice())
                .unwrap()
                .flight_descriptor
                .unwrap()
                .path
                .len(),
            3
        );
        assert_eq!(descriptor_paths(&merged), Some(3));
        assert_eq!(descriptor_paths(&[]), Some(0));
        // Truncated, and a group, which prost would skip as an unknown field.
        let truncated = frame(2);
        assert_eq!(descriptor_paths(&truncated[..truncated.len() - 1]), None);
        let group = [&[(9 << 3) | 3, (9 << 3) | 4][..], &frame(3)[..]].concat();
        assert!(FlightData::decode(group.as_slice()).is_ok());
        assert_eq!(descriptor_paths(&group), None);
    }

    #[test]
    fn retries_accept_right_away_only_for_errors_of_the_connection() {
        use std::io::{Error, ErrorKind};
        assert!(is_connection_error(&Error::from(
            ErrorKind::ConnectionReset
        )));
        assert!(is_connection_error(&Error::from(
            ErrorKind::ConnectionAborted
        )));
        // Out of file descriptors.
        assert!(!is_connection_error(&Error::from_raw_os_error(24)));
        assert!(!is_connection_error(&Error::other("x")));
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
        let (state, endpoint, server, dir, read) = start_counting("window", |config| {
            // Longer than the test waits, so that only a stall can end the streams.
            config.queue_timeout = Duration::from_secs(30);
            config.body_timeout = Duration::from_secs(30);
        })
        .await;
        let ingester = Arc::clone(state.ingester());
        let client = connect_ingest_client(endpoint).await.unwrap();
        let (schema, batch) = frames("team-a");

        // Only `team-a`'s stream gets memory, and holds it while it waits for its batch frame.
        let (send_a, request_a) = manual(Some("team-a"));
        send_a.send(schema).await.unwrap();
        let mut acks_a = client.clone().do_put(request_a).await.unwrap().into_inner();
        let read_bytes = read_bytes(&ingester);
        wait_for_tenant_bytes(&ingester, "team-a", |bytes| bytes == read_bytes).await;
        let hogs = hog(&ingester, 0).await;

        // Streams on the same connection that wait for memory, and so do not read, each with a
        // frame larger than any stream window ready to send. They share one buffer.
        let waiting = DEFAULT_MAX_CONCURRENT_STREAMS as usize - 1;
        let (stream_window, connection_window) =
            flow_control_windows(DEFAULT_MAX_CONCURRENT_STREAMS);
        let large = FlightData {
            data_body: vec![0; 2 << 20].into(),
            ..FlightData::default()
        };
        let before = read.load(Ordering::Relaxed);
        let mut waiters = Vec::new();
        for _ in 0..waiting {
            let (send, request) = manual(Some("team-b"));
            send.send(large.clone()).await.unwrap();
            let acks = client.clone().do_put(request).await.unwrap().into_inner();
            waiters.push((send, acks));
        }
        // Until their frames took what flow control lets them: their whole stream windows, or the
        // connection window if that is smaller.
        let filled = (waiting * stream_window as usize).min(connection_window as usize);
        for _ in 0..1_000 {
            if read.load(Ordering::Relaxed) - before >= filled {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let sent = read.load(Ordering::Relaxed) - before;
        assert!(sent >= filled, "{sent} bytes arrived, expected {filled}");

        send_a.send(batch).await.unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(5), acks_a.message())
            .await
            .expect("the batch frame of the stream that holds memory arrives");
        assert_acks(ack.transpose(), 1);
        drop((send_a, acks_a, waiters, hogs));
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn sheds_streams_when_request_memory_is_taken() {
        let (ingester, mut client, server, dir) = start("shed", |config| {
            config.queue_timeout = Duration::from_millis(50);
        })
        .await;

        // Two tenants hold all request memory, as slow HTTP bodies would.
        let requests = ingester.requests();
        let hogs = hog(&ingester, 0).await;
        assert_eq!(
            requests.reserved_bytes(),
            ingester.config().request_capacity()
        );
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
        reserved(&ingester, 0).await;
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
