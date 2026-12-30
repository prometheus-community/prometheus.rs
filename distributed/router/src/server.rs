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

//! HTTP (RW 2.0 + health) and OTAP Arrow Flight ingress wiring for `prom-router`.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo, HandshakeRequest, PollInfo,
    SchemaResult, Ticket,
};
use axum::Router as AxumRouter;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::http::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use prometheus_ingest::admission::{
    AdmissionError, DecodeReservation, RequestBudget, RequestLimits, Reservation, exhausted,
};
use prometheus_ingest::{
    Compression, DEFAULT_TENANT_ID, IngestError, IngestStats, OtapBatchSink, OtapConfig,
    OtapFlightService, PromBatch, RW2_ACCEPT, RW2_ACCEPT_ENCODING, Rw2Config, Rw2Decoder,
    Rw2ResponseHeaders, TENANT_HEADER, parse_content_encoding, parse_rw2_content_type,
};
use tonic::metadata::MetadataMap;
use tonic::{Request as TonicRequest, Response as TonicResponse, Status, Streaming};

use crate::{Router, RouterError};

/// Default deadline for reading a complete compressed Remote Write 2.0 HTTP request body,
/// matching the default `remote_timeout` of Prometheus.
pub const DEFAULT_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Response header of a failing `/-/ready` that says whether the router is shutting down, as in
/// Prometheus.
const STOPPING_HEADER: &str = "x-prometheus-stopping";

/// Shared HTTP state for `prom-router`.
pub struct HttpState {
    router: Arc<Router>,
    rw2_config: Rw2Config,
    /// Tenant of writes without an `X-Scope-OrgID` header.
    default_tenant: String,
    body_read_timeout: Duration,
    requests: Arc<RequestBudget>,
    /// Idle decoders, at most [`RequestBudget::decode_slots`]. Each keeps scratch buffers sized by
    /// recent requests and trims them after spikes.
    decoders: Mutex<Vec<Rw2Decoder>>,
    ready: AtomicBool,
}

impl HttpState {
    /// Creates ready [`HttpState`] using `router` and `rw2_config`, with a request budget of the
    /// default [`RequestLimits`].
    #[must_use]
    pub fn new(router: Arc<Router>, rw2_config: Rw2Config) -> Self {
        Self {
            router,
            rw2_config,
            default_tenant: DEFAULT_TENANT_ID.to_owned(),
            body_read_timeout: DEFAULT_BODY_READ_TIMEOUT,
            requests: Arc::new(RequestBudget::new(&RequestLimits::default())),
            decoders: Mutex::default(),
            ready: AtomicBool::new(true),
        }
    }

    /// Sets the deadline for reading a complete HTTP request body, after which the request returns
    /// 503 and frees its memory, so that slow clients cannot hold request memory for long.
    pub fn with_body_read_timeout(mut self, timeout: Duration) -> Result<Self, RouterError> {
        if timeout.is_zero() {
            return Err(RouterError::InvalidConfig(
                "body_read_timeout must be greater than 0".to_owned(),
            ));
        }
        self.body_read_timeout = timeout;
        Ok(self)
    }

    /// Sets the tenant of writes without an `X-Scope-OrgID` header, [`DEFAULT_TENANT_ID`] by
    /// default. It is not checked here: the forwarder checks it like any other tenant.
    #[must_use]
    pub fn with_default_tenant(mut self, tenant_id: impl Into<String>) -> Self {
        self.default_tenant = tenant_id.into();
        self
    }

    /// Sets the memory budget and decode slots of write requests, for example one shared with an
    /// in-process ingester so that both stay within one memory limit.
    #[must_use]
    pub fn with_request_budget(mut self, requests: Arc<RequestBudget>) -> Self {
        self.requests = requests;
        self
    }

    /// Returns the memory budget and decode slots of write requests.
    #[must_use]
    pub fn request_budget(&self) -> &Arc<RequestBudget> {
        &self.requests
    }

    // TODO(bwplotka): #100 Split `/-/ready` state from write acceptance so `/api/v1/write` keeps
    // serving during a configurable shutdown drain delay.
    /// Marks the router as draining: `/-/ready` returns 503 with `X-Prometheus-Stopping: true`,
    /// and new writes return 503. Writes whose body is already being read finish.
    pub fn set_stopping(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Returns `false` once [`set_stopping`](Self::set_stopping) was called.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Decodes `body` with a pooled decoder within `limits`. Call on a blocking thread.
    fn decode(
        &self,
        headers: &WriteHeaders,
        body: &[u8],
        limits: prometheus_ingest::DecodeLimits,
    ) -> Result<(PromBatch, IngestStats), IngestError> {
        let mut decoder = self
            .decoders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_else(|| Rw2Decoder::new(self.rw2_config.clone()));
        let decoded = decoder.decode_http_with_limits(
            &headers.content_type,
            headers.content_encodings.iter().map(String::as_str),
            body,
            limits,
        );
        let mut pool = self.decoders.lock().unwrap_or_else(PoisonError::into_inner);
        if pool.len() < self.requests.decode_slots() {
            pool.push(decoder);
        }
        decoded
    }
}

/// Builds the `axum` HTTP router exposing `/api/v1/write`, `/-/healthy`, and `/-/ready`.
///
/// A write goes through these steps, each of which can reject it before the next costs anything:
///
/// 1. Its `Content-Type` and `Content-Encoding` are negotiated first: an unsupported
///    `Content-Type` returns 415 with an `Accept` header, and an unsupported `Content-Encoding` 415
///    with an `Accept-Encoding` header. Once both are accepted, every response carries the Remote
///    Write 2.0 written-count headers, zero unless samples were written. Then its other headers
///    are checked: 400 for malformed ones, 503 while the router stops, and whatever
///    [`ShardForwarder::admit`](crate::ShardForwarder::admit) rejects the tenant with.
/// 2. It returns 413 for a `Content-Length` over [`Rw2Config::max_compressed_bytes`] or over what
///    one tenant may hold of the [`RequestBudget`].
/// 3. Its body is read within the [body read timeout](HttpState::with_body_read_timeout),
///    reserving its memory from the [`RequestBudget`] as it arrives.
/// 4. It reserves the memory that decoding is expected to use, see [`DecodeReservation`], then
///    takes a decode slot, and is decoded on a blocking thread. A request that outgrows its
///    estimate is decoded again with more reserved.
/// 5. It is routed with [`Router::route_batch`], holding its memory until the shards answer, also
///    if the client goes away.
///
/// Waiting for memory or a slot ends after [`RequestLimits::queue_timeout`]: with 503 if the
/// memory of all requests or the decode slots are taken, and with 429 if the tenant's share is.
pub fn http_router(state: Arc<HttpState>) -> AxumRouter {
    AxumRouter::new()
        .route("/api/v1/write", post(rw2_write_handler))
        .route("/-/healthy", get(healthy_handler))
        .route("/-/ready", get(ready_handler))
        .with_state(state)
}

async fn healthy_handler() -> StatusCode {
    StatusCode::OK
}

/// Fails while the router stops, without peers, and while
/// [`ShardForwarder::readiness`](crate::ShardForwarder::readiness) reports that they cannot take
/// writes. Like Prometheus, a failure says in `X-Prometheus-Stopping` whether the router is
/// shutting down.
async fn ready_handler(State(state): State<Arc<HttpState>>) -> Response {
    let unavailable = |stopping: &'static str, message: String| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [(STOPPING_HEADER, stopping)],
            message,
        )
            .into_response()
    };
    if !state.is_ready() {
        return unavailable("true", "router is stopping\n".to_owned());
    }
    if let Err(message) = state.router.readiness() {
        return unavailable("false", format!("{message}\n"));
    }
    (StatusCode::OK, "ready\n").into_response()
}

/// Why a write failed, with what it wrote.
#[derive(Debug)]
enum WriteError {
    InvalidHeader(String),
    Stopping,
    BodyRead(String),
    BodyTimeout(Duration),
    Admission(AdmissionError),
    Ingest(IngestError),
    Router(RouterError),
    Task(tokio::task::JoinError),
}

impl From<AdmissionError> for WriteError {
    fn from(e: AdmissionError) -> Self {
        Self::Admission(e)
    }
}

impl From<IngestError> for WriteError {
    fn from(e: IngestError) -> Self {
        Self::Ingest(e)
    }
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidHeader(message) => write!(f, "invalid header: {message}"),
            Self::Stopping => f.write_str("router is stopping"),
            Self::BodyRead(message) => write!(f, "failed reading request body: {message}"),
            Self::BodyTimeout(timeout) => {
                write!(f, "timed out reading request body after {timeout:?}")
            }
            Self::Admission(e) => e.fmt(f),
            Self::Ingest(e) => e.fmt(f),
            // Say why each shard failed, such as the series limit of a tenant, not only that it
            // did: with one shard, the sender has no other way to learn it.
            Self::Router(e @ RouterError::PartialFailure { failures, .. }) => {
                e.fmt(f)?;
                for failure in failures {
                    write!(f, "; {}: {}", failure.peer_id, failure.error)?;
                }
                Ok(())
            }
            Self::Router(e) => e.fmt(f),
            Self::Task(e) => write!(f, "write task failed: {e}"),
        }
    }
}

impl WriteError {
    /// The HTTP status of the response. A body that does not arrive in time returns 503 rather
    /// than Prometheus' 400, so that senders retry it.
    fn http_status_code(&self) -> u16 {
        match self {
            Self::InvalidHeader(_) | Self::BodyRead(_) => 400,
            Self::Stopping | Self::BodyTimeout(_) => 503,
            Self::Admission(e) => e.http_status_code(),
            Self::Ingest(e) => e.http_status_code(),
            Self::Router(e) => e.http_status_code(),
            Self::Task(_) => 500,
        }
    }

    /// Samples written despite the error.
    fn written_samples(&self) -> u64 {
        match self {
            Self::Router(RouterError::PartialFailure {
                written_samples, ..
            }) => *written_samples,
            _ => 0,
        }
    }
}

/// The headers of a write that decoding needs.
struct WriteHeaders {
    tenant_id: String,
    content_type: String,
    content_encodings: Vec<String>,
    encoding: Compression,
    content_length: Option<usize>,
}

impl WriteHeaders {
    /// Negotiates the `Content-Type` and `Content-Encoding` first, so that a request in a format
    /// this does not speak gets 415 with what it does, then reads the other headers. Once
    /// negotiated, errors carry the written-count headers.
    fn parse(headers: &HeaderMap, default_tenant: &str) -> Result<Self, Response> {
        // Like Go's `r.Header.Get`, only the first `Content-Type` counts.
        // A missing Content-Type is rejected by the decoder with 415.
        let content_type = match headers.get(CONTENT_TYPE).map(HeaderValue::to_str) {
            None => String::new(),
            Some(Ok(value)) => value.to_owned(),
            Some(Err(_)) => {
                let e = IngestError::UnsupportedContentType("not visible ASCII".to_owned());
                return Err(unsupported_response(&e));
            }
        };
        let content_encodings = headers
            .get_all(CONTENT_ENCODING)
            .iter()
            .map(|v| v.to_str().map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| {
                let e = IngestError::UnsupportedContentEncoding("not visible ASCII".to_owned());
                unsupported_response(&e)
            })?;
        let encoding = parse_rw2_content_type(&content_type)
            .and_then(|()| parse_content_encoding(content_encodings.iter().map(String::as_str)))
            .map_err(|e| unsupported_response(&e))?;

        // Negotiated: from here on every response says what was written.
        let invalid = |message: String| error_response(&WriteError::InvalidHeader(message));
        let tenant_id = extract_http_tenant(headers, default_tenant)
            .map_err(|message| invalid(message.to_owned()))?
            .to_owned();
        let content_length = match headers.get(CONTENT_LENGTH) {
            None => None,
            Some(value) => Some(
                value
                    .to_str()
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .ok_or_else(|| invalid("Content-Length is not a number".to_owned()))?,
            ),
        };
        Ok(Self {
            tenant_id,
            content_type,
            content_encodings,
            encoding,
            content_length,
        })
    }
}

async fn rw2_write_handler(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    // Everything that rejects the request without reading its body comes first, starting with
    // content negotiation.
    let headers = match WriteHeaders::parse(&parts.headers, &state.default_tenant) {
        Ok(headers) => headers,
        Err(response) => return response,
    };
    match write(&state, headers, body).await {
        Ok(written) => written_response(written),
        Err(e) => error_response(&e),
    }
}

async fn write(
    state: &Arc<HttpState>,
    headers: WriteHeaders,
    body: Body,
) -> Result<Rw2ResponseHeaders, WriteError> {
    if !state.is_ready() {
        return Err(WriteError::Stopping);
    }
    state.router.admit(&headers.tenant_id)?;
    let max_body = state.rw2_config.max_compressed_bytes();
    if headers.content_length.is_some_and(|len| len > max_body) {
        return Err(IngestError::PayloadTooLarge { limit: max_body }.into());
    }
    // A body larger than one tenant may hold can never be admitted.
    let requests = &state.requests;
    let tenant_limit = requests.tenant_limit();
    if let Some(bytes) = headers.content_length.filter(|&len| len > tenant_limit) {
        return Err(AdmissionError::TooLarge {
            bytes,
            limit: tenant_limit,
        }
        .into());
    }

    // TODO(bwplotka): #97 Also bound the OTAP Flight streams with the request budget.
    // Reserve the body as it arrives, so that a slow client holds only what it sent.
    let mut reservation = requests.reservation(&headers.tenant_id);
    let read = read_body(
        body,
        headers.content_length,
        max_body,
        tenant_limit,
        &mut reservation,
    );
    let body = match tokio::time::timeout(state.body_read_timeout, read).await {
        Ok(body) => body?,
        Err(_) => return Err(WriteError::BodyTimeout(state.body_read_timeout)),
    };

    let headers = Arc::new(headers);
    let room = tenant_limit.saturating_sub(body.len());
    let mut decode = DecodeReservation::estimate(&state.rw2_config, headers.encoding, &body, room);
    let (batch, reservation) = loop {
        reservation
            .resize(body.len().saturating_add(decode.bytes()))
            .await?;
        let slot = requests.decode_slot().await?;
        // The blocking task holds the reservation and the slot until decoding finishes, even if
        // the client goes away and this future is dropped.
        let task_state = Arc::clone(state);
        let task_headers = Arc::clone(&headers);
        let task_body = body.clone();
        let limits = decode.limits();
        let (decoded, returned) = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let decoded = task_state.decode(&task_headers, &task_body, limits);
            (decoded, reservation)
        })
        .await
        .map_err(WriteError::Task)?;
        reservation = returned;
        match decoded {
            Ok((batch, _stats)) => break (batch, reservation),
            Err(e) => match decode.widen(&state.rw2_config, &e, room) {
                // The request needs more memory than estimated. Decode it again with more
                // reserved, but first return what it holds beyond its body: two requests of a
                // tenant that each hold part of its share and wait for more would otherwise wait
                // for each other until both time out.
                Some(wider) => {
                    reservation.resize(body.len()).await?;
                    decode = wider;
                }
                None => return Err(exhausted(e).into()),
            },
        }
    };
    drop(body);

    // The task keeps the batch's memory reserved until the shards answer, even if the client
    // goes away and this future is dropped.
    let router = Arc::clone(&state.router);
    let tenant_id = headers.tenant_id.clone();
    let routed = tokio::spawn(async move {
        let _reservation = reservation;
        let routed = router.route_batch(&tenant_id, &batch.batch).await;
        if let Err(err) = &routed {
            log_router_failure("rw2", &tenant_id, err);
        }
        routed
    })
    .await
    .map_err(WriteError::Task)?;
    // PLACEHOLDER(#58): native histograms and exemplars, which the decoder skips, are reported as
    // 0 written and the request still succeeds, until they are materialized and forwarded.
    match routed {
        Ok(outcome) => Ok(Rw2ResponseHeaders {
            written_samples: outcome.written_samples,
            written_histograms: 0,
            written_exemplars: 0,
        }),
        Err(e) => Err(WriteError::Router(e)),
    }
}

/// Most bytes of a piece that a body is read into, and so of the steps in which its memory is
/// reserved as it arrives, see [`read_body`].
const BODY_CHUNK_BYTES: usize = 64 << 10;

/// Reads `body` into one buffer of at most `limit` bytes, or of its `content_length` if it has
/// one, whose memory `reservation` holds. A body over `tenant_limit`, what one tenant may hold,
/// fails with 413.
///
/// Memory is reserved as bytes arrive, never before, so that a client that sends a large
/// `Content-Length` and then trickles its body holds only what it sent: frames are copied into
/// pieces of up to [`BODY_CHUNK_BYTES`], each reserved before it is allocated, and none past the
/// most the body may take, so a limit that is not a multiple of a piece is not reserved beyond.
/// Frames are not kept: each may hold on to the much larger read buffer it was cut from, and a
/// body sent in tiny frames would otherwise cost a handle per byte. A body of one piece is
/// returned as it is. One of several pieces is copied into one buffer at the end, each piece
/// freed once it is copied, so that the pieces and the part of the buffer written so far never
/// take much more than the body. Either way, the reservation is the body's size once this
/// returns.
async fn read_body(
    mut body: Body,
    content_length: Option<usize>,
    limit: usize,
    tenant_limit: usize,
    reservation: &mut Reservation,
) -> Result<Bytes, WriteError> {
    let limit = content_length.unwrap_or(limit);
    // The most the body may take.
    let most = limit.min(tenant_limit);
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    // Bytes read, all of them in `chunks`, and bytes reserved for `chunks`.
    let mut len = 0usize;
    let mut reserved = 0usize;
    while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let frame = frame.map_err(|e| WriteError::BodyRead(e.to_string()))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.len() > most - len {
            if most < limit {
                return Err(AdmissionError::TooLarge {
                    bytes: len.saturating_add(data.len()),
                    limit: tenant_limit,
                }
                .into());
            }
            return Err(IngestError::PayloadTooLarge { limit }.into());
        }
        let mut data = &data[..];
        while !data.is_empty() {
            if len == reserved {
                // Not zero: what is left of `data` fits within `most`.
                let piece = BODY_CHUNK_BYTES.min(most - reserved);
                reservation.resize(reserved + piece).await?;
                reserved += piece;
                chunks.push(Vec::with_capacity(piece));
            }
            let Some(chunk) = chunks.last_mut() else {
                unreachable!("a piece was just added");
            };
            let n = data.len().min(reserved - len);
            chunk.extend_from_slice(&data[..n]);
            len += n;
            data = &data[n..];
        }
    }
    if chunks.len() <= 1 {
        let mut chunk = chunks.pop().unwrap_or_default();
        chunk.shrink_to_fit();
        reservation.resize(chunk.len()).await?;
        return Ok(Bytes::from(chunk));
    }
    // The pieces are reserved. Each is freed once copied, so the pieces left and the part of the
    // buffer written so far stay within that, and the rest of the buffer is not yet touched.
    let mut buf = Vec::with_capacity(len);
    for chunk in chunks {
        buf.extend_from_slice(&chunk);
    }
    reservation.resize(len).await?;
    Ok(Bytes::from(buf))
}

fn written_response(written: Rw2ResponseHeaders) -> Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    attach_rw2_headers(response.headers_mut(), written);
    // Like Go, advertise the supported encodings on success.
    response.headers_mut().insert(
        ACCEPT_ENCODING,
        HeaderValue::from_static(RW2_ACCEPT_ENCODING),
    );
    response
}

/// Answers a negotiated request with the status of `e` and what was written: the samples of
/// shards that succeeded, or zero. Remote Write 2.0 senders cannot assume zero when the headers
/// are missing.
fn error_response(e: &WriteError) -> Response {
    let mut response = status_response(e.http_status_code(), &e.to_string());
    attach_rw2_headers(
        response.headers_mut(),
        Rw2ResponseHeaders {
            written_samples: e.written_samples(),
            written_histograms: 0,
            written_exemplars: 0,
        },
    );
    response
}

/// Answers a request whose `Content-Type` or `Content-Encoding` is not supported with 415 and what
/// is supported: `Accept` for the former, `Accept-Encoding` for the latter, never both.
fn unsupported_response(e: &IngestError) -> Response {
    let mut response = status_response(e.http_status_code(), &e.to_string());
    let accept = match e {
        IngestError::UnsupportedContentType(_) => Some((ACCEPT, RW2_ACCEPT)),
        IngestError::UnsupportedContentEncoding(_) => Some((ACCEPT_ENCODING, RW2_ACCEPT_ENCODING)),
        _ => None,
    };
    if let Some((name, value)) = accept {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    response
}

fn status_response(status: u16, message: &str) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, format!("{message}\n")).into_response()
}

fn validate_tenant_value(raw: &str) -> Result<&str, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("invalid x-scope-orgid header: must not be empty");
    }
    if !trimmed.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return Err("invalid x-scope-orgid header: must be valid visible ASCII");
    }
    Ok(trimmed)
}

fn extract_http_tenant<'a>(
    headers: &'a HeaderMap,
    default_tenant: &'a str,
) -> Result<&'a str, &'static str> {
    let mut values = headers.get_all(TENANT_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(default_tenant);
    };
    if values.next().is_some() {
        return Err("multiple x-scope-orgid headers are not allowed");
    }
    let raw = first
        .to_str()
        .map_err(|_| "invalid x-scope-orgid header: must be valid visible ASCII")?;
    validate_tenant_value(raw)
}

fn extract_grpc_tenant<'a>(
    metadata: &'a MetadataMap,
    default_tenant: &'a str,
) -> Result<&'a str, Status> {
    let mut values = metadata.get_all(TENANT_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(default_tenant);
    };
    if values.next().is_some() {
        return Err(Status::invalid_argument(
            "multiple x-scope-orgid metadata values are not allowed",
        ));
    }
    let raw = first.to_str().map_err(|_| {
        Status::invalid_argument("invalid x-scope-orgid header: must be valid visible ASCII")
    })?;
    validate_tenant_value(raw).map_err(Status::invalid_argument)
}

fn log_router_failure(protocol: &str, tenant_id: &str, err: &RouterError) {
    if let RouterError::PartialFailure {
        written_samples,
        failures,
    } = err
    {
        for failure in failures {
            eprintln!(
                "router {protocol} shard forward failed: tenant={tenant_id} peer={} endpoint={} written_samples={written_samples} err={}",
                failure.peer_id, failure.endpoint, failure.error
            );
        }
    }
}

fn attach_rw2_headers(headers: &mut HeaderMap, rw2: Rw2ResponseHeaders) {
    for (name, val) in rw2.header_pairs() {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&val),
        ) {
            headers.insert(hn, hv);
        }
    }
}

/// [`OtapBatchSink`] adapter that forwards normalized OTAP batches through [`Router`].
pub struct RouterOtapSink {
    router: Arc<Router>,
    tenant_id: String,
}

impl RouterOtapSink {
    /// Creates an OTAP sink routing incoming batches under `tenant_id`.
    #[must_use]
    pub fn new(router: Arc<Router>, tenant_id: impl Into<String>) -> Self {
        Self {
            router,
            tenant_id: tenant_id.into(),
        }
    }
}

impl OtapBatchSink for RouterOtapSink {
    fn ingest(
        &self,
        batch: PromBatch,
        _stats: IngestStats,
    ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>> {
        Box::pin(async move {
            self.router
                .route_batch(&self.tenant_id, &batch.batch)
                .await
                .map(|_| ())
                .map_err(|err| {
                    log_router_failure("otap", &self.tenant_id, &err);
                    err.into_ingest_error()
                })
        })
    }
}

type InnerFlight = OtapFlightService<RouterOtapSink>;

/// Arrow Flight `do_put` service routing incoming OTAP streams through [`Router`], honoring
/// per-stream `x-scope-orgid` gRPC metadata and falling back to a configured default tenant when
/// absent.
///
/// Wraps [`OtapFlightService`] in `prometheus-router` so core `prometheus-ingest` stays untouched.
pub struct RouterOtapFlightService {
    router: Arc<Router>,
    otap_config: OtapConfig,
    default_tenant: String,
    default_inner: InnerFlight,
}

impl RouterOtapFlightService {
    /// Creates a new [`RouterOtapFlightService`] using `default_tenant` when a stream omits
    /// `x-scope-orgid` metadata.
    #[must_use]
    pub fn new(
        router: Arc<Router>,
        otap_config: OtapConfig,
        default_tenant: impl Into<String>,
    ) -> Self {
        let default_tenant = default_tenant.into();
        let default_inner = OtapFlightService::new(
            otap_config.clone(),
            Arc::new(RouterOtapSink::new(
                Arc::clone(&router),
                default_tenant.clone(),
            )),
        );
        Self {
            router,
            otap_config,
            default_tenant,
            default_inner,
        }
    }

    /// Wraps this service into a tonic [`FlightServiceServer`] with decoding limits aligned to
    /// [`OtapConfig::max_batch_bytes`].
    #[must_use]
    pub fn into_server(self) -> FlightServiceServer<Self> {
        let max_msg_bytes = self.otap_config.max_batch_bytes();
        FlightServiceServer::new(self).max_decoding_message_size(max_msg_bytes)
    }
}

#[tonic::async_trait]
impl FlightService for RouterOtapFlightService {
    type HandshakeStream = <InnerFlight as FlightService>::HandshakeStream;
    type ListFlightsStream = <InnerFlight as FlightService>::ListFlightsStream;
    type DoGetStream = <InnerFlight as FlightService>::DoGetStream;
    type DoPutStream = <InnerFlight as FlightService>::DoPutStream;
    type DoActionStream = <InnerFlight as FlightService>::DoActionStream;
    type ListActionsStream = <InnerFlight as FlightService>::ListActionsStream;
    type DoExchangeStream = <InnerFlight as FlightService>::DoExchangeStream;

    async fn handshake(
        &self,
        request: TonicRequest<Streaming<HandshakeRequest>>,
    ) -> Result<TonicResponse<Self::HandshakeStream>, Status> {
        self.default_inner.handshake(request).await
    }

    async fn list_flights(
        &self,
        request: TonicRequest<Criteria>,
    ) -> Result<TonicResponse<Self::ListFlightsStream>, Status> {
        self.default_inner.list_flights(request).await
    }

    async fn get_flight_info(
        &self,
        request: TonicRequest<FlightDescriptor>,
    ) -> Result<TonicResponse<FlightInfo>, Status> {
        self.default_inner.get_flight_info(request).await
    }

    async fn poll_flight_info(
        &self,
        request: TonicRequest<FlightDescriptor>,
    ) -> Result<TonicResponse<PollInfo>, Status> {
        self.default_inner.poll_flight_info(request).await
    }

    async fn get_schema(
        &self,
        request: TonicRequest<FlightDescriptor>,
    ) -> Result<TonicResponse<SchemaResult>, Status> {
        self.default_inner.get_schema(request).await
    }

    async fn do_get(
        &self,
        request: TonicRequest<Ticket>,
    ) -> Result<TonicResponse<Self::DoGetStream>, Status> {
        self.default_inner.do_get(request).await
    }

    async fn do_put(
        &self,
        request: TonicRequest<Streaming<FlightData>>,
    ) -> Result<TonicResponse<Self::DoPutStream>, Status> {
        // TODO(bwplotka): #97 Hold a cross-connection stream permit inside the returned
        // `DoPutStream` so long-lived OTAP streams stay bounded across connections.
        let override_tenant = {
            let tenant = extract_grpc_tenant(request.metadata(), &self.default_tenant)?;
            (tenant != self.default_tenant).then(|| tenant.to_owned())
        };
        match override_tenant {
            None => self.default_inner.do_put(request).await,
            Some(tenant) => {
                // `OtapFlightService::do_put` already builds per-stream normalizer state, so
                // binding the validated tenant on a stream-scoped sink avoids cross-tenant mixing
                // without changing the core `OtapBatchSink` trait.
                let inner = OtapFlightService::new(
                    self.otap_config.clone(),
                    Arc::new(RouterOtapSink::new(Arc::clone(&self.router), tenant)),
                );
                inner.do_put(request).await
            }
        }
    }

    async fn do_exchange(
        &self,
        request: TonicRequest<Streaming<FlightData>>,
    ) -> Result<TonicResponse<Self::DoExchangeStream>, Status> {
        self.default_inner.do_exchange(request).await
    }

    async fn do_action(
        &self,
        request: TonicRequest<Action>,
    ) -> Result<TonicResponse<Self::DoActionStream>, Status> {
        self.default_inner.do_action(request).await
    }

    async fn list_actions(
        &self,
        request: TonicRequest<Empty>,
    ) -> Result<TonicResponse<Self::ListActionsStream>, Status> {
        self.default_inner.list_actions(request).await
    }
}

/// Builds a [`RouterOtapFlightService`] backed by `router` for OTAP Arrow Flight `do_put` ingress.
#[must_use]
pub fn otap_flight_service(
    router: Arc<Router>,
    otap_config: OtapConfig,
    default_tenant: impl Into<String>,
) -> RouterOtapFlightService {
    RouterOtapFlightService::new(router, otap_config, default_tenant)
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;

    use super::*;

    #[test]
    fn extract_http_tenant_validates_present_header_and_defaults_when_missing() {
        let headers = HeaderMap::new();
        assert_eq!(
            extract_http_tenant(&headers, DEFAULT_TENANT_ID),
            Ok(DEFAULT_TENANT_ID)
        );
        assert_eq!(extract_http_tenant(&headers, "team-z"), Ok("team-z"));

        let mut valid = HeaderMap::new();
        valid.insert(TENANT_HEADER, HeaderValue::from_static("team-a"));
        assert_eq!(extract_http_tenant(&valid, "team-z"), Ok("team-a"));

        let mut non_ascii = HeaderMap::new();
        non_ascii.insert(
            TENANT_HEADER,
            HeaderValue::from_bytes("équipe-a".as_bytes()).unwrap(),
        );
        assert!(extract_http_tenant(&non_ascii, DEFAULT_TENANT_ID).is_err());

        let mut empty = HeaderMap::new();
        empty.insert(TENANT_HEADER, HeaderValue::from_static(""));
        assert!(extract_http_tenant(&empty, DEFAULT_TENANT_ID).is_err());

        let mut blank = HeaderMap::new();
        blank.insert(TENANT_HEADER, HeaderValue::from_static("   "));
        assert!(extract_http_tenant(&blank, DEFAULT_TENANT_ID).is_err());

        let mut dup = HeaderMap::new();
        dup.append(TENANT_HEADER, HeaderValue::from_static("team-a"));
        dup.append(TENANT_HEADER, HeaderValue::from_static("team-b"));
        assert!(extract_http_tenant(&dup, DEFAULT_TENANT_ID).is_err());
    }

    /// Reads `body` within a `limit` and a tenant limit of `tenant_limit`, returning the status of
    /// a failure and its message, and checks that the reservation is the body's size.
    async fn read(
        body: Body,
        limit: usize,
        tenant_limit: usize,
    ) -> Result<Bytes, (StatusCode, String)> {
        let budget = Arc::new(RequestBudget::new(&RequestLimits {
            max_bytes: 1 << 30,
            max_tenant_bytes: tenant_limit,
            decode_slots: 1,
            queue_timeout: Duration::from_secs(1),
        }));
        let mut reservation = budget.reservation("team-a");
        let read = read_body(body, None, limit, tenant_limit, &mut reservation).await;
        match read {
            Ok(bytes) => {
                assert_eq!(reservation.bytes(), bytes.len());
                Ok(bytes)
            }
            Err(e) => Err((
                StatusCode::from_u16(e.http_status_code()).unwrap(),
                e.to_string(),
            )),
        }
    }

    #[tokio::test]
    async fn read_body_distinguishes_size_limits_from_stream_errors() {
        // Single-chunk and multi-chunk bodies within the limit succeed.
        assert_eq!(
            read(Body::from("hello"), 5, 1 << 20).await.unwrap(),
            Bytes::from_static(b"hello")
        );
        let chunks = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"he")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"llo")),
        ]);
        assert_eq!(
            read(Body::from_stream(chunks), 5, 1 << 20).await.unwrap(),
            Bytes::from_static(b"hello")
        );

        // Fixed-length and streamed bodies over the limit, or over what the tenant may hold,
        // return 413 Payload Too Large.
        let (status, _) = read(Body::from("too big"), 4, 1 << 20).await.unwrap_err();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        let oversized_stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"abc")),
            Ok(Bytes::from_static(b"de")),
        ]);
        let (status, _) = read(Body::from_stream(oversized_stream), 4, 1 << 20)
            .await
            .unwrap_err();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        let (status, message) = read(Body::from("too big"), 1 << 20, 4).await.unwrap_err();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(message.contains("one tenant may hold"), "got: {message}");

        // Stream/transport read failures return 400 Bad Request, not 413.
        let broken_stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"ab")),
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "malformed chunked body",
            )),
        ]);
        let (status, msg) = read(Body::from_stream(broken_stream), 1024, 1 << 20)
            .await
            .unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(msg.contains("malformed chunked body"), "got: {msg}");

        // Bodies of several pieces are put together.
        let big = vec![7u8; 3 * BODY_CHUNK_BYTES + 1];
        let frames = futures_util::stream::iter(
            big.chunks(1000)
                .map(|c| Ok::<Bytes, std::io::Error>(Bytes::copy_from_slice(c)))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            read(Body::from_stream(frames), 1 << 20, 1 << 20)
                .await
                .unwrap(),
            Bytes::from(big)
        );
    }

    #[tokio::test]
    async fn rw2_write_times_out_stalled_body_with_503() {
        use axum::http::Request;
        use tower::ServiceExt;

        let router = Arc::new(Router::new(Arc::new(crate::StaticDiscovery::default())));
        assert!(matches!(
            HttpState::new(Arc::clone(&router), Rw2Config::default())
                .with_body_read_timeout(Duration::ZERO),
            Err(RouterError::InvalidConfig(_))
        ));

        let state = Arc::new(
            HttpState::new(router, Rw2Config::default())
                .with_body_read_timeout(Duration::from_millis(50))
                .unwrap(),
        );
        let stalled = futures_util::stream::once(async {
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"ab"))
        })
        .chain(futures_util::stream::pending());
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/write")
            .header(CONTENT_TYPE, prometheus_ingest::RW2_CONTENT_TYPE)
            .header(CONTENT_ENCODING, "snappy")
            .body(Body::from_stream(stalled))
            .unwrap();
        let resp = tokio::time::timeout(
            Duration::from_secs(2),
            http_router(Arc::clone(&state)).oneshot(req),
        )
        .await
        .expect("stalled body handler should time out")
        .unwrap();
        // Senders retry 503, and the memory of the body is freed.
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers()
                .get(prometheus_ingest::HEADER_WRITTEN_SAMPLES)
                .unwrap(),
            "0"
        );
        assert_eq!(state.request_budget().reserved_bytes(), 0);
    }
}
