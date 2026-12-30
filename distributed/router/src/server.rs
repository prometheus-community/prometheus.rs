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

use std::error::Error;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Router as AxumRouter};
use futures_util::{Stream, StreamExt};
use prometheus_ingest::{
    DEFAULT_TENANT_ID, IngestError, IngestStats, OtapBatchSink, OtapConfig, OtapFlightService,
    PromBatch, Rw2Config, Rw2Decoder, Rw2ResponseHeaders, TENANT_HEADER,
};
use tonic::metadata::MetadataMap;
use tonic::{Request as TonicRequest, Response as TonicResponse, Status, Streaming};

use crate::metrics;
use crate::{Router, RouterError};

/// Default deadline for reading a complete compressed Remote Write 2.0 HTTP request body.
pub const DEFAULT_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Shared HTTP state for `prom-router`.
pub struct HttpState {
    router: Arc<Router>,
    rw2_config: Rw2Config,
    body_read_timeout: Duration,
    ready: AtomicBool,
}

impl HttpState {
    /// Creates ready [`HttpState`] using `router` and `rw2_config`.
    #[must_use]
    pub fn new(router: Arc<Router>, rw2_config: Rw2Config) -> Self {
        Self {
            router,
            rw2_config,
            body_read_timeout: DEFAULT_BODY_READ_TIMEOUT,
            ready: AtomicBool::new(true),
        }
    }

    /// Sets the deadline for reading a complete HTTP request body before returning 408.
    pub fn with_body_read_timeout(mut self, timeout: Duration) -> Result<Self, RouterError> {
        if timeout.is_zero() {
            return Err(RouterError::InvalidConfig(
                "body_read_timeout must be greater than 0".to_owned(),
            ));
        }
        self.body_read_timeout = timeout;
        Ok(self)
    }

    // TODO(bwplotka): #100 Split `/-/ready` state from write acceptance so `/api/v1/write` keeps
    // serving during a configurable shutdown drain delay.
    /// Marks the router as draining (`/-/ready` returns 503).
    pub fn set_stopping(&self) {
        self.ready.store(false, Ordering::Release);
    }
}

/// Builds the `axum` HTTP router exposing `/api/v1/write`, `/metrics`, `/-/healthy`, and
/// `/-/ready`.
pub fn http_router(state: Arc<HttpState>) -> AxumRouter {
    AxumRouter::new()
        .route("/api/v1/write", post(rw2_write_handler))
        .route("/metrics", get(metrics_handler))
        .route("/-/healthy", get(healthy_handler))
        .route("/-/ready", get(ready_handler))
        .with_state(state)
}

async fn metrics_handler(State(state): State<Arc<HttpState>>) -> Response {
    (
        [(header::CONTENT_TYPE, metrics::CONTENT_TYPE)],
        state.router.metrics().render(),
    )
        .into_response()
}

async fn healthy_handler() -> StatusCode {
    StatusCode::OK
}

async fn ready_handler(State(state): State<Arc<HttpState>>) -> Response {
    if !state.ready.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(
                HeaderName::from_static("x-prometheus-stopping"),
                HeaderValue::from_static("true"),
            )],
            "router is stopping\n",
        )
            .into_response();
    }
    if !state.router.has_peers() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "no ingester peers available\n",
        )
            .into_response();
    }
    (StatusCode::OK, "ready\n").into_response()
}

/// Response extension that marks a client that went away while the body was read. The status is only
/// seen by a client that closed nothing but its sending side.
#[derive(Clone, Copy, Debug)]
struct ClientGone;

async fn rw2_write_handler(
    State(state): State<Arc<HttpState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let metrics = &state.router.metrics().remote_write;
    let in_flight = metrics.start();
    let resp = handle_rw2_write(&state, &headers, body).await;
    if resp.extensions().get::<ClientGone>().is_some() {
        // Dropping it counts the request as canceled.
        drop(in_flight);
    } else if resp.status() == StatusCode::NO_CONTENT {
        in_flight.finish_ok();
    } else {
        in_flight.finish_code(metrics::http_code(resp.status()));
    }
    resp
}

async fn handle_rw2_write(state: &HttpState, headers: &HeaderMap, body: Body) -> Response {
    if !state.ready.load(Ordering::Acquire) {
        return (StatusCode::SERVICE_UNAVAILABLE, "router is stopping").into_response();
    }

    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let encodings: Vec<&str> = headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    let tenant_id = match extract_http_tenant(headers) {
        Ok(id) => id,
        Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
    };

    // TODO(bwplotka): #97 Acquire a global in-flight request or byte budget before reading the
    // body and shed overload with HTTP 503.
    let max_bytes = state.rw2_config.max_compressed_bytes();
    let raw_body = match read_bounded_body(body, max_bytes, state.body_read_timeout).await {
        Ok(bytes) => bytes,
        Err(err) => return err.into_response(),
    };

    // TODO(bwplotka): #102 Reuse `Rw2Decoder` scratch buffers via a thread-local or bounded pool
    // and offload decompression and decoding off Tokio workers with `benchfmt` benchmarks.
    let mut decoder = Rw2Decoder::new(state.rw2_config.clone());
    let (decoded, stats) = match decoder.decode_http(content_type, encodings, &raw_body) {
        Ok(out) => out,
        Err(err) => {
            let status = StatusCode::from_u16(err.http_status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            return (status, err.to_string()).into_response();
        }
    };

    let metrics = &state.router.metrics().remote_write;
    metrics.received.inc_by(stats.written_samples);
    let on_written = |samples| {
        metrics.written.inc_by(samples);
    };
    match state
        .router
        .route_batch_counting(tenant_id, &decoded.batch, on_written)
        .await
    {
        Ok(outcome) => {
            let rw2_headers = Rw2ResponseHeaders {
                written_samples: outcome.written_samples,
                written_histograms: 0,
                written_exemplars: 0,
            };
            let mut resp = StatusCode::NO_CONTENT.into_response();
            attach_rw2_headers(resp.headers_mut(), rw2_headers);
            resp
        }
        Err(err) => {
            log_router_failure("rw2", tenant_id, &err);
            let status = StatusCode::from_u16(err.http_status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let written = match &err {
                RouterError::PartialFailure {
                    written_samples, ..
                } => *written_samples,
                _ => 0,
            };
            let mut resp = (status, err.to_string()).into_response();
            attach_rw2_headers(
                resp.headers_mut(),
                Rw2ResponseHeaders {
                    written_samples: written,
                    written_histograms: 0,
                    written_exemplars: 0,
                },
            );
            resp
        }
    }
}

/// Response to a request whose body could not be read.
type BodyError = (StatusCode, Option<Extension<ClientGone>>, String);

/// Returns whether reading a body failed because the connection ended, and not because the client
/// sent something invalid, such as a malformed chunk.
///
/// This works for HTTP/1 only: the errors of HTTP/2 do not expose their cause.
fn is_client_gone(err: &axum::Error) -> bool {
    let mut cause = err.source();
    while let Some(err) = cause {
        if let Some(err) = err.downcast_ref::<io::Error>() {
            return matches!(
                err.kind(),
                io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::TimedOut
            );
        }
        cause = err.source();
    }
    false
}

async fn read_bounded_body(
    body: Body,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Bytes, BodyError> {
    // Reject bodies whose known lower bound already exceeds the limit before reading frames.
    if body.size_hint().lower() > max_bytes as u64 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            None,
            format!("request body exceeds maximum compressed size of {max_bytes} bytes"),
        ));
    }
    tokio::time::timeout(timeout, async move {
        let mut stream = body.into_data_stream();
        let mut first: Option<Bytes> = None;
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|err| {
                (
                    StatusCode::BAD_REQUEST,
                    is_client_gone(&err).then_some(Extension(ClientGone)),
                    format!("failed reading request body: {err}"),
                )
            })?;
            if chunk.is_empty() {
                continue;
            }
            let current_len = first.as_ref().map_or(buf.len(), Bytes::len);
            if current_len.saturating_add(chunk.len()) > max_bytes {
                return Err((
                    StatusCode::PAYLOAD_TOO_LARGE,
                    None,
                    format!("request body exceeds maximum compressed size of {max_bytes} bytes"),
                ));
            }
            if first.is_none() && buf.is_empty() {
                first = Some(chunk);
            } else {
                if let Some(prev) = first.take() {
                    buf.reserve(prev.len().saturating_add(chunk.len()));
                    buf.extend_from_slice(&prev);
                }
                buf.extend_from_slice(&chunk);
            }
        }
        Ok(first.unwrap_or_else(|| Bytes::from(buf)))
    })
    .await
    .map_err(|_| {
        (
            StatusCode::REQUEST_TIMEOUT,
            None,
            format!("timed out reading request body after {timeout:?}"),
        )
    })?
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

fn extract_http_tenant(headers: &HeaderMap) -> Result<&str, &'static str> {
    let mut values = headers.get_all(TENANT_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(DEFAULT_TENANT_ID);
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

// [`OtapBatchSink`] adapter that forwards normalized OTAP batches through [`Router`].
// Kept private to this module because `RouterOtapFlightService` owns both tenant extraction and
// error counting (including decode errors that never reach the sink).
struct RouterOtapSink {
    router: Arc<Router>,
    tenant_id: String,
}

impl RouterOtapSink {
    #[must_use]
    fn new(router: Arc<Router>, tenant_id: impl Into<String>) -> Self {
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
        stats: IngestStats,
    ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>> {
        Box::pin(async move {
            let otap = &self.router.metrics().otap;
            otap.received.inc_by(stats.written_samples);
            let in_flight = otap.start();
            let result = self
                .router
                .route_batch_counting(&self.tenant_id, &batch.batch, |samples| {
                    otap.written.inc_by(samples);
                })
                .await;
            match &result {
                Ok(_) => in_flight.finish_ok(),
                // `RouterOtapFlightService` counts all errors, because batches that fail to decode
                // do not get here.
                Err(_) => in_flight.finish_uncounted(),
            }
            result.map(|_| ()).map_err(|err| {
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

    async fn do_put_for_tenant(
        &self,
        request: TonicRequest<Streaming<FlightData>>,
    ) -> Result<TonicResponse<<Self as FlightService>::DoPutStream>, Status> {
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
}

type BoxedStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl FlightService for RouterOtapFlightService {
    type HandshakeStream = BoxedStream<HandshakeResponse>;
    type ListFlightsStream = BoxedStream<FlightInfo>;
    type DoGetStream = BoxedStream<FlightData>;
    type DoPutStream = BoxedStream<PutResult>;
    type DoActionStream = BoxedStream<arrow_flight::Result>;
    type ListActionsStream = BoxedStream<ActionType>;
    type DoExchangeStream = BoxedStream<FlightData>;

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
        let router = Arc::clone(&self.router);
        // Successful batches are counted by `RouterOtapSink`, because empty flushes are
        // acknowledged as well.
        let count_error = move |status: &Status| {
            router
                .metrics()
                .otap
                .inc_code(metrics::grpc_code(status.code()));
        };
        match self.do_put_for_tenant(request).await {
            Ok(resp) => Ok(resp.map(|acks| -> Self::DoPutStream {
                Box::pin(acks.inspect(move |ack| {
                    if let Err(status) = ack {
                        count_error(status);
                    }
                }))
            })),
            Err(status) => {
                count_error(&status);
                Err(status)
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
    use super::*;

    #[test]
    fn extract_http_tenant_validates_present_header_and_defaults_when_missing() {
        let headers = HeaderMap::new();
        assert_eq!(extract_http_tenant(&headers), Ok(DEFAULT_TENANT_ID));

        let mut valid = HeaderMap::new();
        valid.insert(TENANT_HEADER, HeaderValue::from_static("team-a"));
        assert_eq!(extract_http_tenant(&valid), Ok("team-a"));

        let mut non_ascii = HeaderMap::new();
        non_ascii.insert(
            TENANT_HEADER,
            HeaderValue::from_bytes("équipe-a".as_bytes()).unwrap(),
        );
        assert!(extract_http_tenant(&non_ascii).is_err());

        let mut empty = HeaderMap::new();
        empty.insert(TENANT_HEADER, HeaderValue::from_static(""));
        assert!(extract_http_tenant(&empty).is_err());

        let mut blank = HeaderMap::new();
        blank.insert(TENANT_HEADER, HeaderValue::from_static("   "));
        assert!(extract_http_tenant(&blank).is_err());

        let mut dup = HeaderMap::new();
        dup.append(TENANT_HEADER, HeaderValue::from_static("team-a"));
        dup.append(TENANT_HEADER, HeaderValue::from_static("team-b"));
        assert!(extract_http_tenant(&dup).is_err());
    }

    #[tokio::test]
    async fn read_bounded_body_distinguishes_size_limit_from_stream_errors() {
        // Single-chunk and multi-chunk bodies within the limit succeed.
        assert_eq!(
            read_bounded_body(Body::from("hello"), 5, DEFAULT_BODY_READ_TIMEOUT)
                .await
                .unwrap(),
            Bytes::from_static(b"hello")
        );
        let chunks = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"he")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"llo")),
        ]);
        assert_eq!(
            read_bounded_body(Body::from_stream(chunks), 5, DEFAULT_BODY_READ_TIMEOUT)
                .await
                .unwrap(),
            Bytes::from_static(b"hello")
        );

        // Fixed-length and streamed oversized bodies return 413 Payload Too Large.
        let (status, gone, _) =
            read_bounded_body(Body::from("too big"), 4, DEFAULT_BODY_READ_TIMEOUT)
                .await
                .unwrap_err();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(gone.is_none());

        let oversized_stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"abc")),
            Ok(Bytes::from_static(b"de")),
        ]);
        let (status, gone, _) = read_bounded_body(
            Body::from_stream(oversized_stream),
            4,
            DEFAULT_BODY_READ_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(gone.is_none());

        // Stream/transport read failures return 400 Bad Request, not 413. Only the end of the
        // connection means that the client is gone.
        for (kind, client_gone) in [
            (io::ErrorKind::InvalidInput, false),
            (io::ErrorKind::UnexpectedEof, true),
            (io::ErrorKind::ConnectionReset, true),
        ] {
            let broken_stream = futures_util::stream::iter(vec![
                Ok::<Bytes, io::Error>(Bytes::from_static(b"ab")),
                Err(io::Error::new(kind, "malformed chunked body")),
            ]);
            let (status, gone, msg) = read_bounded_body(
                Body::from_stream(broken_stream),
                1024,
                DEFAULT_BODY_READ_TIMEOUT,
            )
            .await
            .unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(gone.is_some(), client_gone, "{kind:?}");
            assert!(msg.contains("malformed chunked body"), "got: {msg}");
        }
    }

    #[tokio::test]
    async fn rw2_write_times_out_stalled_body_with_408() {
        use axum::http::Request;
        use tower::ServiceExt;

        let router = Arc::new(Router::new(Arc::new(crate::StaticDiscovery::default())));
        assert!(matches!(
            HttpState::new(Arc::clone(&router), Rw2Config::default())
                .with_body_read_timeout(Duration::ZERO),
            Err(RouterError::InvalidConfig(_))
        ));

        let state = Arc::new(
            HttpState::new(Arc::clone(&router), Rw2Config::default())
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
            .body(Body::from_stream(stalled))
            .unwrap();
        let resp = tokio::time::timeout(Duration::from_secs(2), http_router(state).oneshot(req))
            .await
            .expect("stalled body handler should time out")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::REQUEST_TIMEOUT);
        let text = router.metrics().render();
        assert!(
            text.contains("remote_write_requests_total{code=\"408\"} 1\n"),
            "{text}"
        );
    }
}
