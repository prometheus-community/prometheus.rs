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

//! HTTP endpoints: `POST /api/v1/write`, `GET /-/healthy`, and `GET /-/ready`.

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::http::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
/// Header that names the tenant of a write, `x-scope-orgid`, as in `prom-router` and the
/// `IngestAPI`. Header names are matched case-insensitively.
pub use prometheus_ingest::TENANT_HEADER;
use prometheus_ingest::{
    Compression, IngestError, RW2_ACCEPT, RW2_ACCEPT_ENCODING, Rw2ResponseHeaders,
    parse_content_encoding, parse_rw2_content_type,
};

use crate::admission::{DecodeReservation, Reservation, exhausted};
use crate::{Error, Ingester, validate_tenant_id};

/// Response header of a failing `/-/ready` that says whether the ingester is shutting down, as in
/// Prometheus.
const STOPPING_HEADER: &str = "x-prometheus-stopping";

/// Whether the ingester accepts writes, as `/-/ready` reports it. Like Prometheus, it tells a
/// server that has not finished starting apart from one that is shutting down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Readiness {
    /// Starting: writes fail with 503, and so does `/-/ready`, with `X-Prometheus-Stopping:
    /// false`.
    NotReady = 0,
    /// Writes are accepted.
    Ready = 1,
    /// Shutting down: writes fail with 503, and so does `/-/ready`, with `X-Prometheus-Stopping:
    /// true`.
    Stopping = 2,
}

/// State shared by the HTTP handlers.
#[derive(Debug)]
pub struct AppState {
    ingester: Arc<Ingester>,
    readiness: AtomicU8,
}

impl AppState {
    /// Creates the state for `ingester`. It starts out [not ready](Readiness::NotReady).
    #[must_use]
    pub fn new(ingester: Arc<Ingester>) -> Self {
        Self {
            ingester,
            readiness: AtomicU8::new(Readiness::NotReady as u8),
        }
    }

    /// Sets the state to [`Readiness::Ready`], or back to [`Readiness::NotReady`].
    pub fn set_ready(&self, ready: bool) {
        let readiness = if ready {
            Readiness::Ready
        } else {
            Readiness::NotReady
        };
        self.readiness.store(readiness as u8, Ordering::Release);
    }

    /// Sets the state to [`Readiness::Stopping`], on shutdown.
    pub fn set_stopping(&self) {
        self.readiness
            .store(Readiness::Stopping as u8, Ordering::Release);
    }

    /// Returns what `/-/ready` reports, apart from the ingester's own state. A
    /// [closed](Ingester::close) ingester counts as stopping.
    #[must_use]
    pub fn readiness(&self) -> Readiness {
        if self.ingester.is_closed() {
            return Readiness::Stopping;
        }
        match self.readiness.load(Ordering::Acquire) {
            1 => Readiness::Ready,
            2 => Readiness::Stopping,
            _ => Readiness::NotReady,
        }
    }

    pub(crate) fn ingester(&self) -> &Arc<Ingester> {
        &self.ingester
    }
}

/// Returns the router with all endpoints.
///
/// A write goes through these steps, each of which can reject it before the next costs anything:
///
/// 1. Its `Content-Type` and `Content-Encoding` are negotiated first: an unsupported
///    `Content-Type` returns 415 with an `Accept` header, and an unsupported `Content-Encoding` 415
///    with an `Accept-Encoding` header. Once both are accepted, every response carries the Remote
///    Write 2.0 written-count headers, zero unless samples were written. Then its other headers
///    are checked, and it returns 400 for malformed ones, 503 while the ingester starts or shuts
///    down or the tenant's samples wait too long for a part, and 429 if memory or local parts are
///    full.
/// 2. It returns 413 for a `Content-Length` over [`Rw2Config::max_compressed_bytes`] or over what
///    one tenant may hold.
/// 3. Its body is read within [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout),
///    reserving its memory from
///    [`IngesterConfig::max_request_bytes`](crate::IngesterConfig::max_request_bytes) as it
///    arrives.
/// 4. It reserves the memory that decoding is expected to use, then takes one of
///    [`IngesterConfig::max_concurrent_decodes`](crate::IngesterConfig::max_concurrent_decodes)
///    slots, and is decoded and committed on a blocking thread.
///
/// Waiting for memory or a slot ends after
/// [`IngesterConfig::queue_timeout`](crate::IngesterConfig::queue_timeout) with 429.
///
/// [`Rw2Config::max_compressed_bytes`]: prometheus_ingest::Rw2Config::max_compressed_bytes
pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/write", post(write))
        .route("/-/healthy", get(healthy))
        .route("/-/ready", get(ready))
        .with_state(state)
}

async fn healthy() -> &'static str {
    "Prometheus Ingester is Healthy.\n"
}

/// Fails while writes are not accepted, because the ingester is starting or shutting down, and
/// while cuts fall behind, so that writes go to other ingesters instead of piling up samples that
/// a crash would lose. Like Prometheus, a failure says in `X-Prometheus-Stopping` whether the
/// ingester is shutting down.
async fn ready(State(state): State<Arc<AppState>>) -> Response {
    let unavailable = |stopping: &'static str, message: String| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [(STOPPING_HEADER, stopping)],
            message,
        )
            .into_response()
    };
    match state.readiness() {
        Readiness::Ready => {}
        Readiness::NotReady => return unavailable("false", "Service Unavailable\n".to_owned()),
        Readiness::Stopping => return unavailable("true", "Service Unavailable\n".to_owned()),
    }
    if state.ingester.is_flush_behind() {
        let age = state.ingester.unflushed_age();
        return unavailable(
            "false",
            format!("samples have waited {age:?} to be written to local parts\n"),
        );
    }
    if state.ingester.is_local_full() {
        return unavailable(
            "false",
            format!(
                "local parts take up {} bytes, the most allowed\n",
                state.ingester.local_bytes()
            ),
        );
    }
    "Prometheus Ingester is Ready.\n".into_response()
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
    fn parse(headers: &HeaderMap, default_tenant_id: &str) -> Result<Self, Response> {
        // Like Go's `r.Header.Get`, only the first `Content-Type` counts.
        // A missing Content-Type is rejected by the decoder with 415.
        let content_type = match headers.get(CONTENT_TYPE).map(HeaderValue::to_str) {
            None => String::new(),
            Some(Ok(value)) => value.to_owned(),
            Some(Err(_)) => {
                let e = IngestError::UnsupportedContentType("not visible ASCII".to_owned());
                return Err(unsupported_response(&e.into()));
            }
        };
        let content_encodings = headers
            .get_all(CONTENT_ENCODING)
            .iter()
            .map(|v| v.to_str().map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| {
                let e = IngestError::UnsupportedContentEncoding("not visible ASCII".to_owned());
                unsupported_response(&e.into())
            })?;
        let encoding = parse_rw2_content_type(&content_type)
            .and_then(|()| parse_content_encoding(content_encodings.iter().map(String::as_str)))
            .map_err(|e| unsupported_response(&e.into()))?;

        // Negotiated: from here on every response says what was written.
        let invalid = |message: String| error_response(&Error::InvalidHeader(message));
        // A proxy that appends its own tenant header instead of replacing the client's would
        // otherwise let the client pick the tenant.
        let mut tenant_ids = headers.get_all(TENANT_HEADER).iter();
        let tenant_id = tenant_ids.next();
        if tenant_ids.next().is_some() {
            return Err(invalid(format!("{TENANT_HEADER} must be given once")));
        }
        let tenant_id = match tenant_id.map(HeaderValue::to_str) {
            None => default_tenant_id.to_owned(),
            Some(Ok(tenant_id)) => tenant_id.to_owned(),
            Some(Err(_)) => return Err(invalid(format!("{TENANT_HEADER} is not visible ASCII"))),
        };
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

async fn write(State(state): State<Arc<AppState>>, request: Request) -> Response {
    let ingester = &state.ingester;
    let config = ingester.config();
    let (parts, body) = request.into_parts();
    // Everything that rejects the request without reading its body comes first, starting with
    // content negotiation.
    let headers = match WriteHeaders::parse(&parts.headers, &config.default_tenant_id) {
        Ok(headers) => headers,
        Err(response) => return response,
    };
    match state.readiness() {
        Readiness::Ready => {}
        Readiness::NotReady => return error_response(&Error::NotReady),
        Readiness::Stopping => return error_response(&Error::Closed),
    }
    if let Err(e) = validate_tenant_id(&headers.tenant_id)
        .and_then(|()| ingester.check_room(&headers.tenant_id))
    {
        return error_response(&e);
    }
    let max_body = config.rw2.max_compressed_bytes();
    if headers.content_length.is_some_and(|len| len > max_body) {
        return error_response(&IngestError::PayloadTooLarge { limit: max_body }.into());
    }
    // A body larger than one tenant may hold can never be admitted.
    let tenant_limit = ingester.requests().tenant_limit();
    if let Some(bytes) = headers.content_length.filter(|&len| len > tenant_limit) {
        return error_response(&Error::RequestTooLarge {
            bytes,
            limit: tenant_limit,
        });
    }

    // Reserve the body as it arrives, so that a slow client holds only what it sent.
    let mut reservation = ingester.requests().reservation(&headers.tenant_id);
    let read = read_body(
        body,
        headers.content_length,
        max_body,
        tenant_limit,
        &mut reservation,
    );
    let body = match tokio::time::timeout(config.body_timeout, read).await {
        Ok(Ok(body)) => body,
        Ok(Err(e)) => return error_response(&e),
        Err(_) => return error_response(&Error::BodyTimeout(config.body_timeout)),
    };

    let room = tenant_limit.saturating_sub(body.len());
    let mut decode = DecodeReservation::estimate(&config.rw2, headers.encoding, &body, room);
    loop {
        if let Err(e) = reservation
            .resize(body.len().saturating_add(decode.bytes))
            .await
        {
            return error_response(&e);
        }
        let slot = match ingester.requests().decode_slot().await {
            Ok(slot) => slot,
            Err(e) => return error_response(&e),
        };
        // The blocking task holds the reservation and the slot until decoding and committing
        // finish, even if the client goes away and this future is dropped.
        let task_ingester = Arc::clone(ingester);
        let task_body = body.clone();
        let task_headers = (
            headers.tenant_id.clone(),
            headers.content_type.clone(),
            headers.content_encodings.clone(),
        );
        let limits = decode.limits;
        let pushed = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let (tenant_id, content_type, content_encodings) = task_headers;
            let pushed = task_ingester.push_rw2_with_limits(
                &tenant_id,
                &content_type,
                content_encodings.iter().map(String::as_str),
                &task_body,
                limits,
            );
            (pushed, reservation)
        })
        .await;
        let pushed = match pushed {
            Ok((pushed, returned)) => {
                reservation = returned;
                pushed
            }
            Err(e) => return error_response(&Error::Task(e)),
        };
        match pushed {
            Ok(written) => return written_response(written),
            Err(e) => match decode.widen(&config.rw2, &e, room) {
                // The request needs more memory than estimated. Decode it again with more
                // reserved, but first return what it holds beyond its body: two requests of a
                // tenant that each hold part of its share and wait for more would otherwise wait
                // for each other until both time out.
                Some(wider) => {
                    if let Err(e) = reservation.resize(body.len()).await {
                        return error_response(&e);
                    }
                    decode = wider;
                }
                None => return error_response(&exhausted(e)),
            },
        }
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
) -> Result<Bytes, Error> {
    let limit = content_length.unwrap_or(limit);
    // The most the body may take.
    let most = limit.min(tenant_limit);
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    // Bytes read, all of them in `chunks`, and bytes reserved for `chunks`.
    let mut len = 0usize;
    let mut reserved = 0usize;
    while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let frame = frame.map_err(|e| Error::BodyRead(e.to_string()))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.len() > most - len {
            if most < limit {
                return Err(Error::RequestTooLarge {
                    bytes: len.saturating_add(data.len()),
                    limit: tenant_limit,
                });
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
    add_written_headers(&mut response, written);
    // Like Go, advertise the supported encodings on success.
    response.headers_mut().insert(
        ACCEPT_ENCODING,
        HeaderValue::from_static(RW2_ACCEPT_ENCODING),
    );
    response
}

fn add_written_headers(response: &mut Response, written: Rw2ResponseHeaders) {
    for (name, value) in written.header_pairs() {
        // `from_bytes` lowercases the mixed-case names.
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            response.headers_mut().insert(name, value);
        }
    }
}

/// Answers a negotiated request with the status of `e` and what was written: the counts of a
/// request that was committed in part, or zero. Remote Write 2.0 senders cannot assume zero when
/// the headers are missing.
fn error_response(e: &Error) -> Response {
    let mut response = status_response(e);
    add_written_headers(&mut response, e.written().unwrap_or_default());
    response
}

/// Answers a request whose `Content-Type` or `Content-Encoding` is not supported with 415 and what
/// is supported: `Accept` for the former, `Accept-Encoding` for the latter, never both.
fn unsupported_response(e: &Error) -> Response {
    let mut response = status_response(e);
    let accept = match e {
        Error::Ingest(IngestError::UnsupportedContentType(_)) => Some((ACCEPT, RW2_ACCEPT)),
        Error::Ingest(IngestError::UnsupportedContentEncoding(_)) => {
            Some((ACCEPT_ENCODING, RW2_ACCEPT_ENCODING))
        }
        _ => None,
    };
    if let Some((name, value)) = accept {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    response
}

fn status_response(e: &Error) -> Response {
    let status =
        StatusCode::from_u16(e.http_status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, format!("{e}\n")).into_response()
}
