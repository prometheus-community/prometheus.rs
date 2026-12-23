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
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::http::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use prometheus_ingest::{
    IngestError, RW2_ACCEPT, RW2_ACCEPT_ENCODING, Rw2ResponseHeaders, parse_content_encoding,
    parse_rw2_content_type,
};

use crate::admission::DecodeReservation;
use crate::{Error, Ingester, validate_tenant_id};

/// Header that names the tenant of a write. Header names are matched case-insensitively.
pub const TENANT_HEADER: &str = "X-Prom-Tenant";

/// State shared by the HTTP handlers.
#[derive(Debug)]
pub struct AppState {
    ingester: Arc<Ingester>,
    ready: AtomicBool,
}

impl AppState {
    /// Creates the state for `ingester`. It starts out not ready.
    #[must_use]
    pub fn new(ingester: Arc<Ingester>) -> Self {
        Self {
            ingester,
            ready: AtomicBool::new(false),
        }
    }

    /// Sets what `/-/ready` reports, and whether writes are accepted.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }
}

/// Returns the router with all endpoints.
///
/// A write goes through these steps, each of which can reject it before the next costs anything:
///
/// 1. Its headers are checked, and it returns 429 if memory or local parts are full, or 503 if the
///    tenant's samples wait too long for a part. An unsupported `Content-Type` returns 415 with an
///    `Accept` header, and an unsupported `Content-Encoding` 415 with an `Accept-Encoding` header.
///    Once both are accepted, every response carries the Remote Write 2.0 written-count headers,
///    zero unless samples were written.
/// 2. It reserves its `Content-Length`, or [`Rw2Config::max_compressed_bytes`] without one, from
///    [`IngesterConfig::max_request_bytes`](crate::IngesterConfig::max_request_bytes), and returns
///    413 for a larger body.
/// 3. Its body is read within [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout).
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

/// Fails while writes are not accepted, and while cuts fall behind, so that writes go to other
/// ingesters instead of piling up samples that a crash would lose.
async fn ready(State(state): State<Arc<AppState>>) -> Response {
    if !state.is_ready() {
        return (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable\n").into_response();
    }
    if state.ingester.is_flush_behind() {
        let age = state.ingester.unflushed_age();
        let message = format!("samples have waited {age:?} to be written to local parts\n");
        return (StatusCode::SERVICE_UNAVAILABLE, message).into_response();
    }
    if state.ingester.is_local_full() {
        let message = format!(
            "local parts take up {} bytes, the most allowed\n",
            state.ingester.local_bytes()
        );
        return (StatusCode::SERVICE_UNAVAILABLE, message).into_response();
    }
    "Prometheus Ingester is Ready.\n".into_response()
}

/// The headers of a write that decoding needs.
struct WriteHeaders {
    tenant_id: String,
    content_type: String,
    content_encodings: Vec<String>,
    content_length: Option<usize>,
}

impl WriteHeaders {
    fn parse(headers: &HeaderMap, default_tenant_id: &str) -> Result<Self, Response> {
        // A proxy that appends its own tenant header instead of replacing the client's would
        // otherwise let the client pick the tenant.
        let mut tenant_ids = headers.get_all(TENANT_HEADER).iter();
        let tenant_id = tenant_ids.next();
        if tenant_ids.next().is_some() {
            return Err(bad_request(format!("{TENANT_HEADER} must be given once")));
        }
        let tenant_id = match tenant_id.map(HeaderValue::to_str) {
            None => default_tenant_id.to_owned(),
            Some(Ok(tenant_id)) => tenant_id.to_owned(),
            Some(Err(_)) => {
                return Err(bad_request(format!("{TENANT_HEADER} is not visible ASCII")));
            }
        };
        // Like Go's `r.Header.Get`, only the first `Content-Type` counts.
        // A missing Content-Type is rejected by the decoder with 415.
        let content_type = match headers.get(CONTENT_TYPE).map(HeaderValue::to_str) {
            None => String::new(),
            Some(Ok(value)) => value.to_owned(),
            Some(Err(_)) => {
                return Err(bad_request("Content-Type is not visible ASCII".to_owned()));
            }
        };
        let content_encodings = headers
            .get_all(CONTENT_ENCODING)
            .iter()
            .map(|v| v.to_str().map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| bad_request("Content-Encoding is not visible ASCII".to_owned()))?;
        let content_length = match headers.get(CONTENT_LENGTH) {
            None => None,
            Some(value) => Some(
                value
                    .to_str()
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .ok_or_else(|| bad_request("Content-Length is not a number".to_owned()))?,
            ),
        };
        Ok(Self {
            tenant_id,
            content_type,
            content_encodings,
            content_length,
        })
    }
}

async fn write(State(state): State<Arc<AppState>>, request: Request) -> Response {
    if !state.is_ready() {
        return (StatusCode::SERVICE_UNAVAILABLE, "ingester is not ready\n").into_response();
    }
    let ingester = &state.ingester;
    let config = ingester.config();
    let (parts, body) = request.into_parts();
    let headers = match WriteHeaders::parse(&parts.headers, &config.default_tenant_id) {
        Ok(headers) => headers,
        Err(response) => return response,
    };
    // Everything that rejects the request without reading its body comes first, starting with
    // content negotiation.
    let encoding = match parse_rw2_content_type(&headers.content_type)
        .and_then(|()| parse_content_encoding(headers.content_encodings.iter().map(String::as_str)))
    {
        Ok(encoding) => encoding,
        Err(e) => return unsupported_response(&e.into()),
    };
    // Negotiated: from here on every response says what was written.
    if let Err(e) = validate_tenant_id(&headers.tenant_id)
        .and_then(|()| ingester.check_room(&headers.tenant_id))
    {
        return error_response(&e);
    }
    let max_body = config.rw2.max_compressed_bytes();
    if headers.content_length.is_some_and(|len| len > max_body) {
        return error_response(&IngestError::PayloadTooLarge { limit: max_body }.into());
    }

    // Reserve the body before reading it. Without a `Content-Length`, the body may be as large as
    // the limit.
    let mut reservation = ingester.requests().reservation(&headers.tenant_id);
    let reserved = headers.content_length.unwrap_or(max_body);
    if let Err(e) = reservation.resize(reserved).await {
        return error_response(&e);
    }
    let body = match tokio::time::timeout(config.body_timeout, read_body(body, reserved)).await {
        Ok(Ok(body)) => body,
        Ok(Err(e)) => return error_response(&e),
        Err(_) => return error_response(&Error::BodyTimeout(config.body_timeout)),
    };

    let mut decode = DecodeReservation::estimate(&config.rw2, encoding, &body);
    let room = ingester
        .requests()
        .tenant_limit()
        .saturating_sub(body.len());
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
                // reserved.
                Some(wider) => decode = wider,
                None => return error_response(&e),
            },
        }
    }
}

/// Reads `body` into one buffer of at most `limit` bytes.
///
/// The buffer is allocated up front with room for `limit` bytes. Pages that are never written to
/// are not backed by memory, and reading into it never reallocates, so the request never holds more
/// than its body plus the reservation for it.
async fn read_body(mut body: Body, limit: usize) -> Result<Bytes, Error> {
    let mut buf = Vec::with_capacity(limit);
    while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let frame = frame.map_err(|e| Error::BodyRead(e.to_string()))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.len() > limit - buf.len() {
            return Err(IngestError::PayloadTooLarge { limit }.into());
        }
        buf.extend_from_slice(&data);
    }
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

fn bad_request(message: String) -> Response {
    (StatusCode::BAD_REQUEST, message + "\n").into_response()
}
