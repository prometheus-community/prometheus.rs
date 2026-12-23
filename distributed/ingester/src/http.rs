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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Extension, Request, State};
use axum::http::header::{CONTENT_ENCODING, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::Ingester;

/// Header that names the tenant of a write, as in Cortex and Mimir.
pub const TENANT_HEADER: &str = "X-Scope-OrgID";

/// State shared by the HTTP handlers.
#[derive(Debug)]
pub struct AppState {
    ingester: Arc<Ingester>,
    ready: AtomicBool,
    /// Permits for [`IngesterConfig::max_inflight_requests`](crate::IngesterConfig) writes.
    inflight: Arc<Semaphore>,
}

/// The permit of one write in flight. The handler moves a clone into the blocking task, so that
/// the permit is held until decoding and committing finish, even if the client goes away first.
#[derive(Clone)]
struct InflightPermit {
    _permit: Arc<OwnedSemaphorePermit>,
}

impl AppState {
    /// Creates the state for `ingester`. It starts out not ready.
    #[must_use]
    pub fn new(ingester: Arc<Ingester>) -> Self {
        let inflight = Arc::new(Semaphore::new(ingester.config().max_inflight_requests));
        Self {
            ingester,
            ready: AtomicBool::new(false),
            inflight,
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
/// Request bodies are limited to the compressed size that the ingester's
/// [`Rw2Config`](prometheus_ingest::Rw2Config) accepts. At most
/// [`IngesterConfig::max_inflight_requests`](crate::IngesterConfig) write bodies are read at a
/// time; others wait before their body is read, leaving it to TCP flow control.
pub fn router(state: Arc<AppState>) -> Router {
    let body_limit = state.ingester.config().rw2.max_compressed_bytes();
    let write_route = post(write).route_layer(middleware::from_fn_with_state(
        Arc::clone(&state),
        limit_inflight,
    ));
    Router::new()
        .route("/api/v1/write", write_route)
        .route("/-/healthy", get(healthy))
        .route("/-/ready", get(ready))
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(state)
}

/// Takes a permit for the request to hold while its body is read, decoded, and committed. Runs
/// before the body extractor.
async fn limit_inflight(
    State(state): State<Arc<AppState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let Ok(permit) = Arc::clone(&state.inflight).acquire_owned().await else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "ingester is shutting down\n",
        )
            .into_response();
    };
    request.extensions_mut().insert(InflightPermit {
        _permit: Arc::new(permit),
    });
    next.run(request).await
}

async fn healthy() -> &'static str {
    "Prometheus Ingester is Healthy.\n"
}

async fn ready(State(state): State<Arc<AppState>>) -> Response {
    if state.is_ready() {
        "Prometheus Ingester is Ready.\n".into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable\n").into_response()
    }
}

async fn write(
    State(state): State<Arc<AppState>>,
    Extension(permit): Extension<InflightPermit>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !state.is_ready() {
        return (StatusCode::SERVICE_UNAVAILABLE, "ingester is not ready\n").into_response();
    }
    let tenant_id = match headers.get(TENANT_HEADER).map(HeaderValue::to_str) {
        None => state.ingester.config().default_tenant_id.clone(),
        Some(Ok(tenant_id)) => tenant_id.to_owned(),
        Some(Err(_)) => return bad_request(format!("{TENANT_HEADER} is not visible ASCII")),
    };
    // A missing Content-Type is rejected by the decoder with 415.
    let content_type = match headers.get(CONTENT_TYPE).map(HeaderValue::to_str) {
        None => String::new(),
        Some(Ok(value)) => value.to_owned(),
        Some(Err(_)) => return bad_request("Content-Type is not visible ASCII".to_owned()),
    };
    let content_encodings: Vec<String> = match headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .map(|v| v.to_str().map(str::to_owned))
        .collect()
    {
        Ok(values) => values,
        Err(_) => return bad_request("Content-Encoding is not visible ASCII".to_owned()),
    };

    let ingester = Arc::clone(&state.ingester);
    let pushed = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        ingester.push_rw2(
            &tenant_id,
            &content_type,
            content_encodings.iter().map(String::as_str),
            &body,
        )
    })
    .await;

    match pushed {
        Ok(Ok(written)) => {
            let mut response = StatusCode::NO_CONTENT.into_response();
            for (name, value) in written.header_pairs() {
                // `from_bytes` lowercases the mixed-case names.
                if let (Ok(name), Ok(value)) = (
                    HeaderName::from_bytes(name.as_bytes()),
                    HeaderValue::from_str(&value),
                ) {
                    response.headers_mut().insert(name, value);
                }
            }
            response
        }
        Ok(Err(e)) => {
            let status = StatusCode::from_u16(e.http_status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (status, format!("{e}\n")).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n")).into_response(),
    }
}

fn bad_request(message: String) -> Response {
    (StatusCode::BAD_REQUEST, message + "\n").into_response()
}
