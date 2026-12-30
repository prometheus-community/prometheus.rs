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

//! Remote Write 2.0 over HTTP into an ingester, through the `prom-router` endpoints with a
//! [`LocalForwarder`] as their only shard, as `prometheus-distributed ingest` serves them.

#![cfg(feature = "router")]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, Request, StatusCode};
use common::{Series, TempDir, rw2_body};
use prometheus_ingest::{RW2_ACCEPT, RW2_ACCEPT_ENCODING, RW2_CONTENT_TYPE, TENANT_HEADER};
use prometheus_ingester::{DECODER_RETAINED_BYTES, Ingester, IngesterConfig, LocalForwarder};
use prometheus_router::{HttpState, http_router as router};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tower::ServiceExt;

const UP: &[(&str, &str)] = &[("__name__", "up"), ("job", "api")];

fn setup(
    dir: &TempDir,
    config: impl FnOnce(&mut IngesterConfig),
) -> (Arc<HttpState>, Arc<Ingester>) {
    let mut cfg = IngesterConfig::new(dir.path());
    config(&mut cfg);
    let ingester = Arc::new(Ingester::open(cfg).unwrap());
    (state_of(&ingester), ingester)
}

fn state_of(ingester: &Arc<Ingester>) -> Arc<HttpState> {
    let forwarder = LocalForwarder::new(Arc::clone(ingester));
    Arc::new(forwarder.into_http_state().unwrap())
}

fn write_request(tenant: Option<&str>, content_type: &str, body: Vec<u8>) -> Request<Body> {
    let mut request = Request::post("/api/v1/write")
        .header("Content-Type", content_type)
        .header("Content-Encoding", "snappy");
    if let Some(tenant) = tenant {
        request = request.header(TENANT_HEADER, tenant);
    }
    request.body(Body::from(body)).unwrap()
}

/// A write with exactly `headers`, so that tests can leave out or repeat any of them.
fn raw_write(headers: &[(&str, &str)], body: Vec<u8>) -> Request<Body> {
    let mut request = Request::post("/api/v1/write");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.body(Body::from(body)).unwrap()
}

const SAMPLES_WRITTEN: &str = "x-prometheus-remote-write-samples-written";

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, axum::http::HeaderMap) {
    let response = app.clone().oneshot(request).await.unwrap();
    (response.status(), response.headers().clone())
}

#[tokio::test]
async fn write_commits_samples_for_the_tenant() {
    let dir = TempDir::new("http-write");
    let (state, ingester) = setup(&dir, |_| {});
    let app = router(state);
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0), (2_000, 1.0)],
    }]);

    let (status, headers) = send(
        &app,
        write_request(Some("team-a"), RW2_CONTENT_TYPE, body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "2");
    assert_eq!(headers["x-prometheus-remote-write-histograms-written"], "0");

    // Without the header, samples go to the default tenant.
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body.clone())).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // The tenant header is the one `prom-router` and `IngestAPI` use, in any case.
    assert_eq!(TENANT_HEADER, prometheus_ingest::TENANT_HEADER);
    let (status, _) = send(
        &app,
        raw_write(
            &[
                ("Content-Type", RW2_CONTENT_TYPE),
                ("Content-Encoding", "snappy"),
                ("X-Scope-OrgID", "team-a"),
            ],
            body,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    ingester.cut_parts().await.unwrap();
    let tenants: Vec<_> = ingester
        .list_parts()
        .unwrap()
        .into_iter()
        .map(|p| p.tenant_id)
        .collect();
    assert_eq!(tenants, ["anonymous", "team-a"]);
}

#[tokio::test]
async fn writes_without_a_tenant_go_to_the_configured_default_tenant() {
    let dir = TempDir::new("http-default-tenant");
    let (state, ingester) = setup(&dir, |c| c.default_tenant_id = "team-z".to_owned());
    let app = router(state);
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    ingester.cut_parts().await.unwrap();
    let tenants: Vec<_> = ingester
        .list_parts()
        .unwrap()
        .into_iter()
        .map(|p| p.tenant_id)
        .collect();
    assert_eq!(tenants, ["team-z"]);
}

#[tokio::test]
async fn write_larger_than_a_table_returns_413() {
    let dir = TempDir::new("http-larger-than-a-table");
    let (state, _ingester) = setup(&dir, |c| c.limits.per_tenant.max_table_samples = 1024);
    let app = router(state);
    let (status, headers) = send(
        &app,
        write_request(None, RW2_CONTENT_TYPE, many_samples(0, 2048)),
    )
    .await;
    // Retrying cannot help, so it is not the 400 of other requests the ingester rejects either.
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(headers[SAMPLES_WRITTEN], "0");
}

#[tokio::test]
async fn commits_take_a_decode_slot() {
    use prometheus_ingest::{Compression, IngestError, Rw2Decoder};
    use prometheus_router::{Peer, ShardForwarder};

    let dir = TempDir::new("commit-slots");
    let mut config = IngesterConfig::new(dir.path());
    config.max_concurrent_decodes = 1;
    config.queue_timeout = Duration::from_millis(50);
    let ingester = Arc::new(Ingester::open(config).unwrap());
    let (batch, _) = Rw2Decoder::new(ingester.config().rw2.clone())
        .decode_compressed(
            Compression::Snappy,
            &rw2_body(&[Series {
                labels: UP,
                samples: &[(1_000, 1.0)],
            }]),
        )
        .unwrap();
    let forwarder = LocalForwarder::new(Arc::clone(&ingester));
    let peer = Peer::new("local", "local");

    // While decodes hold every slot, a commit waits for one, and gives up with 503 like they do.
    let slot = ingester.requests().decode_slot().await.unwrap();
    let err = forwarder
        .forward(&peer, "a", batch.batch.clone())
        .await
        .unwrap_err();
    assert!(matches!(err.error, IngestError::Unavailable(_)), "{err}");
    assert_eq!(err.written_samples, 0);
    assert_eq!(ingester.memory_bytes(), 0, "nothing was committed");

    drop(slot);
    let written = forwarder.forward(&peer, "a", batch.batch).await.unwrap();
    assert_eq!(written, 1);
}

#[tokio::test]
async fn write_maps_errors_to_remote_write_status_codes() {
    let dir = TempDir::new("http-errors");
    let (state, ingester) = setup(&dir, |c| c.max_local_bytes = 1);
    let app = router(state);
    let body = || {
        rw2_body(&[Series {
            labels: UP,
            samples: &[(1_000, 1.0)],
        }])
    };

    // Errors after content negotiation say that nothing was written.
    let (status, headers) = send(&app, write_request(Some("a/b"), RW2_CONTENT_TYPE, body())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(headers[SAMPLES_WRITTEN], "0");
    let (status, _) = send(&app, write_request(None, "application/x-protobuf", body())).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (status, headers) = send(
        &app,
        write_request(None, RW2_CONTENT_TYPE, b"junk".to_vec()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(headers[SAMPLES_WRITTEN], "0");

    // Once a part fills the local disk budget, senders are told to retry.
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body())).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    ingester.cut_parts().await.unwrap();
    let (status, headers) = send(&app, write_request(None, RW2_CONTENT_TYPE, body())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[SAMPLES_WRITTEN], "0");
    // Readiness fails too, so that the ingester stops getting writes it would reject, but it is
    // not stopping.
    let ready = Request::get("/-/ready").body(Body::empty()).unwrap();
    let (status, headers) = send(&app, ready).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["x-prometheus-stopping"], "false");
}

#[tokio::test]
async fn write_negotiates_content_type_and_encoding() {
    let dir = TempDir::new("http-negotiate");
    let (state, ingester) = setup(&dir, |_| {});
    let app = router(state);
    let body = || {
        rw2_body(&[Series {
            labels: UP,
            samples: &[(1_000, 1.0)],
        }])
    };
    let content_type = ("Content-Type", RW2_CONTENT_TYPE);

    // An unsupported Content-Type says which are supported, and never which encodings.
    for headers in [
        &[("Content-Encoding", "snappy")][..],
        &[
            ("Content-Type", "application/x-protobuf"),
            ("Content-Encoding", "gzip"),
        ][..],
    ] {
        let (status, headers) = send(&app, raw_write(headers, body())).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(headers["accept"], RW2_ACCEPT);
        assert!(!headers.contains_key("accept-encoding"));
        assert!(!headers.contains_key(SAMPLES_WRITTEN));
    }

    // An unsupported, empty, or repeated Content-Encoding says which encodings are supported.
    for encodings in [
        &["gzip"][..],
        &["snappy, zstd"],
        &["snappy", "zstd"],
        &["", ""],
    ] {
        let mut headers = vec![content_type];
        headers.extend(encodings.iter().map(|e| ("Content-Encoding", *e)));
        let (status, headers) = send(&app, raw_write(&headers, body())).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{encodings:?}");
        assert_eq!(headers["accept-encoding"], RW2_ACCEPT_ENCODING);
        assert!(!headers.contains_key("accept"));
        assert!(!headers.contains_key(SAMPLES_WRITTEN));
    }

    // Values that are not visible ASCII cannot be supported either.
    let not_ascii = HeaderValue::from_bytes(b"snappy\xff").unwrap();
    for (name, accept) in [
        ("content-type", "accept"),
        ("content-encoding", "accept-encoding"),
    ] {
        let mut request = raw_write(&[content_type, ("Content-Encoding", "snappy")], body());
        request.headers_mut().insert(name, not_ascii.clone());
        let (status, headers) = send(&app, request).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{name}");
        assert!(headers.contains_key(accept), "{name}");
        assert!(!headers.contains_key(SAMPLES_WRITTEN));
    }

    // Like Go, a missing Content-Encoding means snappy.
    let (status, headers) = send(&app, raw_write(&[content_type], body())).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers[SAMPLES_WRITTEN], "1");
    assert_eq!(headers["accept-encoding"], RW2_ACCEPT_ENCODING);

    // Encoded by Go Prometheus `writev2`, see crates/ingest/tools/rw2-fixtures.
    let zstd = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/ingest/rw2/basic.zstd.bin"
    ))
    .unwrap();
    let request = raw_write(&[content_type, ("Content-Encoding", "zstd")], zstd);
    let (status, headers) = send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers[SAMPLES_WRITTEN], "6");

    ingester.cut_parts().await.unwrap();
    assert_eq!(ingester.list_parts().unwrap().len(), 1);
}

#[tokio::test]
async fn write_rejects_malformed_headers_with_what_was_written() {
    let dir = TempDir::new("http-tenant-twice");
    let (state, ingester) = setup(&dir, |_| {});
    let app = router(state);
    let body = || {
        rw2_body(&[Series {
            labels: UP,
            samples: &[(1_000, 1.0)],
        }])
    };
    let mut twice = write_request(Some("team-a"), RW2_CONTENT_TYPE, body());
    twice
        .headers_mut()
        .append(TENANT_HEADER, "team-b".parse().unwrap());
    let mut not_ascii = write_request(None, RW2_CONTENT_TYPE, body());
    not_ascii.headers_mut().insert(
        TENANT_HEADER,
        HeaderValue::from_bytes(b"team-\xff").unwrap(),
    );
    let mut bad_length = write_request(None, RW2_CONTENT_TYPE, body());
    bad_length
        .headers_mut()
        .insert("Content-Length", "ten".parse().unwrap());
    for request in [twice, not_ascii, bad_length] {
        let (status, headers) = send(&app, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // The request was negotiated, so it says that nothing was written.
        assert_eq!(headers[SAMPLES_WRITTEN], "0");
    }
    ingester.cut_parts().await.unwrap();
    assert!(ingester.list_parts().unwrap().is_empty());
}

#[tokio::test]
async fn small_bodies_without_a_length_reserve_only_what_arrives() {
    let dir = TempDir::new("http-chunked");
    // One tenant may hold less than the largest body, so reserving that up front would fail.
    let (state, ingester) = setup(&dir, tight_requests);
    let app = router(state);
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    let request = write_request(Some("team-a"), RW2_CONTENT_TYPE, body);
    assert!(!request.headers().contains_key("content-length"));
    let (status, headers) = send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers[SAMPLES_WRITTEN], "1");
    assert_eq!(ingester.request_bytes(), 0);

    // A body without a length that grows past what the tenant may hold is still rejected.
    let large = vec![0; REQUEST_BYTES];
    let (status, _) = send(&app, write_request(Some("team-a"), RW2_CONTENT_TYPE, large)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(ingester.request_bytes(), 0);
}

#[tokio::test]
async fn write_over_the_series_limit_returns_400_with_what_was_written() {
    let dir = TempDir::new("http-series-limit");
    let (state, _) = setup(&dir, |c| c.limits.per_tenant.max_series_bytes = 2 << 10);
    let app = router(state);
    let pods: Vec<String> = (0..100).map(|i| format!("pod-{i:03}")).collect();
    let labels: Vec<[(&str, &str); 2]> = pods
        .iter()
        .map(|pod| [("__name__", "up"), ("pod", pod.as_str())])
        .collect();
    let series: Vec<Series<'_>> = labels
        .iter()
        .map(|labels| Series {
            labels,
            samples: &[(1_000, 1.0)],
        })
        .collect();
    let response = app
        .oneshot(write_request(None, RW2_CONTENT_TYPE, rw2_body(&series)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let written: u64 = response.headers()["x-prometheus-remote-write-samples-written"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(written > 0 && written < 100, "{written}");
    // The response says why, not only that the shard failed.
    let message = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let message = String::from_utf8_lossy(&message);
    assert!(message.contains("series"), "{message}");
}

#[tokio::test]
async fn write_rejects_bodies_over_the_limit() {
    let dir = TempDir::new("http-limit");
    let (state, _) = setup(&dir, |c| {
        c.rw2 = c.rw2.clone().with_max_compressed_bytes(16).unwrap();
    });
    let app = router(state);
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    assert!(body.len() > 16);
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    // A `Content-Length` over the limit is rejected before the body is read. The body is empty,
    // so reading it would fail to decode instead.
    let mut request = write_request(None, RW2_CONTENT_TYPE, Vec::new());
    request
        .headers_mut()
        .insert("Content-Length", "17".parse().unwrap());
    let (status, headers) = send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(headers[SAMPLES_WRITTEN], "0");
}

#[tokio::test]
async fn health_and_readiness() {
    let dir = TempDir::new("http-health");
    let ingester = Arc::new(Ingester::open(IngesterConfig::new(dir.path())).unwrap());
    let state = state_of(&ingester);
    let app = router(Arc::clone(&state));
    let get = |path: &str| Request::get(path).body(Body::empty()).unwrap();
    let write = || {
        let body = rw2_body(&[Series {
            labels: UP,
            samples: &[(1_000, 1.0)],
        }]);
        write_request(None, RW2_CONTENT_TYPE, body)
    };
    const STOPPING: &str = "x-prometheus-stopping";

    assert_eq!(send(&app, get("/-/healthy")).await.0, StatusCode::OK);
    let (status, headers) = send(&app, get("/-/ready")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!headers.contains_key(STOPPING));
    assert_eq!(send(&app, write()).await.0, StatusCode::NO_CONTENT);

    // Shutting down: writes and readiness fail, with `X-Prometheus-Stopping: true` as in
    // Prometheus.
    state.set_stopping();
    assert_eq!(send(&app, get("/-/healthy")).await.0, StatusCode::OK);
    let (status, headers) = send(&app, get("/-/ready")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[STOPPING], "true");
    let response = app.clone().oneshot(write()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[SAMPLES_WRITTEN], "0");
    let message = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&message).contains("stopping"),
        "{message:?}"
    );

    // A closed ingester cannot take writes, whatever the router's state.
    let state = state_of(&ingester);
    let app = router(Arc::clone(&state));
    ingester.close();
    let response = app.clone().oneshot(get("/-/ready")).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[STOPPING], "false");
    let message = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&message).contains("shutting down"),
        "{message:?}"
    );
    let (status, headers) = send(&app, write()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[SAMPLES_WRITTEN], "0");
}

fn go_request() -> Vec<u8> {
    // Encoded by Go Prometheus `writev2`, see crates/ingest/tools/rw2-fixtures.
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/ingest/rw2/basic.snappy.bin"
    ))
    .unwrap()
}

async fn go_request_rows(config: impl FnOnce(&mut IngesterConfig)) -> Vec<common::Row> {
    let dir = TempDir::new("http-go");
    let (state, ingester) = setup(&dir, config);
    let app = router(state);
    let (status, headers) = send(&app, write_request(None, RW2_CONTENT_TYPE, go_request())).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // From testdata/ingest/rw2/expected.json.
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "6");
    assert_eq!(headers["x-prometheus-remote-write-histograms-written"], "0");

    ingester.cut_parts().await.unwrap();
    let parts = ingester.list_parts().unwrap();
    assert_eq!(parts.len(), 1);
    let mut rows = common::read_rows(&parts[0]).await;
    rows.sort_by(|a, b| (&a.name, &a.samples).cmp(&(&b.name, &b.samples)));
    rows
}

const DURATION_SAMPLES: [(i64, u64); 2] = [
    (1_700_000_005_000, 13_817_043_656_772_681_728),
    (1_700_000_020_000, 4_614_256_656_552_045_848),
];

#[tokio::test]
async fn write_keeps_ha_replicas_apart_by_default() {
    let rows = go_request_rows(|_| {}).await;
    let names: Vec<_> = rows.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "http.server.duration.seconds",
            "http_requests_total",
            "http_requests_total"
        ]
    );
    assert_eq!(rows[0].samples, DURATION_SAMPLES);
    assert_ne!(rows[1].series_id, rows[2].series_id);
}

#[tokio::test]
async fn write_merges_ha_replicas_without_the_replica_label() {
    let rows = go_request_rows(|c| {
        let ingest = c
            .rw2
            .ingest()
            .clone()
            .with_replica_labels(["replica"])
            .unwrap();
        c.rw2 = c.rw2.clone().with_ingest(ingest);
    })
    .await;
    let names: Vec<_> = rows.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(
        names,
        ["http.server.duration.seconds", "http_requests_total"]
    );
    assert_eq!(rows[0].samples, DURATION_SAMPLES);
    // Both replicas send 1_700_000_000_000, which is kept once. The stale marker keeps its bits.
    assert_eq!(
        rows[1].samples,
        [
            (1_700_000_000_000, 4_631_178_160_564_600_832),
            (1_700_000_015_000, 4_632_233_691_727_265_792),
            (1_700_000_030_000, 9_218_868_437_227_405_314),
        ]
    );
}

/// Serves `state` on a local port, for tests that need a real connection.
async fn serve(state: Arc<HttpState>) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await });
    addr
}

/// Sends a write with a chunked body of `chunk` bytes per chunk, which the server reads as one
/// frame each, and returns the status line.
async fn write_chunked(
    addr: std::net::SocketAddr,
    tenant: &str,
    body: &[u8],
    chunk: usize,
) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: ingester\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n\
         Content-Encoding: snappy\r\n{TENANT_HEADER}: {tenant}\r\nTransfer-Encoding: \
         chunked\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    // The server may answer and close the connection before the body is sent, for one too large.
    let send = async {
        for part in body.chunks(chunk) {
            stream
                .write_all(format!("{:x}\r\n", part.len()).as_bytes())
                .await?;
            stream.write_all(part).await?;
            stream.write_all(b"\r\n").await?;
            stream.flush().await?;
        }
        stream.write_all(b"0\r\n\r\n").await
    };
    let _ = send.await;
    read_status(&mut stream).await
}

/// A write of `count` samples from timestamp `from`, with values that do not compress, so that
/// 20,000 samples take more than 128 KiB.
fn many_samples(from: i64, count: i64) -> Vec<u8> {
    let samples: Vec<_> = (from..from + count)
        .map(|ts| {
            (
                ts,
                f64::from_bits((ts as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 2),
            )
        })
        .collect();
    rw2_body(&[Series {
        labels: UP,
        samples: &samples,
    }])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_of_many_frames_are_put_together() {
    let dir = TempDir::new("http-frames");
    let (state, ingester) = setup(&dir, |_| {});
    let addr = serve(Arc::clone(&state)).await;
    let app = router(state);
    const COUNT: i64 = 20_000;
    // Several pieces of 64 KiB.
    assert!(
        many_samples(0, COUNT).len() > 2 * (64 << 10),
        "{}",
        many_samples(0, COUNT).len()
    );

    // Many tiny frames, frames that straddle the pieces, and one frame larger than a piece.
    let mut from = 0;
    for chunk in [64, 1_000, usize::MAX] {
        let status = write_chunked(addr, "team-a", &many_samples(from, COUNT), chunk).await;
        assert_eq!(status, "HTTP/1.1 204 No Content", "chunks of {chunk} bytes");
        assert_eq!(ingester.request_bytes(), 0);
        from += COUNT;
    }
    // And a body with a length, read into the same pieces.
    let body = many_samples(from, COUNT);
    let len = body.len();
    let mut request = write_request(Some("team-a"), RW2_CONTENT_TYPE, body);
    request
        .headers_mut()
        .insert("Content-Length", len.to_string().parse().unwrap());
    let (status, headers) = send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers[SAMPLES_WRITTEN], COUNT.to_string());
    assert_eq!(ingester.request_bytes(), 0);

    ingester.cut_parts().await.unwrap();
    let parts = ingester.list_parts().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(common::read_part(&parts[0]).await.1, 4 * COUNT as usize);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_without_a_length_fit_a_small_tenant_share() {
    let dir = TempDir::new("http-small-share");
    // Less than one piece of 64 KiB.
    let (state, ingester) = setup(&dir, |c| c.max_tenant_request_bytes = 32 << 10);
    let addr = serve(state).await;
    let small = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    let status = write_chunked(addr, "team-a", &small, usize::MAX).await;
    assert_eq!(status, "HTTP/1.1 204 No Content");
    assert_eq!(ingester.request_bytes(), 0);

    // A body over the share fails once it gets there, with 413.
    let large = many_samples(0, 10_000);
    assert!(large.len() > 32 << 10);
    let status = write_chunked(addr, "team-a", &large, 1_000).await;
    assert_eq!(status, "HTTP/1.1 413 Payload Too Large");
    assert_eq!(ingester.request_bytes(), 0);
}

/// Sends the headers of a write and all but the last byte of its body, and waits until the
/// ingester has reserved memory for all of it.
async fn start_slow_write(
    addr: std::net::SocketAddr,
    ingester: &Ingester,
    tenant: &str,
    content_length: usize,
) -> TcpStream {
    let before = ingester.request_bytes();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: ingester\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n\
         Content-Encoding: snappy\r\n{TENANT_HEADER}: {tenant}\r\nContent-Length: \
         {content_length}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream
        .write_all(&vec![0; content_length - 1])
        .await
        .unwrap();
    for _ in 0..1_000 {
        if ingester.request_bytes() >= before + content_length {
            return stream;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the slow write never reserved its memory");
}

async fn read_status(stream: &mut TcpStream) -> String {
    let mut response = vec![0; 1024];
    let n = stream.read(&mut response).await.unwrap();
    String::from_utf8_lossy(&response[..n])
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

fn small_write(tenant: &str) -> Request<Body> {
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    let len = body.len();
    let mut request = write_request(Some(tenant), RW2_CONTENT_TYPE, body);
    request
        .headers_mut()
        .insert("Content-Length", len.to_string().parse().unwrap());
    request
}

/// Request memory without the pooled decoder, for one decode slot.
const REQUEST_BYTES: usize = 4 << 20;

fn tight_requests(c: &mut IngesterConfig) {
    c.max_concurrent_decodes = 1;
    c.max_request_bytes = REQUEST_BYTES + DECODER_RETAINED_BYTES;
    c.max_tenant_request_bytes = REQUEST_BYTES / 2;
    // Far apart, so that a slow host cannot make a wait for memory look like one for a body.
    c.body_timeout = Duration::from_secs(3);
    c.queue_timeout = Duration::from_millis(50);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_bodies_time_out_and_do_not_block_other_tenants() {
    let dir = TempDir::new("http-slow");
    let (state, ingester) = setup(&dir, tight_requests);
    let addr = serve(Arc::clone(&state)).await;
    let app = router(state);

    // A slow client holds all the request memory its tenant may use.
    let mut slow = start_slow_write(addr, &ingester, "slow", REQUEST_BYTES / 2).await;
    let started = Instant::now();
    // More requests of that tenant are rejected at once, without waiting.
    let (status, _) = send(&app, small_write("slow")).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    // Other tenants are not affected.
    let (status, _) = send(&app, small_write("team-a")).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // The slow client is cut off with a status that senders retry, and its memory is freed.
    assert_eq!(
        read_status(&mut slow).await,
        "HTTP/1.1 503 Service Unavailable"
    );
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_eq!(ingester.request_bytes(), 0);
    let (status, _) = send(&app, small_write("slow")).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_reserve_memory_only_as_it_arrives() {
    let dir = TempDir::new("http-trickle");
    let (state, ingester) = setup(&dir, tight_requests);
    let addr = serve(Arc::clone(&state)).await;
    let app = router(state);

    // Clients that declare the most their tenant may hold but send only 100 bytes hold one piece
    // each, not what they declared.
    let mut idle = Vec::new();
    for _ in 0..4 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let head = format!(
            "POST /api/v1/write HTTP/1.1\r\nHost: ingester\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n\
             Content-Encoding: snappy\r\n{TENANT_HEADER}: idle\r\nContent-Length: {}\r\n\r\n",
            REQUEST_BYTES / 2
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&[0; 100]).await.unwrap();
        idle.push(stream);
    }
    for _ in 0..1_000 {
        if ingester.request_bytes() >= 4 * (64 << 10) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(ingester.request_bytes(), 4 * (64 << 10));
    for tenant in ["idle", "team-a"] {
        let (status, _) = send(&app, small_write(tenant)).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{tenant}");
    }
    drop(idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_request_memory_returns_503_after_a_short_wait() {
    let dir = TempDir::new("http-busy");
    let (state, ingester) = setup(&dir, tight_requests);
    let addr = serve(Arc::clone(&state)).await;
    let app = router(state);

    // Two slow tenants hold all the request memory between them.
    let mut slow = Vec::new();
    for tenant in ["slow-1", "slow-2"] {
        slow.push(start_slow_write(addr, &ingester, tenant, REQUEST_BYTES / 2).await);
    }
    let started = Instant::now();
    // A limit of the whole ingester, which senders retry, unlike the 429 of a tenant's share.
    let (status, _) = send(&app, small_write("team-a")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    // After the queue timeout, not after the slow bodies time out.
    assert!(started.elapsed() < Duration::from_secs(2));

    // A body larger than what one tenant may hold can never be admitted.
    let mut too_large = small_write("team-a");
    too_large.headers_mut().insert(
        "Content-Length",
        (REQUEST_BYTES / 2 + 1).to_string().parse().unwrap(),
    );
    let (status, _) = send(&app, too_large).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    for mut stream in slow {
        assert_eq!(
            read_status(&mut stream).await,
            "HTTP/1.1 503 Service Unavailable"
        );
    }
    let (status, _) = send(&app, small_write("team-a")).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn writes_with_more_labels_than_estimated_are_decoded_again() {
    let dir = TempDir::new("http-labels");
    let (state, ingester) = setup(&dir, |_| {});
    let app = router(state);
    // One 64 KiB label value shared by 64 series expands to 4 MiB, far more than the 16 bytes per
    // decompressed byte that are reserved at first.
    let big = "v".repeat(64 << 10);
    let jobs: Vec<String> = (0..64).map(|i| format!("job-{i}")).collect();
    let labels: Vec<[(&str, &str); 3]> = jobs
        .iter()
        .map(|job| {
            [
                ("__name__", "up"),
                ("big", big.as_str()),
                ("job", job.as_str()),
            ]
        })
        .collect();
    let series: Vec<Series<'_>> = labels
        .iter()
        .map(|labels| Series {
            labels,
            samples: &[(1_000, 1.0)],
        })
        .collect();
    let request = common::rw2_request(&series);
    assert!(request.len() * 16 < 64 * big.len());

    let response = app
        .clone()
        .oneshot(write_request(None, RW2_CONTENT_TYPE, rw2_body(&series)))
        .await
        .unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let message = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "{}",
        String::from_utf8_lossy(&message)
    );
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "64");
    assert_eq!(ingester.request_bytes(), 0);

    // Labels that outgrow all a tenant may hold cannot fit on a retry either, so they return
    // 413, not the 429 of a limit that was only tightened for this request.
    let dir = TempDir::new("http-labels-share");
    let (state, ingester) = setup(&dir, |config| config.max_tenant_request_bytes = 1 << 20);
    let app = router(state);
    let (status, _) = send(
        &app,
        write_request(None, RW2_CONTENT_TYPE, rw2_body(&series)),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(ingester.request_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_the_ingester_would_reject_are_rejected_before_their_body_is_read() {
    let dir = TempDir::new("http-admit");
    let (state, ingester) = setup(&dir, |_| {});
    let addr = serve(state).await;
    // Sends the head of a write of 1000 bytes and only 10 of them, so a server that read the body
    // would wait for the rest until its body timeout of 30s.
    let start = |tenant: &'static str| async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let head = format!(
            "POST /api/v1/write HTTP/1.1\r\nHost: ingester\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n\
             Content-Encoding: snappy\r\n{TENANT_HEADER}: {tenant}\r\nContent-Length: 1000\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&[0; 10]).await.unwrap();
        stream
    };
    let answer = |mut stream: TcpStream| async move {
        tokio::time::timeout(Duration::from_secs(5), read_status(&mut stream))
            .await
            .expect("rejected before the body was read")
    };

    // A tenant ID that the router accepts but the ingester does not.
    let stream = start("Team-A").await;
    assert_eq!(answer(stream).await, "HTTP/1.1 400 Bad Request");
    // A closed ingester.
    ingester.close();
    let stream = start("team-a").await;
    assert_eq!(answer(stream).await, "HTTP/1.1 503 Service Unavailable");
    assert_eq!(ingester.request_bytes(), 0);
}
