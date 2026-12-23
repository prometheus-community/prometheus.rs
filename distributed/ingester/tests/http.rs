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

//! HTTP endpoints of `prom-ingester`.

mod common;

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{Series, TempDir, rw2_body};
use prometheus_ingest::RW2_CONTENT_TYPE;
use prometheus_ingester::http::{AppState, TENANT_HEADER, router};
use prometheus_ingester::{Ingester, IngesterConfig};
use tower::ServiceExt;

const UP: &[(&str, &str)] = &[("__name__", "up"), ("job", "api")];

fn setup(
    dir: &TempDir,
    config: impl FnOnce(&mut IngesterConfig),
) -> (Arc<AppState>, Arc<Ingester>) {
    let mut cfg = IngesterConfig::new(dir.path());
    config(&mut cfg);
    let ingester = Arc::new(Ingester::open(cfg).unwrap());
    let state = Arc::new(AppState::new(Arc::clone(&ingester)));
    state.set_ready(true);
    (state, ingester)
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
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body)).await;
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

    let (status, _) = send(&app, write_request(Some("a/b"), RW2_CONTENT_TYPE, body())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(&app, write_request(None, "application/x-protobuf", body())).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (status, _) = send(
        &app,
        write_request(None, RW2_CONTENT_TYPE, b"junk".to_vec()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Once a part fills the local disk budget, senders are told to retry.
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body())).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    ingester.cut_parts().await.unwrap();
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body())).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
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
}

#[tokio::test]
async fn health_and_readiness() {
    let dir = TempDir::new("http-health");
    let (state, _) = setup(&dir, |_| {});
    let app = router(Arc::clone(&state));
    let get = |path: &str| Request::get(path).body(Body::empty()).unwrap();

    assert_eq!(send(&app, get("/-/healthy")).await.0, StatusCode::OK);
    assert_eq!(send(&app, get("/-/ready")).await.0, StatusCode::OK);

    state.set_ready(false);
    assert_eq!(send(&app, get("/-/healthy")).await.0, StatusCode::OK);
    assert_eq!(
        send(&app, get("/-/ready")).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    let (status, _) = send(&app, write_request(None, RW2_CONTENT_TYPE, body)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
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
