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

//! Arrow Flight `IngestAPI` writes, from a plain Flight client and from `prom-router`.

mod common;

use std::sync::Arc;

use arrow_array::RecordBatch;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use common::{Series, TempDir, read_part, rw2_body};
use prometheus_ingest::{
    IngestError, RW2_CONTENT_TYPE, Rw2Config, TENANT_HEADER, connect_ingest_client,
    encode_ingest_flight_data, send_ingest_batch,
};
use prometheus_ingester::http::AppState;
use prometheus_ingester::{FLIGHT_FRAME_OVERHEAD, Ingester, IngesterConfig, flight};
use prometheus_router::{
    FlightForwarder, HttpState, Peer, Router, ShardForwarder, StaticDiscovery, http_router,
};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
use tower::ServiceExt;

/// An ingester serving Arrow Flight on a free local port.
struct FlightIngester {
    ingester: Arc<Ingester>,
    state: Arc<AppState>,
    endpoint: String,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    _dir: TempDir,
}

impl FlightIngester {
    async fn start(name: &str, configure: impl FnOnce(&mut IngesterConfig)) -> Self {
        let dir = TempDir::new(name);
        let mut config = IngesterConfig::new(dir.path());
        configure(&mut config);
        let ingester = Arc::new(Ingester::open(config).unwrap());
        let state = Arc::new(AppState::new(Arc::clone(&ingester)));
        state.set_ready(true);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(flight::serve(
            listener,
            Arc::clone(&state),
            flight::DEFAULT_MAX_CONCURRENT_STREAMS,
            async {
                let _ = stopped.await;
            },
        ));
        Self {
            ingester,
            state,
            endpoint,
            stop: Some(stop),
            server,
            _dir: dir,
        }
    }

    /// Cuts everything in memory and returns the `(rows, samples)` of each tenant's parts.
    async fn cut(&self) -> Vec<(String, usize, usize)> {
        self.ingester.cut_parts().await.unwrap();
        let mut out = Vec::new();
        for part in self.ingester.list_parts().unwrap() {
            let (rows, samples) = read_part(&part).await;
            out.push((part.tenant_id.clone(), rows, samples));
        }
        out
    }

    async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.server.await.unwrap().unwrap();
    }
}

/// A batch of `series` series named `metric`, with `samples` samples each.
fn batch(metric: &str, series: usize, samples: usize) -> RecordBatch {
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    for i in 0..series {
        let instance = format!("10.0.{}.{}:9090", i / 256, i % 256);
        builder
            .push_series(
                metric,
                [("job", "api"), ("instance", instance.as_str())],
                (0..samples).map(|s| Sample::new(1_000 * (s as i64 + 1), s as f64)),
            )
            .unwrap();
    }
    builder.finish().unwrap().batch
}

#[tokio::test]
async fn writes_batches_into_the_tenants_table() {
    let server = FlightIngester::start("flight-write", |_| {}).await;
    let mut client = connect_ingest_client(server.endpoint.clone())
        .await
        .unwrap();

    let written = send_ingest_batch(&mut client, "team-a", &batch("up", 10, 3))
        .await
        .unwrap();
    assert_eq!(written, 30);
    let written = send_ingest_batch(&mut client, "team-b", &batch("up", 2, 1))
        .await
        .unwrap();
    assert_eq!(written, 2);
    // Request memory is given back once a batch is committed.
    assert_eq!(server.ingester.request_bytes(), 0);

    assert_eq!(
        server.cut().await,
        [("team-a".to_owned(), 10, 30), ("team-b".to_owned(), 2, 2)]
    );
    server.stop().await;
}

#[tokio::test]
async fn rejects_batches_over_the_limit_with_the_limit() {
    let limit = 64 << 10;
    let server = FlightIngester::start("flight-limit", |c| c.flight_max_batch_bytes = limit).await;
    let mut client = connect_ingest_client(server.endpoint.clone())
        .await
        .unwrap();

    // Bytes of the batch frame: the IPC payload that the ingester limits, and the message that
    // tonic limits, which is at most a few bytes of protobuf framing more.
    let payload = |batch: &RecordBatch| {
        let frames = encode_ingest_flight_data("team-a", batch).unwrap();
        let frame = frames.last().unwrap();
        frame.data_header.len() + frame.data_body.len()
    };
    let framing = 1 << 10;

    // Over the IPC limit, but within the message limit tonic enforces, so the ingester decides.
    let within = batch("up", 400, 4);
    let bytes = payload(&within);
    assert!(
        bytes > limit && bytes + framing <= limit + FLIGHT_FRAME_OVERHEAD,
        "{bytes} bytes"
    );
    let err = send_ingest_batch(&mut client, "team-a", &within)
        .await
        .unwrap_err();
    assert!(
        matches!(err, IngestError::PayloadTooLarge { limit: l } if l == limit),
        "{err:?}"
    );
    // Over the message limit too, which tonic rejects before reading it.
    let over = batch("up", 4_000, 4);
    let bytes = payload(&over);
    assert!(bytes > limit + FLIGHT_FRAME_OVERHEAD, "{bytes} bytes");
    let err = send_ingest_batch(&mut client, "team-a", &over)
        .await
        .unwrap_err();
    assert!(
        matches!(err, IngestError::PayloadTooLarge { limit: l } if l == limit),
        "{err:?}"
    );
    assert_eq!(server.ingester.request_bytes(), 0);
    server.stop().await;
}

#[tokio::test]
async fn rejects_writes_while_not_ready_or_closed() {
    let server = FlightIngester::start("flight-closed", |_| {}).await;
    let mut client = connect_ingest_client(server.endpoint.clone())
        .await
        .unwrap();

    server.state.set_ready(false);
    let err = send_ingest_batch(&mut client, "team-a", &batch("up", 1, 1))
        .await
        .unwrap_err();
    assert!(matches!(err, IngestError::Unavailable(_)), "{err:?}");

    server.state.set_ready(true);
    server.ingester.close();
    let err = send_ingest_batch(&mut client, "team-a", &batch("up", 1, 1))
        .await
        .unwrap_err();
    assert!(matches!(err, IngestError::Unavailable(_)), "{err:?}");
    server.stop().await;
}

#[tokio::test]
async fn rejects_tenants_the_ingester_does_not_accept() {
    let server = FlightIngester::start("flight-tenant", |_| {}).await;
    let mut client = connect_ingest_client(server.endpoint.clone())
        .await
        .unwrap();
    // Valid for the Flight framing, but longer than a tenant ID the ingester stores.
    let long = "t".repeat(prometheus_ingester::MAX_TENANT_ID_LEN + 1);
    let err = send_ingest_batch(&mut client, &long, &batch("up", 1, 1))
        .await
        .unwrap_err();
    assert!(matches!(err, IngestError::InvalidRequest(_)), "{err:?}");
    assert!(server.ingester.list_parts().unwrap().is_empty());
    server.stop().await;
}

#[tokio::test]
async fn router_shards_remote_write_across_ingesters_over_flight() {
    let a = FlightIngester::start("flight-router-a", |_| {}).await;
    let b = FlightIngester::start("flight-router-b", |_| {}).await;
    let discovery = Arc::new(StaticDiscovery::new(vec![
        Peer::new("ingester-a", a.endpoint.clone()),
        Peer::new("ingester-b", b.endpoint.clone()),
    ]));
    let router = Arc::new(Router::new(discovery));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    let instances: Vec<String> = (0..50).map(|i| format!("10.0.0.{i}:9090")).collect();
    let labels: Vec<[(&str, &str); 3]> = instances
        .iter()
        .map(|i| [("__name__", "up"), ("job", "api"), ("instance", i.as_str())])
        .collect();
    let series: Vec<Series<'_>> = labels
        .iter()
        .map(|labels| Series {
            labels,
            samples: &[(1_000, 1.0), (2_000, 1.0)],
        })
        .collect();
    let response = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(TENANT_HEADER, "team-a")
                .body(Body::from(rw2_body(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    // Every series went to exactly one ingester, both got some, and nothing was lost.
    let (cut_a, cut_b) = (a.cut().await, b.cut().await);
    let rows = |cut: &[(String, usize, usize)]| cut.iter().map(|c| c.1).sum::<usize>();
    let samples = |cut: &[(String, usize, usize)]| cut.iter().map(|c| c.2).sum::<usize>();
    assert!(rows(&cut_a) > 0 && rows(&cut_b) > 0, "{cut_a:?} {cut_b:?}");
    assert_eq!(rows(&cut_a) + rows(&cut_b), 50);
    assert_eq!(samples(&cut_a) + samples(&cut_b), 100);
    assert!(
        cut_a.iter().chain(&cut_b).all(|c| c.0 == "team-a"),
        "{cut_a:?} {cut_b:?}"
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn router_learns_the_batch_limit_and_splits() {
    let server =
        FlightIngester::start("flight-split", |c| c.flight_max_batch_bytes = 64 << 10).await;
    let forwarder = FlightForwarder::default();
    let peer = Peer::new("ingester", server.endpoint.clone());

    // About ten times the limit: the first attempt is rejected, the rest are split to fit.
    let written = forwarder
        .forward(&peer, "team-a", batch("up", 2_000, 4))
        .await
        .unwrap();
    assert_eq!(written, 8_000);
    // The limit is remembered, so the next write is split before it is sent.
    let written = forwarder
        .forward(&peer, "team-a", batch("down", 2_000, 4))
        .await
        .unwrap();
    assert_eq!(written, 8_000);

    let cut = server.cut().await;
    assert_eq!(cut.iter().map(|c| c.1).sum::<usize>(), 4_000);
    assert_eq!(cut.iter().map(|c| c.2).sum::<usize>(), 16_000);
    server.stop().await;
}

#[tokio::test]
async fn router_reports_what_a_batch_over_the_series_limit_wrote() {
    let server = FlightIngester::start("flight-series-limit", |c| {
        c.limits.per_tenant.max_series_bytes = 2 << 10;
    })
    .await;
    let forwarder = FlightForwarder::default();
    let peer = Peer::new("ingester", server.endpoint.clone());

    // Some of the new series fit in the tenant's series memory, and the rest do not.
    let err = forwarder
        .forward(&peer, "team-a", batch("up", 100, 1))
        .await
        .unwrap_err();
    assert!(
        matches!(err.error, IngestError::InvalidRequest(_)),
        "{err:?}"
    );
    // The written count crossed the stream's trailers, and is what was committed.
    assert!(
        err.written_samples > 0 && err.written_samples < 100,
        "{err:?}"
    );
    let cut = server.cut().await;
    let samples: usize = cut.iter().map(|c| c.2).sum();
    assert_eq!(samples as u64, err.written_samples);
    server.stop().await;
}
