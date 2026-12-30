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

//! Multi-ingester integration tests for `prom-router` over loopback Arrow Flight and HTTP.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt16Array,
};
use arrow_flight::flight_service_client::FlightServiceClient;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures_util::Stream;
use prometheus_ingest::{
    HEADER_WRITTEN_SAMPLES, IngestError, IngestFlightService, IngestRequest, IngestSink,
    OtapConfig, OtapMetricBatch, RW2_CONTENT_TYPE, Rw2Config, TENANT_HEADER,
    encode_otap_flight_data,
};
use prometheus_router::{
    FlightForwarder, HttpState, Peer, RendezvousRouter, Router, RouterError, ShardByLabels,
    ShardKey, ShardRouter, StaticDiscovery, http_router, otap_flight_service,
};
use prometheus_schema::{COL_LABELS, COL_NAME, COL_SERIES_ID};
use tonic::transport::{Endpoint, Server};
use tower::ServiceExt;

struct ReceivedBatch {
    tenant_id: String,
    metrics: Vec<String>,
    series_ids: Vec<u64>,
    targets: Vec<(String, String)>,
    sample_count: u64,
}

type FailFn = fn() -> IngestError;

/// Mock `prom-ingester` receiving canonical `chunk_hot_variant_v1` batches over Arrow Flight.
struct MockIngester {
    received: Mutex<Vec<ReceivedBatch>>,
    fail_mode: Mutex<Option<FailFn>>,
    fail_after: Mutex<Option<(usize, FailFn)>>,
    hang: AtomicBool,
    hung_count: AtomicUsize,
    hung_notify: tokio::sync::Notify,
}

impl MockIngester {
    fn new() -> Self {
        Self {
            received: Mutex::new(Vec::new()),
            fail_mode: Mutex::new(None),
            fail_after: Mutex::new(None),
            hang: AtomicBool::new(false),
            hung_count: AtomicUsize::new(0),
            hung_notify: tokio::sync::Notify::new(),
        }
    }

    fn set_hang(&self, hang: bool) {
        self.hang.store(hang, Ordering::Release);
    }

    async fn wait_hung(&self, expected: usize) {
        loop {
            let notified = self.hung_notify.notified();
            if self.hung_count.load(Ordering::Acquire) >= expected {
                return;
            }
            notified.await;
        }
    }

    fn set_fail(&self, f: Option<FailFn>) {
        *self.fail_mode.lock().unwrap() = f;
    }

    fn set_fail_after(&self, ok_batches: usize, f: FailFn) {
        *self.fail_after.lock().unwrap() = Some((ok_batches, f));
    }

    fn metric_keys(&self) -> HashSet<(String, String)> {
        let mut out = HashSet::new();
        for batch in self.received.lock().unwrap().iter() {
            for m in &batch.metrics {
                out.insert((batch.tenant_id.clone(), m.clone()));
            }
        }
        out
    }

    fn series_keys(&self) -> HashSet<(String, u64)> {
        let mut out = HashSet::new();
        for batch in self.received.lock().unwrap().iter() {
            for &sid in &batch.series_ids {
                out.insert((batch.tenant_id.clone(), sid));
            }
        }
        out
    }

    fn target_keys(&self) -> HashSet<(String, String, String)> {
        let mut out = HashSet::new();
        for batch in self.received.lock().unwrap().iter() {
            for (job, inst) in &batch.targets {
                out.insert((batch.tenant_id.clone(), job.clone(), inst.clone()));
            }
        }
        out
    }

    fn total_samples(&self) -> u64 {
        self.received
            .lock()
            .unwrap()
            .iter()
            .map(|b| b.sample_count)
            .sum()
    }

    fn batch_count(&self) -> usize {
        self.received.lock().unwrap().len()
    }

    fn clear(&self) {
        self.received.lock().unwrap().clear();
    }
}

impl IngestSink for MockIngester {
    fn ingest(
        &self,
        batch: IngestRequest,
    ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + '_>> {
        Box::pin(async move {
            if self.hang.load(Ordering::Acquire) {
                self.hung_count.fetch_add(1, Ordering::Release);
                self.hung_notify.notify_waiters();
                std::future::pending::<()>().await;
            }
            if let Some(f) = *self.fail_mode.lock().unwrap() {
                return Err(f());
            }
            if let Some((ok_batches, f)) = *self.fail_after.lock().unwrap()
                && self.received.lock().unwrap().len() >= ok_batches
            {
                return Err(f());
            }
            let names = batch
                .batch
                .column_by_name(COL_NAME)
                .unwrap()
                .as_string_view();
            let sids = batch
                .batch
                .column_by_name(COL_SERIES_ID)
                .unwrap()
                .as_primitive::<UInt64Type>();
            let labels = batch.batch.column_by_name(COL_LABELS).unwrap().as_struct();
            let typed = labels.column_by_name("typed_value").unwrap().as_struct();
            let job_sv = typed
                .column_by_name("job")
                .unwrap()
                .as_struct()
                .column_by_name("typed_value")
                .unwrap()
                .as_string_view();
            let inst_sv = typed
                .column_by_name("instance")
                .unwrap()
                .as_struct()
                .column_by_name("typed_value")
                .unwrap()
                .as_string_view();

            let mut metrics = Vec::with_capacity(names.len());
            let mut series_ids = Vec::with_capacity(names.len());
            let mut targets = Vec::with_capacity(names.len());
            for i in 0..names.len() {
                metrics.push(names.value(i).to_owned());
                series_ids.push(sids.value(i));
                let job = if job_sv.is_null(i) {
                    String::new()
                } else {
                    job_sv.value(i).to_owned()
                };
                let inst = if inst_sv.is_null(i) {
                    String::new()
                } else {
                    inst_sv.value(i).to_owned()
                };
                targets.push((job, inst));
            }
            let count = batch.sample_count;
            self.received.lock().unwrap().push(ReceivedBatch {
                tenant_id: batch.tenant_id,
                metrics,
                series_ids,
                targets,
                sample_count: count,
            });
            Ok(count)
        })
    }
}

fn tcp_incoming(
    listener: tokio::net::TcpListener,
) -> impl Stream<Item = Result<tokio::net::TcpStream, std::io::Error>> {
    futures_util::stream::unfold(listener, |l| async move {
        let res = l.accept().await.map(|(s, _)| s);
        Some((res, l))
    })
}

fn counting_tcp_incoming(
    listener: tokio::net::TcpListener,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
) -> impl Stream<Item = Result<tokio::net::TcpStream, std::io::Error>> {
    futures_util::stream::unfold((listener, accepted), |(l, count)| async move {
        let res = l.accept().await.map(|(s, _)| {
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            s
        });
        Some((res, (l, count)))
    })
}

async fn spawn_mock_ingester_with_max_bytes(
    id: &str,
    max_batch_bytes: usize,
) -> (Peer, Arc<MockIngester>, tokio::task::JoinHandle<()>) {
    let sink = Arc::new(MockIngester::new());
    let svc = IngestFlightService::new(Arc::clone(&sink))
        .with_max_batch_bytes(max_batch_bytes)
        .unwrap()
        .into_server();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .serve_with_incoming(tcp_incoming(listener))
            .await;
    });
    let peer = Peer::new(id, format!("http://{addr}"));
    (peer, sink, handle)
}

async fn spawn_mock_ingester(id: &str) -> (Peer, Arc<MockIngester>, tokio::task::JoinHandle<()>) {
    spawn_mock_ingester_with_max_bytes(id, prometheus_ingest::DEFAULT_MAX_INGEST_BATCH_BYTES).await
}

type Rw2Series<'a> = (&'a str, &'a str, &'a str, &'a [(i64, f64)]);

fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        buf.push((val as u8 & 0x7f) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

fn push_len_field(buf: &mut Vec<u8>, tag: u32, data: &[u8]) {
    push_varint(buf, u64::from((tag << 3) | 2));
    push_varint(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

fn encode_rw2_snappy(series: &[Rw2Series<'_>]) -> Vec<u8> {
    let mut symbols = vec![String::new()];
    let mut sym_idx = BTreeMap::<String, u32>::new();
    let mut intern = |s: &str| -> u32 {
        if let Some(&idx) = sym_idx.get(s) {
            return idx;
        }
        let idx = symbols.len() as u32;
        symbols.push(s.to_owned());
        sym_idx.insert(s.to_owned(), idx);
        idx
    };

    let mut ts_entries = Vec::with_capacity(series.len());
    for &(metric, job, instance, samples) in series {
        let name_k = intern("__name__");
        let name_v = intern(metric);
        let inst_k = intern("instance");
        let inst_v = intern(instance);
        let job_k = intern("job");
        let job_v = intern(job);
        ts_entries.push(([name_k, name_v, inst_k, inst_v, job_k, job_v], samples));
    }

    let mut raw = Vec::new();
    for s in &symbols {
        push_len_field(&mut raw, 4, s.as_bytes());
    }
    for (labels_refs, samples) in ts_entries {
        let mut ts_buf = Vec::new();
        let mut packed = Vec::new();
        for r in labels_refs {
            push_varint(&mut packed, u64::from(r));
        }
        push_len_field(&mut ts_buf, 1, &packed);
        for &(ts, val) in samples {
            let mut sb = Vec::new();
            if val.to_bits() != 0 {
                sb.push(0x09);
                sb.extend_from_slice(&val.to_le_bytes());
            }
            if ts != 0 {
                sb.push(0x10);
                push_varint(&mut sb, ts as u64);
            }
            push_len_field(&mut ts_buf, 2, &sb);
        }
        push_len_field(&mut raw, 5, &ts_buf);
    }
    snap::raw::Encoder::new().compress_vec(&raw).unwrap()
}

fn sample_otap_batch(metrics: &[&str]) -> OtapMetricBatch {
    let ids: Vec<u16> = (0..metrics.len() as u16).collect();
    let names: Vec<&str> = metrics.to_vec();
    let univariate = RecordBatch::try_from_iter([
        ("id", Arc::new(UInt16Array::from(ids.clone())) as ArrayRef),
        ("name", Arc::new(StringArray::from(names)) as ArrayRef),
    ])
    .unwrap();

    let mut dp_ids = Vec::new();
    let mut parent_ids = Vec::new();
    let mut times = Vec::new();
    let mut vals = Vec::new();
    for (idx, &mid) in ids.iter().enumerate() {
        dp_ids.push(idx as u16);
        parent_ids.push(mid);
        times.push(10_000_000_000i64 + (idx as i64) * 1_000_000_000);
        vals.push(idx as f64 + 1.0);
    }
    let points = RecordBatch::try_from_iter([
        ("id", Arc::new(UInt16Array::from(dp_ids)) as ArrayRef),
        (
            "parent_id",
            Arc::new(UInt16Array::from(parent_ids)) as ArrayRef,
        ),
        (
            "time_unix_nano",
            Arc::new(Int64Array::from(times)) as ArrayRef,
        ),
        (
            "double_value",
            Arc::new(Float64Array::from(vals)) as ArrayRef,
        ),
    ])
    .unwrap();

    let mut batch = OtapMetricBatch::default();
    batch.univariate_metrics = Some(univariate);
    batch.number_data_points = Some(points);
    batch
}

#[tokio::test]
async fn default_sharding_pins_series_id_and_spreads_single_metric_across_ingesters() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let (p1, ing1, h1) = spawn_mock_ingester("ingester-1").await;
    let (p2, ing2, h2) = spawn_mock_ingester("ingester-2").await;

    let discovery = Arc::new(StaticDiscovery::new(vec![p0, p1, p2]));
    // Default router has empty `shard_by_labels` (matching Prometheus #20687 -> series_id).
    let router = Arc::new(Router::new(discovery));
    assert!(router.shard_by_labels().is_empty());

    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    let instances: Vec<String> = (0..30).map(|i| format!("10.0.0.{i}:8080")).collect();
    for round in 0..2i64 {
        let refs: Vec<Rw2Series<'_>> = instances
            .iter()
            .map(|inst| {
                (
                    "http_requests_total",
                    "api",
                    inst.as_str(),
                    if round == 0 {
                        &[(1_000i64, 1.0)][..]
                    } else {
                        &[(2_000i64, 2.0)][..]
                    },
                )
            })
            .collect();
        let resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/write")
                    .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                    .header(header::CONTENT_ENCODING, "snappy")
                    .header(TENANT_HEADER, "prod")
                    .body(Body::from(encode_rw2_snappy(&refs)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    }

    // All 30 series of one giant metric spread across all 3 ingesters, with zero series_id
    // overlap between ingesters across both rounds.
    let k0 = ing0.series_keys();
    let k1 = ing1.series_keys();
    let k2 = ing2.series_keys();
    assert!(!k0.is_empty() && !k1.is_empty() && !k2.is_empty());
    assert!(k0.is_disjoint(&k1));
    assert!(k0.is_disjoint(&k2));
    assert!(k1.is_disjoint(&k2));
    assert_eq!(k0.len() + k1.len() + k2.len(), 30);
    assert_eq!(
        ing0.total_samples() + ing1.total_samples() + ing2.total_samples(),
        60
    );

    h0.abort();
    h1.abort();
    h2.abort();
}

#[tokio::test]
async fn target_label_sharding_co_locates_all_metrics_of_each_job_instance_target() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let (p1, ing1, h1) = spawn_mock_ingester("ingester-1").await;
    let (p2, ing2, h2) = spawn_mock_ingester("ingester-2").await;

    let discovery = Arc::new(StaticDiscovery::new(vec![p0, p1, p2]));
    let router = Arc::new(
        Router::new(discovery)
            .with_shard_by_labels(ShardByLabels::new(["job", "instance"]).unwrap()),
    );
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    let mut targets = Vec::new();
    for job in ["api", "worker", "db"] {
        for inst_id in 0..4 {
            targets.push((job.to_owned(), format!("10.0.1.{inst_id}:9100")));
        }
    }

    let metrics = [
        "up",
        "cpu_seconds_total",
        "mem_bytes",
        "scrape_duration_seconds",
    ];
    let mut series = Vec::new();
    for (job, inst) in &targets {
        for &m in &metrics {
            series.push((m, job.as_str(), inst.as_str(), &[(1_000i64, 1.0)][..]));
        }
    }

    let resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(TENANT_HEADER, "prod")
                .body(Body::from(encode_rw2_snappy(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // Every (tenant, job, instance) target landed on strictly one ingester, carrying all 4 of its
    // metrics together.
    let t0 = ing0.target_keys();
    let t1 = ing1.target_keys();
    let t2 = ing2.target_keys();
    assert!(t0.is_disjoint(&t1));
    assert!(t0.is_disjoint(&t2));
    assert!(t1.is_disjoint(&t2));
    assert_eq!(t0.len() + t1.len() + t2.len(), targets.len());
    assert_eq!(
        ing0.total_samples() + ing1.total_samples() + ing2.total_samples(),
        (targets.len() * metrics.len()) as u64
    );

    h0.abort();
    h1.abort();
    h2.abort();
}

#[tokio::test]
async fn metric_name_sharding_routes_rw2_and_otap_handles_scale_out_and_backpressure() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let (p1, ing1, h1) = spawn_mock_ingester("ingester-1").await;
    let (p2, ing2, h2) = spawn_mock_ingester("ingester-2").await;

    let peers = vec![p0.clone(), p1.clone(), p2.clone()];
    let discovery = Arc::new(StaticDiscovery::new(peers.clone()));
    let router = Arc::new(
        Router::new(Arc::clone(&discovery) as _)
            .with_shard_by_labels(ShardByLabels::new(["__name__"]).unwrap()),
    );
    let app = http_router(Arc::new(HttpState::new(
        Arc::clone(&router),
        Rw2Config::default(),
    )));

    // Health and readiness check.
    let ready_resp = app
        .clone()
        .oneshot(Request::get("/-/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ready_resp.status(), StatusCode::OK);

    // Push two RW 2.0 requests for the same 24 metrics across multiple instances and two tenants.
    let metrics: Vec<String> = (0..24).map(|i| format!("http_metric_{i:02}")).collect();
    for tenant in ["tenant-a", "tenant-b"] {
        for round in 0..2i64 {
            let mut series_data = Vec::new();
            for m in &metrics {
                series_data.push((
                    m.as_str(),
                    "api",
                    "pod-1",
                    vec![(1_000 + round * 1_000, 1.0)],
                ));
                series_data.push((
                    m.as_str(),
                    "api",
                    "pod-2",
                    vec![(1_000 + round * 1_000, 2.0)],
                ));
            }
            let refs: Vec<Rw2Series<'_>> = series_data
                .iter()
                .map(|(m, j, i, s)| (*m, *j, *i, s.as_slice()))
                .collect();
            let body = encode_rw2_snappy(&refs);
            let req = Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(TENANT_HEADER, tenant)
                .body(Body::from(body))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::NO_CONTENT);
            assert_eq!(
                resp.headers()
                    .get(HEADER_WRITTEN_SAMPLES)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "48"
            );
        }
    }

    // Verify total samples (2 tenants * 2 rounds * 48 samples = 192) and zero overlap of
    // (tenant_id, __name__) between the 3 ingesters.
    let total = ing0.total_samples() + ing1.total_samples() + ing2.total_samples();
    assert_eq!(total, 192);

    let s0 = ing0.metric_keys();
    let s1 = ing1.metric_keys();
    let s2 = ing2.metric_keys();
    assert!(s0.is_disjoint(&s1), "overlap between ingester 0 and 1");
    assert!(s0.is_disjoint(&s2), "overlap between ingester 0 and 2");
    assert!(s1.is_disjoint(&s2), "overlap between ingester 1 and 2");
    assert_eq!(s0.len() + s1.len() + s2.len(), 48);

    // Also route OTAP over Arrow Flight through `otap_flight_service`.
    let flight_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_addr = flight_listener.local_addr().unwrap();
    let otap_svc =
        otap_flight_service(Arc::clone(&router), OtapConfig::default(), "tenant-a").into_server();
    let flight_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(otap_svc)
            .serve_with_incoming(tcp_incoming(flight_listener))
            .await;
    });

    let otap_metrics: Vec<&str> = metrics.iter().map(String::as_str).collect();
    let otap_frames = encode_otap_flight_data(&sample_otap_batch(&otap_metrics)).unwrap();
    let ch = Endpoint::from_shared(format!("http://{flight_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut flight_client = FlightServiceClient::new(ch);
    let mut acks = flight_client
        .do_put(tonic::Request::new(futures_util::stream::iter(otap_frames)))
        .await
        .unwrap()
        .into_inner();
    let ack = acks.message().await.unwrap().unwrap();
    let written = u64::from_le_bytes(ack.app_metadata.as_ref().try_into().unwrap());
    assert_eq!(written, 24);

    // Every OTAP metric must have landed on the exact same ingester as its RW 2.0 counterpart.
    assert_eq!(ing0.metric_keys(), s0);
    assert_eq!(ing1.metric_keys(), s1);
    assert_eq!(ing2.metric_keys(), s2);
    assert_eq!(
        ing0.total_samples() + ing1.total_samples() + ing2.total_samples(),
        216
    );

    // Scale out to a 4th ingester: subsequent writes route directly to the new HRW owner with zero
    // historical data movement.
    let (p3, ing3, h3) = spawn_mock_ingester("ingester-3").await;
    let peers_4 = vec![p0, p1, p2, p3];
    discovery.update(peers_4.clone());
    ing0.clear();
    ing1.clear();
    ing2.clear();

    let series_refs: Vec<Rw2Series<'_>> = metrics
        .iter()
        .map(|m| (m.as_str(), "api", "pod-1", &[(5_000i64, 42.0)][..]))
        .collect();
    let body = encode_rw2_snappy(&series_refs);
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(TENANT_HEADER, "tenant-a")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let sinks = [&ing0, &ing1, &ing2, &ing3];
    for m in &metrics {
        let pair = [(COL_NAME, m.as_str())];
        let expected_owner = RendezvousRouter
            .route("tenant-a", ShardKey::labels(&pair), &peers_4)
            .unwrap();
        assert!(
            sinks[expected_owner]
                .metric_keys()
                .contains(&("tenant-a".to_owned(), m.clone())),
            "metric {m} did not land on expected HRW owner {expected_owner}"
        );
    }

    // Backpressure propagation: fail the shard owning metrics[0] with RateLimited; router returns
    // HTTP 429 while still reporting samples written to healthy shards.
    let first_pair = [(COL_NAME, metrics[0].as_str())];
    let failing_idx = RendezvousRouter
        .route("tenant-a", ShardKey::labels(&first_pair), &peers_4)
        .unwrap();
    sinks[failing_idx].set_fail(Some(|| {
        IngestError::RateLimited("disk 85% full".to_owned())
    }));
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(TENANT_HEADER, "tenant-a")
                .body(Body::from(encode_rw2_snappy(&series_refs)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let partial_written: u64 = resp
        .headers()
        .get(HEADER_WRITTEN_SAMPLES)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(partial_written > 0 && partial_written < metrics.len() as u64);

    // Unavailable shard propagates HTTP 503.
    sinks[failing_idx].set_fail(Some(|| IngestError::Unavailable("draining".to_owned())));
    let resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(TENANT_HEADER, "tenant-a")
                .body(Body::from(encode_rw2_snappy(&series_refs)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    flight_handle.abort();
    h0.abort();
    h1.abort();
    h2.abort();
    h3.abort();
}

#[tokio::test]
async fn target_sharding_with_stateless_sub_shard_splits_whale_target_across_ingesters() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let (p1, ing1, h1) = spawn_mock_ingester("ingester-1").await;
    let (p2, ing2, h2) = spawn_mock_ingester("ingester-2").await;

    let discovery = Arc::new(StaticDiscovery::new(vec![p0, p1, p2]));
    let shard_cfg = ShardByLabels::new(["job", "instance"])
        .unwrap()
        .with_sub_shard("job", "kube-state-metrics", 8)
        .unwrap();
    let router = Arc::new(Router::new(discovery).with_shard_by_labels(shard_cfg));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    let whale_metrics: Vec<String> = (0..60).map(|i| format!("kube_pod_metric_{i:02}")).collect();
    for round in 0..2i64 {
        let sample = if round == 0 {
            &[(1_000i64, 1.0)][..]
        } else {
            &[(2_000i64, 2.0)][..]
        };
        let mut series: Vec<Rw2Series<'_>> = vec![
            ("up", "api", "10.0.0.1:8080", sample),
            ("cpu_seconds", "api", "10.0.0.1:8080", sample),
            ("mem_bytes", "api", "10.0.0.1:8080", sample),
        ];
        for m in &whale_metrics {
            series.push((m.as_str(), "kube-state-metrics", "ksm-0:8080", sample));
        }

        let resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/write")
                    .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                    .header(header::CONTENT_ENCODING, "snappy")
                    .header(TENANT_HEADER, "prod")
                    .body(Body::from(encode_rw2_snappy(&series)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    }

    // Normal target ("api", "10.0.0.1:8080") stays pinned strictly to 1 ingester.
    let api_key = (
        "prod".to_owned(),
        "api".to_owned(),
        "10.0.0.1:8080".to_owned(),
    );
    let api_owners = [&ing0, &ing1, &ing2]
        .iter()
        .filter(|ing| ing.target_keys().contains(&api_key))
        .count();
    assert_eq!(api_owners, 1);

    // Whale target ("kube-state-metrics", "ksm-0:8080") spreads across at least 2 ingesters, and
    // each individual series_id stays deterministically pinned to one ingester across both rounds.
    let ksm_key = (
        "prod".to_owned(),
        "kube-state-metrics".to_owned(),
        "ksm-0:8080".to_owned(),
    );
    let ksm_owners = [&ing0, &ing1, &ing2]
        .iter()
        .filter(|ing| ing.target_keys().contains(&ksm_key))
        .count();
    assert!(
        ksm_owners >= 2,
        "expected whale target to split across >= 2 ingesters, landed on {ksm_owners}"
    );

    let s0 = ing0.series_keys();
    let s1 = ing1.series_keys();
    let s2 = ing2.series_keys();
    assert!(s0.is_disjoint(&s1));
    assert!(s0.is_disjoint(&s2));
    assert!(s1.is_disjoint(&s2));
    assert_eq!(s0.len() + s1.len() + s2.len(), 63);
    assert_eq!(
        ing0.total_samples() + ing1.total_samples() + ing2.total_samples(),
        126
    );

    h0.abort();
    h1.abort();
    h2.abort();
}

async fn scrape(app: &axum::Router) -> String {
    let resp = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[header::CONTENT_TYPE],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[track_caller]
fn assert_metrics(text: &str, expected: &[&str]) {
    for line in expected {
        assert!(
            text.lines().any(|l| l == *line),
            "missing {line} in\n{text}"
        );
    }
}

#[tokio::test]
async fn metrics_cover_remote_write_requests_and_ingesters() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let discovery = Arc::new(StaticDiscovery::new(vec![p0.clone()]));
    let router = Arc::new(Router::new(
        Arc::clone(&discovery) as Arc<dyn prometheus_router::PeerDiscovery>
    ));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));
    let write = |body: Vec<u8>| {
        app.clone().oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(body))
                .unwrap(),
        )
    };
    let valid = encode_rw2_snappy(&[("up", "api", "pod-1", &[(1_000, 1.0), (2_000, 1.0)])]);

    assert_metrics(
        &scrape(&app).await,
        &[
            "prometheus_router_ingesters 1",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-0\",result=\"error\"} 0",
            "prometheus_router_received_samples_total{protocol=\"remote_write\"} 0",
        ],
    );

    assert_eq!(write(valid.clone()).await.unwrap().status(), 204);
    assert_eq!(write(b"garbage".to_vec()).await.unwrap().status(), 400);
    ing0.set_fail(Some(|| IngestError::Unavailable("restarting".to_owned())));
    assert_eq!(write(valid.clone()).await.unwrap().status(), 503);
    ing0.set_fail(None);
    // The client goes away while the ingester hangs.
    ing0.set_hang(true);
    {
        let mut write_fut = Box::pin(write(valid));
        tokio::select! {
            resp = &mut write_fut => panic!("write finished while ingester-0 hangs: {resp:?}"),
            () = async {
                tokio::time::timeout(Duration::from_secs(5), ing0.wait_hung(1))
                    .await
                    .expect("timed out waiting for ingester-0 to receive hanging forward");
            } => {}
        }
        drop(write_fut);
    }

    let text = scrape(&app).await;
    assert_metrics(
        &text,
        &[
            "prometheus_router_remote_write_requests_total{code=\"204\"} 1",
            "prometheus_router_remote_write_requests_total{code=\"400\"} 1",
            "prometheus_router_remote_write_requests_total{code=\"503\"} 1",
            "prometheus_router_remote_write_requests_total{code=\"canceled\"} 1",
            "prometheus_router_remote_write_request_duration_seconds_count 4",
            "prometheus_router_received_samples_total{protocol=\"remote_write\"} 6",
            "prometheus_router_written_samples_total{protocol=\"remote_write\"} 2",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-0\",result=\"success\"} 1",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-0\",result=\"error\"} 1",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-0\",result=\"canceled\"} 1",
            "prometheus_router_ingester_forward_duration_seconds_count{ingester=\"ingester-0\"} 3",
        ],
    );

    // One ingester acknowledges its shard while the other one hangs until the client goes away.
    let (p1, ing1, h1) = spawn_mock_ingester("ingester-1").await;
    discovery.update(vec![p0.clone(), p1]);
    let names: Vec<String> = (0..50).map(|i| format!("m{i}")).collect();
    let series: Vec<Rw2Series<'_>> = names
        .iter()
        .map(|n| (n.as_str(), "api", "pod-1", &[(1_000, 1.0)][..]))
        .collect();
    let on_ing1 = {
        let mut write_fut = Box::pin(write(encode_rw2_snappy(&series)));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let on_ing1 = loop {
            let on_ing1 = ing1.total_samples();
            if on_ing1 > 0 && ing0.hung_count.load(Ordering::Acquire) >= 2 {
                let written = format!(
                    "prometheus_router_written_samples_total{{protocol=\"remote_write\"}} {}",
                    2 + on_ing1
                );
                if scrape(&app).await.lines().any(|l| l == written) {
                    break on_ing1;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for ingester-1 ack and ingester-0 hang (on_ing1={on_ing1}, metrics=\n{})",
                scrape(&app).await
            );
            tokio::select! {
                resp = &mut write_fut => panic!("write finished while ingester-0 hangs: {resp:?}"),
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        };
        drop(write_fut);
        on_ing1
    };
    assert!(on_ing1 > 0 && on_ing1 < 50, "{on_ing1}");
    let written = format!(
        "prometheus_router_written_samples_total{{protocol=\"remote_write\"}} {}",
        2 + on_ing1
    );
    assert_metrics(
        &scrape(&app).await,
        &[
            &written,
            "prometheus_router_remote_write_requests_total{code=\"canceled\"} 2",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-1\",result=\"success\"} 1",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-0\",result=\"canceled\"} 2",
        ],
    );
    h1.abort();

    discovery.update(Vec::new());
    let text = scrape(&app).await;
    assert_metrics(&text, &["prometheus_router_ingesters 0"]);
    assert!(!text.contains("ingester-0"), "{text}");

    // When discovery recovers from a transient empty snapshot, existing counters are preserved.
    discovery.update(vec![p0]);
    let text = scrape(&app).await;
    assert_metrics(
        &text,
        &[
            "prometheus_router_ingesters 1",
            "prometheus_router_ingester_forwards_total{ingester=\"ingester-0\",result=\"success\"} 1",
        ],
    );
    h0.abort();
}

#[tokio::test]
async fn client_that_goes_away_in_the_middle_of_the_body_counts_as_canceled() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let router = Arc::new(Router::new(Arc::new(StaticDiscovery::default())));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = app.clone();
    let server = tokio::spawn(async move { axum::serve(listener, served).await });

    // Sends `request`, closes the sending side, and waits until the router closes the connection.
    let send = |request: String| async move {
        let mut conn = tokio::net::TcpStream::connect(addr).await.unwrap();
        conn.write_all(request.as_bytes()).await.unwrap();
        conn.shutdown().await.unwrap();
        let mut resp = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), conn.read_to_end(&mut resp))
            .await
            .expect("timed out waiting for the router to close the connection")
            .unwrap();
    };
    let head = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: router\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n"
    );

    // Less than the announced length, then the end of the connection.
    let partial = "x".repeat(100);
    send(format!("{head}Content-Length: 5000\r\n\r\n{partial}")).await;
    // A chunk size that is not a number is the fault of the client.
    send(format!(
        "{head}Transfer-Encoding: chunked\r\n\r\nnot-a-size\r\n"
    ))
    .await;

    assert_metrics(
        &scrape(&app).await,
        &[
            "prometheus_router_remote_write_requests_total{code=\"canceled\"} 1",
            "prometheus_router_remote_write_requests_total{code=\"400\"} 1",
            "prometheus_router_remote_write_request_duration_seconds_count 2",
        ],
    );
    server.abort();
}

#[tokio::test]
async fn rw2_rejects_non_ascii_tenant_header_without_falling_back_to_default() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let router = Arc::new(Router::new(Arc::new(StaticDiscovery::new(vec![p0]))));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    let body = encode_rw2_snappy(&[("up", "api", "pod-1", &[(1_000, 1.0)])]);
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .header(
                    TENANT_HEADER,
                    axum::http::HeaderValue::from_bytes("équipe-a".as_bytes()).unwrap(),
                )
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(ing0.total_samples(), 0);

    // Missing header still falls back to the default tenant.
    let ok_resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(ing0.total_samples(), 1);
    assert!(ing0.metric_keys().contains(&(
        prometheus_ingest::DEFAULT_TENANT_ID.to_owned(),
        "up".to_owned()
    )));

    h0.abort();
}

#[tokio::test]
async fn otap_flight_honors_x_scope_orgid_metadata_and_rejects_invalid_values() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    let (p1, ing1, h1) = spawn_mock_ingester("ingester-1").await;
    let (p2, ing2, h2) = spawn_mock_ingester("ingester-2").await;
    let peers = vec![p0, p1, p2];
    let sinks = [&ing0, &ing1, &ing2];

    let router = Arc::new(
        Router::new(Arc::new(StaticDiscovery::new(peers.clone())))
            .with_shard_by_labels(ShardByLabels::new(["__name__"]).unwrap()),
    );
    let flight_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_addr = flight_listener.local_addr().unwrap();
    let otap_svc = otap_flight_service(
        Arc::clone(&router),
        OtapConfig::default(),
        prometheus_ingest::DEFAULT_TENANT_ID,
    )
    .into_server();
    let flight_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(otap_svc)
            .serve_with_incoming(tcp_incoming(flight_listener))
            .await;
    });

    let ch = Endpoint::from_shared(format!("http://{flight_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightServiceClient::new(ch);

    // Explicit tenant metadata routes and stores under "team-a", matching RW 2.0 HRW ownership.
    let metrics = ["otap_m0", "otap_m1", "otap_m2", "otap_m3", "otap_m4"];
    let frames = encode_otap_flight_data(&sample_otap_batch(&metrics)).unwrap();
    let mut req = tonic::Request::new(futures_util::stream::iter(frames.clone()));
    req.metadata_mut()
        .insert(TENANT_HEADER, "team-a".parse().unwrap());
    let mut acks = client.do_put(req).await.unwrap().into_inner();
    let ack = acks.message().await.unwrap().unwrap();
    assert_eq!(
        u64::from_le_bytes(ack.app_metadata.as_ref().try_into().unwrap()),
        metrics.len() as u64
    );

    for m in metrics {
        let pair = [(COL_NAME, m)];
        let owner = RendezvousRouter
            .route("team-a", ShardKey::labels(&pair), &peers)
            .unwrap();
        assert!(
            sinks[owner]
                .metric_keys()
                .contains(&("team-a".to_owned(), m.to_owned()))
        );
        for (idx, sink) in sinks.iter().enumerate() {
            assert!(
                !sink.metric_keys().contains(&(
                    prometheus_ingest::DEFAULT_TENANT_ID.to_owned(),
                    m.to_owned()
                )),
                "ingester-{idx} unexpectedly stored team-a metric under default tenant"
            );
        }
    }

    // Empty tenant metadata is rejected with InvalidArgument.
    let mut bad_req = tonic::Request::new(futures_util::stream::iter(frames.clone()));
    bad_req
        .metadata_mut()
        .insert(TENANT_HEADER, "".parse().unwrap());
    let status = client.do_put(bad_req).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    // Missing metadata falls back to the default tenant.
    let mut default_acks = client
        .do_put(tonic::Request::new(futures_util::stream::iter(frames)))
        .await
        .unwrap()
        .into_inner();
    let _ = default_acks.message().await.unwrap().unwrap();
    let default_total: usize = sinks
        .iter()
        .flat_map(|s| s.metric_keys().into_iter())
        .filter(|(t, _)| t == prometheus_ingest::DEFAULT_TENANT_ID)
        .count();
    assert_eq!(default_total, metrics.len());

    // An empty flush is acknowledged, but it is not a batch.
    let flush = arrow_flight::FlightData {
        app_metadata: prometheus_ingest::OTAP_FLUSH_APP_METADATA.to_vec().into(),
        ..Default::default()
    };
    let mut acks = client
        .do_put(futures_util::stream::iter([flush]))
        .await
        .unwrap()
        .into_inner();
    assert!(acks.message().await.unwrap().is_some());

    // A stream that fails to decode never reaches the sink, but counts as well.
    let garbage = arrow_flight::FlightData {
        data_header: vec![1, 2, 3].into(),
        ..Default::default()
    };
    let mut acks = client
        .do_put(futures_util::stream::iter([garbage]))
        .await
        .unwrap()
        .into_inner();
    let decode_code = acks.message().await.unwrap_err().code();

    // A batch that an ingester refuses counts once, with the code the client gets.
    for sink in sinks {
        sink.set_fail(Some(|| IngestError::Unavailable("restarting".to_owned())));
    }
    let frames = encode_otap_flight_data(&sample_otap_batch(&metrics)).unwrap();
    let mut acks = client
        .do_put(futures_util::stream::iter(frames))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        acks.message().await.unwrap_err().code(),
        tonic::Code::Unavailable
    );

    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));
    assert_eq!(decode_code, tonic::Code::InvalidArgument);
    assert_metrics(
        &scrape(&app).await,
        &[
            "prometheus_router_otap_batches_total{code=\"OK\"} 2",
            "prometheus_router_otap_batches_total{code=\"InvalidArgument\"} 2",
            "prometheus_router_otap_batches_total{code=\"Unavailable\"} 1",
            "prometheus_router_otap_batches_total{code=\"Internal\"} 0",
            "prometheus_router_otap_batch_duration_seconds_count 3",
            "prometheus_router_received_samples_total{protocol=\"otap\"} 15",
            "prometheus_router_written_samples_total{protocol=\"otap\"} 10",
        ],
    );

    flight_handle.abort();
    h0.abort();
    h1.abort();
    h2.abort();
}

#[tokio::test]
async fn forwarder_times_out_when_ingester_sink_hangs_after_response_headers() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    ing0.set_hang(true);

    let forwarder = Arc::new(FlightForwarder::new(Duration::from_millis(150)));
    let router = Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(vec![p0])),
        Arc::new(RendezvousRouter),
        forwarder,
        ShardByLabels::default(),
    ));
    let body = encode_rw2_snappy(&[("up", "api", "pod-1", &[(1_000, 1.0)])]);
    let mut decoder = prometheus_ingest::Rw2Decoder::new(Rw2Config::default());
    let (decoded, _) = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap();

    let err = tokio::time::timeout(
        Duration::from_secs(3),
        router.route_batch("prod", &decoded.batch),
    )
    .await
    .expect("route_batch hung past end-to-end forward timeout")
    .unwrap_err();
    assert!(matches!(err, RouterError::PartialFailure { .. }));
    assert_eq!(err.http_status_code(), 503);

    h0.abort();
}

#[tokio::test]
async fn forwarder_splits_expanded_shard_batches_and_returns_413_when_single_row_exceeds_limit() {
    let limit = 64 * 1024;
    let (p0, ing0, h0) = spawn_mock_ingester_with_max_bytes("ingester-0", limit).await;
    let forwarder = Arc::new(
        FlightForwarder::default()
            .with_max_batch_bytes(limit)
            .unwrap(),
    );
    let router = Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(vec![p0])),
        Arc::new(RendezvousRouter),
        forwarder,
        ShardByLabels::default(),
    ));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    // 20 series sharing one 8 KiB label value stay tiny in RW 2.0 via the symbol table, then
    // expand past 64 KiB once normalized to canonical Arrow batches.
    let shared_big_job = "x".repeat(8 * 1024);
    let instances: Vec<String> = (0..20).map(|i| format!("10.0.0.{i}:8080")).collect();
    let series: Vec<Rw2Series<'_>> = instances
        .iter()
        .map(|inst| {
            (
                "expanded_metric",
                shared_big_job.as_str(),
                inst.as_str(),
                &[(1_000i64, 1.0)][..],
            )
        })
        .collect();
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(ing0.total_samples(), 20);
    assert!(
        ing0.batch_count() >= 3,
        "expected expanded shard to split into >= 3 chunks, got {}",
        ing0.batch_count()
    );

    // A single series exceeding the limit cannot be split and returns non-retryable 413 without
    // writing partial earlier rows.
    let huge_job = "y".repeat(70 * 1024);
    let unsplittable = encode_rw2_snappy(&[
        ("small_before", "api", "pod-0", &[(2_000, 1.0)]),
        ("too_big", huge_job.as_str(), "pod-1", &[(2_000, 2.0)]),
    ]);
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(unsplittable))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(ing0.total_samples(), 20);

    // Downstream tonic OutOfRange (smaller server limit than forwarder) also maps to 413.
    let (p_small, _ing_small, h_small) =
        spawn_mock_ingester_with_max_bytes("ingester-small", 16 * 1024).await;
    let mismatched_router = Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(vec![p_small])),
        Arc::new(RendezvousRouter),
        Arc::new(FlightForwarder::default()),
        ShardByLabels::default(),
    ));
    let mismatched_app = http_router(Arc::new(HttpState::new(
        mismatched_router,
        Rw2Config::default(),
    )));
    let medium_job = "z".repeat(24 * 1024);
    let resp = mismatched_app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&[(
                    "medium",
                    medium_job.as_str(),
                    "pod-0",
                    &[(3_000, 1.0)],
                )])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    h_small.abort();
    h0.abort();
}

#[tokio::test]
async fn ingester_internal_error_maps_to_http_500_and_grpc_internal() {
    let (p0, ing0, h0) = spawn_mock_ingester("ingester-0").await;
    ing0.set_fail(Some(|| {
        IngestError::InvalidConfig("ingester misconfigured".to_owned())
    }));

    let router = Arc::new(Router::new(Arc::new(StaticDiscovery::new(vec![p0]))));
    let body = encode_rw2_snappy(&[("up", "api", "pod-1", &[(1_000, 1.0)])]);
    let mut decoder = prometheus_ingest::Rw2Decoder::new(Rw2Config::default());
    let (decoded, _) = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap();

    let err = router
        .route_batch("prod", &decoded.batch)
        .await
        .unwrap_err();
    assert_eq!(err.http_status_code(), 500);
    let ingest_err = err.into_ingest_error();
    assert!(
        matches!(ingest_err, IngestError::Internal(_)),
        "expected Internal, got {ingest_err:?}"
    );
    assert_eq!(ingest_err.grpc_status().code(), tonic::Code::Internal);

    h0.abort();
}

#[tokio::test]
async fn forwarder_reuses_single_connection_across_concurrent_timeouts() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let accepted = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(MockIngester::new());
    let svc = IngestFlightService::new(Arc::clone(&sink)).into_server();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted_srv = Arc::clone(&accepted);
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .serve_with_incoming(counting_tcp_incoming(listener, accepted_srv))
            .await;
    });

    let peer = Peer::new("ingester-0", format!("http://{addr}"));
    let forwarder = Arc::new(FlightForwarder::new(Duration::from_millis(150)));
    let router = Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(vec![peer])),
        Arc::new(RendezvousRouter),
        forwarder,
        ShardByLabels::default(),
    ));

    let body = encode_rw2_snappy(&[("up", "api", "pod-1", &[(1_000, 1.0)])]);
    let mut decoder = prometheus_ingest::Rw2Decoder::new(Rw2Config::default());
    let (decoded, _) = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap();

    // Warm up with concurrent healthy writes: single-flight channel creation opens 1 connection.
    let warmup =
        futures_util::future::join_all((0..5).map(|_| router.route_batch("prod", &decoded.batch)))
            .await;
    for res in warmup {
        assert!(res.is_ok(), "unexpected warmup error: {res:?}");
    }
    assert_eq!(accepted.load(Ordering::Relaxed), 1);

    // Hang the sink and send 3 rounds of 20 concurrent calls that all time out. Because channels
    // are not evicted on timeout, no new connections should be opened.
    sink.set_hang(true);
    for _ in 0..3 {
        let results = futures_util::future::join_all(
            (0..20).map(|_| router.route_batch("prod", &decoded.batch)),
        )
        .await;
        for res in results {
            assert_eq!(res.unwrap_err().http_status_code(), 503);
        }
    }
    assert_eq!(
        accepted.load(Ordering::Relaxed),
        1,
        "concurrent timeouts must not burst new TCP connections"
    );

    handle.abort();
}

#[tokio::test]
async fn forwarder_reconnects_automatically_after_ingester_restart() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let accepted = Arc::new(AtomicUsize::new(0));
    let sink1 = Arc::new(MockIngester::new());
    let svc1 = IngestFlightService::new(Arc::clone(&sink1)).into_server();
    let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener1.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted1 = Arc::clone(&accepted);
    let handle1 = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc1)
            .serve_with_incoming_shutdown(counting_tcp_incoming(listener1, accepted1), async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let peer = Peer::new("ingester-0", format!("http://{addr}"));
    let router = Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(vec![peer])),
        Arc::new(RendezvousRouter),
        Arc::new(FlightForwarder::new(Duration::from_secs(2))),
        ShardByLabels::default(),
    ));

    let body = encode_rw2_snappy(&[("up", "api", "pod-1", &[(1_000, 1.0)])]);
    let mut decoder = prometheus_ingest::Rw2Decoder::new(Rw2Config::default());
    let (decoded, _) = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap();

    assert_eq!(
        router
            .route_batch("prod", &decoded.batch)
            .await
            .unwrap()
            .written_samples,
        1
    );
    assert_eq!(accepted.load(Ordering::Relaxed), 1);

    // Stop the ingester cleanly; calls while down must return 503 Unavailable.
    let _ = shutdown_tx.send(());
    handle1.await.unwrap();
    for _ in 0..2 {
        let err = router
            .route_batch("prod", &decoded.batch)
            .await
            .unwrap_err();
        assert_eq!(err.http_status_code(), 503);
    }

    // Restart an ingester on the same address: tonic's Channel reconnects with one new connection.
    let sink2 = Arc::new(MockIngester::new());
    let svc2 = IngestFlightService::new(Arc::clone(&sink2)).into_server();
    let listener2 = tokio::net::TcpListener::bind(addr).await.unwrap();
    let accepted2 = Arc::clone(&accepted);
    let handle2 = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc2)
            .serve_with_incoming(counting_tcp_incoming(listener2, accepted2))
            .await;
    });

    let outcome = router.route_batch("prod", &decoded.batch).await.unwrap();
    assert_eq!(outcome.written_samples, 1);
    assert_eq!(sink2.total_samples(), 1);
    assert_eq!(accepted.load(Ordering::Relaxed), 2);

    handle2.abort();
}

#[tokio::test]
async fn forwarder_adapts_to_lower_ingester_max_batch_bytes_without_router_config() {
    let limit = 64 * 1024;
    let (p0, ing0, h0) = spawn_mock_ingester_with_max_bytes("ingester-0", limit).await;

    // Router uses the 32 MiB default (matching `prom-router` binary) against a 64 KiB ingester.
    let router = Arc::new(Router::new(Arc::new(StaticDiscovery::new(vec![
        p0.clone(),
    ]))));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    // 1. Near-limit batch (~96 KiB, between 64 KiB and tonic's 128 KiB decode cap) triggers
    //    `ResourceExhausted` + `x-prometheus-max-batch-bytes: 65536`; router caches the limit and
    //    re-splits so the write succeeds with 204.
    let big_job = "a".repeat(8 * 1024);
    let insts_12: Vec<String> = (0..12).map(|i| format!("10.0.0.{i}:8080")).collect();
    let series_12: Vec<Rw2Series<'_>> = insts_12
        .iter()
        .map(|inst| {
            (
                "adapt_metric",
                big_job.as_str(),
                inst.as_str(),
                &[(1_000i64, 1.0)][..],
            )
        })
        .collect();
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series_12)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(ing0.total_samples(), 12);
    assert!(ing0.batch_count() >= 2);

    // 2. Subsequent larger batch (~200 KiB) reuses the cached 64 KiB peer limit upfront.
    let insts_25: Vec<String> = (0..25).map(|i| format!("10.0.1.{i}:8080")).collect();
    let series_25: Vec<Rw2Series<'_>> = insts_25
        .iter()
        .map(|inst| {
            (
                "adapt_metric_cached",
                big_job.as_str(),
                inst.as_str(),
                &[(2_000i64, 2.0)][..],
            )
        })
        .collect();
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series_25)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(ing0.total_samples(), 37);

    // 3. Unsplittable single row (> 64 KiB) still fails cleanly with 413.
    let huge_job = "b".repeat(70 * 1024);
    let resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&[(
                    "too_big_single",
                    huge_job.as_str(),
                    "pod-0",
                    &[(3_000, 1.0)],
                )])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(ing0.total_samples(), 37);

    // 4. Cold default router sending a ~280 KiB batch (exceeding tonic's 128 KiB
    //    max_decoding_message_size -> `OutOfRange`) halves, converges to the peer limit, and
    //    stores every sample exactly once.
    ing0.clear();
    let cold_router = Arc::new(Router::new(Arc::new(StaticDiscovery::new(vec![p0]))));
    let cold_app = http_router(Arc::new(HttpState::new(cold_router, Rw2Config::default())));
    let insts_35: Vec<String> = (0..35).map(|i| format!("10.0.2.{i}:8080")).collect();
    let series_35: Vec<Rw2Series<'_>> = insts_35
        .iter()
        .map(|inst| {
            (
                "adapt_metric_oor",
                big_job.as_str(),
                inst.as_str(),
                &[(4_000i64, 4.0)][..],
            )
        })
        .collect();
    let resp = cold_app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series_35)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        resp.headers()
            .get(HEADER_WRITTEN_SAMPLES)
            .unwrap()
            .to_str()
            .unwrap(),
        "35"
    );
    assert_eq!(ing0.total_samples(), 35);

    h0.abort();
}

#[tokio::test]
async fn router_prunes_learned_peer_limit_when_peer_is_removed_and_endpoint_reused() {
    let small_limit = 64 * 1024;
    let sink1 = Arc::new(MockIngester::new());
    let svc1 = IngestFlightService::new(Arc::clone(&sink1))
        .with_max_batch_bytes(small_limit)
        .unwrap()
        .into_server();
    let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let reused_addr = listener1.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let handle1 = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc1)
            .serve_with_incoming_shutdown(tcp_incoming(listener1), async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let (peer_other, _ing_other, handle_other) = spawn_mock_ingester("ingester-other").await;
    let reused_peer = Peer::new("ingester-reused", format!("http://{reused_addr}"));
    let discovery = Arc::new(StaticDiscovery::new(vec![reused_peer.clone()]));
    let router = Arc::new(Router::new(Arc::clone(&discovery) as _));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    // 1. Trigger adaptive learning of the 64 KiB hard limit on `reused_peer`.
    let big_job = "a".repeat(8 * 1024);
    let insts: Vec<String> = (0..12).map(|i| format!("10.0.0.{i}:8080")).collect();
    let series: Vec<Rw2Series<'_>> = insts
        .iter()
        .map(|inst| {
            (
                "learn_limit",
                big_job.as_str(),
                inst.as_str(),
                &[(1_000i64, 1.0)][..],
            )
        })
        .collect();
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 2. Remove `reused_peer` from discovery and route a write to `peer_other` so stale state is
    //    pruned, then shut down the old 64 KiB ingester.
    discovery.update(vec![peer_other]);
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&[(
                    "prune_trigger",
                    "api",
                    "pod-0",
                    &[(2_000, 1.0)],
                )])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let _ = shutdown_tx.send(());
    handle1.await.unwrap();

    // 3. Start a new ingester with the default 32 MiB limit on the recycled address and add it
    //    back. A single > 64 KiB row must succeed instead of inheriting the old pod's 64 KiB cap.
    let sink2 = Arc::new(MockIngester::new());
    let svc2 = IngestFlightService::new(Arc::clone(&sink2)).into_server();
    let listener2 = tokio::net::TcpListener::bind(reused_addr).await.unwrap();
    let handle2 = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc2)
            .serve_with_incoming(tcp_incoming(listener2))
            .await;
    });
    discovery.update(vec![reused_peer]);

    let huge_job = "b".repeat(70 * 1024);
    let resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&[(
                    "after_reuse",
                    huge_job.as_str(),
                    "pod-0",
                    &[(3_000, 1.0)],
                )])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(sink2.total_samples(), 1);

    handle2.abort();
    handle_other.abort();
}

#[tokio::test]
async fn forwarder_preserves_partial_written_samples_when_later_split_chunk_fails() {
    let limit = 64 * 1024;
    let (p0, ing0, h0) = spawn_mock_ingester_with_max_bytes("ingester-0", limit).await;
    let forwarder = Arc::new(
        FlightForwarder::default()
            .with_max_batch_bytes(limit)
            .unwrap(),
    );
    let router = Arc::new(Router::with_components(
        Arc::new(StaticDiscovery::new(vec![p0])),
        Arc::new(RendezvousRouter),
        forwarder,
        ShardByLabels::default(),
    ));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    let shared_big_job = "x".repeat(8 * 1024);
    let instances: Vec<String> = (0..20).map(|i| format!("10.0.0.{i}:8080")).collect();
    let series: Vec<Rw2Series<'_>> = instances
        .iter()
        .map(|inst| {
            (
                "split_partial",
                shared_big_job.as_str(),
                inst.as_str(),
                &[(1_000i64, 1.0)][..],
            )
        })
        .collect();

    // 1. Chunk 1 succeeds and is acked, then chunk 2 hits a non-limit error (429 RateLimited).
    ing0.set_fail_after(1, || IngestError::RateLimited("disk 85% full".to_owned()));
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let reported: u64 = resp
        .headers()
        .get(HEADER_WRITTEN_SAMPLES)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let actually_written = ing0.total_samples();
    assert!(actually_written > 0 && actually_written < 20);
    assert_eq!(reported, actually_written);
    // The samples acknowledged before the failure are counted as written.
    assert_metrics(
        &scrape(&app).await,
        &[
            &format!(
                "prometheus_router_written_samples_total{{protocol=\"remote_write\"}} {reported}"
            ),
            "prometheus_router_remote_write_requests_total{code=\"429\"} 1",
        ],
    );

    // 2. Chunk 1 succeeds and is acked, then chunk 2 is rejected with PayloadTooLarge (smaller
    //    limit that cannot fit a single 8 KiB series) -> 413 must still report chunk 1's samples.
    ing0.clear();
    ing0.set_fail_after(1, || IngestError::PayloadTooLarge { limit: 1024 });
    let resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let reported_413: u64 = resp
        .headers()
        .get(HEADER_WRITTEN_SAMPLES)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let actually_written_413 = ing0.total_samples();
    assert!(actually_written_413 > 0 && actually_written_413 < 20);
    assert_eq!(reported_413, actually_written_413);

    h0.abort();
}

#[tokio::test]
async fn forwarder_resends_only_unacked_rows_after_partial_ack() {
    let limit = 64 * 1024;
    let (p0, ing0, h0) = spawn_mock_ingester_with_max_bytes("ingester-0", limit).await;

    // Cold default router (32 MiB) so the first attempts exceed the 64 KiB ingester limit.
    let router = Arc::new(Router::new(Arc::new(StaticDiscovery::new(vec![p0]))));
    let app = http_router(Arc::new(HttpState::new(router, Rw2Config::default())));

    // Mixing small and large label values gives equal-row chunks very different encoded sizes, so
    // earlier chunks are acknowledged before a later chunk is rejected (both via tonic `OutOfRange`
    // and via `x-prometheus-max-batch-bytes`). Only unacknowledged rows may be resent.
    let jobs: Vec<String> = [16usize, 300, 3_000, 9_000]
        .iter()
        .map(|&len| "j".repeat(len))
        .collect();
    let insts: Vec<String> = (0..233).map(|i| format!("inst-{i}")).collect();
    let series: Vec<Rw2Series<'_>> = insts
        .iter()
        .enumerate()
        .map(|(i, inst)| {
            (
                "adapt_metric_mixed",
                jobs[i % jobs.len()].as_str(),
                inst.as_str(),
                &[(5_000i64, 5.0)][..],
            )
        })
        .collect();

    let resp = app
        .oneshot(
            Request::post("/api/v1/write")
                .header(header::CONTENT_TYPE, RW2_CONTENT_TYPE)
                .header(header::CONTENT_ENCODING, "snappy")
                .body(Body::from(encode_rw2_snappy(&series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        resp.headers()
            .get(HEADER_WRITTEN_SAMPLES)
            .unwrap()
            .to_str()
            .unwrap(),
        "233"
    );
    assert_eq!(ing0.total_samples(), 233);
    assert_eq!(ing0.series_keys().len(), 233);

    h0.abort();
}
