//! Health endpoints, route prefix, readiness and shutdown of the web server.

use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use axum::routing::get;
use datafusion::catalog::Session;
use datafusion::common::{Result, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use prometheus_monolith::api::{self, AppState};
use prometheus_monolith::web::{self, Readiness, ReadyStatus};
use promql_engine::{SelectHints, SeriesSource};
use promql_parser::ast::LabelMatcher;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tower::ServiceExt;

const QUERY: &str = "/api/v1/query";

/// Status, `X-Prometheus-Stopping`, `Location` and body.
type Reply = (u16, Option<String>, Option<String>, String);

fn reply(status: u16, body: &str) -> Reply {
    (status, None, None, body.to_owned())
}

fn unavailable(stopping: &str) -> Reply {
    let body = "Service Unavailable".to_owned();
    (503, Some(stopping.to_owned()), None, body)
}

async fn send(method: Method, path: &str, prefix: &str, status: ReadyStatus) -> Reply {
    let readiness = Arc::new(Readiness::default());
    readiness.set(status);
    let api = Router::new().route(QUERY, get("result"));
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .unwrap();
    let response = web::router(api, prefix, readiness)
        .oneshot(request)
        .await
        .unwrap();
    let header = |name| {
        let value = response.headers().get(name)?;
        Some(value.to_str().unwrap().to_owned())
    };
    let (stopping, location) = (header("x-prometheus-stopping"), header("location"));
    let code = response.status().as_u16();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    (code, stopping, location, body)
}

#[tokio::test]
async fn endpoints_follow_readiness_with_and_without_a_prefix() {
    let healthy = || reply(200, "Prometheus Server is Healthy.\n");
    for (prefix, base) in [("/", ""), ("/prometheus", "/prometheus"), ("/a/b", "/a/b")] {
        for (status, ready, query) in [
            (
                ReadyStatus::NotReady,
                unavailable("false"),
                unavailable("false"),
            ),
            (
                ReadyStatus::Ready,
                reply(200, "Prometheus Server is Ready.\n"),
                reply(200, "result"),
            ),
            (
                ReadyStatus::Stopping,
                unavailable("true"),
                unavailable("true"),
            ),
        ] {
            let get = async |path: &str| {
                send(Method::GET, &format!("{base}{path}"), prefix, status).await
            };
            let context = format!("{prefix} {status:?}");
            assert_eq!(get("/-/healthy").await, healthy(), "{context}");
            assert_eq!(get("/-/ready").await, ready, "{context}");
            assert_eq!(get(QUERY).await, query, "{context}");
        }
    }
}

#[tokio::test]
async fn head_has_no_body() {
    for (status, healthy, ready) in [
        (ReadyStatus::Ready, reply(200, ""), reply(200, "")),
        (
            ReadyStatus::Stopping,
            reply(200, ""),
            (503, Some("true".to_owned()), None, String::new()),
        ),
    ] {
        let head = |path| send(Method::HEAD, path, "/", status);
        assert_eq!(head("/-/healthy").await, healthy);
        assert_eq!(head("/-/ready").await, ready);
    }
}

#[tokio::test]
async fn root_redirects_to_the_prefix() {
    let get = |path, prefix| send(Method::GET, path, prefix, ReadyStatus::NotReady);
    let body = "<a href=\"/prometheus\">Found</a>.\n\n".to_owned();
    assert_eq!(
        get("/", "/prometheus").await,
        (302, None, Some("/prometheus".to_owned()), body)
    );
    assert_eq!(get("/", "/").await.0, 404);
}

#[tokio::test]
async fn nothing_is_served_outside_the_prefix() {
    for path in ["/-/healthy", "/-/ready", QUERY, "/prometheusx/-/ready"] {
        let (status, ..) = send(Method::GET, path, "/prometheus", ReadyStatus::Ready).await;
        assert_eq!(status, StatusCode::NOT_FOUND.as_u16(), "{path}");
    }
}

/// Start a request to `/slow` and wait until its handler runs.
async fn start_slow_request(address: SocketAddr, started: &Notify) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    started.notified().await;
    stream
}

#[tokio::test]
async fn shutdown_finishes_requests_in_progress_and_refuses_new_ones() {
    let (started, finish) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let slow = {
        let (started, finish) = (Arc::clone(&started), Arc::clone(&finish));
        move || async move {
            started.notify_one();
            finish.notified().await;
            "done"
        }
    };
    let listener = web::listen("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let readiness = Arc::new(Readiness::default());
    let app = web::router(
        Router::new().route("/slow", get(slow)),
        "/",
        Arc::clone(&readiness),
    );
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn({
        let readiness = Arc::clone(&readiness);
        async move {
            let shutdown = async { stopped.await.unwrap() };
            web::serve(
                vec![listener],
                app,
                &readiness,
                shutdown,
                Duration::from_secs(60),
            )
            .await
        }
    });

    let mut stream = start_slow_request(address, &started).await;
    assert_eq!(readiness.get(), ReadyStatus::Ready);
    stop.send(()).unwrap();
    while TcpStream::connect(address).await.is_ok() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(readiness.get(), ReadyStatus::Stopping);
    assert!(!server.is_finished());

    finish.notify_one();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(response.ends_with("done"), "{response}");
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_does_not_wait_longer_than_the_grace_period() {
    let started = Arc::new(Notify::new());
    let stuck = {
        let started = Arc::clone(&started);
        move || async move {
            started.notify_one();
            std::future::pending::<()>().await;
        }
    };
    let listener = web::listen("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let readiness = Readiness::default();
    let app = Router::new().route("/slow", get(stuck));
    let shutdown = async {
        let stream = start_slow_request(address, &started).await;
        // Keep the connection open past the end of the server.
        std::mem::forget(stream);
    };
    let serve = web::serve(
        vec![listener],
        app,
        &readiness,
        shutdown,
        Duration::from_millis(50),
    );
    tokio::time::timeout(Duration::from_secs(30), serve)
        .await
        .expect("shutdown waited for a stuck request")
        .unwrap();
}

/// A source that does not answer in time. It blocks its thread, or only waits.
#[derive(Debug)]
struct Stuck {
    blocks: bool,
    started: Notify,
    /// Told when `select` ends, whether it is dropped or stops blocking.
    ended: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl Stuck {
    fn new(blocks: bool) -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (ended, has_ended) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let source = Self {
            blocks,
            started: Notify::new(),
            ended,
            release: Mutex::new(released),
        };
        (Arc::new(source), has_ended, release)
    }
}

struct SendOnDrop(mpsc::Sender<()>);

impl Drop for SendOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[async_trait]
impl SeriesSource for Stuck {
    async fn select(
        &self,
        _: &dyn Session,
        _: &[LabelMatcher],
        _: SelectHints,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let _ended = SendOnDrop(self.ended.clone());
        self.started.notify_one();
        // The time limits only matter when a test fails.
        if self.blocks {
            let _ = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        } else {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        plan_err!("released")
    }
}

async fn request(address: SocketAddr, path: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    stream
}

/// This runtime has one thread, so a query that ran on it would stop everything.
#[tokio::test]
async fn a_computing_query_does_not_hold_up_health_checks_or_shutdown() {
    let (source, ended, release) = Stuck::new(true);
    let listener = web::listen("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let readiness = Arc::new(Readiness::default());
    let state = Arc::new(AppState::new(Arc::clone(&source) as _));
    let app = web::router(api::router(state), "/", Arc::clone(&readiness));
    let shutdown = async {
        let query = request(address, "/api/v1/query?query=up").await;
        source.started.notified().await;
        let mut response = String::new();
        let mut health = request(address, "/-/healthy").await;
        health.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        // Keep the connection open past the end of the server.
        std::mem::forget(query);
    };
    web::serve(
        vec![listener],
        app,
        &readiness,
        shutdown,
        Duration::from_millis(50),
    )
    .await
    .unwrap();
    assert!(ended.try_recv().is_err(), "waited for the query");
    drop(release);
}

#[tokio::test]
async fn a_query_is_canceled_when_its_client_disconnects() {
    let (source, ended, _release) = Stuck::new(false);
    let listener = web::listen("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let state = Arc::new(AppState::new(Arc::clone(&source) as _));
    let shutdown = async {
        let query = request(address, "/api/v1/query?query=up").await;
        source.started.notified().await;
        drop(query);
        tokio::task::spawn_blocking(move || ended.recv_timeout(Duration::from_secs(5)))
            .await
            .unwrap()
            .expect("the query is still running");
    };
    let grace = Duration::from_secs(10);
    web::serve(
        vec![listener],
        api::router(state),
        &Readiness::default(),
        shutdown,
        grace,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_panic_in_a_query_is_an_internal_error() {
    #[derive(Debug)]
    struct Panics;
    #[async_trait]
    impl SeriesSource for Panics {
        async fn select(
            &self,
            _: &dyn Session,
            _: &[LabelMatcher],
            _: SelectHints,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            panic!("boom")
        }
    }
    let request = Request::get("/api/v1/query?query=up")
        .body(Body::empty())
        .unwrap();
    let state = Arc::new(AppState::new(Arc::new(Panics)));
    let response = api::router(state).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(
        body.starts_with(br#"{"status":"error","errorType":"internal","#),
        "{body:?}"
    );
}

#[test]
fn a_query_whose_client_left_while_it_waited_for_a_thread_does_not_run() {
    #[derive(Debug)]
    struct Counts(AtomicUsize);
    #[async_trait]
    impl SeriesSource for Counts {
        async fn select(
            &self,
            _: &dyn Session,
            _: &[LabelMatcher],
            _: SelectHints,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            plan_err!("counted")
        }
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let source = Arc::new(Counts(AtomicUsize::new(0)));
    let state = Arc::new(AppState::new(Arc::clone(&source) as _));
    runtime.block_on(async {
        let (release, released) = mpsc::channel::<()>();
        let (started, has_started) = oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(10));
        });
        has_started.await.unwrap();
        // Without a check of the client first, each query would run with even odds.
        for _ in 0..20 {
            let request = Request::get("/api/v1/query?query=up")
                .body(Body::empty())
                .unwrap();
            let call = api::router(Arc::clone(&state)).oneshot(request);
            // Start the handler, which queues its query, then leave.
            tokio::select! {
                biased;
                _ = call => panic!("answered while the blocking thread was busy"),
                () = std::future::ready(()) => {}
            }
        }
        drop(release);
        busy.await.unwrap();
        // The one blocking thread takes tasks in order, so the queries ran before this.
        tokio::task::spawn_blocking(|| ()).await.unwrap();
    });
    assert_eq!(source.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wildcard_addresses_accept_ipv4_and_ipv6() {
    let has_ipv6 = TcpListener::bind("[::1]:0").await.is_ok();
    let wildcards: &[&str] = if has_ipv6 {
        &[":0", "0.0.0.0:0", "[::]:0"]
    } else {
        &[":0", "0.0.0.0:0"]
    };
    for address in wildcards {
        let listener = web::listen(address).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        if has_ipv6 {
            TcpStream::connect(("::1", port)).await.unwrap();
        }
    }
}

/// Falling back to IPv4 is for machines without IPv6, not for a port in use.
#[tokio::test]
async fn wildcard_addresses_do_not_fall_back_to_ipv4_when_the_ipv6_port_is_taken() {
    for taken in ["[::]:0", "[::1]:0"] {
        let Ok(other) = TcpListener::bind(taken).await else {
            continue;
        };
        let port = other.local_addr().unwrap().port();
        // A wildcard conflicts with `::1` on Linux but not on macOS.
        match web::listen(&format!(":{port}")).await {
            Ok(listener) => assert!(listener.local_addr().unwrap().is_ipv6(), "{taken}"),
            Err(e) => assert_eq!(e.kind(), ErrorKind::AddrInUse, "{taken}"),
        }
    }
}

#[tokio::test]
async fn a_host_name_listens_on_its_first_ipv4_address() {
    let listener = web::listen("localhost:0").await.unwrap();
    assert_eq!(listener.local_addr().unwrap().ip(), Ipv4Addr::LOCALHOST);
}
