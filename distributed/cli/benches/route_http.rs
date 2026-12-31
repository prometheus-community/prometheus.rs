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

//! Benchmarks for the HTTP port of `route`: a request on a keep-alive connection and a request on
//! a new connection, over loopback, served by the server loop of `route` with its own routes.
//!
//! The server and the client share one thread, so `B/op` and `allocs/op` count both. On a
//! keep-alive connection the client allocates nothing, so there the two are the server's. `MB/s`
//! counts the bytes of a request and of its response.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-distributed --bench route_http -- -- \
//!   -bench '^RouteHttp' -benchtime 2s -count 6 -cpu 1 -benchmem | tee route_http.txt
//! ```

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::Rw2Config;
use prometheus_router::{HttpState, Peer, Router, StaticDiscovery, http_router};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;

// `prometheus-distributed` has no library target, so the benchmark compiles the server loop
// itself. A check of all targets sets `cfg(test)` for a benchmark and does not build its tests,
// which leaves the helpers of the module's tests unused.
#[cfg_attr(test, allow(dead_code, unused_imports))]
#[path = "../src/http_server.rs"]
mod http_server;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const HEALTHY: &[u8] = b"GET /-/healthy HTTP/1.1\r\nhost: x\r\n\r\n";
const HEALTHY_CLOSE: &[u8] = b"GET /-/healthy HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n";
/// A Remote Write request whose body does not decode, so the router answers 400 after it has
/// read the body and before it forwards anything.
const WRITE: &[u8] = b"POST /api/v1/write HTTP/1.1\r\nhost: x\r\n\
content-type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n\
content-encoding: snappy\r\ncontent-length: 10\r\n\r\nnot snappy";

/// Starts the server loop of `route` on a loopback port, with the routes of `route`.
fn serve(rt: &Runtime) -> SocketAddr {
    let discovery = Arc::new(StaticDiscovery::new(vec![Peer::from_endpoint(
        "http://127.0.0.1:9",
    )]));
    let state = HttpState::new(Arc::new(Router::new(discovery)), Rw2Config::default());
    let listener = rt.block_on(TcpListener::bind("127.0.0.1:0")).expect("bind");
    let addr = listener.local_addr().expect("local address");
    rt.spawn(http_server::serve(
        listener,
        http_router(Arc::new(state)),
        // The defaults of `route`.
        Duration::from_secs(330),
        Duration::from_secs(30),
        std::future::pending(),
    ));
    addr
}

/// Reads one response that has a `content-length` and returns all of it.
async fn read_response(conn: &mut TcpStream) -> Vec<u8> {
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        response.push(conn.read_u8().await.expect("closed before a response"));
    }
    let body_len: usize = std::str::from_utf8(&response)
        .expect("head is UTF-8")
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .expect("content-length")
        .parse()
        .expect("content-length is a number");
    let head_len = response.len();
    response.resize(head_len + body_len, 0);
    conn.read_exact(&mut response[head_len..])
        .await
        .expect("closed inside a body");
    response
}

/// Sends `request` and reads a response as long as `response` over it. Every response to one
/// request has the same length: only the date in it changes.
async fn round_trip(conn: &mut TcpStream, request: &[u8], response: &mut [u8]) {
    conn.write_all(request).await.expect("write");
    conn.read_exact(response).await.expect("read");
}

/// Opens a connection, sends a request that closes it and reads the response into `response`.
async fn new_connection(addr: SocketAddr, response: &mut Vec<u8>) {
    let mut conn = TcpStream::connect(addr).await.expect("connect");
    conn.write_all(HEALTHY_CLOSE).await.expect("write");
    response.clear();
    conn.read_to_end(response).await.expect("read");
}

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let addr = serve(&rt);
    let rt = &rt;

    let mut suite = Suite::from_env("prometheus-distributed").with_alloc(&ALLOC);
    for (name, request, status) in [
        ("healthy", HEALTHY, &b"HTTP/1.1 200"[..]),
        ("write_400", WRITE, &b"HTTP/1.1 400"[..]),
    ] {
        suite = suite.bench(format!("RouteHttp/req={name}/conn=keep_alive"), move |b| {
            let mut conn = rt.block_on(TcpStream::connect(addr)).expect("connect");
            rt.block_on(conn.write_all(request)).expect("write");
            let mut response = rt.block_on(read_response(&mut conn));
            assert!(response.starts_with(status));
            b.set_bytes((request.len() + response.len()) as u64);
            b.report_allocs();
            b.reset_timer();
            while b.keep_running() {
                rt.block_on(round_trip(&mut conn, request, &mut response));
            }
            assert!(response.starts_with(status));
        });
    }
    suite = suite.bench("RouteHttp/req=healthy/conn=new", move |b| {
        let mut response = Vec::new();
        rt.block_on(new_connection(addr, &mut response));
        assert!(response.starts_with(b"HTTP/1.1 200"));
        b.set_bytes((HEALTHY_CLOSE.len() + response.len()) as u64);
        b.report_allocs();
        b.reset_timer();
        while b.keep_running() {
            rt.block_on(new_connection(addr, &mut response));
        }
        assert!(response.starts_with(b"HTTP/1.1 200"));
    });
    suite.run();
}
