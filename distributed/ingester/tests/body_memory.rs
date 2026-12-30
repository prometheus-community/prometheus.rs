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

//! Memory of reading request bodies, in a test binary of its own because it counts the
//! allocations of the whole process.

#![cfg(feature = "router")]

mod common;

use std::sync::Arc;

use benchfmt::ProcessAlloc;
use common::TempDir;
use prometheus_ingest::{RW2_CONTENT_TYPE, TENANT_HEADER};
use prometheus_ingester::{Ingester, IngesterConfig, LocalForwarder};
use prometheus_router::http_router as router;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

/// A body without a length that arrives in tiny frames costs about its own size twice, not a
/// handle and a read buffer per frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_in_tiny_frames_allocate_about_their_size() {
    const BODY_BYTES: usize = 1 << 20;
    let dir = TempDir::new("http-tiny-frames");
    let ingester = Arc::new(Ingester::open(IngesterConfig::new(dir.path())).unwrap());
    let state = Arc::new(
        LocalForwarder::new(Arc::clone(&ingester))
            .into_http_state()
            .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await });

    // One byte per chunk. The body is not valid Snappy, so it fails right after it is read, and
    // what the server allocates is the reading alone.
    let mut wire = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: ingester\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n\
         Content-Encoding: snappy\r\n{TENANT_HEADER}: team-a\r\nTransfer-Encoding: \
         chunked\r\nConnection: close\r\n\r\n"
    )
    .into_bytes();
    for _ in 0..BODY_BYTES {
        wire.extend_from_slice(b"1\r\n\xff\r\n");
    }
    wire.extend_from_slice(b"0\r\n\r\n");
    let mut response = Vec::with_capacity(4096);

    let before = ALLOC.snapshot();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(&wire).await.unwrap();
    stream.read_to_end(&mut response).await.unwrap();
    let allocated = before.delta_to(ALLOC.snapshot()).bytes;

    assert!(
        response.starts_with(b"HTTP/1.1 400 "),
        "{}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(ingester.request_bytes(), 0);
    // Pieces of the body and the buffer they are put together in, with room for the server's
    // read buffers and the request around them: about 3 MiB. Keeping each frame cost 80 MiB.
    assert!(
        allocated < 8 * BODY_BYTES as u64,
        "reading a body of {BODY_BYTES} bytes allocated {allocated} bytes"
    );
}
