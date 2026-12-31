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

//! The timeout flags of the real `route` binary: that each one reaches the HTTP server. The unit
//! tests of the server and of the router cover what the timeouts do.
#![cfg(feature = "router")]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const HTTP_LISTEN_PREFIX: &str = "router listening for RW 2.0 HTTP on http://";
/// Longest wait for `route` to say where it listens.
const START_GUARD: Duration = Duration::from_secs(30);
/// Shorter than the default of every timeout, so a flag that is not applied fails its test.
const READ_GUARD: Duration = Duration::from_secs(15);

/// A running `route`, killed when the test ends.
struct Route(Child);

impl Drop for Route {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts `route` with `flag` on a loopback port that the OS picks, and returns that address.
fn start(flag: &str) -> (Route, SocketAddr) {
    let child = Command::new(env!("CARGO_BIN_EXE_prometheus-distributed"))
        .args([
            "route",
            "--web.listen-address=127.0.0.1:0",
            "--flight.listen-address=none",
            "--ingester.endpoints=http://127.0.0.1:9",
            flag,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut route = Route(child);
    let stderr = BufReader::new(route.0.stderr.take().unwrap());
    let (found, listening) = mpsc::channel();
    // Reads on after the address, so that the router can go on writing.
    std::thread::spawn(move || {
        let mut seen = String::new();
        for line in stderr.lines().map_while(Result::ok) {
            if let Some(addr) = line.strip_prefix(HTTP_LISTEN_PREFIX) {
                let _ = found.send(Ok(addr.to_owned()));
            }
            seen.push_str(&line);
            seen.push('\n');
        }
        let _ = found.send(Err(seen));
    });
    let addr = match listening.recv_timeout(START_GUARD) {
        Ok(Ok(addr)) => addr,
        Ok(Err(seen)) => panic!("route exited before it listened: {seen}"),
        Err(_) => panic!("route did not say where it listens"),
    };
    (route, addr.parse().unwrap())
}

fn connect(addr: SocketAddr) -> TcpStream {
    let conn = TcpStream::connect(addr).unwrap();
    conn.set_read_timeout(Some(READ_GUARD)).unwrap();
    conn
}

#[test]
fn idle_timeout_flag_closes_a_connection_with_unfinished_headers() {
    let (_route, addr) = start("--web.idle-timeout-secs=1");
    let before = Instant::now();
    let mut conn = connect(addr);
    conn.write_all(b"POST /api/v1/write HTTP/1.1\r\nhost: x\r\n")
        .unwrap();

    let mut response = Vec::new();
    conn.read_to_end(&mut response).unwrap();

    assert_eq!(String::from_utf8_lossy(&response), "");
    assert!(before.elapsed() >= Duration::from_secs(1));
}

#[test]
fn body_read_timeout_flag_answers_408_to_an_unfinished_body() {
    let (_route, addr) = start("--web.body-read-timeout-secs=1");
    let before = Instant::now();
    let mut conn = connect(addr);
    conn.write_all(
        b"POST /api/v1/write HTTP/1.1\r\n\
          host: x\r\n\
          content-type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n\
          content-encoding: snappy\r\n\
          content-length: 10\r\n\
          \r\n\
          x",
    )
    .unwrap();

    let mut status = String::new();
    BufReader::new(conn).read_line(&mut status).unwrap();

    assert_eq!(status, "HTTP/1.1 408 Request Timeout\r\n");
    assert!(before.elapsed() >= Duration::from_secs(1));
}

/// The client sends requests and reads no response. Once the responses no longer fit in the
/// connection, the router stops taking requests and waits for the client.
#[test]
fn write_timeout_flag_closes_a_connection_that_reads_no_response() {
    let (_route, addr) = start("--web.write-timeout-secs=1");
    let before = Instant::now();
    let mut conn = connect(addr);
    conn.set_write_timeout(Some(READ_GUARD)).unwrap();
    let requests = b"GET /-/healthy HTTP/1.1\r\nhost: x\r\n\r\n".repeat(1000);

    // A write blocks while the router takes no more requests, and fails once the router has
    // closed the connection.
    let failed = loop {
        if let Err(err) = conn.write_all(&requests) {
            break err.kind();
        }
        assert!(before.elapsed() < READ_GUARD, "not closed");
    };

    // The write guard fails with one of these two kinds, depending on the platform. Before it
    // does, a write that ran into it can return a part written, so the time is checked too.
    assert!(
        !matches!(failed, ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "not closed: {failed}"
    );
    let elapsed = before.elapsed();
    assert!(elapsed >= Duration::from_secs(1) && elapsed < READ_GUARD);
}
