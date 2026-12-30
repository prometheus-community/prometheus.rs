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

//! Signals sent to the real `route` binary: the wiring of `--shutdown.delay-secs` and of the
//! second signal, which the unit tests of `serve_servers` cannot reach.
#![cfg(all(unix, feature = "router"))]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const HTTP_LISTEN_PREFIX: &str = "router listening for RW 2.0 HTTP on http://";

struct RunningRoute {
    child: Child,
    addr: SocketAddr,
    stderr_thread: Option<JoinHandle<String>>,
}

impl Drop for RunningRoute {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }
}

impl RunningRoute {
    /// Starts `route` on an OS-assigned loopback port and waits until `/-/ready` answers 200.
    fn start(delay_secs: &str) -> Self {
        Self::spawn(delay_secs, false)
    }

    /// Like [`Self::start`], but nothing reads the stderr of `route` once it listens.
    fn start_with_closed_stderr(delay_secs: &str) -> Self {
        let mut route = Self::spawn(delay_secs, true);
        // The pipe is closed once the reader thread has ended.
        route.collect_stderr();
        route
    }

    fn spawn(delay_secs: &str, close_stderr: bool) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_prometheus-distributed"))
            .args([
                "route",
                "--web.listen-address=127.0.0.1:0",
                "--flight.listen-address=none",
                "--ingester.endpoints=http://127.0.0.1:9",
                &format!("--shutdown.delay-secs={delay_secs}"),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let stderr = child.stderr.take().unwrap();
        let (addr_tx, addr_rx) = mpsc::channel();
        let stderr_thread = std::thread::spawn(move || {
            let mut all = String::new();
            let mut sent_addr = false;
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else {
                    break;
                };
                if !sent_addr
                    && let Some(addr_str) = line.strip_prefix(HTTP_LISTEN_PREFIX)
                    && let Ok(addr) = addr_str.trim().parse::<SocketAddr>()
                {
                    let _ = addr_tx.send(addr);
                    sent_addr = true;
                }
                all.push_str(&line);
                all.push('\n');
                if sent_addr && close_stderr {
                    break;
                }
            }
            all
        });

        let started = Instant::now();
        let addr = loop {
            match addr_rx.recv_timeout(Duration::from_millis(20)) {
                Ok(addr) => break addr,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(status) = child.try_wait().unwrap() {
                        let stderr_output = stderr_thread.join().unwrap_or_default();
                        panic!(
                            "route exited before logging listen address: {status}\nstderr:\n{stderr_output}"
                        );
                    }
                    if started.elapsed() >= Duration::from_secs(30) {
                        let _ = child.kill();
                        let _ = child.wait();
                        let stderr_output = stderr_thread.join().unwrap_or_default();
                        panic!("route did not log listen address\nstderr:\n{stderr_output}");
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let status = child.wait().unwrap();
                    let stderr_output = stderr_thread.join().unwrap_or_default();
                    panic!(
                        "route closed stderr before logging listen address: {status}\nstderr:\n{stderr_output}"
                    );
                }
            }
        };

        let mut route = Self {
            child,
            addr,
            stderr_thread: Some(stderr_thread),
        };
        while ready_status(route.addr) != Some(200) {
            if let Some(status) = route.child.try_wait().unwrap() {
                let stderr_output = route.collect_stderr();
                panic!("route exited before becoming ready: {status}\nstderr:\n{stderr_output}");
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "route did not start"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        route
    }

    fn collect_stderr(&mut self) -> String {
        self.stderr_thread
            .take()
            .and_then(|h| h.join().ok())
            .unwrap_or_default()
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([format!("-{name}"), self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn wait_ready_status(&mut self, expected: u16, limit: Duration) {
        let started = Instant::now();
        while ready_status(self.addr) != Some(expected) {
            if let Some(status) = self.child.try_wait().unwrap() {
                let stderr_output = self.collect_stderr();
                panic!(
                    "route exited before /-/ready returned {expected}: {status}\nstderr:\n{stderr_output}"
                );
            }
            assert!(
                started.elapsed() < limit,
                "/-/ready did not return {expected} within {limit:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits for the process to exit cleanly and returns everything it wrote to stderr.
    fn wait_exit(&mut self, limit: Duration) -> String {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                let stderr_output = self.collect_stderr();
                assert!(
                    status.success(),
                    "route exited with {status}\nstderr:\n{stderr_output}"
                );
                return stderr_output;
            }
            assert!(
                started.elapsed() <= limit,
                "route still runs {limit:?} after the signal"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn ready_status(addr: SocketAddr) -> Option<u16> {
    let mut conn = TcpStream::connect(addr).ok()?;
    conn.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
    conn.write_all(b"GET /-/ready HTTP/1.1\r\nHost: router\r\nConnection: close\r\n\r\n")
        .ok()?;
    let mut response = String::new();
    conn.read_to_string(&mut response).ok()?;
    response.split(' ').nth(1)?.parse().ok()
}

#[test]
fn one_signal_starts_the_delay_of_the_flag() {
    let mut route = RunningRoute::start("2");
    let started = Instant::now();
    route.signal("TERM");
    let stderr = route.wait_exit(Duration::from_secs(30));
    let took = started.elapsed();
    // Elapsed lower bound proves the delay was not skipped (and cannot flake if the test runner
    // stalls); the shutdown log proves the flag value reached `wait_until_stop` instead of the
    // 5s default. `/-/ready` returning 503 during the delay is checked by the long-delay test.
    assert!(
        took >= Duration::from_secs(1),
        "exited {took:?} after the signal; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("closing listeners in 2s"),
        "expected configured 2s delay in stderr, got:\n{stderr}"
    );
}

#[test]
fn closed_stderr_does_not_skip_the_delay() {
    let mut route = RunningRoute::start_with_closed_stderr("2");
    let started = Instant::now();
    route.signal("TERM");
    route.wait_exit(Duration::from_secs(30));
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(1),
        "exited {took:?} after the signal"
    );
}

#[test]
fn a_second_signal_ends_the_delay() {
    let mut route = RunningRoute::start("3600");
    route.signal("INT");
    route.wait_ready_status(503, Duration::from_secs(10));
    route.signal("TERM");
    route.wait_exit(Duration::from_secs(10));
}

#[test]
fn queued_sigint_and_sigterm_both_end_the_delay() {
    let mut route = RunningRoute::start("3600");
    // Pause the child so both signals are pending when it resumes, exercising the handoff
    // between the first and second signal waits on separate Unix signal receivers.
    route.signal("STOP");
    std::thread::sleep(Duration::from_millis(50));
    route.signal("INT");
    route.signal("TERM");
    route.signal("CONT");
    route.wait_exit(Duration::from_secs(10));
}
