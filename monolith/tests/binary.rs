//! The `prometheus-monolith` binary itself: startup, exit codes and signals.
#![cfg(unix)]

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::process::{Child, ChildStderr, Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant};

const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/prometheus.yml");
const LOOPBACK: &str = "--web.listen-address=127.0.0.1:0";

fn command<S: AsRef<OsStr>>(args: &[S]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_prometheus-monolith"));
    command.args(args);
    command
}

/// Wait for `child` to exit, and kill it when it does not.
fn wait(child: &mut Child) -> ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("still running after 30s");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Run a command line that must exit by itself. Pass a loopback listen address
/// even when it should not be used, in case the exit does not happen.
fn run<S: AsRef<OsStr>>(args: &[S]) -> (Option<i32>, String, String) {
    let mut child = command(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait(&mut child);
    let Output {
        status,
        stdout,
        stderr,
    } = child.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (status.code(), text(stdout), text(stderr))
}

/// A running server, killed on drop so that a failed test leaves nothing behind.
struct Server {
    child: Child,
    stderr: BufReader<ChildStderr>,
    /// `host:port` of each listener.
    addresses: Vec<String>,
    /// What the server logged until it was ready.
    log: String,
}

impl Server {
    /// Start on free ports and wait until the server is ready.
    fn start(args: &[&str]) -> Self {
        let mut child = command(&[&["--config.file", CONFIG], args].concat())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let mut server = Self {
            child,
            stderr,
            addresses: Vec::new(),
            log: String::new(),
        };
        loop {
            let mut line = String::new();
            let read = server.stderr.read_line(&mut line).unwrap();
            server.log.push_str(&line);
            assert_ne!(read, 0, "exited before it was ready:\n{}", server.log);
            if let Some(url) = line.strip_prefix("Listening on http://") {
                let address = url.split('/').next().unwrap();
                server.addresses.push(address.to_owned());
            }
            if line.starts_with("Server is ready") {
                return server;
            }
        }
    }

    fn get(&self, path: &str) -> String {
        self.get_from(&self.addresses[0], path)
    }

    fn get_from(&self, address: &str, path: &str) -> String {
        let mut stream = TcpStream::connect(address).unwrap();
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    fn signal(&self, signal: &str) {
        let kill = Command::new("kill")
            .args([&format!("-{signal}"), &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(kill.success());
    }

    /// Send a signal, wait for the exit, and return the status and what was logged.
    fn stop(mut self, signal: &str) -> (ExitStatus, String) {
        self.signal(signal);
        let status = wait(&mut self.child);
        let mut log = String::new();
        self.stderr.read_to_string(&mut log).unwrap();
        (status, log)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn assert_ok(response: &str, body: &str) {
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(response.contains(body), "{response}");
}

#[test]
fn serves_every_endpoint_and_stops_on_sigterm() {
    let server = Server::start(&[
        "--web.listen-address=127.0.0.1:0",
        "--web.listen-address=127.0.0.1:0",
        "--web.console.templates=/etc/prometheus/consoles",
    ]);
    assert!(
        server
            .log
            .contains("--web.console.templates is accepted for compatibility and ignored"),
        "{}",
        server.log
    );
    assert_eq!(server.addresses.len(), 2);
    for address in &server.addresses {
        let get = |path| server.get_from(address, path);
        assert_ok(
            &get("/-/healthy"),
            "\r\n\r\nPrometheus Server is Healthy.\n",
        );
        assert_ok(&get("/-/ready"), "\r\n\r\nPrometheus Server is Ready.\n");
        assert_ok(&get("/api/v1/query?query=up"), r#"{"status":"success""#);
    }
    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{log}");
    assert!(log.contains("Received SIGTERM"), "{log}");
}

#[test]
fn serves_under_the_external_url_path_and_stops_on_sigint() {
    let server = Server::start(&[
        "--web.listen-address=127.0.0.1:0",
        "--web.external-url=https://example.com/prometheus/",
    ]);
    assert_ok(&server.get("/prometheus/-/healthy"), "Healthy");
    assert_ok(&server.get("/prometheus/-/ready"), "Ready");
    assert_ok(&server.get("/prometheus/api/v1/query?query=up"), "success");
    assert!(server.get("/-/ready").starts_with("HTTP/1.1 404 "));
    let root = server.get("/").to_ascii_lowercase();
    assert!(root.starts_with("http/1.1 302 "), "{root}");
    assert!(root.contains("\r\nlocation: /prometheus\r\n"), "{root}");
    let (status, log) = server.stop("INT");
    assert_eq!(status.code(), Some(0), "{log}");
}

#[test]
fn unknown_flags_exit_with_1_without_usage() {
    // prometheus-operator passes these.
    for flag in [
        "--web.enable-lifecycle",
        "--web.config.file=/etc/prometheus/web_config/web-config.yaml",
        "--storage.tsdb.retention.time=24h",
    ] {
        let (code, stdout, stderr) = run(&["--config.file", CONFIG, LOOPBACK, flag]);
        assert_eq!(code, Some(1), "{flag}: {stderr}");
        assert!(
            stderr.starts_with("Error parsing command line arguments: unknown flag "),
            "{flag}: {stderr}"
        );
        assert_eq!(stdout, "", "{flag}");
    }
}

#[test]
fn a_repeated_flag_exits_with_2_and_usage() {
    let (code, stdout, stderr) = run(&["--config.file", CONFIG, LOOPBACK, "--config.file=x"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("cannot be repeated"), "{stderr}");
    assert!(stdout.starts_with("usage: prometheus-monolith"), "{stdout}");
}

#[test]
fn an_invalid_external_url_exits_with_2_without_usage() {
    let (code, stdout, stderr) = run(&[
        "--config.file",
        CONFIG,
        LOOPBACK,
        "--web.external-url=host:9090",
    ]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.starts_with("parse external URL \"host:9090\": "),
        "{stderr}"
    );
    assert_eq!(stdout, "");
}

#[test]
fn a_non_utf8_argument_exits_with_2() {
    let (code, _, stderr) = run(&[
        OsStr::new(LOOPBACK),
        OsStr::from_bytes(b"--config.file=\xff"),
    ]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("is not valid UTF-8"), "{stderr}");
}

#[test]
fn sighup_does_not_end_the_process() {
    let mut server = Server::start(&[LOOPBACK]);
    server.signal("HUP");
    let mut line = String::new();
    server.stderr.read_line(&mut line).unwrap();
    assert!(line.contains("ignoring SIGHUP"), "{line}");
    assert_ok(&server.get("/-/ready"), "Ready");
    let (status, log) = server.stop("TERM");
    assert_eq!(status.code(), Some(0), "{log}");
}

#[test]
fn help_exits_with_0() {
    let (code, stdout, _) = run(&["--help"]);
    assert_eq!(code, Some(0));
    assert!(stdout.starts_with("usage: prometheus-monolith"), "{stdout}");
}

#[test]
fn version_exits_with_0() {
    let (code, stdout, _) = run(&["--version"]);
    assert_eq!(code, Some(0));
    let version = env!("CARGO_PKG_VERSION");
    assert_eq!(stdout, format!("prometheus-monolith, version {version}\n"));
}

#[test]
fn invalid_config_exits_with_2() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("invalid_config");
    std::fs::create_dir_all(&dir).unwrap();
    let write = |name: &str, content: &str| {
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        path.to_str().unwrap().to_owned()
    };
    write("jobs.yml", "scrape_configs: [{job_name: a, bogus: 1}]\n");
    for path in [
        write("unknown_field.yml", "globl: {}\n"),
        write("bad_duration.yml", "global: {scrape_interval: soon}\n"),
        write("bad_scrape_file.yml", "scrape_config_files: [jobs.yml]\n"),
        dir.join("missing.yml").to_str().unwrap().to_owned(),
    ] {
        let (code, _, stderr) = run(&["--config.file", &path, LOOPBACK]);
        assert_eq!(code, Some(2), "{path}: {stderr}");
        assert!(
            stderr.starts_with(&format!("error: loading config {path}: ")),
            "{path}: {stderr}"
        );
    }
}

#[test]
fn an_address_in_use_exits_with_1() {
    let server = Server::start(&["--web.listen-address=127.0.0.1:0"]);
    let address = format!("--web.listen-address={}", server.addresses[0]);
    let (code, _, stderr) = run(&["--config.file", CONFIG, &address]);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("error: listening on "), "{stderr}");
}
