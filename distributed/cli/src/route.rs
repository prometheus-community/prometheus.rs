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

//! `route` subcommand: stateless Rendezvous (HRW) sharding router for Distributed Prometheus.rs.

use std::io::Write;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_server::FlightServiceServer;
use futures_util::Stream;
use prometheus_ingest::{DEFAULT_TENANT_ID, IngestConfig, OtapConfig, Rw2Config};
use prometheus_router::{
    DnsDiscovery, HttpState, Peer, PeerDiscovery, Router, RouterOtapFlightService, ShardByLabels,
    StaticDiscovery, http_router, otap_flight_service, validate_ingester_endpoint,
};
use prometheus_schema::SchemaConfig;
use tonic::transport::Server as TonicServer;

const DEFAULT_WEB_LISTEN: &str = "0.0.0.0:9090";
const DEFAULT_FLIGHT_LISTEN: &str = "0.0.0.0:9095";
const DEFAULT_DNS_POLL_SECS: u64 = 10;
/// Together with [`DEFAULT_SHUTDOWN_GRACE_PERIOD`], stays below the 30s that Kubernetes waits by
/// default before it kills a pod.
const DEFAULT_SHUTDOWN_DELAY_SECS: u64 = 5;
const DEFAULT_SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(15);

const USAGE: &str = "\
usage: prometheus-distributed route [flags]

Stateless Rendezvous (HRW) sharding router for Distributed Prometheus.rs.
Accepts Remote Write 2.0 (HTTP /api/v1/write) and OTAP (Arrow Flight do_put),
partitions batches by configured shard labels (or canonical series_id when unset,
matching Prometheus queue_config.shard_by_labels), and forwards canonical
chunk_hot_variant_v1 batches over Arrow Flight to ingester pods.

flags:
  --web.listen-address=<host:port>      HTTP listen address (default 0.0.0.0:9090)
  --flight.listen-address=<host:port>   OTAP Flight address, or \"none\" to disable (default 0.0.0.0:9095)
  --ingester.endpoints=<url,url,...>    Comma-separated static ingester Flight http:// URLs
  --ingester.dns-name=<host:port>       Headless DNS name polled for ingester Flight peers
  --ingester.dns-poll-interval-secs=<n> DNS refresh interval in seconds (default 10)
  --shard.by-labels=<l1,l2,...>         Label names to shard by (e.g. job,instance or __name__; default empty = series_id)
  --shard.buckets=<n>                   Default virtual buckets per shard group via series_id % n (default 1)
  --shard.sub-shard=<k=v:n,...>         Stateless sub-sharding rules for heavy groups (e.g. job=kube-state-metrics:8)
  --replica-labels=<l1,l2,...>          HA replica labels to strip before hashing series_id
  --hot-labels=<l1,l2,...>              Shredded hot labels (overrides SchemaConfig defaults)
  --shutdown.delay-secs=<n>             On SIGTERM or SIGINT, seconds to keep serving with /-/ready at 503
                                        before closing the listeners, 0 to disable (default 5).
                                        A second signal ends the delay
  -h, --help                            Show this help
";

#[derive(Debug, PartialEq, Eq)]
struct CliConfig {
    web_listen: String,
    flight_listen: Option<String>,
    endpoints: Vec<String>,
    dns_name: Option<String>,
    dns_poll_secs: u64,
    shard_by_labels: Vec<String>,
    shard_buckets: u32,
    sub_shards: Vec<(String, String, u32)>,
    replica_labels: Vec<String>,
    hot_labels: Option<Vec<String>>,
    shutdown_delay_secs: u64,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            web_listen: DEFAULT_WEB_LISTEN.to_owned(),
            flight_listen: Some(DEFAULT_FLIGHT_LISTEN.to_owned()),
            endpoints: Vec::new(),
            dns_name: None,
            dns_poll_secs: DEFAULT_DNS_POLL_SECS,
            shard_by_labels: Vec::new(),
            shard_buckets: 1,
            sub_shards: Vec::new(),
            replica_labels: Vec::new(),
            hot_labels: None,
            shutdown_delay_secs: DEFAULT_SHUTDOWN_DELAY_SECS,
        }
    }
}

pub(crate) fn run_cli(
    args: impl Iterator<Item = String>,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> ExitCode {
    let cli = match parse_args(args) {
        Ok(Some(cfg)) => cfg,
        Ok(None) => {
            let _ = write!(stdout, "{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            let _ = write!(stderr, "error: {err}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(err) => {
            let _ = writeln!(stderr, "error: starting Tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(cli)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(stderr, "error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn split_csv(val: &str) -> Vec<String> {
    val.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn parse_sub_shard_spec(spec: &str) -> Result<(String, String, u32), String> {
    let (label, rest) = spec.split_once('=').ok_or_else(|| {
        format!("invalid --shard.sub-shard {spec:?}: expected label=value:buckets")
    })?;
    let (value, buckets_str) = rest.rsplit_once(':').ok_or_else(|| {
        format!("invalid --shard.sub-shard {spec:?}: expected label=value:buckets")
    })?;
    let label = label.trim();
    let value = value.trim();
    if label.is_empty() || value.is_empty() {
        return Err(format!(
            "invalid --shard.sub-shard {spec:?}: label and value must be non-empty"
        ));
    }
    let buckets: u32 = buckets_str
        .trim()
        .parse()
        .map_err(|_| format!("invalid --shard.sub-shard buckets in {spec:?}"))?;
    if buckets == 0 {
        return Err(format!(
            "invalid --shard.sub-shard {spec:?}: buckets must be >= 1"
        ));
    }
    Ok((label.to_owned(), value.to_owned(), buckets))
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Option<CliConfig>, String> {
    let mut cfg = CliConfig::default();
    while let Some(arg) = args.next() {
        if arg == "-h" || arg == "--help" {
            return Ok(None);
        }
        let (flag, val) = match arg.split_once('=') {
            Some((f, v)) => (f.to_owned(), v.to_owned()),
            None => {
                let v = args
                    .next()
                    .ok_or_else(|| format!("{arg} requires a value"))?;
                (arg, v)
            }
        };
        match flag.as_str() {
            "--web.listen-address" => cfg.web_listen = val,
            "--flight.listen-address" => {
                cfg.flight_listen = if val.eq_ignore_ascii_case("none") || val.is_empty() {
                    None
                } else {
                    Some(val)
                };
            }
            "--ingester.endpoints" => {
                for ep in split_csv(&val) {
                    validate_ingester_endpoint(&ep).map_err(|e| e.to_string())?;
                    cfg.endpoints.push(ep);
                }
            }
            "--ingester.dns-name" => {
                if val.is_empty() {
                    return Err("--ingester.dns-name must not be empty".to_owned());
                }
                cfg.dns_name = Some(val);
            }
            "--ingester.dns-poll-interval-secs" => {
                let secs: u64 = val
                    .parse()
                    .map_err(|_| format!("invalid --ingester.dns-poll-interval-secs {val:?}"))?;
                if secs == 0 {
                    return Err("--ingester.dns-poll-interval-secs must be > 0".to_owned());
                }
                cfg.dns_poll_secs = secs;
            }
            "--shard.by-labels" => cfg.shard_by_labels.extend(split_csv(&val)),
            "--shard.buckets" => {
                let buckets: u32 = val
                    .parse()
                    .map_err(|_| format!("invalid --shard.buckets {val:?}"))?;
                if buckets == 0 {
                    return Err("--shard.buckets must be >= 1".to_owned());
                }
                cfg.shard_buckets = buckets;
            }
            "--shard.sub-shard" => {
                for spec in split_csv(&val) {
                    cfg.sub_shards.push(parse_sub_shard_spec(&spec)?);
                }
            }
            "--replica-labels" => cfg.replica_labels.extend(split_csv(&val)),
            "--hot-labels" => cfg.hot_labels = Some(split_csv(&val)),
            "--shutdown.delay-secs" => {
                cfg.shutdown_delay_secs = val
                    .parse()
                    .map_err(|_| format!("invalid --shutdown.delay-secs {val:?}"))?;
            }
            other => return Err(format!("unknown argument {other:?}")),
        }
    }

    if !cfg.endpoints.is_empty() && cfg.dns_name.is_some() {
        return Err(
            "specify either --ingester.endpoints or --ingester.dns-name, not both".to_owned(),
        );
    }
    if cfg.endpoints.is_empty() && cfg.dns_name.is_none() {
        return Err("one of --ingester.endpoints or --ingester.dns-name is required".to_owned());
    }
    if cfg.shard_by_labels.is_empty() && (cfg.shard_buckets > 1 || !cfg.sub_shards.is_empty()) {
        return Err(
            "--shard.buckets > 1 and --shard.sub-shard require non-empty --shard.by-labels"
                .to_owned(),
        );
    }
    Ok(Some(cfg))
}

async fn run(cli: CliConfig) -> Result<(), String> {
    let schema = match cli.hot_labels {
        Some(labels) => SchemaConfig::new(labels).map_err(|e| e.to_string())?,
        None => SchemaConfig::default(),
    };
    let mut ingest = IngestConfig::default()
        .with_schema(schema)
        .map_err(|e| e.to_string())?;
    if !cli.replica_labels.is_empty() {
        ingest = ingest
            .with_replica_labels(cli.replica_labels)
            .map_err(|e| e.to_string())?;
    }

    let rw2_config = Rw2Config::default().with_ingest(ingest.clone());
    let otap_config = OtapConfig::default()
        .with_ingest(ingest)
        .map_err(|e| e.to_string())?;

    let (discovery, dns_poller): (Arc<dyn PeerDiscovery>, Option<tokio::task::JoinHandle<()>>) =
        if let Some(dns_name) = cli.dns_name {
            let dns = Arc::new(DnsDiscovery::new(dns_name));
            if let Err(err) = dns.resolve_once().await {
                eprintln!("router initial dns discovery warning: {err}");
            }
            let poller = dns.spawn_poller(Duration::from_secs(cli.dns_poll_secs));
            (dns, Some(poller))
        } else {
            let peers = cli.endpoints.into_iter().map(Peer::from_endpoint).collect();
            (Arc::new(StaticDiscovery::new(peers)), None)
        };

    let mut shard_by_labels = ShardByLabels::new(cli.shard_by_labels).map_err(|e| e.to_string())?;
    shard_by_labels = shard_by_labels
        .with_default_buckets(cli.shard_buckets)
        .map_err(|e| e.to_string())?;
    for (label, value, buckets) in cli.sub_shards {
        shard_by_labels = shard_by_labels
            .with_sub_shard(label, value, buckets)
            .map_err(|e| e.to_string())?;
    }
    let router = Arc::new(Router::new(discovery).with_shard_by_labels(shard_by_labels));
    let http_state = Arc::new(HttpState::new(Arc::clone(&router), rw2_config));
    let http_listener = tokio::net::TcpListener::bind(&cli.web_listen)
        .await
        .map_err(|e| format!("binding HTTP {}: {e}", cli.web_listen))?;
    let http_addr = http_listener.local_addr().map_err(|e| e.to_string())?;
    let flight = if let Some(flight_addr) = cli.flight_listen {
        let listener = tokio::net::TcpListener::bind(&flight_addr)
            .await
            .map_err(|e| format!("binding Flight {flight_addr}: {e}"))?;
        let bound_addr = listener.local_addr().map_err(|e| e.to_string())?;
        let svc =
            otap_flight_service(Arc::clone(&router), otap_config, DEFAULT_TENANT_ID).into_server();
        Some((listener, bound_addr, svc))
    } else {
        None
    };

    eprintln!("router listening for RW 2.0 HTTP on http://{http_addr}");
    if let Some((_, bound_addr, _)) = &flight {
        eprintln!("router listening for OTAP Arrow Flight on grpc://{bound_addr}");
    }

    let flight_server = flight.map(|(listener, _, svc)| (listener, svc));
    let shutdown = ShutdownSignals::register();
    let res = serve_servers(
        http_listener,
        http_state,
        flight_server,
        shutdown,
        Duration::from_secs(cli.shutdown_delay_secs),
        DEFAULT_SHUTDOWN_GRACE_PERIOD,
    )
    .await;
    if let Some(poller) = dns_poller {
        poller.abort();
    }
    res
}

trait ShutdownSignal {
    fn recv(&mut self) -> impl std::future::Future<Output = ()> + Send;
}

/// Process shutdown signal receivers kept alive across both the initial wait and the shutdown
/// delay so a second distinct signal (or on Windows, the console handler) is not lost between
/// waits.
struct ShutdownSignals {
    #[cfg(unix)]
    terminate: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    interrupt: Option<tokio::signal::unix::Signal>,
    #[cfg(windows)]
    ctrl_c: Option<tokio::signal::windows::CtrlC>,
}

impl ShutdownSignals {
    fn register() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};

            let register = |kind: SignalKind, name: &str| match signal(kind) {
                Ok(sig) => Some(sig),
                Err(err) => {
                    eprintln!("router failed to install {name} handler: {err}");
                    None
                }
            };
            Self {
                terminate: register(SignalKind::terminate(), "SIGTERM"),
                interrupt: register(SignalKind::interrupt(), "SIGINT"),
            }
        }
        #[cfg(windows)]
        {
            let ctrl_c = match tokio::signal::windows::ctrl_c() {
                Ok(sig) => Some(sig),
                Err(err) => {
                    eprintln!("router failed to install Ctrl-C handler: {err}");
                    None
                }
            };
            Self { ctrl_c }
        }
        #[cfg(not(any(unix, windows)))]
        {
            Self {}
        }
    }
}

impl ShutdownSignal for ShutdownSignals {
    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            async fn recv_opt(sig: &mut Option<tokio::signal::unix::Signal>) {
                match sig.as_mut() {
                    Some(sig) => {
                        sig.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            }

            tokio::select! {
                () = recv_opt(&mut self.terminate) => {}
                () = recv_opt(&mut self.interrupt) => {}
            }
        }
        #[cfg(windows)]
        {
            match self.ctrl_c.as_mut() {
                Some(sig) => {
                    sig.recv().await;
                }
                None => std::future::pending::<()>().await,
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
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

async fn wait_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    let _ = rx.changed().await;
}

fn format_join_result<E: std::fmt::Display>(
    name: &str,
    res: Result<Result<(), E>, tokio::task::JoinError>,
) -> Option<String> {
    match res {
        Ok(Ok(())) => None,
        Ok(Err(err)) => Some(format!("{name} error: {err}")),
        Err(err) if err.is_cancelled() => None,
        Err(err) => Some(format!("{name} task panicked: {err}")),
    }
}

async fn drain_task<E: std::fmt::Display>(
    name: &str,
    handle: tokio::task::JoinHandle<Result<(), E>>,
    deadline: tokio::time::Instant,
) -> Option<String> {
    let abort_handle = handle.abort_handle();
    match tokio::time::timeout_at(deadline, handle).await {
        Ok(res) => format_join_result(name, res),
        Err(_) => {
            eprintln!("router {name} drain timed out; aborting remaining connections");
            abort_handle.abort();
            None
        }
    }
}

type ServerHandle<E> = tokio::task::JoinHandle<Result<(), E>>;

/// Waits until one of the servers exits, clears its handle, and returns its error, if any.
async fn wait_server_exit<H: std::fmt::Display, F: std::fmt::Display>(
    http: &mut Option<ServerHandle<H>>,
    flight: &mut Option<ServerHandle<F>>,
) -> Option<String> {
    async fn join<E>(
        handle: &mut Option<ServerHandle<E>>,
    ) -> Result<Result<(), E>, tokio::task::JoinError> {
        match handle.as_mut() {
            Some(h) => h.await,
            None => std::future::pending().await,
        }
    }

    tokio::select! {
        res = join(http) => {
            *http = None;
            format_join_result("HTTP server", res)
        }
        res = join(flight) => {
            *flight = None;
            format_join_result("Flight server", res)
        }
    }
}

/// Returns once the listeners should close: `delay` after the first signal from `shutdown`, or as
/// soon as a server exits. A second signal from `shutdown` ends the delay early. `/-/ready`
/// returns 503 from the start of the delay. Returns the error of the server that exited, if any.
async fn wait_until_stop<H: std::fmt::Display, F: std::fmt::Display>(
    http_state: &HttpState,
    http: &mut Option<ServerHandle<H>>,
    flight: &mut Option<ServerHandle<F>>,
    mut shutdown: impl ShutdownSignal,
    delay: Duration,
) -> Option<String> {
    tokio::select! {
        () = shutdown.recv() => {}
        err = wait_server_exit(http, flight) => {
            http_state.set_stopping();
            return err;
        }
    }
    http_state.set_stopping();
    if delay.is_zero() {
        return None;
    }
    // `eprintln!` panics when stderr is a closed pipe, which would skip the delay and the grace period.
    let _ = writeln!(
        std::io::stderr(),
        "router is stopping; closing listeners in {delay:?} or on another signal"
    );
    tokio::select! {
        () = tokio::time::sleep(delay) => None,
        () = shutdown.recv() => None,
        err = wait_server_exit(http, flight) => err,
    }
}

async fn serve_servers(
    http_listener: tokio::net::TcpListener,
    http_state: Arc<HttpState>,
    flight: Option<(
        tokio::net::TcpListener,
        FlightServiceServer<RouterOtapFlightService>,
    )>,
    shutdown: impl ShutdownSignal + Send,
    shutdown_delay: Duration,
    grace_period: Duration,
) -> Result<(), String> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let http_state_for_serve = Arc::clone(&http_state);
    let mut http_rx = shutdown_rx.clone();
    let mut http_handle = Some(tokio::spawn(async move {
        // TODO(bwplotka): #101 Add an HTTP/1 `header_read_timeout` via a `hyper-util` accept loop
        // and expose CLI flags for HTTP header-read and body-read timeouts.
        axum::serve(http_listener, http_router(http_state_for_serve))
            .with_graceful_shutdown(async move { wait_shutdown(&mut http_rx).await })
            .await
    }));

    let mut flight_handle = flight.map(|(listener, svc)| {
        let mut rx = shutdown_rx.clone();
        tokio::spawn(async move {
            // TODO(bwplotka): #97 Configure `max_concurrent_streams` and aligned HTTP and OTAP
            // load-shedding CLI flags alongside the cross-connection `DoPutStream` permit.
            TonicServer::builder()
                .add_service(svc)
                .serve_with_incoming_shutdown(tcp_incoming(listener), async move {
                    wait_shutdown(&mut rx).await;
                })
                .await
        })
    });

    let mut first_error = wait_until_stop(
        &http_state,
        &mut http_handle,
        &mut flight_handle,
        shutdown,
        shutdown_delay,
    )
    .await;
    let _ = shutdown_tx.send(true);
    let deadline = tokio::time::Instant::now() + grace_period;
    let (http_err, flight_err) = tokio::join!(
        async {
            match http_handle {
                Some(h) => drain_task("HTTP server", h, deadline).await,
                None => None,
            }
        },
        async {
            match flight_handle {
                Some(h) => drain_task("Flight server", h, deadline).await,
                None => None,
            }
        },
    );
    if let Some(err) = http_err {
        first_error.get_or_insert(err);
    }
    if let Some(err) = flight_err {
        first_error.get_or_insert(err);
    }

    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PendingSignal;

    impl ShutdownSignal for PendingSignal {
        async fn recv(&mut self) {
            std::future::pending::<()>().await;
        }
    }

    impl ShutdownSignal for tokio::sync::mpsc::UnboundedReceiver<()> {
        async fn recv(&mut self) {
            if tokio::sync::mpsc::UnboundedReceiver::recv(self)
                .await
                .is_none()
            {
                std::future::pending::<()>().await;
            }
        }
    }

    fn one_shot_signal() -> tokio::sync::mpsc::UnboundedReceiver<()> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(()).unwrap();
        rx
    }

    fn parse(args: &[&str]) -> Result<Option<CliConfig>, String> {
        parse_args(args.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn parses_static_and_dns_flags() {
        assert_eq!(parse(&["--help"]), Ok(None));
        assert!(parse(&[]).is_err());

        let cfg = parse(&[
            "--web.listen-address=127.0.0.1:19090",
            "--flight.listen-address=none",
            "--ingester.endpoints=http://10.0.0.1:9095,http://10.0.0.2:9095",
            "--shard.by-labels=job,instance",
            "--shard.buckets=2",
            "--shard.sub-shard=job=kube-state-metrics:8,instance=10.0.0.1:8080:4",
            "--replica-labels=replica,prometheus_replica",
            "--shutdown.delay-secs=0",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cfg.web_listen, "127.0.0.1:19090");
        assert_eq!(cfg.flight_listen, None);
        assert_eq!(
            cfg.endpoints,
            vec!["http://10.0.0.1:9095", "http://10.0.0.2:9095"]
        );
        assert_eq!(cfg.shard_by_labels, vec!["job", "instance"]);
        assert_eq!(cfg.shard_buckets, 2);
        assert_eq!(
            cfg.sub_shards,
            vec![
                ("job".to_owned(), "kube-state-metrics".to_owned(), 8),
                ("instance".to_owned(), "10.0.0.1:8080".to_owned(), 4),
            ]
        );
        assert_eq!(cfg.replica_labels, vec!["replica", "prometheus_replica"]);
        assert_eq!(cfg.shutdown_delay_secs, 0);

        let dns_cfg = parse(&[
            "--ingester.dns-name",
            "prom-ingester:9095",
            "--ingester.dns-poll-interval-secs=5",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(dns_cfg.dns_name.as_deref(), Some("prom-ingester:9095"));
        assert_eq!(dns_cfg.dns_poll_secs, 5);
        assert_eq!(dns_cfg.shard_buckets, 1);
        assert_eq!(dns_cfg.shutdown_delay_secs, DEFAULT_SHUTDOWN_DELAY_SECS);
        assert!(dns_cfg.sub_shards.is_empty());

        assert!(
            parse(&[
                "--ingester.endpoints=http://a:9095",
                "--ingester.dns-name=a:9095",
            ])
            .is_err()
        );
        assert!(
            parse(&[
                "--ingester.endpoints=http://a:9095",
                "--shard.by-labels=job",
                "--shard.sub-shard=badformat",
            ])
            .is_err()
        );
        assert!(
            parse(&[
                "--ingester.endpoints=http://a:9095",
                "--shard.by-labels=job",
                "--shard.sub-shard=job=ksm:0",
            ])
            .is_err()
        );
        assert!(
            parse(&[
                "--ingester.endpoints=http://a:9095",
                "--shard.sub-shard=job=ksm:8",
            ])
            .is_err()
        );
        assert!(parse(&["--ingester.endpoints=http://a:9095", "--shard.buckets=4",]).is_err());
        assert!(parse(&["--ingester.endpoints=127.0.0.1:9095"]).is_err());
        assert!(parse(&["--ingester.endpoints=https://127.0.0.1:9095"]).is_err());
        assert!(parse(&["--ingester.endpoints=not a url"]).is_err());
        for bad in ["", "-1", "5s"] {
            assert!(
                parse(&[
                    "--ingester.endpoints=http://a:9095",
                    &format!("--shutdown.delay-secs={bad}"),
                ])
                .is_err(),
                "--shutdown.delay-secs={bad} should be rejected"
            );
        }
        assert!(parse(&["--ingester.endpoints=http://127.0.0.1:9095,127.0.0.1:9096"]).is_err());
    }

    #[tokio::test]
    async fn run_returns_error_when_flight_port_is_in_use() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = occupied.local_addr().unwrap();
        let cli = CliConfig {
            web_listen: "127.0.0.1:0".to_owned(),
            flight_listen: Some(addr.to_string()),
            endpoints: vec!["http://127.0.0.1:19999".to_owned()],
            ..CliConfig::default()
        };
        let err = run(cli).await.unwrap_err();
        assert!(
            err.contains("binding Flight"),
            "expected Flight bind error, got: {err}"
        );
    }

    #[tokio::test]
    async fn serve_servers_aborts_idle_otap_stream_after_grace_period() {
        let discovery = Arc::new(StaticDiscovery::new(vec![Peer::from_endpoint(
            "http://127.0.0.1:19999",
        )]));
        let router = Arc::new(Router::new(discovery));
        let http_state = Arc::new(HttpState::new(Arc::clone(&router), Rw2Config::default()));
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let flight_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let flight_addr = flight_listener.local_addr().unwrap();
        let flight_svc =
            otap_flight_service(router, OtapConfig::default(), DEFAULT_TENANT_ID).into_server();

        let (shutdown_tx, shutdown_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let server_task = tokio::spawn(serve_servers(
            http_listener,
            http_state,
            Some((flight_listener, flight_svc)),
            shutdown_rx,
            Duration::ZERO,
            Duration::from_millis(150),
        ));

        let ch = tonic::transport::Endpoint::from_shared(format!("http://{flight_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = arrow_flight::flight_service_client::FlightServiceClient::new(ch);
        // Keep an open, idle bidirectional `do_put` stream alive across shutdown.
        let _open_stream = client
            .do_put(futures_util::stream::pending::<arrow_flight::FlightData>())
            .await
            .unwrap();

        let _ = shutdown_tx.send(());
        let res = tokio::time::timeout(Duration::from_secs(3), server_task)
            .await
            .expect("shutdown hung with an idle OTAP stream open")
            .unwrap();
        assert_eq!(res, Ok(()));
    }
    fn test_http_state() -> Arc<HttpState> {
        let discovery = Arc::new(StaticDiscovery::new(vec![Peer::from_endpoint(
            "http://127.0.0.1:19999",
        )]));
        Arc::new(HttpState::new(
            Arc::new(Router::new(discovery)),
            Rw2Config::default(),
        ))
    }

    /// Sends one request on a new connection and returns the response status code.
    async fn http_status(addr: std::net::SocketAddr, request_line: &'static str) -> u16 {
        use std::io::{Read, Write};

        // Blocking I/O avoids a dev-dependency on tokio's `io-util` feature.
        tokio::task::spawn_blocking(move || {
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let request = format!(
                "{request_line} HTTP/1.1\r\nHost: router\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
            );
            conn.write_all(request.as_bytes()).unwrap();
            let mut response = String::new();
            conn.read_to_string(&mut response).unwrap();
            response
                .split(' ')
                .nth(1)
                .and_then(|code| code.parse().ok())
                .unwrap_or_else(|| panic!("no status code in {response:?}"))
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn serve_servers_keeps_serving_until_shutdown_delay_ends() {
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let flight_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let flight_addr = flight_listener.local_addr().unwrap();
        let router = Arc::new(Router::new(Arc::new(StaticDiscovery::new(vec![
            Peer::from_endpoint("http://127.0.0.1:19999"),
        ]))));
        let http_state = Arc::new(HttpState::new(Arc::clone(&router), Rw2Config::default()));
        let flight_svc =
            otap_flight_service(router, OtapConfig::default(), DEFAULT_TENANT_ID).into_server();

        let (shutdown_tx, shutdown_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let server_task = tokio::spawn(serve_servers(
            http_listener,
            http_state,
            Some((flight_listener, flight_svc)),
            shutdown_rx,
            Duration::from_secs(3600),
            Duration::from_secs(1),
        ));
        assert_eq!(http_status(http_addr, "GET /-/ready").await, 200);

        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while http_status(http_addr, "GET /-/ready").await != 503 {}
        })
        .await
        .expect("/-/ready did not turn 503 after the shutdown signal");

        // 415 means the write handler looked at the request: it has no Content-Type.
        assert_eq!(http_status(http_addr, "POST /api/v1/write").await, 415);
        // A new Flight connection can still open a stream.
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{flight_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = arrow_flight::flight_service_client::FlightServiceClient::new(channel);
        let stream = client
            .do_put(futures_util::stream::pending::<arrow_flight::FlightData>())
            .await
            .unwrap();
        drop((stream, client));
        assert!(!server_task.is_finished());

        shutdown_tx.send(()).unwrap();
        let res = tokio::time::timeout(Duration::from_secs(10), server_task)
            .await
            .expect("servers kept running after the shutdown delay was skipped")
            .unwrap();
        assert_eq!(res, Ok(()));
        for addr in [http_addr, flight_addr] {
            assert!(tokio::net::TcpStream::connect(addr).await.is_err());
        }
    }

    #[tokio::test]
    async fn shutdown_delay_elapses() {
        const DELAY: Duration = Duration::from_millis(100);

        let mut http: Option<ServerHandle<String>> = Some(tokio::spawn(std::future::pending()));
        let mut flight: Option<ServerHandle<String>> = None;
        let start = std::time::Instant::now();
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            wait_until_stop(
                &test_http_state(),
                &mut http,
                &mut flight,
                one_shot_signal(),
                DELAY,
            ),
        )
        .await
        .expect("the shutdown delay did not end");
        assert_eq!(err, None);
        assert!(start.elapsed() >= DELAY);
    }

    #[tokio::test]
    async fn queued_second_signal_ends_delay_immediately() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(()).unwrap();
        tx.send(()).unwrap();

        let mut http: Option<ServerHandle<String>> = Some(tokio::spawn(std::future::pending()));
        let mut flight: Option<ServerHandle<String>> = None;
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            wait_until_stop(
                &test_http_state(),
                &mut http,
                &mut flight,
                rx,
                Duration::from_secs(3600),
            ),
        )
        .await
        .expect("queued second signal did not end the shutdown delay");
        assert_eq!(err, None);
    }

    /// Runs [`wait_until_stop`] with an HTTP server that never exits, a Flight server that fails,
    /// and a one hour delay.
    async fn wait_until_stop_with_failing_flight(shutdown: impl ShutdownSignal) -> Option<String> {
        let state = test_http_state();
        let mut http: Option<ServerHandle<String>> = Some(tokio::spawn(std::future::pending()));
        let mut flight = Some(tokio::spawn(async { Err::<(), _>("accept failed") }));
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            wait_until_stop(
                &state,
                &mut http,
                &mut flight,
                shutdown,
                Duration::from_secs(3600),
            ),
        )
        .await
        .expect("a server error did not end the wait");
        assert!(http.is_some());
        assert!(flight.is_none());
        err
    }

    #[tokio::test]
    async fn server_error_skips_shutdown_delay() {
        let err = wait_until_stop_with_failing_flight(PendingSignal).await;
        assert_eq!(err.as_deref(), Some("Flight server error: accept failed"));
    }

    #[tokio::test]
    async fn server_error_ends_shutdown_delay_early() {
        // Ready on the first poll, before the spawned Flight task has run.
        let err = wait_until_stop_with_failing_flight(one_shot_signal()).await;
        assert_eq!(err.as_deref(), Some("Flight server error: accept failed"));
    }

    /// A server that fails makes `/-/ready` return 503 for the grace period of the other one.
    #[tokio::test]
    async fn server_error_marks_the_router_as_stopping() {
        let state = test_http_state();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = http_router(Arc::clone(&state));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        assert_eq!(http_status(addr, "GET /-/ready").await, 200);

        let mut http: Option<ServerHandle<String>> = Some(tokio::spawn(std::future::pending()));
        let mut flight = Some(tokio::spawn(async { Err::<(), _>("accept failed") }));
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            wait_until_stop(
                &state,
                &mut http,
                &mut flight,
                PendingSignal,
                Duration::from_secs(3600),
            ),
        )
        .await
        .expect("a failed server did not stop the router");
        assert_eq!(err.as_deref(), Some("Flight server error: accept failed"));
        assert_eq!(http_status(addr, "GET /-/ready").await, 503);
        server.abort();
    }
}
