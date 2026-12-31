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
    DEFAULT_BODY_READ_TIMEOUT, DnsDiscovery, HttpState, Peer, PeerDiscovery, Router,
    RouterOtapFlightService, ShardByLabels, StaticDiscovery, http_router, otap_flight_service,
    validate_ingester_endpoint,
};
use prometheus_schema::SchemaConfig;
use tonic::transport::Server as TonicServer;

use crate::http_server;

const DEFAULT_WEB_LISTEN: &str = "0.0.0.0:9090";
/// The time a connection may stay idle. It is hyper's header read timeout, which a connection
/// also runs out of when it sends the headers of a request too slowly. Prometheus closes idle
/// connections after 5 minutes, as a server (`--web.read-timeout`) and as a client. The router
/// waits 30 seconds longer, so that such a client closes its connection first and does not send
/// a request on one that the router is closing.
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(330);
/// As long as a client has for the body of a request.
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_FLIGHT_LISTEN: &str = "0.0.0.0:9095";
const DEFAULT_DNS_POLL_SECS: u64 = 10;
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
  --web.idle-timeout-secs=<n>           Seconds a connection may stay idle. The complete headers of its next
                                        request have to arrive within them. Keep it longer than senders
                                        keep their idle connections (default 330)
  --web.body-read-timeout-secs=<n>      Seconds a client has to send a request body before the router
                                        answers 408 (default 30)
  --web.write-timeout-secs=<n>          Seconds a response may wait once the connection is full of
                                        responses that the client has not read (default 30)
  --flight.listen-address=<host:port>   OTAP Flight address, or \"none\" to disable (default 0.0.0.0:9095)
  --ingester.endpoints=<url,url,...>    Comma-separated static ingester Flight http:// URLs
  --ingester.dns-name=<host:port>       Headless DNS name polled for ingester Flight peers
  --ingester.dns-poll-interval-secs=<n> DNS refresh interval in seconds (default 10)
  --shard.by-labels=<l1,l2,...>         Label names to shard by (e.g. job,instance or __name__; default empty = series_id)
  --shard.buckets=<n>                   Default virtual buckets per shard group via series_id % n (default 1)
  --shard.sub-shard=<k=v:n,...>         Stateless sub-sharding rules for heavy groups (e.g. job=kube-state-metrics:8)
  --replica-labels=<l1,l2,...>          HA replica labels to strip before hashing series_id
  --hot-labels=<l1,l2,...>              Shredded hot labels (overrides SchemaConfig defaults)
  -h, --help                            Show this help
";

#[derive(Debug, PartialEq, Eq)]
struct CliConfig {
    web_listen: String,
    idle_timeout: Duration,
    body_read_timeout: Duration,
    write_timeout: Duration,
    flight_listen: Option<String>,
    endpoints: Vec<String>,
    dns_name: Option<String>,
    dns_poll_secs: u64,
    shard_by_labels: Vec<String>,
    shard_buckets: u32,
    sub_shards: Vec<(String, String, u32)>,
    replica_labels: Vec<String>,
    hot_labels: Option<Vec<String>>,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            web_listen: DEFAULT_WEB_LISTEN.to_owned(),
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            body_read_timeout: DEFAULT_BODY_READ_TIMEOUT,
            write_timeout: DEFAULT_WRITE_TIMEOUT,
            flight_listen: Some(DEFAULT_FLIGHT_LISTEN.to_owned()),
            endpoints: Vec::new(),
            dns_name: None,
            dns_poll_secs: DEFAULT_DNS_POLL_SECS,
            shard_by_labels: Vec::new(),
            shard_buckets: 1,
            sub_shards: Vec::new(),
            replica_labels: Vec::new(),
            hot_labels: None,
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

/// Parses a timeout in whole seconds. A `u32` is small enough to add to an `Instant`, which hyper
/// does with the idle timeout and which panics on overflow.
fn parse_timeout_secs(flag: &str, val: &str) -> Result<Duration, String> {
    let secs: u32 = val.parse().map_err(|_| format!("invalid {flag} {val:?}"))?;
    if secs == 0 {
        return Err(format!("{flag} must be > 0"));
    }
    Ok(Duration::from_secs(secs.into()))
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
            "--web.idle-timeout-secs" => {
                cfg.idle_timeout = parse_timeout_secs(&flag, &val)?;
            }
            "--web.body-read-timeout-secs" => {
                cfg.body_read_timeout = parse_timeout_secs(&flag, &val)?;
            }
            "--web.write-timeout-secs" => {
                cfg.write_timeout = parse_timeout_secs(&flag, &val)?;
            }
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
    let http_state = Arc::new(
        HttpState::new(Arc::clone(&router), rw2_config)
            .with_body_read_timeout(cli.body_read_timeout)
            .map_err(|e| e.to_string())?,
    );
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
    let res = serve_servers(
        http_listener,
        http_state,
        cli.idle_timeout,
        cli.write_timeout,
        flight_server,
        shutdown_signal(),
        DEFAULT_SHUTDOWN_GRACE_PERIOD,
    )
    .await;
    if let Some(poller) = dns_poller {
        poller.abort();
    }
    res
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                eprintln!("router failed to install SIGTERM handler: {err}");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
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

async fn serve_servers(
    http_listener: tokio::net::TcpListener,
    http_state: Arc<HttpState>,
    idle_timeout: Duration,
    write_timeout: Duration,
    flight: Option<(
        tokio::net::TcpListener,
        FlightServiceServer<RouterOtapFlightService>,
    )>,
    shutdown: impl std::future::Future<Output = ()> + Send,
    grace_period: Duration,
) -> Result<(), String> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let http_state_for_serve = Arc::clone(&http_state);
    let mut http_rx = shutdown_rx.clone();
    let mut http_handle = Some(tokio::spawn(async move {
        http_server::serve(
            http_listener,
            http_router(http_state_for_serve),
            idle_timeout,
            write_timeout,
            async move { wait_shutdown(&mut http_rx).await },
        )
        .await;
        Ok::<(), std::convert::Infallible>(())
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

    let mut first_error: Option<String> = None;
    tokio::select! {
        () = shutdown => {}
        res = async { http_handle.as_mut().expect("http task active").await } => {
            http_handle = None;
            first_error = format_join_result("HTTP server", res);
        }
        res = async {
            match flight_handle.as_mut() {
                Some(h) => h.await,
                None => std::future::pending().await,
            }
        } => {
            flight_handle = None;
            first_error = format_join_result("Flight server", res);
        }
    }

    // TODO(bwplotka): #100 Wait a configurable shutdown drain delay between marking `/-/ready`
    // unhealthy and signaling `shutdown_tx` on a shutdown signal, skipping it on a server error.
    http_state.set_stopping();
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
        assert!(parse(&["--ingester.endpoints=http://127.0.0.1:9095,127.0.0.1:9096"]).is_err());
    }

    #[test]
    fn parses_web_timeout_flags() {
        let endpoints = "--ingester.endpoints=http://a:9095";

        // The numbers that the help text and the README give.
        let cfg = parse(&[endpoints]).unwrap().unwrap();
        assert_eq!(cfg.idle_timeout, Duration::from_secs(330));
        assert_eq!(cfg.body_read_timeout, Duration::from_secs(30));
        assert_eq!(cfg.write_timeout, Duration::from_secs(30));

        // Each flag sets its own timeout only.
        let cfg = parse(&[endpoints, "--web.idle-timeout-secs=4294967295"])
            .unwrap()
            .unwrap();
        assert_eq!(cfg.idle_timeout, Duration::from_secs(u32::MAX.into()));
        assert_eq!(cfg.body_read_timeout, DEFAULT_BODY_READ_TIMEOUT);
        assert_eq!(cfg.write_timeout, DEFAULT_WRITE_TIMEOUT);

        let cfg = parse(&[endpoints, "--web.body-read-timeout-secs", "7"])
            .unwrap()
            .unwrap();
        assert_eq!(cfg.idle_timeout, DEFAULT_IDLE_TIMEOUT);
        assert_eq!(cfg.body_read_timeout, Duration::from_secs(7));
        assert_eq!(cfg.write_timeout, DEFAULT_WRITE_TIMEOUT);

        let cfg = parse(&[endpoints, "--web.write-timeout-secs=9"])
            .unwrap()
            .unwrap();
        assert_eq!(cfg.idle_timeout, DEFAULT_IDLE_TIMEOUT);
        assert_eq!(cfg.body_read_timeout, DEFAULT_BODY_READ_TIMEOUT);
        assert_eq!(cfg.write_timeout, Duration::from_secs(9));

        for flag in [
            "--web.idle-timeout-secs",
            "--web.body-read-timeout-secs",
            "--web.write-timeout-secs",
        ] {
            assert_eq!(
                parse(&[endpoints, &format!("{flag}=0")]),
                Err(format!("{flag} must be > 0"))
            );
            for bad in ["", "-1", "1.5", "5s", "4294967296"] {
                assert_eq!(
                    parse(&[endpoints, &format!("{flag}={bad}")]),
                    Err(format!("invalid {flag} {bad:?}"))
                );
            }
        }
    }

    #[test]
    fn help_gives_each_web_timeout_flag_with_its_default() {
        let cfg = CliConfig::default();
        for (flag, default) in [
            ("--web.idle-timeout-secs", cfg.idle_timeout),
            ("--web.body-read-timeout-secs", cfg.body_read_timeout),
            ("--web.write-timeout-secs", cfg.write_timeout),
        ] {
            let (_, rest) = USAGE
                .split_once(&format!("\n  {flag}=<n> "))
                .unwrap_or_else(|| panic!("{flag} is not in the help"));
            let (entry, _) = rest.split_once("\n  -").unwrap();
            assert!(
                entry.ends_with(&format!("(default {})", default.as_secs())),
                "{flag}: {entry}"
            );
        }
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

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(serve_servers(
            http_listener,
            http_state,
            DEFAULT_IDLE_TIMEOUT,
            DEFAULT_WRITE_TIMEOUT,
            Some((flight_listener, flight_svc)),
            async move {
                let _ = shutdown_rx.await;
            },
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

    /// The HTTP server gets the shutdown: it drains well inside the grace period instead of being
    /// aborted at its end.
    #[tokio::test]
    async fn serve_servers_drains_the_http_server_on_shutdown() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let discovery = Arc::new(StaticDiscovery::new(vec![Peer::from_endpoint(
            "http://127.0.0.1:19999",
        )]));
        let router = Arc::new(Router::new(discovery));
        let http_state = Arc::new(HttpState::new(router, Rw2Config::default()));
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(serve_servers(
            http_listener,
            http_state,
            DEFAULT_IDLE_TIMEOUT,
            DEFAULT_WRITE_TIMEOUT,
            None,
            async move {
                let _ = shutdown_rx.await;
            },
            Duration::from_secs(60),
        ));
        // An idle keep-alive connection, which only a graceful shutdown closes.
        let mut client = tokio::net::TcpStream::connect(http_addr).await.unwrap();
        client
            .write_all(b"GET /-/healthy HTTP/1.1\r\nhost: x\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0; 1024];
        let n = client.read(&mut buf).await.unwrap();
        assert!(buf[..n].starts_with(b"HTTP/1.1 200 OK"));

        let _ = shutdown_tx.send(());

        let res = tokio::time::timeout(Duration::from_secs(10), server_task)
            .await
            .expect("the HTTP server did not drain")
            .unwrap();
        assert_eq!(res, Ok(()));
    }
}
