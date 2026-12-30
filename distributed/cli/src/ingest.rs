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

//! `ingest` subcommand: accepts Remote Write 2.0 and Arrow Flight `IngestAPI` batches and cuts
//! their samples into local `.vortex` parts.

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use prometheus_ingester::flight;
use prometheus_ingester::http::{self, AppState};
use prometheus_ingester::{
    DEFAULT_FLIGHT_MAX_BATCH_BYTES, DEFAULT_MAX_CONCURRENT_CUTS, DEFAULT_MAX_LOCAL_BYTES,
    DEFAULT_MAX_TENANTS, DEFAULT_MEMORY_BYTES, DEFAULT_PART_INTERVAL, DEFAULT_TENANT_ID, Ingester,
    IngesterConfig, run_ingester_cut,
};
use prometheus_vortex::CompressionPreset;

const DEFAULT_WEB_LISTEN: &str = "0.0.0.0:9090";
const DEFAULT_FLIGHT_LISTEN: &str = "0.0.0.0:9095";
const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_DATA_DIR: &str = "data/";
const DEFAULT_TENANT_SAMPLES_PERCENT: u8 = 50;
const DEFAULT_TENANT_SERIES_PERCENT: u8 = 25;
const DEFAULT_SERIES_IDLE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

const USAGE: &str = "\
usage: prometheus-distributed ingest [flags]

WAL-less ingester for Distributed Prometheus.rs. Accepts Prometheus Remote Write 2.0 on
POST /api/v1/write, and chunk_hot_variant_v1 batches from the router over Arrow Flight do_put
on --flight.listen-address, and cuts the samples into local .vortex parts under --storage.path.
Both share the request memory.

On SIGTERM it stops accepting writes, waits up to --web.drain-timeout for in-flight ones, and
cuts all samples in memory into parts before it exits. Writes still in flight after that fail
with 503 instead of committing samples that the last cut would miss. Give it a termination
grace period (Kubernetes' terminationGracePeriodSeconds) of at least the drain timeout plus the
time to write all of memory to disk, plus 2s for retries; samples still in memory when it is
killed are lost.

flags:
  --web.listen-address=<host:port>          HTTP address for Remote Write 2.0 and health checks
                                            (default 0.0.0.0:9090)
  --flight.listen-address=<host:port>       Arrow Flight address for IngestAPI batches from the
                                            router, or \"none\" to disable (default 0.0.0.0:9095)
  --flight.max-batch-bytes=<bytes>          Most IPC payload bytes of one Arrow Flight batch; the
                                            router splits larger ones. Each stream reserves twice
                                            this plus 128KiB of request memory per frame, and it
                                            is capped at half of one tenant's request memory
                                            less 64KiB (default 4MiB)
  --flight.max-concurrent-streams=<n>       Most Arrow Flight streams open at once on one
                                            connection (default 64)
  --web.drain-timeout=<duration>            On shutdown, longest wait for in-flight writes before
                                            the last cut (default 10s)
  --storage.path=<dir>                      Directory for local parts (default data/)
  --ingester.part-interval=<duration>       How often samples are cut into a part (default 10s)
  --ingester.max-unflushed-age=<duration>   Reject a tenant's writes with 503, and fail /-/ready,
                                            once its samples waited this long to be cut
                                            (default three part intervals)
  --ingester.max-local-bytes=<bytes>        Reject writes with 429 once local parts take this
                                            much (default 10GiB)
  --ingester.max-memory-bytes=<bytes>       Memory of the ingester: a quarter for requests, 128MiB
                                            per part being written, the rest for samples and
                                            series (default 1GiB)
  --ingester.tenant-samples-percent=<n>     Percent of table memory one tenant's samples may use,
                                            1 to 100 (default 50)
  --ingester.tenant-series-percent=<n>      Percent of table memory one tenant's series may use,
                                            1 to 100, at most 1GiB (default 25)
  --ingester.series-idle-timeout=<duration> Evict series that got no samples for this long
                                            (default 15m)
  --ingester.compression=<preset>           compact (Pco and Zstd) or default (Vortex's adaptive
                                            compressor) (default compact)
  --ingester.max-tenants=<n>                Most tenants; writes of further tenants get 429
                                            (default 1000)
  --ingester.default-tenant=<id>            Tenant of writes without X-Scope-OrgID, and of Flight
                                            streams that name none (default anonymous). The
                                            router always names one, anonymous if its writes
                                            have no x-scope-orgid, so this applies only to
                                            writes straight to the ingester
  --ingester.replica-label=<l1,l2,...>      HA replica labels to drop so that replicas
                                            deduplicate; repeatable
  --ingester.cut-threads=<n>                Threads that compress and write parts (default a
                                            quarter of the cores, at least one)
  --ingester.max-concurrent-cuts=<n>        Most parts written at a time, each of a different
                                            tenant (default 2)
  -h, --help                                Show this help

Durations take a ms, s, m, or h suffix. Byte sizes take an optional KiB, MiB, or GiB suffix.
";

// The defaults must match `IngesterConfig::new`, which the `defaults` test checks.
#[derive(Debug, Clone, PartialEq)]
struct CliConfig {
    web_listen: String,
    flight_listen: Option<String>,
    flight_max_batch_bytes: usize,
    flight_max_concurrent_streams: u32,
    drain_timeout: Duration,
    data_dir: PathBuf,
    part_interval: Duration,
    max_unflushed_age: Option<Duration>,
    max_local_bytes: u64,
    max_memory_bytes: usize,
    tenant_samples_percent: u8,
    tenant_series_percent: u8,
    series_idle_timeout: Duration,
    compression: CompressionPreset,
    max_tenants: usize,
    default_tenant_id: String,
    replica_labels: Vec<String>,
    cut_threads: Option<usize>,
    max_concurrent_cuts: usize,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            web_listen: DEFAULT_WEB_LISTEN.to_owned(),
            flight_listen: Some(DEFAULT_FLIGHT_LISTEN.to_owned()),
            flight_max_batch_bytes: DEFAULT_FLIGHT_MAX_BATCH_BYTES,
            flight_max_concurrent_streams: flight::DEFAULT_MAX_CONCURRENT_STREAMS,
            drain_timeout: DEFAULT_DRAIN_TIMEOUT,
            data_dir: PathBuf::from(DEFAULT_DATA_DIR),
            part_interval: DEFAULT_PART_INTERVAL,
            max_unflushed_age: None,
            max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
            max_memory_bytes: DEFAULT_MEMORY_BYTES,
            tenant_samples_percent: DEFAULT_TENANT_SAMPLES_PERCENT,
            tenant_series_percent: DEFAULT_TENANT_SERIES_PERCENT,
            series_idle_timeout: DEFAULT_SERIES_IDLE_TIMEOUT,
            compression: CompressionPreset::default(),
            max_tenants: DEFAULT_MAX_TENANTS,
            default_tenant_id: DEFAULT_TENANT_ID.to_owned(),
            replica_labels: Vec::new(),
            cut_threads: None,
            max_concurrent_cuts: DEFAULT_MAX_CONCURRENT_CUTS,
        }
    }
}

pub(crate) fn run_cli(
    args: impl Iterator<Item = String>,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> ExitCode {
    let (cli, config) = match parse_args(args) {
        Ok(Some(parsed)) => parsed,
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

    // Register the signal handlers before anything else, so that a signal during startup ends the
    // ingester cleanly once it serves instead of killing it.
    match runtime.block_on(async { serve(&cli, config, shutdown_signal()).await }) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(stderr, "error: {err}");
            ExitCode::FAILURE
        }
    }
}

impl CliConfig {
    fn ingester_config(&self) -> Result<IngesterConfig, String> {
        let mut config = IngesterConfig::new(&self.data_dir);
        let ingest = config
            .rw2
            .ingest()
            .clone()
            .with_replica_labels(self.replica_labels.iter().cloned())
            .map_err(|e| format!("invalid --ingester.replica-label: {e}"))?;
        config.rw2 = config.rw2.clone().with_ingest(ingest);
        config.part_interval = self.part_interval;
        config.max_unflushed_age = self.max_unflushed_age;
        config.max_local_bytes = self.max_local_bytes;
        config.limits.max_tenants = self.max_tenants;
        // Before splitting memory, which depends on it.
        config.max_concurrent_cuts = self.max_concurrent_cuts;
        config.set_memory_bytes(self.max_memory_bytes);
        config.set_tenant_shares(
            self.tenant_samples_percent.into(),
            self.tenant_series_percent.into(),
        );
        config.limits.per_tenant.series_idle_timeout = self.series_idle_timeout;
        config.preset = self.compression;
        config.default_tenant_id.clone_from(&self.default_tenant_id);
        if let Some(threads) = self.cut_threads {
            config.cut_threads = threads;
        }
        config.flight_max_batch_bytes = self.flight_max_batch_bytes;
        Ok(config)
    }
}

fn split_csv(val: &str) -> Vec<String> {
    val.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Parses `val` of `flag` with `parse`, naming both in the error.
fn parse_flag<T>(
    flag: &str,
    val: &str,
    parse: impl FnOnce(&str) -> Result<T, String>,
) -> Result<T, String> {
    parse(val).map_err(|e| format!("invalid {flag} {val:?}: {e}"))
}

fn parse_count(val: &str) -> Result<usize, String> {
    val.parse()
        .map_err(|_| "expected a whole number".to_owned())
}

fn parse_streams(val: &str) -> Result<u32, String> {
    match val.parse() {
        Ok(streams @ 1..) => Ok(streams),
        _ => Err("expected a whole number of at least 1".to_owned()),
    }
}

fn parse_percent(val: &str) -> Result<u8, String> {
    match val.parse() {
        Ok(percent @ 1..=100) => Ok(percent),
        _ => Err("expected a whole number from 1 to 100".to_owned()),
    }
}

fn parse_compression(val: &str) -> Result<CompressionPreset, String> {
    match val {
        "compact" => Ok(CompressionPreset::Compact),
        "default" => Ok(CompressionPreset::Default),
        _ => Err("expected compact or default".to_owned()),
    }
}

/// Parses the flags after `ingest`, or returns `None` for `--help`.
///
/// Also returns the [`IngesterConfig`] they make, so that flags that parse but make an invalid
/// config fail the same way as flags that do not parse.
fn parse_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<(CliConfig, IngesterConfig)>, String> {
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
            "--flight.max-batch-bytes" => {
                cfg.flight_max_batch_bytes = parse_flag(&flag, &val, parse_memory_bytes)?;
            }
            "--flight.max-concurrent-streams" => {
                cfg.flight_max_concurrent_streams = parse_flag(&flag, &val, parse_streams)?;
            }
            "--web.drain-timeout" => cfg.drain_timeout = parse_flag(&flag, &val, parse_duration)?,
            "--storage.path" => cfg.data_dir = PathBuf::from(val),
            "--ingester.part-interval" => {
                cfg.part_interval = parse_flag(&flag, &val, parse_duration)?;
            }
            "--ingester.max-unflushed-age" => {
                cfg.max_unflushed_age = Some(parse_flag(&flag, &val, parse_duration)?);
            }
            "--ingester.max-local-bytes" => {
                cfg.max_local_bytes = parse_flag(&flag, &val, parse_bytes)?;
            }
            "--ingester.max-memory-bytes" => {
                cfg.max_memory_bytes = parse_flag(&flag, &val, parse_memory_bytes)?;
            }
            "--ingester.tenant-samples-percent" => {
                cfg.tenant_samples_percent = parse_flag(&flag, &val, parse_percent)?;
            }
            "--ingester.tenant-series-percent" => {
                cfg.tenant_series_percent = parse_flag(&flag, &val, parse_percent)?;
            }
            "--ingester.series-idle-timeout" => {
                cfg.series_idle_timeout = parse_flag(&flag, &val, parse_duration)?;
            }
            "--ingester.compression" => {
                cfg.compression = parse_flag(&flag, &val, parse_compression)?;
            }
            "--ingester.max-tenants" => cfg.max_tenants = parse_flag(&flag, &val, parse_count)?,
            "--ingester.default-tenant" => cfg.default_tenant_id = val,
            "--ingester.replica-label" => cfg.replica_labels.extend(split_csv(&val)),
            "--ingester.cut-threads" => {
                cfg.cut_threads = Some(parse_flag(&flag, &val, parse_count)?);
            }
            "--ingester.max-concurrent-cuts" => {
                cfg.max_concurrent_cuts = parse_flag(&flag, &val, parse_count)?;
            }
            other => return Err(format!("unknown argument {other:?}")),
        }
    }

    let config = cfg.ingester_config()?;
    config.validate().map_err(|e| e.to_string())?;
    Ok(Some((cfg, config)))
}

/// Opens the ingester, binds `--web.listen-address`, and serves until `shutdown` completes, see
/// [`serve_listener`].
async fn serve(
    cli: &CliConfig,
    config: IngesterConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    eprintln!(
        "memory: {} bytes for samples and series, {} for requests, {} for writing parts",
        config.limits.max_total_bytes,
        config.max_request_bytes,
        config.cut_bytes()
    );
    let ingester = Arc::new(Ingester::open(config)?);
    let recovered = ingester.list_parts()?;
    if !recovered.is_empty() {
        eprintln!(
            "found {} local parts ({} bytes) from a previous run",
            recovered.len(),
            ingester.local_bytes()
        );
    }
    // Bind both listeners before accepting writes, so that a taken port fails startup.
    let listener = tokio::net::TcpListener::bind(&cli.web_listen)
        .await
        .map_err(|e| format!("binding --web.listen-address {}: {e}", cli.web_listen))?;
    let flight = match &cli.flight_listen {
        Some(address) => {
            let listener = tokio::net::TcpListener::bind(address)
                .await
                .map_err(|e| format!("binding --flight.listen-address {address}: {e}"))?;
            Some((listener, cli.flight_max_concurrent_streams))
        }
        None => None,
    };
    let state = Arc::new(AppState::new(Arc::clone(&ingester)));
    serve_listener(
        listener,
        flight,
        state,
        ingester,
        cli.drain_timeout,
        shutdown,
    )
    .await
}

/// Serves Remote Write 2.0 for `ingester` on `listener`, and Arrow Flight on the listener of
/// `flight` with its most concurrent streams per connection, if any, with the handlers' `state`,
/// and cuts parts until `shutdown` completes. Then it marks the ingester as stopping, waits up to
/// `drain_timeout` for in-flight writes, and cuts all samples in memory into parts.
async fn serve_listener(
    listener: tokio::net::TcpListener,
    flight: Option<(tokio::net::TcpListener, u32)>,
    state: Arc<AppState>,
    ingester: Arc<Ingester>,
    drain_timeout: Duration,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    eprintln!(
        "accepting Remote Write 2.0 on http://{}/api/v1/write",
        listener.local_addr()?
    );
    if let Some((listener, _)) = &flight {
        eprintln!(
            "accepting Arrow Flight IngestAPI batches on http://{} ({} bytes per batch)",
            listener.local_addr()?,
            ingester.config().flight_batch_bytes()
        );
    }

    let (stop_cutting, cutting_stopped) = tokio::sync::oneshot::channel::<()>();
    let cutter = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = cutting_stopped.await;
    }));

    state.set_ready(true);
    let server_state = Arc::clone(&state);
    let (draining, drain_started) = tokio::sync::oneshot::channel::<()>();
    let (stop_serving, serving_stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        shutdown.await;
        eprintln!("shutting down");
        // Reject new writes, then let in-flight ones finish before the last cut.
        server_state.set_stopping();
        let _ = draining.send(());
        let _ = stop_serving.send(true);
    });
    let stopped = |mut stopped: tokio::sync::watch::Receiver<bool>| async move {
        // An error means the sender is gone, which happens only after it sent.
        let _ = stopped.wait_for(|stopped| *stopped).await;
    };
    // TODO(saswatamcode): #101 Add an HTTP/1 `header_read_timeout` and a connection limit, as
    // for `route`, so that connections that never finish their headers are bounded like bodies
    // are by `body_timeout` and `RequestBudget`.
    let http_server = axum::serve(listener, http::router(Arc::clone(&state)))
        .with_graceful_shutdown(stopped(serving_stopped.clone()));
    let flight_server = async {
        match flight {
            Some((listener, max_concurrent_streams)) => flight::serve(
                listener,
                state,
                max_concurrent_streams,
                stopped(serving_stopped),
            )
            .await
            .map_err(|e| std::io::Error::other(format!("Arrow Flight server: {e}"))),
            None => Ok(()),
        }
    };
    // Either server failing stops the other, so that the ingester never keeps running with only
    // one of its write paths.
    let server = async {
        tokio::try_join!(
            async {
                http_server
                    .await
                    .map_err(|e| std::io::Error::other(format!("HTTP server: {e}")))
            },
            flight_server,
        )
        .map(|_| ())
    };
    // The last cut starts as soon as in-flight requests finish, which ends `server`. A client that
    // never finishes its request must not hold it off until the process is killed, which would
    // lose every sample committed since the previous cut. The cut loop closes the ingester before
    // the last cut, so such a request then fails with 503 instead of committing.
    let drain_deadline = async {
        if drain_started.await.is_ok() {
            tokio::time::sleep(drain_timeout).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let result = tokio::select! {
        result = server => result,
        () = drain_deadline => {
            eprintln!(
                "in-flight requests did not finish within {drain_timeout:?}, cutting without them"
            );
            Ok(())
        }
    };
    eprintln!(
        "cutting {} bytes of samples and series into local parts before exit",
        ingester.memory_bytes()
    );

    let _ = stop_cutting.send(());
    // Losing samples is worse than a server error, so report the cut first.
    if let Err(e) = cutter.await? {
        return Err(format!(
            "cutting the last part failed, samples committed since the previous cut are lost: {e}"
        )
        .into());
    }
    result?;
    Ok(())
}

/// Registers handlers for `SIGTERM` and `SIGINT` (Ctrl-C) at once, and returns a future that
/// completes on either. A handler that cannot be registered is reported on stderr, and that
/// signal then ends the process without the last cut.
#[cfg(unix)]
fn shutdown_signal() -> impl Future<Output = ()> + Send + 'static {
    use tokio::signal::unix::{Signal, SignalKind, signal};
    let register = |kind: SignalKind, name: &str| match signal(kind) {
        Ok(signal) => Some(signal),
        Err(err) => {
            eprintln!("error: installing the {name} handler: {err}");
            None
        }
    };
    let terminate = register(SignalKind::terminate(), "SIGTERM");
    let interrupt = register(SignalKind::interrupt(), "SIGINT");
    let received = |signal: Option<Signal>| async move {
        match signal {
            Some(mut signal) => {
                signal.recv().await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    async move {
        tokio::select! {
            () = received(terminate) => {}
            () = received(interrupt) => {}
        }
    }
}

/// Returns a future that completes on Ctrl-C.
#[cfg(not(unix))]
fn shutdown_signal() -> impl Future<Output = ()> + Send + 'static {
    async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            eprintln!("error: installing the Ctrl-C handler: {err}");
            std::future::pending::<()>().await;
        }
    }
}

fn parse_duration(value: &str) -> Result<Duration, String> {
    let (number, unit) = split_number(value);
    let number: u64 = number
        .parse()
        .map_err(|_| "expected a whole number".to_owned())?;
    let millis_per_unit = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        _ => return Err("expected a ms, s, m, or h suffix".to_owned()),
    };
    number
        .checked_mul(millis_per_unit)
        .map(Duration::from_millis)
        .ok_or_else(|| "too large".to_owned())
}

fn parse_bytes(value: &str) -> Result<u64, String> {
    let (number, unit) = split_number(value);
    let number: u64 = number
        .parse()
        .map_err(|_| "expected a whole number".to_owned())?;
    let shift = match unit {
        "" | "B" => 0,
        "KiB" => 10,
        "MiB" => 20,
        "GiB" => 30,
        _ => return Err("expected no suffix or a KiB, MiB, or GiB suffix".to_owned()),
    };
    number
        .checked_mul(1 << shift)
        .ok_or_else(|| "too large".to_owned())
}

fn parse_memory_bytes(value: &str) -> Result<usize, String> {
    usize::try_from(parse_bytes(value)?).map_err(|_| "too large".to_owned())
}

/// Splits `value` into its leading digits and the rest.
fn split_number(value: &str) -> (&str, &str) {
    let end = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    value.split_at(end)
}

#[cfg(test)]
mod tests {
    use prometheus_ingester::http::Readiness;

    use super::*;

    fn parse(args: &[&str]) -> Result<Option<CliConfig>, String> {
        parse_args(args.iter().map(|s| (*s).to_owned())).map(|parsed| parsed.map(|(cli, _)| cli))
    }

    fn config(args: &[&str]) -> IngesterConfig {
        parse_args(args.iter().map(|s| (*s).to_owned()))
            .unwrap()
            .unwrap()
            .1
    }

    #[test]
    fn defaults() {
        assert_eq!(parse(&[]), Ok(Some(CliConfig::default())));
        let config = config(&[]);
        let want = IngesterConfig::new(DEFAULT_DATA_DIR);
        assert_eq!(config.flight_max_batch_bytes, want.flight_max_batch_bytes);
        assert_eq!(config.flight_batch_bytes(), want.flight_batch_bytes());
        assert_eq!(config.data_dir, want.data_dir);
        assert_eq!(config.part_interval, want.part_interval);
        assert_eq!(config.max_local_bytes, want.max_local_bytes);
        assert_eq!(config.memory_bytes(), want.memory_bytes());
        assert_eq!(config.max_request_bytes, want.max_request_bytes);
        assert_eq!(config.limits.max_total_bytes, want.limits.max_total_bytes);
        assert_eq!(
            config.limits.per_tenant.max_sample_bytes,
            want.limits.per_tenant.max_sample_bytes
        );
        assert_eq!(
            config.limits.per_tenant.max_series_bytes,
            want.limits.per_tenant.max_series_bytes
        );
        assert_eq!(config.default_tenant_id, want.default_tenant_id);
        assert_eq!(config.cut_threads, want.cut_threads);
        assert_eq!(config.max_concurrent_cuts, want.max_concurrent_cuts);
        assert_eq!(config.limits.max_tenants, want.limits.max_tenants);
        assert_eq!(config.unflushed_age_limit(), want.unflushed_age_limit());
        assert_eq!(
            config.limits.per_tenant.series_idle_timeout,
            want.limits.per_tenant.series_idle_timeout
        );
        assert_eq!(config.preset, want.preset);
        assert!(config.rw2.ingest().replica_labels().is_empty());
    }

    #[test]
    fn parses_flags() {
        assert_eq!(parse(&["--help"]), Ok(None));
        assert_eq!(parse(&["-h"]), Ok(None));

        let args = [
            "--web.listen-address=127.0.0.1:9095",
            "--web.drain-timeout=45s",
            "--flight.listen-address=127.0.0.1:19095",
            "--flight.max-batch-bytes=1MiB",
            "--flight.max-concurrent-streams=8",
            "--storage.path",
            "/var/lib/ingester",
            "--ingester.part-interval=500ms",
            "--ingester.max-local-bytes=2GiB",
            "--ingester.max-memory-bytes=512MiB",
            "--ingester.default-tenant=team-a",
            "--ingester.replica-label=replica",
            "--ingester.replica-label",
            "__replica__",
            "--ingester.cut-threads=3",
            "--ingester.max-concurrent-cuts=1",
            "--ingester.max-tenants=5",
            "--ingester.max-unflushed-age=1m",
            "--ingester.tenant-samples-percent=40",
            "--ingester.tenant-series-percent=20",
            "--ingester.series-idle-timeout=30m",
            "--ingester.compression=default",
        ];
        assert_eq!(
            parse(&args),
            Ok(Some(CliConfig {
                web_listen: "127.0.0.1:9095".to_owned(),
                flight_listen: Some("127.0.0.1:19095".to_owned()),
                flight_max_batch_bytes: 1 << 20,
                flight_max_concurrent_streams: 8,
                drain_timeout: Duration::from_secs(45),
                data_dir: PathBuf::from("/var/lib/ingester"),
                part_interval: Duration::from_millis(500),
                max_local_bytes: 2 << 30,
                max_memory_bytes: 512 << 20,
                default_tenant_id: "team-a".to_owned(),
                replica_labels: vec!["replica".to_owned(), "__replica__".to_owned()],
                cut_threads: Some(3),
                max_concurrent_cuts: 1,
                max_tenants: 5,
                max_unflushed_age: Some(Duration::from_secs(60)),
                tenant_samples_percent: 40,
                tenant_series_percent: 20,
                series_idle_timeout: Duration::from_secs(30 * 60),
                compression: CompressionPreset::Default,
            }))
        );
        let config = config(&args);
        assert_eq!(config.max_concurrent_cuts, 1);
        assert_eq!(config.limits.max_tenants, 5);
        assert_eq!(config.unflushed_age_limit(), Duration::from_secs(60));
        // A quarter for requests, 128 MiB for writing one part at a time, and the rest for tables.
        assert_eq!(config.memory_bytes(), 512 << 20);
        assert_eq!(config.max_request_bytes, 128 << 20);
        assert_eq!(config.limits.max_total_bytes, 256 << 20);
        assert_eq!(
            config.limits.per_tenant.max_sample_bytes,
            (256 << 20) * 2 / 5
        );
        assert_eq!(config.limits.per_tenant.max_series_bytes, (256 << 20) / 5);
        assert_eq!(
            config.limits.per_tenant.series_idle_timeout,
            Duration::from_secs(30 * 60)
        );
        assert_eq!(config.preset, CompressionPreset::Default);
        assert_eq!(
            config.rw2.ingest().replica_labels(),
            ["__replica__", "replica"]
        );
        assert_eq!(config.default_tenant_id, "team-a");
        assert_eq!(config.cut_threads, 3);
        assert_eq!(config.flight_batch_bytes(), 1 << 20);

        for off in ["none", "NONE", ""] {
            let flag = format!("--flight.listen-address={off}");
            assert_eq!(parse(&[&flag]).unwrap().unwrap().flight_listen, None);
        }

        // Comma-separated replica labels add up with repeated flags, as in `route`.
        assert_eq!(
            parse(&["--ingester.replica-label=a,b", "--ingester.replica-label=c"])
                .unwrap()
                .unwrap()
                .replica_labels,
            ["a", "b", "c"]
        );
    }

    #[test]
    fn rejects_invalid_flags() {
        for (args, want) in [
            (&["--web.listen-address"][..], "requires a value"),
            (&["--storage.tsdb.path=x"], "unknown argument"),
            (&["data/"], "requires a value"),
            (&["data/", "x"], "unknown argument"),
            (&["--version"], "requires a value"),
            (&["--ingester.part-interval=10"], "--ingester.part-interval"),
            (&["--ingester.tenant-samples-percent=0"], "from 1 to 100"),
            (&["--ingester.tenant-series-percent=101"], "from 1 to 100"),
            (&["--ingester.compression=zstd"], "compact or default"),
            (&["--ingester.max-local-bytes=1TB"], "KiB, MiB, or GiB"),
            (&["--ingester.cut-threads=x"], "--ingester.cut-threads"),
            (&["--flight.max-concurrent-streams=0"], "at least 1"),
            (&["--flight.max-batch-bytes=1MB"], "KiB, MiB, or GiB"),
            // `job` is a hot label, so it cannot also be dropped.
            (
                &["--ingester.replica-label=job"],
                "--ingester.replica-label",
            ),
            // Flags that parse but make a config the ingester cannot run with.
            (&["--ingester.part-interval=0s"], "part_interval"),
            (&["--ingester.max-memory-bytes=1MiB"], "no memory is left"),
        ] {
            let err = parse(args).unwrap_err();
            assert!(err.contains(want), "{args:?}: {err}");
        }
    }

    #[test]
    fn durations_and_bytes() {
        assert_eq!(parse_duration("10s"), Ok(Duration::from_secs(10)));
        assert_eq!(parse_duration("5m"), Ok(Duration::from_secs(300)));
        assert_eq!(parse_duration("1h"), Ok(Duration::from_secs(3600)));
        assert_eq!(parse_duration("250ms"), Ok(Duration::from_millis(250)));
        for bad in ["", "s", "1.5s", "-1s", "1d", "99999999999999999999h"] {
            assert!(parse_duration(bad).is_err(), "{bad}");
        }
        assert_eq!(parse_bytes("1024"), Ok(1024));
        assert_eq!(parse_bytes("3KiB"), Ok(3 << 10));
        assert_eq!(parse_bytes("10GiB"), Ok(10 << 30));
        for bad in ["", "GiB", "1GB", "1.5GiB", "18446744073709551615GiB"] {
            assert!(parse_bytes(bad).is_err(), "{bad}");
        }
    }

    /// A data directory for one test, removed when dropped.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "prom-ingest-cli-{name}-{}-{nanos}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A Snappy-compressed Remote Write 2.0 request of one sample of `up`, encoded by hand: the
    /// symbols `""`, `__name__`, and `up`, and one series that refers to them.
    fn rw2_body() -> Vec<u8> {
        let mut sample = vec![0x09]; // Field 1, double value.
        sample.extend_from_slice(&1.0f64.to_le_bytes());
        sample.extend_from_slice(&[0x10, 0xe8, 0x07]); // Field 2, timestamp 1000.
        let mut series = vec![0x0a, 0x02, 0x01, 0x02]; // Field 1, label refs [1, 2].
        series.push(0x12); // Field 2, the sample.
        series.push(u8::try_from(sample.len()).unwrap());
        series.extend_from_slice(&sample);
        let mut request = Vec::new();
        for symbol in ["", "__name__", "up"] {
            request.push(0x22); // Field 4, a symbol.
            request.push(u8::try_from(symbol.len()).unwrap());
            request.extend_from_slice(symbol.as_bytes());
        }
        request.push(0x2a); // Field 5, the series.
        request.push(u8::try_from(series.len()).unwrap());
        request.extend_from_slice(&series);
        // A Snappy block of one literal: its length, then a literal tag for up to 60 bytes.
        let len = u8::try_from(request.len()).unwrap();
        assert!(len <= 60);
        let mut body = vec![len, (len - 1) << 2];
        body.extend_from_slice(&request);
        body
    }

    const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";

    /// Sends the head of a request and `body`, and returns the connection.
    async fn start_request(
        addr: std::net::SocketAddr,
        head: &str,
        body: &[u8],
    ) -> tokio::net::TcpStream {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
        stream
    }

    async fn status(mut stream: tokio::net::TcpStream) -> String {
        use tokio::io::AsyncReadExt;
        let mut response = vec![0; 1024];
        let n = stream.read(&mut response).await.unwrap();
        String::from_utf8_lossy(&response[..n])
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned()
    }

    async fn get(addr: std::net::SocketAddr, path: &str) -> String {
        let head = format!("GET {path} HTTP/1.1\r\nHost: ingester\r\nConnection: close\r\n\r\n");
        status(start_request(addr, &head, &[]).await).await
    }

    /// The head of a write of `len` bytes of body.
    fn write_head(len: usize) -> String {
        format!(
            "POST /api/v1/write HTTP/1.1\r\nHost: ingester\r\nContent-Type: {RW2_CONTENT_TYPE}\r\n\
             Content-Encoding: snappy\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
        )
    }

    /// A served ingester, see [`start`].
    struct Served {
        addr: std::net::SocketAddr,
        state: Arc<AppState>,
        ingester: Arc<Ingester>,
        shutdown: tokio::sync::oneshot::Sender<()>,
        task: tokio::task::JoinHandle<Result<(), String>>,
    }

    /// Starts `serve_listener` on a local port for an ingester in `dir`, and returns once
    /// `/-/ready` succeeds.
    async fn start(dir: &TempDir, drain_timeout: Duration) -> Served {
        let ingester = Arc::new(Ingester::open(IngesterConfig::new(&dir.0)).unwrap());
        let state = Arc::new(AppState::new(Arc::clone(&ingester)));
        assert_eq!(state.readiness(), Readiness::NotReady);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn({
            let state = Arc::clone(&state);
            let ingester = Arc::clone(&ingester);
            async move {
                serve_listener(listener, None, state, ingester, drain_timeout, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .map_err(|e| e.to_string())
            }
        });
        for _ in 0..1_000 {
            if get(addr, "/-/ready").await == "HTTP/1.1 200 OK" {
                return Served {
                    addr,
                    state,
                    ingester,
                    shutdown,
                    task,
                };
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the ingester never got ready");
    }

    /// Waits until the ingester holds `bytes` of request memory, that is, has read a body.
    async fn wait_for_request_bytes(ingester: &Ingester, bytes: usize) {
        for _ in 0..1_000 {
            if ingester.request_bytes() >= bytes {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("the request never reserved its body");
    }

    #[tokio::test]
    async fn serve_fails_when_the_port_is_taken() {
        let dir = TempDir::new("taken");
        let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cli = CliConfig {
            web_listen: taken.local_addr().unwrap().to_string(),
            data_dir: dir.0.clone(),
            ..CliConfig::default()
        };
        let config = cli.ingester_config().unwrap();
        let err = serve(&cli, config, std::future::pending())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("binding --web.listen-address"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_stops_readiness_waits_for_writes_and_cuts_them() {
        let dir = TempDir::new("shutdown");
        let Served {
            addr,
            state,
            ingester,
            shutdown,
            task,
        } = start(&dir, Duration::from_secs(30)).await;
        assert_eq!(state.readiness(), Readiness::Ready);
        let body = rw2_body();
        let written = start_request(addr, &write_head(body.len()), &body).await;
        assert_eq!(status(written).await, "HTTP/1.1 204 No Content");

        // A write still in flight holds off the last cut, while `/-/ready` says it is stopping.
        let slow = start_request(addr, &write_head(body.len()), &body[..1]).await;
        wait_for_request_bytes(&ingester, 1).await;
        shutdown.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(state.readiness(), Readiness::Stopping);
        assert!(!task.is_finished(), "returned before the write finished");
        assert!(ingester.list_parts().unwrap().is_empty());

        // Once it finishes, the samples in memory are cut and the ingester stops.
        drop(slow);
        let result = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("shutdown hung after the write finished")
            .unwrap();
        assert_eq!(result, Ok(()));
        assert!(ingester.is_closed());
        let parts = ingester.list_parts().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].tenant_id, DEFAULT_TENANT_ID);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_cuts_without_writes_that_outlast_the_drain_timeout() {
        let dir = TempDir::new("drain");
        let Served {
            addr,
            ingester,
            shutdown,
            task,
            ..
        } = start(&dir, Duration::from_millis(200)).await;
        let body = rw2_body();
        let written = start_request(addr, &write_head(body.len()), &body).await;
        assert_eq!(status(written).await, "HTTP/1.1 204 No Content");

        // A client that never finishes its write does not hold off the last cut.
        let _slow = start_request(addr, &write_head(body.len()), &body[..1]).await;
        wait_for_request_bytes(&ingester, 1).await;
        shutdown.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("shutdown waited for a write past the drain timeout")
            .unwrap();
        assert_eq!(result, Ok(()));
        assert_eq!(ingester.list_parts().unwrap().len(), 1);
    }
}
