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

//! `prom-ingester`: accepts Remote Write 2.0 and cuts samples into local `.vortex` parts.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use prometheus_ingester::http::{self, AppState};
use prometheus_ingester::{Ingester, IngesterConfig, run_ingester_cut};

/// How long shutdown waits for in-flight requests before the last cut. Leaves room for the cut
/// within Kubernetes' default 30s termination grace period.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(20);

fn main() -> ExitCode {
    // Exits with status 2 on invalid flags, and 0 after `--help` or `--version`.
    let flags = Flags::parse();
    let config = match flags.config() {
        Ok(config) => config,
        Err(e) => Flags::command().error(ErrorKind::ValueValidation, e).exit(),
    };
    if let Err(e) = config.validate() {
        Flags::command().error(ErrorKind::ValueValidation, e).exit();
    }

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("error: starting the Tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve(&flags.listen_address, config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(
    listen_address: &str,
    config: IngesterConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    eprintln!(
        "memory: {} bytes for samples and series, {} for requests, {} for building parts",
        config.limits.max_total_bytes,
        config.max_request_bytes,
        config.build_bytes()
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

    let state = Arc::new(AppState::new(Arc::clone(&ingester)));
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    eprintln!(
        "accepting Remote Write 2.0 on http://{}/api/v1/write",
        listener.local_addr()?
    );

    let (stop_cutting, cutting_stopped) = tokio::sync::oneshot::channel::<()>();
    let cutter = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = cutting_stopped.await;
    }));

    state.set_ready(true);
    let server_state = Arc::clone(&state);
    let (draining, drain_started) = tokio::sync::oneshot::channel::<()>();
    let server = axum::serve(listener, http::router(state)).with_graceful_shutdown(async move {
        shutdown_signal().await;
        eprintln!("shutting down");
        // Reject new writes, then let in-flight ones finish before the last cut.
        server_state.set_ready(false);
        let _ = draining.send(());
    });
    // A client that never finishes its request must not hold off the last cut until the process is
    // killed, which would lose every sample committed since the previous cut.
    let drain_deadline = async {
        if drain_started.await.is_ok() {
            tokio::time::sleep(DRAIN_TIMEOUT).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let result = tokio::select! {
        result = async { server.await } => result,
        () = drain_deadline => {
            eprintln!(
                "in-flight requests did not finish within {DRAIN_TIMEOUT:?}, cutting without them"
            );
            Ok(())
        }
    };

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

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Accepts Prometheus Remote Write 2.0 on POST /api/v1/write and cuts the samples into local
/// .vortex parts under --storage.path.
// The defaults must match `IngesterConfig::new`, which the `defaults` test checks.
#[derive(Debug, Clone, PartialEq, Parser)]
#[command(
    name = "prom-ingester",
    version,
    after_help = "Durations take a ms, s, m, or h suffix. Byte sizes take an optional KiB, MiB, \
                  or GiB suffix."
)]
struct Flags {
    /// Address to listen on.
    #[arg(
        long = "web.listen-address",
        value_name = "host:port",
        default_value = "0.0.0.0:9090"
    )]
    listen_address: String,
    /// Directory for local parts.
    #[arg(long = "storage.path", value_name = "dir", default_value = "data/")]
    data_dir: PathBuf,
    /// How often samples are cut into a part.
    #[arg(
        long = "ingester.part-interval",
        value_name = "duration",
        default_value = "10s",
        value_parser = parse_duration
    )]
    part_interval: Duration,
    /// Reject writes with 429 once local parts take this much.
    #[arg(
        long = "ingester.max-local-bytes",
        value_name = "bytes",
        default_value = "10GiB",
        value_parser = parse_bytes
    )]
    max_local_bytes: u64,
    /// Memory of the ingester. A quarter goes to requests being read and decoded, 32 bytes per
    /// table sample (128MiB) to building a part, and the rest to samples and series, of which one
    /// tenant gets up to half for samples and a quarter for series.
    #[arg(
        long = "ingester.max-memory-bytes",
        value_name = "bytes",
        default_value = "1GiB",
        value_parser = parse_memory_bytes
    )]
    max_memory_bytes: usize,
    /// Tenant of writes without X-Scope-OrgID.
    #[arg(
        long = "ingester.default-tenant",
        value_name = "id",
        default_value = "anonymous"
    )]
    default_tenant_id: String,
    /// HA replica label to drop, so that the samples of all replicas of a series are
    /// deduplicated. Repeatable.
    #[arg(long = "ingester.replica-label", value_name = "name")]
    replica_labels: Vec<String>,
    /// Threads that compress and write parts, apart from those serving HTTP. Defaults to a
    /// quarter of the cores, at least one.
    #[arg(long = "ingester.cut-threads", value_name = "n")]
    cut_threads: Option<usize>,
}

impl Flags {
    fn config(&self) -> Result<IngesterConfig, String> {
        let mut config = IngesterConfig::new(&self.data_dir);
        let ingest = config
            .rw2
            .ingest()
            .clone()
            .with_replica_labels(self.replica_labels.iter().cloned())
            .map_err(|e| format!("--ingester.replica-label: {e}"))?;
        config.rw2 = config.rw2.clone().with_ingest(ingest);
        config.part_interval = self.part_interval;
        config.max_local_bytes = self.max_local_bytes;
        config.set_memory_bytes(self.max_memory_bytes);
        config.default_tenant_id.clone_from(&self.default_tenant_id);
        if let Some(threads) = self.cut_threads {
            config.cut_threads = threads;
        }
        Ok(config)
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
    use super::*;

    fn parse(args: &[&str]) -> Result<Flags, clap::Error> {
        Flags::try_parse_from(std::iter::once("prom-ingester").chain(args.iter().copied()))
    }

    #[test]
    fn command() {
        Flags::command().debug_assert();
    }

    #[test]
    fn defaults() {
        let flags = parse(&[]).unwrap();
        let config = flags.config().unwrap();
        let want = IngesterConfig::new("data/");
        assert_eq!(flags.listen_address, "0.0.0.0:9090");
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
        assert!(config.rw2.ingest().replica_labels().is_empty());
        config.validate().unwrap();
    }

    #[test]
    fn flags() {
        let flags = parse(&[
            "--web.listen-address=127.0.0.1:9095",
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
        ])
        .unwrap();
        assert_eq!(
            flags,
            Flags {
                listen_address: "127.0.0.1:9095".to_owned(),
                data_dir: PathBuf::from("/var/lib/ingester"),
                part_interval: Duration::from_millis(500),
                max_local_bytes: 2 << 30,
                max_memory_bytes: 512 << 20,
                default_tenant_id: "team-a".to_owned(),
                replica_labels: vec!["replica".to_owned(), "__replica__".to_owned()],
                cut_threads: Some(3),
            }
        );
        let config = flags.config().unwrap();
        // A quarter for requests, 128 MiB for building a part, and the rest for tables.
        assert_eq!(config.memory_bytes(), 512 << 20);
        assert_eq!(config.max_request_bytes, 128 << 20);
        assert_eq!(config.limits.max_total_bytes, 256 << 20);
        assert_eq!(config.limits.per_tenant.max_sample_bytes, 128 << 20);
        assert_eq!(config.limits.per_tenant.max_series_bytes, 64 << 20);
        config.validate().unwrap();
        assert_eq!(
            config.rw2.ingest().replica_labels(),
            ["__replica__", "replica"]
        );
        assert_eq!(config.default_tenant_id, "team-a");
        assert_eq!(config.cut_threads, 3);

        // `job` is a hot label, so it cannot also be dropped.
        let job = parse(&["--ingester.replica-label=job"]).unwrap();
        assert!(job.config().is_err());
    }

    #[test]
    fn invalid_flags() {
        for (args, kind) in [
            (&["--help"][..], ErrorKind::DisplayHelp),
            (&["-h"], ErrorKind::DisplayHelp),
            (&["--version"], ErrorKind::DisplayVersion),
            (&["--web.listen-address"], ErrorKind::InvalidValue),
            (&["--storage.tsdb.path=x"], ErrorKind::UnknownArgument),
            (&["--ingester.part-interval=10"], ErrorKind::ValueValidation),
            (
                &["--ingester.max-local-bytes=1TB"],
                ErrorKind::ValueValidation,
            ),
            (&["--ingester.cut-threads=x"], ErrorKind::ValueValidation),
            (&["data/"], ErrorKind::UnknownArgument),
            (
                &["--storage.path=a", "--storage.path=b"],
                ErrorKind::ArgumentConflict,
            ),
        ] {
            assert_eq!(parse(args).unwrap_err().kind(), kind, "{args:?}");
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
}
