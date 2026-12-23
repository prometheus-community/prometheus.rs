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

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use prometheus_ingester::http::{self, AppState};
use prometheus_ingester::{Ingester, IngesterConfig, run_ingester_cut};

const DEFAULT_LISTEN_ADDRESS: &str = "0.0.0.0:9090";
const DEFAULT_DATA_DIR: &str = "data/";
/// How long shutdown waits for in-flight requests before the last cut. Leaves room for the cut
/// within Kubernetes' default 30s termination grace period.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(20);

const USAGE: &str = "\
usage: prom-ingester [flags]

Accepts Prometheus Remote Write 2.0 on POST /api/v1/write and cuts the
samples into local .vortex parts under --storage.path.

flags:
  --web.listen-address=<host:port>      address to listen on (default 0.0.0.0:9090)
  --storage.path=<dir>                  directory for local parts (default data/)
  --ingester.part-interval=<duration>   how often samples are cut into a part (default 10s)
  --ingester.max-local-bytes=<bytes>    reject writes with 429 once parts take this much (default 10GiB)
  --ingester.max-memory-bytes=<bytes>   memory for samples and series of all tenants (default 1GiB);
                                        one tenant gets up to half of it for samples and
                                        a quarter for series
  --ingester.default-tenant=<id>        tenant of writes without X-Scope-OrgID (default anonymous)
  --ingester.replica-label=<name>       HA replica label to drop, so that the samples of all
                                        replicas of a series are deduplicated; repeatable
  -h, --help                            show this help

Durations take a ms, s, m, or h suffix. Byte sizes take an optional KiB,
MiB, or GiB suffix.
";

fn main() -> ExitCode {
    let flags = match Flags::parse(std::env::args().skip(1)) {
        Ok(Some(flags)) => flags,
        Ok(None) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprint!("error: {e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let config = match flags.config() {
        Ok(config) => config,
        Err(e) => {
            eprint!("error: {e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    if let Err(e) = config.validate() {
        eprint!("error: {e}\n\n{USAGE}");
        return ExitCode::from(2);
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

#[derive(Debug, Clone, PartialEq)]
struct Flags {
    listen_address: String,
    data_dir: String,
    part_interval: Duration,
    max_local_bytes: u64,
    max_memory_bytes: usize,
    default_tenant_id: String,
    replica_labels: Vec<String>,
}

impl Default for Flags {
    fn default() -> Self {
        let config = IngesterConfig::new(DEFAULT_DATA_DIR);
        Self {
            listen_address: DEFAULT_LISTEN_ADDRESS.to_owned(),
            data_dir: DEFAULT_DATA_DIR.to_owned(),
            part_interval: config.part_interval,
            max_local_bytes: config.max_local_bytes,
            max_memory_bytes: config.limits.max_total_bytes,
            default_tenant_id: config.default_tenant_id,
            replica_labels: Vec::new(),
        }
    }
}

impl Flags {
    /// Parses `--name=value` and `--name value` flags, or returns `None` when help was asked for.
    fn parse(args: impl Iterator<Item = String>) -> Result<Option<Self>, String> {
        let mut flags = Self::default();
        let mut args = args;
        while let Some(arg) = args.next() {
            if arg == "-h" || arg == "--help" {
                return Ok(None);
            }
            let (name, value) = match arg.split_once('=') {
                Some((name, value)) => (name.to_owned(), value.to_owned()),
                None => {
                    let value = args.next().ok_or_else(|| format!("{arg} needs a value"))?;
                    (arg, value)
                }
            };
            let invalid = |e: String| format!("invalid value {value:?} for {name}: {e}");
            match name.as_str() {
                "--web.listen-address" => flags.listen_address = value,
                "--storage.path" => flags.data_dir = value,
                "--ingester.part-interval" => {
                    flags.part_interval = parse_duration(&value).map_err(invalid)?;
                }
                "--ingester.max-local-bytes" => {
                    flags.max_local_bytes = parse_bytes(&value).map_err(invalid)?;
                }
                "--ingester.max-memory-bytes" => {
                    let bytes = parse_bytes(&value).map_err(invalid)?;
                    flags.max_memory_bytes =
                        usize::try_from(bytes).map_err(|_| invalid("too large".to_owned()))?;
                }
                "--ingester.default-tenant" => flags.default_tenant_id = value,
                "--ingester.replica-label" => flags.replica_labels.push(value),
                _ => return Err(format!("unknown flag {name:?}")),
            }
        }
        Ok(Some(flags))
    }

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
        config.limits.max_total_bytes = self.max_memory_bytes;
        // Keep the default split, so that a single tenant can use most of the memory.
        config.limits.per_tenant.max_sample_bytes = self.max_memory_bytes / 2;
        config.limits.per_tenant.max_series_bytes = self.max_memory_bytes / 4;
        config.default_tenant_id.clone_from(&self.default_tenant_id);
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

    fn parse(args: &[&str]) -> Result<Option<Flags>, String> {
        Flags::parse(args.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn flags() {
        assert_eq!(parse(&[]), Ok(Some(Flags::default())));
        let flags = parse(&[
            "--web.listen-address=127.0.0.1:9095",
            "--storage.path",
            "/var/lib/ingester",
            "--ingester.part-interval=500ms",
            "--ingester.max-local-bytes=2GiB",
            "--ingester.max-memory-bytes=256MiB",
            "--ingester.default-tenant=team-a",
            "--ingester.replica-label=replica",
            "--ingester.replica-label",
            "__replica__",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            flags,
            Flags {
                listen_address: "127.0.0.1:9095".to_owned(),
                data_dir: "/var/lib/ingester".to_owned(),
                part_interval: Duration::from_millis(500),
                max_local_bytes: 2 << 30,
                max_memory_bytes: 256 << 20,
                default_tenant_id: "team-a".to_owned(),
                replica_labels: vec!["replica".to_owned(), "__replica__".to_owned()],
            }
        );
        let config = flags.config().unwrap();
        assert_eq!(config.limits.max_total_bytes, 256 << 20);
        assert_eq!(config.limits.per_tenant.max_sample_bytes, 128 << 20);
        assert_eq!(config.limits.per_tenant.max_series_bytes, 64 << 20);
        config.validate().unwrap();
        assert_eq!(
            config.rw2.ingest().replica_labels(),
            ["__replica__", "replica"]
        );
        assert_eq!(config.default_tenant_id, "team-a");

        assert_eq!(parse(&["--help"]), Ok(None));
        // `job` is a hot label, so it cannot also be dropped.
        let job = parse(&["--ingester.replica-label=job"]).unwrap().unwrap();
        assert!(job.config().is_err());
        assert!(parse(&["--web.listen-address"]).is_err());
        assert!(parse(&["--storage.tsdb.path=x"]).is_err());
        assert!(parse(&["--ingester.part-interval=10"]).is_err());
        assert!(parse(&["--ingester.max-local-bytes=1TB"]).is_err());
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
