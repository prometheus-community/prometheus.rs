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

//! `prom-ingester`: accepts Remote Write 2.0 and Arrow Flight `IngestAPI` batches and cuts their
//! samples into local `.vortex` parts.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser, ValueEnum};
use prometheus_ingester::flight;
use prometheus_ingester::http::{self, AppState};
use prometheus_ingester::{Ingester, IngesterConfig, run_ingester_cut};
use prometheus_vortex::CompressionPreset;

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
    match runtime.block_on(serve(&flags, config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(flags: &Flags, config: IngesterConfig) -> Result<(), Box<dyn std::error::Error>> {
    let drain_timeout = flags.drain_timeout;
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

    let state = Arc::new(AppState::new(Arc::clone(&ingester)));
    // Bind both listeners before accepting writes, so that a taken port fails startup.
    let listener = tokio::net::TcpListener::bind(&flags.listen_address).await?;
    eprintln!(
        "accepting Remote Write 2.0 on http://{}/api/v1/write",
        listener.local_addr()?
    );
    let flight_listener = match flags.flight_address() {
        Some(address) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            eprintln!(
                "accepting Arrow Flight IngestAPI batches on http://{} ({} bytes per batch)",
                listener.local_addr()?,
                ingester.config().flight_batch_bytes()
            );
            Some(listener)
        }
        None => None,
    };

    let (stop_cutting, cutting_stopped) = tokio::sync::oneshot::channel::<()>();
    let cutter = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = cutting_stopped.await;
    }));

    state.set_ready(true);
    let server_state = Arc::clone(&state);
    let (draining, drain_started) = tokio::sync::oneshot::channel::<()>();
    let (stop_serving, serving_stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        eprintln!("shutting down");
        // Reject new writes, then let in-flight ones finish before the last cut.
        server_state.set_ready(false);
        let _ = draining.send(());
        let _ = stop_serving.send(true);
    });
    let stopped = |mut stopped: tokio::sync::watch::Receiver<bool>| async move {
        // An error means the sender is gone, which happens only after it sent.
        let _ = stopped.wait_for(|stopped| *stopped).await;
    };
    let http_server = axum::serve(listener, http::router(Arc::clone(&state)))
        .with_graceful_shutdown(stopped(serving_stopped.clone()));
    let flight_server = async {
        match flight_listener {
            Some(listener) => flight::serve(
                listener,
                state,
                flags.flight_max_concurrent_streams,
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

/// Accepts Prometheus Remote Write 2.0 on POST /api/v1/write, and chunk_hot_variant_v1 batches
/// from prom-router over Arrow Flight do_put on --flight.listen-address, and cuts the samples into
/// local .vortex parts under --storage.path. Both share the request memory.
///
/// On SIGTERM it stops accepting writes, waits up to --web.drain-timeout for in-flight ones, and
/// cuts all samples in memory into parts before it exits. Writes still in flight after that fail
/// with 503 instead of committing samples that the last cut would miss. Give it a termination grace period
/// (Kubernetes' terminationGracePeriodSeconds) of at least the drain timeout plus the time to write
/// all of memory to disk, plus 2s for retries; samples still in memory when it is killed are lost.
// The defaults must match `IngesterConfig::new`, which the `defaults` test checks.
#[derive(Debug, Clone, PartialEq, Parser)]
#[command(
    name = "prom-ingester",
    version,
    after_help = "Durations take a ms, s, m, or h suffix. Byte sizes take an optional KiB, MiB, \
                  or GiB suffix."
)]
struct Flags {
    /// Address to listen on for HTTP: Remote Write 2.0 and health checks.
    #[arg(
        long = "web.listen-address",
        value_name = "host:port",
        default_value = "0.0.0.0:9090"
    )]
    listen_address: String,
    /// Address to listen on for Arrow Flight IngestAPI batches from prom-router, or "none" to
    /// accept none.
    #[arg(
        long = "flight.listen-address",
        value_name = "host:port",
        default_value = "0.0.0.0:9095"
    )]
    flight_listen_address: String,
    /// Most IPC payload bytes of one Arrow Flight batch. prom-router splits larger ones. Each
    /// stream reserves this much request memory before it reads a frame, so a larger value lets
    /// fewer streams read at once. Capped at half of one tenant's request memory.
    #[arg(
        long = "flight.max-batch-bytes",
        value_name = "bytes",
        default_value = "4MiB",
        value_parser = parse_memory_bytes
    )]
    flight_max_batch_bytes: usize,
    /// Most Arrow Flight streams open at once on one connection. Streams beyond what request
    /// memory admits wait for it and fail with RESOURCE_EXHAUSTED after a second.
    #[arg(
        long = "flight.max-concurrent-streams",
        value_name = "n",
        default_value = "64",
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    flight_max_concurrent_streams: u32,
    /// On shutdown, longest wait for in-flight writes before the last cut, which starts as soon as
    /// they finish. Keep the termination grace period longer than this plus the last cut.
    #[arg(
        long = "web.drain-timeout",
        value_name = "duration",
        default_value = "10s",
        value_parser = parse_duration
    )]
    drain_timeout: Duration,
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
    /// Reject a tenant's writes with 503, and fail /-/ready, once its samples have waited this
    /// long to be cut into a part. This bounds what a crash loses. Defaults to three part
    /// intervals.
    #[arg(
        long = "ingester.max-unflushed-age",
        value_name = "duration",
        value_parser = parse_duration
    )]
    max_unflushed_age: Option<Duration>,
    /// Reject writes with 429 once local parts take this much.
    #[arg(
        long = "ingester.max-local-bytes",
        value_name = "bytes",
        default_value = "10GiB",
        value_parser = parse_bytes
    )]
    max_local_bytes: u64,
    /// Memory of the ingester. A quarter goes to requests being read and decoded, 32 bytes per
    /// table sample (128MiB) to each part being written, and the rest to samples and series, of
    /// which one tenant gets up to half for samples and a quarter for series. Once three quarters
    /// of that are used, tenants above an equal share are rejected with 429 first.
    #[arg(
        long = "ingester.max-memory-bytes",
        value_name = "bytes",
        default_value = "1GiB",
        value_parser = parse_memory_bytes
    )]
    max_memory_bytes: usize,
    /// Percent of the table memory that one tenant's samples may use.
    #[arg(
        long = "ingester.tenant-samples-percent",
        value_name = "percent",
        default_value = "50",
        value_parser = clap::value_parser!(u8).range(1..=100)
    )]
    tenant_samples_percent: u8,
    /// Percent of the table memory that one tenant's series may use, at most 1GiB.
    #[arg(
        long = "ingester.tenant-series-percent",
        value_name = "percent",
        default_value = "25",
        value_parser = clap::value_parser!(u8).range(1..=100)
    )]
    tenant_series_percent: u8,
    /// Evict series that got no samples for this long, so that their memory can be reused.
    #[arg(
        long = "ingester.series-idle-timeout",
        value_name = "duration",
        default_value = "15m",
        value_parser = parse_duration
    )]
    series_idle_timeout: Duration,
    /// Compression of parts: compact (Pco and Zstd) or default (Vortex's adaptive compressor).
    #[arg(
        long = "ingester.compression",
        value_name = "preset",
        value_enum,
        default_value_t = Compression::Compact
    )]
    compression: Compression,
    /// Most tenants. Writes of further tenants are rejected with 429.
    #[arg(
        long = "ingester.max-tenants",
        value_name = "n",
        default_value = "1000"
    )]
    max_tenants: usize,
    /// Tenant of writes without X-Prom-Tenant.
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
    /// Most parts written at a time, each of a different tenant, so that one tenant's large or
    /// slow part does not hold up the others. Each takes the memory for writing a part.
    #[arg(
        long = "ingester.max-concurrent-cuts",
        value_name = "n",
        default_value = "2"
    )]
    max_concurrent_cuts: usize,
}

impl Flags {
    /// Returns the Arrow Flight listen address, or `None` if Flight is off.
    fn flight_address(&self) -> Option<&str> {
        let address = self.flight_listen_address.trim();
        (!address.is_empty() && !address.eq_ignore_ascii_case("none")).then_some(address)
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
        config.preset = match self.compression {
            Compression::Compact => CompressionPreset::Compact,
            Compression::Default => CompressionPreset::Default,
        };
        config.default_tenant_id.clone_from(&self.default_tenant_id);
        if let Some(threads) = self.cut_threads {
            config.cut_threads = threads;
        }
        config.flight_max_batch_bytes = self.flight_max_batch_bytes;
        Ok(config)
    }
}

/// Values of `--ingester.compression`, see [`CompressionPreset`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Compression {
    /// Pco for numbers and Zstd for strings.
    Compact,
    /// Vortex's adaptive compressor.
    Default,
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
        assert_eq!(flags.drain_timeout, Duration::from_secs(10));
        assert_eq!(flags.flight_address(), Some("0.0.0.0:9095"));
        assert_eq!(flags.flight_max_concurrent_streams, 64);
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
        config.validate().unwrap();
    }

    #[test]
    fn flags() {
        let flags = parse(&[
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
        ])
        .unwrap();
        assert_eq!(
            flags,
            Flags {
                listen_address: "127.0.0.1:9095".to_owned(),
                drain_timeout: Duration::from_secs(45),
                flight_listen_address: "127.0.0.1:19095".to_owned(),
                flight_max_batch_bytes: 1 << 20,
                flight_max_concurrent_streams: 8,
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
                compression: Compression::Default,
            }
        );
        let config = flags.config().unwrap();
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
        config.validate().unwrap();
        assert_eq!(
            config.rw2.ingest().replica_labels(),
            ["__replica__", "replica"]
        );
        assert_eq!(config.default_tenant_id, "team-a");
        assert_eq!(config.cut_threads, 3);
        assert_eq!(config.flight_batch_bytes(), 1 << 20);

        let off = parse(&["--flight.listen-address=none"]).unwrap();
        assert_eq!(off.flight_address(), None);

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
                &["--ingester.tenant-samples-percent=0"],
                ErrorKind::ValueValidation,
            ),
            (
                &["--ingester.tenant-series-percent=101"],
                ErrorKind::ValueValidation,
            ),
            (&["--ingester.compression=zstd"], ErrorKind::InvalidValue),
            (
                &["--ingester.max-local-bytes=1TB"],
                ErrorKind::ValueValidation,
            ),
            (&["--ingester.cut-threads=x"], ErrorKind::ValueValidation),
            (
                &["--flight.max-concurrent-streams=0"],
                ErrorKind::ValueValidation,
            ),
            (
                &["--flight.max-batch-bytes=1MB"],
                ErrorKind::ValueValidation,
            ),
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
