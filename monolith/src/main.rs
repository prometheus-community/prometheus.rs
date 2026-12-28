//! `prometheus-monolith`: the single-node Prometheus binary.
//!
//! Exit codes follow Go's `cmd/prometheus`: 1 when the command line does not
//! parse, 2 for a repeated flag, an invalid flag value or an invalid
//! configuration, and 1 for a failure after that.

use std::future::Future;
use std::io;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use prometheus_monolith::api::{self, AppState};
use prometheus_monolith::fake::FakeSource;
use prometheus_monolith::flags::{self, FlagError, Flags, Parsed, USAGE};
use prometheus_monolith::web::{self, Readiness};
use prometheus_scrape_manager::config;
use tokio::runtime::Runtime;

/// How long requests in progress may take to finish on shutdown. Go does not wait
/// for them. The value is below the 30s that Kubernetes waits before it kills a pod.
const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(15);

fn main() -> ExitCode {
    let args: Result<Vec<_>, _> = std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|arg| format!("{arg:?} is not valid UTF-8"))
        })
        .collect();
    let args = match args {
        Ok(args) => args,
        Err(e) => {
            eprintln!("Error parsing command line arguments: {e}");
            print!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    let flags = match Flags::parse(args) {
        Ok(Parsed::Run(flags)) => flags,
        Ok(Parsed::Help) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Ok(Parsed::Version) => {
            println!("{}", flags::version());
            return ExitCode::SUCCESS;
        }
        Err(FlagError::Syntax(e)) => {
            eprintln!("Error parsing command line arguments: {e}");
            return ExitCode::FAILURE;
        }
        Err(FlagError::Repeated(e)) => {
            eprintln!("Error parsing command line arguments: {e}");
            print!("{USAGE}");
            return ExitCode::from(2);
        }
        Err(FlagError::Invalid(e)) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    for flag in &flags.ignored {
        eprintln!("warning: {flag} is accepted for compatibility and ignored");
    }
    if let Err(e) = check_config(&flags.config_file) {
        let path = std::path::absolute(&flags.config_file);
        let path = path.as_deref().unwrap_or(Path::new(&flags.config_file));
        eprintln!("error: loading config {}: {e}", path.display());
        return ExitCode::from(2);
    }

    let runtime = match Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("error: starting the Tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match run_to_end(runtime, run(&flags)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Wait for `server`, but not for queries that are still computing after it.
fn run_to_end<T>(runtime: Runtime, server: impl Future<Output = T>) -> T {
    let result = runtime.block_on(server);
    // Dropping the runtime would wait for them.
    runtime.shutdown_background();
    result
}

/// Validate the configuration and the `scrape_config_files` it names. Nothing
/// uses the configuration after startup yet.
fn check_config(path: &str) -> Result<(), String> {
    let agent_mode = false;
    // Always on since Prometheus 3.
    let expand_external_labels = true;
    config::load_file(path, agent_mode, expand_external_labels)?.get_scrape_configs()?;
    Ok(())
}

async fn run(flags: &Flags) -> io::Result<()> {
    let shutdown = shutdown_signal()?;
    let mut listeners = Vec::with_capacity(flags.listen_addresses.len());
    for address in &flags.listen_addresses {
        let listener = web::listen(address)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("listening on {address}: {e}")))?;
        eprintln!(
            "Listening on http://{}{}",
            listener.local_addr()?,
            flags.route_prefix
        );
        listeners.push(listener);
    }

    let readiness = Arc::new(Readiness::default());
    let state = Arc::new(AppState::new(Arc::new(FakeSource::default())));
    let app = web::router(
        api::router(state),
        &flags.route_prefix,
        Arc::clone(&readiness),
    );
    web::serve(listeners, app, &readiness, shutdown, SHUTDOWN_GRACE_PERIOD).await
}

/// Completes on SIGINT or SIGTERM, and logs SIGHUP, which would otherwise end the
/// process. The handlers are installed before this returns, so no signal is lost
/// while the server starts.
#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    Ok(async move {
        let name = loop {
            tokio::select! {
                _ = interrupt.recv() => break "SIGINT",
                _ = terminate.recv() => break "SIGTERM",
                _ = hangup.recv() => {
                    eprintln!("warning: ignoring SIGHUP: configuration reload is not supported yet");
                }
            }
        };
        eprintln!("Received {name}, exiting gracefully...");
    })
}

/// Completes on Ctrl-C.
#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use super::*;

    #[test]
    fn exit_does_not_wait_for_a_query_that_is_still_computing() {
        let finished = Arc::new(AtomicBool::new(false));
        let (release, released) = mpsc::channel::<()>();
        let (started, has_started) = tokio::sync::oneshot::channel();
        run_to_end(Runtime::new().unwrap(), async {
            let finished = Arc::clone(&finished);
            tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = released.recv_timeout(Duration::from_secs(10));
                finished.store(true, Ordering::SeqCst);
            });
            has_started.await.unwrap();
        });
        assert!(!finished.load(Ordering::SeqCst));
        drop(release);
    }
}
