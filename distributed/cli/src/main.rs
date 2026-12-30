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

//! `prometheus-distributed`: single binary dispatching horizontally scalable Prometheus roles.
//!
//! Each role lives in its own library crate under `distributed/` and is gated behind a Cargo
//! feature (`router`, `ingester`, `querier`, `compactor`) so callers can build slim single-role
//! binaries without pulling unrelated dependencies into the executable.

use std::fmt::Write as _;
use std::io::{self, Write};
use std::process::ExitCode;

#[cfg(feature = "ingester")]
mod ingest;
#[cfg(feature = "router")]
mod route;

const BIN: &str = "prometheus-distributed";
const VERSION: &str = env!("CARGO_PKG_VERSION");

struct Command {
    name: &'static str,
    feature: &'static str,
    enabled: bool,
    summary: &'static str,
    placeholder_issue: Option<u32>,
}

const COMMANDS: &[Command] = &[
    Command {
        name: "route",
        feature: "router",
        enabled: cfg!(feature = "router"),
        summary: "Stateless Rendezvous (HRW) sharding router for multi-ingester ingest",
        placeholder_issue: None,
    },
    Command {
        name: "ingest",
        feature: "ingester",
        enabled: cfg!(feature = "ingester"),
        summary: "WAL-less ingester that cuts Remote Write 2.0 samples into local .vortex parts",
        placeholder_issue: None,
    },
    // PLACEHOLDER(#24): wire `prometheus-querier` once `distributed/querier` lands.
    Command {
        name: "query",
        feature: "querier",
        enabled: cfg!(feature = "querier"),
        summary: "Stateless PromQL querier over object storage (not implemented yet, see #24)",
        placeholder_issue: Some(24),
    },
    // PLACEHOLDER(#25): wire `prometheus-compactor` once `distributed/compactor` lands.
    Command {
        name: "compact",
        feature: "compactor",
        enabled: cfg!(feature = "compactor"),
        summary: "Stateless streaming Vortex compactor (not implemented yet, see #25)",
        placeholder_issue: Some(25),
    },
];

fn main() -> ExitCode {
    // Keep handles unlocked so Tokio worker logs cannot deadlock on the main thread's lock.
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    dispatch(std::env::args().skip(1), &mut stdout, &mut stderr)
}

fn format_usage() -> String {
    let mut out = format!(
        "usage: {BIN} <command> [flags]\n\n\
         Horizontally scalable Prometheus components.\n\n\
         commands:\n"
    );
    for cmd in COMMANDS {
        let status = if cmd.enabled {
            ""
        } else {
            " [disabled at build time]"
        };
        let _ = writeln!(out, "  {:<9} {}{}", cmd.name, cmd.summary, status);
    }
    out.push_str(
        "\nflags:\n  \
         -h, --help     Show this help\n  \
         -V, --version  Show version\n",
    );
    out
}

// TODO(bwplotka): #105 Evaluate migrating CLI parsing to `clap` once `ingest`, `query`, and
// `compact` add real flags.
fn dispatch(
    mut args: impl Iterator<Item = String>,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> ExitCode {
    let Some(first) = args.next() else {
        let _ = write!(stderr, "error: missing command\n\n{}", format_usage());
        return ExitCode::from(2);
    };

    match first.as_str() {
        "-h" | "--help" => {
            let _ = write!(stdout, "{}", format_usage());
            return ExitCode::SUCCESS;
        }
        "-V" | "--version" => {
            let _ = writeln!(stdout, "{BIN} {VERSION}");
            return ExitCode::SUCCESS;
        }
        _ => {}
    }

    let Some(cmd) = COMMANDS.iter().find(|c| c.name == first) else {
        let _ = write!(
            stderr,
            "error: unknown command {first:?}\n\n{}",
            format_usage()
        );
        return ExitCode::from(2);
    };

    if !cmd.enabled {
        let _ = writeln!(
            stderr,
            "error: command {:?} is not compiled into this binary; rebuild with --features {}",
            cmd.name, cmd.feature
        );
        return ExitCode::from(2);
    }

    if let Some(issue) = cmd.placeholder_issue {
        return run_placeholder(cmd, issue, args, stdout, stderr);
    }

    #[cfg(feature = "ingester")]
    if cmd.name == "ingest" {
        return ingest::run_cli(args, stdout, stderr);
    }

    #[cfg(feature = "router")]
    if cmd.name == "route" {
        return route::run_cli(args, stdout, stderr);
    }

    unreachable!("enabled command {:?} has no handler", cmd.name)
}

fn run_placeholder(
    cmd: &Command,
    issue: u32,
    mut args: impl Iterator<Item = String>,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> ExitCode {
    if args.any(|arg| arg == "-h" || arg == "--help") {
        let _ = writeln!(
            stdout,
            "usage: {BIN} {} [flags]\n\n{}",
            cmd.name, cmd.summary
        );
        return ExitCode::SUCCESS;
    }
    let _ = writeln!(
        stderr,
        "error: command {:?} is not implemented yet (tracked in #{issue})",
        cmd.name
    );
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> (ExitCode, String, String) {
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let code = dispatch(
            args.iter().map(|s| (*s).to_owned()),
            &mut stdout,
            &mut stderr,
        );
        (
            code,
            String::from_utf8(stdout).unwrap(),
            String::from_utf8(stderr).unwrap(),
        )
    }

    #[test]
    fn handles_top_level_flags_and_errors() {
        let (code, out, err) = run(&[]);
        assert_eq!(code, ExitCode::from(2));
        assert!(out.is_empty());
        assert!(err.contains("missing command"));
        assert!(err.contains("usage: prometheus-distributed"));

        for flag in ["-h", "--help"] {
            let (code, out, err) = run(&[flag]);
            assert_eq!(code, ExitCode::SUCCESS);
            assert!(err.is_empty());
            for cmd in COMMANDS {
                assert!(out.contains(cmd.name), "missing {} in {out}", cmd.name);
            }
            if cfg!(not(feature = "router")) {
                assert!(out.contains("[disabled at build time]"));
            }
        }

        for flag in ["-V", "--version"] {
            let (code, out, err) = run(&[flag]);
            assert_eq!(code, ExitCode::SUCCESS);
            assert!(err.is_empty());
            assert_eq!(out, format!("{BIN} {VERSION}\n"));
        }

        let (code, out, err) = run(&["nope"]);
        assert_eq!(code, ExitCode::from(2));
        assert!(out.is_empty());
        assert!(err.contains("unknown command \"nope\""));
    }

    #[test]
    fn handles_placeholder_commands() {
        for (name, feature, enabled, issue) in [
            ("query", "querier", cfg!(feature = "querier"), 24),
            ("compact", "compactor", cfg!(feature = "compactor"), 25),
        ] {
            let (code, out, err) = run(&[name]);
            assert!(out.is_empty());
            if enabled {
                assert_eq!(code, ExitCode::FAILURE, "{name}");
                assert!(err.contains(&format!("#{issue}")), "{name}: {err}");

                let (help_code, help_out, help_err) = run(&[name, "--help"]);
                assert_eq!(help_code, ExitCode::SUCCESS, "{name} --help");
                assert!(help_err.is_empty());
                assert!(help_out.contains(&format!("usage: {BIN} {name}")));
            } else {
                assert_eq!(code, ExitCode::from(2), "{name}");
                assert!(
                    err.contains(&format!("--features {feature}")),
                    "{name}: {err}"
                );
            }
        }
    }

    #[test]
    fn handles_ingest_command() {
        if cfg!(feature = "ingester") {
            let (code, out, err) = run(&["ingest", "--help"]);
            assert_eq!(code, ExitCode::SUCCESS);
            assert!(err.is_empty(), "got: {err}");
            assert!(out.contains("prometheus-distributed ingest"), "got: {out}");
            assert!(out.contains("--storage.path"), "got: {out}");

            let (code, out, err) = run(&["ingest", "--nope"]);
            assert_eq!(code, ExitCode::from(2));
            assert!(out.is_empty(), "got: {out}");
            assert!(err.contains("--nope"), "got: {err}");
            assert!(err.contains("prometheus-distributed ingest"), "got: {err}");

            // Flags that parse but make an invalid config fail the same way.
            let (code, out, err) = run(&["ingest", "--ingester.replica-label=job"]);
            assert_eq!(code, ExitCode::from(2));
            assert!(out.is_empty(), "got: {out}");
            assert!(err.contains("--ingester.replica-label"), "got: {err}");

            // A config the ingester cannot run with is a usage error too, not a startup failure.
            let (code, out, err) = run(&["ingest", "--ingester.part-interval=0s"]);
            assert_eq!(code, ExitCode::from(2));
            assert!(out.is_empty(), "got: {out}");
            assert!(err.contains("part_interval"), "got: {err}");
            assert!(err.contains("prometheus-distributed ingest"), "got: {err}");
        } else {
            let (code, out, err) = run(&["ingest"]);
            assert_eq!(code, ExitCode::from(2));
            assert!(out.is_empty());
            assert!(err.contains("--features ingester"), "got: {err}");
        }
    }

    #[test]
    fn handles_route_command() {
        if cfg!(feature = "router") {
            let (code, out, err) = run(&["route", "--help"]);
            assert_eq!(code, ExitCode::SUCCESS);
            assert!(err.is_empty(), "got: {err}");
            assert!(
                out.contains("usage: prometheus-distributed route"),
                "got: {out}"
            );

            let (code, out, err) = run(&["route"]);
            assert_eq!(code, ExitCode::from(2));
            assert!(out.is_empty(), "got: {out}");
            assert!(err.contains("--ingester.endpoints"), "got: {err}");
            assert!(
                err.contains("usage: prometheus-distributed route"),
                "got: {err}"
            );
        } else {
            let (code, out, err) = run(&["route"]);
            assert_eq!(code, ExitCode::from(2));
            assert!(out.is_empty());
            assert!(err.contains("--features router"), "got: {err}");
        }
    }
}
