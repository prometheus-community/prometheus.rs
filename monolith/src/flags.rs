//! Command-line flags.
//!
//! Go Prometheus uses kingpin. This is the part of it these flags need:
//! `--flag=value` and `--flag value`, one value per flag except where Go allows
//! more, `-h`, `--help`, `--version`, and an error for anything unknown.
//! kingpin's `@file` arguments and its `--` terminator are not supported. A flag
//! is listed here only once the feature behind it exists, so a flag that does
//! nothing is never accepted silently.

use axum::http::Uri;

/// Help text for `--help` and for flag errors.
pub const USAGE: &str = "\
usage: prometheus-monolith [<flags>]

Experimental single-node Prometheus. Serves the instant query API
(/api/v1/query) over fake, generated in-memory series.

flags:
  -h, --help                        show this help
  --version                         show the version
  --config.file=<path>              Prometheus configuration file path
                                    (default prometheus.yml)
  --web.listen-address=<host:port>  address to listen on, can be repeated
                                    (default 0.0.0.0:9090)
  --web.external-url=<URL>          URL under which Prometheus is externally
                                    reachable; its path is the default route
                                    prefix
  --web.route-prefix=<path>         prefix for the internal routes of web
                                    endpoints (default: path of
                                    --web.external-url)

accepted for compatibility and ignored:
  --web.console.templates=<path>
  --web.console.libraries=<path>
";

/// Flags of features that prometheus.rs does not support. They are accepted
/// so that existing command lines keep working.
const IGNORED: [&str; 2] = ["--web.console.templates", "--web.console.libraries"];

/// The `--version` output.
#[must_use]
pub fn version() -> String {
    format!("prometheus-monolith, version {}", env!("CARGO_PKG_VERSION"))
}

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parsed {
    /// Run the server with these flags.
    Run(Flags),
    /// Print [`USAGE`] to stdout and exit with 0.
    Help,
    /// Print [`version`] to stdout and exit with 0.
    Version,
}

/// A command line that does not start the server, grouped by the exit code Go
/// uses for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlagError {
    /// An unknown flag, a flag without its value, or an unexpected argument. Go
    /// exits with 1 without the usage, because kingpin fails again while
    /// printing it.
    Syntax(String),
    /// A repeated flag, or an invalid value such as a bad external URL. Go exits
    /// with 2. For a repeated flag it also prints the usage.
    Invalid(String),
}

/// The parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Flags {
    /// `--config.file`.
    pub config_file: String,
    /// `--web.listen-address`, never empty.
    pub listen_addresses: Vec<String>,
    /// Where the web routes start: `/`, or a path like `/prometheus` without
    /// a trailing slash. From `--web.route-prefix`, else from the path of
    /// `--web.external-url`.
    pub route_prefix: String,
    /// The ignored flags that were given, for the caller to log.
    pub ignored: Vec<String>,
}

impl Flags {
    /// Parse `args`, without the program name.
    ///
    /// # Errors
    ///
    /// If the command line does not start the server. See [`FlagError`].
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Parsed, FlagError> {
        let mut config_file = None;
        let mut listen_addresses = Vec::new();
        let mut external_url = None;
        let mut route_prefix = None;
        let mut ignored = Vec::new();
        let mut help = false;
        let mut repeated_flag = None;

        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            let (name, inline) = match arg.split_once('=') {
                Some((name, value)) => (name, Some(value.to_owned())),
                None => (arg.as_str(), None),
            };
            // Go reports a syntax error anywhere on the command line before it
            // shows the help, so keep going.
            if matches!(name, "-h" | "--help") && inline.is_none() {
                help = true;
                continue;
            }
            if name == "--version" && inline.is_none() {
                return Ok(Parsed::Version);
            }
            let known = matches!(
                name,
                "--config.file"
                    | "--web.listen-address"
                    | "--web.external-url"
                    | "--web.route-prefix"
            ) || IGNORED.contains(&name);
            if !known {
                return Err(FlagError::Syntax(if name.starts_with('-') {
                    format!("unknown flag '{name}'")
                } else {
                    format!("unexpected {arg}")
                }));
            }
            // As in Go, a value that starts with `-` needs the `=` form.
            let value = inline
                .or_else(|| args.next().filter(|v| !v.starts_with('-')))
                .ok_or_else(|| FlagError::Syntax(format!("expected argument for flag '{name}'")))?;
            let repeated = match name {
                "--web.listen-address" => {
                    listen_addresses.push(value);
                    false
                }
                "--config.file" => config_file.replace(value).is_some(),
                "--web.external-url" => external_url.replace(value).is_some(),
                "--web.route-prefix" => route_prefix.replace(value).is_some(),
                _ => {
                    let repeated = ignored.iter().any(|i| i == name);
                    ignored.push(name.to_owned());
                    repeated
                }
            };
            if repeated {
                repeated_flag = Some(name.to_owned());
            }
        }
        if help {
            return Ok(Parsed::Help);
        }
        // Go checks this last, so the help, the version and syntax errors win.
        if let Some(name) = repeated_flag {
            return Err(FlagError::Invalid(format!(
                "flag '{name}' cannot be repeated"
            )));
        }

        if listen_addresses.is_empty() {
            listen_addresses.push("0.0.0.0:9090".to_owned());
        }
        for address in &listen_addresses {
            if address.starts_with("unix://") {
                return Err(FlagError::Invalid(format!(
                    "--web.listen-address {address:?}: UNIX domain sockets are not supported"
                )));
            }
            split_host_port(address).map_err(|e| {
                FlagError::Invalid(format!("--web.listen-address {address:?}: {e}"))
            })?;
        }

        let external_url = external_url.unwrap_or_default();
        let url_error =
            |e: String| FlagError::Invalid(format!("parse external URL {external_url:?}: {e}"));
        let external_path = external_url_path(&external_url).map_err(url_error)?;
        let route_prefix = match route_prefix.filter(|p| !p.is_empty()) {
            Some(prefix) => normalize_route_prefix(&prefix).map_err(FlagError::Invalid)?,
            None => normalize_route_prefix(&external_path).map_err(url_error)?,
        };

        Ok(Parsed::Run(Self {
            config_file: config_file.unwrap_or_else(|| "prometheus.yml".to_owned()),
            listen_addresses,
            route_prefix,
            ignored,
        }))
    }
}

/// Split `host:port` like Go's `net.SplitHostPort`. The host may be empty, and
/// an IPv6 host is in brackets, which are removed.
pub(crate) fn split_host_port(address: &str) -> Result<(&str, u16), String> {
    let (host, port) = address.rsplit_once(':').ok_or("missing port in address")?;
    let host = match host.strip_prefix('[') {
        Some(rest) => rest.strip_suffix(']').ok_or("missing ']' in address")?,
        None if host.contains(':') => return Err("too many colons in address".to_owned()),
        None => host,
    };
    let port = port.parse().map_err(|_| format!("invalid port {port:?}"))?;
    Ok((host, port))
}

/// Go's `"/" + strings.Trim(prefix, "/")`.
///
/// Go matches decoded request paths, and its router reads `:` and `*` as
/// wildcards. This router matches paths as they are sent and gives `{` a
/// meaning, so only characters that mean the same everywhere are allowed.
fn normalize_route_prefix(prefix: &str) -> Result<String, String> {
    let prefix = prefix.trim_matches('/');
    match prefix
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || "-._~/".contains(*c)))
    {
        Some(c) => Err(format!(
            "route prefix {prefix:?}: unsupported character {c:?}"
        )),
        None => Ok(format!("/{prefix}")),
    }
}

/// The path of `--web.external-url`, which may be empty or only a path. Nothing
/// uses the rest of the URL yet.
fn external_url_path(url: &str) -> Result<String, String> {
    if url.is_empty() {
        return Ok(String::new());
    }
    // `Uri` reads `prometheus` as a host, which would leave the path empty, and
    // `//host/x` as a path, where Go reads a host.
    let is_path = url.starts_with('/') && !url.starts_with("//");
    if !(is_path || url.starts_with("http://") || url.starts_with("https://")) {
        return Err("must start with http://, https:// or a single /".to_owned());
    }
    if url.ends_with(['"', '\'']) {
        return Err("must not end with a quote".to_owned());
    }
    let uri: Uri = url.parse().map_err(|e| format!("{e}"))?;
    let is_escape = |s: &str| s.len() >= 2 && s.bytes().take(2).all(|b| b.is_ascii_hexdigit());
    if !uri.path().split('%').skip(1).all(is_escape) {
        return Err("invalid % escape in the path".to_owned());
    }
    Ok(uri.path().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Parsed, FlagError> {
        Flags::parse(args.iter().map(|s| (*s).to_owned()))
    }

    fn flags(args: &[&str]) -> Flags {
        match parse(args) {
            Ok(Parsed::Run(flags)) => flags,
            other => panic!("{args:?}: {other:?}"),
        }
    }

    fn prefix(args: &[&str]) -> String {
        flags(args).route_prefix
    }

    fn invalid(args: &[&str]) -> String {
        match parse(args) {
            Err(FlagError::Invalid(e)) => e,
            other => panic!("{args:?}: {other:?}"),
        }
    }

    #[test]
    fn defaults_match_go() {
        assert_eq!(
            flags(&[]),
            Flags {
                config_file: "prometheus.yml".to_owned(),
                listen_addresses: vec!["0.0.0.0:9090".to_owned()],
                route_prefix: "/".to_owned(),
                ignored: vec![],
            }
        );
    }

    // The expectations in this and the next test were recorded from
    // kingpin v2.4.0, the version Prometheus uses.
    #[test]
    fn values_parse_like_kingpin() {
        assert_eq!(flags(&["--config.file=a=b"]).config_file, "a=b");
        assert_eq!(flags(&["--config.file", "a.yml"]).config_file, "a.yml");
        assert_eq!(flags(&["--config.file=--x"]).config_file, "--x");
        assert_eq!(flags(&["--config.file="]).config_file, "");
        assert_eq!(
            flags(&["--web.listen-address=:1", "--web.listen-address", "[::1]:2"]).listen_addresses,
            [":1", "[::1]:2"]
        );
        assert_eq!(parse(&["--help"]), Ok(Parsed::Help));
        assert_eq!(parse(&["-h"]), Ok(Parsed::Help));
        assert_eq!(parse(&["--version"]), Ok(Parsed::Version));
        assert_eq!(parse(&["--version", "--bogus"]), Ok(Parsed::Version));
        let repeated = ["--config.file=a", "--config.file=b"];
        assert_eq!(
            parse(&[repeated[0], repeated[1], "--help"]),
            Ok(Parsed::Help)
        );
        assert_eq!(
            parse(&[repeated[0], repeated[1], "--version"]),
            Ok(Parsed::Version)
        );
    }

    // Go exits with 1 for these and with 2 for a repeated flag.
    #[test]
    fn errors_match_kingpin() {
        for args in [
            &["--config.file"][..],
            &["--config.file", "--web.route-prefix=/x"],
            &["--config.fil=x"],
            &["-config.file=x"],
            &["--no-config.file"],
            &["-x"],
            &["positional"],
            &[""],
            &["--help=1"],
            &["--help", "--bogus"],
            &["--bogus", "--help"],
            &["--bogus", "--version"],
            &["--config.file=a", "--config.file=b", "--bogus"],
            &["--config.file=a", "--config.file=b", "--web.route-prefix"],
        ] {
            assert!(matches!(parse(args), Err(FlagError::Syntax(_))), "{args:?}");
        }
        for args in [
            &["--config.file=a", "--config.file=b"][..],
            &["--web.external-url=", "--web.external-url=x"],
            &["--web.console.templates=a", "--web.console.templates=b"],
        ] {
            assert!(
                matches!(parse(args), Err(FlagError::Invalid(_))),
                "{args:?}"
            );
        }
    }

    #[test]
    fn flags_without_an_implementation_are_unknown() {
        for flag in [
            "--web.config.file",
            "--web.enable-lifecycle",
            "--web.enable-otlp-receiver",
            "--storage.tsdb.path",
            "--storage.tsdb.min-block-duration",
            "--storage.remote.read-sample-limit",
            "--query.timeout",
            "--log.level",
        ] {
            assert_eq!(
                parse(&[&format!("{flag}=x")]),
                Err(FlagError::Syntax(format!("unknown flag '{flag}'")))
            );
        }
    }

    #[test]
    fn console_flags_are_ignored() {
        assert_eq!(
            flags(&[
                "--web.console.libraries=/a",
                "--web.console.templates",
                "/b"
            ])
            .ignored,
            ["--web.console.libraries", "--web.console.templates"]
        );
    }

    #[test]
    fn listen_addresses_are_checked() {
        for address in ["9090", "a:b:1", "::1:9090", "[::1:9090", "h:http"] {
            let err = invalid(&[&format!("--web.listen-address={address}")]);
            assert!(err.starts_with("--web.listen-address "), "{address}: {err}");
        }
        assert_eq!(
            invalid(&["--web.listen-address=unix:///x"]),
            "--web.listen-address \"unix:///x\": UNIX domain sockets are not supported"
        );
    }

    // Go gives the same results.
    #[test]
    fn route_prefix_defaults_to_the_external_url_path() {
        for (url, want) in [
            ("", "/"),
            ("/", "/"),
            ("/prom", "/prom"),
            ("http://h", "/"),
            ("https://proxy.com/prometheus", "/prometheus"),
            ("http://proxy.com/prometheus/", "/prometheus"),
            ("http://p//a//b//", "/a//b"),
            ("http://h/x?y=/z#/f", "/x"),
            ("http://h/x?y=%zz", "/x"),
            ("http://h?x=/y", "/"),
            ("http://u:p@h:80/x", "/x"),
            ("http://[::1]:9090/x", "/x"),
        ] {
            assert_eq!(
                prefix(&[&format!("--web.external-url={url}")]),
                want,
                "{url}"
            );
        }
    }

    #[test]
    fn invalid_external_urls_are_rejected() {
        for url in [
            "'https://url/prometheus'",
            "http://a b/x",
            "http://[::1/x",
            "http://h:80:80/x",
            "ht!tp://h/x",
            "ftp://h/x",
            "http://h/%zz",
            "http://h/%2z",
            "http://h/x%",
            "http://h/?a='",
            "http://h/x\"",
            // `Uri` accepts these, but does not see a path in the first two
            // and reads the host as part of the path in the last two.
            "prometheus",
            "proxy.com:9090",
            "1http://h/x",
            "//h/x",
            "//h",
        ] {
            // With a route prefix, only the check of the URL itself can fail.
            let url_flag = format!("--web.external-url={url}");
            let err = invalid(&[&url_flag, "--web.route-prefix=/"]);
            assert!(err.starts_with("parse external URL "), "{url}: {err}");
        }
    }

    #[test]
    fn route_prefix_overrides_the_external_url() {
        let url = "--web.external-url=http://h/ext";
        for (route_prefix, want) in [
            ("/", "/"),
            ("", "/ext"),
            ("prom", "/prom"),
            ("//prom/x//", "/prom/x"),
        ] {
            assert_eq!(
                prefix(&[url, &format!("--web.route-prefix={route_prefix}")]),
                want
            );
        }
    }

    #[test]
    fn unsupported_route_prefix_characters_are_rejected() {
        for route_prefix in ["/{x}", "/:x", "/*", "/a b", "/a%20b", "/é"] {
            let err = invalid(&[&format!("--web.route-prefix={route_prefix}")]);
            assert!(err.starts_with("route prefix "), "{route_prefix}: {err}");
        }
        // A prefix from the external URL names the URL.
        let err = invalid(&["--web.external-url=http://h/a%20b"]);
        assert!(
            err.starts_with("parse external URL \"http://h/a%20b\": "),
            "{err}"
        );
        // The external URL may hold them when the prefix does not come from it.
        assert_eq!(
            prefix(&["--web.external-url=http://h/a%20b", "--web.route-prefix=/"]),
            "/"
        );
    }
}
