//! Command-line flags.
//!
//! Go Prometheus uses kingpin. This is the part of it these flags need:
//! `--flag=value` and `--flag value`, one value per flag except where Go allows
//! more, and an error for anything unknown. kingpin's `@file` arguments and its
//! `--` terminator are not supported. A flag is listed here only once the feature
//! behind it exists, so a flag that does nothing is never accepted silently.

use axum::http::Uri;

/// Help text for `--help` and for flag errors.
pub const USAGE: &str = "\
usage: prometheus-monolith [<flags>]

Experimental single-node Prometheus. Serves the instant query API
(/api/v1/query) over fake, generated in-memory series.

flags:
  -h, --help                        show this help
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
    /// Parse `args`, without the program name. Returns `None` when help was
    /// asked for.
    ///
    /// # Errors
    ///
    /// If a flag is unknown, repeated, without a value, or has an invalid
    /// value. The message says which.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let mut config_file = None;
        let mut listen_addresses = Vec::new();
        let mut external_url = None;
        let mut route_prefix = None;
        let mut ignored = Vec::new();
        let mut help = false;

        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            let (name, inline) = match arg.split_once('=') {
                Some((name, value)) => (name, Some(value.to_owned())),
                None => (arg.as_str(), None),
            };
            // Go reports an error anywhere on the command line before it shows
            // the help, so keep going.
            if matches!(name, "-h" | "--help") && inline.is_none() {
                help = true;
                continue;
            }
            let known = matches!(
                name,
                "--config.file"
                    | "--web.listen-address"
                    | "--web.external-url"
                    | "--web.route-prefix"
            ) || IGNORED.contains(&name);
            if !known {
                return Err(if name.starts_with('-') {
                    format!("unknown flag '{name}'")
                } else {
                    format!("unexpected {arg}")
                });
            }
            // As in Go, a value that starts with `-` needs the `=` form.
            let value = inline
                .or_else(|| args.next().filter(|v| !v.starts_with('-')))
                .ok_or_else(|| format!("expected argument for flag '{name}'"))?;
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
                return Err(format!("flag '{name}' cannot be repeated"));
            }
        }
        if help {
            return Ok(None);
        }

        if listen_addresses.is_empty() {
            listen_addresses.push("0.0.0.0:9090".to_owned());
        }
        for address in &listen_addresses {
            if address.starts_with("unix://") {
                return Err(format!(
                    "--web.listen-address {address:?}: UNIX domain sockets are not supported"
                ));
            }
            split_host_port(address)
                .map_err(|e| format!("--web.listen-address {address:?}: {e}"))?;
        }

        let external_url = external_url.unwrap_or_default();
        let external_path = external_url_path(&external_url)
            .map_err(|e| format!("parse external URL {external_url:?}: {e}"))?;
        let route_prefix = normalize_route_prefix(
            route_prefix
                .as_deref()
                .filter(|p| !p.is_empty())
                .unwrap_or(&external_path),
        )?;

        Ok(Some(Self {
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
    // `Uri` reads `prometheus` as a host, which would leave the path empty.
    if !["http://", "https://", "/"]
        .iter()
        .any(|start| url.starts_with(start))
    {
        return Err("must start with http://, https:// or /".to_owned());
    }
    let uri: Uri = url.parse().map_err(|e| format!("{e}"))?;
    Ok(uri.path().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Option<Flags>, String> {
        Flags::parse(args.iter().map(|s| (*s).to_owned()))
    }

    fn flags(args: &[&str]) -> Flags {
        parse(args).unwrap().unwrap()
    }

    fn prefix(args: &[&str]) -> Result<String, String> {
        parse(args).map(|f| f.unwrap().route_prefix)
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
        assert_eq!(parse(&["--help"]), Ok(None));
        assert_eq!(parse(&["-h"]), Ok(None));
    }

    #[test]
    fn errors_match_kingpin() {
        for args in [
            &["--config.file"][..],
            &["--config.file", "--web.route-prefix=/x"],
            &["--config.file=a", "--config.file=b"],
            &["--web.external-url=", "--web.external-url=x"],
            &["--web.console.templates=a", "--web.console.templates=b"],
            &["--config.fil=x"],
            &["-config.file=x"],
            &["--no-config.file"],
            &["-x"],
            &["positional"],
            &[""],
            &["--help=1"],
            &["--help", "--bogus"],
            &["--bogus", "--help"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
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
                Err(format!("unknown flag '{flag}'"))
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
            assert!(
                parse(&[&format!("--web.listen-address={address}")]).is_err(),
                "{address}"
            );
        }
        assert_eq!(
            parse(&["--web.listen-address=unix:///x"]),
            Err(
                "--web.listen-address \"unix:///x\": UNIX domain sockets are not supported"
                    .to_owned()
            )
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
            ("http://h?x=/y", "/"),
            ("http://u:p@h:80/x", "/x"),
            ("http://[::1]:9090/x", "/x"),
        ] {
            assert_eq!(
                prefix(&[&format!("--web.external-url={url}")]).as_deref(),
                Ok(want),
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
            // `Uri` accepts these, but does not see a path in the first two.
            "prometheus",
            "proxy.com:9090",
            "1http://h/x",
        ] {
            let err = prefix(&[&format!("--web.external-url={url}")]).unwrap_err();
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
                prefix(&[url, &format!("--web.route-prefix={route_prefix}")]).as_deref(),
                Ok(want)
            );
        }
    }

    #[test]
    fn unsupported_route_prefix_characters_are_rejected() {
        for route_prefix in ["/{x}", "/:x", "/*", "/a b", "/a%20b", "/é"] {
            assert!(prefix(&[&format!("--web.route-prefix={route_prefix}")]).is_err());
        }
        // The external URL may hold them when the prefix does not come from it.
        assert_eq!(
            prefix(&["--web.external-url=http://h/a%20b", "--web.route-prefix=/"]).as_deref(),
            Ok("/")
        );
    }
}
