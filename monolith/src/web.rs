//! The web server: health endpoints, route prefix, readiness and shutdown.
//!
//! Follows Go Prometheus's `web/web.go`.

use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpListener, lookup_host};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::flags::split_host_port;

/// Whether the server can answer queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ReadyStatus {
    /// Still starting.
    NotReady,
    /// Serving.
    Ready,
    /// Shutting down.
    Stopping,
}

/// The current [`ReadyStatus`], shared between the server and its handlers.
/// Starts as [`ReadyStatus::NotReady`].
#[derive(Debug, Default)]
pub struct Readiness(AtomicU8);

impl Readiness {
    /// Change the status.
    pub fn set(&self, status: ReadyStatus) {
        self.0.store(status as u8, Ordering::Release);
    }

    /// The current status.
    #[must_use]
    pub fn get(&self) -> ReadyStatus {
        match self.0.load(Ordering::Acquire) {
            0 => ReadyStatus::NotReady,
            1 => ReadyStatus::Ready,
            _ => ReadyStatus::Stopping,
        }
    }
}

/// All routes under `route_prefix`: the health endpoints, and `api`, which
/// answers 503 while `readiness` is not [`ReadyStatus::Ready`].
///
/// `route_prefix` is [`Flags::route_prefix`](crate::flags::Flags::route_prefix).
/// When it is not `/`, `/` redirects to it.
pub fn router(api: Router, route_prefix: &str, readiness: Arc<Readiness>) -> Router {
    let routes = Router::new()
        .route("/-/ready", get("Prometheus Server is Ready.\n"))
        .merge(api)
        .route_layer(middleware::from_fn_with_state(readiness, require_ready))
        // Added after the layer: a server that is not ready is still healthy.
        .route("/-/healthy", get("Prometheus Server is Healthy.\n"));
    if route_prefix == "/" {
        return routes;
    }
    let location = route_prefix.to_owned();
    let redirect = move || async move {
        let body = Html(format!("<a href=\"{location}\">Found</a>.\n\n"));
        (StatusCode::FOUND, [(header::LOCATION, location)], body)
    };
    Router::new()
        .route("/", get(redirect))
        .nest(route_prefix, routes)
}

/// Go's `testReady`.
async fn require_ready(
    State(readiness): State<Arc<Readiness>>,
    request: Request,
    next: Next,
) -> Response {
    let stopping = match readiness.get() {
        ReadyStatus::Ready => return next.run(request).await,
        ReadyStatus::NotReady => "false",
        ReadyStatus::Stopping => "true",
    };
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [("X-Prometheus-Stopping", stopping)],
        "Service Unavailable",
    )
        .into_response()
}

/// Listen on `address`, a `--web.listen-address` value, like Go's
/// `net.Listen("tcp", address)`.
///
/// A wildcard host (empty, `0.0.0.0` or `::`) gets one IPv6 socket that also
/// accepts IPv4, as Go's `favoriteAddrFamily` chooses where the system supports
/// IPv4-mapped IPv6 addresses. Like Go, this clears `IPV6_V6ONLY`, so a system
/// default of IPv6-only sockets (`net.ipv6.bindv6only=1`, or FreeBSD's default)
/// does not apply. Without that support, an empty or IPv4 wildcard gets an IPv4
/// socket and `::` stays IPv6.
///
/// A host name listens on its first IPv4 address, or else its first address.
///
/// # Errors
///
/// If the address is invalid or cannot be bound.
pub async fn listen(address: &str) -> io::Result<TcpListener> {
    let (host, port) =
        split_host_port(address).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let wildcard = match host {
        "" => Some(IpAddr::from(Ipv4Addr::UNSPECIFIED)),
        host => host
            .parse::<IpAddr>()
            .ok()
            .map(|ip| ip.to_canonical())
            .filter(IpAddr::is_unspecified),
    };
    let Some(ip) = wildcard else {
        let addresses: Vec<_> = lookup_host((host, port)).await?.collect();
        let address = addresses.iter().find(|a| a.is_ipv4()).or(addresses.first());
        let address = address.ok_or_else(|| io::Error::other("no address found for the host"))?;
        return TcpListener::bind(address).await;
    };
    let stack = *STACK.get_or_init(StackCapabilities::probe);
    listen_wildcard(wildcard_address(ip, port, stack))
}

static STACK: OnceLock<StackCapabilities> = OnceLock::new();

#[derive(Debug, Clone, Copy)]
struct StackCapabilities {
    ipv4: bool,
    ipv4_mapped_ipv6: bool,
}

impl StackCapabilities {
    /// Go's `ipStackCapabilities.probe`: a failure to create, configure or bind
    /// a probe socket means no support.
    fn probe() -> Self {
        let ipv4 = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).is_ok();
        let ipv4_mapped_ipv6 = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))
            .and_then(|socket| {
                let _ = socket.set_only_v6(false);
                let mapped = SocketAddr::from((Ipv4Addr::LOCALHOST.to_ipv6_mapped(), 0));
                socket.bind(&mapped.into())
            })
            .is_ok();
        Self {
            ipv4,
            ipv4_mapped_ipv6,
        }
    }
}

/// Go's `favoriteAddrFamily` for a wildcard listen address.
fn wildcard_address(ip: IpAddr, port: u16, stack: StackCapabilities) -> SocketAddr {
    if stack.ipv4_mapped_ipv6 || !stack.ipv4 {
        SocketAddr::from((Ipv6Addr::UNSPECIFIED, port))
    } else {
        SocketAddr::new(ip, port)
    }
}

fn listen_wildcard(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    if address.is_ipv6() {
        // Go ignores the error too: some systems never allow IPv4 on IPv6 sockets.
        let _ = socket.set_only_v6(false);
    }
    // What `TcpListener::bind` does for the other addresses.
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
}

/// Serve `app` on every listener until `shutdown` completes.
///
/// Marks `readiness` ready once the servers run and stopping when `shutdown`
/// completes. Then no new connection is accepted, and requests in progress get
/// `grace` to finish. After that the function returns, and connections that are
/// left end with the runtime.
///
/// # Errors
///
/// If a server fails.
pub async fn serve(
    listeners: Vec<TcpListener>,
    app: Router,
    readiness: &Readiness,
    shutdown: impl Future<Output = ()>,
    grace: Duration,
) -> io::Result<()> {
    let (stop, stopped) = watch::channel(());
    let mut servers = JoinSet::new();
    for listener in listeners {
        let app = app.clone();
        let mut stopped = stopped.clone();
        servers.spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    // An error means that `stop` is gone, which also ends the server.
                    let _ = stopped.changed().await;
                })
                .await
        });
    }

    readiness.set(ReadyStatus::Ready);
    eprintln!("Server is ready to receive web requests.");
    shutdown.await;
    readiness.set(ReadyStatus::Stopping);
    // Cannot fail: `stopped` is still in scope.
    let _ = stop.send(());

    let drain = async {
        while let Some(result) = servers.join_next().await {
            result.map_err(io::Error::other)??;
        }
        Ok(())
    };
    tokio::time::timeout(grace, drain)
        .await
        .unwrap_or_else(|_| {
            eprintln!(
                "warning: closing connections still busy {grace:?} after the shutdown signal"
            );
            Ok(())
        })
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpStream;

    use super::*;

    #[test]
    fn wildcards_choose_the_address_family_like_go() {
        let v4 = IpAddr::from(Ipv4Addr::UNSPECIFIED);
        let v6 = IpAddr::from(Ipv6Addr::UNSPECIFIED);
        let dual_stack = SocketAddr::from((Ipv6Addr::UNSPECIFIED, 9090));
        for (ip, ipv4, ipv4_mapped_ipv6, want) in [
            (v4, true, true, dual_stack),
            (v6, true, true, dual_stack),
            (v4, false, false, dual_stack),
            (v6, false, false, dual_stack),
            (v4, true, false, SocketAddr::new(v4, 9090)),
            (v6, true, false, SocketAddr::new(v6, 9090)),
        ] {
            let stack = StackCapabilities {
                ipv4,
                ipv4_mapped_ipv6,
            };
            assert_eq!(wildcard_address(ip, 9090, stack), want, "{ip} {stack:?}");
        }
    }

    #[tokio::test]
    async fn the_ipv4_wildcard_without_ipv4_mapped_addresses_serves_ipv4() {
        let stack = StackCapabilities {
            ipv4: true,
            ipv4_mapped_ipv6: false,
        };
        let address = wildcard_address(Ipv4Addr::UNSPECIFIED.into(), 0, stack);
        let listener = listen_wildcard(address).unwrap();
        let address = listener.local_addr().unwrap();
        assert!(address.is_ipv4(), "{address}");
        let (accepted, connected) = tokio::join!(
            listener.accept(),
            TcpStream::connect((Ipv4Addr::LOCALHOST, address.port())),
        );
        accepted.unwrap();
        connected.unwrap();
    }
}
