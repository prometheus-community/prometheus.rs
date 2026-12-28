//! The web server: health endpoints, route prefix, readiness and shutdown.
//!
//! Follows Go Prometheus's `web/web.go`.

use std::future::Future;
use std::io;
use std::net::{Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use socket2::SockRef;
use tokio::net::{TcpListener, TcpSocket, lookup_host};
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
/// accepts IPv4, whatever the system default for `IPV6_V6ONLY` is. If the system
/// cannot do that, it is bound like any other host.
///
/// A host name listens on its first IPv4 address, or else its first address.
///
/// # Errors
///
/// If the address is invalid or cannot be bound.
pub async fn listen(address: &str) -> io::Result<TcpListener> {
    let (host, port) =
        split_host_port(address).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    if matches!(host, "" | "0.0.0.0" | "::") {
        match listen_dual_stack(port) {
            // No IPv6, or no IPv4 on IPv6 sockets.
            Err(e)
                if !matches!(
                    e.kind(),
                    io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                ) => {}
            result => return result,
        }
    }
    let host = if host.is_empty() { "0.0.0.0" } else { host };
    let addresses: Vec<_> = lookup_host((host, port)).await?.collect();
    let address = addresses.iter().find(|a| a.is_ipv4()).or(addresses.first());
    let address = address.ok_or_else(|| io::Error::other("no address found for the host"))?;
    TcpListener::bind(address).await
}

fn listen_dual_stack(port: u16) -> io::Result<TcpListener> {
    let socket = TcpSocket::new_v6()?;
    SockRef::from(&socket).set_only_v6(false)?;
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)))?;
    socket.listen(1024)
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
