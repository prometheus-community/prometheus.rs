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

//! HTTP server loop of `route`.
//!
//! It accepts connections and shuts down the way `axum::serve` does, and serves each connection
//! with hyper's HTTP/1 server and its header read timeout. `axum::serve` gives no access to
//! hyper's connection options, so the timeout cannot be set through it.
//!
//! That timeout does not run while a response waits to be written, so a write timeout bounds the
//! wait for room in a connection that the client has left full of unread responses.
//!
//! It leaves out two things that `axum::serve` does. One is HTTP upgrades, which no route here
//! uses. The other is HTTP/2, which `axum::serve` served here without TLS only because `tonic`
//! turns it on in `hyper-util`, and which the timeout would not cover.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::serve::Listener;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Serves `app` on `listener` until `shutdown` completes. Then it closes the listener, lets the
/// requests in flight finish and returns once every connection has ended.
///
/// A connection may stay idle for `idle_timeout`, which is hyper's header read timeout: the time
/// a connection has to send the complete headers of its next request. hyper counts it from the
/// moment the connection opens and again from the end of each response. A connection that runs
/// out of it is closed without a response.
///
/// A response has `write_timeout` to wait for a client that does not read, see [`WriteTimeout`].
/// A connection that runs out of it is closed in the middle of the response.
pub(crate) async fn serve(
    mut listener: TcpListener,
    app: Router,
    idle_timeout: Duration,
    write_timeout: Duration,
    shutdown: impl Future<Output = ()>,
) {
    let builder = connection_builder(idle_timeout);
    // Every connection holds a receiver. A value sent on `stop` asks it to shut down, and `stop`
    // is closed once the last connection has ended.
    let (stop, stopped) = watch::channel(());
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            // Retries a failed accept the way `axum::serve` does.
            (io, _) = Listener::accept(&mut listener) => {
                tokio::spawn(serve_connection(
                    builder.clone(),
                    WriteTimeout::new(io, write_timeout),
                    app.clone(),
                    stopped.clone(),
                ));
            }
            () = &mut shutdown => break,
        }
    }
    drop(listener);
    drop(stopped);
    let _ = stop.send(());
    stop.closed().await;
}

/// The options of every connection: HTTP/1 only, with the header read timeout. hyper applies the
/// timeout only once it has a timer.
fn connection_builder(header_read_timeout: Duration) -> Builder<TokioExecutor> {
    let mut builder = Builder::new(TokioExecutor::new()).http1_only();
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout);
    builder
}

/// Serves one connection until it ends. A value on `stopped` shuts it down gracefully.
async fn serve_connection<I>(
    builder: Builder<TokioExecutor>,
    io: I,
    app: Router,
    mut stopped: watch::Receiver<()>,
) where
    I: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let connection = builder.serve_connection(TokioIo::new(io), TowerToHyperService::new(app));
    tokio::pin!(connection);
    tokio::select! {
        _ = connection.as_mut() => return,
        _ = stopped.changed() => connection.as_mut().graceful_shutdown(),
    }
    let _ = connection.await;
}

/// A connection that fails a write that has been blocked for `timeout`. A write blocks once the
/// client has left so much unread that the connection can take no more.
///
/// Only a write is timed. A flush and a shutdown do not wait for the client on a TCP connection.
struct WriteTimeout<I> {
    io: I,
    timeout: Duration,
    /// Runs from the moment a write blocks until the connection takes more.
    blocked: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<I> WriteTimeout<I> {
    fn new(io: I, timeout: Duration) -> Self {
        Self {
            io,
            timeout,
            blocked: None,
        }
    }

    /// Passes on what a write returned, and fails it once it has been blocked for `timeout`.
    fn timed(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            self.blocked = None;
            return written;
        }
        let timeout = self.timeout;
        let blocked = self
            .blocked
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        match blocked.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(io::ErrorKind::TimedOut.into())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for WriteTimeout<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for WriteTimeout<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.timed(cx, written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.timed(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use axum::body::Bytes;
    use axum::routing::{get, post};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio::net::TcpStream;
    use tokio::sync::{Notify, oneshot};
    use tokio::task::JoinHandle;
    use tokio::time::Instant;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(10);
    const WRITE: Duration = Duration::from_secs(20);
    /// Later than anything a test waits for, so that a connection that never answers or never
    /// closes fails its test.
    const TOO_LATE: Duration = Duration::from_secs(3600);
    const GET: &[u8] = b"GET / HTTP/1.1\r\nhost: x\r\n\r\n";
    const GET_BIG: &[u8] = b"GET /big HTTP/1.1\r\nhost: x\r\n\r\n";
    /// The size of the body of `/big`, which is more than the connection of [`open`] holds, so
    /// the server cannot finish writing it before the client reads.
    const BIG: usize = 4096;

    fn app() -> Router {
        let slow = || async {
            tokio::time::sleep(3 * TIMEOUT).await;
            "slow"
        };
        Router::new()
            .route("/", get(|| async { "ok" }))
            .route("/big", get(|| async { "x".repeat(BIG) }))
            .route("/echo", post(|body: Bytes| async move { body }))
            .route("/slow", get(slow))
    }

    fn ok(body: &str) -> (String, String) {
        ("HTTP/1.1 200 OK".to_owned(), body.to_owned())
    }

    /// Serves [`app`] on an in-memory connection and returns the client's end of it. The
    /// connection is served for as long as the sender is kept.
    fn open(idle_timeout: Duration) -> (DuplexStream, watch::Sender<()>) {
        let (client, stop, _served) = open_task(idle_timeout, WRITE);
        (client, stop)
    }

    /// As [`open`]. Also returns the task that serves the connection, which ends when the server
    /// has closed it, also while the client has not read what was sent.
    fn open_task(
        idle_timeout: Duration,
        write_timeout: Duration,
    ) -> (DuplexStream, watch::Sender<()>, JoinHandle<()>) {
        let (client, server) = tokio::io::duplex(1024);
        let (stop, stopped) = watch::channel(());
        let served = tokio::spawn(serve_connection(
            connection_builder(idle_timeout),
            WriteTimeout::new(server, write_timeout),
            app(),
            stopped,
        ));
        (client, stop, served)
    }

    /// Waits until the server has closed the connection that `served` serves.
    async fn closed(served: JoinHandle<()>) {
        tokio::time::timeout(TOO_LATE, served)
            .await
            .expect("not closed")
            .unwrap();
    }

    /// Reads one response that has a `content-length` and returns its status line and body. It
    /// reads no further, so that a second response can follow.
    async fn read_response(io: &mut (impl AsyncRead + Unpin)) -> (String, String) {
        let read = async {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(io.read_u8().await.expect("closed before a response"));
            }
            let head = String::from_utf8(head).unwrap();
            let body_len: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .expect("content-length")
                .parse()
                .unwrap();
            let mut body = vec![0; body_len];
            io.read_exact(&mut body)
                .await
                .expect("closed inside a body");
            let status = head.lines().next().unwrap().to_owned();
            (status, String::from_utf8(body).unwrap())
        };
        tokio::time::timeout(TOO_LATE, read)
            .await
            .expect("no response")
    }

    /// Returns what the server sends before it closes the connection.
    async fn read_to_close(io: &mut (impl AsyncRead + Unpin)) -> Vec<u8> {
        let mut buf = Vec::new();
        tokio::time::timeout(TOO_LATE, io.read_to_end(&mut buf))
            .await
            .expect("not closed")
            .unwrap();
        buf
    }

    #[tokio::test(start_paused = true)]
    async fn closes_a_connection_that_sends_nothing() {
        let (mut client, _stop) = open(TIMEOUT);
        let opened = Instant::now();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(opened.elapsed(), TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn closes_a_connection_that_sends_its_headers_too_slowly() {
        let (mut client, _stop) = open(TIMEOUT);
        let opened = Instant::now();

        // The timeout is for the whole head, so a byte now and then does not buy more time.
        for part in [&b"GET / HTTP/1.1\r\n"[..], b"h", b"o"] {
            tokio::time::sleep(TIMEOUT / 4).await;
            client.write_all(part).await.unwrap();
        }

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(opened.elapsed(), TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_time_the_body() {
        let (mut client, _stop) = open(TIMEOUT);

        client
            .write_all(b"POST /echo HTTP/1.1\r\nhost: x\r\ncontent-length: 4\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(3 * TIMEOUT).await;
        client.write_all(b"body").await.unwrap();

        assert_eq!(read_response(&mut client).await, ok("body"));
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_time_the_handler() {
        let (mut client, _stop) = open(TIMEOUT);
        let sent = Instant::now();

        client
            .write_all(b"GET /slow HTTP/1.1\r\nhost: x\r\n\r\n")
            .await
            .unwrap();

        assert_eq!(read_response(&mut client).await, ok("slow"));
        assert_eq!(sent.elapsed(), 3 * TIMEOUT);
    }

    /// The timeout starts again at the end of each response, so it is also the time a keep-alive
    /// connection may stay idle.
    #[tokio::test(start_paused = true)]
    async fn closes_a_connection_that_stays_idle_between_requests() {
        let (mut client, _stop) = open(TIMEOUT);

        client.write_all(GET).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        // A request within the timeout is served, and the timeout starts again after it.
        tokio::time::sleep(TIMEOUT / 2).await;
        client.write_all(GET).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        let idle_since = Instant::now();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(idle_since.elapsed(), TIMEOUT);
    }

    /// The headers of a later request have what is left of the timeout since the previous
    /// response, whatever has arrived of them by then.
    #[tokio::test(start_paused = true)]
    async fn times_a_later_request_from_the_end_of_the_previous_response() {
        // The connection stays idle for a part of the timeout, and then starts a request.
        let (mut client, _stop) = open(TIMEOUT);
        client.write_all(GET).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        let answered = Instant::now();
        tokio::time::sleep(TIMEOUT / 2).await;
        client.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(answered.elapsed(), TIMEOUT);

        // The start of the request arrives together with the previous request.
        let (mut client, _stop) = open(TIMEOUT);
        let mut both = GET.to_vec();
        both.extend_from_slice(b"GET / HTTP/1.1\r\n");
        client.write_all(&both).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        let answered = Instant::now();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(answered.elapsed(), TIMEOUT);
    }

    /// When it shuts down, hyper waits for the rest of the headers of a connection's first
    /// request, so the timeout also bounds that. It does not wait for those of a later request.
    #[tokio::test(start_paused = true)]
    async fn shutdown_waits_for_the_unfinished_headers_of_a_first_request_only() {
        let (mut client, stop) = open(TIMEOUT);
        let opened = Instant::now();
        client.write_all(b"GET / HTTP/1.1\r\nhos").await.unwrap();
        tokio::time::sleep(TIMEOUT / 4).await;

        stop.send(()).unwrap();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(opened.elapsed(), TIMEOUT);

        let (mut client, stop) = open(TIMEOUT);
        client.write_all(GET).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        client.write_all(b"GET / HTTP/1.1\r\nhos").await.unwrap();
        tokio::time::sleep(TIMEOUT / 4).await;
        let stopped = Instant::now();

        stop.send(()).unwrap();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(stopped.elapsed(), Duration::ZERO);
    }

    /// The longest timeouts `route` accepts do not overflow the deadlines computed from them.
    #[tokio::test(start_paused = true)]
    async fn serves_with_the_longest_timeouts() {
        let longest = Duration::from_secs(u32::MAX.into());
        let (mut client, _stop, _served) = open_task(longest, longest);

        client.write_all(GET).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        // The response is more than the connection holds, so its write blocks and is timed.
        client.write_all(GET_BIG).await.unwrap();
        tokio::time::sleep(WRITE).await;
        assert_eq!(read_response(&mut client).await, ok(&"x".repeat(BIG)));
    }

    #[tokio::test(start_paused = true)]
    async fn closes_a_connection_that_takes_none_of_a_response() {
        let (mut client, _stop, served) = open_task(TIMEOUT, WRITE);

        client.write_all(GET_BIG).await.unwrap();
        let sent = Instant::now();

        closed(served).await;
        assert_eq!(sent.elapsed(), WRITE);
        // What the client finds is the start of the response, cut where the connection was full.
        let received = read_to_close(&mut client).await;
        assert!(received.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(received.len() < BIG);
    }

    /// The write timeout is for a client that reads nothing, so it starts again when the client
    /// reads a part of the response and the connection takes more.
    #[tokio::test(start_paused = true)]
    async fn the_write_timeout_starts_again_when_the_client_takes_bytes() {
        let (mut client, _stop, served) = open_task(TIMEOUT, WRITE);
        client.write_all(GET_BIG).await.unwrap();
        tokio::time::sleep(WRITE / 2).await;

        let mut part = [0; 100];
        client.read_exact(&mut part).await.unwrap();
        let taken = Instant::now();

        closed(served).await;
        assert_eq!(taken.elapsed(), WRITE);
    }

    /// Only room in the connection starts the write timeout again, and only reading makes room.
    /// What the client sends does not.
    #[tokio::test(start_paused = true)]
    async fn the_write_timeout_does_not_start_again_when_the_client_sends() {
        let (mut client, _stop, served) = open_task(TIMEOUT, WRITE);
        client.write_all(GET_BIG).await.unwrap();
        let sent = Instant::now();
        tokio::time::sleep(WRITE / 2).await;

        client.write_all(GET).await.unwrap();

        closed(served).await;
        assert_eq!(sent.elapsed(), WRITE);
    }

    /// A client that takes its response late, but within the write timeout, gets all of it, and
    /// the connection goes on. The idle timeout does not run while the response waits.
    #[tokio::test(start_paused = true)]
    async fn serves_a_client_that_takes_its_response_late() {
        let (mut client, _stop) = open(TIMEOUT);
        client.write_all(GET_BIG).await.unwrap();
        tokio::time::sleep(WRITE / 2).await;

        assert_eq!(read_response(&mut client).await, ok(&"x".repeat(BIG)));

        // The time the first response waited does not count against the second.
        client.write_all(GET_BIG).await.unwrap();
        tokio::time::sleep(WRITE * 3 / 4).await;
        assert_eq!(read_response(&mut client).await, ok(&"x".repeat(BIG)));
        let idle_since = Instant::now();
        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(idle_since.elapsed(), TIMEOUT);
    }

    /// hyper writes several buffers at once where the connection takes them, as a TCP stream and
    /// the connection of [`open`] do, and one buffer at a time on any other. That write has the
    /// timeout too.
    #[tokio::test(start_paused = true)]
    async fn times_a_write_of_one_buffer() {
        let (server, _client) = tokio::io::duplex(4);
        let mut io = WriteTimeout::new(server, WRITE);
        assert_eq!(io.write(b"full").await.unwrap(), 4);
        let blocked = Instant::now();

        let failed = tokio::time::timeout(TOO_LATE, io.write(b"more"))
            .await
            .expect("still blocked")
            .unwrap_err();

        assert_eq!(failed.kind(), io::ErrorKind::TimedOut);
        assert_eq!(blocked.elapsed(), WRITE);
    }

    /// hyper writes the head and the body of a response in one call where the connection can
    /// take several buffers at once, as a TCP stream can.
    #[tokio::test]
    async fn keeps_vectored_writes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (io, _) = listener.accept().await.unwrap();
        let mut io = WriteTimeout::new(io, WRITE);

        assert!(io.is_write_vectored());
        let parts = [io::IoSlice::new(b"head"), io::IoSlice::new(b"body")];
        assert_eq!(io.write_vectored(&parts).await.unwrap(), 8);
    }

    /// The start of an HTTP/2 connection without TLS, which this server does not speak. hyper
    /// closes it without a response when the start arrives whole, and answers 400 before it
    /// closes when it has read only the first line of it.
    #[tokio::test(start_paused = true)]
    async fn closes_a_connection_that_speaks_http2() {
        let (mut client, _stop) = open(TIMEOUT);
        let opened = Instant::now();

        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
            .await
            .unwrap();

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(opened.elapsed(), Duration::ZERO);

        let (mut client, _stop) = open(TIMEOUT);
        let opened = Instant::now();

        client.write_all(b"PRI * HTTP/2.0\r\n").await.unwrap();

        let answer = read_to_close(&mut client).await;
        assert!(answer.starts_with(b"HTTP/1.1 400 Bad Request\r\n"));
        assert_eq!(opened.elapsed(), Duration::ZERO);
    }

    /// A connection is told to shut down when its server is gone. When the sender is dropped, as
    /// it is once `serve` has been dropped, an idle connection closes at once, as on a stop.
    #[tokio::test(start_paused = true)]
    async fn closes_a_connection_whose_server_is_gone() {
        let (mut client, stop) = open(TIMEOUT);
        client.write_all(GET).await.unwrap();
        assert_eq!(read_response(&mut client).await, ok("ok"));
        let dropped = Instant::now();

        drop(stop);

        assert_eq!(read_to_close(&mut client).await, b"");
        assert_eq!(dropped.elapsed(), Duration::ZERO);
    }

    /// Bounds a step that only a bug makes slow.
    async fn soon<T>(step: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(30), step)
            .await
            .expect("timed out")
    }

    /// Runs [`serve`] on a loopback port with a timeout no test reaches, so that only a shutdown
    /// closes its connections. Returns the address, what stops the server, and its task.
    async fn start(app: Router) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(
            listener,
            app,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
            async move {
                let _ = stopped.await;
            },
        ));
        (addr, stop, server)
    }

    #[tokio::test]
    async fn shutdown_closes_an_idle_connection() {
        let (addr, stop, server) = start(app()).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(GET).await.unwrap();
        assert_eq!(soon(read_response(&mut client)).await, ok("ok"));

        stop.send(()).unwrap();

        soon(server).await.unwrap();
        assert_eq!(soon(read_to_close(&mut client)).await, b"");
    }

    #[tokio::test]
    async fn shutdown_closes_the_listener_and_waits_for_a_request_in_flight() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let slow = {
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            move || async move {
                entered.notify_one();
                release.notified().await;
                "done"
            }
        };
        let (addr, stop, server) = start(Router::new().route("/slow", get(slow))).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /slow HTTP/1.1\r\nhost: x\r\n\r\n")
            .await
            .unwrap();
        soon(entered.notified()).await;

        stop.send(()).unwrap();

        // The port is free again while the request is still in flight. Binding it shows that. A
        // connect does not: a listener that is only no longer accepted from still takes
        // connections into its queue, and refuses them once the queue is full.
        soon(async {
            while TcpListener::bind(addr).await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(!server.is_finished());
        release.notify_one();
        assert_eq!(soon(read_response(&mut client)).await, ok("done"));
        soon(server).await.unwrap();
    }
}
