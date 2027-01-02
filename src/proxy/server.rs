//! Accept loop, connection cap, and graceful drain.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use hyper_util::server::graceful::{GracefulConnection, GracefulShutdown};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use super::handler::handle;
use super::headers::ClientAddress;
use crate::config::Config;
use crate::dashboard;
use crate::health;
use crate::middleware::rate_limit;
use crate::shutdown_requested;
use crate::state::AppState;
use crate::upstream;

/// Detects HTTP/2 peers that vanished without closing. An idle HTTP/1.1 connection is covered by
/// `header_read_timeout` instead.
const H2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);
/// Pause after a failed `accept`. EMFILE persists until a descriptor is freed, so retrying at
/// once would spin a core exactly when the process is under pressure.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Completed handshakes the kernel holds until we `accept` them; it clamps this to
/// `net.core.somaxconn`. tokio's default is 128, so a burst of a few hundred clients
/// overflows it, and each dropped SYN costs that client a full second before its retry.
const LISTEN_BACKLOG: u32 = 4096;

/// How a shutdown went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainReport {
    /// Connections cut off because the drain timeout ran out.
    pub aborted: usize,
}

/// A bound, not yet running proxy.
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    admin: Option<(TcpListener, SocketAddr)>,
    state: Arc<AppState>,
    connections: Arc<Semaphore>,
    drain_timeout: Duration,
    http: auto::Builder<TokioExecutor>,
}

impl Server {
    /// Binds the proxy listener, and the admin listener if there is one.
    pub fn bind(config: Config) -> io::Result<Self> {
        let listener = listen(config.server.listen)?;
        let admin = match &config.admin {
            Some(admin) => {
                let listener = listen(admin.listen)?;
                let address = listener.local_addr()?;
                Some((listener, address))
            }
            None => None,
        };
        let permits = (config.limits.max_connections as usize).min(Semaphore::MAX_PERMITS);
        Ok(Self {
            local_addr: listener.local_addr()?,
            listener,
            admin,
            connections: Arc::new(Semaphore::new(permits)),
            drain_timeout: config.server.drain_timeout,
            http: http_builder(&config),
            state: Arc::new(AppState::new(config)),
        })
    }

    /// The bound address, which matters when the config asked for port 0.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// The admin listener's bound address.
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin.as_ref().map(|(_, address)| *address)
    }

    /// The shared state, for reloading and inspection while the server runs.
    pub fn state(&self) -> Arc<AppState> {
        Arc::clone(&self.state)
    }

    /// Serves until `shutdown` turns true (or its sender is dropped), then drains.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> DrainReport {
        let Self {
            listener,
            admin,
            state,
            connections,
            drain_timeout,
            http,
            ..
        } = self;
        let mut background = JoinSet::new();
        background.spawn(health::supervise(Arc::clone(&state), shutdown.clone()));
        background.spawn(rate_limit::sweep_forever(
            Arc::clone(&state),
            shutdown.clone(),
        ));
        background.spawn(upstream::sweep_forever(
            Arc::clone(&state),
            shutdown.clone(),
        ));
        // Not given the shutdown signal: metrics and dashboard stay up while the proxy drains.
        let mut admin_task = JoinSet::new();
        if let Some((listener, _)) = admin {
            admin_task.spawn(dashboard::run(listener, Arc::clone(&state)));
        }
        let graceful = GracefulShutdown::new();
        // Owns every connection task, so none can outlive the server. Its size is bounded by the
        // connection semaphore as long as finished tasks are reaped, which both selects do.
        let mut tasks = JoinSet::new();

        loop {
            // The permit comes before accept(). When the cap is reached, new clients wait in the
            // kernel's bounded backlog and cost ballast neither memory nor a file descriptor.
            let permit = tokio::select! {
                biased;
                () = shutdown_requested(&mut shutdown) => break,
                Some(_) = tasks.join_next() => continue,
                permit = Arc::clone(&connections).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => break, // Semaphore closed; it never is.
                },
            };
            let (stream, client) = tokio::select! {
                biased;
                () = shutdown_requested(&mut shutdown) => break,
                Some(_) = tasks.join_next() => continue,
                accepted = listener.accept() => match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        warn!(%error, "accept failed");
                        tokio::time::sleep(ACCEPT_BACKOFF).await;
                        continue;
                    }
                },
            };

            state.metrics.accepted.increment();
            let counted = state.metrics.connections.enter();
            let connection = graceful.watch(serve(&http, stream, client, Arc::clone(&state)));
            tasks.spawn(async move {
                if let Err(error) = connection.await {
                    // Resets and timeouts are ordinary client behaviour, not proxy faults.
                    debug!(%client, error, "connection ended");
                }
                drop((counted, permit));
            });
        }

        // Refuse new connections first, so that the set being drained can only shrink.
        drop(listener);
        info!(
            connections = graceful.count(),
            timeout = ?drain_timeout,
            "draining"
        );
        let _ = tokio::time::timeout(drain_timeout, graceful.shutdown()).await;
        while tasks.try_join_next().is_some() {}
        let aborted = tasks.len();
        // Aborting drops each connection with its bodies, which releases all guards.
        tasks.shutdown().await;
        while let Some(ended) = background.join_next().await {
            if let Err(error) = ended {
                warn!(%error, "background task failed");
            }
        }
        admin_task.shutdown().await;
        DrainReport { aborted }
    }
}

/// `TcpListener::bind`, but with [`LISTEN_BACKLOG`], and with the address in the error message:
/// there are two listeners, and "address in use" alone does not say which one failed.
fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    try_listen(address)
        .map_err(|e| io::Error::new(e.kind(), format!("cannot listen on {address}: {e}")))
}

fn try_listen(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    // Lets a restart rebind while old connections sit in TIME_WAIT. Windows gives the option a
    // different meaning (port hijacking), so it stays off there.
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(LISTEN_BACKLOG)
}

fn http_builder(config: &Config) -> auto::Builder<TokioExecutor> {
    let limits = &config.limits;
    let buffer = limits.max_buffer_bytes;
    let mut http = auto::Builder::new(TokioExecutor::new());
    http.http1()
        .timer(TokioTimer::new())
        .header_read_timeout(config.server.header_read_timeout)
        .max_buf_size(buffer as usize);
    http.http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(H2_KEEP_ALIVE_INTERVAL)
        .max_concurrent_streams(limits.h2_max_concurrent_streams)
        .initial_stream_window_size(buffer)
        .initial_connection_window_size(limits.h2_connection_window_bytes)
        .max_send_buf_size(buffer as usize);
    http
}

/// Builds the future that drives one client connection, HTTP/1.1 or HTTP/2.
fn serve(
    http: &auto::Builder<TokioExecutor>,
    stream: TcpStream,
    client: SocketAddr,
    state: Arc<AppState>,
) -> impl GracefulConnection<Error = Box<dyn std::error::Error + Send + Sync>> + Send + 'static {
    // Small responses must not wait for Nagle's algorithm. Failure only costs latency.
    let _ = stream.set_nodelay(true);
    let context = Arc::new((state, ClientAddress::from(client.ip())));
    let service = service_fn(move |request| {
        let context = Arc::clone(&context);
        async move { handle(&context.0, &context.1, request).await }
    });
    http.serve_connection(TokioIo::new(stream), service)
        .into_owned()
}
