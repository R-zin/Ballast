//! Fake upstreams for trying out and benchmarking ballast: one process, several ports.
//!
//! ```text
//! cargo run --release --example mock_upstream -- 9001 9002 9003 --latency-ms 5
//! curl -X POST localhost:9003/_mock/error     # start failing
//! curl -X POST localhost:9003/_mock/ok        # recover
//! ```
//!
//! Each port behaves independently and names itself in its responses. `/bytes/<n>` returns `n`
//! bytes (at most 64 MiB); every other path returns a line of text.

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use clap::Parser;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpSocket;
use tokio::task::JoinSet;

const MAX_BYTES: usize = 64 << 20;
const SLOWDOWN: Duration = Duration::from_millis(100);

/// Fake upstreams with switchable failures. The default ports match ballast.toml.
#[derive(Debug, Parser)]
struct Cli {
    /// Ports to listen on, all on 127.0.0.1.
    #[arg(default_values_t = [9001, 9002, 9003, 9101, 9102])]
    ports: Vec<u16>,
    /// How long each response takes.
    #[arg(long, default_value_t = 5)]
    latency_ms: u64,
}

/// What an upstream does with requests. Set with `POST /_mock/<name>`.
#[derive(Clone, Copy)]
enum Mode {
    /// Answers after the configured latency.
    Ok,
    /// Answers 500 at once. `/health` keeps passing, so only a circuit breaker notices.
    Error,
    /// Accepts requests and never answers. `/health` keeps passing here too.
    Hang,
    /// Answers [`SLOWDOWN`] later than usual. `/health` stays fast.
    Slow,
    /// Closes connections without an answer, health checks included, like a crashed process.
    Down,
}

impl Mode {
    const ALL: [(&'static str, Self); 5] = [
        ("ok", Self::Ok),
        ("error", Self::Error),
        ("hang", Self::Hang),
        ("slow", Self::Slow),
        ("down", Self::Down),
    ];
}

struct Upstream {
    port: u16,
    latency: Duration,
    /// Index into [`Mode::ALL`].
    mode: AtomicU8,
    filler: Bytes,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let cli = Cli::parse();
    // Zeroed memory that is never written to costs no RAM until it is sent, and `Bytes` shares it.
    let filler = Bytes::from(vec![0; MAX_BYTES]);
    let mut servers = JoinSet::new();
    for port in cli.ports {
        let socket = TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket
            .bind(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
            .map_err(|e| io::Error::new(e.kind(), format!("port {port}: {e}")))?;
        // The default backlog of 128 would turn a connection burst into one-second SYN retries.
        let listener = socket.listen(4096)?;
        let upstream = Arc::new(Upstream {
            port,
            latency: Duration::from_millis(cli.latency_ms),
            mode: AtomicU8::new(0),
            filler: filler.clone(),
        });
        println!("upstream on http://127.0.0.1:{port}");
        servers.spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let upstream = Arc::clone(&upstream);
                tokio::spawn(async move {
                    let service = service_fn(move |r| respond(Arc::clone(&upstream), r));
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
    }
    while servers.join_next().await.is_some() {}
    Ok(())
}

/// Returning an error makes hyper close the connection.
async fn respond(
    upstream: Arc<Upstream>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, io::Error> {
    let path = request.uri().path();
    if let Some(name) = path.strip_prefix("/_mock/") {
        let mode = Mode::ALL.iter().position(|(n, _)| *n == name);
        return Ok(match mode {
            Some(mode) if request.method() == Method::POST => {
                upstream.mode.store(mode as u8, Ordering::Relaxed);
                reply(200, format!("{} is now {name}\n", upstream.port))
            }
            _ => reply(400, "POST /_mock/ok, error, hang, slow or down\n"),
        });
    }
    let index = usize::from(upstream.mode.load(Ordering::Relaxed));
    let mode = Mode::ALL.get(index).map_or(Mode::Ok, |(_, mode)| *mode);
    if matches!(mode, Mode::Down) {
        return Err(io::Error::other("down"));
    }
    if path == "/health" {
        return Ok(reply(200, "ok\n"));
    }
    match mode {
        Mode::Error => return Ok(reply(500, "broken\n")),
        Mode::Hang => std::future::pending().await,
        Mode::Slow => tokio::time::sleep(upstream.latency + SLOWDOWN).await,
        // Even an empty sleep costs a timer tick, which matters when measuring throughput.
        Mode::Ok | Mode::Down if upstream.latency.is_zero() => {}
        Mode::Ok | Mode::Down => tokio::time::sleep(upstream.latency).await,
    }
    Ok(match path.strip_prefix("/bytes/") {
        Some(n) => match n.parse::<usize>() {
            Ok(n) if n <= MAX_BYTES => reply(200, upstream.filler.slice(..n)),
            _ => reply(400, "at most 67108864\n"),
        },
        None => reply(200, format!("hello from {}\n", upstream.port)),
    })
}

fn reply(status: u16, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body.into()));
    if let Ok(status) = status.try_into() {
        *response.status_mut() = status;
    }
    response
}
