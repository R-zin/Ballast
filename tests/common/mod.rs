//! Mock upstreams and an in-process proxy, all on ephemeral ports.
#![allow(dead_code, clippy::unwrap_used)] // Each test binary uses a different subset.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use ballast::config::Config;
use ballast::proxy::{DrainReport, Server};
use ballast::state::AppState;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub const BIG: usize = 32 << 20;

pub type TestClient = Client<HttpConnector, Full<Bytes>>;

/// An upstream that answers with its name. Speaks HTTP/1.1 and h2c.
///
/// `/sleep/<ms>` delays, `/big` returns 32 MiB, `/headers` echoes the request headers it saw,
/// `/echo` returns the request body.
pub struct Mock {
    pub addr: SocketAddr,
    pub behaviour: Arc<Behaviour>,
    task: JoinHandle<()>,
}

/// Can be changed while the mock runs. `/health` ignores `delay_ms` and is not a hit.
#[derive(Default)]
pub struct Behaviour {
    hits: AtomicUsize,
    /// Added to every response.
    pub delay_ms: AtomicU64,
    /// Answer 500 to everything but `/health`.
    pub failing: AtomicBool,
    /// Answer 503 to `/health`.
    pub unhealthy: AtomicBool,
}

impl Mock {
    pub async fn start(name: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let behaviour = Arc::new(Behaviour::default());
        let shared = Arc::clone(&behaviour);
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                stream.set_nodelay(true).unwrap();
                let behaviour = Arc::clone(&shared);
                tokio::spawn(async move {
                    let service =
                        service_fn(move |request| respond(name, Arc::clone(&behaviour), request));
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            addr,
            behaviour,
            task,
        }
    }

    pub fn hits(&self) -> usize {
        self.behaviour.hits.load(Ordering::Relaxed)
    }

    pub fn set_delay(&self, ms: u64) {
        self.behaviour.delay_ms.store(ms, Ordering::Relaxed);
    }

    pub fn set_failing(&self, on: bool) {
        self.behaviour.failing.store(on, Ordering::Relaxed);
    }

    pub fn set_unhealthy(&self, on: bool) {
        self.behaviour.unhealthy.store(on, Ordering::Relaxed);
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn respond(
    name: &'static str,
    behaviour: Arc<Behaviour>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    let status = |code| {
        Response::builder()
            .status(code)
            .body(Full::default())
            .unwrap()
    };
    if path == "/health" {
        let down = behaviour.unhealthy.load(Ordering::Relaxed);
        return Ok(status(if down { 503 } else { 200 }));
    }
    behaviour.hits.fetch_add(1, Ordering::Relaxed);
    let delay = behaviour.delay_ms.load(Ordering::Relaxed);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    if behaviour.failing.load(Ordering::Relaxed) {
        return Ok(status(500));
    }
    let body = if let Some(ms) = path.strip_prefix("/sleep/") {
        tokio::time::sleep(Duration::from_millis(ms.parse().unwrap())).await;
        Bytes::from(name)
    } else if path == "/big" {
        Bytes::from(vec![b'x'; BIG])
    } else if path == "/headers" {
        let mut text = format!("{:?} {}\n", request.version(), request.uri());
        for (key, value) in request.headers() {
            text += &format!("{key}: {}\n", value.to_str().unwrap());
        }
        Bytes::from(text)
    } else if path == "/echo" {
        match request.into_body().collect().await {
            Ok(body) => body.to_bytes(),
            Err(_) => Bytes::new(), // Aborted upload.
        }
    } else {
        Bytes::from(name)
    };
    Ok(Response::builder()
        .header("connection", "x-internal")
        .header("x-internal", "leaked")
        .body(Full::new(body))
        .unwrap())
}

/// A proxy running inside the test process.
pub struct Proxy {
    pub addr: SocketAddr,
    admin: Option<SocketAddr>,
    pub state: Arc<AppState>,
    stop: watch::Sender<bool>,
    task: JoinHandle<DrainReport>,
}

impl Proxy {
    pub async fn start(config: &str) -> Self {
        let server = Server::bind(Config::parse(config).unwrap()).unwrap();
        let (stop, stopped) = watch::channel(false);
        Self {
            addr: server.local_addr(),
            admin: server.admin_addr(),
            state: server.state(),
            stop,
            task: tokio::spawn(server.run(stopped)),
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// Needs [`ADMIN`] in the config.
    pub fn admin_url(&self, path: &str) -> String {
        format!("http://{}{path}", self.admin.unwrap())
    }

    pub fn begin_shutdown(&self) {
        self.stop.send(true).unwrap();
    }

    pub async fn stopped(self) -> DrainReport {
        tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .unwrap()
            .unwrap()
    }

    /// Requests currently holding an admission slot.
    pub fn admitted(&self, limit: usize) -> usize {
        limit - self.state.admission.available_permits()
    }
}

/// One pool behind `/`. `top` goes before the pools, `pool` inside the pool.
pub fn config(top: &str, pool: &str, upstreams: &[SocketAddr]) -> String {
    let upstreams: Vec<String> = upstreams.iter().map(|a| format!("\"{a}\"")).collect();
    format!(
        r#"
{top}
[[pools]]
name = "main"
{pool}
upstreams = [{}]
[[routes]]
path_prefix = "/"
pool = "main"
"#,
        upstreams.join(", ")
    )
}

pub const SERVER: &str = "[server]\nlisten = \"127.0.0.1:0\"\n";
/// Goes after [`SERVER`].
pub const ADMIN: &str = "[admin]\nlisten = \"127.0.0.1:0\"\n";

pub fn h1_client() -> TestClient {
    Client::builder(TokioExecutor::new()).build(connector())
}

pub fn h2_client() -> TestClient {
    Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(connector())
}

fn connector() -> HttpConnector {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    connector
}

pub async fn get(client: &TestClient, url: &str) -> (u16, String) {
    let response = client.get(url.parse().unwrap()).await.unwrap();
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

/// Polls until `check` holds, for at most 5 s.
pub async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    for _ in 0..500 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(check(), "never happened: {what}");
}
