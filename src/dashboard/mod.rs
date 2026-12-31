//! Admin listener: `/metrics`, `/api/stats`, and the embedded live dashboard.
//!
//! Separate from the proxy port so that it can be bound to a private address, and so that no
//! path of an upstream is shadowed. It is unauthenticated and strictly read-only.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{ALLOW, CACHE_CONTROL, CONTENT_TYPE, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::metrics::prometheus;
use crate::metrics::sampler::Sampler;
use crate::state::AppState;

/// Compiled into the binary: nothing to deploy next to it, and nothing to fetch from elsewhere.
const PAGE: &str = include_str!("index.html");

/// Everything the page needs is inside it, so the browser may refuse anything else. Should a pool
/// name ever end up as markup, it still could not load or send anything.
const POLICY: &str = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; \
                      img-src data:; connect-src 'self'; base-uri 'none'; form-action 'none'; \
                      frame-ancestors 'none'";

/// Enough for scrapers and a wall of dashboards. The rest waits in the kernel's backlog.
const MAX_CONNECTIONS: usize = 256;
/// Also closes idle connections. Dashboards poll every second, so it does not affect them.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause after a failed `accept`, which would otherwise fail again at once.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Samples metrics and serves the admin endpoints until dropped, which also ends every connection.
///
/// It is dropped only after the proxy has drained, so a shutdown can be watched to its end.
pub async fn run(listener: TcpListener, state: Arc<AppState>) {
    let mut sampler = Sampler::default();
    // Before the first request can ask for it.
    sampler.publish(&state);
    tokio::join!(sampler.run(&state), serve(listener, &state));
}

async fn serve(listener: TcpListener, state: &Arc<AppState>) {
    let mut connections = JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        if connections.len() >= MAX_CONNECTIONS {
            connections.join_next().await;
            continue;
        }
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                warn!(%error, "accept failed on the admin listener");
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let state = Arc::clone(state);
        connections.spawn(async move {
            let service = service_fn(|request| {
                let response = respond(&state, &request);
                async { Ok::<_, Infallible>(response) }
            });
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ_TIMEOUT)
                .serve_connection(TokioIo::new(stream), service);
            if let Err(error) = connection.await {
                debug!(%error, "admin connection ended");
            }
        });
    }
}

fn respond<B>(state: &AppState, request: &Request<B>) -> Response<Full<Bytes>> {
    // hyper leaves out the body when answering HEAD.
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        let mut response = text(StatusCode::METHOD_NOT_ALLOWED, "text/plain", "read-only\n");
        let allow = HeaderValue::from_static("GET, HEAD");
        response.headers_mut().insert(ALLOW, allow);
        return response;
    }
    match request.uri().path() {
        "/" => text(StatusCode::OK, "text/html; charset=utf-8", PAGE),
        "/metrics" => text(
            StatusCode::OK,
            prometheus::CONTENT_TYPE,
            prometheus::render(state),
        ),
        "/api/stats" => match serde_json::to_vec(&**state.stats.load()) {
            Ok(json) => text(StatusCode::OK, "application/json", json),
            Err(error) => {
                warn!(%error, "cannot serialize stats");
                text(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "text/plain",
                    "internal error\n",
                )
            }
        },
        _ => text(
            StatusCode::NOT_FOUND,
            "text/plain",
            "try /, /metrics or /api/stats\n",
        ),
    }
}

fn text(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body.into()));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    for (name, value) in [
        (CONTENT_TYPE, content_type),
        (CACHE_CONTROL, "no-store"),
        (HeaderName::from_static("content-security-policy"), POLICY),
        (HeaderName::from_static("x-content-type-options"), "nosniff"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    response
}
