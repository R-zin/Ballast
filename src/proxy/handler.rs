//! The request pipeline: admit, route, pick, forward, relay.

use std::convert::Infallible;
use std::error::Error as _;
use std::net::SocketAddr;
use std::sync::Arc;

use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use hyper::http::uri::{Authority, PathAndQuery, Scheme};
use hyper::{Method, Request, Response, Uri, Version};
use tracing::{debug, warn};

use super::body::{Guards, TrackedBody};
use super::exchange::Exchange;
use super::headers;
use crate::config::Protocol;
use crate::error::ProxyError;
use crate::state::AppState;

/// Serves one request. Infallible: every failure becomes a response, so an upstream problem
/// never tears down a client connection that other HTTP/2 streams are using.
pub async fn handle(
    state: Arc<AppState>,
    client: SocketAddr,
    request: Request<Incoming>,
) -> Result<Response<TrackedBody>, Infallible> {
    let pending = state.metrics.begin();
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let response = match forward(&state, client, request).await {
        Ok(response) => response,
        Err(error) => {
            let status = error.status();
            state.metrics.error(error.reason());
            match &error {
                ProxyError::Connect(_)
                | ProxyError::Upstream(_)
                | ProxyError::Timeout
                | ProxyError::BadResponse => {
                    warn!(%method, path, %status, %error, cause = error.source().map(root_cause), "upstream failure");
                }
                _ => debug!(%method, path, %status, %error, "request rejected"),
            }
            error_response(&error)
        }
    };
    pending.finish(response.status());
    Ok(response)
}

async fn forward(
    state: &AppState,
    client: SocketAddr,
    mut request: Request<Incoming>,
) -> Result<Response<TrackedBody>, ProxyError> {
    // First, and before taking an admission slot: a client over its limit must not hold resources
    // that belong to everyone just to be told no.
    state.check_rate(client.ip())?;
    if request.method() == Method::CONNECT {
        return Err(ProxyError::Unsupported);
    }
    // Shed rather than queue. Waiting here would hide overload behind growing latency, and the
    // queue would be one more thing to bound.
    let admission = Arc::clone(&state.admission)
        .try_acquire_owned()
        .map_err(|_| ProxyError::Overloaded)?;

    let target = state.select(request.uri().path())?;
    let upstream = target.upstream;
    // Counted from before the connect, so a server that is slow to accept already looks busy.
    let in_flight = upstream.in_flight.enter();

    let uri = upstream_uri(request.uri(), &upstream.address)?;
    let original = std::mem::replace(request.uri_mut(), uri);
    headers::prepare_request(
        request.headers_mut(),
        original.authority(),
        client.ip(),
        upstream.protocol,
    );
    *request.version_mut() = match upstream.protocol {
        Protocol::Http1 => Version::HTTP_11,
        Protocol::Http2 => Version::HTTP_2,
    };

    let (parts, body) = request.into_parts();
    let (exchange, body) = Exchange::begin(
        &state.metrics,
        Arc::clone(&upstream),
        target.admitted,
        body,
        target.response_timeout,
    );
    let request = Request::from_parts(parts, body);
    // On timeout the request future is dropped, which cancels the upstream exchange.
    let result =
        tokio::time::timeout(target.response_timeout, upstream.client().request(request)).await;
    let response = exchange.settle(result)?;

    let (mut parts, body) = response.into_parts();
    headers::strip_hop_by_hop(&mut parts.headers);
    // The upstream's version is its own business; hyper writes the client connection's.
    parts.version = Version::HTTP_11;
    let guards = Guards {
        _in_flight: in_flight,
        _admission: admission,
    };
    Ok(Response::from_parts(
        parts,
        TrackedBody::relayed(body, guards),
    ))
}

/// Points a request URI at the upstream, leaving path and query byte-for-byte unchanged.
fn upstream_uri(original: &Uri, address: &Authority) -> Result<Uri, ProxyError> {
    let mut parts = hyper::http::uri::Parts::default();
    parts.scheme = Some(Scheme::HTTP);
    parts.authority = Some(address.clone());
    parts.path_and_query = Some(
        original
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/")),
    );
    Uri::from_parts(parts).map_err(|_| ProxyError::Unsupported)
}

fn error_response(error: &ProxyError) -> Response<TrackedBody> {
    let status = error.status();
    // The Display text is deliberately generic: addresses and causes go to the log only.
    let mut response = Response::new(TrackedBody::local(format!("{error}\n")));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    if let Some(seconds) = error.retry_after() {
        headers.insert(RETRY_AFTER, HeaderValue::from(seconds));
    }
    response
}

/// hyper-util reports "client error (Connect)"; the useful part is at the end of the chain.
fn root_cause(error: &(dyn std::error::Error + 'static)) -> String {
    let mut cause = error;
    while let Some(next) = cause.source() {
        cause = next;
    }
    cause.to_string()
}
