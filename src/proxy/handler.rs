//! The request pipeline: admit, route, pick, forward, relay.

use std::convert::Infallible;
use std::error::Error as _;
use std::sync::Arc;

use hyper::body::{Body, Incoming};
use hyper::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use hyper::http::request::Parts;
use hyper::{Method, Request, Response, Version};
use tracing::{debug, warn};

use super::body::{Guards, TrackedBody};
use super::exchange::Exchange;
use super::headers::{self, ClientAddress};
use crate::error::ProxyError;
use crate::state::{AppState, Target};
use crate::sync::InFlightGuard;

/// Serves one request. Infallible: every failure becomes a response, so an upstream problem
/// never tears down a client connection that other HTTP/2 streams are using.
pub async fn handle(
    state: &AppState,
    client: &ClientAddress,
    request: Request<Incoming>,
) -> Result<Response<TrackedBody>, Infallible> {
    let pending = state.metrics.begin();
    let method = request.method().clone();
    let uri = request.uri().clone();
    let response = match forward(state, client, request).await {
        Ok(response) => response,
        Err(error) => {
            let (status, path) = (error.status(), uri.path());
            state.metrics.error(error.reason());
            if error.is_upstream_failure() {
                warn!(%method, path, %status, %error, cause = error.source().map(root_cause), "upstream failure");
            } else {
                debug!(%method, path, %status, %error, "request rejected");
            }
            error_response(&error)
        }
    };
    pending.finish(response.status());
    Ok(response)
}

async fn forward(
    state: &AppState,
    client: &ClientAddress,
    request: Request<Incoming>,
) -> Result<Response<TrackedBody>, ProxyError> {
    // First, and before taking an admission slot: a client over its limit must not hold resources
    // that belong to everyone just to be told no.
    state.check_rate(client.ip)?;
    if request.method() == Method::CONNECT {
        return Err(ProxyError::Unsupported);
    }
    // Shed rather than queue. Waiting here would hide overload behind growing latency, and the
    // queue would be one more thing to bound.
    let admission = Arc::clone(&state.admission)
        .try_acquire_owned()
        .map_err(|_| ProxyError::Overloaded)?;

    let (mut parts, body) = request.into_parts();
    let mut body = Some(body).filter(|body| !body.is_end_stream());
    // Repeating a request must be harmless, and possible: a body is streamed, not kept.
    let repeatable = body.is_none() && parts.method.is_idempotent();
    let mut tried = Vec::new();
    let mut target = state.select(parts.uri.path(), &tried)?;
    let (response, in_flight) = loop {
        let retry = repeatable && tried.len() < target.max_retries as usize;
        let spare = retry.then(|| parts.clone());
        let upstream = Arc::clone(&target.upstream);
        let (result, in_flight) = attempt(state, client, target, parts, body.take()).await;
        let failed = match &result {
            Ok(response) => response.status().is_server_error(),
            Err(error) => error.is_upstream_failure(),
        };
        if failed && let Some(spare) = spare {
            tried.push(upstream);
            // Without another upstream to ask, this one's answer stands.
            if let Ok(next) = state.select(spare.uri.path(), &tried) {
                state.metrics.retries.increment();
                let (method, path) = (&spare.method, spare.uri.path());
                match &result {
                    Ok(response) => {
                        debug!(%method, path, status = %response.status(), "upstream error, retrying");
                    }
                    // As visible as one that reaches the client: retries must not hide a broken server.
                    Err(error) => {
                        warn!(%method, path, %error, cause = error.source().map(root_cause), "upstream failure, retrying");
                    }
                }
                (parts, target) = (spare, next);
                continue;
            }
        }
        break (result?, in_flight);
    };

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

/// Sends the request to one upstream and reports how that went.
async fn attempt(
    state: &AppState,
    client: &ClientAddress,
    target: Target,
    mut parts: Parts,
    body: Option<Incoming>,
) -> (Result<Response<Incoming>, ProxyError>, InFlightGuard) {
    let upstream = target.upstream;
    // Counted from before the connect, so a server that is slow to accept already looks busy.
    let in_flight = upstream.in_flight.enter();
    headers::prepare_request(
        &mut parts.headers,
        parts.uri.authority(),
        client,
        upstream.protocol,
    );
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
    (exchange.settle(result), in_flight)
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

/// "request failed" says little; the useful part is at the end of the chain.
fn root_cause(error: &(dyn std::error::Error + 'static)) -> String {
    let mut cause = error;
    while let Some(next) = cause.source() {
        cause = next;
    }
    cause.to_string()
}
