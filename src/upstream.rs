//! One upstream: its address, pooled client, and live counters.

use std::sync::Arc;
use std::time::Duration;

use hyper::body::Incoming;
use hyper::http::uri::Authority;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};

use crate::config::{LimitsConfig, PoolConfig, Protocol};
use crate::sync::InFlight;

/// Shorter than the 60-75 s at which common servers close idle connections, so ballast usually
/// closes first and does not race a request against the upstream's FIN.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(50);

/// The settings a client is built from. A reload that leaves these alone keeps the client, and
/// with it the warm connections.
#[derive(Debug, Clone, PartialEq)]
struct ClientSettings {
    protocol: Protocol,
    connect_timeout: Duration,
    max_idle_connections: usize,
}

/// A single backend server within a pool.
#[derive(Debug)]
pub struct Upstream {
    /// `host:port`.
    pub address: Authority,
    /// Protocol spoken to it.
    pub protocol: Protocol,
    /// Requests in progress. Shared with this upstream's predecessor and successor across
    /// reloads, so guards held by older requests keep counting against the right total.
    pub in_flight: Arc<InFlight>,
    settings: ClientSettings,
    client: Client<HttpConnector, Incoming>,
}

impl Upstream {
    /// Builds an upstream, inheriting live state from `previous` (same pool and address).
    pub fn new(
        address: Authority,
        pool: &PoolConfig,
        limits: &LimitsConfig,
        previous: Option<&Self>,
    ) -> Self {
        let settings = ClientSettings {
            protocol: pool.protocol,
            connect_timeout: pool.connect_timeout,
            max_idle_connections: pool.max_idle_connections,
        };
        let client = match previous {
            // `Client` is a handle; the clone shares the connection pool.
            Some(p) if p.settings == settings => p.client.clone(),
            _ => build_client(&settings, limits),
        };
        Self {
            address,
            protocol: settings.protocol,
            in_flight: previous.map_or_else(Arc::default, |p| Arc::clone(&p.in_flight)),
            settings,
            client,
        }
    }

    /// The pooled HTTP client. One per upstream, so its internal mutex is only ever contended
    /// by requests to the same server.
    pub fn client(&self) -> &Client<HttpConnector, Incoming> {
        &self.client
    }
}

fn build_client(
    settings: &ClientSettings,
    limits: &LimitsConfig,
) -> Client<HttpConnector, Incoming> {
    let mut connector = HttpConnector::new();
    connector.set_connect_timeout(Some(settings.connect_timeout));
    connector.set_nodelay(true);

    let buffer = limits.max_buffer_bytes;
    let mut builder = Client::builder(TokioExecutor::new());
    builder
        .timer(TokioTimer::new())
        .pool_timer(TokioTimer::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .pool_max_idle_per_host(settings.max_idle_connections);
    // Every buffer is set explicitly: hyper's client defaults allow 2 MiB per stream.
    match settings.protocol {
        Protocol::Http1 => builder.http1_max_buf_size(buffer as usize),
        Protocol::Http2 => builder
            .http2_only(true)
            .http2_initial_stream_window_size(buffer)
            // All requests to this upstream share one connection, so its window must not be
            // the per-client one: a single stalled client would block everybody else.
            .http2_initial_connection_window_size(h2_upstream_window(limits))
            .http2_max_send_buf_size(buffer as usize),
    };
    builder.build(connector)
}

/// Room for every admitted request to fill its stream window at once.
fn h2_upstream_window(limits: &LimitsConfig) -> u32 {
    const MAX: u32 = (1 << 31) - 1;
    limits
        .max_buffer_bytes
        .saturating_mul(limits.max_in_flight_requests)
        .min(MAX)
}
