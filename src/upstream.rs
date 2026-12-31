//! One upstream: its address, pooled client, and live state.

use std::sync::Arc;
use std::time::Duration;

use hyper::http::uri::Authority;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use tracing::{info, warn};

use crate::balancer::LatencyEwma;
use crate::config::{CircuitBreakerConfig, LimitsConfig, PoolConfig, Protocol};
use crate::health::HealthState;
use crate::metrics::UpstreamMetrics;
use crate::middleware::circuit_breaker::{CircuitBreaker, CircuitState, Permit};
use crate::proxy::RequestBody;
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
    /// Name of the pool it belongs to.
    pub pool: String,
    /// `host:port`.
    pub address: Authority,
    /// Protocol spoken to it.
    pub protocol: Protocol,
    // The live state below is shared with this upstream's predecessor and successor across
    // reloads, so what older requests still report counts towards the right totals.
    /// Requests in progress.
    pub in_flight: Arc<InFlight>,
    /// Written only by this upstream's probe task.
    pub health: Arc<HealthState>,
    /// What the admin side reports about it.
    pub metrics: Arc<UpstreamMetrics>,
    latency: Arc<LatencyEwma>,
    latency_decay: Duration,
    circuit: Arc<CircuitBreaker>,
    circuit_config: Option<CircuitBreakerConfig>,
    settings: ClientSettings,
    client: Client<HttpConnector, RequestBody>,
}

/// Leave to send one request to an upstream. Hand it back through [`Upstream::succeeded`] or
/// [`Upstream::failed`]; dropping it means the outcome says nothing about the upstream.
///
/// Holds nothing if the pool has no circuit breaker.
#[derive(Debug)]
pub struct Admitted(Option<Permit>);

impl Admitted {
    fn report(self, success: bool, now: u32) -> Option<CircuitState> {
        self.0?.report(success, now)
    }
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
            pool: pool.name.clone(),
            address,
            protocol: settings.protocol,
            in_flight: previous.map_or_else(Arc::default, |p| Arc::clone(&p.in_flight)),
            health: previous.map_or_else(Arc::default, |p| Arc::clone(&p.health)),
            metrics: previous.map_or_else(Arc::default, |p| Arc::clone(&p.metrics)),
            latency: previous.map_or_else(Arc::default, |p| Arc::clone(&p.latency)),
            latency_decay: pool.ewma_decay,
            circuit: previous.map_or_else(Arc::default, |p| Arc::clone(&p.circuit)),
            circuit_config: pool.circuit_breaker,
            settings,
            client,
        }
    }

    /// Estimated time to response headers in microseconds; `None` before the first sample.
    pub fn latency(&self, now: u32) -> Option<f32> {
        self.latency.get(now, self.latency_decay)
    }

    /// Adds a latency sample. Recorded whatever the pool's balancer, so that switching to EWMA by
    /// reload starts from real data.
    pub fn record_latency(&self, sample: Duration, now: u32) {
        self.latency.record(sample, now, self.latency_decay);
    }

    /// Adds a latency sample that is only a lower bound.
    pub fn record_latency_at_least(&self, sample: Duration, now: u32) {
        self.latency
            .record_at_least(sample, now, self.latency_decay);
    }

    /// Whether the balancer may consider this upstream: healthy, and its circuit closed.
    pub fn accepts_traffic(&self) -> bool {
        self.health.accepts_traffic() && self.circuit_state() == CircuitState::Closed
    }

    /// Whether its pool has a circuit breaker.
    pub fn has_circuit_breaker(&self) -> bool {
        self.circuit_config.is_some()
    }

    /// The circuit's state; always `Closed` without a circuit breaker.
    pub fn circuit_state(&self) -> CircuitState {
        match self.circuit_config {
            Some(_) => self.circuit.state(),
            None => CircuitState::Closed,
        }
    }

    /// Time until an open circuit accepts a probe; `None` unless it is open.
    pub fn retry_in(&self, now: u32) -> Option<Duration> {
        let wait = self.circuit.retry_in(self.circuit_config?, now)?;
        Some(Duration::from_millis(u64::from(wait)))
    }

    /// Admits an ordinary request, or refuses because the circuit is not closed (any more).
    pub fn admit(&self) -> Option<Admitted> {
        Some(Admitted(match self.circuit_config {
            Some(config) => Some(self.circuit.admit(config)?),
            None => None,
        }))
    }

    /// Admits a request as a circuit breaker probe, if one is due.
    pub fn admit_probe(&self, now: u32) -> Option<Admitted> {
        if !self.health.accepts_traffic() {
            return None;
        }
        let (permit, moved) = self.circuit.admit_probe(self.circuit_config?, now)?;
        if moved {
            info!(pool = self.pool, upstream = %self.address, "circuit half-open, probing");
        }
        Some(Admitted(Some(permit)))
    }

    /// Records a response that was not a server error. `latency` is `None` if it says nothing
    /// about the upstream.
    pub fn succeeded(&self, admitted: Admitted, latency: Option<Duration>, now: u32) {
        if admitted.report(true, now) == Some(CircuitState::Closed) {
            info!(pool = self.pool, upstream = %self.address, "circuit closed");
            // The average still remembers the outage. The probes have just disproved it, so start
            // over; EWMA would otherwise go on avoiding a recovered upstream.
            self.latency.reset();
        }
        if let Some(latency) = latency {
            self.latency.record(latency, now, self.latency_decay);
        }
    }

    /// Records a failure: a 5xx, a timeout, or a broken connection.
    ///
    /// For latency it counts as a very slow response, taking `penalty`. An upstream that instantly
    /// answers 500 would otherwise have the best latency in the pool and attract all its traffic.
    pub fn failed(&self, admitted: Admitted, penalty: Duration, now: u32) {
        self.metrics.failures.increment();
        if admitted.report(false, now) == Some(CircuitState::Open) {
            self.metrics.circuit_opened.increment();
            warn!(pool = self.pool, upstream = %self.address, "circuit opened");
        }
        self.latency.record(penalty, now, self.latency_decay);
    }

    /// The pooled HTTP client. One per upstream, so its internal mutex is only ever contended
    /// by requests to the same server.
    pub fn client(&self) -> &Client<HttpConnector, RequestBody> {
        &self.client
    }
}

fn build_client(
    settings: &ClientSettings,
    limits: &LimitsConfig,
) -> Client<HttpConnector, RequestBody> {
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
