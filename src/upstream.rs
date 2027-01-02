//! One upstream: its address, pooled client, and live state.

use std::sync::Arc;
use std::time::Duration;

use hyper::http::uri::Authority;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::balancer::LatencyEwma;
use crate::client::{Client, ClientSettings};
use crate::config::{CircuitBreakerConfig, LimitsConfig, PoolConfig, Protocol};
use crate::health::HealthState;
use crate::metrics::UpstreamMetrics;
use crate::middleware::circuit_breaker::{CircuitBreaker, CircuitState, Permit};
use crate::shutdown_requested;
use crate::state::AppState;
use crate::sync::InFlight;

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
    client: Client,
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
            Some(p) if p.settings == settings => p.client.clone(),
            _ => Client::new(address.clone(), &settings, limits),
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

    /// Sends requests to this upstream.
    pub fn client(&self) -> &Client {
        &self.client
    }
}

/// Tidies up the connection pools until shutdown.
pub async fn sweep_forever(state: Arc<AppState>, mut shutdown: watch::Receiver<bool>) {
    const PAUSE: Duration = Duration::from_secs(5);
    loop {
        tokio::select! {
            () = shutdown_requested(&mut shutdown) => return,
            () = tokio::time::sleep(PAUSE) => {
                for (_, _, upstream) in state.upstreams() {
                    upstream.client.sweep();
                }
            }
        }
    }
}
