//! Active health checks.
//!
//! Each upstream with a health check has one probe task, and that task is the only writer of the
//! upstream's [`HealthState`]. The success and failure streaks can therefore be plain local
//! integers; the request path only ever loads one atomic byte.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use http_body_util::Empty;
use hyper::body::Bytes;
use hyper::header::{HeaderValue, USER_AGENT};
use hyper::http::uri::{PathAndQuery, Scheme};
use hyper::{Request, Uri, Version};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, timeout};
use tracing::{info, warn};

use crate::config::{HealthCheckConfig, Protocol};
use crate::shutdown_requested;
use crate::state::AppState;
use crate::upstream::Upstream;

/// What probing says about an upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Health {
    /// Not probed yet, or not checked at all. Accepts traffic: refusing would turn every start
    /// into an outage lasting until the first probe.
    Unknown = 0,
    /// Passing.
    Healthy = 1,
    /// Failing; receives no traffic.
    Unhealthy = 2,
}

impl Health {
    /// The name used by the admin API.
    pub fn label(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Healthy => "healthy",
            Self::Unhealthy => "unhealthy",
        }
    }
}

/// An upstream's health, readable from any thread. `Relaxed`, as no other data hangs off it: a
/// request that misses a change by a few nanoseconds could equally have arrived earlier.
#[derive(Debug, Default)]
pub struct HealthState(AtomicU8);

impl HealthState {
    /// The current verdict.
    pub fn get(&self) -> Health {
        match self.0.load(Ordering::Relaxed) {
            1 => Health::Healthy,
            2 => Health::Unhealthy,
            _ => Health::Unknown,
        }
    }

    /// Whether requests may be sent.
    pub fn accepts_traffic(&self) -> bool {
        self.get() != Health::Unhealthy
    }

    pub(crate) fn set(&self, health: Health) {
        self.0.store(health as u8, Ordering::Relaxed);
    }
}

/// Runs probes for the current config until shutdown, starting over after each reload.
///
/// Restarting is simpler than diffing configs and costs little: verdicts live in the upstream and
/// persist, and only the partial streaks are lost.
pub async fn supervise(state: Arc<AppState>, mut shutdown: watch::Receiver<bool>) {
    loop {
        let mut probes = JoinSet::new();
        for (pool, check, upstream) in state.upstreams() {
            match check {
                Some(check) => {
                    probes.spawn(probe_forever(pool, check, upstream));
                }
                // Its check may have just been removed while it was failing. Without this, nothing
                // would ever mark it healthy again.
                None => upstream.health.set(Health::Unknown),
            }
        }
        let stop = tokio::select! {
            () = shutdown_requested(&mut shutdown) => true,
            // A reload between reading the upstreams above and waiting here is not lost: Notify
            // stores one permit.
            () = state.reloaded.notified() => false,
        };
        // Joins the old probes before new ones start, preserving the single-writer rule.
        probes.shutdown().await;
        if stop {
            return;
        }
    }
}

async fn probe_forever(pool: String, check: HealthCheckConfig, upstream: Arc<Upstream>) {
    let Some(uri) = probe_uri(&check, &upstream) else {
        // Unreachable for a validated config.
        warn!(pool, upstream = %upstream.address, "invalid health check path, not probing");
        return;
    };
    // No idle connections: a pooled one can keep working after the server has stopped accepting.
    let client: Client<HttpConnector, Empty<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(upstream.protocol == Protocol::Http2)
        .pool_max_idle_per_host(0)
        .build_http();
    let mut verdict = Verdict::new(&check);
    // The first tick fires at once.
    let mut ticks = interval(check.interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        ticks.tick().await;
        let result = match timeout(check.timeout, probe(&client, &uri, upstream.protocol)).await {
            Ok(result) => result,
            Err(_) => Err("timed out".to_owned()),
        };
        let before = upstream.health.get();
        let after = verdict.update(before, result.is_ok());
        if before == after {
            continue;
        }
        upstream.health.set(after);
        match result {
            Ok(()) => info!(pool, upstream = %upstream.address, "upstream is healthy"),
            Err(reason) => {
                warn!(pool, upstream = %upstream.address, reason, "upstream is unhealthy");
            }
        }
    }
}

fn probe_uri(check: &HealthCheckConfig, upstream: &Upstream) -> Option<Uri> {
    Uri::builder()
        .scheme(Scheme::HTTP)
        .authority(upstream.address.clone())
        .path_and_query(check.path.parse::<PathAndQuery>().ok()?)
        .build()
        .ok()
}

/// One probe: any 2xx passes. The body is dropped unread, so its size does not matter.
async fn probe(
    client: &Client<HttpConnector, Empty<Bytes>>,
    uri: &Uri,
    protocol: Protocol,
) -> Result<(), String> {
    let mut request = Request::new(Empty::new());
    *request.uri_mut() = uri.clone();
    *request.version_mut() = match protocol {
        Protocol::Http1 => Version::HTTP_11,
        Protocol::Http2 => Version::HTTP_2,
    };
    request
        .headers_mut()
        .insert(USER_AGENT, HeaderValue::from_static("ballast-health-check"));
    let response = client.request(request).await.map_err(|e| {
        if e.is_connect() {
            "cannot connect".to_owned()
        } else {
            "request failed".to_owned()
        }
    })?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(format!("status {}", response.status().as_u16()))
    }
}

/// Turns probe results into verdicts, requiring a streak of contradicting results to change one.
/// A single lost packet should not remove a server, nor a single lucky answer restore it.
#[derive(Debug)]
struct Verdict {
    healthy_threshold: u32,
    unhealthy_threshold: u32,
    streak: u32,
}

impl Verdict {
    fn new(check: &HealthCheckConfig) -> Self {
        Self {
            healthy_threshold: check.healthy_threshold.get(),
            unhealthy_threshold: check.unhealthy_threshold.get(),
            streak: 0,
        }
    }

    fn update(&mut self, current: Health, passed: bool) -> Health {
        let (proposed, threshold) = if passed {
            (Health::Healthy, self.healthy_threshold)
        } else {
            (Health::Unhealthy, self.unhealthy_threshold)
        };
        if proposed == current {
            self.streak = 0;
            return current;
        }
        self.streak += 1;
        // With no earlier verdict to protect, the first probe decides. A server that was down
        // before ballast started is out after one probe rather than after a full streak.
        if current == Health::Unknown || self.streak >= threshold {
            self.streak = 0;
            return proposed;
        }
        current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(start: Health, probes: &str) -> Health {
        let mut verdict = Verdict {
            healthy_threshold: 2,
            unhealthy_threshold: 3,
            streak: 0,
        };
        probes
            .chars()
            .fold(start, |health, c| verdict.update(health, c == '+'))
    }

    #[test]
    fn first_probe_is_decisive() {
        assert_eq!(run(Health::Unknown, "+"), Health::Healthy);
        assert_eq!(run(Health::Unknown, "-"), Health::Unhealthy);
    }

    #[test]
    fn changes_need_consecutive_results() {
        assert_eq!(run(Health::Healthy, "--"), Health::Healthy);
        assert_eq!(run(Health::Healthy, "---"), Health::Unhealthy);
        assert_eq!(run(Health::Healthy, "--+--"), Health::Healthy);
        assert_eq!(run(Health::Unhealthy, "+"), Health::Unhealthy);
        assert_eq!(run(Health::Unhealthy, "+-+"), Health::Unhealthy);
        assert_eq!(run(Health::Unhealthy, "++"), Health::Healthy);
    }
}
