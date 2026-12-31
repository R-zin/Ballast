//! Turns ever-growing counters into current rates and percentiles, once per second.
//!
//! One task computes and publishes a [`Stats`] through an `ArcSwap`; any number of dashboards read
//! it. Nothing here touches the request path: the counters are read, never reset, so scrapes,
//! samples and requests cannot disturb each other.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::time::{MissedTickBehavior, interval};

use super::histogram::Snapshot;
use super::{Metrics, Outcome, UpstreamMetrics};
use crate::state::AppState;
use crate::sync::{micros, millis};

/// Time between samples.
pub const INTERVAL: Duration = Duration::from_secs(1);
/// Samples a current rate or percentile looks back over. One second would make the p99 of a quiet
/// service the maximum of a handful of requests; a minute would hide a failure for too long.
pub const WINDOW: usize = 10;
/// Points in each history series: two minutes.
pub const HISTORY: usize = 120;

/// What `GET /api/stats` returns.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Stats {
    /// ballast's version.
    pub version: &'static str,
    /// Seconds since start.
    pub uptime_seconds: u64,
    /// Open client connections.
    pub connections: usize,
    /// Requests being proxied right now.
    pub in_flight: usize,
    /// Clients in the rate limiter's table.
    pub tracked_clients: usize,
    /// Seconds that `current`, here and per upstream, looks back over.
    pub window_seconds: usize,
    /// All traffic, recently.
    pub current: Rates,
    /// The last two minutes.
    pub history: History,
    /// All traffic, since start.
    pub totals: Totals,
    /// One entry per upstream, in config order.
    pub upstreams: Vec<UpstreamStats>,
}

/// Traffic over a stretch of time.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct Rates {
    /// Finished requests per second.
    pub requests_per_second: f64,
    /// How many of those were errors: 5xx responses overall, failures for an upstream.
    pub errors_per_second: f64,
    /// Time to response headers. `None` if no upstream was involved in that time.
    pub latency_ms: Option<Percentiles>,
}

/// Latency percentiles in milliseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct Percentiles {
    /// Median.
    pub p50: f64,
    /// 95th percentile.
    pub p95: f64,
    /// 99th percentile.
    pub p99: f64,
}

/// One value per second, oldest first. Columns rather than rows: it is what charts want, and it
/// spares the JSON 120 repetitions of every key.
#[derive(Debug, Clone, Default, Serialize)]
pub struct History {
    /// Finished requests in each second.
    pub requests_per_second: VecDeque<f64>,
    /// 5xx responses in each second.
    pub errors_per_second: VecDeque<f64>,
    /// Percentiles over the [`WINDOW`] ending at each second.
    pub latency_ms: VecDeque<Option<Percentiles>>,
}

/// Counts since start.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Totals {
    /// Finished requests.
    pub requests: u64,
    /// The same by [`Outcome`].
    pub by_status: BTreeMap<&'static str, u64>,
    /// Responses ballast generated itself, by [`Reason`](crate::error::Reason).
    pub proxy_errors: BTreeMap<&'static str, u64>,
}

/// One upstream's card on the dashboard.
#[derive(Debug, Clone, Serialize)]
pub struct UpstreamStats {
    /// Its pool.
    pub pool: String,
    /// `host:port`.
    pub address: String,
    /// `unknown`, `healthy` or `unhealthy`; `None` without a health check.
    pub health: Option<&'static str>,
    /// `closed`, `open` or `half_open`; `None` without a circuit breaker.
    pub circuit: Option<&'static str>,
    /// Requests in progress.
    pub in_flight: usize,
    /// The balancer's own latency estimate.
    pub ewma_ms: Option<f64>,
    /// Requests since start.
    pub requests: u64,
    /// Failures since start.
    pub failures: u64,
    /// Recent traffic.
    pub current: Rates,
}

/// Cumulative counts at one moment.
#[derive(Debug)]
struct Reading {
    at_micros: u64,
    requests: u64,
    errors: u64,
    latency: Snapshot,
}

impl Reading {
    fn global(metrics: &Metrics, at_micros: u64) -> Self {
        Self {
            at_micros,
            requests: metrics.requests().map(|(_, n)| n).sum(),
            errors: metrics
                .requests()
                .filter(|(outcome, _)| *outcome == Outcome::ServerError)
                .map(|(_, n)| n)
                .sum(),
            latency: metrics.latency.snapshot(),
        }
    }

    fn upstream(metrics: &UpstreamMetrics, at_micros: u64) -> Self {
        let latency = metrics.latency.snapshot();
        Self {
            at_micros,
            requests: latency.count(),
            errors: metrics.failures.get(),
            latency,
        }
    }
}

/// The last [`WINDOW`] readings and the one before them.
///
/// About 40 KB, for each upstream and once overall. The number of upstreams comes from the config,
/// so this is bounded.
#[derive(Debug, Default)]
struct Window(VecDeque<Reading>);

impl Window {
    fn push(&mut self, reading: Reading) {
        if self.0.len() > WINDOW {
            self.0.pop_front();
        }
        self.0.push_back(reading);
    }

    /// Traffic during the last `steps` samples, or as many as there are.
    fn rates(&self, steps: usize) -> Rates {
        let first = self.0.len().saturating_sub(steps + 1);
        let (Some(then), Some(now)) = (self.0.get(first), self.0.back()) else {
            return Rates::default();
        };
        // Measured rather than assumed: under load a tick can come late, and dividing by the
        // nominal second would then report a spike that never happened.
        let seconds = Duration::from_micros(now.at_micros.saturating_sub(then.at_micros));
        if seconds.is_zero() {
            return Rates::default();
        }
        let per_second =
            |now: u64, then: u64| round(now.saturating_sub(then) as f64 / seconds.as_secs_f64());
        Rates {
            requests_per_second: per_second(now.requests, then.requests),
            errors_per_second: per_second(now.errors, then.errors),
            latency_ms: percentiles(&now.latency.since(&then.latency)),
        }
    }
}

fn percentiles(latency: &Snapshot) -> Option<Percentiles> {
    let ms = |q| Some(round(latency.quantile(q)?.as_secs_f64() * 1e3));
    Some(Percentiles {
        p50: ms(0.50)?,
        p95: ms(0.95)?,
        p99: ms(0.99)?,
    })
}

/// Three decimals are plenty, and `0.30000000000000004` triples the size of the JSON.
fn round(value: f64) -> f64 {
    (value * 1e3).round() / 1e3
}

/// Owned by one task, so its state needs no synchronization.
#[derive(Debug, Default)]
pub struct Sampler {
    global: Window,
    upstreams: HashMap<(String, String), Window>,
    history: History,
}

impl Sampler {
    /// Samples and publishes until dropped.
    pub async fn run(mut self, state: &AppState) {
        let mut ticks = interval(INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticks.tick().await; // Fires at once; `publish` has already been called by then.
        loop {
            ticks.tick().await;
            self.publish(state);
        }
    }

    /// Takes one sample and makes it visible to readers.
    pub fn publish(&mut self, state: &AppState) {
        state.stats.store(Arc::new(self.sample(state, micros())));
    }

    fn sample(&mut self, state: &AppState, now: u64) -> Stats {
        let metrics = &state.metrics;
        self.global.push(Reading::global(metrics, now));
        let current = self.global.rates(WINDOW);
        // The first reading is only the baseline for the second.
        if self.global.0.len() > 1 {
            let last = self.global.rates(1);
            append(
                &mut self.history.requests_per_second,
                last.requests_per_second,
            );
            append(&mut self.history.errors_per_second, last.errors_per_second);
            append(&mut self.history.latency_ms, current.latency_ms);
        }

        let mut windows = HashMap::new();
        let upstreams = state
            .upstreams()
            .into_iter()
            .map(|(pool, check, upstream)| {
                let address = upstream.address.to_string();
                let key = (pool.clone(), address.clone());
                let mut window = self.upstreams.remove(&key).unwrap_or_default();
                window.push(Reading::upstream(&upstream.metrics, now));
                let stats = UpstreamStats {
                    pool,
                    address,
                    health: check.map(|_| upstream.health.get().label()),
                    circuit: upstream
                        .has_circuit_breaker()
                        .then(|| upstream.circuit_state().label()),
                    in_flight: upstream.in_flight.get(),
                    ewma_ms: upstream
                        .latency(millis())
                        .map(|us| round(f64::from(us) / 1e3)),
                    requests: window.0.back().map_or(0, |r| r.requests),
                    failures: window.0.back().map_or(0, |r| r.errors),
                    current: window.rates(WINDOW),
                };
                windows.insert(key, window);
                stats
            })
            .collect();
        // Drops the windows of upstreams that a reload has removed.
        self.upstreams = windows;

        Stats {
            version: env!("CARGO_PKG_VERSION"),
            uptime_seconds: metrics.started.elapsed().as_secs(),
            connections: metrics.connections.get(),
            in_flight: state.in_flight(),
            tracked_clients: state.limiter.tracked(),
            window_seconds: WINDOW,
            current,
            history: self.history.clone(),
            totals: Totals {
                requests: metrics.requests().map(|(_, n)| n).sum(),
                by_status: metrics.requests().map(|(o, n)| (o.label(), n)).collect(),
                proxy_errors: metrics.errors().map(|(r, n)| (r.label(), n)).collect(),
            },
            upstreams,
        }
    }
}

fn append<T>(series: &mut VecDeque<T>, value: T) {
    if series.len() == HISTORY {
        series.pop_front();
    }
    series.push_back(value);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use hyper::StatusCode;

    const SECOND: u64 = 1_000_000;

    fn config(upstreams: &str) -> Config {
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\n[[pools]]\nname = \"a\"\nupstreams = [{upstreams}]\n\
             [[routes]]\npath_prefix = \"/\"\npool = \"a\""
        ))
        .unwrap()
    }

    fn serve(state: &AppState, status: u16, count: usize, latency_ms: u64) {
        for _ in 0..count {
            let status = StatusCode::from_u16(status).unwrap();
            state.metrics.begin().finish(status);
            state
                .metrics
                .latency
                .record(Duration::from_millis(latency_ms));
        }
    }

    #[test]
    fn rates_use_the_time_that_really_passed() {
        let state = AppState::new(config(r#""h:1""#));
        let mut sampler = Sampler::default();
        assert_eq!(sampler.sample(&state, 0).current, Rates::default());

        serve(&state, 200, 90, 10);
        serve(&state, 502, 10, 10);
        // This tick is a second late.
        let stats = sampler.sample(&state, 2 * SECOND);
        assert_eq!(stats.current.requests_per_second, 50.0);
        assert_eq!(stats.current.errors_per_second, 5.0);
        assert_eq!(stats.history.requests_per_second, [50.0]);
    }

    #[test]
    fn old_traffic_leaves_the_window_and_history_is_bounded() {
        let state = AppState::new(config(r#""h:1""#));
        let mut sampler = Sampler::default();
        sampler.sample(&state, 0);
        serve(&state, 200, 100, 800);
        for second in 1..=WINDOW as u64 {
            let stats = sampler.sample(&state, second * SECOND);
            assert!(stats.current.latency_ms.unwrap().p50 > 750.0);
        }
        let stats = sampler.sample(&state, (WINDOW as u64 + 1) * SECOND);
        assert_eq!(stats.current, Rates::default());
        // Rates in the history are per second, not smeared over the window.
        assert_eq!(stats.history.requests_per_second[0], 100.0);
        assert_eq!(stats.history.requests_per_second[1], 0.0);
        assert_eq!(stats.totals.requests, 100);

        for second in 20..20 + 2 * HISTORY as u64 {
            sampler.sample(&state, second * SECOND);
        }
        let history = sampler.history;
        assert_eq!(history.requests_per_second.len(), HISTORY);
        assert_eq!(history.errors_per_second.len(), HISTORY);
        assert_eq!(history.latency_ms.len(), HISTORY);
        assert_eq!(sampler.global.0.len(), WINDOW + 1);
    }

    #[test]
    fn removed_upstreams_are_forgotten_and_returning_ones_start_over() {
        let state = AppState::new(config(r#""h:1", "h:2""#));
        let mut sampler = Sampler::default();
        for (_, _, upstream) in state.upstreams() {
            (0..5).for_each(|_| upstream.metrics.latency.record(Duration::from_millis(1)));
        }
        assert_eq!(sampler.sample(&state, 0).upstreams[1].requests, 5);

        // Gone and back between two samples: counts restart below what the window remembers.
        state.reload(config(r#""h:1""#));
        state.reload(config(r#""h:1", "h:2""#));
        let stats = sampler.sample(&state, SECOND);
        assert_eq!(stats.upstreams[0].requests, 5);
        assert_eq!(stats.upstreams[1].requests, 0);
        assert_eq!(stats.upstreams[1].current, Rates::default());

        state.reload(config(r#""h:1""#));
        assert_eq!(sampler.sample(&state, 2 * SECOND).upstreams.len(), 1);
        assert_eq!(sampler.upstreams.len(), 1);
    }
}
