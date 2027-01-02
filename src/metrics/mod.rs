//! Lock-free recording, windowed percentiles, and Prometheus exposition.
//!
//! The request path only ever increments atomics. Everything that costs more, such as adding up
//! buckets and computing percentiles, is done by the admin side: once per second in [`sampler`],
//! and per scrape in [`prometheus`].
//!
//! The number of series is fixed by the config. Labels never contain anything a client sent, so
//! nobody can inflate memory here, or in Prometheus, by inventing paths or status codes.

pub mod histogram;
pub mod prometheus;
pub mod sampler;

use std::array;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use hyper::StatusCode;

use crate::error::Reason;
use crate::sync::InFlight;
use histogram::Histogram;

/// A count that only goes up. `Relaxed`: nobody infers anything about other memory from it.
#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    /// Adds one.
    pub fn increment(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// The current count.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// How a request ended, from the client's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Answered with 2xx.
    Success,
    /// Answered with 3xx.
    Redirect,
    /// Answered with 4xx.
    ClientError,
    /// Answered with 5xx.
    ServerError,
    /// Answered with a status outside 200-599.
    Other,
    /// Not answered: the client left first, or shutdown ran out of patience.
    Aborted,
}

impl Outcome {
    /// Every variant, in declaration order.
    pub const ALL: [Self; 6] = [
        Self::Success,
        Self::Redirect,
        Self::ClientError,
        Self::ServerError,
        Self::Other,
        Self::Aborted,
    ];

    /// The metric label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Success => "2xx",
            Self::Redirect => "3xx",
            Self::ClientError => "4xx",
            Self::ServerError => "5xx",
            Self::Other => "other",
            Self::Aborted => "aborted",
        }
    }
}

impl From<StatusCode> for Outcome {
    fn from(status: StatusCode) -> Self {
        match status.as_u16() / 100 {
            2 => Self::Success,
            3 => Self::Redirect,
            4 => Self::ClientError,
            5 => Self::ServerError,
            _ => Self::Other,
        }
    }
}

/// Process-wide metrics. Upstreams carry their own [`UpstreamMetrics`].
#[derive(Debug)]
pub struct Metrics {
    /// When the process started serving.
    pub started: Instant,
    /// Open client connections.
    pub connections: Arc<InFlight>,
    /// Client connections accepted so far.
    pub accepted: Counter,
    /// Requests sent to another upstream because the one before had failed.
    pub retries: Counter,
    /// Every upstream's latencies together. Kept separately rather than added up on demand, so
    /// that the total does not drop when a reload removes an upstream.
    pub latency: Histogram,
    requests: [Counter; Outcome::ALL.len()],
    errors: [Counter; Reason::ALL.len()],
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            connections: Arc::default(),
            accepted: Counter::default(),
            retries: Counter::default(),
            latency: Histogram::default(),
            requests: array::from_fn(|_| Counter::default()),
            errors: array::from_fn(|_| Counter::default()),
        }
    }
}

impl Metrics {
    /// Starts counting a request.
    pub fn begin(&self) -> Pending<'_> {
        Pending {
            metrics: self,
            outcome: Outcome::Aborted,
        }
    }

    /// Counts a response that ballast had to generate itself.
    pub fn error(&self, reason: Reason) {
        if let Some(counter) = self.errors.get(reason as usize) {
            counter.increment();
        }
    }

    /// Finished requests by outcome.
    pub fn requests(&self) -> impl Iterator<Item = (Outcome, u64)> {
        Outcome::ALL
            .into_iter()
            .zip(self.requests.iter().map(Counter::get))
    }

    /// Generated responses by reason.
    pub fn errors(&self) -> impl Iterator<Item = (Reason, u64)> {
        Reason::ALL
            .into_iter()
            .zip(self.errors.iter().map(Counter::get))
    }
}

/// A request that has not ended yet.
///
/// Counting happens in `Drop` and only there. When a client disconnects, hyper drops the request's
/// future wherever it is suspended, so code after an `.await` cannot be relied on to run.
#[derive(Debug)]
pub struct Pending<'a> {
    metrics: &'a Metrics,
    outcome: Outcome,
}

impl Pending<'_> {
    /// The request is being answered with `status`.
    pub fn finish(mut self, status: StatusCode) {
        self.outcome = status.into();
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if let Some(counter) = self.metrics.requests.get(self.outcome as usize) {
            counter.increment();
        }
    }
}

/// Metrics of one upstream. Survives reloads along with its other live state.
#[derive(Debug, Default)]
pub struct UpstreamMetrics {
    /// Time to response headers, or to failure. Has one sample for every request whose outcome was
    /// up to the upstream, which makes its count the upstream's request count.
    pub latency: Histogram,
    /// How many of those requests failed.
    pub failures: Counter,
    /// Times the circuit opened.
    pub circuit_opened: Counter,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count(metrics: &Metrics, outcome: Outcome) -> u64 {
        metrics.requests().find(|(o, _)| *o == outcome).unwrap().1
    }

    #[test]
    fn label_tables_match_their_enums() {
        // The counters are indexed by discriminant but labelled by position in ALL.
        for (index, outcome) in Outcome::ALL.into_iter().enumerate() {
            assert_eq!(outcome as usize, index);
        }
        for (index, reason) in Reason::ALL.into_iter().enumerate() {
            assert_eq!(reason as usize, index);
        }
    }

    #[test]
    fn every_request_is_counted_once_however_it_ends() {
        let metrics = Metrics::default();
        metrics.begin().finish(StatusCode::NO_CONTENT);
        metrics.begin().finish(StatusCode::BAD_GATEWAY);
        metrics.begin().finish(StatusCode::from_u16(999).unwrap());
        drop(metrics.begin());
        for outcome in [
            Outcome::Success,
            Outcome::ServerError,
            Outcome::Other,
            Outcome::Aborted,
        ] {
            assert_eq!(count(&metrics, outcome), 1, "{outcome:?}");
        }
        assert_eq!(metrics.requests().map(|(_, n)| n).sum::<u64>(), 4);
    }
}
