//! Upstream selection: round-robin, least-connections, and latency-aware EWMA.
//!
//! Round-robin rotates over the healthy upstreams. The other two rotate over the healthy upstreams
//! that share the best score, so ties are split evenly instead of always going to whichever
//! upstream the config lists first.
//!
//! Reading scores and then incrementing the winner's count is not atomic, so concurrent picks can
//! agree on the same upstream. The error is bounded by the number of worker threads and corrects
//! itself on the next pick; making it exact would mean a lock around every request.

mod ewma;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::config::BalancerKind;
use crate::sync::CachePadded;
use crate::upstream::Upstream;

pub use ewma::LatencyEwma;

/// EWMA scores within this factor of the best count as ties.
///
/// Always taking the strict minimum is unstable at low load. With nothing in flight, whichever of
/// several identical upstreams had the luckiest first sample would get all the traffic until the
/// others' estimates faded.
const TIE_BAND: f32 = 1.25;

/// Added to every estimate, so that differences well below a millisecond do not matter. At that
/// scale the numbers reflect scheduling more than the upstream.
const NOISE_MICROS: f32 = 1_000.0;

/// A pool's selection algorithm and its rotation cursor.
#[derive(Debug)]
pub struct Balancer {
    kind: BalancerKind,
    /// `fetch_add` hands every caller a distinct ticket in one instruction, with no retry loop.
    /// `Relaxed` suffices: atomicity alone makes tickets unique, and nothing depends on their
    /// order. Overflow wraps, which at worst repeats or skips one turn.
    cursor: CachePadded<AtomicUsize>,
}

impl Balancer {
    /// Creates a balancer.
    pub fn new(kind: BalancerKind) -> Self {
        Self {
            kind,
            cursor: CachePadded::default(),
        }
    }

    /// Chooses among the upstreams that accept traffic and have not been `tried`, or `None` if
    /// there is none. `now` is [`crate::sync::millis`].
    ///
    /// Allocation-free: pools are small, so scanning twice beats collecting a `Vec`.
    pub fn pick<'a>(
        &self,
        upstreams: &'a [Arc<Upstream>],
        tried: &[Arc<Upstream>],
        now: u32,
    ) -> Option<&'a Arc<Upstream>> {
        // A retry leaves the rotation alone. With two upstreams it would otherwise use up the good
        // one's turn every time, and the failing one would get the first try of every request.
        let ticket = if tried.is_empty() {
            self.cursor.fetch_add(1, Ordering::Relaxed)
        } else {
            self.cursor.load(Ordering::Relaxed)
        };
        // By address: a reload since the first try has replaced the `Arc`s.
        let fresh = |u: &Upstream| !tried.iter().any(|t| t.address == u.address);
        let healthy = upstreams.iter().filter(|u| u.accepts_traffic() && fresh(u));
        match self.kind {
            BalancerKind::RoundRobin => nth_wrapping(healthy, ticket),
            BalancerKind::LeastConnections => {
                let load = |u: &Upstream| u.in_flight.get();
                let best = healthy.clone().min_by_key(|u| load(u))?;
                let limit = load(best);
                // `or`: loads may have moved between the scans. The same goes for EWMA below.
                nth_wrapping(healthy.filter(|u| load(u) <= limit), ticket).or(Some(best))
            }
            BalancerKind::Ewma => {
                // An upstream without samples is assumed to be average. Zero would send it every
                // request until its first response came back.
                let assumed = mean(healthy.clone().filter_map(|u| u.latency(now)));
                let score = |u: &Upstream| {
                    let latency = u.latency(now).unwrap_or(assumed) + NOISE_MICROS;
                    // +1 counts the request being placed. It also keeps latency relevant when
                    // everything is idle.
                    latency * (u.in_flight.get() + 1) as f32
                };
                let best = healthy
                    .clone()
                    .min_by(|a, b| score(a).total_cmp(&score(b)))?;
                let limit = score(best) * TIE_BAND;
                nth_wrapping(healthy.filter(|u| score(u) <= limit), ticket).or(Some(best))
            }
        }
    }
}

/// The `ticket`-th item, wrapping around.
///
/// The index counts eligible items only. Stepping through all upstreams and skipping the
/// ineligible ones would hand every skipped turn to the same neighbour, doubling its load.
fn nth_wrapping<I: Iterator + Clone>(items: I, ticket: usize) -> Option<I::Item> {
    let index = ticket.checked_rem(items.clone().count())?;
    // Eligibility can change between counting and indexing. Any eligible item will do then.
    items.clone().nth(index).or_else(|| items.clone().next())
}

fn mean(values: impl Iterator<Item = f32>) -> f32 {
    let (sum, count) = values.fold((0.0, 0_u16), |(s, n), v| (s + v, n.saturating_add(1)));
    if count == 0 {
        1.0 // Nothing is measured: any equal value leaves in-flight counts to decide.
    } else {
        sum / f32::from(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::health::Health;
    use std::time::Duration;

    fn upstreams(count: usize) -> Vec<Arc<Upstream>> {
        let names: Vec<_> = (0..count).map(|i| format!("\"u{i}:1\"")).collect();
        let config = Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\n[[pools]]\nname = \"p\"\nupstreams = [{}]\n\
             ewma_decay_ms = 1000\n[[routes]]\npath_prefix = \"/\"\npool = \"p\"",
            names.join(",")
        ))
        .unwrap();
        let pool = &config.pools[0];
        pool.upstreams
            .iter()
            .map(|a| Arc::new(Upstream::new(a.clone(), pool, &config.limits, None)))
            .collect()
    }

    /// Names of the next `n` picks, as digits.
    fn picks(balancer: &Balancer, upstreams: &[Arc<Upstream>], n: usize) -> String {
        (0..n)
            .map(|_| {
                let picked = balancer.pick(upstreams, &[], 0).unwrap();
                picked.address.host()[1..].to_owned()
            })
            .collect()
    }

    #[tokio::test]
    async fn round_robin_rotates_and_shares_a_dead_upstreams_turns_evenly() {
        let (balancer, ups) = (Balancer::new(BalancerKind::RoundRobin), upstreams(4));
        assert_eq!(picks(&balancer, &ups, 8), "01230123");
        ups[1].health.set(Health::Unhealthy);
        let after = picks(&balancer, &ups, 30);
        for name in ["0", "2", "3"] {
            assert_eq!(after.matches(name).count(), 10, "{after}");
        }
    }

    #[tokio::test]
    async fn round_robin_is_exact_across_threads_and_survives_wraparound() {
        let (balancer, ups) = (Balancer::new(BalancerKind::RoundRobin), upstreams(4));
        balancer.cursor.store(usize::MAX - 3_999, Ordering::Relaxed);
        let all: String = std::thread::scope(|s| {
            let threads: Vec<_> = (0..8)
                .map(|_| s.spawn(|| picks(&balancer, &ups, 1_000)))
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        for name in ["0", "1", "2", "3"] {
            assert_eq!(all.matches(name).count(), 2_000);
        }
    }

    #[tokio::test]
    async fn no_algorithm_picks_from_an_empty_or_dead_pool() {
        let ups = upstreams(2);
        ups.iter().for_each(|u| u.health.set(Health::Unhealthy));
        for kind in [
            BalancerKind::RoundRobin,
            BalancerKind::LeastConnections,
            BalancerKind::Ewma,
        ] {
            assert!(Balancer::new(kind).pick(&ups, &[], 0).is_none());
            assert!(Balancer::new(kind).pick(&[], &[], 0).is_none());
        }
    }

    #[tokio::test]
    async fn least_connections_follows_load_and_rotates_ties() {
        let (balancer, ups) = (Balancer::new(BalancerKind::LeastConnections), upstreams(3));
        assert_eq!(picks(&balancer, &ups, 6), "012012");
        let busy = [ups[0].in_flight.enter(), ups[2].in_flight.enter()];
        assert_eq!(picks(&balancer, &ups, 3), "111");
        drop(busy);
        let _busy = ups[1].in_flight.enter();
        let tied = picks(&balancer, &ups, 30);
        assert_eq!(tied.matches('0').count(), 15, "{tied}");
    }

    #[tokio::test]
    async fn ewma_weighs_latency_against_load() {
        let (balancer, ups) = (Balancer::new(BalancerKind::Ewma), upstreams(2));
        ups[0].record_latency(Duration::from_millis(10), 0);
        ups[1].record_latency(Duration::from_millis(25), 0);
        assert_eq!(picks(&balancer, &ups, 4), "0000");
        // 10 ms x 4 is worse than 25 ms x 1.
        let _load: Vec<_> = (0..3).map(|_| ups[0].in_flight.enter()).collect();
        assert_eq!(picks(&balancer, &ups, 2), "11");
    }

    #[tokio::test]
    async fn ewma_rotates_among_upstreams_that_are_about_equally_fast() {
        let (balancer, ups) = (Balancer::new(BalancerKind::Ewma), upstreams(4));
        for (upstream, latency) in ups.iter().zip([10, 11, 12, 40]) {
            upstream.record_latency(Duration::from_millis(latency), 0);
        }
        // Exactly even: the slow upstream's turns are shared, not given to its neighbour.
        assert_eq!(picks(&balancer, &ups, 300), "012".repeat(100));
    }

    #[tokio::test]
    async fn ewma_treats_a_newcomer_as_average() {
        let (balancer, ups) = (Balancer::new(BalancerKind::Ewma), upstreams(3));
        ups[0].record_latency(Duration::from_millis(10), 0);
        ups[1].record_latency(Duration::from_millis(30), 0);
        // Assumed 20 ms: behind the 10 ms server, ahead of the 30 ms one.
        assert_eq!(picks(&balancer, &ups, 1), "0");
        let _one = ups[0].in_flight.enter();
        let _two = ups[0].in_flight.enter();
        assert_eq!(picks(&balancer, &ups, 1), "2");
    }

    #[tokio::test]
    async fn unmeasured_ewma_pool_behaves_like_least_connections() {
        let (balancer, ups) = (Balancer::new(BalancerKind::Ewma), upstreams(2));
        assert_eq!(picks(&balancer, &ups, 4), "0101");
        let _busy = ups[0].in_flight.enter();
        assert_eq!(picks(&balancer, &ups, 2), "11");
    }
}
