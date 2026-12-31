//! Per-upstream circuit breaker: stop calling a server that keeps failing, then test it gently.
//!
//! ```text
//!            failure_threshold consecutive failures
//!   Closed ─────────────────────────────────────────► Open ◄──────┐
//!     ▲                                                │          │ any probe fails
//!     │                                    open_ms has │          │
//!     │                                         passed ▼          │
//!     └──────────────────────────────────────────── HalfOpen ─────┘
//!            half_open_probes successes
//! ```
//!
//! The whole machine is one `AtomicU64`, so a transition is a single CAS: exactly one thread trips
//! or closes the circuit, and nobody can observe "open" without the time it opened. `Relaxed` is
//! enough because everything the state protects is inside the word.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::config::CircuitBreakerConfig;
use crate::sync::{CachePadded, millis_between};

/// The circuit's state, as shown to the outside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Traffic flows.
    Closed,
    /// Traffic is refused.
    Open,
    /// A limited number of requests test the upstream.
    HalfOpen,
}

impl CircuitState {
    /// Every state.
    pub const ALL: [Self; 3] = [Self::Closed, Self::Open, Self::HalfOpen];

    /// The name used by metrics and the admin API.
    pub fn label(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

/// The state machine. Its settings are passed in rather than stored, because a config reload can
/// change them while the state lives on.
#[derive(Debug, Default)]
pub struct CircuitBreaker(CachePadded<AtomicU64>);

/// The atomic word, decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Word {
    /// Counts transitions. A result is accepted only if this still equals its value when the
    /// request was admitted. Otherwise a slow request from before the trip could arrive while
    /// half-open and pass for a probe. 30 bits do not wrap within a request's lifetime.
    epoch: u32,
    phase: Phase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Closed { failures: u32 },
    Open { since: u32 },
    HalfOpen { in_flight: u16, succeeded: u16 },
}

// Layout: 2 bits of phase, 30 bits of epoch, 32 bits belonging to the phase.
// Zero is a closed circuit without failures, which is what `Default` gives.
const EPOCH_MASK: u32 = (1 << 30) - 1;

impl Word {
    fn pack(self) -> u64 {
        let (tag, data) = match self.phase {
            Phase::Closed { failures } => (0, failures),
            Phase::Open { since } => (1, since),
            Phase::HalfOpen {
                in_flight,
                succeeded,
            } => (2, u32::from(in_flight) << 16 | u32::from(succeeded)),
        };
        tag << 62 | u64::from(self.epoch & EPOCH_MASK) << 32 | u64::from(data)
    }

    fn unpack(word: u64) -> Self {
        let data = word as u32;
        Self {
            epoch: (word >> 32) as u32 & EPOCH_MASK,
            phase: match word >> 62 {
                0 => Phase::Closed { failures: data },
                1 => Phase::Open { since: data },
                _ => Phase::HalfOpen {
                    in_flight: (data >> 16) as u16,
                    succeeded: data as u16,
                },
            },
        }
    }

    fn state(self) -> CircuitState {
        match self.phase {
            Phase::Closed { .. } => CircuitState::Closed,
            Phase::Open { .. } => CircuitState::Open,
            Phase::HalfOpen { .. } => CircuitState::HalfOpen,
        }
    }

    fn same_epoch(self, phase: Phase) -> Self {
        Self { phase, ..self }
    }

    fn next_epoch(self, phase: Phase) -> Self {
        Self {
            epoch: self.epoch.wrapping_add(1) & EPOCH_MASK,
            phase,
        }
    }
}

impl CircuitBreaker {
    fn load(&self) -> Word {
        Word::unpack(self.0.load(Ordering::Relaxed))
    }

    /// Applies `step` atomically, unless it declines. Returns the old and new word.
    fn update(&self, step: impl Fn(Word) -> Option<Word>) -> Option<(Word, Word)> {
        let mut raw = self.0.load(Ordering::Relaxed);
        loop {
            let old = Word::unpack(raw);
            let new = step(old)?;
            match self.0.compare_exchange_weak(
                raw,
                new.pack(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some((old, new)),
                Err(current) => raw = current,
            }
        }
    }

    /// The current state. An open circuit stays `Open` until a request actually probes it, even if
    /// `open_ms` is over.
    pub fn state(&self) -> CircuitState {
        self.load().state()
    }

    /// Admits an ordinary request, which requires a closed circuit.
    pub fn admit(self: &Arc<Self>, config: CircuitBreakerConfig) -> Option<Permit> {
        let word = self.load();
        (word.state() == CircuitState::Closed).then(|| self.permit(word, config))
    }

    /// Admits a probe, if the circuit is due for one. The flag says whether this very call moved
    /// the circuit from open to half-open.
    pub fn admit_probe(
        self: &Arc<Self>,
        config: CircuitBreakerConfig,
        now: u32,
    ) -> Option<(Permit, bool)> {
        let (old, new) = self.update(|word| match word.phase {
            Phase::Closed { .. } => None,
            Phase::Open { since } => {
                let due = u128::from(millis_between(since, now)) >= config.open.as_millis();
                due.then(|| {
                    word.next_epoch(Phase::HalfOpen {
                        in_flight: 1,
                        succeeded: 0,
                    })
                })
            }
            Phase::HalfOpen {
                in_flight,
                succeeded,
            } => {
                let used = u32::from(in_flight) + u32::from(succeeded);
                // With nothing in flight there is always room for one. Successes normally close the
                // circuit before they use up the quota, but a reload can lower the quota to below
                // the successes already counted, and then nothing else would ever move it on.
                (in_flight == 0 || used < config.half_open_probes.get()).then(|| {
                    word.same_epoch(Phase::HalfOpen {
                        in_flight: in_flight.saturating_add(1),
                        succeeded,
                    })
                })
            }
        })?;
        Some((self.permit(new, config), old.epoch != new.epoch))
    }

    /// Milliseconds until an open circuit accepts a probe; `None` unless it is open.
    pub fn retry_in(&self, config: CircuitBreakerConfig, now: u32) -> Option<u32> {
        let Phase::Open { since } = self.load().phase else {
            return None;
        };
        let open = u32::try_from(config.open.as_millis()).unwrap_or(u32::MAX);
        Some(open.saturating_sub(millis_between(since, now)))
    }

    fn permit(self: &Arc<Self>, word: Word, config: CircuitBreakerConfig) -> Permit {
        Permit {
            breaker: Arc::clone(self),
            config,
            epoch: word.epoch,
            settled: false,
        }
    }
}

/// Leave to send one request, which obliges the holder to report how it went.
///
/// Dropping a permit unreported is neutral: the client left, or the failure was its own. The drop
/// still matters, because a cancelled probe must give its slot back or the circuit would wait for
/// it forever.
#[derive(Debug)]
pub struct Permit {
    breaker: Arc<CircuitBreaker>,
    config: CircuitBreakerConfig,
    epoch: u32,
    settled: bool,
}

impl Permit {
    /// Reports the outcome. Returns the new state if this result changed it.
    pub fn report(mut self, success: bool, now: u32) -> Option<CircuitState> {
        self.settled = true;
        let (old, new) = self.breaker.update(|word| {
            if word.epoch != self.epoch {
                return None;
            }
            match (word.phase, success) {
                // The usual case. Declining to write keeps the cache line shared between cores.
                (Phase::Closed { failures: 0 }, true) | (Phase::Open { .. }, _) => None,
                (Phase::Closed { .. }, true) => {
                    Some(word.same_epoch(Phase::Closed { failures: 0 }))
                }
                (Phase::Closed { failures }, false) => {
                    let failures = failures.saturating_add(1);
                    Some(if failures >= self.config.failure_threshold.get() {
                        word.next_epoch(Phase::Open { since: now })
                    } else {
                        word.same_epoch(Phase::Closed { failures })
                    })
                }
                (
                    Phase::HalfOpen {
                        in_flight,
                        succeeded,
                    },
                    true,
                ) => {
                    let succeeded = succeeded.saturating_add(1);
                    Some(
                        if u32::from(succeeded) >= self.config.half_open_probes.get() {
                            word.next_epoch(Phase::Closed { failures: 0 })
                        } else {
                            word.same_epoch(Phase::HalfOpen {
                                in_flight: in_flight.saturating_sub(1),
                                succeeded,
                            })
                        },
                    )
                }
                (Phase::HalfOpen { .. }, false) => {
                    Some(word.next_epoch(Phase::Open { since: now }))
                }
            }
        })?;
        (old.epoch != new.epoch).then(|| new.state())
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        self.breaker.update(|word| match word.phase {
            Phase::HalfOpen {
                in_flight,
                succeeded,
            } if word.epoch == self.epoch => Some(word.same_epoch(Phase::HalfOpen {
                in_flight: in_flight.saturating_sub(1),
                succeeded,
            })),
            _ => None,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU32;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    fn config(failures: u32, probes: u32) -> CircuitBreakerConfig {
        CircuitBreakerConfig {
            failure_threshold: NonZeroU32::new(failures).unwrap(),
            open: Duration::from_millis(100),
            half_open_probes: NonZeroU32::new(probes).unwrap(),
        }
    }

    /// Trips a fresh breaker at time 0.
    fn open(config: CircuitBreakerConfig) -> Arc<CircuitBreaker> {
        let breaker = Arc::new(CircuitBreaker::default());
        for _ in 0..config.failure_threshold.get() {
            breaker.admit(config).unwrap().report(false, 0);
        }
        assert_eq!(breaker.state(), CircuitState::Open);
        breaker
    }

    #[test]
    fn words_survive_a_round_trip() {
        for phase in [
            Phase::Closed { failures: u32::MAX },
            Phase::Open { since: u32::MAX },
            Phase::HalfOpen {
                in_flight: 7,
                succeeded: u16::MAX,
            },
        ] {
            for epoch in [0, 1, EPOCH_MASK] {
                let word = Word { epoch, phase };
                assert_eq!(Word::unpack(word.pack()), word);
            }
        }
        assert_eq!(CircuitBreaker::default().state(), CircuitState::Closed);
    }

    #[test]
    fn only_consecutive_failures_trip() {
        let (c, breaker) = (config(3, 1), Arc::new(CircuitBreaker::default()));
        let send = |ok| breaker.admit(c).unwrap().report(ok, 0);
        assert_eq!([send(false), send(false), send(true)], [None; 3]);
        assert_eq!([send(false), send(false)], [None; 2]);
        assert_eq!(send(false), Some(CircuitState::Open));
        assert!(breaker.admit(c).is_none());
    }

    #[test]
    fn opens_for_the_configured_time_then_closes_after_enough_probes() {
        let c = config(1, 2);
        let breaker = open(c);
        assert!(breaker.admit_probe(c, 99).is_none());
        assert_eq!(breaker.retry_in(c, 40), Some(60));

        let (first, moved) = breaker.admit_probe(c, 100).unwrap();
        assert!(moved);
        assert_eq!(breaker.state(), CircuitState::HalfOpen);
        assert!(breaker.admit(c).is_none(), "ordinary traffic must wait");
        let (second, moved) = breaker.admit_probe(c, 100).unwrap();
        assert!(!moved);
        assert!(breaker.admit_probe(c, 100).is_none(), "quota exceeded");

        assert_eq!(first.report(true, 101), None);
        assert_eq!(second.report(true, 102), Some(CircuitState::Closed));
        assert!(breaker.admit(c).is_some());
    }

    #[test]
    fn a_failed_probe_reopens_with_a_fresh_timer() {
        let c = config(1, 2);
        let breaker = open(c);
        let (probe, _) = breaker.admit_probe(c, 100).unwrap();
        assert_eq!(probe.report(false, 150), Some(CircuitState::Open));
        assert!(breaker.admit_probe(c, 249).is_none());
        assert!(breaker.admit_probe(c, 250).is_some());
    }

    #[test]
    fn an_abandoned_probe_returns_its_slot() {
        let c = config(1, 1);
        let breaker = open(c);
        for _ in 0..3 {
            let (probe, _) = breaker.admit_probe(c, 100).unwrap();
            assert!(breaker.admit_probe(c, 100).is_none());
            drop(probe);
        }
        assert_eq!(breaker.state(), CircuitState::HalfOpen);
    }

    #[test]
    fn results_from_an_earlier_epoch_are_ignored() {
        let c = config(1, 1);
        let breaker = Arc::new(CircuitBreaker::default());
        let slow: Vec<_> = (0..3).map(|_| breaker.admit(c).unwrap()).collect();
        breaker.admit(c).unwrap().report(false, 0);
        let (probe, _) = breaker.admit_probe(c, 100).unwrap();

        let mut slow = slow.into_iter();
        assert_eq!(slow.next().unwrap().report(true, 101), None);
        assert_eq!(slow.next().unwrap().report(false, 101), None);
        drop(slow.next()); // Must not free the probe's slot either.
        assert_eq!(breaker.state(), CircuitState::HalfOpen);
        assert!(breaker.admit_probe(c, 101).is_none());
        assert_eq!(probe.report(true, 102), Some(CircuitState::Closed));
    }

    #[test]
    fn lowering_the_probe_quota_while_half_open_does_not_wedge_the_circuit() {
        let (before, after) = (config(1, 5), config(1, 2));
        let breaker = open(before);
        for _ in 0..3 {
            let (probe, _) = breaker.admit_probe(before, 100).unwrap();
            probe.report(true, 100);
        }
        let (probe, _) = breaker.admit_probe(after, 100).unwrap();
        assert_eq!(probe.report(true, 100), Some(CircuitState::Closed));
    }

    #[test]
    fn threads_agree_on_one_trip_and_never_exceed_the_probe_quota() {
        const THREADS: usize = 8;
        let c = config(5, 3);
        let breaker = Arc::new(CircuitBreaker::default());
        let trips = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for _ in 0..THREADS {
                s.spawn(|| {
                    for _ in 0..1_000 {
                        if let Some(permit) = breaker.admit(c)
                            && permit.report(false, 0).is_some()
                        {
                            trips.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(trips.load(Ordering::Relaxed), 1);

        for _ in 0..200 {
            let barrier = std::sync::Barrier::new(THREADS);
            let admitted: Vec<_> = std::thread::scope(|s| {
                let threads: Vec<_> = (0..THREADS)
                    .map(|_| {
                        s.spawn(|| {
                            barrier.wait();
                            breaker.admit_probe(c, 100)
                        })
                    })
                    .collect();
                threads
                    .into_iter()
                    .filter_map(|t| t.join().unwrap())
                    .collect()
            });
            assert_eq!(admitted.len(), 3);
            // Dropping them all empties the quota for the next round.
        }
    }
}
