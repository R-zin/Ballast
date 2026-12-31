//! Exponentially weighted moving average of latency, in a single atomic word.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::sync::{CachePadded, millis_between};

/// A time-decayed latency average.
///
/// The word holds the average (`f32` microseconds, high half) and when it was last updated (`u32`
/// milliseconds, low half). They are only meaningful as a pair: a new average read with an old
/// timestamp would be decayed twice. Packing them makes torn reads impossible and an update a
/// single CAS. `Relaxed` is enough, since the word is all there is to see.
///
/// Zero means "never measured"; stored averages are at least 1 µs, so no real value is zero.
#[derive(Debug, Default)]
pub struct LatencyEwma(CachePadded<AtomicU64>);

/// Floor for averages. It also stops a long-idle pool from decaying to all-zero scores, which
/// would hide differences in load.
const MIN_MICROS: f32 = 1.0;

impl LatencyEwma {
    /// The current estimate in microseconds, or `None` before the first sample.
    ///
    /// The estimate fades while no samples arrive. That is what gives a once-slow upstream another
    /// chance: it gets no traffic, so nothing but the passage of time could ever clear its name.
    pub fn get(&self, now: u32, decay: Duration) -> Option<f32> {
        let (average, updated) = unpack(self.0.load(Ordering::Relaxed))?;
        Some((average * retained(updated, now, decay)).max(MIN_MICROS))
    }

    /// Blends in a sample.
    ///
    /// The old average keeps weight `e^(-Δt/decay)`, so smoothing depends on elapsed time and not
    /// on request rate: 10 or 10,000 requests per second forget the past equally fast. It follows
    /// that a second sample within the same millisecond has no weight and is skipped.
    pub fn record(&self, sample: Duration, now: u32, decay: Duration) {
        self.update(sample, now, decay, |_| true);
    }

    /// Blends in a sample known only as a lower bound, because the client gave up waiting.
    ///
    /// "At least 1 s" is news about an upstream believed to take 5 ms, and none about one believed
    /// to take 3 s, whose estimate it would wrongly improve.
    pub fn record_at_least(&self, sample: Duration, now: u32, decay: Duration) {
        let bound = micros(sample);
        self.update(sample, now, decay, |estimate| bound > estimate);
    }

    /// Returns to "never measured".
    pub fn reset(&self) {
        self.0.store(0, Ordering::Relaxed);
    }

    fn update(&self, sample: Duration, now: u32, decay: Duration, applies: impl Fn(f32) -> bool) {
        let sample = micros(sample);
        let mut word = self.0.load(Ordering::Relaxed);
        loop {
            let new = match unpack(word) {
                None => sample,
                Some((average, updated)) => {
                    let old = retained(updated, now, decay);
                    if old >= 1.0 || !applies(average * old) {
                        return;
                    }
                    average * old + sample * (1.0 - old)
                }
            };
            // Weak: a spurious failure just goes around again. Contention is short-lived, because
            // once one thread wins, others in the same millisecond return above.
            match self.0.compare_exchange_weak(
                word,
                pack(new, now),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(current) => word = current,
            }
        }
    }
}

/// The fraction of an average that survives from `updated` to `now`.
fn retained(updated: u32, now: u32, decay: Duration) -> f32 {
    let age = millis_between(updated, now);
    (-(age as f32) / (decay.as_secs_f32() * 1_000.0)).exp()
}

fn micros(duration: Duration) -> f32 {
    (duration.as_secs_f32() * 1_000_000.0).max(MIN_MICROS)
}

fn pack(average: f32, updated: u32) -> u64 {
    u64::from(average.max(MIN_MICROS).to_bits()) << 32 | u64::from(updated)
}

fn unpack(word: u64) -> Option<(f32, u32)> {
    let average = f32::from_bits((word >> 32) as u32);
    (word != 0).then_some((average, word as u32))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DECAY: Duration = Duration::from_secs(1);

    fn ms(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    fn close(actual: Option<f32>, expected_ms: f32) {
        let actual = actual.unwrap() / 1_000.0;
        assert!(
            (actual - expected_ms).abs() < 0.01 * expected_ms,
            "{actual} != {expected_ms}"
        );
    }

    #[test]
    fn first_sample_is_taken_whole() {
        let ewma = LatencyEwma::default();
        assert_eq!(ewma.get(5, DECAY), None);
        ewma.record(ms(40), 5, DECAY);
        close(ewma.get(5, DECAY), 40.0);
    }

    #[test]
    fn samples_are_weighted_by_elapsed_time() {
        let ewma = LatencyEwma::default();
        ewma.record(ms(100), 0, DECAY);
        ewma.record(ms(10), 1_000, DECAY); // one time constant: old keeps 1/e
        close(ewma.get(1_000, DECAY), 100.0 * 0.3679 + 10.0 * 0.6321);
    }

    #[test]
    fn estimate_fades_without_samples_but_never_reaches_zero() {
        let ewma = LatencyEwma::default();
        ewma.record(ms(100), 0, DECAY);
        close(ewma.get(2_000, DECAY), 100.0 * 0.1353);
        assert_eq!(ewma.get(10_000_000, DECAY), Some(MIN_MICROS));
    }

    #[test]
    fn late_threads_and_clock_wraparound_do_not_erase_the_average() {
        let ewma = LatencyEwma::default();
        ewma.record(ms(100), 10, DECAY);
        ewma.record(ms(1), 9, DECAY); // clock read before the update above
        close(ewma.get(9, DECAY), 100.0);

        let ewma = LatencyEwma::default();
        ewma.record(ms(100), u32::MAX - 499, DECAY);
        close(ewma.get(500, DECAY), 100.0 * 0.3679); // 1,000 ms later, across zero
    }

    #[test]
    fn an_upstream_idle_for_weeks_accepts_samples_again() {
        const DAY: u32 = 24 * 60 * 60 * 1_000;
        let ewma = LatencyEwma::default();
        ewma.record(ms(5_000), 0, DECAY);
        ewma.record(ms(10), 30 * DAY, DECAY);
        close(ewma.get(30 * DAY, DECAY), 10.0);
    }

    #[test]
    fn a_lower_bound_can_only_raise_the_estimate() {
        let ewma = LatencyEwma::default();
        ewma.record(ms(100), 0, DECAY);
        ewma.record_at_least(ms(20), 100, DECAY);
        close(ewma.get(0, DECAY), 100.0);
        ewma.record_at_least(ms(5_000), 100, DECAY);
        assert!(ewma.get(100, DECAY).unwrap() > 400_000.0);
    }
}
