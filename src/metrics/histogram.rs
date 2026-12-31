//! A log-linear histogram with lock-free recording.
//!
//! Every power of two is split into 16 equal buckets, so a bucket is at most 1/16 as wide as the
//! values in it. That gives percentiles within about 3% anywhere between 1 µs and an hour, in
//! 3.7 KiB, and recording is three instructions of arithmetic plus two `fetch_add`s.

use std::array;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// log2 of the buckets per power of two.
const SUB_BITS: u32 = 4;
const SUB: usize = 1 << SUB_BITS;
/// Anything longer lands in the last bucket: 2^32 µs is 71 minutes.
const MAX: u64 = (1 << 32) - 1;
const BUCKETS: usize = bucket(MAX) + 1;

/// The bucket for a value.
const fn bucket(value: u64) -> usize {
    let value = if value > MAX { MAX } else { value };
    if value < SUB as u64 {
        return value as usize;
    }
    // The top five bits of the value: a leading one, then the position within its power of two.
    let shift = value.ilog2() - SUB_BITS;
    (shift as usize) * SUB + (value >> shift) as usize
}

/// The lowest value in a bucket, and the lowest above it.
fn bounds(bucket: usize) -> (u64, u64) {
    if bucket < SUB {
        return (bucket as u64, bucket as u64 + 1);
    }
    let shift = bucket / SUB - 1;
    let top = (SUB + bucket % SUB) as u64;
    (top << shift, (top + 1) << shift)
}

/// Counts of durations, writable from any thread.
///
/// `Relaxed`, like all counters here: each is independent, and nothing else is published through
/// them. A reader can see a sum that lacks a sample whose bucket it already counted; both are
/// right again a moment later.
#[derive(Debug)]
pub struct Histogram {
    buckets: Box<[AtomicU64; BUCKETS]>,
    sum_micros: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: Box::new(array::from_fn(|_| AtomicU64::new(0))),
            sum_micros: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    /// Adds one sample.
    pub fn record(&self, sample: Duration) {
        // Rounded up to whole microseconds and then shifted down by one, so that a bucket holds
        // (low, high] rather than [low, high). Prometheus bounds are inclusive at the top, and
        // this makes the exported counts exact instead of off by whatever sits on the boundary.
        let micros = u64::try_from(sample.as_nanos().div_ceil(1_000)).unwrap_or(u64::MAX);
        if let Some(count) = self.buckets.get(bucket(micros.saturating_sub(1))) {
            count.fetch_add(1, Ordering::Relaxed);
        }
        self.sum_micros.fetch_add(micros, Ordering::Relaxed);
    }

    /// Copies the current counts.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            counts: self
                .buckets
                .iter()
                .map(|b| b.load(Ordering::Relaxed))
                .collect(),
            sum_micros: self.sum_micros.load(Ordering::Relaxed),
        }
    }
}

/// A histogram's contents at one moment, or the difference between two moments.
#[derive(Debug, Clone)]
pub struct Snapshot {
    counts: Box<[u64]>,
    sum_micros: u64,
}

impl Snapshot {
    /// What was recorded after `earlier`.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        // Saturating, because an upstream that is removed and added back starts again at zero.
        Self {
            counts: self
                .counts
                .iter()
                .zip(&earlier.counts)
                .map(|(now, then)| now.saturating_sub(*then))
                .collect(),
            sum_micros: self.sum_micros.saturating_sub(earlier.sum_micros),
        }
    }

    /// Samples in total. Derived from the buckets, so it always agrees with them.
    pub fn count(&self) -> u64 {
        self.counts.iter().sum()
    }

    /// Sum of all samples in seconds.
    pub fn sum_seconds(&self) -> f64 {
        self.sum_micros as f64 / 1e6
    }

    /// Samples of at most 2^`exponent` microseconds. Exact, since powers of two are bucket bounds.
    pub fn count_up_to_power(&self, exponent: u32) -> u64 {
        self.counts.iter().take(bucket(1 << exponent)).sum()
    }

    /// The value below which a fraction `q` of the samples lies, to within about 3%. `None` if
    /// there are none: "no data" and "0 ms" must not look alike.
    pub fn quantile(&self, q: f64) -> Option<Duration> {
        let total = self.count();
        // At least the first sample, at most the last.
        let rank = ((total as f64 * q).ceil() as u64).clamp(1, total.max(1));
        let mut seen = 0;
        let index = self.counts.iter().position(|count| {
            seen += count;
            seen >= rank
        })?;
        let (low, high) = bounds(index);
        Some(Duration::from_nanos((low + high) * 1_000 / 2))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn micros(n: u64) -> Duration {
        Duration::from_micros(n)
    }

    #[test]
    fn buckets_are_contiguous_and_contain_their_values() {
        let mut expected_low = 0;
        for index in 0..BUCKETS {
            let (low, high) = bounds(index);
            assert_eq!(low, expected_low);
            assert_eq!((bucket(low), bucket(high - 1)), (index, index));
            assert!(high - low <= (low / SUB as u64).max(1), "bucket {index}");
            expected_low = high;
        }
        assert_eq!(expected_low, MAX + 1);
        assert_eq!(bucket(u64::MAX), BUCKETS - 1);
    }

    #[test]
    fn quantiles_of_a_known_distribution() {
        let histogram = Histogram::default();
        assert_eq!(histogram.snapshot().quantile(0.5), None);
        for n in 1..=10_000 {
            histogram.record(micros(n));
        }
        let snapshot = histogram.snapshot();
        assert_eq!(snapshot.count(), 10_000);
        assert!((snapshot.sum_seconds() - 50.005).abs() < 1e-9);
        for (q, expected) in [(0.0, 1.0), (0.5, 5_000.0), (0.95, 9_500.0), (0.99, 9_900.0)] {
            let got = snapshot.quantile(q).unwrap().as_secs_f64() * 1e6;
            assert!(
                (got / expected - 1.0).abs() < 0.035 || got <= 1.0,
                "p{q}: {got}"
            );
        }
    }

    #[test]
    fn a_tail_shows_only_at_the_rank_it_reaches() {
        let histogram = Histogram::default();
        (0..99).for_each(|_| histogram.record(micros(100)));
        histogram.record(micros(50_000));
        let snapshot = histogram.snapshot();
        assert!(snapshot.quantile(0.99).unwrap() < micros(110));
        assert!(snapshot.quantile(0.991).unwrap() > micros(48_000));
    }

    #[test]
    fn exported_bounds_are_inclusive_to_the_nanosecond() {
        let histogram = Histogram::default();
        histogram.record(micros(1_024));
        assert_eq!(histogram.snapshot().count_up_to_power(10), 1);
        histogram.record(Duration::from_nanos(1_024_001));
        assert_eq!(histogram.snapshot().count_up_to_power(10), 1);
        assert_eq!(histogram.snapshot().count_up_to_power(11), 2);
        histogram.record(Duration::ZERO);
        assert_eq!(histogram.snapshot().count_up_to_power(0), 1);
    }

    #[test]
    fn differences_cover_only_the_time_between() {
        let histogram = Histogram::default();
        histogram.record(micros(9_000));
        let before = histogram.snapshot();
        histogram.record(micros(50));
        let after = histogram.snapshot();
        let recent = after.since(&before);
        assert_eq!(recent.count(), 1);
        assert!(recent.quantile(1.0).unwrap() < micros(60));
        assert_eq!(before.since(&after).count(), 0);
    }

    #[test]
    fn no_sample_is_lost_under_contention() {
        let histogram = Histogram::default();
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| (0..10_000).for_each(|n| histogram.record(micros(n % 7))));
            }
        });
        assert_eq!(histogram.snapshot().count(), 80_000);
    }
}
