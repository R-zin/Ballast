//! Small concurrency helpers and the shared monotonic clock.

use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

static START: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Microseconds since the clock was first read. Unlike `Instant`, this fits in an atomic.
pub fn micros() -> u64 {
    u64::try_from(START.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// The same clock in wrapping milliseconds, small enough to share an atomic word with a value.
/// It wraps every 49.7 days, so compare readings only with [`millis_between`].
pub fn millis() -> u32 {
    (micros() / 1_000) as u32
}

/// Milliseconds from `then` to `now` on the wrapping clock.
///
/// `then` can be slightly *later* than `now`: a thread reads the clock, is descheduled, and
/// meanwhile another stores a newer reading. Up to a minute of that counts as zero. The window is
/// kept small on purpose. Splitting the range evenly into past and future, as signed arithmetic
/// does, would make anything idle for 25 to 50 days look as if it had been updated just now.
pub fn millis_between(then: u32, now: u32) -> u32 {
    const SKEW: u32 = 60_000;
    let age = now.wrapping_sub(then);
    if age > u32::MAX - SKEW { 0 } else { age }
}

/// Gives a value its own cache line.
///
/// Without this, two upstreams' counters can share a line, and every update to one evicts the
/// other from all cores ("false sharing"). 128 rather than 64 because x86 prefetches lines in
/// pairs and Apple silicon uses 128-byte lines.
#[derive(Debug, Default)]
#[repr(align(128))]
pub struct CachePadded<T>(pub T);

impl<T> Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

/// A shared count of things in progress.
///
/// `Relaxed` throughout: the number is only compared with other numbers, and no other memory is
/// published through it. The total still cannot drift, since each `fetch_add` is atomic.
#[derive(Debug, Default)]
pub struct InFlight(CachePadded<AtomicUsize>);

impl InFlight {
    /// The current count.
    pub fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    /// Counts one more until the returned guard drops.
    ///
    /// The guard owns an `Arc` instead of borrowing, because it is moved into a response body
    /// that outlives the request handler.
    pub fn enter(self: &Arc<Self>) -> InFlightGuard {
        self.0.fetch_add(1, Ordering::Relaxed);
        InFlightGuard(Arc::clone(self))
    }
}

/// Holds one unit of an [`InFlight`] count. `Drop` is the only decrement, so early returns,
/// timeouts and client disconnects all release exactly once.
#[derive(Debug)]
pub struct InFlightGuard(Arc<InFlight>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_releases_exactly_once() {
        let count = Arc::new(InFlight::default());
        let (a, b) = (count.enter(), count.enter());
        assert_eq!(count.get(), 2);
        drop(a);
        assert_eq!(count.get(), 1);
        drop(b);
        assert_eq!(count.get(), 0);
    }

    #[test]
    fn clock_differences_handle_wraparound_skew_and_long_idling() {
        const DAY: u32 = 24 * 60 * 60 * 1_000;
        assert_eq!(millis_between(10, 25), 15);
        assert_eq!(millis_between(u32::MAX - 4, 5), 10);
        assert_eq!(millis_between(25, 10), 0);
        assert_eq!(millis_between(0, 40 * DAY), 40 * DAY);
    }

    #[test]
    fn padded_neighbours_do_not_share_a_line() {
        assert_eq!(size_of::<[CachePadded<AtomicUsize>; 2]>(), 256);
    }
}
