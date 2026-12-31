//! Lock-free round-robin.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::sync::CachePadded;

/// Hands out items in rotation.
///
/// `fetch_add` gives every caller a distinct ticket in one instruction, so N concurrent picks
/// are spread exactly evenly with no retry loop. `Relaxed` suffices: atomicity alone makes
/// tickets unique, and no other data depends on their order. On overflow the counter wraps,
/// which at worst repeats or skips a turn once every 2^64 requests.
#[derive(Debug, Default)]
pub struct RoundRobin {
    next: CachePadded<AtomicUsize>,
}

impl RoundRobin {
    pub(super) fn pick<'a, T>(&self, items: &'a [T]) -> Option<&'a T> {
        let ticket = self.next.fetch_add(1, Ordering::Relaxed);
        // checked_rem: an empty slice yields None instead of a division panic.
        items.get(ticket.checked_rem(items.len())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotates_in_order() {
        let rr = RoundRobin::default();
        let picks: Vec<_> = (0..5).filter_map(|_| rr.pick(&['a', 'b', 'c'])).collect();
        assert_eq!(picks, [&'a', &'b', &'c', &'a', &'b']);
    }

    #[test]
    fn empty_is_none() {
        assert_eq!(RoundRobin::default().pick::<u8>(&[]), None);
    }

    #[test]
    fn survives_wraparound() {
        let rr = RoundRobin {
            next: CachePadded(AtomicUsize::new(usize::MAX)),
        };
        assert!(rr.pick(&[1, 2, 3]).is_some());
        assert_eq!(rr.pick(&[1, 2, 3]), Some(&1));
    }

    #[test]
    fn concurrent_picks_are_exactly_even() {
        let rr = RoundRobin::default();
        let counts: [AtomicUsize; 4] = Default::default();
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    for _ in 0..1_000 {
                        rr.pick(&counts).unwrap().fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
        });
        assert!(counts.iter().all(|c| c.load(Ordering::Relaxed) == 2_000));
    }
}
