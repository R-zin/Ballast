//! Bounded per-client token buckets.
//!
//! Clients are spread over a fixed number of shards, each a `std` mutex around a map. The critical
//! section is one hash lookup and a little arithmetic and never crosses an `.await`, so a blocking
//! mutex is cheaper than an async one, and with this many shards two cores rarely meet.
//!
//! Memory is bounded by construction: a shard at capacity stops adding clients. TTL eviction then
//! makes room again.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::watch;

use crate::config::RateLimitConfig;
use crate::shutdown_requested;
use crate::state::AppState;
use crate::sync::{CachePadded, micros};

const SHARDS: usize = 64;

/// The lowest accepted `max_tracked_clients`. Hashing spreads clients unevenly, so with only a few
/// slots per shard some would overflow long before the table as a whole is full.
pub const MIN_TRACKED_CLIENTS: u32 = 1_024;

/// Token buckets for all clients.
#[derive(Debug)]
pub struct RateLimiter {
    shards: Box<[CachePadded<Mutex<Shard>>]>,
    /// Randomly keyed, so clients cannot choose addresses that all land in one shard. The maps
    /// inside use hashers of their own: reusing this one would put keys that already share some
    /// hash bits into the same few slots.
    hasher: RandomState,
}

#[derive(Debug)]
struct Shard {
    clients: HashMap<ClientKey, Bucket>,
    /// Shared by every client that does not fit.
    ///
    /// The alternatives are worse. Evicting a live entry would let an attacker with many addresses
    /// reset its own buckets by flushing the table. Admitting untracked clients freely would switch
    /// the limiter off exactly when it is needed. This way tracked clients notice nothing, and the
    /// others share one allowance per shard.
    overflow: Bucket,
}

/// What counts as one client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ClientKey {
    V4([u8; 4]),
    /// The /64 prefix. A single IPv6 subscriber usually controls a whole /64, so keying on full
    /// addresses would hand out 2^64 buckets each.
    V6([u8; 8]),
}

impl From<IpAddr> for ClientKey {
    fn from(address: IpAddr) -> Self {
        // An IPv4 client on a dual-stack socket appears as ::ffff:a.b.c.d. Without
        // canonicalization, all of IPv4 would share a single /64.
        match address.to_canonical() {
            IpAddr::V4(v4) => Self::V4(v4.octets()),
            IpAddr::V6(v6) => {
                let [a, b, c, d, e, f, g, h, ..] = v6.octets();
                Self::V6([a, b, c, d, e, f, g, h])
            }
        }
    }
}

/// One token bucket, refilled lazily whenever it is looked at.
#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    /// Microseconds on the process clock.
    updated: u64,
}

impl Bucket {
    /// Infinitely many tokens, which the next `take` clamps to whatever `burst` is then.
    const FULL: Self = Self {
        tokens: f64::INFINITY,
        updated: 0,
    };

    /// Takes a token, or says how long until there is one.
    fn take(&mut self, now: u64, config: &RateLimitConfig) -> Result<(), Duration> {
        let rate = f64::from(config.requests_per_second.get());
        let elapsed = Duration::from_micros(now.saturating_sub(self.updated)).as_secs_f64();
        self.tokens = (self.tokens + elapsed * rate).min(f64::from(config.burst.get()));
        // `max`: a thread that waited for the lock may hold an older reading of the clock.
        self.updated = self.updated.max(now);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else {
            Err(Duration::from_secs_f64((1.0 - self.tokens) / rate))
        }
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        let shard = || {
            CachePadded(Mutex::new(Shard {
                clients: HashMap::new(),
                overflow: Bucket::FULL,
            }))
        };
        Self {
            shards: std::iter::repeat_with(shard).take(SHARDS).collect(),
            hasher: RandomState::new(),
        }
    }
}

impl RateLimiter {
    /// Charges one request to `client`. The error is the time until the next one would pass.
    /// `now` is [`micros`].
    pub fn check(
        &self,
        client: IpAddr,
        now: u64,
        config: &RateLimitConfig,
    ) -> Result<(), Duration> {
        let key = ClientKey::from(client);
        let index = self.hasher.hash_one(key) as usize % SHARDS;
        let Some(shard) = self.shards.get(index) else {
            return Ok(()); // Unreachable: the index is reduced modulo the length.
        };
        let mut shard = lock(shard);
        let Shard { clients, overflow } = &mut *shard;
        let has_room = clients.len() < config.max_tracked_clients.get() as usize / SHARDS;
        let bucket = match clients.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) if has_room => entry.insert(Bucket::FULL),
            Entry::Vacant(_) => overflow,
        };
        bucket.take(now, config)
    }

    /// Forgets clients idle for `ttl` or longer.
    ///
    /// This loses nothing: validation requires the TTL to cover a complete refill, so an evicted
    /// bucket was full, and a full bucket is the same as no bucket. Shards are locked one at a
    /// time, so requests wait for at most one shard's scan.
    pub fn sweep(&self, now: u64, ttl: Duration) {
        let ttl = u64::try_from(ttl.as_micros()).unwrap_or(u64::MAX);
        for shard in &self.shards {
            lock(shard)
                .clients
                .retain(|_, bucket| now.saturating_sub(bucket.updated) < ttl);
        }
    }

    /// Clients currently tracked.
    pub fn tracked(&self) -> usize {
        self.shards.iter().map(|s| lock(s).clients.len()).sum()
    }
}

/// Ignores poisoning. No code path panics while holding the lock, and if one did, the worst result
/// would be a slightly wrong token count, which is better than failing every later request.
fn lock(shard: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    shard.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sweeps the table until shutdown.
pub async fn sweep_forever(state: Arc<AppState>, mut shutdown: watch::Receiver<bool>) {
    const DISABLED: Duration = Duration::from_secs(60);
    loop {
        // Read every time, since a reload can change it. While limiting is off, leftover entries
        // still have to go.
        let ttl = state.rate_limit().map_or(DISABLED, |c| c.idle_ttl);
        let pause = (ttl / 2).clamp(Duration::from_millis(50), Duration::from_secs(60));
        tokio::select! {
            () = shutdown_requested(&mut shutdown) => return,
            () = tokio::time::sleep(pause) => state.limiter.sweep(micros(), ttl),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::num::NonZeroU32;

    const SECOND: u64 = 1_000_000;

    fn config(rate: u32, burst: u32) -> RateLimitConfig {
        RateLimitConfig {
            enabled: true,
            requests_per_second: NonZeroU32::new(rate).unwrap(),
            burst: NonZeroU32::new(burst).unwrap(),
            max_tracked_clients: NonZeroU32::new(MIN_TRACKED_CLIENTS).unwrap(),
            idle_ttl: Duration::from_secs(10),
        }
    }

    fn v4(n: u32) -> IpAddr {
        Ipv4Addr::from_bits(n).into()
    }

    /// How many of `n` immediate requests pass.
    fn passed(limiter: &RateLimiter, ip: IpAddr, now: u64, c: &RateLimitConfig, n: usize) -> usize {
        (0..n).filter(|_| limiter.check(ip, now, c).is_ok()).count()
    }

    #[test]
    fn allows_a_burst_then_the_sustained_rate() {
        let (limiter, c) = (RateLimiter::default(), config(10, 5));
        assert_eq!(passed(&limiter, v4(1), 0, &c, 20), 5);
        let wait = limiter.check(v4(1), 0, &c).unwrap_err();
        assert!((wait.as_secs_f64() - 0.1).abs() < 1e-9);
        // Half a second refills exactly the burst; a long pause never exceeds it.
        assert_eq!(passed(&limiter, v4(1), SECOND / 2, &c, 20), 5);
        assert_eq!(passed(&limiter, v4(1), 100 * SECOND, &c, 20), 5);
    }

    #[test]
    fn clients_are_independent_and_ipv6_counts_per_64_prefix() {
        let (limiter, c) = (RateLimiter::default(), config(1, 1));
        let v6 = |s: &str| IpAddr::from(s.parse::<Ipv6Addr>().unwrap());
        assert!(limiter.check(v4(1), 0, &c).is_ok());
        assert!(limiter.check(v4(2), 0, &c).is_ok());
        assert!(limiter.check(v6("2001:db8::1"), 0, &c).is_ok());
        assert!(limiter.check(v6("2001:db8::ffff:2"), 0, &c).is_err());
        assert!(limiter.check(v6("2001:db8:0:1::1"), 0, &c).is_ok());
        // The same IPv4 client seen through a dual-stack socket.
        assert!(limiter.check(v6("::ffff:0.0.0.1"), 0, &c).is_err());
        assert!(limiter.check(v6("::ffff:0.0.0.3"), 0, &c).is_ok());
    }

    #[test]
    fn a_flood_of_addresses_is_bounded_and_does_not_touch_tracked_clients() {
        let (limiter, c) = (RateLimiter::default(), config(1, 10));
        let regular = v4(u32::MAX);
        assert_eq!(passed(&limiter, regular, 0, &c, 4), 4);

        let admitted = (0..200_000)
            .filter(|n| limiter.check(v4(*n), 0, &c).is_ok())
            .count();
        assert!(limiter.tracked() <= MIN_TRACKED_CLIENTS as usize);
        // Tracked newcomers get one each, and each shard's overflow bucket adds one burst.
        assert!(admitted <= MIN_TRACKED_CLIENTS as usize + SHARDS * 10);
        // The flood neither evicted the regular client, resetting it, nor used up its tokens.
        assert_eq!(passed(&limiter, regular, 0, &c, 20), 6);

        limiter.sweep(10 * SECOND, c.idle_ttl);
        assert_eq!(limiter.tracked(), 0);
        assert!(limiter.check(v4(5), 10 * SECOND, &c).is_ok());
        assert_eq!(limiter.tracked(), 1);
    }

    #[test]
    fn sweeping_spares_clients_that_are_still_being_refused() {
        let (limiter, c) = (RateLimiter::default(), config(1, 10));
        passed(&limiter, v4(1), 0, &c, 10);
        for second in 1..30 {
            passed(&limiter, v4(1), second * SECOND, &c, 5);
            limiter.sweep(second * SECOND, c.idle_ttl);
            assert_eq!(limiter.tracked(), 1);
        }
    }

    #[test]
    fn reloaded_settings_apply_to_existing_buckets() {
        let limiter = RateLimiter::default();
        assert!(limiter.check(v4(1), 0, &config(1, 100)).is_ok());
        assert_eq!(passed(&limiter, v4(1), 0, &config(1, 3), 10), 3);
    }

    #[test]
    fn exact_under_contention() {
        let (limiter, c) = (RateLimiter::default(), config(1, 500));
        let total: usize = std::thread::scope(|s| {
            let threads: Vec<_> = (0..8)
                .map(|_| s.spawn(|| passed(&limiter, v4(1), 0, &c, 500)))
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).sum()
        });
        assert_eq!(total, 500);
    }
}
