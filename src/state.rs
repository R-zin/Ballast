//! Process-wide shared state and the immutable routing snapshot inside it.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use tokio::sync::{Notify, Semaphore};

use crate::balancer::Balancer;
use crate::config::{Config, HealthCheckConfig, RateLimitConfig};
use crate::error::ProxyError;
use crate::metrics::Metrics;
use crate::metrics::sampler::Stats;
use crate::middleware::rate_limit::RateLimiter;
use crate::sync::{micros, millis};
use crate::upstream::{Admitted, Upstream};

/// State shared by every task, behind one `Arc`.
#[derive(Debug)]
pub struct AppState {
    snapshot: ArcSwap<Snapshot>,
    /// Admission control. Sized once at startup.
    pub admission: Arc<Semaphore>,
    admission_slots: usize,
    /// Token buckets. Outlives reloads, so an edited config does not refill everyone's bucket.
    pub limiter: RateLimiter,
    /// Counters, written by the request path.
    pub metrics: Metrics,
    /// The latest digest of the counters, replaced once per second if there is an admin listener.
    pub stats: ArcSwap<Stats>,
    /// Signalled after each reload. Has one consumer, the health check supervisor.
    pub reloaded: Notify,
}

/// Everything derived from one version of the config. Never mutated: a reload builds a new one
/// and swaps the pointer, so a request sees entirely the old routing or entirely the new.
#[derive(Debug)]
struct Snapshot {
    config: Config,
    /// Longest prefix first, so the first match is the most specific.
    routes: Vec<Route>,
    pools: Vec<Arc<Pool>>,
}

#[derive(Debug)]
struct Route {
    prefix: String,
    response_timeout: Duration,
    pool: Arc<Pool>,
}

#[derive(Debug)]
struct Pool {
    name: String,
    max_retries: u32,
    balancer: Balancer,
    upstreams: Vec<Arc<Upstream>>,
}

/// Where one request goes.
#[derive(Debug)]
pub struct Target {
    /// The chosen upstream.
    pub upstream: Arc<Upstream>,
    /// Its circuit breaker's consent, waiting for the outcome.
    pub admitted: Admitted,
    /// Deadline for its response headers.
    pub response_timeout: Duration,
    /// How often the request may be retried, if it is one that can be.
    pub max_retries: u32,
}

impl AppState {
    /// Builds the initial state from a validated config.
    pub fn new(config: Config) -> Self {
        let slots = (config.limits.max_in_flight_requests as usize).min(Semaphore::MAX_PERMITS);
        Self {
            admission: Arc::new(Semaphore::new(slots)),
            admission_slots: slots,
            limiter: RateLimiter::default(),
            metrics: Metrics::default(),
            stats: ArcSwap::default(),
            reloaded: Notify::new(),
            snapshot: ArcSwap::from_pointee(Snapshot::build(config, None)),
        }
    }

    /// Routes a path and picks an upstream other than those already `tried`.
    ///
    /// Synchronous by design. The `ArcSwap` guard lives only inside this function, so it is never
    /// held across an `.await`, and a slow request does not keep an outdated snapshot alive.
    pub fn select(&self, path: &str, tried: &[Arc<Upstream>]) -> Result<Target, ProxyError> {
        let snapshot = self.snapshot.load();
        let route = snapshot
            .routes
            .iter()
            .find(|r| prefix_matches(&r.prefix, path))
            .ok_or(ProxyError::NoRoute)?;
        let (upstream, admitted) = route.pool.select(tried, millis())?;
        Ok(Target {
            upstream: Arc::clone(upstream),
            admitted,
            response_timeout: route.response_timeout,
            max_retries: route.pool.max_retries,
        })
    }

    /// Charges a request to a client's rate limit.
    pub fn check_rate(&self, client: IpAddr) -> Result<(), ProxyError> {
        match self.rate_limit() {
            Some(config) => self
                .limiter
                .check(client, micros(), &config)
                .map_err(|retry_after| ProxyError::RateLimited { retry_after }),
            None => Ok(()),
        }
    }

    /// The current rate limit, unless it is absent or disabled.
    pub fn rate_limit(&self) -> Option<RateLimitConfig> {
        let snapshot = self.snapshot.load();
        snapshot.config.rate_limit.filter(|c| c.enabled)
    }

    /// Every upstream with its pool's name and health check.
    pub fn upstreams(&self) -> Vec<(String, Option<HealthCheckConfig>, Arc<Upstream>)> {
        let snapshot = self.snapshot.load();
        let checks = snapshot.config.pools.iter().map(|p| &p.health_check);
        snapshot
            .pools
            .iter()
            .zip(checks)
            .flat_map(|(pool, check)| {
                pool.upstreams
                    .iter()
                    .map(move |u| (pool.name.clone(), check.clone(), Arc::clone(u)))
            })
            .collect()
    }

    /// Requests being proxied right now: the admission slots in use.
    pub fn in_flight(&self) -> usize {
        self.admission_slots
            .saturating_sub(self.admission.available_permits())
    }

    /// The config file polling interval, fixed at startup.
    pub fn watch_interval(&self) -> Duration {
        self.snapshot.load().config.reload.watch_interval
    }

    /// Publishes a new config. Call from one task only: two concurrent reloads would each build
    /// on the same predecessor, and one would be lost.
    ///
    /// Returns the settings that differ but need a restart; those keep their old values.
    pub fn reload(&self, mut config: Config) -> Vec<&'static str> {
        let old = self.snapshot.load_full();
        let mut ignored = Vec::new();
        if config.server != old.config.server {
            ignored.push("[server]");
        }
        if config.admin != old.config.admin {
            ignored.push("[admin]");
        }
        if config.reload != old.config.reload {
            ignored.push("[reload]");
        }
        if config.limits != old.config.limits {
            ignored.push("[limits]");
        }
        config.server.clone_from(&old.config.server);
        config.admin.clone_from(&old.config.admin);
        config.reload.clone_from(&old.config.reload);
        config.limits.clone_from(&old.config.limits);
        self.snapshot
            .store(Arc::new(Snapshot::build(config, Some(&old))));
        self.reloaded.notify_one();
        ignored
    }
}

impl Pool {
    fn select(
        &self,
        tried: &[Arc<Upstream>],
        now: u32,
    ) -> Result<(&Arc<Upstream>, Admitted), ProxyError> {
        // Circuits due for a probe go first, past the balancer. Its scores remember the failures
        // that opened the circuit, so EWMA would not pick such an upstream until long after it has
        // recovered. The detour is limited to `half_open_probes` requests at a time, and a retry
        // does not take it: that request has met one failing upstream already.
        if tried.is_empty() {
            for upstream in &self.upstreams {
                if let Some(admitted) = upstream.admit_probe(now) {
                    return Ok((upstream, admitted));
                }
            }
        }
        // `admit` fails only if the circuit opened after `pick` looked at it, and then `pick` will
        // not return it again, so one attempt per upstream suffices.
        for _ in &self.upstreams {
            let Some(upstream) = self.balancer.pick(&self.upstreams, tried, now) else {
                break;
            };
            if let Some(admitted) = upstream.admit() {
                return Ok((upstream, admitted));
            }
        }
        // Failing health checks give no hint about when to come back; open circuits do.
        let retry_after = self.upstreams.iter().filter_map(|u| u.retry_in(now)).min();
        Err(ProxyError::NoUpstream {
            retry_after: retry_after.unwrap_or_default(),
        })
    }
}

impl Snapshot {
    fn build(config: Config, previous: Option<&Self>) -> Self {
        let pools: Vec<Arc<Pool>> = config
            .pools
            .iter()
            .map(|pool| {
                let old = previous.and_then(|p| p.pools.iter().find(|o| o.name == pool.name));
                let upstreams: Vec<_> = pool
                    .upstreams
                    .iter()
                    .map(|address| {
                        let old =
                            old.and_then(|o| o.upstreams.iter().find(|u| u.address == *address));
                        Arc::new(Upstream::new(
                            address.clone(),
                            pool,
                            &config.limits,
                            old.map(Arc::as_ref),
                        ))
                    })
                    .collect();
                Arc::new(Pool {
                    name: pool.name.clone(),
                    // Every try goes to a different upstream, so there can be no more than that.
                    max_retries: pool
                        .max_retries
                        .min((upstreams.len() as u32).saturating_sub(1)),
                    balancer: Balancer::new(pool.balancer),
                    upstreams,
                })
            })
            .collect();

        let mut routes: Vec<Route> = config
            .routes
            .iter()
            .filter_map(|route| {
                // Validation guarantees the pool exists.
                let index = config.pools.iter().position(|p| p.name == route.pool)?;
                Some(Route {
                    prefix: route.path_prefix.clone(),
                    response_timeout: route
                        .response_timeout
                        .unwrap_or(config.pools.get(index)?.response_timeout),
                    pool: Arc::clone(pools.get(index)?),
                })
            })
            .collect();
        routes.sort_by_key(|r| std::cmp::Reverse(r.prefix.len()));

        Self {
            config,
            routes,
            pools,
        }
    }
}

/// Matches whole segments: `/api` covers `/api` and `/api/x`, not `/apix`.
fn prefix_matches(prefix: &str, path: &str) -> bool {
    prefix == "/"
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(pool_extra: &str, upstreams: &str) -> Config {
        Config::parse(&format!(
            r#"
            [server]
            listen = "127.0.0.1:0"
            [[pools]]
            name = "a"
            {pool_extra}
            upstreams = [{upstreams}]
            [[routes]]
            path_prefix = "/"
            pool = "a"
            [[routes]]
            path_prefix = "/slow"
            pool = "a"
            response_timeout_ms = 9000
            "#
        ))
        .unwrap()
    }

    #[test]
    fn prefixes_match_whole_segments() {
        assert!(prefix_matches("/", "/anything"));
        assert!(prefix_matches("/api", "/api"));
        assert!(prefix_matches("/api", "/api/v1"));
        assert!(!prefix_matches("/api", "/apiary"));
        assert!(!prefix_matches("/api", "/"));
    }

    #[tokio::test]
    async fn most_specific_route_wins_regardless_of_file_order() {
        let state = AppState::new(config("", r#""h:1""#));
        let timeout = |path| state.select(path, &[]).unwrap().response_timeout;
        assert_eq!(timeout("/slow/x"), Duration::from_secs(9));
        assert_eq!(timeout("/other"), Duration::from_secs(5));
    }

    #[tokio::test]
    async fn reload_keeps_live_counts_of_surviving_upstreams() {
        let state = AppState::new(config("", r#""h:1""#));
        let guard = state.select("/", &[]).unwrap().upstream.in_flight.enter();

        // Even a change that forces a new client must not lose the count.
        state.reload(config("connect_timeout_ms = 7", r#""h:1""#));
        let upstream = state.select("/", &[]).unwrap().upstream;
        assert_eq!(upstream.in_flight.get(), 1);
        drop(guard);
        assert_eq!(upstream.in_flight.get(), 0);
    }

    #[tokio::test]
    async fn reload_reports_and_ignores_restart_only_settings() {
        let state = AppState::new(config("", r#""h:1""#));
        let mut new = config("", r#""h:2""#);
        new.limits.max_connections = 1;
        assert_eq!(state.reload(new), ["[limits]"]);
        assert_eq!(state.select("/", &[]).unwrap().upstream.address, "h:2");
        // Reported again next time, because the running value is still the old one.
        let mut new = config("", r#""h:2""#);
        new.limits.max_connections = 1;
        assert_eq!(state.reload(new), ["[limits]"]);
    }
}
