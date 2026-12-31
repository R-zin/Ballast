//! TOML schema and validation.
//!
//! Parsing and validation are separate on purpose: serde guarantees *shape*, [`Config::validate`]
//! guarantees *meaning* (referenced pools exist, limits are ones hyper accepts). Everything
//! downstream takes a validated `Config` and can stay free of defensive checks.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::Path;
use std::time::Duration;

use hyper::http::uri::{Authority, PathAndQuery};
use serde::{Deserialize, Deserializer};

use crate::error::ConfigError;
use crate::middleware::rate_limit::MIN_TRACKED_CLIENTS;

/// The smallest HTTP/1 buffer hyper accepts; it panics below this.
const MIN_BUFFER_BYTES: u32 = 8 * 1024;
/// HTTP/2 flow-control windows are 31-bit (RFC 9113 §6.9.1).
const MAX_WINDOW_BYTES: u32 = (1 << 31) - 1;

/// A complete configuration file.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Proxy listener.
    pub server: ServerConfig,
    /// Metrics and dashboard listener.
    pub admin: Option<AdminConfig>,
    /// Hot-reload behaviour.
    #[serde(default)]
    pub reload: ReloadConfig,
    /// Resource ceilings.
    #[serde(default)]
    pub limits: LimitsConfig,
    /// Per-client rate limiting; absent means off.
    pub rate_limit: Option<RateLimitConfig>,
    /// Groups of interchangeable upstreams.
    pub pools: Vec<PoolConfig>,
    /// Path-to-pool mapping.
    pub routes: Vec<RouteConfig>,
}

/// `[server]`
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Address for proxy traffic. Port 0 picks a free port.
    pub listen: SocketAddr,
    /// Deadline for receiving request headers; also closes idle HTTP/1.1 connections.
    #[serde(
        rename = "header_read_timeout_ms",
        deserialize_with = "millis",
        default = "default_header_read_timeout"
    )]
    pub header_read_timeout: Duration,
    /// How long shutdown waits for in-flight requests.
    #[serde(
        rename = "drain_timeout_ms",
        deserialize_with = "millis",
        default = "default_drain_timeout"
    )]
    pub drain_timeout: Duration,
}

/// `[admin]`
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminConfig {
    /// Address for metrics and the dashboard.
    pub listen: SocketAddr,
}

/// `[reload]`
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ReloadConfig {
    /// Config file polling interval; zero disables polling and leaves `SIGHUP`.
    #[serde(rename = "watch_interval_ms", deserialize_with = "millis")]
    pub watch_interval: Duration,
}

/// `[limits]`: fixed at startup, because they size semaphores and per-connection buffers.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LimitsConfig {
    /// Open client connections; the excess waits in the kernel backlog.
    pub max_connections: u32,
    /// Requests being proxied at once; the excess gets 503.
    pub max_in_flight_requests: u32,
    /// Buffer cap per HTTP/1 connection or HTTP/2 stream, per direction.
    pub max_buffer_bytes: u32,
    /// Concurrent HTTP/2 streams per client connection.
    pub h2_max_concurrent_streams: u32,
    /// HTTP/2 connection-level receive window.
    pub h2_connection_window_bytes: u32,
}

/// `[rate_limit]`
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitConfig {
    /// Master switch.
    pub enabled: bool,
    /// Sustained rate per client.
    pub requests_per_second: NonZeroU32,
    /// Bucket capacity.
    pub burst: NonZeroU32,
    /// Hard cap on tracked clients.
    pub max_tracked_clients: NonZeroU32,
    /// Idle time after which a bucket is dropped.
    #[serde(rename = "idle_ttl_ms", deserialize_with = "millis")]
    pub idle_ttl: Duration,
}

/// `[[pools]]`
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolConfig {
    /// Name that routes refer to.
    pub name: String,
    /// Selection algorithm.
    #[serde(default)]
    pub balancer: BalancerKind,
    /// EWMA time constant.
    #[serde(
        rename = "ewma_decay_ms",
        deserialize_with = "millis",
        default = "default_ewma_decay"
    )]
    pub ewma_decay: Duration,
    /// Protocol spoken to the upstreams.
    #[serde(default)]
    pub protocol: Protocol,
    /// TCP connect deadline.
    #[serde(
        rename = "connect_timeout_ms",
        deserialize_with = "millis",
        default = "default_connect_timeout"
    )]
    pub connect_timeout: Duration,
    /// Deadline from sending the request to receiving response headers.
    #[serde(
        rename = "response_timeout_ms",
        deserialize_with = "millis",
        default = "default_response_timeout"
    )]
    pub response_timeout: Duration,
    /// Idle connections kept per upstream.
    #[serde(default = "default_max_idle_connections")]
    pub max_idle_connections: usize,
    /// `host:port` of each upstream.
    #[serde(deserialize_with = "authorities")]
    pub upstreams: Vec<Authority>,
    /// Active health checks; absent means upstreams are assumed healthy.
    pub health_check: Option<HealthCheckConfig>,
    /// Circuit breaking; absent means off.
    pub circuit_breaker: Option<CircuitBreakerConfig>,
}

/// `balancer = "..."`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BalancerKind {
    /// Equal rotation.
    #[default]
    RoundRobin,
    /// Fewest requests in flight.
    LeastConnections,
    /// Lowest decayed latency × load.
    Ewma,
}

/// `protocol = "..."`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    /// HTTP/1.1 with keep-alive.
    #[default]
    Http1,
    /// Cleartext HTTP/2 with prior knowledge.
    Http2,
}

/// `[pools.health_check]`
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthCheckConfig {
    /// Path to probe.
    pub path: String,
    /// Time between probes.
    #[serde(rename = "interval_ms", deserialize_with = "millis")]
    pub interval: Duration,
    /// Deadline per probe.
    #[serde(rename = "timeout_ms", deserialize_with = "millis")]
    pub timeout: Duration,
    /// Consecutive successes before an upstream rejoins.
    pub healthy_threshold: NonZeroU32,
    /// Consecutive failures before an upstream is removed.
    pub unhealthy_threshold: NonZeroU32,
}

/// `[pools.circuit_breaker]`
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerConfig {
    /// Consecutive failures that open the circuit.
    pub failure_threshold: NonZeroU32,
    /// Time spent open before probing.
    #[serde(rename = "open_ms", deserialize_with = "millis")]
    pub open: Duration,
    /// Successful probes needed to close again.
    pub half_open_probes: NonZeroU32,
}

/// `[[routes]]`
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    /// Matches this path and everything below it, on whole segments.
    pub path_prefix: String,
    /// Target pool name.
    pub pool: String,
    /// Overrides the pool's response timeout.
    #[serde(
        rename = "response_timeout_ms",
        deserialize_with = "some_millis",
        default
    )]
    pub response_timeout: Option<Duration>,
}

impl Default for ReloadConfig {
    fn default() -> Self {
        Self {
            watch_interval: Duration::from_secs(2),
        }
    }
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_connections: 10_000,
            max_in_flight_requests: 4_096,
            max_buffer_bytes: 64 * 1024,
            h2_max_concurrent_streams: 128,
            h2_connection_window_bytes: 256 * 1024,
        }
    }
}

fn default_header_read_timeout() -> Duration {
    Duration::from_secs(10)
}
fn default_drain_timeout() -> Duration {
    Duration::from_secs(15)
}
fn default_ewma_decay() -> Duration {
    Duration::from_secs(10)
}
fn default_connect_timeout() -> Duration {
    Duration::from_secs(1)
}
fn default_response_timeout() -> Duration {
    Duration::from_secs(5)
}
fn default_max_idle_connections() -> usize {
    128
}

fn millis<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    u64::deserialize(d).map(Duration::from_millis)
}

fn some_millis<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    millis(d).map(Some)
}

fn authorities<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Authority>, D::Error> {
    Vec::<String>::deserialize(d)?
        .into_iter()
        .map(|s| {
            let authority: Authority = s
                .parse()
                .map_err(|e| serde::de::Error::custom(format!("upstream {s:?}: {e}")))?;
            if authority.port_u16().is_none()
                || authority.host().is_empty()
                || authority.as_str().contains('@')
            {
                return Err(serde::de::Error::custom(format!(
                    "upstream {s:?} must be host:port"
                )));
            }
            Ok(authority)
        })
        .collect()
}

impl Config {
    /// Reads, parses and validates a file.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse(&text)
    }

    /// Parses and validates TOML text.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    /// Logs settings that this version accepts but does not act on yet, so that nobody relies
    /// on something that is not there.
    pub fn warn_unenforced(&self) {
        let mut settings = Vec::new();
        if self.admin.is_some() {
            settings.push("admin");
        }
        if !settings.is_empty() {
            tracing::warn!(?settings, "not implemented yet, ignored");
        }
    }

    fn validate(&self) -> Result<(), ConfigError> {
        let limits = &self.limits;
        for (name, value) in [
            ("max_connections", limits.max_connections),
            ("max_in_flight_requests", limits.max_in_flight_requests),
            (
                "h2_max_concurrent_streams",
                limits.h2_max_concurrent_streams,
            ),
        ] {
            ensure(value > 0, || format!("limits.{name} must be at least 1"))?;
        }
        for (name, value) in [
            ("max_buffer_bytes", limits.max_buffer_bytes),
            (
                "h2_connection_window_bytes",
                limits.h2_connection_window_bytes,
            ),
        ] {
            ensure(
                (MIN_BUFFER_BYTES..=MAX_WINDOW_BYTES).contains(&value),
                || format!("limits.{name} must be {MIN_BUFFER_BYTES}..={MAX_WINDOW_BYTES}"),
            )?;
        }
        positive(
            "server.header_read_timeout_ms",
            self.server.header_read_timeout,
        )?;

        if let Some(rl) = &self.rate_limit {
            ensure(rl.max_tracked_clients.get() >= MIN_TRACKED_CLIENTS, || {
                format!("rate_limit.max_tracked_clients must be at least {MIN_TRACKED_CLIENTS}")
            })?;
            // A bucket that has been idle this long is full again, so dropping it loses nothing.
            // A shorter TTL would hand clients a fresh burst early.
            let refill = Duration::from_secs_f64(
                f64::from(rl.burst.get()) / f64::from(rl.requests_per_second.get()),
            );
            ensure(rl.idle_ttl >= refill, || {
                format!(
                    "rate_limit.idle_ttl_ms must be at least burst / requests_per_second ({} ms)",
                    refill.as_millis()
                )
            })?;
        }

        ensure(!self.pools.is_empty(), || "no pools defined".into())?;
        let mut names = HashSet::new();
        for pool in &self.pools {
            ensure(names.insert(pool.name.as_str()), || {
                format!("duplicate pool {:?}", pool.name)
            })?;
            pool.validate()?;
        }

        ensure(!self.routes.is_empty(), || "no routes defined".into())?;
        let mut prefixes = HashSet::new();
        for route in &self.routes {
            let prefix = route.path_prefix.as_str();
            ensure(
                prefix == "/" || (prefix.starts_with('/') && !prefix.ends_with('/')),
                || format!("route {prefix:?} must start with '/' and not end with one"),
            )?;
            ensure(prefixes.insert(prefix), || {
                format!("duplicate route {prefix:?}")
            })?;
            ensure(names.contains(route.pool.as_str()), || {
                format!("route {prefix:?} uses unknown pool {:?}", route.pool)
            })?;
            if let Some(timeout) = route.response_timeout {
                positive(&format!("route {prefix:?} response_timeout_ms"), timeout)?;
            }
        }
        Ok(())
    }
}

impl PoolConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        let name = &self.name;
        ensure(!self.upstreams.is_empty(), || {
            format!("pool {name:?} has no upstreams")
        })?;
        let mut seen = HashSet::new();
        for upstream in &self.upstreams {
            ensure(seen.insert(upstream), || {
                format!("pool {name:?} lists {upstream} twice")
            })?;
        }
        positive(&format!("pool {name:?} ewma_decay_ms"), self.ewma_decay)?;
        positive(
            &format!("pool {name:?} connect_timeout_ms"),
            self.connect_timeout,
        )?;
        positive(
            &format!("pool {name:?} response_timeout_ms"),
            self.response_timeout,
        )?;
        if let Some(check) = &self.health_check {
            ensure(
                check.path.starts_with('/') && check.path.parse::<PathAndQuery>().is_ok(),
                || format!("pool {name:?} health_check.path must be a path starting with '/'"),
            )?;
            positive(
                &format!("pool {name:?} health_check.interval_ms"),
                check.interval,
            )?;
            positive(
                &format!("pool {name:?} health_check.timeout_ms"),
                check.timeout,
            )?;
        }
        if let Some(breaker) = &self.circuit_breaker {
            ensure(
                breaker.half_open_probes.get() <= u32::from(u16::MAX),
                || format!("pool {name:?} circuit_breaker.half_open_probes must be at most 65535"),
            )?;
            positive(
                &format!("pool {name:?} circuit_breaker.open_ms"),
                breaker.open,
            )?;
        }
        Ok(())
    }
}

fn ensure(ok: bool, message: impl FnOnce() -> String) -> Result<(), ConfigError> {
    if ok {
        Ok(())
    } else {
        Err(ConfigError::Invalid(message()))
    }
}

fn positive(name: &str, value: Duration) -> Result<(), ConfigError> {
    ensure(!value.is_zero(), || format!("{name} must be at least 1"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
        [server]
        listen = "127.0.0.1:0"
        [[pools]]
        name = "a"
        upstreams = ["127.0.0.1:9001"]
        [[routes]]
        path_prefix = "/"
        pool = "a"
    "#;

    fn error(text: &str) -> String {
        Config::parse(text).unwrap_err().to_string()
    }

    #[test]
    fn shipped_sample_is_valid() {
        let config = Config::parse(include_str!("../ballast.toml")).unwrap();
        assert_eq!(config.pools.len(), 2);
        assert_eq!(config.pools[0].balancer, BalancerKind::Ewma);
        assert_eq!(
            config.routes[1].response_timeout,
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn minimal_config_uses_defaults() {
        let config = Config::parse(MINIMAL).unwrap();
        assert_eq!(config.limits, LimitsConfig::default());
        assert_eq!(config.pools[0].balancer, BalancerKind::RoundRobin);
    }

    #[test]
    fn mistakes_are_rejected_with_a_reason() {
        let cases = [
            (
                MINIMAL.replace("listen =", "lisen ="),
                "unknown field `lisen`",
            ),
            (
                MINIMAL.replace(r#"pool = "a""#, r#"pool = "b""#),
                "unknown pool",
            ),
            (
                MINIMAL.replace(r#""127.0.0.1:9001""#, ""),
                "has no upstreams",
            ),
            (
                MINIMAL.replace("127.0.0.1:9001", "127.0.0.1"),
                "must be host:port",
            ),
            (
                MINIMAL.replace(r#""127.0.0.1:9001""#, r#""h:1", "h:1""#),
                "twice",
            ),
            (
                MINIMAL.replace(r#"path_prefix = "/""#, r#"path_prefix = "/x/""#),
                "must start with",
            ),
            (
                format!("{MINIMAL}\n[limits]\nmax_buffer_bytes = 100"),
                "max_buffer_bytes",
            ),
            (
                format!("{MINIMAL}\n[limits]\nmax_connections = 0"),
                "at least 1",
            ),
            (
                format!(
                    "{MINIMAL}\n[rate_limit]\nenabled = true\nrequests_per_second = 1\nburst = 10\n\
                     max_tracked_clients = 1024\nidle_ttl_ms = 5000"
                ),
                "10000 ms",
            ),
            (
                format!(
                    "{MINIMAL}\n[rate_limit]\nenabled = true\nrequests_per_second = 1\nburst = 1\n\
                     max_tracked_clients = 10\nidle_ttl_ms = 5000"
                ),
                "at least 1024",
            ),
        ];
        for (text, expected) in cases {
            let message = error(&text);
            assert!(
                message.contains(expected),
                "{expected:?} not in {message:?}"
            );
        }
    }
}
