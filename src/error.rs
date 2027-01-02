//! Structured errors, and the single mapping from a proxy error to an HTTP status.

use std::io;
use std::path::PathBuf;
use std::time::Duration;

use hyper::StatusCode;

use crate::client::ClientError;

/// Why a configuration was rejected.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The file could not be read.
    #[error("cannot read {}: {source}", path.display())]
    Read {
        /// The file.
        path: PathBuf,
        /// The cause.
        source: io::Error,
    },
    /// The text is not TOML, or does not match the schema.
    #[error("{0}")]
    Parse(#[from] toml::de::Error),
    /// The text parses but does not make sense.
    #[error("{0}")]
    Invalid(String),
}

/// Why ballast answered a request itself instead of relaying an upstream response.
#[derive(Debug, thiserror::Error)]
pub enum ProxyError {
    /// `CONNECT` and other request forms a reverse proxy has no target for.
    #[error("unsupported request")]
    Unsupported,
    /// No route matches the path.
    #[error("no route")]
    NoRoute,
    /// The client's request body broke off.
    #[error("incomplete request body")]
    ClientAborted,
    /// The deadline passed while waiting for the client to send its request body.
    #[error("request body timed out")]
    ClientTimeout,
    /// The client used up its rate limit.
    #[error("rate limit exceeded")]
    RateLimited {
        /// Time until its next request would pass.
        retry_after: Duration,
    },
    /// `max_in_flight_requests` is reached.
    #[error("overloaded")]
    Overloaded,
    /// Every upstream of the pool is unhealthy or has an open circuit.
    #[error("no upstream available")]
    NoUpstream {
        /// Time until one may take traffic again, as far as that is known.
        retry_after: Duration,
    },
    /// The connection to the upstream could not be established.
    #[error("cannot connect to upstream")]
    Connect(#[source] ClientError),
    /// The upstream did not produce response headers in time.
    #[error("upstream timed out")]
    Timeout,
    /// The upstream connection failed after it was established.
    #[error("upstream request failed")]
    Upstream(#[source] ClientError),
    /// The upstream switched protocols although ballast never forwards an upgrade.
    #[error("invalid upstream response")]
    BadResponse,
}

/// A [`ProxyError`] without its details, for counting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(missing_docs)] // Named after the variants above.
pub enum Reason {
    Unsupported,
    NoRoute,
    ClientAborted,
    ClientTimeout,
    RateLimited,
    Overloaded,
    NoUpstream,
    Connect,
    Timeout,
    Upstream,
    BadResponse,
}

impl Reason {
    /// Every variant, in declaration order.
    pub const ALL: [Self; 11] = [
        Self::Unsupported,
        Self::NoRoute,
        Self::ClientAborted,
        Self::ClientTimeout,
        Self::RateLimited,
        Self::Overloaded,
        Self::NoUpstream,
        Self::Connect,
        Self::Timeout,
        Self::Upstream,
        Self::BadResponse,
    ];

    /// The metric label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Unsupported => "unsupported",
            Self::NoRoute => "no_route",
            Self::ClientAborted => "client_aborted",
            Self::ClientTimeout => "client_timeout",
            Self::RateLimited => "rate_limited",
            Self::Overloaded => "overloaded",
            Self::NoUpstream => "no_upstream",
            Self::Connect => "connect_failed",
            Self::Timeout => "upstream_timeout",
            Self::Upstream => "upstream_failed",
            Self::BadResponse => "bad_response",
        }
    }
}

impl ProxyError {
    /// Whether an upstream is to blame, as opposed to the client or ballast's own limits.
    pub fn is_upstream_failure(&self) -> bool {
        matches!(
            self,
            Self::Connect(_) | Self::Upstream(_) | Self::Timeout | Self::BadResponse
        )
    }

    /// What to count it as.
    pub fn reason(&self) -> Reason {
        match self {
            Self::Unsupported => Reason::Unsupported,
            Self::NoRoute => Reason::NoRoute,
            Self::ClientAborted => Reason::ClientAborted,
            Self::ClientTimeout => Reason::ClientTimeout,
            Self::RateLimited { .. } => Reason::RateLimited,
            Self::Overloaded => Reason::Overloaded,
            Self::NoUpstream { .. } => Reason::NoUpstream,
            Self::Connect(_) => Reason::Connect,
            Self::Timeout => Reason::Timeout,
            Self::Upstream(_) => Reason::Upstream,
            Self::BadResponse => Reason::BadResponse,
        }
    }

    /// The status sent to the client.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::Unsupported => StatusCode::NOT_IMPLEMENTED,
            Self::NoRoute => StatusCode::NOT_FOUND,
            Self::ClientAborted => StatusCode::BAD_REQUEST,
            Self::ClientTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::RateLimited { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::Overloaded | Self::NoUpstream { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::Connect(_) | Self::Upstream(_) | Self::BadResponse => StatusCode::BAD_GATEWAY,
            Self::Timeout => StatusCode::GATEWAY_TIMEOUT,
        }
    }

    /// The `Retry-After` value in seconds, for errors that pass with time. Rounded up, because a
    /// client that comes back a moment early is refused again.
    pub fn retry_after(&self) -> Option<u64> {
        let wait = match self {
            Self::RateLimited { retry_after } | Self::NoUpstream { retry_after } => *retry_after,
            Self::Overloaded => Duration::ZERO,
            _ => return None,
        };
        Some((wait.as_secs() + u64::from(wait.subsec_nanos() > 0)).max(1))
    }
}
