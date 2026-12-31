//! Structured errors, and the single mapping from a proxy error to an HTTP status.

use std::io;
use std::path::PathBuf;

use hyper::StatusCode;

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
    /// `max_in_flight_requests` is reached.
    #[error("overloaded")]
    Overloaded,
    /// The pool has no upstream that may take traffic.
    #[error("no upstream available")]
    NoUpstream,
    /// The connection to the upstream could not be established.
    #[error("cannot connect to upstream")]
    Connect(#[source] hyper_util::client::legacy::Error),
    /// The upstream did not produce response headers in time.
    #[error("upstream timed out")]
    Timeout,
    /// The upstream connection failed after it was established.
    #[error("upstream request failed")]
    Upstream(#[source] hyper_util::client::legacy::Error),
    /// The upstream switched protocols although ballast never forwards an upgrade.
    #[error("invalid upstream response")]
    BadResponse,
}

impl ProxyError {
    /// The status sent to the client.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::Unsupported => StatusCode::NOT_IMPLEMENTED,
            Self::NoRoute => StatusCode::NOT_FOUND,
            Self::ClientAborted => StatusCode::BAD_REQUEST,
            Self::ClientTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::Overloaded | Self::NoUpstream => StatusCode::SERVICE_UNAVAILABLE,
            Self::Connect(_) | Self::Upstream(_) | Self::BadResponse => StatusCode::BAD_GATEWAY,
            Self::Timeout => StatusCode::GATEWAY_TIMEOUT,
        }
    }
}
