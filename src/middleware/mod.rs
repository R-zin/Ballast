//! Admission control: bounded per-client rate limiting and per-upstream circuit breaking.

pub mod circuit_breaker;
pub mod rate_limit;
