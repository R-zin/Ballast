//! Adaptive Layer-7 reverse proxy and load balancer.
//!
//! The library/binary split lets integration tests run a real proxy in-process on an ephemeral
//! port. See `docs/ARCHITECTURE.md` for the concurrency model and memory bounds.

pub mod balancer;
pub mod config;
pub mod dashboard;
pub mod error;
pub mod health;
pub mod metrics;
pub mod middleware;
pub mod proxy;
pub mod state;
pub mod sync;
pub mod upstream;
