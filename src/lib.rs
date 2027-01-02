//! Adaptive Layer-7 reverse proxy and load balancer.
//!
//! The library/binary split lets integration tests run a real proxy in-process on an ephemeral
//! port. See `docs/ARCHITECTURE.md` for the concurrency model and memory bounds.

pub mod balancer;
pub mod client;
pub mod config;
pub mod dashboard;
pub mod error;
pub mod health;
pub mod metrics;
pub mod middleware;
pub mod proxy;
pub mod reload;
pub mod signals;
pub mod state;
pub mod sync;
pub mod upstream;

use tokio::sync::watch;

/// Resolves once shutdown is requested. A dropped sender counts as a request: whoever could have
/// asked for a clean stop is gone.
pub(crate) async fn shutdown_requested(signal: &mut watch::Receiver<bool>) {
    let _ = signal.wait_for(|stop| *stop).await;
}
