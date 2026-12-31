//! Upstream selection.
//!
//! An enum rather than a trait object: the set of algorithms is closed, and a `match` costs
//! neither an allocation nor a virtual call.

mod round_robin;

use std::sync::Arc;

use crate::config::BalancerKind;
use crate::upstream::Upstream;
use round_robin::RoundRobin;

/// A pool's selection algorithm together with its private state.
#[derive(Debug)]
pub enum Balancer {
    /// Equal rotation.
    RoundRobin(RoundRobin),
}

impl Balancer {
    /// Creates the balancer for `kind`.
    ///
    /// Least-connections and EWMA arrive in Phase 2. Until then they fall back to round-robin,
    /// which `Config` loading reports as a warning.
    pub fn new(kind: BalancerKind) -> Self {
        match kind {
            BalancerKind::RoundRobin | BalancerKind::LeastConnections | BalancerKind::Ewma => {
                Self::RoundRobin(RoundRobin::default())
            }
        }
    }

    /// Chooses an upstream, or `None` if there is none to choose from.
    pub fn pick<'a>(&self, upstreams: &'a [Arc<Upstream>]) -> Option<&'a Arc<Upstream>> {
        match self {
            Self::RoundRobin(rr) => rr.pick(upstreams),
        }
    }
}
