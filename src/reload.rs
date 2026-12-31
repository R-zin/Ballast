//! Config hot reload, triggered by `SIGHUP` or a change to the file.
//!
//! One task does all reloading, so reloads cannot race each other. A file that fails to load
//! never replaces a running config.

use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tracing::{info, warn};

use crate::config::Config;
use crate::error::ConfigError;
use crate::shutdown_requested;
use crate::signals::Hangup;
use crate::state::AppState;

/// Watches `path` and applies valid changes until shutdown.
///
/// `text` is the content the process started with. The file is compared by content rather than
/// mtime, which copes with editors and Kubernetes replacing files and ignores a bare `touch`.
pub async fn run(
    path: PathBuf,
    mut text: String,
    state: Arc<AppState>,
    mut hangup: Hangup,
    mut shutdown: watch::Receiver<bool>,
) {
    let period = state.watch_interval();
    let polling = !period.is_zero();
    // interval_at panics on a zero period, so give the disabled timer a nominal one.
    let period = if polling {
        period
    } else {
        std::time::Duration::from_secs(3600)
    };
    let mut ticks = interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut candidate: Option<String> = None;
    let mut unreadable = false;

    loop {
        let forced = tokio::select! {
            () = shutdown_requested(&mut shutdown) => return,
            () = hangup.recv() => true,
            _ = ticks.tick(), if polling => false,
        };
        let new = match tokio::fs::read_to_string(&path).await {
            Ok(new) => new,
            Err(source) => {
                // Log once, not on every poll.
                if forced || !unreadable {
                    let error = ConfigError::Read {
                        path: path.clone(),
                        source,
                    };
                    warn!(%error, "reload failed, keeping the current config");
                }
                unreadable = true;
                continue;
            }
        };
        unreadable = false;

        if !forced {
            if new == text {
                candidate = None;
                continue;
            }
            // Wait until two polls agree. A half-written file can be valid TOML that is merely
            // missing its last routes.
            if candidate.as_ref() != Some(&new) {
                candidate = Some(new);
                continue;
            }
        }
        candidate = None;
        apply(&state, &new);
        // Remembered even when rejected, so a bad file is reported once.
        text = new;
    }
}

fn apply(state: &AppState, text: &str) {
    match Config::parse(text) {
        Ok(config) => {
            config.warn_unenforced();
            let ignored = state.reload(config);
            if !ignored.is_empty() {
                warn!(sections = ?ignored, "changes to these sections need a restart");
            }
            info!("config reloaded");
        }
        Err(error) => warn!(%error, "reload failed, keeping the current config"),
    }
}
