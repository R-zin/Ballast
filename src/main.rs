//! `ballast` binary: a thin shell over the library crate.

use std::error::Error;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;

use ballast::config::Config;
use ballast::error::ConfigError;
use ballast::proxy::Server;
use ballast::signals::{Hangup, Terminate};
use clap::Parser;
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

/// Adaptive HTTP/1.1 and HTTP/2 reverse proxy.
#[derive(Debug, Parser)]
#[command(version)]
struct Cli {
    /// Path to the configuration file.
    #[arg(short, long, value_name = "FILE", default_value = "ballast.toml")]
    config: PathBuf,
    /// Validate the configuration and exit.
    #[arg(long)]
    check: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn Error>> {
    let text = std::fs::read_to_string(&cli.config).map_err(|source| ConfigError::Read {
        path: cli.config.clone(),
        source,
    })?;
    let config = Config::parse(&text)?;
    if cli.check {
        info!("configuration is valid");
        return Ok(());
    }

    let mut terminate = Terminate::new()?;
    let hangup = Hangup::new()?;
    let server = Server::bind(config)?;
    info!(address = %server.local_addr(), "listening");
    if let Some(address) = server.admin_addr() {
        info!(url = %format_args!("http://{address}/"), "dashboard");
    }

    let (stop, stopped) = watch::channel(false);
    let reload = tokio::spawn(ballast::reload::run(
        cli.config,
        text,
        server.state(),
        hangup,
        stopped.clone(),
    ));
    tokio::spawn(async move {
        terminate.recv().await;
        info!("shutting down; signal again to exit immediately");
        // Fails only if the server is already gone.
        let _ = stop.send(true);
        terminate.recv().await;
        std::process::exit(130);
    });

    let report = server.run(stopped).await;
    if report.aborted > 0 {
        warn!(
            connections = report.aborted,
            "drain timeout reached, connections cut off"
        );
    }
    if let Err(error) = reload.await {
        warn!(%error, "reload task failed");
    }
    info!("stopped");
    Ok(())
}
