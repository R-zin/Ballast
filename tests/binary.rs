//! The compiled binary: CLI, exit codes, signals, and hot reload from disk.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

mod common;

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::{Mock, SERVER, config, get, h1_client};

struct Ballast {
    child: Child,
    url: String,
    config: PathBuf,
}

impl Ballast {
    /// Starts the binary and waits for its "listening" line.
    fn start(test: &str, text: &str) -> Self {
        let config = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{test}.toml"));
        std::fs::write(&config, text).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_ballast"))
            .arg("--config")
            .arg(&config)
            .env_remove("RUST_LOG")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let address = lines
            .by_ref()
            .find_map(|l| Some(l.unwrap().split_once("listening address=")?.1.to_owned()))
            .unwrap();
        // Keep draining, so the child never blocks on a full pipe.
        std::thread::spawn(move || lines.for_each(drop));
        Self {
            child,
            url: format!("http://{address}/"),
            config,
        }
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    /// Requests until the wanted upstream answers.
    async fn becomes(&self, wanted: &str) {
        let client = h1_client();
        let deadline = Instant::now() + Duration::from_secs(5);
        while get(&client, &self.url).await.1 != wanted {
            assert!(Instant::now() < deadline, "never switched to {wanted}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Ballast {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.config);
    }
}

#[tokio::test]
async fn sighup_reloads_and_a_broken_file_changes_nothing() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    let top = format!("{SERVER}[reload]\nwatch_interval_ms = 0");
    let ballast = Ballast::start("sighup", &config(&top, "", &[a.addr]));
    ballast.becomes("a").await;

    std::fs::write(&ballast.config, "not toml at all [").unwrap();
    ballast.signal("-HUP");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(get(&h1_client(), &ballast.url).await, (200, "a".into()));

    std::fs::write(&ballast.config, config(&top, "", &[b.addr])).unwrap();
    // Polling is off, so nothing changes until the signal.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(get(&h1_client(), &ballast.url).await.1, "a");
    ballast.signal("-HUP");
    ballast.becomes("b").await;
}

#[tokio::test]
async fn file_changes_are_picked_up_without_a_signal() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    let top = format!("{SERVER}[reload]\nwatch_interval_ms = 50");
    let ballast = Ballast::start("poll", &config(&top, "", &[a.addr]));
    ballast.becomes("a").await;
    std::fs::write(&ballast.config, config(&top, "", &[b.addr])).unwrap();
    ballast.becomes("b").await;
}

#[tokio::test]
async fn sigterm_and_sigint_exit_cleanly_after_draining() {
    let mock = Mock::start("a").await;
    for signal in ["-TERM", "-INT"] {
        let mut ballast = Ballast::start(signal, &config(SERVER, "", &[mock.addr]));
        let url = format!("{}sleep/300", ballast.url);
        let before = mock.hits();
        let request = tokio::spawn(async move { get(&h1_client(), &url).await });
        common::eventually("request in flight", || mock.hits() > before).await;
        ballast.signal(signal);
        assert_eq!(request.await.unwrap(), (200, "a".into()));
        let status = tokio::task::spawn_blocking(move || ballast.child.wait().unwrap())
            .await
            .unwrap();
        assert!(status.success(), "{signal}: {status}");
    }
}

#[test]
fn check_mode_reports_validity_through_the_exit_code() {
    let run = |path: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_ballast"))
            .args(["--check", "--config", path])
            .output()
            .unwrap();
        (
            output.status.success(),
            String::from_utf8(output.stderr).unwrap(),
        )
    };
    assert!(run("ballast.toml").0);
    let (ok, stderr) = run("does-not-exist.toml");
    assert!(!ok && stderr.contains("cannot read does-not-exist.toml"));
}
