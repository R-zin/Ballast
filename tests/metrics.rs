//! The admin listener: do the numbers add up, and does it stay out of the proxy's way?
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use ballast::config::Config;
use common::{ADMIN, Mock, Proxy, SERVER, TestClient, config, eventually, get, h1_client};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Method, Request};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::task::JoinSet;

/// Metrics by series, such as `ballast_requests_total{status="2xx"}`.
struct Scrape(HashMap<String, f64>);

impl Scrape {
    async fn of(proxy: &Proxy) -> Self {
        let (status, text) = get(&h1_client(), &proxy.admin_url("/metrics")).await;
        assert_eq!(status, 200);
        Self::parse(&text)
    }

    /// Strict about what Prometheus is strict about: every sample needs a type declared before it,
    /// families must not be split up, and no series may appear twice.
    fn parse(text: &str) -> Self {
        assert!(text.ends_with('\n'));
        let mut series = HashMap::new();
        let mut finished = HashSet::new();
        let mut family = String::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let name = rest.split_once(' ').unwrap().0.to_owned();
                assert!(finished.insert(name.clone()), "{name} declared twice");
                family = name;
            } else if !line.starts_with('#') {
                let (name, value) = line.rsplit_once(' ').unwrap();
                assert!(name.starts_with(&family), "{name} is outside its family");
                let value = value.parse().unwrap();
                assert!(series.insert(name.to_owned(), value).is_none(), "{name}");
            }
        }
        Self(series)
    }

    fn get(&self, series: &str) -> f64 {
        *self.0.get(series).unwrap_or_else(|| panic!("no {series}"))
    }

    /// A value of the upstream's family, e.g. `failures_total`.
    fn upstream(&self, family: &str, mock: &Mock) -> f64 {
        let address = mock.addr;
        self.get(&format!(
            "ballast_upstream_{family}{{pool=\"main\",upstream=\"{address}\"}}"
        ))
    }

    fn requests(&self, status: &str) -> f64 {
        self.get(&format!("ballast_requests_total{{status=\"{status}\"}}"))
    }

    fn error(&self, reason: &str) -> f64 {
        self.get(&format!(
            "ballast_proxy_errors_total{{reason=\"{reason}\"}}"
        ))
    }

    fn circuit(&self, mock: &Mock) -> &'static str {
        let states = ["closed", "open", "half_open"].into_iter().filter(|state| {
            let address = mock.addr;
            self.get(&format!(
                "ballast_upstream_circuit_state{{pool=\"main\",upstream=\"{address}\",state=\"{state}\"}}"
            )) == 1.0
        });
        let states: Vec<_> = states.collect();
        assert_eq!(states.len(), 1, "exactly one state at a time: {states:?}");
        states[0]
    }
}

async fn stats(proxy: &Proxy) -> Value {
    let (status, json) = get(&h1_client(), &proxy.admin_url("/api/stats")).await;
    assert_eq!(status, 200);
    serde_json::from_str(&json).unwrap()
}

/// Sends `count` requests over 8 connections and returns how many got each status.
async fn burst(proxy: &Proxy, path: &str, count: usize) -> HashMap<u16, usize> {
    let mut workers = JoinSet::new();
    for worker in 0..8 {
        let url = proxy.url(path);
        let share = count / 8 + usize::from(worker < count % 8);
        workers.spawn(async move {
            let client = h1_client();
            let mut seen = Vec::new();
            for _ in 0..share {
                seen.push(get(&client, &url).await.0);
            }
            seen
        });
    }
    let mut statuses = HashMap::new();
    for status in workers.join_all().await.into_iter().flatten() {
        *statuses.entry(status).or_default() += 1;
    }
    statuses
}

async fn status(client: &TestClient, proxy: &Proxy) -> u16 {
    get(client, &proxy.url("/")).await.0
}

#[tokio::test]
async fn a_burst_is_counted_exactly_and_all_views_agree() {
    let (good, bad) = (Mock::start("good").await, Mock::start("bad").await);
    bad.set_failing(true);
    let top = format!("{SERVER}{ADMIN}");
    // Only /app is routed, so that other paths produce 404s.
    let text = config(&top, "max_retries = 0", &[good.addr, bad.addr])
        .replace("path_prefix = \"/\"", "path_prefix = \"/app\"");
    let proxy = Proxy::start(&text).await;

    let app = burst(&proxy, "/app", 1_000).await;
    let missing = burst(&proxy, "/missing", 77).await;
    assert_eq!(app, HashMap::from([(200, 500), (500, 500)]));
    assert_eq!(missing, HashMap::from([(404, 77)]));

    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.requests("2xx"), 500.0);
    assert_eq!(scrape.requests("4xx"), 77.0);
    assert_eq!(scrape.requests("5xx"), 500.0);
    assert_eq!(scrape.requests("aborted"), 0.0);
    // An upstream's own 500 is not an error of the proxy.
    assert_eq!(scrape.error("no_route"), 77.0);
    assert_eq!(scrape.error("upstream_failed"), 0.0);

    // Metrics, and what the upstreams saw themselves.
    for (mock, failures) in [(&good, 0.0), (&bad, 500.0)] {
        let count = scrape.upstream("request_duration_seconds_count", mock);
        assert_eq!(count, mock.hits() as f64);
        assert_eq!(count, 500.0);
        assert_eq!(scrape.upstream("failures_total", mock), failures);
        assert_eq!(scrape.upstream("requests_in_flight", mock), 0.0);
    }
    // 404s never reached an upstream and would only make latency look good.
    assert_eq!(scrape.get("ballast_request_duration_seconds_count"), 1000.0);
    assert_eq!(
        scrape.get("ballast_request_duration_seconds_bucket{le=\"+Inf\"}"),
        1000.0
    );
    assert_eq!(scrape.get("ballast_requests_in_flight"), 0.0);
    assert_eq!(scrape.get("ballast_connections_total"), 16.0);

    // The JSON view catches up within a second and says the same.
    let mut json = stats(&proxy).await;
    for _ in 0..30 {
        if json["totals"]["requests"] == 1077 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        json = stats(&proxy).await;
    }
    assert_eq!(json["totals"]["requests"], 1077);
    assert_eq!(json["totals"]["by_status"]["5xx"], 500);
    assert_eq!(json["totals"]["proxy_errors"]["no_route"], 77);
    assert_eq!(json["upstreams"][1]["failures"], 500);
    assert_eq!(json["upstreams"][1]["address"], bad.addr.to_string());
    // Seconds are not exactly one second long, hence the tolerance.
    let per_second = json["history"]["requests_per_second"].as_array().unwrap();
    let total: f64 = per_second.iter().map(|v| v.as_f64().unwrap()).sum();
    assert!(
        (total / 1077.0 - 1.0).abs() < 0.1,
        "history adds up to {total}"
    );
}

#[tokio::test]
async fn percentiles_match_a_known_latency_distribution() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(&format!("{SERVER}{ADMIN}"), "", &[mock.addr])).await;
    // 90 fast, 7 slower, 3 slow: the median, p95 and p99 each fall into a different group.
    let mut requests = JoinSet::new();
    for n in 0..100 {
        let delay = match n {
            0..90 => 40,
            90..97 => 160,
            _ => 640,
        };
        let url = proxy.url(&format!("/sleep/{delay}"));
        requests.spawn(async move {
            let client = h1_client();
            let started = Instant::now();
            assert_eq!(get(&client, &url).await.0, 200);
            started.elapsed().as_secs_f64() * 1e3
        });
    }
    let mut seen_by_clients = requests.join_all().await;
    seen_by_clients.sort_by(f64::total_cmp);

    let mut json = stats(&proxy).await;
    for _ in 0..30 {
        if json["upstreams"][0]["requests"] == 100 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        json = stats(&proxy).await;
    }
    let scrape = Scrape::of(&proxy).await;
    for (key, quantile, delay, rank) in [
        ("p50", "0.5", 40.0, 50),
        ("p95", "0.95", 160.0, 95),
        ("p99", "0.99", 640.0, 99),
    ] {
        let global = json["current"]["latency_ms"][key].as_f64().unwrap();
        let upstream = json["upstreams"][0]["current"]["latency_ms"][key]
            .as_f64()
            .unwrap();
        // Bounds that hold however slow the machine is: no response comes before the upstream's
        // delay is over, and clients wait at least as long as ballast does. Both give or take the
        // histogram's 3%.
        let range = delay * 0.96..seen_by_clients[rank - 1] * 1.04;
        assert!(
            range.contains(&global),
            "{key} = {global} ms, not in {range:?}"
        );
        assert_eq!(global, upstream);
        let name = "ballast_request_duration_quantiles_seconds";
        let gauge = scrape.get(&format!("{name}{{quantile=\"{quantile}\"}}"));
        assert!((gauge * 1e3 - global).abs() < 0.01);
    }
    // The exported buckets separate the groups: everything was slower than 33 ms.
    let bucket = |le| {
        scrape.get(&format!(
            "ballast_request_duration_seconds_bucket{{le=\"{le}\"}}"
        ))
    };
    assert_eq!(bucket("0.032768"), 0.0);
    assert!(bucket("0.131072") <= 90.0);
    assert!(bucket("0.524288") <= 97.0);
    assert_eq!(bucket("33.554432"), 100.0);
    assert!(scrape.get("ballast_requests_per_second") > 0.0);
}

#[tokio::test]
async fn health_and_circuit_states_are_reported() {
    let (flaky, down) = (Mock::start("flaky").await, Mock::start("down").await);
    down.set_unhealthy(true);
    let pool = "circuit_breaker = { failure_threshold = 3, open_ms = 60000, half_open_probes = 1 }\n\
                health_check = { path = \"/health\", interval_ms = 20, timeout_ms = 1000, \
                healthy_threshold = 1, unhealthy_threshold = 1 }";
    let top = format!("{SERVER}{ADMIN}");
    let proxy = Proxy::start(&config(&top, pool, &[flaky.addr, down.addr])).await;
    let upstreams = proxy.state.upstreams();
    eventually("both probed", || {
        !upstreams[1].2.accepts_traffic() && upstreams[0].2.health.get().label() == "healthy"
    })
    .await;

    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.upstream("healthy", &flaky), 1.0);
    assert_eq!(scrape.upstream("healthy", &down), 0.0);
    assert_eq!(scrape.circuit(&flaky), "closed");

    flaky.set_failing(true);
    let client = h1_client();
    for expected in [500, 500, 500, 503, 503] {
        assert_eq!(status(&client, &proxy).await, expected);
    }
    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.circuit(&flaky), "open");
    assert_eq!(scrape.upstream("circuit_opened_total", &flaky), 1.0);
    assert_eq!(scrape.upstream("failures_total", &flaky), 3.0);
    assert_eq!(scrape.error("no_upstream"), 2.0);
    assert_eq!(scrape.requests("5xx"), 5.0);

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let json = stats(&proxy).await;
    assert_eq!(json["upstreams"][0]["circuit"], "open");
    assert_eq!(json["upstreams"][0]["health"], "healthy");
    assert_eq!(json["upstreams"][1]["health"], "unhealthy");
}

/// What ballast refuses itself must be visible, but must not be mistaken for served traffic.
#[tokio::test]
async fn refusals_aborts_and_open_connections_are_told_apart() {
    let mock = Mock::start("a").await;
    let limit = "[rate_limit]\nenabled = true\nrequests_per_second = 1\nburst = 3\n\
                 max_tracked_clients = 1024\nidle_ttl_ms = 60000";
    let top = format!("{SERVER}{ADMIN}{limit}");
    let proxy = Proxy::start(&config(&top, "", &[mock.addr])).await;

    let mut leaves = TcpStream::connect(proxy.addr).await.unwrap();
    let request = b"GET /sleep/60000 HTTP/1.1\r\nhost: x\r\n\r\n";
    leaves.write_all(request).await.unwrap();
    eventually("in flight", || mock.hits() == 1).await;
    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.get("ballast_active_connections"), 1.0);
    assert_eq!(scrape.get("ballast_requests_in_flight"), 1.0);
    assert_eq!(scrape.upstream("requests_in_flight", &mock), 1.0);
    assert_eq!(scrape.requests("aborted"), 0.0);
    drop(leaves);
    let connections = &proxy.state.metrics.connections;
    eventually("closed", || connections.get() == 0).await;

    let client = h1_client();
    for expected in [200, 200, 429, 429, 429] {
        assert_eq!(status(&client, &proxy).await, expected);
    }
    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.requests("aborted"), 1.0);
    assert_eq!(scrape.requests("2xx"), 2.0);
    assert_eq!(scrape.requests("4xx"), 3.0);
    assert_eq!(scrape.error("rate_limited"), 3.0);
    assert_eq!(scrape.get("ballast_rate_limit_tracked_clients"), 1.0);
    // Neither the instant refusals nor the client's departure says how fast the upstream is.
    assert_eq!(scrape.get("ballast_request_duration_seconds_count"), 2.0);
    assert_eq!(scrape.upstream("failures_total", &mock), 0.0);
}

/// Failures take part in latency: users did wait for those timeouts.
#[tokio::test]
async fn timeouts_and_refused_connections_are_timed() {
    let (slow, dead) = (Mock::start("slow").await, Mock::start("dead").await);
    slow.set_delay(60_000);
    let top = format!("{SERVER}{ADMIN}");
    let pool = "response_timeout_ms = 300\nmax_retries = 0";
    let proxy = Proxy::start(&config(&top, pool, &[slow.addr, dead.addr])).await;
    let dead_series = format!("{{pool=\"main\",upstream=\"{}\"}}", dead.addr);
    drop(dead);
    let client = h1_client();
    let mut statuses = [status(&client, &proxy).await, status(&client, &proxy).await];
    statuses.sort_unstable();
    assert_eq!(statuses, [502, 504]);

    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.error("upstream_timeout"), 1.0);
    assert_eq!(scrape.error("connect_failed"), 1.0);
    assert!(scrape.upstream("request_duration_seconds_sum", &slow) >= 0.3);
    let count = format!("ballast_upstream_request_duration_seconds_count{dead_series}");
    assert_eq!(scrape.get(&count), 1.0);
}

#[tokio::test]
async fn the_admin_listener_is_separate_and_read_only() {
    let mock = Mock::start("app").await;
    let proxy = Proxy::start(&config(&format!("{SERVER}{ADMIN}"), "", &[mock.addr])).await;
    let client = h1_client();
    // The proxy port has no reserved paths: these belong to the application.
    for path in ["/", "/metrics", "/api/stats"] {
        assert_eq!(get(&client, &proxy.url(path)).await, (200, "app".into()));
    }
    // And the admin port does not proxy.
    assert_eq!(get(&client, &proxy.admin_url("/other")).await.0, 404);
    for (method, expected) in [
        (Method::POST, 405),
        (Method::DELETE, 405),
        (Method::HEAD, 200),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(proxy.admin_url("/"))
            .body(Full::<Bytes>::default())
            .unwrap();
        assert_eq!(client.request(request).await.unwrap().status(), expected);
    }
    assert_eq!(mock.hits(), 3);
    // Watching does not change what is watched.
    assert_eq!(Scrape::of(&proxy).await.requests("2xx"), 3.0);
    assert_eq!(
        Scrape::of(&proxy).await.get("ballast_connections_total"),
        1.0
    );
}

#[tokio::test]
async fn the_dashboard_is_self_contained() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(&format!("{SERVER}{ADMIN}"), "", &[mock.addr])).await;
    let url = proxy.admin_url("/").parse().unwrap();
    let response = h1_client().get(url).await.unwrap();
    assert_eq!(
        response.headers()["content-type"],
        "text/html; charset=utf-8"
    );
    let policy = response.headers()["content-security-policy"]
        .to_str()
        .unwrap();
    assert!(policy.starts_with("default-src 'none'"));
    let (_, page) = get(&h1_client(), &proxy.admin_url("/")).await;
    for outside in [
        "<script src",
        "<link rel=\"stylesheet",
        "@import",
        "url(http",
    ] {
        assert!(!page.contains(outside), "page contains {outside}");
    }
}

#[tokio::test]
async fn counts_survive_a_reload_and_stay_readable_while_draining() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    let top = format!("{SERVER}{ADMIN}");
    let proxy = Proxy::start(&config(&top, "", &[a.addr, b.addr])).await;
    burst(&proxy, "/", 40).await;
    let reloaded = config(&top, "", &[a.addr]);
    proxy.state.reload(Config::parse(&reloaded).unwrap());
    burst(&proxy, "/", 10).await;
    let scrape = Scrape::of(&proxy).await;
    assert_eq!(scrape.upstream("request_duration_seconds_count", &a), 30.0);
    // The removed upstream's series is gone, but its requests stay in the total.
    assert!(!scrape.0.keys().any(|k| k.contains(&b.addr.to_string())));
    assert_eq!(scrape.get("ballast_request_duration_seconds_count"), 50.0);

    let url = proxy.url("/sleep/1000");
    let last = tokio::spawn(async move { get(&h1_client(), &url).await.0 });
    eventually("in flight", || a.hits() == 31).await;
    proxy.begin_shutdown();
    assert_eq!(
        Scrape::of(&proxy).await.get("ballast_requests_in_flight"),
        1.0
    );
    let admin = proxy.admin_url("/metrics");
    assert_eq!(last.await.unwrap(), 200);
    assert_eq!(proxy.stopped().await.aborted, 0);
    assert!(h1_client().get(admin.parse().unwrap()).await.is_err());
}
