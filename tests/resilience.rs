//! Rate limiting, circuit breaking, and timeouts over real sockets.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::{Duration, Instant};

use ballast::config::Config;
use ballast::middleware::circuit_breaker::CircuitState;
use common::{Mock, Proxy, SERVER, TestClient, config, eventually, get, h1_client, h2_client};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinSet;

const OPEN: Duration = Duration::from_millis(300);

fn breaker(threshold: u32, probes: u32) -> String {
    format!(
        "circuit_breaker = {{ failure_threshold = {threshold}, open_ms = {}, half_open_probes = {probes} }}\n",
        OPEN.as_millis()
    )
}

fn limit(rate: u32, burst: u32, ttl_ms: u32) -> String {
    format!(
        "{SERVER}[rate_limit]\nenabled = true\nrequests_per_second = {rate}\nburst = {burst}\n\
         max_tracked_clients = 1024\nidle_ttl_ms = {ttl_ms}"
    )
}

fn circuit(proxy: &Proxy, index: usize) -> CircuitState {
    proxy.state.upstreams()[index].2.circuit_state()
}

async fn status(client: &TestClient, proxy: &Proxy) -> u16 {
    get(client, &proxy.url("/")).await.0
}

/// Sends a request with a spoofed forwarding header.
async fn spoofed(
    client: &TestClient,
    proxy: &Proxy,
    address: &str,
) -> Response<hyper::body::Incoming> {
    let request = Request::get(proxy.url("/"))
        .header("x-forwarded-for", address)
        .body(Full::<Bytes>::default())
        .unwrap();
    client.request(request).await.unwrap()
}

#[tokio::test]
async fn requests_beyond_the_burst_get_429_until_tokens_return() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(&limit(1, 5, 10_000), "", &[mock.addr])).await;
    let client = h1_client();
    for _ in 0..5 {
        assert_eq!(status(&client, &proxy).await, 200);
    }
    // Neither another protocol nor a claimed address makes this a different client.
    assert_eq!(status(&h2_client(), &proxy).await, 429);
    let response = spoofed(&client, &proxy, "203.0.113.7").await;
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "1");
    assert_eq!(mock.hits(), 5, "refused requests must not reach upstreams");

    // Retry-After tells the truth.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(status(&client, &proxy).await, 200);
    assert_eq!(status(&client, &proxy).await, 429);
}

#[tokio::test]
async fn rate_limit_changes_apply_on_reload_and_idle_clients_are_forgotten() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(&limit(100, 1, 100), "", &[mock.addr])).await;
    let client = h1_client();
    assert_eq!(status(&client, &proxy).await, 200);
    assert_eq!(proxy.state.limiter.tracked(), 1);
    eventually("swept", || proxy.state.limiter.tracked() == 0).await;

    let load = |top: &str| {
        let text = config(top, "", &[mock.addr]);
        proxy.state.reload(Config::parse(&text).unwrap());
    };
    load(&limit(1, 1, 10_000));
    assert_eq!(status(&client, &proxy).await, 200);
    assert_eq!(status(&client, &proxy).await, 429);
    load(SERVER);
    assert_eq!(status(&client, &proxy).await, 200);
}

#[tokio::test]
async fn circuit_opens_fails_fast_probes_and_closes() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, &breaker(3, 1), &[mock.addr])).await;
    let client = h1_client();
    mock.set_failing(true);
    for _ in 0..3 {
        assert_eq!(status(&client, &proxy).await, 500);
    }
    assert_eq!(circuit(&proxy, 0), CircuitState::Open);

    let response = client.get(proxy.url("/").parse().unwrap()).await.unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["retry-after"], "1");
    assert_eq!(mock.hits(), 3, "an open circuit must not call the upstream");

    // Still broken: one probe gets through, and the circuit opens again.
    tokio::time::sleep(OPEN).await;
    assert_eq!(status(&client, &proxy).await, 500);
    assert_eq!(status(&client, &proxy).await, 503);
    assert_eq!(mock.hits(), 4);

    // Recovered: the probe succeeds and traffic flows.
    mock.set_failing(false);
    tokio::time::sleep(OPEN).await;
    for _ in 0..5 {
        assert_eq!(status(&client, &proxy).await, 200);
    }
    assert_eq!(circuit(&proxy, 0), CircuitState::Closed);
}

#[tokio::test]
async fn a_recovering_upstream_is_not_stampeded() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, &breaker(1, 2), &[mock.addr])).await;
    mock.set_failing(true);
    assert_eq!(status(&h1_client(), &proxy).await, 500);
    mock.set_failing(false);
    // Long enough for all 20 to arrive while the probes are still running, even on a slow machine.
    mock.set_delay(1_500);
    tokio::time::sleep(OPEN).await;

    let mut clients = JoinSet::new();
    for _ in 0..20 {
        let url = proxy.url("/");
        clients.spawn(async move { get(&h1_client(), &url).await.0 });
    }
    let results = clients.join_all().await;
    assert_eq!(results.iter().filter(|s| **s == 200).count(), 2);
    assert_eq!(results.iter().filter(|s| **s == 503).count(), 18);
    assert_eq!(mock.hits(), 3);
    assert_eq!(circuit(&proxy, 0), CircuitState::Closed);
}

/// The case where the balancer and the breaker could work against each other: EWMA remembers the
/// failures as a terrible latency, for far longer (10 s here) than the circuit stays open.
#[tokio::test]
async fn ewma_uses_an_upstream_again_as_soon_as_its_circuit_closes() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    // Enough latency that scheduling noise cannot tell the two apart.
    a.set_delay(10);
    b.set_delay(10);
    let pool = format!("balancer = \"ewma\"\n{}", breaker(1, 1));
    let proxy = Proxy::start(&config(SERVER, &pool, &[a.addr, b.addr])).await;
    let client = h1_client();
    a.set_failing(true);
    eventually_open(&client, &proxy).await;
    let before = a.hits();
    for _ in 0..20 {
        assert_eq!(status(&client, &proxy).await, 200);
    }
    assert_eq!(a.hits(), before);

    a.set_failing(false);
    tokio::time::sleep(OPEN).await;
    for _ in 0..40 {
        assert_eq!(status(&client, &proxy).await, 200);
    }
    let share = a.hits() - before;
    assert!(share >= 10, "recovered upstream got {share} of 40");
}

async fn eventually_open(client: &TestClient, proxy: &Proxy) {
    for _ in 0..10 {
        status(client, proxy).await;
        if circuit(proxy, 0) == CircuitState::Open {
            return;
        }
    }
    panic!("circuit never opened");
}

#[tokio::test]
async fn timeouts_and_refused_connections_open_the_circuit() {
    let slow = Mock::start("slow").await;
    slow.set_delay(60_000);
    let pool = format!("response_timeout_ms = 50\n{}", breaker(2, 1));
    let proxy = Proxy::start(&config(SERVER, &pool, &[slow.addr])).await;
    let client = h1_client();
    assert_eq!(status(&client, &proxy).await, 504);
    assert_eq!(status(&client, &proxy).await, 504);
    assert_eq!(status(&client, &proxy).await, 503);

    let dead = Mock::start("dead").await;
    let proxy = Proxy::start(&config(SERVER, &breaker(2, 1), &[dead.addr])).await;
    drop(dead);
    eventually_open(&client, &proxy).await;
    assert_eq!(status(&client, &proxy).await, 503);
}

/// Nobody may open a circuit for everyone else just by being a bad client.
#[tokio::test]
async fn misbehaving_clients_cannot_open_the_circuit() {
    let mock = Mock::start("a").await;
    let pool = format!("response_timeout_ms = 200\n{}", breaker(1, 1));
    let proxy = Proxy::start(&config(SERVER, &pool, &[mock.addr])).await;
    let upstream = proxy.state.upstreams()[0].2.clone();
    let partial = b"POST /echo HTTP/1.1\r\nhost: x\r\ncontent-length: 10\r\n\r\nabc";

    let mut stalled = TcpStream::connect(proxy.addr).await.unwrap();
    stalled.write_all(partial).await.unwrap();
    let mut response = [0; 512];
    let n = stalled.read(&mut response).await.unwrap();
    assert!(response[..n].starts_with(b"HTTP/1.1 408"));

    let whole = b"GET /sleep/150 HTTP/1.1\r\nhost: x\r\n\r\n";
    for request in [partial.as_slice(), whole] {
        let mut leaves = TcpStream::connect(proxy.addr).await.unwrap();
        leaves.write_all(request).await.unwrap();
        eventually("in flight", || upstream.in_flight.get() == 1).await;
        drop(leaves);
        eventually("released", || upstream.in_flight.get() == 0).await;
    }
    assert_eq!(upstream.circuit_state(), CircuitState::Closed);
    assert_eq!(status(&h1_client(), &proxy).await, 200);
}

#[tokio::test]
async fn a_probe_whose_client_leaves_makes_room_for_another() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, &breaker(1, 1), &[mock.addr])).await;
    let upstream = proxy.state.upstreams()[0].2.clone();
    mock.set_failing(true);
    assert_eq!(status(&h1_client(), &proxy).await, 500);
    mock.set_failing(false);
    mock.set_delay(60_000);
    tokio::time::sleep(OPEN).await;

    let mut leaves = TcpStream::connect(proxy.addr).await.unwrap();
    leaves
        .write_all(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n")
        .await
        .unwrap();
    eventually("probe sent", || mock.hits() == 2).await;
    assert_eq!(status(&h1_client(), &proxy).await, 503);
    drop(leaves);
    eventually("released", || upstream.in_flight.get() == 0).await;

    mock.set_delay(0);
    assert_eq!(status(&h1_client(), &proxy).await, 200);
    assert_eq!(upstream.circuit_state(), CircuitState::Closed);
}

#[tokio::test]
async fn an_open_circuit_survives_a_reload() {
    let mock = Mock::start("a").await;
    let long = breaker(1, 1).replace("open_ms = 300", "open_ms = 4500");
    let text = config(SERVER, &long, &[mock.addr]);
    let proxy = Proxy::start(&text).await;
    mock.set_failing(true);
    assert_eq!(status(&h1_client(), &proxy).await, 500);
    proxy.state.reload(Config::parse(&text).unwrap());
    assert_eq!(circuit(&proxy, 0), CircuitState::Open);
    let url = proxy.url("/").parse().unwrap();
    let response = h1_client().get(url).await.unwrap();
    assert_eq!(response.headers()["retry-after"], "5");
    // Removing the breaker lets traffic through at once.
    let without = config(SERVER, "", &[mock.addr]);
    proxy.state.reload(Config::parse(&without).unwrap());
    assert_eq!(status(&h1_client(), &proxy).await, 500);
}

/// A listener whose accept queue is full ignores further SYNs, which is what a dead host behind a
/// firewall looks like. Linux only: elsewhere the kernel refuses instead.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn unreachable_upstreams_run_into_the_connect_timeout() {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut queued = Vec::new();
    while let Ok(stream) =
        tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(addr)).await
    {
        queued.push(stream.unwrap());
        assert!(queued.len() < 10, "the queue never filled up");
    }

    let pool = "connect_timeout_ms = 100\nresponse_timeout_ms = 30000";
    let proxy = Proxy::start(&config(SERVER, pool, &[addr])).await;
    let started = Instant::now();
    assert_eq!(status(&h1_client(), &proxy).await, 502);
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(100) && elapsed < Duration::from_secs(5));
}
