//! Traffic moves away from upstreams that are down, slow or failing, and comes back afterwards.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use ballast::config::Config;
use ballast::health::Health;
use ballast::sync::millis;
use common::{Mock, Proxy, SERVER, config, eventually, get, h1_client};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinSet;

/// Goes after the pool's upstreams, hence appended rather than passed as `pool`.
const HEALTH_CHECK: &str = r#"
health_check = { path = "/health", interval_ms = 25, timeout_ms = 500, healthy_threshold = 2, unhealthy_threshold = 2 }
"#;

fn health(proxy: &Proxy, index: usize) -> Health {
    proxy.state.upstreams()[index].2.health.get()
}

/// Sends `n` requests one after another and requires them all to succeed.
async fn send(proxy: &Proxy, n: usize) {
    let client = h1_client();
    for _ in 0..n {
        assert_eq!(get(&client, &proxy.url("/")).await.0, 200);
    }
}

#[tokio::test]
async fn failing_health_checks_remove_an_upstream_until_it_recovers() {
    for protocol in ["http1", "http2"] {
        let (a, b) = (Mock::start("a").await, Mock::start("b").await);
        let pool = format!("protocol = \"{protocol}\"\n{HEALTH_CHECK}");
        let proxy = Proxy::start(&config(SERVER, &pool, &[a.addr, b.addr])).await;
        eventually("both healthy", || {
            health(&proxy, 0) == Health::Healthy && health(&proxy, 1) == Health::Healthy
        })
        .await;

        a.set_unhealthy(true);
        eventually("a removed", || health(&proxy, 0) == Health::Unhealthy).await;
        let before = a.hits();
        send(&proxy, 20).await;
        assert_eq!((a.hits() - before, b.hits()), (0, 20));

        a.set_unhealthy(false);
        eventually("a restored", || health(&proxy, 0) == Health::Healthy).await;
        send(&proxy, 20).await;
        assert_eq!((a.hits() - before, b.hits()), (10, 30));
    }
}

#[tokio::test]
async fn a_dead_server_is_detected_and_an_all_dead_pool_gives_503() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    let proxy = Proxy::start(&config(SERVER, HEALTH_CHECK, &[a.addr, b.addr])).await;
    eventually("both healthy", || {
        health(&proxy, 0) == Health::Healthy && health(&proxy, 1) == Health::Healthy
    })
    .await;

    drop(a); // Closes the listener: connections are now refused.
    eventually("a removed", || health(&proxy, 0) == Health::Unhealthy).await;
    send(&proxy, 10).await;

    drop(b);
    eventually("b removed", || health(&proxy, 1) == Health::Unhealthy).await;
    let response = h1_client()
        .get(proxy.url("/").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert!(response.headers().contains_key("retry-after"));
}

#[tokio::test]
async fn removing_the_health_check_readmits_an_unhealthy_upstream() {
    let a = Mock::start("a").await;
    a.set_unhealthy(true);
    let proxy = Proxy::start(&config(SERVER, HEALTH_CHECK, &[a.addr])).await;
    eventually("a removed", || health(&proxy, 0) == Health::Unhealthy).await;

    let without = Config::parse(&config(SERVER, "", &[a.addr])).unwrap();
    proxy.state.reload(without);
    eventually("a readmitted", || health(&proxy, 0) == Health::Unknown).await;
    send(&proxy, 1).await;

    // And adding it back starts probing again.
    let with = Config::parse(&config(SERVER, HEALTH_CHECK, &[a.addr])).unwrap();
    proxy.state.reload(with);
    eventually("a removed", || health(&proxy, 0) == Health::Unhealthy).await;
}

#[tokio::test]
async fn least_connections_sends_a_slow_upstream_less() {
    let (slow, fast) = (Mock::start("slow").await, Mock::start("fast").await);
    slow.set_delay(200);
    fast.set_delay(5);
    let pool = "balancer = \"least_connections\"";
    let proxy = Proxy::start(&config(SERVER, pool, &[slow.addr, fast.addr])).await;

    // Eight closed-loop clients: each sends its next request when the last one is answered.
    let mut clients = JoinSet::new();
    for _ in 0..8 {
        let url = proxy.url("/");
        clients.spawn(async move {
            let client = h1_client();
            for _ in 0..25 {
                assert_eq!(get(&client, &url).await.0, 200);
            }
        });
    }
    clients.join_all().await;
    let (slow, fast) = (slow.hits(), fast.hits());
    assert_eq!(slow + fast, 200);
    assert!(fast > slow * 3, "slow {slow}, fast {fast}");
}

/// Sequential requests, so nothing is ever in flight when picking: only latency can tell the two
/// apart. Round-robin and least-connections would both split 50/50 here.
#[tokio::test]
async fn ewma_avoids_a_slow_upstream_and_forgives_it_later() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    a.set_delay(60);
    let pool = "balancer = \"ewma\"\newma_decay_ms = 100";
    let proxy = Proxy::start(&config(SERVER, pool, &[a.addr, b.addr])).await;
    send(&proxy, 50).await;
    assert!(a.hits() <= 5, "slow upstream got {}", a.hits());

    // Healthy again. Nothing tells ballast; the old estimate has to fade.
    a.set_delay(0);
    let before = a.hits();
    let client = h1_client();
    for _ in 0..500 {
        get(&client, &proxy.url("/")).await;
        if a.hits() - before > 20 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(4)).await;
    }
    panic!("never forgiven: {} hits", a.hits() - before);
}

#[tokio::test]
async fn ewma_avoids_an_upstream_that_fails_instantly() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    a.set_failing(true);
    b.set_delay(10); // Slower than a's errors, yet clearly the better choice.
    let proxy = Proxy::start(&config(SERVER, "balancer = \"ewma\"", &[a.addr, b.addr])).await;
    let client = h1_client();
    for _ in 0..40 {
        get(&client, &proxy.url("/")).await;
    }
    assert!(a.hits() <= 2, "failing upstream got {}", a.hits());
}

#[tokio::test]
async fn ewma_notices_slowness_even_if_every_client_gives_up() {
    let a = Mock::start("a").await;
    let pool = "balancer = \"ewma\"\newma_decay_ms = 100";
    let proxy = Proxy::start(&config(SERVER, pool, &[a.addr])).await;
    send(&proxy, 1).await;
    let upstream = proxy.state.select("/", &[]).unwrap().upstream;
    assert!(upstream.latency(millis()).unwrap() < 50_000.0);

    a.set_delay(60_000);
    let mut client = TcpStream::connect(proxy.addr).await.unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n")
        .await
        .unwrap();
    eventually("in flight", || upstream.in_flight.get() == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(client);
    eventually("cancelled", || upstream.in_flight.get() == 0).await;
    assert!(upstream.latency(millis()).unwrap() > 100_000.0);
}

/// A client must not be able to make a healthy upstream look bad.
#[tokio::test]
async fn slow_and_aborted_uploads_are_not_held_against_the_upstream() {
    for protocol in ["http1", "http2"] {
        let a = Mock::start("a").await;
        // Fast decay, so that a single wrong sample dominates the average and is seen.
        let pool =
            format!("protocol = \"{protocol}\"\nresponse_timeout_ms = 300\newma_decay_ms = 100");
        let proxy = Proxy::start(&config(SERVER, &pool, &[a.addr])).await;
        send(&proxy, 1).await;
        let upstream = proxy.state.select("/", &[]).unwrap().upstream;
        let good = |what: &str| {
            let latency = upstream.latency(millis()).unwrap();
            assert!(latency < 50_000.0, "{protocol} {what}: {latency} us");
        };
        let head = b"POST /echo HTTP/1.1\r\nhost: x\r\ncontent-length: 10\r\n\r\nabc";

        // Stops sending: runs into the deadline.
        let mut stalled = TcpStream::connect(proxy.addr).await.unwrap();
        stalled.write_all(head).await.unwrap();
        let mut response = [0; 512];
        let n = stalled.read(&mut response).await.unwrap();
        let response = String::from_utf8_lossy(&response[..n]).into_owned();
        assert!(response.starts_with("HTTP/1.1 408"), "{response}");
        good("stalled");

        // Hangs up partway.
        let mut aborted = TcpStream::connect(proxy.addr).await.unwrap();
        aborted.write_all(head).await.unwrap();
        eventually("in flight", || upstream.in_flight.get() == 1).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(aborted);
        eventually("released", || upstream.in_flight.get() == 0).await;
        good("aborted");

        // Answered before the upload is over: there is no meaningful latency to record.
        let mut early = TcpStream::connect(proxy.addr).await.unwrap();
        early
            .write_all(b"POST / HTTP/1.1\r\nhost: x\r\ncontent-length: 10\r\n\r\nabc")
            .await
            .unwrap();
        assert!(early.read(&mut [0; 512]).await.unwrap() > 0);
        good("early");

        // Slow but complete: only the time after the last byte counts.
        let mut slow = TcpStream::connect(proxy.addr).await.unwrap();
        slow.write_all(head).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        slow.write_all(b"defghij").await.unwrap();
        let n = slow.read(&mut [0; 512]).await.unwrap();
        assert!(n > 0);
        good("slow");
    }
}

/// The counterpart: an upstream that hangs after a complete upload is at fault.
#[tokio::test]
async fn an_upstream_that_hangs_after_an_upload_is_penalised() {
    let a = Mock::start("a").await;
    let pool = "response_timeout_ms = 100\newma_decay_ms = 50";
    let proxy = Proxy::start(&config(SERVER, pool, &[a.addr])).await;
    send(&proxy, 1).await;
    a.set_delay(60_000);
    let mut client = TcpStream::connect(proxy.addr).await.unwrap();
    client
        .write_all(b"POST / HTTP/1.1\r\nhost: x\r\ncontent-length: 3\r\n\r\nabc")
        .await
        .unwrap();
    let mut response = [0; 512];
    let n = client.read(&mut response).await.unwrap();
    assert!(response[..n].starts_with(b"HTTP/1.1 504"));
    let upstream = proxy.state.select("/", &[]).unwrap().upstream;
    assert!(upstream.latency(millis()).unwrap() > 30_000.0);
}
