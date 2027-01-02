//! Graceful shutdown: finish what was started, accept nothing new, never hang.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::{Duration, Instant};

use common::{Mock, Proxy, SERVER, TestClient, config, eventually, get, h1_client, h2_client};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn in_flight_request_survives(client: TestClient) {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, "", &[mock.addr])).await;
    let (addr, url) = (proxy.addr, proxy.url("/sleep/400"));
    let request = tokio::spawn(async move { get(&client, &url).await });
    eventually("request reached the upstream", || mock.hits() == 1).await;

    proxy.begin_shutdown();
    let report = proxy.stopped().await;
    assert_eq!(report.aborted, 0);
    assert_eq!(request.await.unwrap(), (200, "a".into()));
    assert!(TcpStream::connect(addr).await.is_err(), "still listening");
}

#[tokio::test]
async fn in_flight_http1_request_completes() {
    in_flight_request_survives(h1_client()).await;
}

#[tokio::test]
async fn in_flight_http2_request_completes() {
    in_flight_request_survives(h2_client()).await;
}

#[tokio::test]
async fn idle_and_silent_connections_do_not_delay_shutdown() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, "", &[mock.addr])).await;
    let _silent = TcpStream::connect(proxy.addr).await.unwrap();
    let mut idle = TcpStream::connect(proxy.addr).await.unwrap();
    idle.write_all(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n")
        .await
        .unwrap();
    assert!(idle.read(&mut [0; 1024]).await.unwrap() > 0);

    let started = Instant::now();
    proxy.begin_shutdown();
    assert_eq!(proxy.stopped().await.aborted, 0);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn drain_timeout_cuts_off_stragglers() {
    let mock = Mock::start("a").await;
    let top = format!("{SERVER}drain_timeout_ms = 200");
    let pool = "response_timeout_ms = 60000";
    let proxy = Proxy::start(&config(&top, pool, &[mock.addr])).await;
    let (client, url) = (h1_client(), proxy.url("/sleep/60000"));
    let request = tokio::spawn(async move { client.get(url.parse().unwrap()).await });
    eventually("request reached the upstream", || mock.hits() == 1).await;
    let state = proxy.state.clone();

    let started = Instant::now();
    proxy.begin_shutdown();
    assert_eq!(proxy.stopped().await.aborted, 1);
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2));
    assert!(request.await.unwrap().is_err());
    // Aborting still runs every Drop.
    assert_eq!(state.select("/", &[]).unwrap().upstream.in_flight.get(), 0);
}
