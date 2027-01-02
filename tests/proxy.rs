//! Forwarding behaviour over real sockets.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use ballast::config::Config;
use ballast::proxy::Server;
use common::{BIG, Mock, Proxy, SERVER, config, eventually, get, h1_client, h2_client};
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper::body::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

#[tokio::test]
async fn round_robin_alternates_between_two_upstreams() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    let proxy = Proxy::start(&config(SERVER, "", &[a.addr, b.addr])).await;
    let client = h1_client();
    let mut order = String::new();
    for _ in 0..10 {
        let (status, body) = get(&client, &proxy.url("/")).await;
        assert_eq!(status, 200);
        order += &body;
    }
    assert_eq!(order, "ababababab");
    assert_eq!((a.hits(), b.hits()), (5, 5));
}

#[tokio::test(flavor = "multi_thread")]
async fn round_robin_is_exactly_even_under_concurrency() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    let proxy = Proxy::start(&config(SERVER, "", &[a.addr, b.addr])).await;
    let mut tasks = JoinSet::new();
    for i in 0..200 {
        let client = if i % 2 == 0 { h1_client() } else { h2_client() };
        let url = proxy.url("/");
        tasks.spawn(async move { get(&client, &url).await.0 });
    }
    assert!(tasks.join_all().await.iter().all(|s| *s == 200));
    assert_eq!((a.hits(), b.hits()), (100, 100));
}

#[tokio::test]
async fn every_protocol_combination_works() {
    let mock = Mock::start("a").await;
    for (protocol, seen) in [("http1", "HTTP/1.1"), ("http2", "HTTP/2.0")] {
        let pool = format!("protocol = \"{protocol}\"");
        let proxy = Proxy::start(&config(SERVER, &pool, &[mock.addr])).await;
        for client in [h1_client(), h2_client()] {
            let (status, body) = get(&client, &proxy.url("/headers?q=%2F1")).await;
            assert_eq!(status, 200);
            assert!(body.starts_with(seen), "{protocol}: {body}");
            assert!(body.contains("/headers?q=%2F1\n"), "{body}");
            assert!(body.contains("x-forwarded-for: 127.0.0.1\n"), "{body}");
            let host = format!("x-forwarded-host: {}\n", proxy.addr);
            assert!(body.contains(&host), "{body}");
        }
    }
}

#[tokio::test]
async fn hop_by_hop_response_headers_are_removed() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, "", &[mock.addr])).await;
    let response = h1_client()
        .get(proxy.url("/").parse().unwrap())
        .await
        .unwrap();
    assert!(!response.headers().contains_key("x-internal"));
}

#[tokio::test]
async fn large_bodies_stream_intact_in_both_directions() {
    let mock = Mock::start("a").await;
    for protocol in ["http1", "http2"] {
        let pool = format!("protocol = \"{protocol}\"");
        let proxy = Proxy::start(&config(SERVER, &pool, &[mock.addr])).await;
        for client in [h1_client(), h2_client()] {
            let sent: Vec<u8> = (0..4 << 20).map(|i: u32| (i % 251) as u8).collect();
            let request = Request::post(proxy.url("/echo"))
                .body(Full::new(Bytes::from(sent.clone())))
                .unwrap();
            let response = client.request(request).await.unwrap();
            let received = response.into_body().collect().await.unwrap().to_bytes();
            assert!(received == sent, "body corrupted over {protocol}");
        }
    }
}

#[tokio::test]
async fn unmatched_paths_get_404() {
    let mock = Mock::start("a").await;
    let text =
        config(SERVER, "", &[mock.addr]).replace("path_prefix = \"/\"", "path_prefix = \"/api\"");
    let proxy = Proxy::start(&text).await;
    let client = h1_client();
    assert_eq!(get(&client, &proxy.url("/api/x")).await.0, 200);
    assert_eq!(get(&client, &proxy.url("/apix")).await.0, 404);
}

#[tokio::test]
async fn refused_connections_give_502_and_slow_upstreams_504() {
    // Bind then drop, so the port is known to be closed.
    let closed = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let proxy = Proxy::start(&config(SERVER, "", &[closed])).await;
    let (status, body) = get(&h1_client(), &proxy.url("/")).await;
    assert_eq!(status, 502);
    assert!(!body.contains("127.0.0.1"), "leaks the address: {body}");

    let mock = Mock::start("a").await;
    let pool = "response_timeout_ms = 50";
    let proxy = Proxy::start(&config(SERVER, pool, &[mock.addr])).await;
    assert_eq!(get(&h1_client(), &proxy.url("/sleep/5000")).await.0, 504);
    // The slot and the count are released, not leaked, on the timeout path.
    let upstream = proxy.state.select("/", &[]).unwrap().upstream;
    assert_eq!(upstream.in_flight.get(), 0);
}

#[tokio::test]
async fn excess_requests_are_shed_and_slots_follow_the_body() {
    let mock = Mock::start("a").await;
    let top = format!("{SERVER}[limits]\nmax_in_flight_requests = 1");
    let proxy = Proxy::start(&config(&top, "", &[mock.addr])).await;
    let upstream = proxy.state.select("/", &[]).unwrap().upstream;

    // Read only the start of a large response: headers are done, the body is not.
    let mut stalled = TcpStream::connect(proxy.addr).await.unwrap();
    stalled
        .write_all(b"GET /big HTTP/1.1\r\nhost: x\r\n\r\n")
        .await
        .unwrap();
    stalled.read_exact(&mut [0; 64]).await.unwrap();
    assert_eq!((proxy.admitted(1), upstream.in_flight.get()), (1, 1));

    let response = h1_client()
        .get(proxy.url("/").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["retry-after"], "1");

    // A client that disconnects mid-body gives everything back.
    drop(stalled);
    eventually("slot released", || proxy.admitted(1) == 0).await;
    assert_eq!(upstream.in_flight.get(), 0);
    assert_eq!(get(&h1_client(), &proxy.url("/")).await.0, 200);

    // So does one that reads to the end.
    let (_, body) = get(&h1_client(), &proxy.url("/big")).await;
    assert_eq!(body.len(), BIG);
    eventually("slot released", || proxy.admitted(1) == 0).await;
}

#[tokio::test]
async fn connections_beyond_the_cap_wait_their_turn() {
    let mock = Mock::start("a").await;
    let top = format!("{SERVER}[limits]\nmax_connections = 1");
    let proxy = Proxy::start(&config(&top, "", &[mock.addr])).await;
    let request = b"GET / HTTP/1.1\r\nhost: x\r\n\r\n";
    let mut buffer = [0; 1024];

    let mut first = TcpStream::connect(proxy.addr).await.unwrap();
    first.write_all(request).await.unwrap();
    assert!(first.read(&mut buffer).await.unwrap() > 0);

    let mut second = TcpStream::connect(proxy.addr).await.unwrap();
    second.write_all(request).await.unwrap();
    let early = tokio::time::timeout(Duration::from_millis(200), second.read(&mut buffer)).await;
    assert!(early.is_err(), "served beyond the cap");

    drop(first);
    let n = tokio::time::timeout(Duration::from_secs(5), second.read(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert!(buffer[..n].starts_with(b"HTTP/1.1 200"));
}

#[tokio::test]
async fn silent_connections_are_closed() {
    let mock = Mock::start("a").await;
    let top = format!("{SERVER}header_read_timeout_ms = 100");
    let proxy = Proxy::start(&config(&top, "", &[mock.addr])).await;
    let mut silent = TcpStream::connect(proxy.addr).await.unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), silent.read_to_end(&mut rest))
        .await
        .unwrap()
        .unwrap();
}

/// Conflicting `Content-Length` and `Transfer-Encoding` is the classic smuggling vector. The
/// smuggled request must never reach an upstream as a request of its own.
#[tokio::test]
async fn ambiguous_framing_does_not_smuggle_a_request() {
    let mock = Mock::start("a").await;
    let proxy = Proxy::start(&config(SERVER, "", &[mock.addr])).await;
    let mut stream = TcpStream::connect(proxy.addr).await.unwrap();
    stream
        .write_all(
            b"POST /echo HTTP/1.1\r\nhost: x\r\ncontent-length: 50\r\n\
              transfer-encoding: chunked\r\nconnection: close\r\n\r\n\
              0\r\n\r\nGET /smuggled HTTP/1.1\r\nhost: x\r\n\r\n",
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response).await;
    assert!(mock.hits() <= 1, "upstream saw {} requests", mock.hits());
}

/// A spike must queue, not drop SYNs. The server is bound but not accepting, so every handshake
/// that completes is held by the backlog alone.
#[tokio::test]
async fn a_connection_burst_fits_in_the_backlog() {
    let text = config(SERVER, "", &["127.0.0.1:1".parse().unwrap()]);
    let server = Server::bind(Config::parse(&text).unwrap()).unwrap();
    let mut held = Vec::new();
    for i in 0..400 {
        let connect = TcpStream::connect(server.local_addr());
        let stream = tokio::time::timeout(Duration::from_millis(900), connect)
            .await
            .unwrap_or_else(|_| panic!("connection {i} was dropped"));
        held.push(stream.unwrap());
    }
}
