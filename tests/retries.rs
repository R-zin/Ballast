//! Retrying failed requests on another upstream, and the connections underneath.
#![allow(clippy::unwrap_used)]

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{Mock, Proxy, SERVER, config, eventually, get, h1_client, h2_client};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn retries(proxy: &Proxy) -> u64 {
    proxy.state.metrics.retries.get()
}

#[tokio::test]
async fn clients_do_not_notice_a_failing_slow_or_dead_upstream() {
    for protocol in ["http1", "http2"] {
        let (good, bad) = (Mock::start("good").await, Mock::start("bad").await);
        let pool = format!("protocol = \"{protocol}\"\nresponse_timeout_ms = 200");
        let proxy = Proxy::start(&config(SERVER, &pool, &[good.addr, bad.addr])).await;
        let client = h1_client();
        let check = async |what: &str| {
            let before = retries(&proxy);
            for _ in 0..4 {
                let (status, body) = get(&client, &proxy.url("/")).await;
                assert_eq!((status, body.as_ref()), (200, &b"good"[..]), "{what}");
            }
            assert_eq!(retries(&proxy) - before, 2, "{what}: every other request");
        };
        bad.set_failing(true);
        check("errors").await;
        bad.set_failing(false);
        bad.set_delay(60_000);
        check("timeouts").await;
        drop(bad);
        check("refused or broken connections").await;
    }
}

#[tokio::test]
async fn tries_are_limited_and_the_last_answer_stands() {
    let mocks = [
        Mock::start("a").await,
        Mock::start("b").await,
        Mock::start("c").await,
    ];
    let addresses = mocks.each_ref().map(|m| m.addr);
    mocks.iter().for_each(|m| m.set_failing(true));
    // There is no fourth upstream to ask, however many retries are allowed.
    for (allowed, tries) in [(0, 1), (1, 2), (9, 3)] {
        let pool = format!("max_retries = {allowed}");
        let proxy = Proxy::start(&config(SERVER, &pool, &addresses)).await;
        let hits = || mocks.iter().map(Mock::hits).sum::<usize>();
        let before = hits();
        assert_eq!(get(&h1_client(), &proxy.url("/")).await.0, 500);
        assert_eq!(hits() - before, tries);
        assert_eq!(retries(&proxy), tries as u64 - 1);
    }
}

#[tokio::test]
async fn only_harmless_requests_without_a_body_are_repeated() {
    let (a, b) = (Mock::start("a").await, Mock::start("b").await);
    a.set_failing(true);
    b.set_failing(true);
    let proxy = Proxy::start(&config(SERVER, "", &[a.addr, b.addr])).await;
    let client = h1_client();
    for (method, body, tries) in [
        (Method::GET, "", 2),
        (Method::HEAD, "", 2),
        (Method::DELETE, "", 2),
        (Method::PUT, "data", 1),
        (Method::POST, "", 1),
        (Method::PATCH, "", 1),
    ] {
        let before = a.hits() + b.hits();
        let request = Request::builder()
            .method(&method)
            .uri(proxy.url("/"))
            .body(Full::from(body))
            .unwrap();
        assert_eq!(client.request(request).await.unwrap().status(), 500);
        assert_eq!(a.hits() + b.hits() - before, tries, "{method} {body:?}");
    }
}

#[tokio::test]
async fn a_repeated_request_is_the_same_as_the_first() {
    for protocol in ["http1", "http2"] {
        let (good, bad) = (Mock::start("good").await, Mock::start("bad").await);
        bad.set_failing(true);
        let pool = format!("protocol = \"{protocol}\"");
        let proxy = Proxy::start(&config(SERVER, &pool, &[good.addr, bad.addr])).await;
        for client in [h1_client(), h2_client()] {
            let mut seen = Vec::new();
            for _ in 0..2 {
                let request = Request::get(proxy.url("/headers?a=1&b=%20"))
                    .header("x-forwarded-for", "203.0.113.7")
                    .body(Full::<Bytes>::default())
                    .unwrap();
                let body = client.request(request).await.unwrap().into_body();
                let text = body.collect().await.unwrap().to_bytes();
                seen.push(String::from_utf8(text.to_vec()).unwrap());
            }
            assert_eq!(seen[0], seen[1], "one of these was a retry");
            assert!(seen[0].contains("/headers?a=1&b=%20\n"), "{}", seen[0]);
            assert!(seen[0].contains("x-forwarded-for: 203.0.113.7, 127.0.0.1\n"));
        }
        assert_eq!(retries(&proxy), 2);
    }
}

/// An upstream that hands every connection to `serve`, and the number of connections so far.
async fn raw_upstream<F>(
    serve: impl Fn(TcpStream) -> F + Send + 'static,
) -> (SocketAddr, Arc<AtomicUsize>)
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&accepted);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            count.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(serve(stream));
        }
    });
    (addr, accepted)
}

/// Reads until `end` has come in. `None` if the connection closes before.
async fn read_until(stream: &mut TcpStream, end: &str) -> Option<String> {
    let mut text = String::new();
    let mut buffer = [0; 4096];
    while !text.ends_with(end) {
        match stream.read(&mut buffer).await {
            Ok(n) if n > 0 => text.push_str(std::str::from_utf8(&buffer[..n]).unwrap()),
            _ => return None,
        }
    }
    Some(text)
}

#[tokio::test]
async fn one_connection_serves_many_requests_however_the_response_arrives() {
    let (addr, accepted) = raw_upstream(|mut stream| async move {
        while let Some(request) = read_until(&mut stream, "\r\n\r\n").await {
            let pause = Duration::from_millis(5);
            let parts: &[&str] = match request.split(' ').nth(1).unwrap() {
                "/at-once" => &["HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nbody"],
                "/headers-first" => &["HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\n", "bo", "dy"],
                "/chunked" => &[
                    "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n2\r\nbo\r\n2\r\ndy\r\n0\r\n\r\n",
                ],
                _ => &[
                    "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n",
                    "2\r\nbo\r\n2\r\ndy\r\n",
                    "0\r\n\r\n",
                ],
            };
            for part in parts {
                stream.write_all(part.as_bytes()).await.unwrap();
                tokio::time::sleep(pause).await;
            }
        }
    })
    .await;
    let proxy = Proxy::start(&config(SERVER, "", &[addr])).await;
    let client = h1_client();
    for path in ["/at-once", "/headers-first", "/chunked", "/chunked-slowly"] {
        for _ in 0..3 {
            let (status, body) = get(&client, &proxy.url(path)).await;
            assert_eq!((status, body.as_ref()), (200, &b"body"[..]), "{path}");
            // The connection goes back to the pool a moment after the last byte.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    assert_eq!(accepted.load(Ordering::Relaxed), 1);
}

/// Once the response has started, neither direction may wait for the other.
#[tokio::test]
async fn uploads_go_on_after_an_early_response_even_if_nobody_reads_it() {
    const CHUNK: usize = 64 << 10;
    let (addr, _) = raw_upstream(|mut stream| async move {
        // More than all the buffers on the way hold, so the response cannot be passed on.
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", 64 << 20);
        let (mut reader, mut writer) = stream.split();
        let flood = async {
            writer.write_all(head.as_bytes()).await?;
            loop {
                writer.write_all(&[b'x'; CHUNK]).await?;
            }
        };
        let drain = async {
            let mut buffer = vec![0; CHUNK];
            while reader.read(&mut buffer).await? > 0 {}
            Ok(())
        };
        let _: std::io::Result<()> = tokio::select! { r = flood => r, r = drain => r };
    })
    .await;
    let proxy = Proxy::start(&config(SERVER, "", &[addr])).await;
    let mut client = TcpStream::connect(proxy.addr).await.unwrap();
    let total = 32 << 20;
    let head = format!("PUT / HTTP/1.1\r\nhost: a\r\ncontent-length: {total}\r\n\r\n");
    client.write_all(head.as_bytes()).await.unwrap();
    let mut first = [0; 12];
    client.read_exact(&mut first).await.unwrap();
    assert_eq!(&first, b"HTTP/1.1 200");
    let upload = async {
        for _ in 0..total / CHUNK {
            client.write_all(&[b'y'; CHUNK]).await.unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(10), upload)
        .await
        .expect("the upload is stuck behind the response");
}

#[tokio::test]
async fn a_client_that_leaves_takes_the_upstream_connection_with_it() {
    let closed = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&closed);
    let (addr, _) = raw_upstream(move |mut stream| {
        let count = Arc::clone(&count);
        async move {
            let request = read_until(&mut stream, "\r\n\r\n").await.unwrap();
            if request.starts_with("GET /download") {
                let head = "HTTP/1.1 200 OK\r\ncontent-length: 1000000\r\n\r\nx";
                stream.write_all(head.as_bytes()).await.unwrap();
            }
            read_until(&mut stream, "never").await;
            count.fetch_add(1, Ordering::Relaxed);
        }
    })
    .await;
    let proxy = Proxy::start(&config(SERVER, "", &[addr])).await;
    // One leaves before the response has started, the other in the middle of it.
    for (gone, (path, response)) in [("/silent", 0), ("/download", 12)].into_iter().enumerate() {
        let mut client = TcpStream::connect(proxy.addr).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nhost: a\r\n\r\n");
        client.write_all(request.as_bytes()).await.unwrap();
        let mut start = vec![0; response];
        client.read_exact(&mut start).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(closed.load(Ordering::Relaxed), gone);
        drop(client);
        eventually("closed", || closed.load(Ordering::Relaxed) == gone + 1).await;
    }
}
