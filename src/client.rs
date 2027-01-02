//! The HTTP client for one upstream: its connections, and sending a request over one.
//!
//! HTTP/1.1 connections are driven by the task that serves the client, not by tasks of their own.
//! A pooling client normally hands every request to the connection's task and gets the response
//! handed back. Both hand-overs cost a wake-up, and most requests gain nothing from them: their
//! whole exchange is one write and one read. Only a response that is still arriving when its
//! headers are in gets a task, because from then on the two connections must be able to progress
//! independently.

use std::error::Error;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::client::conn::TrySendError;
use hyper::client::conn::http1::{self, SendRequest};
use hyper::header::{HOST, HeaderValue};
use hyper::http::uri::{Authority, PathAndQuery, Scheme};
use hyper::{Request, Response, Uri, Version};
use hyper_util::client::legacy;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::net::TcpStream;
use tower_service::Service;

use crate::config::{LimitsConfig, Protocol};
use crate::proxy::RequestBody;
use crate::sync::{millis, millis_between};

/// Shorter than the 60-75 s at which common servers close idle connections, so ballast usually
/// closes first and does not race a request against the upstream's FIN.
const IDLE_TIMEOUT: Duration = Duration::from_secs(50);

/// The settings a client is built from. A reload that leaves these alone keeps the client, and
/// with it the warm connections.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientSettings {
    /// Protocol spoken to the upstream.
    pub protocol: Protocol,
    /// Deadline for a TCP connect.
    pub connect_timeout: Duration,
    /// Unused connections to keep.
    pub max_idle_connections: usize,
}

/// Why there is no response.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// No connection, so the upstream has not seen the request.
    #[error("cannot connect")]
    Connect(#[source] Box<dyn Error + Send + Sync>),
    /// The connection failed before the response headers were complete.
    #[error("request failed")]
    Request(#[source] Box<dyn Error + Send + Sync>),
}

/// A handle; clones share the connections.
#[derive(Debug, Clone)]
pub enum Client {
    /// One connection per request in progress, reused afterwards.
    Http1(Arc<Http1>),
    /// Every request shares one connection, which needs a task of its own anyway.
    Http2(Arc<Http2>),
}

/// An HTTP/2 connection to one upstream.
#[derive(Debug)]
pub struct Http2 {
    address: Authority,
    client: legacy::Client<HttpConnector, RequestBody>,
}

impl Client {
    /// Builds a client. Connects on demand, not here.
    pub fn new(address: Authority, settings: &ClientSettings, limits: &LimitsConfig) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(settings.connect_timeout));
        connector.set_nodelay(true);
        // Every buffer is set explicitly: hyper's client defaults allow 2 MiB per HTTP/2 stream.
        let buffer = limits.max_buffer_bytes;
        match settings.protocol {
            Protocol::Http1 => Self::Http1(Arc::new(Http1 {
                // Cannot fail: the address has been parsed. An empty target would fail to connect.
                target: Uri::builder()
                    .scheme(Scheme::HTTP)
                    .authority(address.clone())
                    .path_and_query("/")
                    .build()
                    .unwrap_or_default(),
                host: HeaderValue::from_str(address.as_str()).ok(),
                connector,
                buffer: buffer as usize,
                max_idle: settings.max_idle_connections,
                idle: Mutex::default(),
            })),
            Protocol::Http2 => {
                let client = legacy::Client::builder(TokioExecutor::new())
                    .timer(TokioTimer::new())
                    .pool_timer(TokioTimer::new())
                    .pool_idle_timeout(IDLE_TIMEOUT)
                    .pool_max_idle_per_host(settings.max_idle_connections)
                    .http2_only(true)
                    .http2_initial_stream_window_size(buffer)
                    // All requests to this upstream share one connection, so its window must not
                    // be the per-client one: a single stalled client would block everybody else.
                    .http2_initial_connection_window_size(h2_upstream_window(limits))
                    .http2_max_send_buf_size(buffer as usize)
                    .build(connector);
                Self::Http2(Arc::new(Http2 { address, client }))
            }
        }
    }

    /// Sends a request and waits for the response headers. Dropping the future cancels the
    /// exchange.
    pub async fn request(
        &self,
        mut request: Request<RequestBody>,
    ) -> Result<Response<Incoming>, ClientError> {
        let path = path_and_query(request.uri());
        match self {
            Self::Http1(client) => {
                *request.uri_mut() = Uri::from(path);
                *request.version_mut() = Version::HTTP_11;
                client.request(request).await
            }
            Self::Http2(http2) => {
                let Http2 { address, client } = http2.as_ref();
                let mut parts = hyper::http::uri::Parts::default();
                parts.scheme = Some(Scheme::HTTP);
                parts.authority = Some(address.clone());
                parts.path_and_query = Some(path);
                *request.uri_mut() =
                    Uri::from_parts(parts).map_err(|e| ClientError::Request(e.into()))?;
                *request.version_mut() = Version::HTTP_2;
                client.request(request).await.map_err(|error| {
                    if error.is_connect() {
                        ClientError::Connect(error.into())
                    } else {
                        ClientError::Request(error.into())
                    }
                })
            }
        }
    }

    /// Closes connections that have been idle for too long, or that the upstream has closed.
    /// Nothing else notices while no requests come in.
    pub fn sweep(&self) {
        if let Self::Http1(client) = self {
            let now = millis();
            client.idle().retain_mut(|idle| idle.keep(now));
        }
        // The HTTP/2 client has its own timer.
    }
}

/// What the upstream gets to see of the target: path and query, byte for byte as they came.
fn path_and_query(uri: &Uri) -> PathAndQuery {
    uri.path_and_query()
        .cloned()
        .unwrap_or_else(|| PathAndQuery::from_static("/"))
}

/// Room for every admitted request to fill its stream window at once.
fn h2_upstream_window(limits: &LimitsConfig) -> u32 {
    const MAX: u32 = (1 << 31) - 1;
    limits
        .max_buffer_bytes
        .saturating_mul(limits.max_in_flight_requests)
        .min(MAX)
}

/// HTTP/1.1 connections to one upstream.
#[derive(Debug)]
pub struct Http1 {
    /// Where to connect.
    target: Uri,
    /// The `Host` for requests that came without one.
    host: Option<HeaderValue>,
    connector: HttpConnector,
    buffer: usize,
    max_idle: usize,
    /// Most recently used last. Held for a push or a pop, never across an `.await`.
    idle: Mutex<Vec<Idle>>,
}

/// An unused connection.
#[derive(Debug)]
struct Idle {
    connection: Box<Connection>,
    /// When it became unused, by [`millis`].
    since: u32,
}

impl Idle {
    /// Whether it is still worth having. Polling is how hyper learns that the upstream has hung up.
    fn keep(&mut self, now: u32) -> bool {
        Duration::from_millis(u64::from(millis_between(self.since, now))) < IDLE_TIMEOUT
            && self.connection.advance(&mut quiet()).is_pending()
    }
}

/// Both halves of a connection. hyper splits them so that the driver can run in a task of its own.
#[derive(Debug)]
struct Connection {
    sender: SendRequest<RequestBody>,
    /// Reads and writes. Dropped as soon as the connection is closed, which is what makes hyper
    /// give back a request that it has not started to write.
    driver: Option<http1::Connection<TokioIo<TcpStream>, RequestBody>>,
}

/// For polling something without leaving a waker behind.
fn quiet() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

impl Connection {
    /// Reads and writes as far as possible. Ready means the connection is closed.
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(driver) = &mut self.driver {
            // An error also reaches the exchange waiting for a response, if there is one.
            let _ = ready!(Pin::new(driver).poll(cx));
            self.driver = None;
        }
        Poll::Ready(())
    }

    /// Ready once it can take another request (`true`) or never will again (`false`).
    fn poll_reusable(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        if self.sender.is_ready() {
            return Poll::Ready(true);
        }
        match self.advance(cx) {
            Poll::Ready(()) => Poll::Ready(false),
            Poll::Pending if self.sender.is_ready() => Poll::Ready(true),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Sends a request and drives the connection until the response headers are in.
    async fn exchange(
        &mut self,
        request: Request<RequestBody>,
    ) -> Result<Response<Incoming>, Box<TrySendError<Request<RequestBody>>>> {
        let mut response = pin!(self.sender.try_send_request(request));
        poll_fn(|cx| match self.advance(cx) {
            // Only the driver can complete the response, and it has just run, in this very task.
            // With a real waker the task would wake itself up for nothing, once per request.
            Poll::Pending => response.as_mut().poll(&mut quiet()),
            Poll::Ready(()) => response.as_mut().poll(cx),
        })
        .await
        .map_err(Box::new)
    }
}

impl Http1 {
    fn idle(&self) -> MutexGuard<'_, Vec<Idle>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The most recently used connection, which is the one least likely to be closed by now.
    fn take(&self) -> Option<Box<Connection>> {
        self.idle().pop().map(|idle| idle.connection)
    }

    fn put(&self, connection: Box<Connection>) {
        let mut idle = self.idle();
        if idle.len() < self.max_idle {
            idle.push(Idle {
                connection,
                since: millis(),
            });
        }
    }

    async fn connect(&self) -> Result<Box<Connection>, ClientError> {
        // A connector is a handle, cloned because `call` wants it mutable.
        let io = self
            .connector
            .clone()
            .call(self.target.clone())
            .await
            .map_err(|e| ClientError::Connect(e.into()))?;
        let (sender, driver) = http1::Builder::new()
            .max_buf_size(self.buffer)
            .handshake(io)
            .await
            .map_err(|e| ClientError::Connect(e.into()))?;
        Ok(Box::new(Connection {
            sender,
            driver: Some(driver),
        }))
    }

    async fn request(
        self: &Arc<Self>,
        mut request: Request<RequestBody>,
    ) -> Result<Response<Incoming>, ClientError> {
        if !request.headers().contains_key(HOST)
            && let Some(host) = &self.host
        {
            request.headers_mut().insert(HOST, host.clone());
        }
        // Each round uses up an idle connection, or else ends with a new one.
        loop {
            let (mut connection, reused) = match self.take() {
                Some(connection) => (connection, true),
                None => (self.connect().await?, false),
            };
            match connection.exchange(request).await {
                Ok(response) => {
                    self.release(connection);
                    return Ok(response);
                }
                Err(mut error) => match error.take_message() {
                    // The upstream had closed it, before any of the request was written.
                    Some(unsent) if reused => request = unsent,
                    _ => return Err(ClientError::Request(error.into_error().into())),
                },
            }
        }
    }

    /// Puts a connection back once its response has been read, which is mostly at once.
    fn release(self: &Arc<Self>, mut connection: Box<Connection>) {
        if connection.sender.is_ready() {
            self.put(connection);
        } else if connection.driver.is_some() {
            let pool = Arc::clone(self);
            // Ends with the exchange: when both bodies are through, when the connection breaks, or
            // when the response body is dropped because the client has left.
            tokio::spawn(async move {
                if poll_fn(|cx| connection.poll_reusable(cx)).await {
                    pool.put(connection);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// An upstream that serves one connection at a time and hands each to `serve`.
    async fn upstream<F>(serve: impl Fn(TcpStream) -> F + Send + 'static) -> Authority
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(serve(stream));
            }
        });
        address.parse().unwrap()
    }

    /// Answers every request on the connection after `delay`.
    async fn answer(mut stream: TcpStream, delay: Duration) {
        let mut buffer = [0; 1024];
        while stream.read(&mut buffer).await.is_ok_and(|n| n > 0) {
            tokio::time::sleep(delay).await;
            let response = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";
            stream.write_all(response).await.unwrap();
        }
    }

    fn client(address: Authority, max_idle_connections: usize) -> (Client, Arc<Http1>) {
        let settings = ClientSettings {
            protocol: Protocol::Http1,
            connect_timeout: Duration::from_secs(1),
            max_idle_connections,
        };
        let client = Client::new(address, &settings, &LimitsConfig::default());
        let Client::Http1(pool) = client.clone() else {
            panic!("not an HTTP/1.1 client");
        };
        (client, pool)
    }

    async fn get(client: &Client) -> Result<Response<Incoming>, ClientError> {
        client.request(Request::new(RequestBody::default())).await
    }

    #[tokio::test]
    async fn only_so_many_idle_connections_are_kept() {
        let address = upstream(|stream| answer(stream, Duration::from_millis(50))).await;
        let (client, pool) = client(address, 2);
        let (a, b, c) = tokio::join!(get(&client), get(&client), get(&client));
        assert!(a.is_ok() && b.is_ok() && c.is_ok());
        assert_eq!(pool.idle().len(), 2);
    }

    #[tokio::test]
    async fn sweeping_closes_what_the_upstream_has_closed_or_nobody_has_used() {
        // Hangs up 20 ms after the first answer, without having announced it.
        let address = upstream(|stream| async {
            let _ = tokio::time::timeout(Duration::from_millis(20), answer(stream, Duration::ZERO))
                .await;
        })
        .await;
        let (client, pool) = client(address, 2);
        get(&client).await.unwrap();
        client.sweep();
        assert_eq!(pool.idle().len(), 1);
        tokio::time::sleep(Duration::from_millis(60)).await;
        client.sweep();
        assert_eq!(pool.idle().len(), 0);

        get(&client).await.unwrap();
        let long_ago = millis().wrapping_sub(IDLE_TIMEOUT.as_millis() as u32);
        pool.idle()[0].since = long_ago;
        client.sweep();
        assert_eq!(pool.idle().len(), 0);
    }

    #[tokio::test]
    async fn requests_get_past_connections_that_have_died_meanwhile() {
        let address = upstream(|stream| async {
            let _ = tokio::time::timeout(Duration::from_millis(20), answer(stream, Duration::ZERO))
                .await;
        })
        .await;
        let (client, pool) = client(address, 8);
        let (a, b) = tokio::join!(get(&client), get(&client));
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(pool.idle().len(), 2);
        tokio::time::sleep(Duration::from_millis(60)).await;
        get(&client).await.unwrap();
        assert_eq!(pool.idle().len(), 1, "both dead ones are gone");
    }

    #[tokio::test]
    async fn refusals_and_broken_connections_are_told_apart() {
        let silent = upstream(|stream| async { drop(stream) }).await;
        let error = get(&client(silent, 1).0).await.unwrap_err();
        assert!(matches!(error, ClientError::Request(_)), "{error:?}");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        drop(listener);
        let error = get(&client(address.parse().unwrap(), 1).0)
            .await
            .unwrap_err();
        assert!(matches!(error, ClientError::Connect(_)), "{error:?}");
    }
}
