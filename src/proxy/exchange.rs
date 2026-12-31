//! Decides what each exchange says about the upstream, and what it does not.
//!
//! Latency scores and circuit breakers steer everyone's traffic, so a client must
//! not be able to ruin a healthy upstream's record by uploading slowly or hanging up. The request
//! body is therefore watched as it passes through, to know at any moment whose turn it is.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::{Response, StatusCode};
use hyper_util::client::legacy::Error as ClientError;
use tokio::time::error::Elapsed;

use crate::error::ProxyError;
use crate::metrics::Metrics;
use crate::sync::{micros, millis};
use crate::upstream::{Admitted, Upstream};

/// Upload progress, in one word shared by the request body and the [`Exchange`].
///
/// The body is polled by the client's connection task while the exchange sits in the handler, so
/// this crosses threads. Below [`FIRST_TIME`] the values are the states here; anything else is the
/// moment the upload finished, in microseconds.
type Upload = AtomicU64;
const UPSTREAMS_TURN: u64 = 0;
const CLIENTS_TURN: u64 = 1;
const CLIENT_FAILED: u64 = 2;
const FIRST_TIME: u64 = 3;

/// A request body on its way upstream.
#[derive(Debug)]
pub struct RequestBody {
    inner: Incoming,
    upload: Arc<Upload>,
}

impl RequestBody {
    fn mark(&self, state: u64) {
        self.upload.store(state, Ordering::Relaxed);
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        // hyper polls only when it has room to send. If the client has nothing for it, the
        // exchange is waiting on the client; if it does, the next move is the upstream's.
        self.mark(CLIENTS_TURN);
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        self.mark(match &frame {
            Some(Err(_)) => CLIENT_FAILED,
            // hyper may skip the final poll once is_end_stream() is true.
            Some(Ok(_)) if !self.inner.is_end_stream() => UPSTREAMS_TURN,
            Some(Ok(_)) | None => finished_now(),
        });
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

fn finished_now() -> u64 {
    micros().max(FIRST_TIME)
}

/// One request/response exchange, from dispatch to response headers.
#[derive(Debug)]
pub struct Exchange<'a> {
    metrics: &'a Metrics,
    upstream: Arc<Upstream>,
    /// Taken when the outcome is reported. Dropping it instead is neutral for the circuit breaker.
    admitted: Option<Admitted>,
    upload: Arc<Upload>,
    /// What a failure costs the upstream's latency average.
    penalty: Duration,
    /// When it was dispatched, in microseconds.
    began: u64,
    settled: bool,
}

impl<'a> Exchange<'a> {
    /// Starts an exchange and wraps its request body.
    pub fn begin(
        metrics: &'a Metrics,
        upstream: Arc<Upstream>,
        admitted: Admitted,
        body: Incoming,
        penalty: Duration,
    ) -> (Self, RequestBody) {
        let upload = Arc::new(Upload::new(if body.is_end_stream() {
            finished_now()
        } else {
            UPSTREAMS_TURN // Connecting comes first.
        }));
        let exchange = Self {
            metrics,
            upstream,
            admitted: Some(admitted),
            upload: Arc::clone(&upload),
            penalty,
            began: micros(),
            settled: false,
        };
        let body = RequestBody {
            inner: body,
            upload,
        };
        (exchange, body)
    }

    /// Records the outcome and names the error, if there is one.
    pub fn settle(
        mut self,
        result: Result<Result<Response<Incoming>, ClientError>, Elapsed>,
    ) -> Result<Response<Incoming>, ProxyError> {
        self.settled = true;
        let upload = self.upload.load(Ordering::Relaxed);
        match result {
            Ok(Ok(response)) if response.status() == StatusCode::SWITCHING_PROTOCOLS => {
                self.failed();
                Err(ProxyError::BadResponse)
            }
            Ok(Ok(response)) => {
                if response.status().is_server_error() {
                    self.failed();
                } else if let Some(admitted) = self.admitted.take() {
                    self.count();
                    let latency = self.waited();
                    self.upstream.succeeded(admitted, latency, millis());
                }
                Ok(response)
            }
            Ok(Err(_)) if upload == CLIENT_FAILED => Err(ProxyError::ClientAborted),
            Err(_) if upload == CLIENTS_TURN => Err(ProxyError::ClientTimeout),
            Ok(Err(error)) => {
                self.failed();
                Err(if error.is_connect() {
                    ProxyError::Connect(error)
                } else {
                    ProxyError::Upstream(error)
                })
            }
            Err(_) => {
                self.failed();
                Err(ProxyError::Timeout)
            }
        }
    }

    fn failed(&mut self) {
        if let Some(admitted) = self.admitted.take() {
            self.count();
            self.upstream.failed(admitted, self.penalty, millis());
        }
    }

    /// Adds this exchange to the latency histograms. Called for every outcome that is the
    /// upstream's doing, and only for those, so that clients cannot distort the percentiles.
    ///
    /// Without a finished upload there is no better starting point than the dispatch: the upstream
    /// refused the connection, or answered early.
    fn count(&self) {
        let since_dispatch = || Duration::from_micros(micros().saturating_sub(self.began));
        let latency = self.waited().unwrap_or_else(since_dispatch);
        self.metrics.latency.record(latency);
        self.upstream.metrics.latency.record(latency);
    }

    /// How long the upstream alone has kept us waiting: time since the upload ended. `None` while
    /// the upload is running, when elapsed time says more about the client's link.
    fn waited(&self) -> Option<Duration> {
        let finished = self.upload.load(Ordering::Relaxed);
        (finished >= FIRST_TIME).then(|| Duration::from_micros(micros().saturating_sub(finished)))
    }
}

impl Drop for Exchange<'_> {
    /// Dropped unsettled: the client left before the response came. If clients give up sooner than
    /// `response_timeout`, this is the *only* evidence that an upstream has become slow. Without
    /// it, the upstream would keep its old, good score and go on receiving traffic.
    ///
    /// The circuit breaker is not told. Leaving early is up to the client, and anyone could open
    /// everyone's circuits by hanging up a few times.
    fn drop(&mut self) {
        if !self.settled
            && let Some(latency) = self.waited()
        {
            self.upstream.record_latency_at_least(latency, millis());
        }
    }
}
