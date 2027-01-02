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
use tokio::time::error::Elapsed;

use crate::client::ClientError;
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

/// A request body on its way upstream. Most requests have none, and then there is nothing to watch.
#[derive(Debug, Default)]
pub struct RequestBody(Option<Watched>);

#[derive(Debug)]
struct Watched {
    inner: Incoming,
    upload: Arc<Upload>,
}

impl Watched {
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
        let Some(body) = &mut self.0 else {
            return Poll::Ready(None);
        };
        // hyper polls only when it has room to send. If the client has nothing for it, the
        // exchange is waiting on the client; if it does, the next move is the upstream's.
        body.mark(CLIENTS_TURN);
        let frame = ready!(Pin::new(&mut body.inner).poll_frame(cx));
        body.mark(match &frame {
            Some(Err(_)) => CLIENT_FAILED,
            // hyper may skip the final poll once is_end_stream() is true.
            Some(Ok(_)) if !body.inner.is_end_stream() => UPSTREAMS_TURN,
            Some(Ok(_)) | None => finished_now(),
        });
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|body| body.inner.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        self.0
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), |body| body.inner.size_hint())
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
    /// `None` if there is nothing to upload, which makes it the upstream's turn from the start.
    upload: Option<Arc<Upload>>,
    /// What a failure costs the upstream's latency average.
    penalty: Duration,
    /// When it was dispatched, in microseconds but at least [`FIRST_TIME`].
    began: u64,
    settled: bool,
}

impl<'a> Exchange<'a> {
    /// Starts an exchange and wraps its request body, `None` being an empty one.
    pub fn begin(
        metrics: &'a Metrics,
        upstream: Arc<Upstream>,
        admitted: Admitted,
        body: Option<Incoming>,
        penalty: Duration,
    ) -> (Self, RequestBody) {
        let body = body.map(|inner| Watched {
            inner,
            upload: Arc::new(Upload::new(UPSTREAMS_TURN)), // Connecting comes first.
        });
        let exchange = Self {
            metrics,
            upstream,
            admitted: Some(admitted),
            upload: body.as_ref().map(|body| Arc::clone(&body.upload)),
            penalty,
            began: finished_now(),
            settled: false,
        };
        (exchange, RequestBody(body))
    }

    /// Records the outcome and names the error, if there is one.
    pub fn settle(
        mut self,
        result: Result<Result<Response<Incoming>, ClientError>, Elapsed>,
    ) -> Result<Response<Incoming>, ProxyError> {
        self.settled = true;
        let upload = self.upload();
        match result {
            Ok(Ok(response)) if response.status() == StatusCode::SWITCHING_PROTOCOLS => {
                self.failed();
                Err(ProxyError::BadResponse)
            }
            Ok(Ok(response)) => {
                if response.status().is_server_error() {
                    self.failed();
                } else if let Some(admitted) = self.admitted.take() {
                    let latency = self.count();
                    self.upstream.succeeded(admitted, latency, millis());
                }
                Ok(response)
            }
            Ok(Err(_)) if upload == CLIENT_FAILED => Err(ProxyError::ClientAborted),
            Err(_) if upload == CLIENTS_TURN => Err(ProxyError::ClientTimeout),
            Ok(Err(error)) => {
                self.failed();
                Err(match error {
                    ClientError::Connect(_) => ProxyError::Connect(error),
                    ClientError::Request(_) => ProxyError::Upstream(error),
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

    /// Adds this exchange to the latency histograms and returns [`Self::waited`]. Called for every outcome that is the
    /// upstream's doing, and only for those, so that clients cannot distort the percentiles.
    ///
    /// Without a finished upload there is no better starting point than the dispatch: the upstream
    /// refused the connection, or answered early.
    fn count(&self) -> Option<Duration> {
        let waited = self.waited();
        let since_dispatch = || Duration::from_micros(micros().saturating_sub(self.began));
        let latency = waited.unwrap_or_else(since_dispatch);
        self.metrics.latency.record(latency);
        self.upstream.metrics.latency.record(latency);
        waited
    }

    fn upload(&self) -> u64 {
        self.upload
            .as_ref()
            .map_or(self.began, |upload| upload.load(Ordering::Relaxed))
    }

    /// How long the upstream alone has kept us waiting: time since the upload ended. `None` while
    /// the upload is running, when elapsed time says more about the client's link.
    fn waited(&self) -> Option<Duration> {
        let finished = self.upload();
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
