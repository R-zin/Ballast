//! The response body type, which keeps a request's guards alive until its last byte.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use http_body_util::Full;
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use tokio::sync::OwnedSemaphorePermit;

use crate::sync::InFlightGuard;

/// Resources a proxied request holds until its response body is finished.
#[derive(Debug)]
pub struct Guards {
    pub _in_flight: InFlightGuard,
    pub _admission: OwnedSemaphorePermit,
}

/// A response body: relayed from an upstream, or produced by ballast itself.
///
/// Releasing the guards when the *handler* returns would be too early, as the body has not been
/// streamed yet. hyper owns the body and drops it on completion, on error and on client
/// disconnect alike, so tying the guards to it covers every ending.
#[derive(Debug)]
pub struct TrackedBody {
    inner: Inner,
    _guards: Option<Guards>,
}

#[derive(Debug)]
enum Inner {
    Relayed(Incoming),
    Local(Full<Bytes>),
}

impl TrackedBody {
    /// Streams an upstream body without buffering it.
    pub fn relayed(body: Incoming, guards: Guards) -> Self {
        Self {
            inner: Inner::Relayed(body),
            _guards: Some(guards),
        }
    }

    /// A small in-memory body.
    pub fn local(bytes: impl Into<Bytes>) -> Self {
        Self {
            inner: Inner::Local(Full::new(bytes.into())),
            _guards: None,
        }
    }
}

impl Body for TrackedBody {
    type Data = Bytes;
    type Error = hyper::Error;

    /// Pulls one chunk. hyper calls this only when the client connection can take more data, and
    /// that is the whole backpressure mechanism: no poll means no upstream read, so the
    /// upstream's TCP or HTTP/2 window fills and it stops sending.
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        match &mut self.inner {
            Inner::Relayed(body) => Pin::new(body).poll_frame(cx),
            Inner::Local(body) => {
                let frame = ready!(Pin::new(body).poll_frame(cx));
                Poll::Ready(frame.map(|f| f.map_err(|never| match never {})))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.inner {
            Inner::Relayed(body) => body.is_end_stream(),
            Inner::Local(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.inner {
            Inner::Relayed(body) => body.size_hint(),
            Inner::Local(body) => body.size_hint(),
        }
    }
}
