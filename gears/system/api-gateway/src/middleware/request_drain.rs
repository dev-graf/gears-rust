//! Keep reading an HTTP/1 request body that an answer left unfinished, so the answer
//! reaches the client before the connection closes.
//!
//! hyper's HTTP/1 server closes a connection whose request body was dropped before its
//! end. Closing a socket with request bytes still unread makes the kernel send a reset,
//! and the reset can overtake the answer (RFC 9112 §9.6, lingering close): a client still
//! sending the body sees a broken connection instead of the gateway's `401`, `413`, `429`
//! or timeout answer, and a proxy in front reports its own `502`/`503` instead. Any layer
//! can answer before the body is read, as can a handler, so the body is wrapped outside
//! all of them.
//!
//! HTTP/2 ends a stream on its own, without closing the connection, so its bodies are left
//! as they are.

use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use axum::{Router, body::Body, extract::Request};
use bytes::Bytes;
use http::Version;
use http_body::{Body as HttpBody, Frame, SizeHint};

/// How long a body left unfinished keeps being read after its answer.
const LINGER: Duration = Duration::from_secs(5);

/// Bodies read on after their answer at one time. Past it a body is dropped at once and its
/// connection closed, as without this layer, so a burst of refused uploads cannot hold that
/// many reads.
const LINGERING_AT_ONCE: usize = 256;

/// The permits of [`LINGERING_AT_ONCE`].
static LINGERING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(LINGERING_AT_ONCE);

/// Layer [`linger`] outside every other layer of `router`.
pub fn apply(router: Router) -> Router {
    router.layer(tower::util::MapRequestLayer::new(linger))
}

/// Wraps the body of an HTTP/1 request in [`Lingering`]; other requests pass unchanged.
fn linger(request: Request) -> Request {
    if request.version() >= Version::HTTP_2 {
        return request;
    }
    request.map(|body| Body::new(Lingering(Some(body))))
}

/// A request body that, dropped before its end, is read and discarded on its own task for
/// [`LINGER`], so the connection is not closed under the answer. A body read to its end,
/// or one that never had any, costs nothing.
struct Lingering(Option<Body>);

impl HttpBody for Lingering {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match self.get_mut().0.as_mut() {
            Some(inner) => Pin::new(inner).poll_frame(cx),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.0.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.0
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), HttpBody::size_hint)
    }
}

impl Drop for Lingering {
    fn drop(&mut self) {
        let Some(mut body) = self.0.take().filter(|body| !body.is_end_stream()) else {
            return;
        };
        // Outside a runtime there is no connection left to protect.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Ok(permit) = LINGERING.try_acquire() else {
            return;
        };
        runtime.spawn(async move {
            let _permit = permit;
            let drain = async {
                // Stops at the end of the body or at the first error, such as a disconnect.
                while let Some(Ok(_)) =
                    std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
                {
                }
            };
            // Past the window the body is dropped and hyper closes the connection.
            if tokio::time::timeout(LINGER, drain).await.is_err() {
                tracing::debug!("request body unfinished after the linger window; closing");
            }
        });
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use futures_util::stream;
    use tokio::sync::mpsc;

    /// A request whose body arrives through the returned sender.
    fn streamed(version: Version) -> (mpsc::Sender<Result<Bytes, std::io::Error>>, Request) {
        let (sender, mut receiver) = mpsc::channel(1);
        let body = Body::from_stream(stream::poll_fn(move |cx| receiver.poll_recv(cx)));
        let request = Request::builder().version(version).body(body).unwrap();
        (sender, request)
    }

    #[tokio::test(start_paused = true)]
    async fn an_unfinished_http1_body_is_read_for_the_linger_window_then_released() {
        let (sender, request) = streamed(Version::HTTP_11);
        drop(linger(request));
        // The drain task takes each chunk the client still sends.
        for _ in 0..3 {
            sender.send(Ok(Bytes::from_static(b"chunk"))).await.unwrap();
        }
        tokio::time::sleep(LINGER.saturating_sub(Duration::from_millis(1))).await;
        sender.send(Ok(Bytes::from_static(b"late"))).await.unwrap();
        // Past the window the body is released, so the connection can close.
        tokio::time::sleep(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
        assert!(sender.is_closed(), "the body outlived its linger window");
    }

    #[tokio::test]
    async fn an_http2_body_is_released_at_once() {
        let (sender, request) = streamed(Version::HTTP_2);
        drop(linger(request));
        assert!(sender.is_closed());
    }
}
