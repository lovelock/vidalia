//! Request and response bodies.

use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures_core::Stream;
use http_body::{Body as HttpBody, Frame, SizeHint};

use crate::core::error::{Error, Result};

/// A boxed `http_body::Body` with this crate's data and error types.
pub type BoxBody = Pin<Box<dyn HttpBody<Data = Bytes, Error = Error> + Send + 'static>>;

/// A boxed stream.
pub type BoxStream<'a, T> = Pin<Box<dyn Stream<Item = T> + Send + 'a>>;

/// A request or response body.
///
/// `Empty` and `Bytes` are replayable (cloning a `Bytes` body is O(1));
/// `Stream` is a one-shot streaming body.
#[derive(Default)]
pub enum Body {
    /// No body.
    #[default]
    Empty,
    /// In-memory body, cheaply cloneable.
    Bytes(Bytes),
    /// A one-shot streaming body.
    Stream(BoxBody),
}

impl Body {
    /// An empty body.
    pub fn empty() -> Self {
        Body::Empty
    }

    /// A body containing the given bytes.
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Body::Bytes(bytes.into())
    }

    /// A streaming body from a stream of byte chunks.
    pub fn from_stream<S>(stream: S) -> Self
    where
        S: Stream<Item = Result<Bytes>> + Send + 'static,
    {
        let mapped = futures_util::StreamExt::map(stream, |item| item.map(Frame::data));
        let body = http_body_util::StreamBody::new(mapped);
        Body::Stream(Box::pin(body))
    }

    /// Whether this body can be replayed without consuming it.
    pub fn is_replayable(&self) -> bool {
        matches!(self, Body::Empty | Body::Bytes(_))
    }

    /// Whether this body is known to be empty.
    pub fn is_empty(&self) -> bool {
        match self {
            Body::Empty => true,
            Body::Bytes(b) => b.is_empty(),
            Body::Stream(_) => false,
        }
    }

    /// Clone only `Empty` and `Bytes`; streaming bodies return `None`.
    pub fn try_clone(&self) -> Option<Body> {
        match self {
            Body::Empty => Some(Body::Empty),
            Body::Bytes(b) => Some(Body::Bytes(b.clone())),
            Body::Stream(_) => None,
        }
    }

    /// Consume the body and collect all bytes.
    pub async fn collect(mut self) -> Result<Bytes> {
        let mut out = BytesMut::new();
        loop {
            let frame = poll_fn(|cx| Pin::new(&mut self).poll_frame(cx)).await;
            match frame {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        out.extend_from_slice(&data);
                    }
                }
                Some(Err(err)) => return Err(err),
                None => return Ok(out.freeze()),
            }
        }
    }

    /// Convert this body into a stream of byte chunks.
    pub fn into_stream(self) -> BoxStream<'static, Result<Bytes>> {
        let stream = http_body_util::BodyDataStream::new(self);
        Box::pin(stream)
    }

}


impl fmt::Debug for Body {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Body::Empty => f.write_str("Body::Empty"),
            Body::Bytes(b) => f.debug_tuple("Body::Bytes").field(&b.len()).finish(),
            Body::Stream(_) => f.write_str("Body::Stream(..)"),
        }
    }
}

impl From<Bytes> for Body {
    fn from(value: Bytes) -> Self {
        Body::Bytes(value)
    }
}

impl From<Vec<u8>> for Body {
    fn from(value: Vec<u8>) -> Self {
        Body::Bytes(Bytes::from(value))
    }
}

impl From<String> for Body {
    fn from(value: String) -> Self {
        Body::Bytes(Bytes::from(value))
    }
}

impl From<&'static str> for Body {
    fn from(value: &'static str) -> Self {
        Body::Bytes(Bytes::from_static(value.as_bytes()))
    }
}

impl From<&'static [u8]> for Body {
    fn from(value: &'static [u8]) -> Self {
        Body::Bytes(Bytes::from_static(value))
    }
}

impl HttpBody for Body {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        // `Body` is always Unpin: `Pin<Box<T>>` is Unpin regardless of `T`.
        match self.get_mut() {
            Body::Empty => Poll::Ready(None),
            Body::Bytes(bytes) => {
                if bytes.is_empty() {
                    Poll::Ready(None)
                } else {
                    let data = std::mem::replace(bytes, Bytes::new());
                    Poll::Ready(Some(Ok(Frame::data(data))))
                }
            }
            Body::Stream(body) => body.as_mut().poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Body::Empty => true,
            Body::Bytes(bytes) => bytes.is_empty(),
            Body::Stream(body) => body.as_ref().is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Body::Empty => SizeHint::with_exact(0),
            Body::Bytes(bytes) => SizeHint::with_exact(bytes.len() as u64),
            Body::Stream(body) => body.as_ref().size_hint(),
        }
    }
}
