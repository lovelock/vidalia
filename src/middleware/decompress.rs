//! Streaming response decompression middleware.

use bytes::{Bytes, BytesMut};
use futures_util::{stream, Stream};
use http::header::{CONTENT_ENCODING, CONTENT_LENGTH};
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};

use crate::core::body::{Body, BoxStream};
use crate::core::error::{DecodeError, Error, Result};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Middleware that transparently decodes response bodies according to
/// `Content-Encoding`: `gzip` / `x-gzip`, `deflate`, `br`, and `zstd`.
///
/// Decoding is streaming; the response body is never buffered as a whole.
#[derive(Clone, Copy, Debug, Default)]
pub struct Decompress;

impl Decompress {
    /// Create the decompression middleware.
    pub fn new() -> Self {
        Self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    Gzip,
    Deflate,
    Brotli,
    Zstd,
}

fn parse_codec(token: &str) -> Option<Option<Codec>> {
    match token.trim().to_ascii_lowercase().as_str() {
        "" | "identity" => Some(None),
        "gzip" | "x-gzip" => Some(Some(Codec::Gzip)),
        "deflate" => Some(Some(Codec::Deflate)),
        "br" => Some(Some(Codec::Brotli)),
        "zstd" => Some(Some(Codec::Zstd)),
        _ => None,
    }
}

/// Convert an async reader into a stream of `Bytes` chunks.
fn reader_to_stream(reader: Box<dyn AsyncRead + Unpin + Send>) -> BoxStream<'static, Result<Bytes>> {
    Box::pin(stream::unfold(
        Some(reader),
        |state| async move {
            let mut reader = state?;
            let mut buf = BytesMut::with_capacity(16 * 1024);
            match reader.read_buf(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((Ok(buf.freeze()), Some(reader)))
                }
                Err(err) => Some((
                    Err(Error::Decode(DecodeError::with_source(
                        "failed to decode response body",
                        err,
                    ))),
                    None,
                )),
            }
        },
    ))
}

fn decoder_for(codec: Codec, input: Box<dyn AsyncRead + Unpin + Send>) -> Option<Box<dyn AsyncRead + Unpin + Send>> {
    let buffered = BufReader::new(input);
    match codec {
        #[cfg(feature = "gzip")]
        Codec::Gzip => Some(Box::new(
            async_compression::tokio::bufread::GzipDecoder::new(buffered),
        )),
        #[cfg(feature = "deflate")]
        Codec::Deflate => Some(Box::new(
            async_compression::tokio::bufread::DeflateDecoder::new(buffered),
        )),
        #[cfg(feature = "brotli")]
        Codec::Brotli => Some(Box::new(
            async_compression::tokio::bufread::BrotliDecoder::new(buffered),
        )),
        #[cfg(feature = "zstd")]
        Codec::Zstd => Some(Box::new(
            async_compression::tokio::bufread::ZstdDecoder::new(buffered),
        )),
        #[allow(unreachable_patterns)]
        _ => None,
    }
}

fn supported_at_compile_time(codec: Codec) -> bool {
    match codec {
        Codec::Gzip => cfg!(feature = "gzip"),
        Codec::Deflate => cfg!(feature = "deflate"),
        Codec::Brotli => cfg!(feature = "brotli"),
        Codec::Zstd => cfg!(feature = "zstd"),
    }
}

/// Parse the `Content-Encoding` header. Returns `None` when decoding should not
/// be attempted (no encodings, identity only, or an unsupported encoding).
fn parse_encodings(resp: &Response) -> Option<Vec<Codec>> {
    let mut values = Vec::new();
    for header in resp.headers().get_all(CONTENT_ENCODING) {
        let Ok(text) = header.to_str() else {
            return None;
        };
        for part in text.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            if let Some(codec) = parse_codec(part)? {
                values.push(codec);
            }
        }
    }
    if values.is_empty() {
        return None;
    }
    if values.iter().any(|c| !supported_at_compile_time(*c)) {
        return None;
    }
    values.reverse();
    Some(values)
}

fn decode_body(body: Body, codecs: Vec<Codec>) -> Body {
    let reader: Box<dyn AsyncRead + Unpin + Send> = match body {
        Body::Empty => Box::new(tokio::io::empty()),
        Body::Bytes(bytes) => Box::new(std::io::Cursor::new(bytes)),
        Body::Stream(stream) => Box::new(StreamReader {
            stream: Body::Stream(stream).into_stream(),
            current: Bytes::new(),
            done: false,
        }),
    };

    let mut current = reader;
    for codec in codecs {
        match decoder_for(codec, current) {
            Some(next) => current = next,
            None => return Body::empty(),
        }
    }
    Body::from_stream(reader_to_stream(current))
}

/// Bridges a `Stream` of body chunks to `tokio::io::AsyncRead`.
struct StreamReader {
    stream: BoxStream<'static, Result<Bytes>>,
    current: Bytes,
    done: bool,
}

impl AsyncRead for StreamReader {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        loop {
            if !this.current.is_empty() {
                let n = this.current.len().min(buf.remaining());
                buf.put_slice(&this.current[..n]);
                this.current = this.current.slice(n..);
                return std::task::Poll::Ready(Ok(()));
            }
            if this.done {
                return std::task::Poll::Ready(Ok(()));
            }
            match Stream::poll_next(this.stream.as_mut(), cx) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    this.current = chunk;
                }
                std::task::Poll::Ready(Some(Err(err))) => {
                    this.done = true;
                    return std::task::Poll::Ready(Err(std::io::Error::other(err.to_string())));
                }
                std::task::Poll::Ready(None) => {
                    this.done = true;
                    return std::task::Poll::Ready(Ok(()));
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl Middleware for Decompress {
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        let mut resp = next.run(req, opts.clone()).await?;
        if !opts.decompress {
            return Ok(resp);
        }
        let Some(codecs) = parse_encodings(&resp) else {
            return Ok(resp);
        };

        let body = std::mem::replace(resp.body_mut(), Body::empty());
        *resp.body_mut() = decode_body(body, codecs);
        resp.headers_mut().remove(CONTENT_ENCODING);
        resp.headers_mut().remove(CONTENT_LENGTH);
        Ok(resp)
    }
}
