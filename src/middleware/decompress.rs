//! Streaming response decompression middleware.

use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures_util::{stream, Stream};
use http::header::{CONTENT_ENCODING, CONTENT_LENGTH};
use http::{Method, StatusCode};
use tokio::io::{AsyncRead, AsyncReadExt, BufReader, ReadBuf};

use crate::core::body::{Body, BoxStream};
use crate::core::error::{DecodeError, Error, Result};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Middleware that transparently decodes response bodies according to
/// `Content-Encoding`: `gzip` / `x-gzip`, `deflate` (zlib or raw), `br`, and
/// `zstd`.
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

/// Carries an original core error through `std::io::Error` without losing its
/// concrete type (for example [`crate::core::error::TimeoutError`]).
struct CoreIoError {
    error: Mutex<Option<Error>>,
}

impl std::fmt::Debug for CoreIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("core response body error")
    }
}

impl std::fmt::Display for CoreIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("core response body error")
    }
}

impl std::error::Error for CoreIoError {}

fn extract_core_error(err: &std::io::Error) -> Option<Error> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = err
        .get_ref()
        .map(|e| e as &(dyn std::error::Error + 'static));
    while let Some(source) = current {
        if let Some(wrapped) = source.downcast_ref::<CoreIoError>() {
            if let Some(core) = wrapped
                .error
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                return Some(core);
            }
        }
        current = source.source();
    }
    None
}

/// Convert an async reader into a stream of `Bytes` chunks, preserving core
/// errors that originated from the underlying response body stream.
fn reader_to_stream(
    reader: Box<dyn AsyncRead + Unpin + Send>,
) -> BoxStream<'static, Result<Bytes>> {
    Box::pin(stream::unfold(Some(reader), |state| async move {
        let mut reader = state?;
        let mut buf = BytesMut::with_capacity(16 * 1024);
        match reader.read_buf(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(buf.freeze()), Some(reader)))
            }
            Err(err) => {
                if let Some(core) = extract_core_error(&err) {
                    Some((Err(core), None))
                } else {
                    Some((
                        Err(Error::Decode(DecodeError::with_source(
                            "failed to decode response body",
                            err,
                        ))),
                        None,
                    ))
                }
            }
        }
    }))
}

#[cfg(feature = "deflate")]
mod deflate_auto {
    use super::*;

    fn is_zlib_header(bytes: &[u8]) -> bool {
        if bytes.len() < 2 {
            return false;
        }
        let cmf = bytes[0];
        let flg = bytes[1];
        (cmf & 0x0f) == 8 && (u16::from(cmf) * 256 + u16::from(flg)) % 31 == 0
    }

    /// Reader that first yields a small buffered prefix, then the inner reader.
    struct PrefixReader {
        prefix: Bytes,
        offset: usize,
        inner: Box<dyn AsyncRead + Unpin + Send>,
    }

    impl AsyncRead for PrefixReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if self.offset < self.prefix.len() && buf.remaining() > 0 {
                let n = (self.prefix.len() - self.offset).min(buf.remaining());
                buf.put_slice(&self.prefix[self.offset..self.offset + n]);
                self.offset += n;
                return Poll::Ready(Ok(()));
            }
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    /// Lazily chooses RFC 1950 zlib or raw deflate (RFC 1951) decoding after
    /// peeking at the first two bytes of the stream.
    pub(super) struct LazyDeflateDecoder {
        inner: Option<Box<dyn AsyncRead + Unpin + Send>>,
        prefix: Vec<u8>,
        eof: bool,
        decoder: Option<Box<dyn AsyncRead + Unpin + Send>>,
    }

    impl LazyDeflateDecoder {
        pub(super) fn new(inner: Box<dyn AsyncRead + Unpin + Send>) -> Self {
            Self {
                inner: Some(inner),
                prefix: Vec::with_capacity(2),
                eof: false,
                decoder: None,
            }
        }

        fn ensure_decoder(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            if self.decoder.is_some() {
                return Poll::Ready(Ok(()));
            }
            while self.prefix.len() < 2 && !self.eof {
                let Some(inner) = self.inner.as_mut() else {
                    break;
                };
                let mut tmp = [0u8; 2];
                let mut read_buf = ReadBuf::new(&mut tmp);
                match Pin::new(inner.as_mut()).poll_read(cx, &mut read_buf) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Ready(Ok(())) => {
                        let filled = read_buf.filled();
                        if filled.is_empty() {
                            self.eof = true;
                        } else {
                            self.prefix.extend_from_slice(filled);
                        }
                    }
                }
            }
            let inner = self
                .inner
                .take()
                .unwrap_or_else(|| Box::new(tokio::io::empty()));
            let prefix = Bytes::copy_from_slice(&self.prefix);
            let zlib = is_zlib_header(&prefix);
            let buffered = BufReader::new(PrefixReader {
                prefix,
                offset: 0,
                inner,
            });
            let decoder: Box<dyn AsyncRead + Unpin + Send> = if zlib {
                Box::new(async_compression::tokio::bufread::ZlibDecoder::new(
                    buffered,
                ))
            } else {
                Box::new(async_compression::tokio::bufread::DeflateDecoder::new(
                    buffered,
                ))
            };
            self.decoder = Some(decoder);
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncRead for LazyDeflateDecoder {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            match self.ensure_decoder(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(())) => {}
            }
            match self.decoder.as_mut() {
                Some(decoder) => Pin::new(decoder.as_mut()).poll_read(cx, buf),
                None => Poll::Ready(Ok(())),
            }
        }
    }
}

fn decoder_for(
    codec: Codec,
    input: Box<dyn AsyncRead + Unpin + Send>,
) -> Option<Box<dyn AsyncRead + Unpin + Send>> {
    match codec {
        #[cfg(feature = "gzip")]
        Codec::Gzip => Some(Box::new(
            async_compression::tokio::bufread::GzipDecoder::new(BufReader::new(input)),
        )),
        #[cfg(feature = "deflate")]
        Codec::Deflate => Some(Box::new(deflate_auto::LazyDeflateDecoder::new(input))),
        #[cfg(feature = "brotli")]
        Codec::Brotli => Some(Box::new(
            async_compression::tokio::bufread::BrotliDecoder::new(BufReader::new(input)),
        )),
        #[cfg(feature = "zstd")]
        Codec::Zstd => Some(Box::new(
            async_compression::tokio::bufread::ZstdDecoder::new(BufReader::new(input)),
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
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        loop {
            if !this.current.is_empty() {
                let n = this.current.len().min(buf.remaining());
                buf.put_slice(&this.current[..n]);
                this.current = this.current.slice(n..);
                return Poll::Ready(Ok(()));
            }
            if this.done {
                return Poll::Ready(Ok(()));
            }
            match Stream::poll_next(this.stream.as_mut(), cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => {
                    this.current = chunk;
                }
                Poll::Ready(Some(Err(err))) => {
                    this.done = true;
                    let wrapped = CoreIoError {
                        error: Mutex::new(Some(err)),
                    };
                    return Poll::Ready(Err(std::io::Error::other(wrapped)));
                }
                Poll::Ready(None) => {
                    this.done = true;
                    return Poll::Ready(Ok(()));
                }
            }
        }
    }
}

fn body_known_empty(body: &Body) -> bool {
    match body {
        Body::Empty => true,
        Body::Bytes(bytes) => bytes.is_empty(),
        Body::Stream(_) => false,
    }
}

#[async_trait::async_trait]
impl Middleware for Decompress {
    fn is_noop(&self, opts: &Options) -> bool {
        !opts.decompress
    }

    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        let is_head = req.method() == Method::HEAD;
        let decompress = opts.decompress;
        let mut resp = next.run(req, opts).await?;
        if !decompress {
            return Ok(resp);
        }
        if resp.headers().get(CONTENT_ENCODING).is_none() {
            return Ok(resp);
        }
        let Some(codecs) = parse_encodings(&resp) else {
            return Ok(resp);
        };

        // Bodies that cannot carry content must not be passed through a
        // decoder: empty streams would otherwise surface a spurious Decode
        // error.
        let status = resp.status();
        let content_length_zero = resp
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            == Some(0);
        let no_body = is_head
            || status.is_informational()
            || status == StatusCode::NO_CONTENT
            || status == StatusCode::NOT_MODIFIED
            || content_length_zero
            || body_known_empty(resp.body());
        if no_body {
            // HEAD and 304 responses carry no body but their headers describe
            // the selected representation (or reusable cached metadata), so
            // leave Content-Encoding and Content-Length intact.
            if !is_head && status != StatusCode::NOT_MODIFIED {
                resp.headers_mut().remove(CONTENT_ENCODING);
                resp.headers_mut().remove(CONTENT_LENGTH);
            }
            return Ok(resp);
        }

        let body = std::mem::replace(resp.body_mut(), Body::empty());
        *resp.body_mut() = decode_body(body, codecs);
        resp.headers_mut().remove(CONTENT_ENCODING);
        resp.headers_mut().remove(CONTENT_LENGTH);
        Ok(resp)
    }
}
