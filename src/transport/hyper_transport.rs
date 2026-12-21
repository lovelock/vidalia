//! Hyper-based transport handler with connection pooling, timeouts,
//! progress and statistics.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream;
use futures_util::{StreamExt, TryStreamExt};
use http::{Method, Request as HttpRequest, Response as HttpResponse, StatusCode, Uri, Version};
use http_body::{Body as HttpBody, Frame, SizeHint};
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;

use crate::core::body::Body;
use crate::core::error::{
    BodyError, BuilderError, ConnectError, Error, ProxyError, Result, TimeoutError, TimeoutPhase,
    TlsError,
};
use crate::core::options::{
    Direction, HttpVersionPreference, Options, Progress, TransferStats,
};
#[cfg(feature = "proxy")]
use crate::core::options::ProxyConfig;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::Handler;
use crate::core::tls::{TlsBackend, TlsConfig};

type LegacyError = hyper_util::client::legacy::Error;

/// Adapter `hyper` accepts as a request body.
///
/// `hyper_util`'s legacy client requires `B::Error: Into<Box<dyn Error + Send + Sync>>`,
/// while the core [`Error`] retains a full [`Response`] and is therefore not
/// `Sync`. Transport-level request-body failures are stringified into a small
/// `Send + Sync` error; response errors keep the full core error type.
struct HyperBody {
    inner: Body,
    progress: Option<(Arc<TransferContext>, Option<u64>)>,
}

#[derive(Debug)]
struct UploadError(String);

impl std::fmt::Display for UploadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UploadError {}

impl HttpBody for HyperBody {
    type Data = Bytes;
    type Error = UploadError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, UploadError>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some((ctx, total)) = &this.progress {
                    if let Some(data) = frame.data_ref() {
                        ctx.on_upload(data.len() as u64, *total);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                Poll::Ready(Some(Err(UploadError(err.to_string()))))
            }
            Poll::Ready(None) => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        HttpBody::is_end_stream(&self.inner)
    }

    fn size_hint(&self) -> SizeHint {
        HttpBody::size_hint(&self.inner)
    }
}

/// Object-safe wrapper over the differently-typed `hyper_util` legacy clients
/// (one concrete type per TLS connector).
trait HyperClient: Send + Sync {
    fn request(
        &self,
        req: HttpRequest<HyperBody>,
    ) -> BoxFuture<'static, std::result::Result<HttpResponse<hyper::body::Incoming>, LegacyError>>;
}

struct WrappedClient<C> {
    client: hyper_util::client::legacy::Client<C, HyperBody>,
}

impl<C> HyperClient for WrappedClient<C>
where
    C: hyper_util::client::legacy::connect::Connect + Clone + Send + Sync + 'static,
{
    fn request(
        &self,
        req: HttpRequest<HyperBody>,
    ) -> BoxFuture<'static, std::result::Result<HttpResponse<hyper::body::Incoming>, LegacyError>>
    {
        let client = self.client.clone();
        Box::pin(async move { client.request(req).await })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PoolKey {
    verify_tls: bool,
    http_version: HttpVersionPreference,
}

/// The default `hyper` transport handler.
pub struct HyperHandler {
    tls: TlsConfig,
    clients: Mutex<HashMap<PoolKey, Arc<dyn HyperClient>>>,
}

impl HyperHandler {
    /// Create a new handler with default TLS configuration and an empty pool.
    pub fn new() -> Self {
        Self {
            tls: TlsConfig::default(),
            clients: Mutex::new(HashMap::new()),
        }
    }

    /// Create a handler with client-level TLS configuration, validating the
    /// material and selected backend eagerly.
    pub fn try_new(tls: &TlsConfig) -> std::result::Result<Self, BuilderError> {
        let backend = tls
            .resolve_backend()
            .map_err(|e| BuilderError::new(format!("invalid TLS configuration: {e}")))?;
        #[allow(unreachable_patterns)]
        match backend {
            #[cfg(feature = "rustls-tls")]
            TlsBackend::Rustls => {
                build_rustls_config(tls, true, Vec::new()).map_err(|e| {
                    BuilderError::new(format!("invalid rustls TLS configuration: {e}"))
                })?;
            }
            #[cfg(feature = "native-tls")]
            TlsBackend::NativeTls => {
                build_native_tls_connector(tls, true, &[]).map_err(|e| {
                    BuilderError::new(format!("invalid native-tls configuration: {e}"))
                })?;
            }
            TlsBackend::Auto => {}
            _ => {}
        }
        Ok(Self {
            tls: tls.clone(),
            clients: Mutex::new(HashMap::new()),
        })
    }

    fn client_for(&self, key: &PoolKey) -> Result<Arc<dyn HyperClient>> {
        let mut guard = self.clients.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(client) = guard.get(key) {
            return Ok(client.clone());
        }
        let client = build_client(key, &self.tls)?;
        guard.insert(key.clone(), client.clone());
        Ok(client)
    }

    async fn execute(&self, req: Request, opts: Options) -> Result<Response> {
        #[cfg(not(feature = "proxy"))]
        if opts.proxy.is_some() {
            return Err(Error::Proxy(ProxyError::new(
                "HTTP proxy support requires the `proxy` feature",
            )));
        }

        #[cfg(feature = "proxy")]
        if opts.proxy.is_some() {
            match req.uri().scheme_str() {
                Some("http") | Some("https") => {}
                Some(other) => {
                    return Err(Error::Proxy(ProxyError::new(format!(
                        "unsupported proxy target scheme {other:?}; expected http or https"
                    ))));
                }
                None => {
                    return Err(Error::Proxy(ProxyError::new(
                        "proxy requests require an absolute http(s) URI",
                    )));
                }
            }
        }

        let start = Instant::now();
        let (method, uri, headers, body, _extensions, _version) = req.into_parts();
        let ctx = Arc::new(TransferContext::new(
            start,
            method.clone(),
            uri.clone(),
            &opts,
        ));

        // Upload accounting / progress is observed directly from the body
        // frames so `size_hint` (and therefore Content-Length framing) is kept.
        let content_length = header_content_length(&headers);
        let upload_total = match &body {
            Body::Empty => Some(0),
            Body::Bytes(b) => Some(b.len() as u64),
            Body::Stream(_) => content_length,
        };
        let progress = if opts.progress.is_some() || opts.on_stats.is_some() {
            Some((ctx.clone(), upload_total))
        } else {
            None
        };

        let version = if opts.http_version.request_version() == Version::HTTP_2 {
            #[cfg(feature = "http2")]
            {
                Version::HTTP_2
            }
            #[cfg(not(feature = "http2"))]
            {
                Version::HTTP_11
            }
        } else {
            Version::HTTP_11
        };

        let mut http_req = HttpRequest::new(HyperBody {
            inner: body,
            progress,
        });
        *http_req.method_mut() = method;
        *http_req.uri_mut() = uri.clone();
        *http_req.headers_mut() = headers;
        *http_req.version_mut() = version;

        let total_deadline = opts.timeout.map(|d| start + d);
        let connect_deadline = opts.connect_timeout.map(|d| start + d);

        // A manual connection gives precise connect-phase semantics, real
        // connect timing, CONNECT tunnel control and proxy error mapping. The
        // pooled legacy client remains the fast path for plain direct requests.
        let needs_manual = opts.proxy.is_some() || opts.connect_timeout.is_some() || opts.on_stats.is_some();
        let result = if needs_manual {
            self.send_manual(http_req, &opts, &ctx, start, total_deadline, connect_deadline)
                .await
        } else {
            self.send_via_legacy(http_req, &opts, total_deadline).await
        };

        let incoming = match result {
            Ok(resp) => resp,
            Err(err) => {
                ctx.finalize(Some(err.to_string()));
                return Err(err);
            }
        };

        #[cfg(feature = "proxy")]
        if let Some(proxy) = opts.proxy.as_ref() {
            if uri.scheme_str() == Some("http") && incoming.status() == StatusCode::PROXY_AUTHENTICATION_REQUIRED {
                let err = Error::Proxy(ProxyError::new(format!(
                    "proxy at {}:{} requires authentication (HTTP 407)",
                    proxy.host(),
                    proxy.port()
                )));
                ctx.finalize(Some(err.to_string()));
                return Err(err);
            }
        }

        let (parts, incoming_body) = incoming.into_parts();
        ctx.on_headers(parts.status, parts.version);
        let raw_stream = incoming_body
            .into_data_stream()
            .map_err(|e| Error::Body(BodyError::with_source(format!("response body error: {e}"), e)));
        let body = Body::from_stream(raw_stream);

        let total = header_content_length(&parts.headers)
            .or_else(|| http_body::Body::size_hint(&body).exact());
        let body = wrap_response_body(body, ctx, total_deadline, total, opts.timeout);

        Ok(Response::from_parts(
            parts.status,
            parts.headers,
            body,
            parts.extensions,
            parts.version,
        ))
    }

    async fn send_via_legacy(
        &self,
        http_req: HttpRequest<HyperBody>,
        opts: &Options,
        total_deadline: Option<Instant>,
    ) -> Result<HttpResponse<hyper::body::Incoming>> {
        let key = PoolKey {
            verify_tls: opts.verify_tls,
            http_version: opts.http_version,
        };
        let client = self.client_for(&key)?;

        // Only the total-timeout deadline applies while waiting for response
        // headers on this path; TCP connect timeouts are handled by the
        // connector itself.
        let fut = client.request(http_req);
        let result = match total_deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), fut).await
                {
                    Ok(res) => res.map_err(|err| map_legacy_error(err, opts)),
                    Err(_) => Err(Error::Timeout(TimeoutError::new(
                        TimeoutPhase::ResponseHead,
                        opts.timeout,
                    ))),
                }
            }
            None => fut.await.map_err(|err| map_legacy_error(err, opts)),
        };
        result
    }

    async fn send_manual(
        &self,
        req: HttpRequest<HyperBody>,
        opts: &Options,
        ctx: &Arc<TransferContext>,
        start: Instant,
        total_deadline: Option<Instant>,
        connect_deadline: Option<Instant>,
    ) -> Result<HttpResponse<hyper::body::Incoming>> {
        let uri = req.uri().clone();
        let scheme = uri.scheme_str().ok_or_else(|| {
            Error::Connect(ConnectError::new("request URI must have a scheme"))
        })?;
        let host = uri
            .host()
            .ok_or_else(|| Error::Connect(ConnectError::new("request URI must have a host")))?
            .to_string();
        let is_https = match scheme {
            "https" => true,
            "http" => false,
            other => {
                return Err(Error::Connect(ConnectError::new(format!(
                    "unsupported URI scheme {other:?}"
                ))));
            }
        };

        #[cfg(feature = "proxy")]
        if let Some(proxy) = opts.proxy.as_ref() {
            return self
                .send_manual_via_proxy(
                    req,
                    proxy,
                    opts,
                    ctx,
                    start,
                    total_deadline,
                    connect_deadline,
                    &host,
                    is_https,
                )
                .await;
        }

        let port = uri.port_u16().unwrap_or(if is_https { 443 } else { 80 });
        let tcp = tcp_connect_direct(&host, port, opts, connect_deadline).await?;
        let stream = PrefixedStream::new(tcp, Vec::new());
        let stream = if is_https {
            self.tls_handshake(stream, &host, opts, connect_deadline, false)
                .await?
        } else {
            ManualStream::Plain(stream)
        };
        ctx.set_connect_time(start.elapsed());
        send_on_stream(req, stream, opts, total_deadline, false).await
    }

    #[cfg(feature = "proxy")]
    #[allow(clippy::too_many_arguments)]
    async fn send_manual_via_proxy(
        &self,
        mut req: HttpRequest<HyperBody>,
        proxy: &ProxyConfig,
        opts: &Options,
        ctx: &Arc<TransferContext>,
        start: Instant,
        total_deadline: Option<Instant>,
        connect_deadline: Option<Instant>,
        host: &str,
        is_https: bool,
    ) -> Result<HttpResponse<hyper::body::Incoming>> {
        let tcp = tcp_connect_proxy(proxy, opts, connect_deadline).await?;

        if !is_https {
            let port = req.uri().port_u16().unwrap_or(80);
            // Plain HTTP through a forward proxy: absolute-form request target
            // and optional proxy authentication.
            if let Some(auth) = proxy.proxy_authorization() {
                if !req.headers().contains_key(http::header::PROXY_AUTHORIZATION) {
                    req.headers_mut()
                        .insert(http::header::PROXY_AUTHORIZATION, auth);
                }
            }
            if !req.headers().contains_key(http::header::HOST) {
                add_host_header(&mut req, host, port);
            }
            ctx.set_connect_time(start.elapsed());
            return send_on_stream(
                req,
                ManualStream::Plain(PrefixedStream::new(tcp, Vec::new())),
                opts,
                total_deadline,
                true,
            )
            .await;
        }

        let port = req.uri().port_u16().unwrap_or(443);
        let tunnel_authority = authority_with_port(host, port);
        let (tunnel_stream, ()) =
            connect_tunnel(tcp, proxy, &tunnel_authority, opts, connect_deadline).await?;
        let stream = self
            .tls_handshake(tunnel_stream, host, opts, connect_deadline, true)
            .await?;
        ctx.set_connect_time(start.elapsed());
        send_on_stream(req, stream, opts, total_deadline, false).await
    }

    async fn tls_handshake(
        &self,
        stream: PrefixedStream,
        host: &str,
        opts: &Options,
        deadline: Option<Instant>,
        for_proxy: bool,
    ) -> Result<ManualStream> {
        let _ = opts;
        let backend = self
            .tls
            .resolve_backend()
            .map_err(Error::Builder)?;
        match backend {
            #[cfg(feature = "rustls-tls")]
            TlsBackend::Rustls => {
                let alpn = alpn_protocols(opts);
                let config = Arc::new(build_rustls_config(&self.tls, opts.verify_tls, alpn)?);
                let server_name = rustls::pki_types::ServerName::try_from(
                    host.trim_start_matches('[').trim_end_matches(']').to_string(),
                )
                .map_err(|e| {
                    Error::Tls(TlsError::with_source(
                        format!("invalid TLS server name {host:?}: {e}"),
                        e,
                    ))
                })?;
                let fut = tokio_rustls::TlsConnector::from(config).connect(server_name, stream);
                let tls = match deadline {
                    Some(d) => match tokio::time::timeout_at(
                        tokio::time::Instant::from_std(d),
                        fut,
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => {
                            return Err(Error::Timeout(TimeoutError::new(
                                TimeoutPhase::Connect,
                                opts.connect_timeout,
                            )));
                        }
                    },
                    None => fut.await,
                }
                .map_err(|e| tls_classify(e, for_proxy))?;
                Ok(ManualStream::Rustls(Box::new(tls)))
            }
            #[cfg(feature = "native-tls")]
            TlsBackend::NativeTls => {
                let alpn = alpn_protocols(opts);
                let connector = build_native_tls_connector(&self.tls, opts.verify_tls, &alpn)?;
                let connector = tokio_native_tls::TlsConnector::from(connector);
                let fut = connector.connect(
                    host.trim_start_matches('[').trim_end_matches(']'),
                    stream,
                );
                let tls = match deadline {
                    Some(d) => match tokio::time::timeout_at(
                        tokio::time::Instant::from_std(d),
                        fut,
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => {
                            return Err(Error::Timeout(TimeoutError::new(
                                TimeoutPhase::Connect,
                                opts.connect_timeout,
                            )));
                        }
                    },
                    None => fut.await,
                }
                .map_err(|e| tls_classify(e, for_proxy))?;
                Ok(ManualStream::NativeTls(Box::new(tls)))
            }
            _ => {
                let _ = (stream, host, deadline, for_proxy);
                Err(Error::Tls(TlsError::new(
                    "HTTPS requires the `rustls-tls` or `native-tls` feature",
                )))
            }
        }
    }
}

impl Default for HyperHandler {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for HyperHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HyperHandler")
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Handler for HyperHandler {
    async fn handle(&self, req: Request, opts: Options) -> Result<Response> {
        self.execute(req, opts).await
    }
}

fn header_content_length(headers: &http::HeaderMap) -> Option<u64> {
    headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn map_legacy_error(err: LegacyError, opts: &Options) -> Error {
    if err.is_connect() {
        if opts.connect_timeout.is_some() && source_has_io_timeout(&err) {
            return Error::Timeout(TimeoutError::new(
                TimeoutPhase::Connect,
                opts.connect_timeout,
            ));
        }
        if source_has_tls_error(&err) {
            return Error::Tls(TlsError::with_source(
                format!("TLS handshake failed: {err}"),
                err,
            ));
        }
        return Error::Connect(ConnectError::with_source(
            format!("connection failed: {err}"),
            err,
        ));
    }
    Error::Body(BodyError::with_source(
        format!("transport error: {err}"),
        err,
    ))
}

fn source_has_io_timeout(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::TimedOut {
                return true;
            }
        }
        current = source.source();
    }
    false
}

fn source_has_tls_error(err: &(dyn std::error::Error + 'static)) -> bool {
    fn walk(source: &(dyn std::error::Error + 'static)) -> bool {
        #[cfg(feature = "rustls-tls")]
        if source.downcast_ref::<rustls::Error>().is_some() {
            return true;
        }
        #[cfg(feature = "native-tls")]
        if source.downcast_ref::<native_tls::Error>().is_some() {
            return true;
        }
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            // hyper-rustls / hyper-tls surface handshake failures as
            // `InvalidData` I/O errors. Inspect the wrapped error too.
            if io.kind() == std::io::ErrorKind::InvalidData {
                return true;
            }
            if let Some(inner) = io.get_ref() {
                if walk(inner) {
                    return true;
                }
            }
        }
        source.source().map(walk).unwrap_or(false)
    }
    walk(err)
}

#[allow(dead_code)]
fn tls_classify(e: impl std::fmt::Display, for_proxy: bool) -> Error {
    let message = if for_proxy {
        format!("TLS handshake via proxy failed: {e}")
    } else {
        format!("TLS handshake failed: {e}")
    };
    Error::Tls(TlsError::new(message))
}

// ---------------------------------------------------------------------------
// Manual (per-request) connection path
// ---------------------------------------------------------------------------

/// A TCP stream with optional bytes already read past an HTTP header block
/// (for example the beginning of a TLS response after a CONNECT reply).
struct PrefixedStream {
    inner: tokio::net::TcpStream,
    prefix: std::io::Cursor<Vec<u8>>,
}

impl PrefixedStream {
    fn new(inner: tokio::net::TcpStream, prefix: Vec<u8>) -> Self {
        Self {
            inner,
            prefix: std::io::Cursor::new(prefix),
        }
    }
}

impl tokio::io::AsyncRead for PrefixedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let me = self.get_mut();
        let buf = me.prefix.get_ref();
        let pos = me.prefix.position() as usize;
        if pos < buf.len() {
            let n = (buf.len() - pos).min(dst.remaining());
            dst.put_slice(&buf[pos..pos + n]);
            me.prefix.set_position((pos + n) as u64);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut me.inner).poll_read(cx, dst)
    }
}

impl tokio::io::AsyncWrite for PrefixedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

enum ManualStream {
    Plain(PrefixedStream),
    #[cfg(feature = "rustls-tls")]
    Rustls(Box<tokio_rustls::client::TlsStream<PrefixedStream>>),
    #[cfg(feature = "native-tls")]
    NativeTls(Box<tokio_native_tls::TlsStream<PrefixedStream>>),
}

impl ManualStream {
    #[cfg(feature = "http2")]
    fn negotiated_h2(&self) -> bool {
        match self {
            ManualStream::Plain(_) => false,
            #[cfg(feature = "rustls-tls")]
            ManualStream::Rustls(tls) => tls.get_ref().1.alpn_protocol() == Some(b"h2"),
            #[cfg(feature = "native-tls")]
            ManualStream::NativeTls(tls) => tls
                .get_ref()
                .negotiated_alpn()
                .ok()
                .flatten()
                .map(|p| p == b"h2")
                .unwrap_or(false),
        }
    }
}

impl tokio::io::AsyncRead for ManualStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ManualStream::Plain(s) => Pin::new(s).poll_read(cx, dst),
            #[cfg(feature = "rustls-tls")]
            ManualStream::Rustls(s) => Pin::new(s.as_mut()).poll_read(cx, dst),
            #[cfg(feature = "native-tls")]
            ManualStream::NativeTls(s) => Pin::new(s.as_mut()).poll_read(cx, dst),
        }
    }
}

impl tokio::io::AsyncWrite for ManualStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ManualStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(feature = "rustls-tls")]
            ManualStream::Rustls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            #[cfg(feature = "native-tls")]
            ManualStream::NativeTls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ManualStream::Plain(s) => Pin::new(s).poll_flush(cx),
            #[cfg(feature = "rustls-tls")]
            ManualStream::Rustls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            #[cfg(feature = "native-tls")]
            ManualStream::NativeTls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ManualStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(feature = "rustls-tls")]
            ManualStream::Rustls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            #[cfg(feature = "native-tls")]
            ManualStream::NativeTls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

fn connect_timeout_error(opts: &Options) -> Error {
    Error::Timeout(TimeoutError::new(
        TimeoutPhase::Connect,
        opts.connect_timeout,
    ))
}

async fn tcp_connect_direct(
    host: &str,
    port: u16,
    opts: &Options,
    deadline: Option<Instant>,
) -> Result<tokio::net::TcpStream> {
    let fut = tokio::net::TcpStream::connect((host, port));
    let joined = match deadline {
        Some(d) => match tokio::time::timeout_at(tokio::time::Instant::from_std(d), fut).await {
            Ok(res) => res,
            Err(_) => return Err(connect_timeout_error(opts)),
        },
        None => fut.await,
    };
    joined.map_err(|e| {
        Error::Connect(ConnectError::with_source(
            format!("failed to connect to {host}:{port}: {e}"),
            e,
        ))
    })
}

#[cfg(feature = "proxy")]
async fn tcp_connect_proxy(
    proxy: &ProxyConfig,
    opts: &Options,
    deadline: Option<Instant>,
) -> Result<tokio::net::TcpStream> {
    let fut = tokio::net::TcpStream::connect((proxy.host(), proxy.port()));
    let joined = match deadline {
        Some(d) => match tokio::time::timeout_at(tokio::time::Instant::from_std(d), fut).await {
            Ok(res) => res,
            Err(_) => return Err(connect_timeout_error(opts)),
        },
        None => fut.await,
    };
    joined.map_err(|e| {
        Error::Proxy(ProxyError::with_source(
            format!("failed to connect to proxy {}:{}: {e}", proxy.host(), proxy.port()),
            e,
        ))
    })
}

/// Establish a CONNECT tunnel to `authority` through the proxy. Any bytes read
/// beyond the response header terminator are returned so they can be replayed
/// before the tunnel stream (they may already contain a TLS ServerHello).
#[cfg(feature = "proxy")]
async fn connect_tunnel(
    mut tcp: tokio::net::TcpStream,
    proxy: &ProxyConfig,
    authority: &str,
    opts: &Options,
    deadline: Option<Instant>,
) -> Result<(PrefixedStream, ())> {
    use tokio::io::AsyncWriteExt;

    let mut head = format!(
        "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n"
    );
    if let Some(auth) = proxy.proxy_authorization() {
        if let Ok(value) = auth.to_str() {
            head.push_str(&format!("Proxy-Authorization: {value}\r\n"));
        }
    }
    head.push_str("\r\n");

    let exchange = async {
        tcp.write_all(head.as_bytes())
            .await
            .map_err(|e| format!("failed to write CONNECT request: {e}"))?;
        let (header_text, residual) = read_http_head(&mut tcp, 64 * 1024)
            .await
            .map_err(|e| format!("failed to read CONNECT response: {e}"))?;
        let status = parse_status_code(&header_text)
            .ok_or_else(|| "malformed CONNECT response status line".to_string())?;
        if !(200..300).contains(&status) {
            let detail = if status == 407 {
                "proxy authentication required"
            } else {
                "proxy rejected CONNECT tunnel"
            };
            return Err(format!("{detail} (HTTP {status})"));
        }
        Ok(residual)
    };

    let residual = match deadline {
        Some(d) => match tokio::time::timeout_at(tokio::time::Instant::from_std(d), exchange).await
        {
            Ok(res) => res.map_err(|e| Error::Proxy(ProxyError::new(e)))?,
            Err(_) => return Err(connect_timeout_error(opts)),
        },
        None => exchange.await.map_err(|e| Error::Proxy(ProxyError::new(e)))?,
    };
    Ok((PrefixedStream::new(tcp, residual), ()))
}

#[cfg(feature = "proxy")]
async fn read_http_head(
    stream: &mut tokio::net::TcpStream,
    max: usize,
) -> std::io::Result<(String, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 2048];
    loop {
        if let Some(pos) = find_header_end(&buf) {
            let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
            let residual = buf[pos + 4..].to_vec();
            return Ok((head, residual));
        }
        if buf.len() >= max {
            return Err(std::io::Error::other("HTTP response header exceeded size limit"));
        }
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed while reading response header",
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

#[cfg(feature = "proxy")]
fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

#[cfg(feature = "proxy")]
fn parse_status_code(head: &str) -> Option<u16> {
    let line = head.lines().next()?;
    let mut parts = line.split_whitespace();
    let _version = parts.next()?;
    parts.next()?.parse().ok()
}

#[cfg(feature = "proxy")]
fn host_header_value(host: &str, port: u16) -> String {
    let bracketed = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    if port == 80 || port == 443 {
        bracketed
    } else {
        format!("{bracketed}:{port}")
    }
}

#[cfg(feature = "proxy")]
fn authority_with_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

#[cfg(feature = "proxy")]
fn add_host_header(req: &mut HttpRequest<HyperBody>, host: &str, port: u16) {
    if let Ok(value) = http::HeaderValue::from_str(&host_header_value(host, port)) {
        req.headers_mut().insert(http::header::HOST, value);
    }
}

fn origin_form_uri(uri: &Uri) -> Option<Uri> {
    uri.path_and_query()
        .and_then(|pq| pq.as_str().parse::<Uri>().ok())
}

#[allow(dead_code)]
fn alpn_protocols(opts: &Options) -> Vec<Vec<u8>> {
    #[cfg(feature = "http2")]
    {
        if opts.http_version.allows_http2() {
            if opts.http_version.is_http2_only() {
                return vec![b"h2".to_vec()];
            }
            return vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        }
    }
    let _ = opts;
    vec![b"http/1.1".to_vec()]
}

async fn send_on_stream(
    mut req: HttpRequest<HyperBody>,
    stream: ManualStream,
    opts: &Options,
    total_deadline: Option<Instant>,
    forward_proxy: bool,
) -> Result<HttpResponse<hyper::body::Incoming>> {
    #[cfg(feature = "http2")]
    let use_h2 = req.version() == Version::HTTP_2
        || (opts.http_version.allows_http2()
            && !opts.http_version.is_http2_only()
            && stream.negotiated_h2());
    #[cfg(not(feature = "http2"))]
    let use_h2 = false;

    if use_h2 {
        *req.version_mut() = Version::HTTP_2;
    } else {
        *req.version_mut() = Version::HTTP_11;
        if !forward_proxy {
            if !req.headers().contains_key(http::header::HOST) {
                if let Some(authority) = req.uri().authority() {
                    if let Ok(value) = http::HeaderValue::from_str(authority.as_str()) {
                        req.headers_mut().insert(http::header::HOST, value);
                    }
                }
            }
            if let Some(origin) = origin_form_uri(req.uri()) {
                *req.uri_mut() = origin;
            }
        }
    }

    let exchange = async move {
        if use_h2 {
            #[cfg(feature = "http2")]
            {
                let (mut sender, conn) = hyper::client::conn::http2::Builder::new(tokio_executor())
                    .handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender
                    .send_request(req)
                    .await
                    .map_err(|e| map_manual_exchange_error(e, forward_proxy))
            }
            #[cfg(not(feature = "http2"))]
            {
                unreachable!()
            }
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::Builder::new()
                .handshake(TokioIo::new(stream))
                .await
                .map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
                .send_request(req)
                .await
                .map_err(|e| map_manual_exchange_error(e, forward_proxy))
        }
    };

    match total_deadline {
        Some(deadline) => {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), exchange).await
            {
                Ok(result) => result,
                Err(_) => Err(Error::Timeout(TimeoutError::new(
                    TimeoutPhase::ResponseHead,
                    opts.timeout,
                ))),
            }
        }
        None => exchange.await,
    }
}

fn map_manual_exchange_error(err: impl std::fmt::Display, forward_proxy: bool) -> Error {
    if forward_proxy {
        Error::Proxy(ProxyError::new(format!(
            "proxy request exchange failed: {err}"
        )))
    } else {
        Error::Body(BodyError::new(format!(
            "transport request exchange failed: {err}"
        )))
    }
}

// ---------------------------------------------------------------------------
// Accounting, progress and statistics
// ---------------------------------------------------------------------------

struct TransferState {
    upload_bytes: u64,
    download_bytes: u64,
    status: Option<StatusCode>,
    version: Option<Version>,
    first_byte_time: Option<Duration>,
    connect_time: Option<Duration>,
    finished: bool,
}

struct TransferContext {
    start: Instant,
    method: Method,
    uri: Uri,
    on_stats: Option<Arc<dyn Fn(TransferStats) + Send + Sync>>,
    progress: Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    state: Mutex<TransferState>,
}

impl TransferContext {
    fn new(start: Instant, method: Method, uri: Uri, opts: &Options) -> Self {
        Self {
            start,
            method,
            uri,
            on_stats: opts.on_stats.clone(),
            progress: opts.progress.clone(),
            state: Mutex::new(TransferState {
                upload_bytes: 0,
                download_bytes: 0,
                status: None,
                version: None,
                first_byte_time: None,
                connect_time: None,
                finished: false,
            }),
        }
    }

    fn set_connect_time(&self, duration: Duration) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.connect_time = Some(duration);
    }

    fn on_upload(&self, n: u64, total: Option<u64>) {
        let transferred = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.upload_bytes += n;
            st.upload_bytes
        };
        if let Some(cb) = &self.progress {
            cb(Progress {
                direction: Direction::Upload,
                transferred,
                total,
            });
        }
    }

    fn on_headers(&self, status: StatusCode, version: Version) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.status = Some(status);
        st.version = Some(version);
        st.first_byte_time = Some(self.start.elapsed());
    }

    fn on_download(&self, n: u64, total: Option<u64>) {
        let transferred = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.download_bytes += n;
            st.download_bytes
        };
        if let Some(cb) = &self.progress {
            cb(Progress {
                direction: Direction::Download,
                transferred,
                total,
            });
        }
    }

    fn finalize(&self, error: Option<String>) {
        let (upload_bytes, download_bytes, status, version, first_byte_time, connect_time) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.finished {
                return;
            }
            st.finished = true;
            (
                st.upload_bytes,
                st.download_bytes,
                st.status,
                st.version,
                st.first_byte_time,
                st.connect_time,
            )
        };
        if let Some(cb) = &self.on_stats {
            cb(TransferStats {
                url: Some(self.uri.clone()),
                method: Some(self.method.clone()),
                status,
                version,
                upload_bytes,
                download_bytes,
                total_time: self.start.elapsed(),
                connect_time,
                first_byte_time,
                error,
            });
        }
    }
}

struct StatsFinalizeGuard(Arc<TransferContext>);

impl Drop for StatsFinalizeGuard {
    fn drop(&mut self) {
        self.0.finalize(None);
    }
}

fn wrap_response_body(
    body: Body,
    ctx: Arc<TransferContext>,
    deadline: Option<Instant>,
    total: Option<u64>,
    timeout_duration: Option<Duration>,
) -> Body {
    let needs_wrap =
        timeout_duration.is_some() || ctx.progress.is_some() || ctx.on_stats.is_some();
    if !needs_wrap {
        return body;
    }
    let stream = body.into_stream();
    let guard = StatsFinalizeGuard(ctx.clone());
    let wrapped = stream::unfold(
        Some((stream, ctx, deadline, timeout_duration, guard)),
        move |state| async move {
            let (mut stream, ctx, deadline, timeout_duration, guard) = state?;
            let next = stream.next();
            let item = match deadline {
                Some(deadline) => {
                    match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), next)
                        .await
                    {
                        Ok(item) => item,
                        Err(_) => {
                            let err = Error::Timeout(TimeoutError::new(
                                TimeoutPhase::Body,
                                timeout_duration,
                            ));
                            ctx.finalize(Some(err.to_string()));
                            return Some((Err(err), None));
                        }
                    }
                }
                None => next.await,
            };
            match item {
                Some(Ok(chunk)) => {
                    ctx.on_download(chunk.len() as u64, total);
                    Some((
                        Ok(chunk),
                        Some((stream, ctx, deadline, timeout_duration, guard)),
                    ))
                }
                Some(Err(err)) => {
                    ctx.finalize(Some(err.to_string()));
                    Some((Err(err), None))
                }
                None => {
                    ctx.finalize(None);
                    None
                }
            }
        },
    );
    Body::from_stream(wrapped)
}

// ---------------------------------------------------------------------------
// Pooled legacy client and TLS connector construction
// ---------------------------------------------------------------------------

fn build_client(key: &PoolKey, tls: &TlsConfig) -> Result<Arc<dyn HyperClient>> {
    let backend = tls.resolve_backend().map_err(Error::Builder)?;
    let h2_only = key.http_version.is_http2_only();
    let prefer_h2 = key.http_version.allows_http2();

    #[allow(unreachable_patterns)]
    match backend {
        #[cfg(feature = "rustls-tls")]
        TlsBackend::Rustls => {
            let connector = build_rustls_connector(tls, key.verify_tls, h2_only, prefer_h2)?;
            Ok(make_legacy_client(connector, h2_only))
        }
        #[cfg(feature = "native-tls")]
        TlsBackend::NativeTls => {
            let connector = build_native_legacy_connector(tls, key.verify_tls, h2_only, prefer_h2)?;
            Ok(make_legacy_client(connector, h2_only))
        }
        TlsBackend::Auto => {
            let _ = (h2_only, prefer_h2);
            let connector = hyper_util::client::legacy::connect::HttpConnector::new();
            Ok(make_legacy_client(connector, false))
        }
        other => Err(Error::Builder(BuilderError::new(format!(
            "TLS backend {} is not available",
            other.as_str()
        )))),
    }
}

fn make_legacy_client<C>(connector: C, h2_only: bool) -> Arc<dyn HyperClient>
where
    C: hyper_util::client::legacy::connect::Connect + Clone + Send + Sync + 'static,
{
    #[allow(unused_mut)]
    let mut builder = hyper_util::client::legacy::Client::builder(tokio_executor());
    #[cfg(feature = "http2")]
    {
        builder.http2_only(h2_only);
    }
    #[cfg(not(feature = "http2"))]
    {
        let _ = h2_only;
    }
    let client = builder.build::<_, HyperBody>(connector);
    Arc::new(WrappedClient { client })
}

fn tokio_executor() -> hyper_util::rt::TokioExecutor {
    hyper_util::rt::TokioExecutor::new()
}

#[cfg(feature = "rustls-tls")]
#[allow(deprecated)]
fn build_rustls_config(
    tls: &TlsConfig,
    verify: bool,
    alpn: Vec<Vec<u8>>,
) -> Result<rustls::ClientConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Tls(TlsError::with_source("rustls config error", e)))?;

    let builder = if verify {
        if tls.ca_certs_der.is_empty() {
            use hyper_rustls::ConfigBuilderExt;
            builder.with_webpki_roots()
        } else {
            let mut roots = rustls::RootCertStore::empty();
            for der in &tls.ca_certs_der {
                roots
                    .add(rustls::pki_types::CertificateDer::from(der.clone()))
                    .map_err(|e| {
                        Error::Tls(TlsError::with_source("invalid CA certificate", e))
                    })?;
            }
            builder.with_root_certificates(roots)
        }
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
    };

    let mut config = if let Some(identity) = &tls.client_identity {
        let certs = vec![rustls::pki_types::CertificateDer::from(
            identity.cert_der.clone(),
        )];
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(identity.key_pkcs8_der.clone()),
        );
        builder.with_client_auth_cert(certs, key).map_err(|e| {
            Error::Tls(TlsError::with_source("invalid client certificate/key", e))
        })?
    } else {
        builder.with_no_client_auth()
    };
    config.alpn_protocols = alpn;
    Ok(config)
}

#[cfg(feature = "rustls-tls")]
#[allow(deprecated)]
fn build_rustls_connector(
    tls: &TlsConfig,
    verify: bool,
    h2_only: bool,
    prefer_h2: bool,
) -> Result<hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>> {
    // The hyper-rustls builder applies ALPN itself based on enable_http1/2.
    let config = build_rustls_config(tls, verify, Vec::new())?;
    let builder = hyper_rustls::HttpsConnectorBuilder::new().with_tls_config(config).https_or_http();
    #[cfg(feature = "http2")]
    {
        if h2_only {
            return Ok(builder.enable_http2().build());
        }
        if prefer_h2 {
            return Ok(builder.enable_all_versions().build());
        }
    }
    let _ = (h2_only, prefer_h2);
    Ok(builder.enable_http1().build())
}

#[cfg(feature = "rustls-tls")]
#[derive(Debug)]
struct NoCertificateVerification;

#[cfg(feature = "rustls-tls")]
#[allow(deprecated)]
impl rustls::client::danger::ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(feature = "native-tls")]
fn der_to_pem(der: &[u8], label: &str) -> Vec<u8> {
    use base64::Engine as _;

    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    let mut pem = format!("-----BEGIN {label}-----\n");
    for chunk in encoded.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(chunk).unwrap_or_default());
        pem.push('\n');
    }
    pem.push_str(&format!("-----END {label}-----\n"));
    pem.into_bytes()
}

#[cfg(feature = "native-tls")]
fn build_native_tls_connector(
    tls: &TlsConfig,
    verify: bool,
    alpn: &[Vec<u8>],
) -> Result<native_tls::TlsConnector> {
    let mut builder = native_tls::TlsConnector::builder();
    builder.danger_accept_invalid_certs(!verify);
    if !alpn.is_empty() {
        let alpn: Vec<&str> = alpn
            .iter()
            .filter_map(|p| std::str::from_utf8(p).ok())
            .collect();
        builder.request_alpns(&alpn);
    }
    for der in &tls.ca_certs_der {
        let cert = native_tls::Certificate::from_der(der)
            .map_err(|e| Error::Tls(TlsError::with_source("invalid CA certificate", e)))?;
        builder.add_root_certificate(cert);
    }
    if let Some(identity) = &tls.client_identity {
        // native-tls's `Identity::from_pkcs8` parses PEM even though the
        // crate's configuration API uses DER, so wrap the DER payloads first.
        let cert_pem = der_to_pem(&identity.cert_der, "CERTIFICATE");
        let key_pem = der_to_pem(&identity.key_pkcs8_der, "PRIVATE KEY");
        let id = native_tls::Identity::from_pkcs8(&cert_pem, &key_pem)
            .map_err(|e| Error::Tls(TlsError::with_source("invalid client certificate/key", e)))?;
        builder.identity(id);
    }
    builder
        .build()
        .map_err(|e| Error::Tls(TlsError::with_source("native-tls configuration error", e)))
}

#[cfg(feature = "native-tls")]
fn build_native_legacy_connector(
    tls: &TlsConfig,
    verify: bool,
    h2_only: bool,
    prefer_h2: bool,
) -> Result<hyper_tls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>> {
    let alpn: Vec<Vec<u8>> = {
        #[cfg(feature = "http2")]
        {
            if h2_only {
                vec![b"h2".to_vec()]
            } else if prefer_h2 {
                vec![b"h2".to_vec(), b"http/1.1".to_vec()]
            } else {
                vec![b"http/1.1".to_vec()]
            }
        }
        #[cfg(not(feature = "http2"))]
        {
            let _ = (h2_only, prefer_h2);
            vec![b"http/1.1".to_vec()]
        }
    };
    let connector = build_native_tls_connector(tls, verify, &alpn)?;
    let mut http = hyper_util::client::legacy::connect::HttpConnector::new();
    http.enforce_http(false);
    Ok(hyper_tls::HttpsConnector::from((http, connector.into())))
}
