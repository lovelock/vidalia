//! Hyper-based transport handler with connection pooling, timeouts,
//! progress and statistics.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::pin::Pin;
#[cfg(feature = "http2")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use http::{
    HeaderMap, HeaderValue, Method, Request as HttpRequest, Response as HttpResponse, StatusCode, Uri,
    Version,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use hyper_util::rt::TokioIo;

use crate::core::body::Body;
#[cfg(feature = "http2")]
use crate::core::error::SharedSource;
use crate::core::error::{
    BodyError, BuilderError, ConnectError, Error, ProxyError, Result, TimeoutError, TimeoutPhase,
    TlsError,
};
use crate::core::options::{
    Direction, HttpVersionPreference, Options, Progress, ProxyConfig, TransferStats,
};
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


#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ManualKey {
    scheme: &'static str,
    host: String,
    port: u16,
    proxy: Option<ProxyConfig>,
    verify_tls: bool,
    http_version: HttpVersionPreference,
}

/// Maximum number of keys retained in the manual connection pool.
const MANUAL_POOL_MAX_KEYS: usize = 16;
/// Maximum number of idle HTTP/1.1 (or HTTP/2 clone) handles per key.
const MANUAL_POOL_MAX_IDLE_PER_KEY: usize = 4;
/// Idle connections older than this are swept on pool access.
const MANUAL_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

struct ManualIdle<S> {
    sender: S,
    idle_since: Instant,
}

struct ManualPoolEntry {
    h1: Vec<ManualIdle<hyper::client::conn::http1::SendRequest<HyperBody>>>,
    #[cfg(feature = "http2")]
    h2: Vec<ManualIdle<hyper::client::conn::http2::SendRequest<HyperBody>>>,
    last_used: Instant,
}

impl Default for ManualPoolEntry {
    fn default() -> Self {
        Self {
            h1: Vec::new(),
            #[cfg(feature = "http2")]
            h2: Vec::new(),
            last_used: Instant::now(),
        }
    }
}

#[derive(Default)]
struct ManualPool {
    entries: Mutex<HashMap<ManualKey, ManualPoolEntry>>,
}

enum PooledManual {
    H1(hyper::client::conn::http1::SendRequest<HyperBody>),
    #[cfg(feature = "http2")]
    H2(hyper::client::conn::http2::SendRequest<HyperBody>),
}

enum PooledOutcome {
    Response(HttpResponse<TransportBody>),
    Stale(HttpRequest<HyperBody>),
}

impl ManualPool {
    fn new() -> Self {
        Self::default()
    }

    fn take(&self, key: &ManualKey, opts: &Options, force_http2: bool) -> Option<PooledManual> {
        #[cfg(feature = "http2")]
        let allow_h2 = force_http2 || opts.http_version.allows_http2();
        #[cfg(not(feature = "http2"))]
        let _ = force_http2;
        let allow_h1 = !opts.http_version.is_http2_only() && !force_http2;
        let now = Instant::now();
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::sweep_locked(&mut guard, now);

        let entry = guard.get_mut(key)?;
        entry.last_used = now;

        #[cfg(feature = "http2")]
        if allow_h2 {
            for idx in (0..entry.h2.len()).rev() {
                if entry.h2[idx].sender.is_closed() {
                    entry.h2.remove(idx);
                    continue;
                }
                entry.h2[idx].idle_since = now;
                return Some(PooledManual::H2(entry.h2[idx].sender.clone()));
            }
        }

        if allow_h1 {
            while let Some(idle) = entry.h1.pop() {
                if !idle.sender.is_closed() {
                    if entry.h1.is_empty() && !Self::has_h2(entry) {
                        guard.remove(key);
                    }
                    return Some(PooledManual::H1(idle.sender));
                }
            }
        }

        if entry.h1.is_empty() && !Self::has_h2(entry) {
            guard.remove(key);
        }
        None
    }

    #[cfg(feature = "http2")]
    fn has_h2(entry: &ManualPoolEntry) -> bool {
        !entry.h2.is_empty()
    }

    #[cfg(not(feature = "http2"))]
    fn has_h2(_entry: &ManualPoolEntry) -> bool {
        false
    }

    fn sweep_locked(
        entries: &mut HashMap<ManualKey, ManualPoolEntry>,
        now: Instant,
    ) {
        entries.retain(|_, entry| {
            entry.h1.retain(|idle| {
                !idle.sender.is_closed()
                    && now.saturating_duration_since(idle.idle_since)
                        <= MANUAL_POOL_IDLE_TIMEOUT
            });
            #[cfg(feature = "http2")]
            entry.h2.retain(|idle| {
                !idle.sender.is_closed()
                    && now.saturating_duration_since(idle.idle_since)
                        <= MANUAL_POOL_IDLE_TIMEOUT
            });
            !entry.h1.is_empty() || Self::has_h2(entry)
        });
    }

    fn enforce_key_cap(
        entries: &mut HashMap<ManualKey, ManualPoolEntry>,
        keep: &ManualKey,
    ) {
        while entries.len() > MANUAL_POOL_MAX_KEYS {
            let victim = entries
                .iter()
                .filter(|(key, _)| *key != keep)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone());
            match victim {
                Some(key) => {
                    entries.remove(&key);
                }
                None => break,
            }
        }
    }

    fn put_h1(&self, key: ManualKey, sender: hyper::client::conn::http1::SendRequest<HyperBody>) {
        let now = Instant::now();
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::sweep_locked(&mut guard, now);
        let entry = guard.entry(key.clone()).or_default();
        entry.last_used = now;
        entry.h1.push(ManualIdle {
            sender,
            idle_since: now,
        });
        if entry.h1.len() > MANUAL_POOL_MAX_IDLE_PER_KEY {
            let overflow = entry.h1.len() - MANUAL_POOL_MAX_IDLE_PER_KEY;
            entry.h1.drain(0..overflow);
        }
        Self::enforce_key_cap(&mut guard, &key);
    }

    #[cfg(feature = "http2")]
    fn put_h2(&self, key: ManualKey, sender: hyper::client::conn::http2::SendRequest<HyperBody>) {
        let now = Instant::now();
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::sweep_locked(&mut guard, now);
        let entry = guard.entry(key.clone()).or_default();
        entry.last_used = now;
        entry.h2.push(ManualIdle {
            sender,
            idle_since: now,
        });
        if entry.h2.len() > MANUAL_POOL_MAX_IDLE_PER_KEY {
            let overflow = entry.h2.len() - MANUAL_POOL_MAX_IDLE_PER_KEY;
            entry.h2.drain(0..overflow);
        }
        Self::enforce_key_cap(&mut guard, &key);
    }

    #[cfg(test)]
    fn pool_len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    #[cfg(test)]
    fn sender_count(&self) -> usize {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .values()
            .map(|entry| {
                #[cfg_attr(not(feature = "http2"), allow(unused_mut))]
                let mut count = entry.h1.len();
                #[cfg(feature = "http2")]
                {
                    count += entry.h2.len();
                }
                count
            })
            .sum()
    }

    #[cfg(test)]
    fn sweep_at(&self, now: Instant) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::sweep_locked(&mut guard, now);
    }
}

/// Owns a spawned connection-driving task for a freshly established manual
/// connection. Dropping the guard aborts the task, so cancelling a request
/// future at any await point closes the underlying socket instead of leaving
/// a detached driver running. Once the connection has been handed to the pool
/// (or is otherwise meant to outlive the request future), the guard is
/// disarmed and the task continues independently.
struct ConnTaskGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl ConnTaskGuard {
    fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    fn disarm(&mut self) {
        self.handle.take();
    }

    fn abort(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl Drop for ConnTaskGuard {
    fn drop(&mut self) {
        self.abort();
    }
}

struct H1Return {
    sender: Option<hyper::client::conn::http1::SendRequest<HyperBody>>,
    pool: Arc<ManualPool>,
    key: ManualKey,
}

impl H1Return {
    fn finish(mut self) {
        if let Some(sender) = self.sender.take() {
            self.pool.put_h1(self.key.clone(), sender);
        }
    }
}

/// Response body wrapper that returns a reusable HTTP/1.1 sender to the
/// manual pool once the response body has been completely consumed.
struct TransportBody {
    inner: hyper::body::Incoming,
    h1_return: Option<H1Return>,
    conn_guard: Option<ConnTaskGuard>,
}

impl TransportBody {
    fn direct(inner: hyper::body::Incoming) -> Self {
        Self {
            inner,
            h1_return: None,
            conn_guard: None,
        }
    }

    fn with_h1(inner: hyper::body::Incoming, h1_return: H1Return) -> Self {
        Self {
            inner,
            h1_return: Some(h1_return),
            conn_guard: None,
        }
    }

    fn with_h1_owned(
        inner: hyper::body::Incoming,
        h1_return: H1Return,
        conn_guard: ConnTaskGuard,
    ) -> Self {
        Self {
            inner,
            h1_return: Some(h1_return),
            conn_guard: Some(conn_guard),
        }
    }

    /// Return the HTTP/1.1 sender to the pool eagerly when the response is
    /// already known to have no body (for example 204/304, HEAD or
    /// `Content-Length: 0`), even if the caller drops the response unread.
    fn finish_h1_now(&mut self) {
        if let Some(ret) = self.h1_return.take() {
            ret.finish();
        }
        if let Some(mut guard) = self.conn_guard.take() {
            guard.disarm();
        }
    }

    /// Drop the sender without returning it to the pool.
    fn discard_connection(&mut self) {
        self.h1_return = None;
        if let Some(mut guard) = self.conn_guard.take() {
            guard.abort();
        }
    }
}

impl HttpBody for TransportBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, hyper::Error>>> {
        let this = self.get_mut();
        let frame = Pin::new(&mut this.inner).poll_frame(cx);
        match &frame {
            Poll::Ready(None) => {
                if let Some(ret) = this.h1_return.take() {
                    ret.finish();
                }
                if let Some(mut guard) = this.conn_guard.take() {
                    guard.disarm();
                }
            }
            Poll::Ready(Some(Err(_))) => {
                // A protocol/body error usually means the connection is not
                // reusable; dropping the sender closes it.
                this.h1_return = None;
                if let Some(mut guard) = this.conn_guard.take() {
                    guard.abort();
                }
            }
            _ => {}
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        HttpBody::is_end_stream(&self.inner)
    }

    fn size_hint(&self) -> SizeHint {
        HttpBody::size_hint(&self.inner)
    }
}

/// The default `hyper` transport handler.
pub struct HyperHandler {
    tls: TlsConfig,
    clients: Mutex<HashMap<PoolKey, Arc<dyn HyperClient>>>,
    manual_pool: Arc<ManualPool>,
}

impl HyperHandler {
    /// Create a new handler with default TLS configuration and an empty pool.
    pub fn new() -> Self {
        Self {
            tls: TlsConfig::default(),
            clients: Mutex::new(HashMap::new()),
            manual_pool: Arc::new(ManualPool::new()),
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
            manual_pool: Arc::new(ManualPool::new()),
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

        #[cfg(not(any(feature = "rustls-tls", feature = "native-tls")))]
        if req.uri().scheme_str() == Some("https") {
            return Err(Error::Tls(TlsError::new(
                "HTTPS requires the `rustls-tls` or `native-tls` feature",
            )));
        }

        let start = Instant::now();
        let (method, mut uri, mut headers, body, _extensions, _version) = req.into_parts();
        sanitize_uri_userinfo(&mut uri, &mut headers)?;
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

        let mut http_req = HttpRequest::new(HyperBody { inner: body, progress });
        *http_req.method_mut() = method;
        *http_req.uri_mut() = uri.clone();
        *http_req.headers_mut() = headers;
        *http_req.version_mut() = version;

        let total_deadline = opts.timeout.map(|d| start + d);
        let connect_deadline = opts.connect_timeout.map(|d| start + d);

        // A manual connection path gives precise connect-phase semantics,
        // real connect timing, CONNECT tunnel control and proxy error mapping.
        // It keeps its own reusable connection pool so per-request options do
        // not degenerate into a new TCP/TLS connection per request.
        let needs_manual =
            opts.proxy.is_some() || opts.connect_timeout.is_some() || opts.on_stats.is_some();
        let result = if needs_manual {
            self.send_manual(
                http_req,
                &opts,
                &ctx,
                start,
                total_deadline,
                connect_deadline,
            )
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
            if uri.scheme_str() == Some("http")
                && incoming.status() == StatusCode::PROXY_AUTHENTICATION_REQUIRED
            {
                let err = Error::Proxy(ProxyError::new(format!(
                    "proxy at {}:{} requires authentication (HTTP 407)",
                    proxy.host(),
                    proxy.port()
                )));
                ctx.finalize(Some(err.to_string()));
                return Err(err);
            }
        }

        let (parts, mut incoming_body) = incoming.into_parts();
        ctx.on_headers(parts.status, parts.version);
        // Preserve framing and end-of-stream information; an empty response
        // can return its pooled HTTP/1.1 connection immediately even when the
        // caller never polls the body.
        let end_stream = HttpBody::is_end_stream(&incoming_body)
            || matches!(header_content_length(&parts.headers), Some(0));
        if end_stream {
            incoming_body.finish_h1_now();
        }
        let total = header_content_length(&parts.headers)
            .or_else(|| HttpBody::size_hint(&incoming_body).exact());
        let body = wrap_response_body(incoming_body, ctx, total_deadline, total, opts.timeout);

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
    ) -> Result<HttpResponse<TransportBody>> {
        let key = PoolKey {
            verify_tls: opts.verify_tls,
            http_version: opts.http_version,
        };
        let client = self.client_for(&key)?;

        // Only the total-timeout deadline applies while waiting for response
        // headers on this path; TCP connect timeouts are handled by the
        // connector itself.
        let fut = client.request(http_req);
        let incoming = match total_deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), fut).await
                {
                    Ok(res) => res.map_err(|err| map_legacy_error(err, opts))?,
                    Err(_) => {
                        return Err(Error::Timeout(TimeoutError::new(
                            TimeoutPhase::ResponseHead,
                            opts.timeout,
                        )))
                    }
                }
            }
            None => fut.await.map_err(|err| map_legacy_error(err, opts))?,
        };
        Ok(incoming.map(TransportBody::direct))
    }

    async fn send_pooled(
        &self,
        key: &ManualKey,
        conn: PooledManual,
        req: HttpRequest<HyperBody>,
        opts: &Options,
        total_deadline: Option<Instant>,
        forward_proxy: bool,
    ) -> Result<PooledOutcome> {
        match conn {
            PooledManual::H1(mut sender) => {
                if !await_h1_ready(&mut sender, total_deadline, opts).await? {
                    return Ok(PooledOutcome::Stale(req));
                }
                let prepared = prepare_request(req, forward_proxy, false);
                let result =
                    with_total_deadline(sender.send_request(prepared), total_deadline, opts).await?;
                let response = result.map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
                let h1_return = H1Return {
                    sender: Some(sender),
                    pool: self.manual_pool.clone(),
                    key: key.clone(),
                };
                Ok(PooledOutcome::Response(
                    response.map(move |inner| TransportBody::with_h1(inner, h1_return)),
                ))
            }
            #[cfg(feature = "http2")]
            PooledManual::H2(mut sender) => {
                let prepared = prepare_request(req, forward_proxy, true);
                let result =
                    with_total_deadline(sender.send_request(prepared), total_deadline, opts).await?;
                let response = result.map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
                Ok(PooledOutcome::Response(
                    response.map(TransportBody::direct),
                ))
            }
        }
    }

    async fn send_manual(
        &self,
        req: HttpRequest<HyperBody>,
        opts: &Options,
        ctx: &Arc<TransferContext>,
        start: Instant,
        total_deadline: Option<Instant>,
        connect_deadline: Option<Instant>,
    ) -> Result<HttpResponse<TransportBody>> {
        let uri = req.uri().clone();
        let scheme = uri
            .scheme_str()
            .ok_or_else(|| Error::Connect(ConnectError::new("request URI must have a scheme")))?;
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
        let key = ManualKey {
            scheme: if is_https { "https" } else { "http" },
            host: host.clone(),
            port,
            proxy: None,
            verify_tls: opts.verify_tls,
            http_version: opts.http_version,
        };

        let mut req_slot = Some(req);
        if let Some(pooled) = self
            .manual_pool
            .take(&key, opts, req_slot.as_ref().is_some_and(|r| r.version() == Version::HTTP_2))
        {
            let taken = req_slot.take().expect("request present");
            match self
                .send_pooled(&key, pooled, taken, opts, total_deadline, false)
                .await?
            {
                PooledOutcome::Response(resp) => return Ok(resp),
                PooledOutcome::Stale(req) => req_slot = Some(req),
            }
        }
        let req = req_slot.take().expect("request present");

        let tcp =
            tcp_connect_direct(&host, port, opts, total_deadline, connect_deadline).await?;
        let stream = PrefixedStream::new(tcp, Vec::new());
        let stream = if is_https {
            self.tls_handshake(
                stream,
                &host,
                opts,
                total_deadline,
                connect_deadline,
                false,
            )
            .await?
        } else {
            ManualStream::Plain(stream)
        };
        ctx.set_connect_time(start.elapsed());
        self.send_on_new_stream(
            req,
            stream,
            opts,
            total_deadline,
            connect_deadline,
            key,
            false,
        )
        .await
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
    ) -> Result<HttpResponse<TransportBody>> {
        let port = req
            .uri()
            .port_u16()
            .unwrap_or(if is_https { 443 } else { 80 });
        if !is_https {
            if let Some(auth) = proxy.proxy_authorization() {
                if !req.headers().contains_key(http::header::PROXY_AUTHORIZATION) {
                    req.headers_mut()
                        .insert(http::header::PROXY_AUTHORIZATION, auth);
                }
            }
        }
        let key = ManualKey {
            scheme: if is_https { "https" } else { "http" },
            host: host.to_string(),
            port,
            proxy: Some(proxy.clone()),
            verify_tls: opts.verify_tls,
            http_version: opts.http_version,
        };

        let mut req_slot = Some(req);
        if let Some(pooled) = self
            .manual_pool
            .take(&key, opts, req_slot.as_ref().is_some_and(|r| r.version() == Version::HTTP_2))
        {
            let taken = req_slot.take().expect("request present");
            match self
                .send_pooled(&key, pooled, taken, opts, total_deadline, !is_https)
                .await?
            {
                PooledOutcome::Response(resp) => return Ok(resp),
                PooledOutcome::Stale(req) => req_slot = Some(req),
            }
        }
        let req = req_slot.take().expect("request present");

        let tcp = tcp_connect_proxy(proxy, opts, total_deadline, connect_deadline).await?;

        if !is_https {
            ctx.set_connect_time(start.elapsed());
            return self
                .send_on_new_stream(
                    req,
                    ManualStream::Plain(PrefixedStream::new(tcp, Vec::new())),
                    opts,
                    total_deadline,
                    connect_deadline,
                    key,
                    true,
                )
                .await;
        }

        let tunnel_authority = authority_with_port(host, port);
        let (tunnel_stream, ()) = connect_tunnel(
            tcp,
            proxy,
            &tunnel_authority,
            opts,
            total_deadline,
            connect_deadline,
        )
        .await?;
        let stream = self
            .tls_handshake(
                tunnel_stream,
                host,
                opts,
                total_deadline,
                connect_deadline,
                true,
            )
            .await?;
        ctx.set_connect_time(start.elapsed());
        self.send_on_new_stream(
            req,
            stream,
            opts,
            total_deadline,
            connect_deadline,
            key,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_on_new_stream(
        &self,
        req: HttpRequest<HyperBody>,
        stream: ManualStream,
        opts: &Options,
        total_deadline: Option<Instant>,
        connect_deadline: Option<Instant>,
        key: ManualKey,
        forward_proxy: bool,
    ) -> Result<HttpResponse<TransportBody>> {
        #[cfg(feature = "http2")]
        let use_h2 = req.version() == Version::HTTP_2
            || (opts.http_version.allows_http2()
                && !opts.http_version.is_http2_only()
                && stream.negotiated_h2());
        #[cfg(not(feature = "http2"))]
        let use_h2 = false;
        let prepared = prepare_request(req, forward_proxy, use_h2);
        if use_h2 {
            #[cfg(feature = "http2")]
            {
                let (stream, preface) = FirstReadNotify::new(stream);
                let handshake = hyper::client::conn::http2::Builder::new(tokio_executor())
                    .handshake(TokioIo::new(stream));
                let (mut sender, conn) = match with_connect_stage_deadline(
                    handshake,
                    total_deadline,
                    opts,
                    connect_deadline,
                )
                .await
                {
                    Ok(Ok(parts)) => parts,
                    Ok(Err(e)) => return Err(map_manual_exchange_error(e, forward_proxy)),
                    Err(err) => return Err(err),
                };
                // The connection task drives the stream and is the only reader
                // until the initial SETTINGS frame is observed. If it exits or
                // fails before readiness, wake the waiter immediately with the
                // real failure instead of waiting for a deadline.
                let conn_preface = preface.clone();
                let conn_task = tokio::spawn(async move {
                    match conn.await {
                        Ok(()) => conn_preface.mark_if_pending(PrefaceOutcome::Closed),
                        Err(e) => conn_preface.mark_if_pending(PrefaceOutcome::ConnectionFailed {
                            source: SharedSource::new(Box::new(e)),
                        }),
                    }
                });
                let mut conn_guard = ConnTaskGuard::new(conn_task);
                // `handshake` only writes the client preface and `ready()` is
                // immediately true; HTTP/2 connection establishment completes
                // when the server's complete initial SETTINGS frame has been
                // received (the connection task polls the stream concurrently).
                // Bound that wait by the connect-stage deadline, and return
                // EOF/read/connection errors immediately. The subsequent
                // response-head wait is not part of connection establishment:
                // only the total timeout bounds it. The connection is put into
                // the pool only after the first request succeeded, so a failed
                // handshake/send never leaves an unusable sender behind. The
                // guard aborts the driver if this future is dropped/cancelled
                // at any await point before a successful handoff.
                let readiness = with_connect_stage_deadline(
                    preface.wait(),
                    total_deadline,
                    opts,
                    connect_deadline,
                )
                .await?;
                readiness?;
                let result = with_total_deadline(
                    sender.send_request(prepared),
                    total_deadline,
                    opts,
                )
                .await?;
                let response = result.map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
                self.manual_pool.put_h2(key, sender.clone());
                conn_guard.disarm();
                Ok(response.map(TransportBody::direct))
            }
            #[cfg(not(feature = "http2"))]
            {
                unreachable!()
            }
        } else {
            let handshake = hyper::client::conn::http1::Builder::new().handshake(TokioIo::new(stream));
            let (mut sender, conn) = with_connect_stage_deadline(
                handshake,
                total_deadline,
                opts,
                connect_deadline,
            )
            .await?
            .map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });
            let conn_guard = ConnTaskGuard::new(conn_task);
            let result =
                with_total_deadline(sender.send_request(prepared), total_deadline, opts).await?;
            let response = result.map_err(|e| map_manual_exchange_error(e, forward_proxy))?;
            let h1_return = H1Return {
                sender: Some(sender),
                pool: self.manual_pool.clone(),
                key,
            };
            Ok(response
                .map(move |inner| TransportBody::with_h1_owned(inner, h1_return, conn_guard)))
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn tls_handshake(
        &self,
        stream: PrefixedStream,
        host: &str,
        opts: &Options,
        total_deadline: Option<Instant>,
        connect_deadline: Option<Instant>,
        for_proxy: bool,
    ) -> Result<ManualStream> {
        let deadline = stage_deadline(
            total_deadline,
            opts.timeout,
            connect_deadline,
            opts.connect_timeout,
        );
        let backend = self.tls.resolve_backend().map_err(Error::Builder)?;
        match backend {
            #[cfg(feature = "rustls-tls")]
            TlsBackend::Rustls => {
                let alpn = alpn_protocols(opts);
                let config = Arc::new(build_rustls_config(&self.tls, opts.verify_tls, alpn)?);
                let server_name = rustls::pki_types::ServerName::try_from(
                    strip_brackets(host).to_string(),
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
                        tokio::time::Instant::from_std(d.at),
                        fut,
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => return Err(deadline_timeout(d)),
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
                let fut = connector.connect(strip_brackets(host), stream);
                let tls = match deadline {
                    Some(d) => match tokio::time::timeout_at(
                        tokio::time::Instant::from_std(d.at),
                        fut,
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => return Err(deadline_timeout(d)),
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

/// Stream adapter that detects when the server's HTTP/2 connection preface
/// (a complete, valid initial `SETTINGS` frame) has arrived.
///
/// HTTP/2's client handshake and `SendRequest::ready()` both complete without
/// waiting for the server preface. This adapter watches the bytes read by the
/// connection task, validates the initial `SETTINGS` frame, and wakes the
/// transport waiter on protocol readiness, EOF, I/O error, an invalid prefix,
/// or connection-task exit. The original bytes are still delivered unchanged
/// to hyper (`ReadBuf` contents are only inspected, never consumed here).
#[cfg(feature = "http2")]
const SETTINGS_FRAME_TYPE: u8 = 0x4;
#[cfg(feature = "http2")]
const SETTINGS_ACK_FLAG: u8 = 0x1;
#[cfg(feature = "http2")]
const SETTINGS_HEADER_LEN: usize = 9;
#[cfg(feature = "http2")]
const MAX_SETTINGS_FRAME_LEN: usize = 16_384;

#[cfg(feature = "http2")]
#[derive(Debug, Clone)]
enum PrefaceOutcome {
    Ready,
    Closed,
    Io {
        source: SharedSource,
    },
    Invalid(String),
    ConnectionFailed {
        source: SharedSource,
    },
}

#[cfg(feature = "http2")]
struct PrefaceState {
    outcome: Option<PrefaceOutcome>,
    buffer: Vec<u8>,
}

#[cfg(feature = "http2")]
struct PrefaceShared {
    state: Mutex<PrefaceState>,
    notify: tokio::sync::Notify,
    finished: AtomicBool,
}

#[cfg(feature = "http2")]
impl PrefaceShared {
    fn new() -> Self {
        Self {
            state: Mutex::new(PrefaceState {
                outcome: None,
                buffer: Vec::new(),
            }),
            notify: tokio::sync::Notify::new(),
            finished: AtomicBool::new(false),
        }
    }

    fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    fn mark_if_pending(&self, outcome: PrefaceOutcome) {
        if self.is_finished() {
            return;
        }
        let marked = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.outcome.is_none() {
                state.outcome = Some(outcome);
                state.buffer.clear();
                self.finished.store(true, Ordering::Release);
                true
            } else {
                false
            }
        };
        if marked {
            self.notify.notify_one();
        }
    }

    fn observe(&self, data: &[u8]) {
        if self.is_finished() {
            return;
        }
        let outcome = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.outcome.is_some() {
                self.finished.store(true, Ordering::Release);
                return;
            }
            state.buffer.extend_from_slice(data);
            let mut outcome = None;
            if !state.buffer.is_empty() {
                // A SETTINGS frame payload is at most 16 KiB, so the high byte
                // of its 24-bit length is always zero. Reject non-prefix bytes
                // immediately instead of waiting for a complete header.
                if state.buffer[0] != 0 {
                    outcome = Some(PrefaceOutcome::Invalid(
                        "expected HTTP/2 SETTINGS frame header".to_string(),
                    ));
                } else if state.buffer.len() >= SETTINGS_HEADER_LEN {
                    let len = ((state.buffer[0] as usize) << 16)
                        | ((state.buffer[1] as usize) << 8)
                        | (state.buffer[2] as usize);
                    let frame_type = state.buffer[3];
                    let flags = state.buffer[4];
                    let stream_id = (((state.buffer[5] & 0x7f) as u32) << 24)
                        | ((state.buffer[6] as u32) << 16)
                        | ((state.buffer[7] as u32) << 8)
                        | (state.buffer[8] as u32);
                    let invalid = if frame_type != SETTINGS_FRAME_TYPE {
                        Some(format!(
                            "expected SETTINGS frame, got frame type {frame_type}"
                        ))
                    } else if flags & SETTINGS_ACK_FLAG != 0 {
                        Some("received SETTINGS ACK before initial SETTINGS".to_string())
                    } else if stream_id != 0 {
                        Some(format!(
                            "SETTINGS frame must use stream 0, got {stream_id}"
                        ))
                    } else if !len.is_multiple_of(6) {
                        Some(format!("SETTINGS frame length {len} is not a multiple of 6"))
                    } else if len > MAX_SETTINGS_FRAME_LEN {
                        Some(format!(
                            "SETTINGS frame length {len} exceeds maximum {MAX_SETTINGS_FRAME_LEN}"
                        ))
                    } else {
                        None
                    };
                    if let Some(reason) = invalid {
                        outcome = Some(PrefaceOutcome::Invalid(reason));
                    } else if state.buffer.len() >= SETTINGS_HEADER_LEN + len {
                        outcome = Some(PrefaceOutcome::Ready);
                    }
                }
            }
            if let Some(out) = outcome.clone() {
                state.outcome = Some(out.clone());
                state.buffer.clear();
                self.finished.store(true, Ordering::Release);
                Some(out)
            } else {
                None
            }
        };
        if outcome.is_some() {
            self.notify.notify_one();
        }
    }

    async fn wait(&self) -> Result<()> {
        loop {
            let outcome = {
                let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.outcome.clone()
            };
            if let Some(outcome) = outcome {
                return preface_outcome_result(outcome);
            }
            self.notify.notified().await;
        }
    }
}

#[cfg(feature = "http2")]
fn preface_outcome_result(outcome: PrefaceOutcome) -> Result<()> {
    match outcome {
        PrefaceOutcome::Ready => Ok(()),
        PrefaceOutcome::Closed => Err(Error::Connect(ConnectError::new(
            "connection closed before HTTP/2 server initial SETTINGS frame",
        ))),
        PrefaceOutcome::Io { source } => {
            let message = source.to_string();
            Err(Error::Connect(ConnectError::with_source(
                format!("failed to read HTTP/2 server preface: {message}"),
                source,
            )))
        }
        PrefaceOutcome::Invalid(reason) => Err(Error::Connect(ConnectError::new(format!(
            "invalid HTTP/2 server preface: {reason}"
        )))),
        PrefaceOutcome::ConnectionFailed { source } => {
            let message = source.to_string();
            Err(Error::Connect(ConnectError::with_source(
                format!("HTTP/2 connection failed before server preface: {message}"),
                source,
            )))
        }
    }
}

#[cfg(feature = "http2")]
struct FirstReadNotify<S> {
    inner: S,
    preface: Arc<PrefaceShared>,
}

#[cfg(feature = "http2")]
impl<S> FirstReadNotify<S> {
    fn new(inner: S) -> (Self, Arc<PrefaceShared>) {
        let preface = Arc::new(PrefaceShared::new());
        (
            Self {
                inner,
                preface: preface.clone(),
            },
            preface,
        )
    }
}

#[cfg(feature = "http2")]
impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for FirstReadNotify<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            // A zero-capacity read buffer is not EOF: `ReadBuf::filled`
            // cannot grow, so observing the inner stream would misclassify
            // this as a closed connection.
            return Poll::Ready(Ok(()));
        }
        if this.preface.is_finished() {
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        }
        let filled_before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let filled = buf.filled();
                if filled.len() == filled_before {
                    // EOF (zero bytes read) must wake the readiness waiter
                    // immediately instead of letting it wait for a deadline.
                    this.preface.mark_if_pending(PrefaceOutcome::Closed);
                } else {
                    this.preface.observe(&filled[filled_before..]);
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => {
                let kind = e.kind();
                let source = SharedSource::new(Box::new(e));
                this.preface
                    .mark_if_pending(PrefaceOutcome::Io { source: source.clone() });
                Poll::Ready(Err(std::io::Error::new(kind, source)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(feature = "http2")]
impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for FirstReadNotify<S> {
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

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[derive(Clone, Copy)]
struct StageDeadline {
    at: Instant,
    phase: TimeoutPhase,
    duration: Option<Duration>,
}

/// Choose the earliest deadline for an operation that belongs to the
/// connection-establishment stage (TCP connect, CONNECT tunnel, TLS/HTTP
/// handshake/readiness).
///
/// If the total timeout is shorter than `connect_timeout`, the earlier total
/// deadline wins and its duration is reported, while the phase remains
/// [`TimeoutPhase::Connect`] because this wait is still part of establishing
/// the connection. Waits that are not part of connection establishment (for
/// example response headers) use [`with_total_deadline`] and report
/// [`TimeoutPhase::ResponseHead`].
fn stage_deadline(
    total_deadline: Option<Instant>,
    total_duration: Option<Duration>,
    connect_deadline: Option<Instant>,
    connect_duration: Option<Duration>,
) -> Option<StageDeadline> {
    match (connect_deadline, total_deadline) {
        (Some(connect), Some(total)) => {
            if connect <= total {
                Some(StageDeadline {
                    at: connect,
                    phase: TimeoutPhase::Connect,
                    duration: connect_duration,
                })
            } else {
                Some(StageDeadline {
                    at: total,
                    phase: TimeoutPhase::Connect,
                    duration: total_duration,
                })
            }
        }
        (Some(connect), None) => Some(StageDeadline {
            at: connect,
            phase: TimeoutPhase::Connect,
            duration: connect_duration,
        }),
        (None, Some(total)) => Some(StageDeadline {
            at: total,
            phase: TimeoutPhase::Connect,
            duration: total_duration,
        }),
        (None, None) => None,
    }
}

fn deadline_timeout(deadline: StageDeadline) -> Error {
    Error::Timeout(TimeoutError::new(deadline.phase, deadline.duration))
}

async fn with_total_deadline<F: std::future::Future>(
    fut: F,
    total_deadline: Option<Instant>,
    opts: &Options,
) -> Result<F::Output> {
    match total_deadline {
        Some(deadline) => {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), fut).await {
                Ok(output) => Ok(output),
                Err(_) => Err(Error::Timeout(TimeoutError::new(
                    TimeoutPhase::ResponseHead,
                    opts.timeout,
                ))),
            }
        }
        None => Ok(fut.await),
    }
}

async fn with_connect_stage_deadline<F: std::future::Future>(
    fut: F,
    total_deadline: Option<Instant>,
    opts: &Options,
    connect_deadline: Option<Instant>,
) -> Result<F::Output> {
    let deadline = stage_deadline(
        total_deadline,
        opts.timeout,
        connect_deadline,
        opts.connect_timeout,
    );
    match deadline {
        Some(deadline) => {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline.at), fut).await {
                Ok(output) => Ok(output),
                Err(_) => Err(deadline_timeout(deadline)),
            }
        }
        None => Ok(fut.await),
    }
}

async fn await_h1_ready(
    sender: &mut hyper::client::conn::http1::SendRequest<HyperBody>,
    total_deadline: Option<Instant>,
    opts: &Options,
) -> Result<bool> {
    let ready = sender.ready();
    match total_deadline {
        Some(deadline) => {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), ready).await {
                Ok(Ok(())) => Ok(true),
                Ok(Err(_)) => Ok(false),
                Err(_) => Err(Error::Timeout(TimeoutError::new(
                    TimeoutPhase::ResponseHead,
                    opts.timeout,
                ))),
            }
        }
        None => Ok(ready.await.is_ok()),
    }
}

fn strip_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
}

/// Connect to a host that may be a DNS name, a bare IP literal, a bracketed
/// IPv6 literal (`[::1]`) or an IPv6 literal with a zone id (`[fe80::1%3]`).
async fn connect_tcp(host: &str, port: u16) -> std::io::Result<tokio::net::TcpStream> {
    let bare = strip_brackets(host);
    if let Some((addr, zone)) = bare.rsplit_once('%') {
        if let Ok(ip) = addr.parse::<Ipv6Addr>() {
            let scope: u32 = zone.parse().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("invalid IPv6 zone id {zone:?}"),
                )
            })?;
            return tokio::net::TcpStream::connect(SocketAddr::V6(SocketAddrV6::new(
                ip, port, 0, scope,
            )))
            .await;
        }
    }
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return tokio::net::TcpStream::connect(SocketAddr::new(ip, port)).await;
    }
    tokio::net::TcpStream::connect((bare, port)).await
}

async fn tcp_connect_direct(
    host: &str,
    port: u16,
    opts: &Options,
    total_deadline: Option<Instant>,
    connect_deadline: Option<Instant>,
) -> Result<tokio::net::TcpStream> {
    let deadline = stage_deadline(
        total_deadline,
        opts.timeout,
        connect_deadline,
        opts.connect_timeout,
    );
    let fut = connect_tcp(host, port);
    let joined = match deadline {
        Some(d) => match tokio::time::timeout_at(tokio::time::Instant::from_std(d.at), fut).await
        {
            Ok(res) => res,
            Err(_) => return Err(deadline_timeout(d)),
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
    total_deadline: Option<Instant>,
    connect_deadline: Option<Instant>,
) -> Result<tokio::net::TcpStream> {
    let deadline = stage_deadline(
        total_deadline,
        opts.timeout,
        connect_deadline,
        opts.connect_timeout,
    );
    let fut = connect_tcp(proxy.host(), proxy.port());
    let joined = match deadline {
        Some(d) => match tokio::time::timeout_at(tokio::time::Instant::from_std(d.at), fut).await
        {
            Ok(res) => res,
            Err(_) => return Err(deadline_timeout(d)),
        },
        None => fut.await,
    };
    joined.map_err(|e| {
        Error::Proxy(ProxyError::with_source(
            format!(
                "failed to connect to proxy {}:{}: {e}",
                proxy.host(),
                proxy.port()
            ),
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
    total_deadline: Option<Instant>,
    connect_deadline: Option<Instant>,
) -> Result<(PrefixedStream, ())> {
    use tokio::io::AsyncWriteExt;

    let mut head = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = proxy.proxy_authorization() {
        if let Ok(value) = auth.to_str() {
            head.push_str(&format!("Proxy-Authorization: {value}\r\n"));
        }
    }
    head.push_str("\r\n");

    let exchange = async {
        tcp.write_all(head.as_bytes()).await.map_err(|e| {
            Error::Proxy(ProxyError::with_source(
                format!("failed to write CONNECT request: {e}"),
                e,
            ))
        })?;
        let (header_text, residual) = read_http_head(&mut tcp, 64 * 1024)
            .await
            .map_err(|e| {
                Error::Proxy(ProxyError::with_source(
                    format!("failed to read CONNECT response: {e}"),
                    e,
                ))
            })?;
        let status = parse_status_code(&header_text).ok_or_else(|| {
            Error::Proxy(ProxyError::new("malformed CONNECT response status line"))
        })?;
        if !(200..300).contains(&status) {
            let detail = if status == 407 {
                "proxy authentication required"
            } else {
                "proxy rejected CONNECT tunnel"
            };
            return Err(Error::Proxy(ProxyError::new(format!(
                "{detail} (HTTP {status})"
            ))));
        }
        Ok(residual)
    };

    let deadline = stage_deadline(
        total_deadline,
        opts.timeout,
        connect_deadline,
        opts.connect_timeout,
    );
    let residual = match deadline {
        Some(d) => match tokio::time::timeout_at(tokio::time::Instant::from_std(d.at), exchange)
            .await
        {
            Ok(res) => res?,
            Err(_) => return Err(deadline_timeout(d)),
        },
        None => exchange.await?,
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
            if pos + 4 > max {
                return Err(std::io::Error::other(
                    "HTTP response header exceeded size limit",
                ));
            }
            let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
            let residual = buf[pos + 4..].to_vec();
            return Ok((head, residual));
        }
        if buf.len() >= max {
            return Err(std::io::Error::other(
                "HTTP response header exceeded size limit",
            ));
        }
        let remaining = max - buf.len();
        let want = remaining.min(tmp.len());
        let n = stream.read(&mut tmp[..want]).await?;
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

fn host_header_value(host: &str, port: u16, scheme: &str) -> String {
    let bracketed = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let is_default = (scheme.eq_ignore_ascii_case("http") && port == 80)
        || (scheme.eq_ignore_ascii_case("https") && port == 443);
    if is_default {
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

fn origin_form_uri(uri: &Uri) -> Option<Uri> {
    uri.path_and_query()
        .and_then(|pq| pq.as_str().parse::<Uri>().ok())
}

/// Finalize a request right before it is handed to hyper on the manual path:
/// choose HTTP version, generate `Host` from the URI (never from userinfo or a
/// caller-supplied authority string), and use origin-form for direct targets.
fn prepare_request(
    mut req: HttpRequest<HyperBody>,
    forward_proxy: bool,
    use_h2: bool,
) -> HttpRequest<HyperBody> {
    if use_h2 {
        *req.version_mut() = Version::HTTP_2;
        return req;
    }
    *req.version_mut() = Version::HTTP_11;
    if !req.headers().contains_key(http::header::HOST) {
        let uri = req.uri();
        if let (Some(host), Some(scheme)) = (uri.host(), uri.scheme_str()) {
            let port = uri
                .port_u16()
                .unwrap_or(if scheme.eq_ignore_ascii_case("https") {
                    443
                } else {
                    80
                });
            if let Ok(value) = HeaderValue::from_str(&host_header_value(host, port, scheme)) {
                req.headers_mut().insert(http::header::HOST, value);
            }
        }
    }
    if !forward_proxy {
        if let Some(origin) = origin_form_uri(req.uri()) {
            *req.uri_mut() = origin;
        }
    }
    req
}

/// Defense-in-depth userinfo sanitization for request URIs entering the
/// transport directly (public builders already apply the same policy).
fn sanitize_uri_userinfo(uri: &mut Uri, headers: &mut HeaderMap) -> Result<()> {
    let has_userinfo = uri
        .authority()
        .map(|authority| authority.as_str().contains('@'))
        .unwrap_or(false);
    if !has_userinfo {
        return Ok(());
    }
    let mut url = url::Url::parse(&uri.to_string()).map_err(|e| {
        Error::InvalidRequest(crate::core::error::InvalidRequest::with_source(
            "invalid request URI",
            e,
        ))
    })?;
    let userinfo = crate::util::uri::extract_userinfo(&mut url)?;
    if let Some((username, password)) = userinfo {
        if !headers.contains_key(http::header::AUTHORIZATION) {
            crate::util::headers::insert_basic_auth(headers, &username, Some(&password))?;
        }
    }
    *uri = url.as_str().parse::<Uri>().map_err(|e| {
        Error::InvalidRequest(crate::core::error::InvalidRequest::with_source(
            "failed to rebuild request URI without userinfo",
            e,
        ))
    })?;
    Ok(())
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

#[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
fn tls_classify<E>(error: E, for_proxy: bool) -> Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    let prefix = if for_proxy {
        "TLS handshake via proxy failed"
    } else {
        "TLS handshake failed"
    };
    Error::Tls(TlsError::with_source(format!("{prefix}: {error}"), error))
}

fn map_manual_exchange_error<E>(err: E, forward_proxy: bool) -> Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    if forward_proxy {
        Error::Proxy(ProxyError::with_source(
            format!("proxy request exchange failed: {err}"),
            err,
        ))
    } else {
        Error::Body(BodyError::with_source(
            format!("transport request exchange failed: {err}"),
            err,
        ))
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

struct ResponseBody {
    inner: TransportBody,
    ctx: Arc<TransferContext>,
    deadline: Option<Instant>,
    timeout_duration: Option<Duration>,
    total: Option<u64>,
    observe: bool,
    done: bool,
    deadline_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl ResponseBody {
    fn new(
        inner: TransportBody,
        ctx: Arc<TransferContext>,
        deadline: Option<Instant>,
        total: Option<u64>,
        timeout_duration: Option<Duration>,
    ) -> Self {
        let observe =
            timeout_duration.is_some() || deadline.is_some() || ctx.progress.is_some() || ctx.on_stats.is_some();
        Self {
            inner,
            ctx,
            deadline: if observe { deadline } else { None },
            timeout_duration,
            total,
            observe,
            done: false,
            deadline_sleep: None,
        }
    }
}

impl HttpBody for ResponseBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, Error>>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if this.observe {
            if let Some(deadline) = this.deadline {
                if this.deadline_sleep.is_none() {
                    this.deadline_sleep = Some(Box::pin(tokio::time::sleep_until(
                        tokio::time::Instant::from_std(deadline),
                    )));
                }
                if let Some(sleep) = this.deadline_sleep.as_mut() {
                    if std::future::Future::poll(sleep.as_mut(), cx).is_ready() {
                        this.done = true;
                        this.deadline_sleep = None;
                        this.inner.discard_connection();
                        let err = Error::Timeout(TimeoutError::new(
                            TimeoutPhase::Body,
                            this.timeout_duration,
                        ));
                        this.ctx.finalize(Some(err.to_string()));
                        return Poll::Ready(Some(Err(err)));
                    }
                }
            }
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.done = true;
                if this.observe {
                    this.ctx.finalize(None);
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(frame))) => {
                if this.observe {
                    if let Some(data) = frame.data_ref() {
                        this.ctx.on_download(data.len() as u64, this.total);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.done = true;
                let err = Error::Body(BodyError::with_source(
                    format!("response body error: {err}"),
                    err,
                ));
                if this.observe {
                    this.ctx.finalize(Some(err.to_string()));
                }
                Poll::Ready(Some(Err(err)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done || HttpBody::is_end_stream(&self.inner)
    }

    fn size_hint(&self) -> SizeHint {
        HttpBody::size_hint(&self.inner)
    }
}

impl Drop for ResponseBody {
    fn drop(&mut self) {
        if self.observe {
            self.ctx.finalize(None);
        }
    }
}

fn wrap_response_body(
    body: TransportBody,
    ctx: Arc<TransferContext>,
    deadline: Option<Instant>,
    total: Option<u64>,
    timeout_duration: Option<Duration>,
) -> Body {
    Body::Stream(Box::pin(ResponseBody::new(
        body,
        ctx,
        deadline,
        total,
        timeout_duration,
    )))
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
    if !tls.ca_certs_der.is_empty() {
        // `TlsConfig::add_ca_cert_der` documents that supplied roots replace
        // the platform trust store for native-tls too.
        builder.disable_built_in_roots(true);
    }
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

#[cfg(test)]
mod round3_unit_tests {
    use super::*;
    #[cfg(feature = "proxy")]
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    async fn spawn_accept_holding() -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _hold = stream;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                });
            }
        });
        (addr, server)
    }

    async fn h1_sender(addr: SocketAddr) -> hyper::client::conn::http1::SendRequest<HyperBody> {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (sender, conn) = hyper::client::conn::http1::handshake::<_, HyperBody>(TokioIo::new(
            stream,
        ))
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender
    }

    fn key(i: usize) -> ManualKey {
        ManualKey {
            scheme: "http",
            host: format!("host-{i}.example"),
            port: 80,
            proxy: None,
            verify_tls: true,
            http_version: HttpVersionPreference::Auto,
        }
    }

    #[tokio::test]
    async fn r14_manual_pool_enforces_idle_and_capacity_limits() {
        let (addr, server) = spawn_accept_holding().await;
        let pool = ManualPool::new();

        for _ in 0..(MANUAL_POOL_MAX_IDLE_PER_KEY + 2) {
            let sender = h1_sender(addr).await;
            pool.put_h1(key(0), sender);
        }
        assert_eq!(
            pool.sender_count(),
            MANUAL_POOL_MAX_IDLE_PER_KEY,
            "idle senders per key must be capped"
        );
        assert_eq!(pool.pool_len(), 1);

        for i in 1..(MANUAL_POOL_MAX_KEYS + 4) {
            let sender = h1_sender(addr).await;
            pool.put_h1(key(i), sender);
        }
        assert!(
            pool.pool_len() <= MANUAL_POOL_MAX_KEYS,
            "idle key cap exceeded: {}",
            pool.pool_len()
        );
        assert!(
            pool.sender_count()
                <= MANUAL_POOL_MAX_KEYS * MANUAL_POOL_MAX_IDLE_PER_KEY
        );

        pool.sweep_at(Instant::now() + MANUAL_POOL_IDLE_TIMEOUT + Duration::from_secs(1));
        assert_eq!(pool.pool_len(), 0, "idle entries must be swept");
        assert_eq!(pool.sender_count(), 0);
        server.abort();
    }

    #[cfg(feature = "proxy")]
    #[tokio::test]
    async fn r16_read_http_head_rejects_headers_past_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let writer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut data = Vec::with_capacity(64 * 1024 + 128);
            data.extend_from_slice(b"HTTP/1.1 200 OK\r\nX-Big: ");
            data.resize(64 * 1024 + 64, b'a');
            data.extend_from_slice(b"\r\n\r\n");
            let _ = stream.write_all(&data).await;
            let _ = stream.shutdown().await;
        });
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let err = read_http_head(&mut stream, 64 * 1024)
            .await
            .expect_err("oversized header must be rejected");
        assert!(
            err.to_string().contains("exceeded size limit"),
            "unexpected error: {err}"
        );
        writer.abort();
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r6_3_zero_capacity_read_is_not_eof_and_post_ready_reads_bypass_parser() {
        use tokio::io::{AsyncRead as _, AsyncWriteExt as _};

        // A zero-capacity ReadBuf cannot accept bytes from the inner stream.
        // poll_read must not classify those zero new bytes as EOF / Closed.
        let (mut notify, preface) = FirstReadNotify::new(tokio::io::empty());
        let mut empty = [];
        let mut zero_buf = tokio::io::ReadBuf::new(&mut empty);
        std::future::poll_fn(|cx| Pin::new(&mut notify).poll_read(cx, &mut zero_buf))
            .await
            .expect("zero-capacity read succeeds");
        assert!(!preface.is_finished(), "zero-capacity read must not finish preface");
        assert!(
            tokio::time::timeout(Duration::from_millis(20), preface.wait())
                .await
                .is_err(),
            "zero-capacity read must not observe EOF/Closed"
        );
        let mut byte = [0u8; 1];
        let mut normal_buf = tokio::io::ReadBuf::new(&mut byte);
        std::future::poll_fn(|cx| Pin::new(&mut notify).poll_read(cx, &mut normal_buf))
            .await
            .expect("EOF read succeeds");
        assert!(preface.is_finished(), "real EOF must finish preface");
        let err = preface.wait().await.expect_err("EOF must wake waiter as Closed");
        assert!(err.to_string().contains("connection closed"), "unexpected error: {err}");

        // Once a valid initial SETTINGS frame marks readiness, later reads go
        // straight to the inner stream without invoking observe()/locking.
        let (client, mut server) = tokio::io::duplex(64);
        let (mut notify, preface) = FirstReadNotify::new(client);
        server
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        let mut settings = [0u8; 9];
        let mut settings_buf = tokio::io::ReadBuf::new(&mut settings);
        std::future::poll_fn(|cx| Pin::new(&mut notify).poll_read(cx, &mut settings_buf))
            .await
            .expect("settings read succeeds");
        assert_eq!(settings_buf.filled(), &[0, 0, 0, 4, 0, 0, 0, 0, 0]);
        assert!(preface.is_finished(), "valid SETTINGS must finish preface");
        preface.wait().await.expect("ready preface");
        server.write_all(b"hello").await.unwrap();
        let mut hello = [0u8; 5];
        let mut hello_buf = tokio::io::ReadBuf::new(&mut hello);
        std::future::poll_fn(|cx| Pin::new(&mut notify).poll_read(cx, &mut hello_buf))
            .await
            .expect("post-ready read succeeds");
        assert_eq!(hello_buf.filled(), b"hello");
        let state = preface.state.lock().unwrap_or_else(|e| e.into_inner());
        assert!(
            state.buffer.is_empty(),
            "post-ready reads must not be observed/buffered: {:?}",
            state.buffer
        );
        drop(state);
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r7_preface_outcome_errors_preserve_original_sources() {
        use std::error::Error as StdError;
        use tokio::io::{AsyncRead as _, AsyncReadExt as _, AsyncWriteExt as _};

        struct FailingRead;
        impl tokio::io::AsyncRead for FailingRead {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "r7-original-read-error",
                )))
            }
        }

        fn chain_texts(error: &(dyn StdError + 'static)) -> Vec<String> {
            let mut texts = Vec::new();
            let mut current = error.source();
            let mut hops = 0usize;
            while let Some(node) = current {
                hops += 1;
                assert!(hops <= 16, "source chain cycle or excessive depth");
                texts.push(node.to_string());
                current = node.source();
            }
            for pair in texts.windows(2) {
                assert_ne!(
                    pair[0], pair[1],
                    "duplicate adjacent source texts: {texts:?}"
                );
            }
            texts
        }

        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<SharedSource>();

        // Re-wrapping a SharedSource must not leave two adjacent source nodes
        // with identical Display text.
        let shared = SharedSource::new(Box::new(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "r7-flattened-source",
        )));
        let nested = SharedSource::new(Box::new(shared));
        assert!(
            nested.as_error().downcast_ref::<std::io::Error>().is_some(),
            "nested SharedSource must keep the original concrete error"
        );
        assert!(
            nested.as_error().downcast_ref::<SharedSource>().is_none(),
            "nested SharedSource must be flattened"
        );

        // A stream read error observed by the preface watcher must preserve
        // the original std::io::Error (kind, message and downcast) as the
        // connection error's source.
        let (mut notify, preface) = FirstReadNotify::new(FailingRead);
        let mut data = [0u8; 8];
        let mut buf = tokio::io::ReadBuf::new(&mut data);
        let poll_err = std::future::poll_fn(|cx| Pin::new(&mut notify).poll_read(cx, &mut buf))
            .await
            .expect_err("inner read error must propagate");
        assert_eq!(poll_err.kind(), std::io::ErrorKind::ConnectionReset);
        assert!(poll_err.to_string().contains("r7-original-read-error"));

        let err = preface
            .wait()
            .await
            .expect_err("preface read error must fail readiness");
        assert!(err.is::<std::io::Error>());
        let io = err
            .downcast_ref::<std::io::Error>()
            .expect("original io::Error must remain downcastable");
        assert_eq!(io.kind(), std::io::ErrorKind::ConnectionReset);
        assert!(io.to_string().contains("r7-original-read-error"));
        let texts = chain_texts(&err);
        assert_eq!(texts.len(), 2, "unexpected io source chain: {texts:?}");
        assert!(texts[0].contains("failed to read HTTP/2 server preface"));
        assert_eq!(texts[1], "r7-original-read-error");

        // An actual hyper connection-task failure must likewise retain the
        // concrete hyper::Error as source.
        let (client, mut server) = tokio::io::duplex(256);
        let (sender, conn): (
            hyper::client::conn::http2::SendRequest<HyperBody>,
            _,
        ) = hyper::client::conn::http2::Builder::new(tokio_executor())
            .handshake(TokioIo::new(client))
            .await
            .expect("HTTP/2 handshake completes before server preface");
        let server_task = tokio::spawn(async move {
            let mut discard = [0u8; 256];
            let _ = server.read(&mut discard).await;
            // Valid empty SETTINGS followed by an illegal DATA frame on
            // stream 0; hyper must fail the connection.
            let _ = server.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await;
            let _ = server
                .write_all(&[0, 0, 1, 0, 0, 0, 0, 0, 0, b'x'])
                .await;
            let _ = server.shutdown().await;
        });
        let hyper_err = tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .expect("connection task should finish")
            .expect_err("malformed HTTP/2 frame must fail the connection");
        server_task.abort();
        assert!(!hyper_err.to_string().is_empty());
        let expected_hyper_text = hyper_err.to_string();
        let err = preface_outcome_result(PrefaceOutcome::ConnectionFailed {
            source: SharedSource::new(Box::new(hyper_err)),
        })
        .expect_err("connection failure must fail readiness");
        assert!(
            err.is::<hyper::Error>(),
            "original hyper::Error must remain downcastable: {err:?}"
        );
        assert_eq!(
            err.downcast_ref::<hyper::Error>()
                .expect("hyper::Error present")
                .to_string(),
            expected_hyper_text
        );
        let texts = chain_texts(&err);
        assert!(
            texts.len() >= 2,
            "missing connection failure source chain: {texts:?}"
        );
        assert!(texts[0].contains("HTTP/2 connection failed before server preface"));
        assert_eq!(texts[1], expected_hyper_text);
        drop(sender);
    }
}
