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
#[cfg(feature = "proxy")]
use hyper_util::client::legacy::connect::proxy::Tunnel;
#[cfg(feature = "proxy")]
use hyper_util::rt::TokioIo;
#[cfg(feature = "proxy")]
use tokio::net::TcpStream;

use crate::core::body::Body;
use crate::core::error::{
    BodyError, ConnectError, Error, ProxyError, Result, TimeoutError, TimeoutPhase,
};
use crate::core::options::{
    Direction, HttpVersionPreference, Options, Progress, ProxyConfig, TransferStats,
};
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::Handler;

type LegacyError = hyper_util::client::legacy::Error;

/// Adapter `hyper` accepts as a request body.
///
/// `hyper_util`'s legacy client requires `B::Error: Into<Box<dyn Error + Send + Sync>>`,
/// while the core [`Error`] retains a full [`Response`] and is therefore not
/// `Sync`. Transport-level request-body failures are stringified into a small
/// `Send + Sync` error; response errors keep the full core error type.
struct HyperBody {
    inner: Body,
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
            Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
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
    fn request(&self, req: HttpRequest<HyperBody>) -> BoxFuture<'static, std::result::Result<HttpResponse<hyper::body::Incoming>, LegacyError>>;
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
    ) -> BoxFuture<'static, std::result::Result<HttpResponse<hyper::body::Incoming>, LegacyError>> {
        let client = self.client.clone();
        Box::pin(async move { client.request(req).await })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PoolKey {
    proxy: Option<ProxyConfig>,
    verify_tls: bool,
    http_version: HttpVersionPreference,
}

/// The default `hyper` transport handler.
pub struct HyperHandler {
    clients: Mutex<HashMap<PoolKey, Arc<dyn HyperClient>>>,
}

impl HyperHandler {
    /// Create a new handler with an empty pool cache.
    pub fn new() -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
        }
    }

    fn client_for(&self, key: &PoolKey) -> Result<Arc<dyn HyperClient>> {
        let mut guard = self.clients.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(client) = guard.get(key) {
            return Ok(client.clone());
        }
        let client = build_client(key)?;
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

        // Upload accounting / progress wrapper.
        let content_length = header_content_length(&headers);
        let upload_total = match &body {
            Body::Empty => Some(0),
            Body::Bytes(b) => Some(b.len() as u64),
            Body::Stream(_) => content_length,
        };
        let body = if opts.progress.is_some() || opts.on_stats.is_some() {
            let ctx_up = ctx.clone();
            let total = upload_total;
            let stream = body.into_stream().map(move |item| {
                if let Ok(ref chunk) = item {
                    ctx_up.on_upload(chunk.len() as u64, total);
                }
                item
            });
            Body::from_stream(stream)
        } else {
            body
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

        let mut http_req = HttpRequest::new(HyperBody { inner: body });
        *http_req.method_mut() = method;
        *http_req.uri_mut() = uri.clone();
        *http_req.headers_mut() = headers;
        *http_req.version_mut() = version;

        let total_deadline = opts.timeout.map(|d| start + d);
        let connect_deadline = opts.connect_timeout.map(|d| start + d);

        #[cfg(feature = "proxy")]
        let result = if let Some(proxy) = opts
            .proxy
            .as_ref()
            .filter(|_| uri.scheme_str() == Some("http"))
        {
            send_forward_proxy(proxy, http_req, &opts, total_deadline, connect_deadline).await
        } else {
            self.send_via_client(http_req, &opts, total_deadline, connect_deadline)
                .await
        };
        #[cfg(not(feature = "proxy"))]
        let result = self
            .send_via_client(http_req, &opts, total_deadline, connect_deadline)
            .await;

        let incoming = match result {
            Ok(resp) => resp,
            Err(err) => {
                ctx.finalize(Some(err.to_string()));
                return Err(err);
            }
        };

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

    async fn send_via_client(
        &self,
        http_req: HttpRequest<HyperBody>,
        opts: &Options,
        total_deadline: Option<Instant>,
        connect_deadline: Option<Instant>,
    ) -> Result<HttpResponse<hyper::body::Incoming>> {
        let key = PoolKey {
            proxy: opts.proxy.clone(),
            verify_tls: opts.verify_tls,
            http_version: opts.http_version,
        };
        let client = self.client_for(&key)?;

        // The first deadline to expire wins: connect timeout while establishing
        // the connection (including a proxy CONNECT tunnel), otherwise the total
        // timeout awaiting response headers.
        let first_deadline = match (connect_deadline, total_deadline) {
            (Some(c), Some(t)) if c <= t => Some((c, TimeoutPhase::Connect, opts.connect_timeout)),
            (Some(_), Some(t)) => Some((t, TimeoutPhase::ResponseHead, opts.timeout)),
            (Some(c), None) => Some((c, TimeoutPhase::Connect, opts.connect_timeout)),
            (None, Some(t)) => Some((t, TimeoutPhase::ResponseHead, opts.timeout)),
            (None, None) => None,
        };
        let proxied = opts.proxy.is_some();
        match first_deadline {
            Some((deadline, phase, duration)) => {
                match tokio::time::timeout_at(
                    tokio::time::Instant::from_std(deadline),
                    client.request(http_req),
                )
                .await
                {
                    Ok(res) => res.map_err(|err| map_legacy_error(err, proxied)),
                    Err(_) => Err(Error::Timeout(TimeoutError::new(phase, duration))),
                }
            }
            None => client
                .request(http_req)
                .await
                .map_err(|err| map_legacy_error(err, proxied)),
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
        f.debug_struct("HyperHandler").finish_non_exhaustive()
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

fn map_legacy_error(err: LegacyError, proxied: bool) -> Error {
    if err.is_connect() {
        if proxied {
            if source_chain_has_tunnel_error(&err) {
                return Error::Proxy(ProxyError::with_source(
                    format!("proxy CONNECT failed: {err}"),
                    err,
                ));
            }
            return Error::Tls(crate::core::error::TlsError::with_source(
                format!("TLS connection via proxy failed: {err}"),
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

fn source_chain_has_tunnel_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if source.to_string().starts_with("tunnel error:") {
            return true;
        }
        current = source.source();
    }
    false
}

/// Send an HTTP (plaintext) request through an HTTP forward proxy using
/// absolute-form request targets and proxy authentication when configured.
#[cfg(feature = "proxy")]
async fn send_forward_proxy(
    proxy: &ProxyConfig,
    mut req: HttpRequest<HyperBody>,
    opts: &Options,
    total_deadline: Option<Instant>,
    connect_deadline: Option<Instant>,
) -> Result<HttpResponse<hyper::body::Incoming>> {
    if let Some(auth) = proxy.proxy_authorization() {
        if !req.headers().contains_key(http::header::PROXY_AUTHORIZATION) {
            req.headers_mut()
                .insert(http::header::PROXY_AUTHORIZATION, auth);
        }
    }
    if !req.headers().contains_key(http::header::HOST) {
        if let Some(authority) = req.uri().authority() {
            if let Ok(value) = http::HeaderValue::from_str(authority.as_str()) {
                req.headers_mut().insert(http::header::HOST, value);
            }
        }
    }
    *req.version_mut() = Version::HTTP_11;

    // Establish the TCP connection to the proxy within the connect budget
    // (the total timeout still applies if it expires first).
    let first_connect_deadline = match (connect_deadline, total_deadline) {
        (Some(c), Some(t)) if t < c => Some((t, TimeoutPhase::ResponseHead, opts.timeout)),
        (Some(c), _) => Some((c, TimeoutPhase::Connect, opts.connect_timeout)),
        (None, Some(t)) => Some((t, TimeoutPhase::ResponseHead, opts.timeout)),
        (None, None) => None,
    };
    let proxy_addr = (proxy.host(), proxy.port());
    let connect_fut = TcpStream::connect(proxy_addr);
    let tcp = match first_connect_deadline {
        Some((deadline, phase, duration)) => {
            match tokio::time::timeout_at(
                tokio::time::Instant::from_std(deadline),
                connect_fut,
            )
            .await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(err)) => {
                    return Err(Error::Proxy(ProxyError::with_source(
                        format!(
                            "failed to connect to proxy {}:{}: {err}",
                            proxy.host(),
                            proxy.port()
                        ),
                        err,
                    )));
                }
                Err(_) => return Err(Error::Timeout(TimeoutError::new(phase, duration))),
            }
        }
        None => connect_fut.await.map_err(|err| {
            Error::Proxy(ProxyError::with_source(
                format!(
                    "failed to connect to proxy {}:{}: {err}",
                    proxy.host(),
                    proxy.port()
                ),
                err,
            ))
        })?,
    };

    let exchange = async move {
        let (mut sender, conn) = hyper::client::conn::http1::Builder::new()
            .handshake(TokioIo::new(tcp))
            .await
            .map_err(|err| {
                Error::Proxy(ProxyError::with_source(
                    format!("proxy HTTP handshake failed: {err}"),
                    err,
                ))
            })?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(req).await.map_err(|err| {
            Error::Proxy(ProxyError::with_source(
                format!("proxy request failed: {err}"),
                err,
            ))
        })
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

struct TransferState {
    upload_bytes: u64,
    download_bytes: u64,
    status: Option<StatusCode>,
    version: Option<Version>,
    first_byte_time: Option<Duration>,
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
                finished: false,
            }),
        }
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
        let (upload_bytes, download_bytes, status, version, first_byte_time) = {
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
                connect_time: None,
                first_byte_time,
                error,
            });
        }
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
    let wrapped = stream::unfold(
        Some((stream, ctx, deadline, timeout_duration)),
        move |state| async move {
            let (mut stream, ctx, deadline, timeout_duration) = state?;
            let next = stream.next();
            let item = match deadline {
                Some(deadline) => {
                    match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), next).await {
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
                    Some((Ok(chunk), Some((stream, ctx, deadline, timeout_duration))))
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

// Build a pooled client for the given key.
#[allow(unreachable_code)]
fn build_client(key: &PoolKey) -> Result<Arc<dyn HyperClient>> {
    let h2_requested = key.http_version.is_http2_only();
    let prefer_h2 = key.http_version.allows_http2();

    #[cfg(feature = "proxy")]
    if let Some(proxy) = key.proxy.as_ref() {
        #[cfg(feature = "rustls-tls")]
        {
            return build_rustls_proxy_client(proxy, key.verify_tls, h2_requested, prefer_h2);
        }
        #[cfg(all(not(feature = "rustls-tls"), feature = "native-tls"))]
        {
            let _ = prefer_h2;
            return build_native_proxy_client(proxy, key.verify_tls, h2_requested);
        }
        #[cfg(not(any(feature = "rustls-tls", feature = "native-tls")))]
        {
            let _ = (h2_requested, prefer_h2, proxy);
            return Err(Error::Proxy(ProxyError::new(
                "HTTPS proxy CONNECT requires the `rustls-tls` or `native-tls` feature",
            )));
        }
    }

    #[cfg(feature = "rustls-tls")]
    {
        let connector = build_rustls_connector(key.verify_tls, h2_requested, prefer_h2)?;
        return Ok(make_legacy_client(connector, h2_requested));
    }

    #[cfg(all(not(feature = "rustls-tls"), feature = "native-tls"))]
    {
        let _ = prefer_h2;
        let connector = build_native_tls_connector(key.verify_tls)?;
        return Ok(make_legacy_client(connector, h2_requested));
    }

    #[cfg(not(any(feature = "rustls-tls", feature = "native-tls")))]
    {
        let _ = (h2_requested, prefer_h2);
        let connector = hyper_util::client::legacy::connect::HttpConnector::new();
        return Ok(make_legacy_client(connector, h2_requested));
    }

    unreachable!("at least one transport configuration is compiled")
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

#[cfg(feature = "proxy")]
#[allow(dead_code)]
fn build_proxy_tunnel(
    proxy: &ProxyConfig,
) -> Result<Tunnel<hyper_util::client::legacy::connect::HttpConnector>> {
    let mut http = hyper_util::client::legacy::connect::HttpConnector::new();
    http.enforce_http(false);
    let mut tunnel = Tunnel::new(proxy.proxy_uri()?, http);
    if let Some(auth) = proxy.proxy_authorization() {
        tunnel = tunnel.with_auth(auth);
    }
    Ok(tunnel)
}

#[cfg(all(feature = "proxy", feature = "rustls-tls"))]
#[allow(deprecated)]
fn build_rustls_proxy_client(
    proxy: &ProxyConfig,
    verify: bool,
    h2_only: bool,
    prefer_h2: bool,
) -> Result<Arc<dyn HyperClient>> {
    let tunnel = build_proxy_tunnel(proxy)?;
    let builder = build_rustls_builder(verify)?.https_only();
    #[cfg(feature = "http2")]
    {
        if h2_only {
            let connector = builder.enable_http2().wrap_connector(tunnel);
            return Ok(make_legacy_client(connector, h2_only));
        }
        if prefer_h2 {
            let connector = builder.enable_http1().enable_http2().wrap_connector(tunnel);
            return Ok(make_legacy_client(connector, h2_only));
        }
    }
    let _ = (h2_only, prefer_h2);
    let connector = builder.enable_http1().wrap_connector(tunnel);
    Ok(make_legacy_client(connector, h2_only))
}

#[cfg(all(
    feature = "proxy",
    not(feature = "rustls-tls"),
    feature = "native-tls"
))]
fn build_native_proxy_client(
    proxy: &ProxyConfig,
    verify: bool,
    h2_only: bool,
) -> Result<Arc<dyn HyperClient>> {
    let tunnel = build_proxy_tunnel(proxy)?;
    let tls = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(!verify)
        .build()
        .map_err(|e| Error::Tls(crate::core::error::TlsError::with_source("native-tls error", e)))?;
    let mut connector = hyper_tls::HttpsConnector::from((tunnel, tls.into()));
    connector.https_only(true);
    Ok(make_legacy_client(connector, h2_only))
}

fn tokio_executor() -> hyper_util::rt::TokioExecutor {
    hyper_util::rt::TokioExecutor::new()
}

#[cfg(feature = "rustls-tls")]
#[allow(deprecated)]
fn build_rustls_builder(
    verify: bool,
) -> Result<hyper_rustls::HttpsConnectorBuilder<hyper_rustls::builderstates::WantsSchemes>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let builder = hyper_rustls::HttpsConnectorBuilder::new();
    if verify {
        Ok(builder.with_webpki_roots())
    } else {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| {
                Error::Tls(crate::core::error::TlsError::with_source(
                    "TLS config error",
                    e,
                ))
            })?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
            .with_no_client_auth();
        Ok(builder.with_tls_config(config))
    }
}

#[cfg(feature = "rustls-tls")]
#[allow(deprecated)]
fn build_rustls_connector(
    verify: bool,
    h2_only: bool,
    prefer_h2: bool,
) -> Result<hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>> {
    let builder = build_rustls_builder(verify)?.https_or_http();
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
            &rustls::crypto::ring::default_provider()
                .signature_verification_algorithms,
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
            &rustls::crypto::ring::default_provider()
                .signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(all(not(feature = "rustls-tls"), feature = "native-tls"))]
fn build_native_tls_connector(
    verify: bool,
) -> Result<hyper_tls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>> {
    let tls = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(!verify)
        .build()
        .map_err(|e| Error::Tls(crate::core::error::TlsError::with_source("native-tls error", e)))?;
    let http = hyper_util::client::legacy::connect::HttpConnector::new();
    Ok(hyper_tls::HttpsConnector::from((http, tls.into())))
}
