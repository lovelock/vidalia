//! Blocking facade (enabled by the default `blocking` feature).
//!
//! Each [`Client`] owns a background thread running a single-threaded Tokio
//! runtime. Requests and response-body operations are executed on that
//! runtime while the calling thread blocks, so a blocking client is safe to
//! use from inside another Tokio runtime.

use std::future::Future;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{Extensions, HeaderMap, Method, StatusCode, Uri, Version};
use url::Url;

use crate::client::config::{Builder, BuilderConfig, SyncMode};

/// Blocking client builder type alias.
pub type ClientBuilder = Builder<SyncMode>;
use crate::client::request_builder::RequestSpec;
use crate::core::body::Body;
use crate::core::error::{
    BodyError, BoxError, BuilderError, ConnectError, DecodeError, InvalidRequest, ProxyError,
    RedirectErrorReason, TimeoutError, TlsError, TooManyRedirects as CoreTooManyRedirects,
};
use crate::core::options::{
    HttpVersionPreference, Options, Progress, ProxyConfig, RedirectPolicy, RetryPolicy, Sink,
    TransferStats,
};
use crate::core::request::Request as CoreRequest;
use crate::core::response::Response as CoreResponse;
use crate::core::stack::{Handler, Middleware, Stack};
use crate::util::QueryPairs;
use crate::middleware::HttpErrors;
#[cfg(feature = "cookies")]
use crate::middleware::Cookies;
#[cfg(any(
    feature = "decompress",
    feature = "gzip",
    feature = "deflate",
    feature = "brotli",
    feature = "zstd"
))]
use crate::middleware::Decompress;
#[cfg(feature = "redirect")]
use crate::middleware::Redirect;
#[cfg(feature = "retry")]
use crate::middleware::Retry;

// Re-exported middleware types are used by `Builder::build_stack`; keep these
// imports from becoming warnings in configurations lacking a feature.
#[allow(unused_imports)]
use crate::client::config::AsyncMode;

/// Result alias for the blocking facade.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Blocking client error model. It mirrors the core errors; HTTP status
/// errors retain a blocking [`Response`].
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Invalid client/request configuration.
    Builder(BuilderError),
    /// Invalid request.
    InvalidRequest(InvalidRequest),
    /// Could not connect.
    Connect(ConnectError),
    /// A timeout elapsed.
    Timeout(TimeoutError),
    /// TLS failure.
    Tls(TlsError),
    /// Proxy failure.
    Proxy(ProxyError),
    /// Redirect failure.
    Redirect(TooManyRedirects),
    /// An HTTP 4xx/5xx response.
    HttpStatus(HttpStatusError),
    /// Decoding / decompression failure.
    Decode(DecodeError),
    /// Body read/write failure.
    Body(BodyError),
    /// User or middleware supplied error.
    Other(BoxError),
}

impl Error {
    /// Returns true if this error represents a timeout.
    pub fn is_timeout(&self) -> bool {
        match self {
            Error::Timeout(_) => true,
            Error::Other(e) => e.downcast_ref::<TimeoutError>().is_some(),
            _ => false,
        }
    }

    /// Returns true if this error represents a connection failure.
    pub fn is_connect(&self) -> bool {
        match self {
            Error::Connect(_) => true,
            Error::Other(e) => e.downcast_ref::<ConnectError>().is_some(),
            _ => false,
        }
    }

    /// The HTTP status, if this is an `HttpStatus` error.
    pub fn status(&self) -> Option<StatusCode> {
        match self {
            Error::HttpStatus(e) => Some(e.status()),
            _ => None,
        }
    }

    /// The error response, if this is an `HttpStatus` error.
    pub fn response(&self) -> Option<&Response> {
        match self {
            Error::HttpStatus(e) => Some(e.response()),
            _ => None,
        }
    }

    /// Consume the error and return the error response, if any.
    pub fn into_response(self) -> Option<Response> {
        match self {
            Error::HttpStatus(e) => Some(e.into_response()),
            _ => None,
        }
    }

    /// Wrap an arbitrary error as `Error::Other`.
    pub fn custom(err: impl Into<BoxError>) -> Self {
        Error::Other(err.into())
    }

    /// The message of the error.
    pub fn message(&self) -> String {
        self.to_string()
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Builder(e) => e.fmt(f),
            Error::InvalidRequest(e) => e.fmt(f),
            Error::Connect(e) => e.fmt(f),
            Error::Timeout(e) => e.fmt(f),
            Error::Tls(e) => e.fmt(f),
            Error::Proxy(e) => e.fmt(f),
            Error::Redirect(e) => e.fmt(f),
            Error::HttpStatus(e) => e.fmt(f),
            Error::Decode(e) => e.fmt(f),
            Error::Body(e) => e.fmt(f),
            Error::Other(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Builder(e) => Some(e),
            Error::InvalidRequest(e) => Some(e),
            Error::Connect(e) => Some(e),
            Error::Timeout(e) => Some(e),
            Error::Tls(e) => Some(e),
            Error::Proxy(e) => Some(e),
            Error::Redirect(e) => Some(e),
            Error::HttpStatus(e) => Some(e),
            Error::Decode(e) => Some(e),
            Error::Body(e) => Some(e),
            Error::Other(e) => Some(e.as_ref()),
        }
    }
}

impl From<BuilderError> for Error {
    fn from(e: BuilderError) -> Self {
        Error::Builder(e)
    }
}
impl From<InvalidRequest> for Error {
    fn from(e: InvalidRequest) -> Self {
        Error::InvalidRequest(e)
    }
}
impl From<ConnectError> for Error {
    fn from(e: ConnectError) -> Self {
        Error::Connect(e)
    }
}
impl From<TimeoutError> for Error {
    fn from(e: TimeoutError) -> Self {
        Error::Timeout(e)
    }
}
impl From<TlsError> for Error {
    fn from(e: TlsError) -> Self {
        Error::Tls(e)
    }
}
impl From<ProxyError> for Error {
    fn from(e: ProxyError) -> Self {
        Error::Proxy(e)
    }
}
impl From<CoreTooManyRedirects> for Error {
    fn from(e: CoreTooManyRedirects) -> Self {
        Error::Redirect(TooManyRedirects::from_core(e))
    }
}
impl From<DecodeError> for Error {
    fn from(e: DecodeError) -> Self {
        Error::Decode(e)
    }
}
impl From<BodyError> for Error {
    fn from(e: BodyError) -> Self {
        Error::Body(e)
    }
}
impl From<BoxError> for Error {
    fn from(e: BoxError) -> Self {
        Error::Other(e)
    }
}

/// Blocking redirect failure alias.
#[derive(Debug)]
pub struct TooManyRedirects {
    inner: CoreTooManyRedirects,
}

impl TooManyRedirects {
    fn from_core(inner: CoreTooManyRedirects) -> Self {
        Self { inner }
    }

    /// Configured maximum redirect hops.
    pub fn max_hops(&self) -> usize {
        self.inner.max_hops()
    }

    /// Why redirect processing stopped.
    pub fn reason(&self) -> RedirectErrorReason {
        self.inner.reason()
    }

    /// The offending redirect target, when available.
    pub fn location(&self) -> Option<&str> {
        self.inner.location()
    }
}

impl std::fmt::Display for TooManyRedirects {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl std::error::Error for TooManyRedirects {}

/// Blocking HTTP status error with a blocking [`Response`].
pub struct HttpStatusError {
    status: StatusCode,
    method: Method,
    uri: Uri,
    response: Response,
}

impl HttpStatusError {
    /// The response status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The request method that produced the response.
    pub fn method(&self) -> &Method {
        &self.method
    }

    /// The request URI that produced the response.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// Borrow the response.
    pub fn response(&self) -> &Response {
        &self.response
    }

    /// Mutably borrow the response.
    pub fn response_mut(&mut self) -> &mut Response {
        &mut self.response
    }

    /// Consume the error and return the response.
    pub fn into_response(self) -> Response {
        self.response
    }
}

impl std::fmt::Debug for HttpStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpStatusError")
            .field("status", &self.status)
            .field("method", &self.method)
            .field("uri", &self.uri)
            .finish()
    }
}

impl std::fmt::Display for HttpStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "server returned HTTP status {} for {} {}",
            self.status, self.method, self.uri
        )
    }
}

impl std::error::Error for HttpStatusError {}

fn map_core_error(err: crate::core::error::Error, handle: &tokio::runtime::Handle) -> Error {
    use crate::core::error::Error as CoreError;
    match err {
        CoreError::Builder(e) => Error::Builder(e),
        CoreError::InvalidRequest(e) => Error::InvalidRequest(e),
        CoreError::Connect(e) => Error::Connect(e),
        CoreError::Timeout(e) => Error::Timeout(e),
        CoreError::Tls(e) => Error::Tls(e),
        CoreError::Proxy(e) => Error::Proxy(e),
        CoreError::Redirect(e) => Error::Redirect(TooManyRedirects::from_core(e)),
        CoreError::HttpStatus(e) => {
            let status = e.status();
            let method = e.method().clone();
            let uri = e.uri().clone();
            let response = Response::from_core(e.into_response(), handle.clone());
            Error::HttpStatus(HttpStatusError {
                status,
                method,
                uri,
                response,
            })
        }
        CoreError::Decode(e) => Error::Decode(e),
        CoreError::Body(e) => Error::Body(e),
        CoreError::Other(e) => Error::Other(e),
    }
}

fn map_builder_error(err: crate::core::error::Error) -> Error {
    use crate::core::error::Error as CoreError;
    match err {
        CoreError::Builder(e) => Error::Builder(e),
        CoreError::InvalidRequest(e) => Error::InvalidRequest(e),
        CoreError::Timeout(e) => Error::Timeout(e),
        CoreError::Decode(e) => Error::Decode(e),
        CoreError::Body(e) => Error::Body(e),
        CoreError::Other(e) => Error::Other(e),
        CoreError::Connect(e) => Error::Connect(e),
        CoreError::Tls(e) => Error::Tls(e),
        CoreError::Proxy(e) => Error::Proxy(e),
        CoreError::Redirect(e) => Error::Redirect(TooManyRedirects::from_core(e)),
        CoreError::HttpStatus(e) => {
            let status = e.status();
            let method = e.method().clone();
            let uri = e.uri().clone();
            let resp = e.into_response();
            let response = Response::from_core(resp, tokio::runtime::Handle::current());
            Error::HttpStatus(HttpStatusError {
                status,
                method,
                uri,
                response,
            })
        }
    }
}

fn run_on<F>(handle: &tokio::runtime::Handle, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (tx, rx) = mpsc::sync_channel(1);
    handle.spawn(async move {
        let out = fut.await;
        let _ = tx.send(out);
    });
    rx.recv()
        .unwrap_or_else(|_| panic!("vidalia blocking runtime task failed or runtime stopped"))
}

struct BackgroundRuntime {
    handle: tokio::runtime::Handle,
    shutdown: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    stopped: AtomicBool,
}

impl BackgroundRuntime {
    fn new() -> std::result::Result<Arc<Self>, BuilderError> {
        let (ready_tx, ready_rx) = mpsc::sync_channel::<tokio::runtime::Handle>(1);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        std::thread::Builder::new()
            .name("vidalia-blocking".to_string())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(_) => return,
                };
                if ready_tx.send(runtime.handle().clone()).is_err() {
                    return;
                }
                runtime.block_on(async move {
                    let _ = shutdown_rx.await;
                });
            })
            .map_err(|e| {
                BuilderError::with_source("failed to spawn blocking runtime thread", e)
            })?;
        let handle = ready_rx.recv().map_err(|_| {
            BuilderError::new("failed to start blocking runtime thread")
        })?;
        Ok(Arc::new(Self {
            handle,
            shutdown: Mutex::new(Some(shutdown_tx)),
            stopped: AtomicBool::new(false),
        }))
    }

    fn run<F>(&self, fut: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        run_on(&self.handle, fut)
    }
}

impl Drop for BackgroundRuntime {
    fn drop(&mut self) {
        if let Some(tx) = self
            .shutdown
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tx.send(());
        }
        self.stopped.store(true, Ordering::SeqCst);
    }
}

struct ClientInner {
    config: Arc<BuilderConfig>,
    stack: Stack,
    handler: Arc<dyn Handler>,
    runtime: Arc<BackgroundRuntime>,
}

/// A blocking HTTP client with a Guzzle-style builder/request API.
#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

impl Client {
    /// Start building a blocking client.
    pub fn builder() -> Builder<SyncMode> {
        Builder::new()
    }

    /// Create a client with default configuration.
    pub fn new() -> Self {
        Self::builder()
            .build()
            .expect("failed to start vidalia blocking runtime")
    }

    /// Borrow the request default options.
    pub fn defaults() -> Options {
        Options::new()
    }

    /// Start a GET request.
    pub fn get(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::GET, uri)
    }

    /// Start a POST request.
    pub fn post(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::POST, uri)
    }

    /// Start a PUT request.
    pub fn put(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::PUT, uri)
    }

    /// Start a PATCH request.
    pub fn patch(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::PATCH, uri)
    }

    /// Start a DELETE request.
    pub fn delete(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::DELETE, uri)
    }

    /// Start a HEAD request.
    pub fn head(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::HEAD, uri)
    }

    /// Start an OPTIONS request.
    pub fn options(&self, uri: impl Into<String>) -> RequestBuilder {
        self.request(Method::OPTIONS, uri)
    }

    /// Start a request with an arbitrary method.
    pub fn request(&self, method: Method, uri: impl Into<String>) -> RequestBuilder {
        RequestBuilder {
            client: self.inner.clone(),
            spec: RequestSpec::new(method, uri, &self.inner.config),
        }
    }

    /// Derive a new client sharing the same runtime and transport with an
    /// additional middleware layer inserted after the default/configured
    /// layers.
    pub fn with_middleware<MW: Middleware>(&self, layer: MW) -> Client {
        self.derive(Arc::new(layer))
    }

    /// Derive a new client with a closure middleware.
    pub fn with_middleware_fn<F, Fut>(&self, f: F) -> Client
    where
        F: Fn(CoreRequest, Options, crate::core::stack::Next) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = crate::core::error::Result<CoreResponse>> + Send + 'static,
    {
        self.derive(Arc::new(crate::core::stack::middleware_fn(f)))
    }

    fn derive(&self, layer: Arc<dyn Middleware>) -> Client {
        let mut config = (*self.inner.config).clone();
        config.layers.push(layer);
        let stack = Builder::<SyncMode>::build_stack(&config, self.inner.handler.clone());
        Client {
            inner: Arc::new(ClientInner {
                config: Arc::new(config),
                stack,
                handler: self.inner.handler.clone(),
                runtime: self.inner.runtime.clone(),
            }),
        }
    }
}

impl Default for Client {
    fn default() -> Self {
        Self::new()
    }
}

impl Builder<SyncMode> {
    /// Build the blocking client and start its background runtime.
    pub fn build(self) -> std::result::Result<Client, BuilderError> {
        let handler = Self::build_handler(&self.config);
        let stack = Self::build_stack(&self.config, handler.clone());
        let runtime = BackgroundRuntime::new()?;
        Ok(Client {
            inner: Arc::new(ClientInner {
                config: Arc::new(self.config),
                stack,
                handler,
                runtime,
            }),
        })
    }
}

/// Blocking response facade. Reading methods take `&self` so they can be
/// called through `Error::response()`; bytes are buffered back for repeated
/// reads.
pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    extensions: Extensions,
    version: Version,
    body: Mutex<Body>,
    handle: tokio::runtime::Handle,
}

impl Response {
    fn from_core(response: CoreResponse, handle: tokio::runtime::Handle) -> Self {
        let (status, headers, body, extensions, version) = response.into_parts();
        Self {
            status,
            headers,
            extensions,
            version,
            body: Mutex::new(body),
            handle,
        }
    }

    /// The response status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The response headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The response extensions.
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Mutably borrow the response extensions.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// The response HTTP version.
    pub fn version(&self) -> Version {
        self.version
    }

    /// The response body (replaced by `Empty` while a read is in progress).
    pub fn body_mut(&mut self) -> &mut Body {
        self.body.get_mut().unwrap_or_else(|e| e.into_inner())
    }

    /// Consume the response and return its body.
    pub fn into_body(self) -> Body {
        self.body.into_inner().unwrap_or_else(|e| e.into_inner())
    }

    /// Read the whole response body into bytes. The bytes are kept in memory
    /// so repeated calls return the same data.
    pub fn bytes(&self) -> Result<Bytes> {
        let body = {
            let mut guard = self.body.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::replace(&mut *guard, Body::Empty)
        };
        let result = run_on(&self.handle, body.collect());
        match result {
            Ok(bytes) => {
                let mut guard = self.body.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Body::Bytes(bytes.clone());
                Ok(bytes)
            }
            Err(err) => {
                let mut guard = self.body.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Body::Empty;
                Err(map_core_error(err, &self.handle))
            }
        }
    }

    /// Read the whole body, collecting chunks into an in-memory buffer.
    pub fn buffer_body(&self) -> Result<Bytes> {
        self.bytes()
    }

    /// Read the body as UTF-8 text.
    pub fn text(&self) -> Result<String> {
        let bytes = self.bytes()?;
        String::from_utf8(bytes.to_vec()).map_err(|e| {
            Error::Decode(DecodeError::with_source(
                "response body is not valid UTF-8",
                e,
            ))
        })
    }

    /// Decode the body as JSON.
    #[cfg(feature = "json")]
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        let bytes = self.bytes()?;
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::Decode(DecodeError::with_source(
                "failed to decode JSON response body",
                e,
            ))
        })
    }

    /// Convert the body into a synchronous reader.
    pub fn into_reader(self) -> SyncBodyReader {
        let body = self.body.into_inner().unwrap_or_else(|e| e.into_inner());
        SyncBodyReader {
            handle: self.handle,
            stream: Some(body.into_stream()),
            current: Bytes::new(),
            done: false,
        }
    }

    /// Write the complete body into `writer`.
    pub fn copy_to<W: Write>(&self, writer: &mut W) -> Result<u64> {
        let bytes = self.bytes()?;
        writer.write_all(&bytes).map_err(|e| {
            Error::Body(BodyError::with_source(
                "failed to write response body",
                e,
            ))
        })?;
        Ok(bytes.len() as u64)
    }
}

impl std::fmt::Debug for Response {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .field("version", &self.version)
            .field("headers", &self.headers)
            .finish()
    }
}

/// Synchronous reader adaptor returned by [`Response::into_reader`].
pub struct SyncBodyReader {
    handle: tokio::runtime::Handle,
    stream: Option<crate::core::body::BoxStream<'static, crate::core::error::Result<Bytes>>>,
    current: Bytes,
    done: bool,
}

impl Read for SyncBodyReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if !self.current.is_empty() {
                let len = self.current.len().min(buf.len());
                buf[..len].copy_from_slice(&self.current[..len]);
                let _ = self.current.split_to(len);
                return Ok(len);
            }
            if self.done {
                return Ok(0);
            }
            let stream = match self.stream.take() {
                Some(stream) => stream,
                None => {
                    self.done = true;
                    return Ok(0);
                }
            };
            use futures_util::StreamExt;
            let (stream, next) = run_on(&self.handle, async move {
                let mut stream = stream;
                let next = stream.next().await;
                (stream, next)
            });
            self.stream = Some(stream);
            match next {
                Some(Ok(chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    self.current = chunk;
                }
                Some(Err(err)) => {
                    self.done = true;
                    return Err(std::io::Error::other(format!("{err}")));
                }
                None => {
                    self.done = true;
                    return Ok(0);
                }
            }
        }
    }
}

/// Blocking request builder.
pub struct RequestBuilder {
    client: Arc<ClientInner>,
    spec: RequestSpec,
}

impl RequestBuilder {
    /// Append a header (validated immediately, Guzzle style).
    pub fn header(
        mut self,
        name: impl AsRef<str>,
        value: impl AsRef<str>,
    ) -> Result<Self> {
        self.spec = self
            .spec
            .header(name, value)
            .map_err(map_builder_error)?;
        Ok(self)
    }

    /// Replace request headers.
    pub fn headers(mut self, headers: HeaderMap) -> Self {
        self.spec = self.spec.headers(headers);
        self
    }

    /// Append query parameters.
    pub fn query<Q: QueryPairs>(mut self, query: Q) -> Self {
        self.spec = self.spec.query(query);
        self
    }

    /// Encode query-pairs as `application/x-www-form-urlencoded` body.
    pub fn form<Q: QueryPairs>(mut self, form: Q) -> Self {
        self.spec = self.spec.form(form);
        self
    }

    /// Serialize `value` as JSON body.
    #[cfg(feature = "json")]
    pub fn json<T: serde::Serialize + ?Sized>(mut self, value: &T) -> Result<Self> {
        self.spec = self.spec.json(value).map_err(map_builder_error)?;
        Ok(self)
    }

    /// Set the request body.
    pub fn body(mut self, body: impl Into<Body>) -> Self {
        self.spec = self.spec.body(body);
        self
    }

    /// Set a multipart body (requires the `multipart` feature).
    #[cfg(feature = "multipart")]
    pub fn multipart(mut self, multipart: crate::multipart::Multipart) -> Self {
        let content_type = format!("multipart/form-data; boundary={}", multipart.boundary());
        let bytes = multipart.into_body();
        self.spec = self
            .spec
            .body(Body::from_bytes(bytes));
        self.spec.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_str(&content_type)
                .unwrap_or_else(|_| http::HeaderValue::from_static("multipart/form-data")),
        );
        self
    }

    /// Buffer a streaming request body before handing it to middleware.
    pub fn buffer_body(mut self) -> Self {
        self.spec = self.spec.buffer_body();
        self
    }

    /// Insert a typed request extension.
    pub fn extension<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.spec = self.spec.extension(value);
        self
    }

    /// Set an `Authorization: Bearer` header.
    pub fn bearer_auth(mut self, token: impl AsRef<str>) -> Self {
        self.spec = self.spec.bearer_auth(token);
        self
    }

    /// Set HTTP basic authentication.
    pub fn basic_auth(mut self, username: impl AsRef<str>, password: Option<&str>) -> Self {
        self.spec = self.spec.basic_auth(username, password);
        self
    }

    /// Per-request total timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.spec = self.spec.timeout(timeout);
        self
    }

    /// Per-request connection timeout.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.spec = self.spec.connect_timeout(timeout);
        self
    }

    /// Per-request HTTP version preference.
    pub fn http_version(mut self, version: HttpVersionPreference) -> Self {
        self.spec = self.spec.http_version(version);
        self
    }

    /// Per-request proxy override.
    pub fn proxy(mut self, proxy: ProxyConfig) -> Self {
        self.spec = self.spec.proxy(proxy);
        self
    }

    /// Per-request TLS verification toggle.
    pub fn verify_tls(mut self, verify: bool) -> Self {
        self.spec = self.spec.verify_tls(verify);
        self
    }

    /// Per-request retry policy.
    pub fn retry<P: Into<Option<RetryPolicy>>>(mut self, policy: P) -> Self {
        self.spec = self.spec.retry(policy);
        self
    }

    /// Disable retries for this request.
    pub fn no_retry(mut self) -> Self {
        self.spec = self.spec.no_retry();
        self
    }

    /// Per-request redirect policy.
    pub fn redirect(mut self, policy: RedirectPolicy) -> Self {
        self.spec = self.spec.redirect(policy);
        self
    }

    /// Enable/disable HTTP status errors for this request.
    pub fn http_errors(mut self, enabled: bool) -> Self {
        self.spec = self.spec.http_errors(enabled);
        self
    }

    /// Enable/disable decompression for this request.
    pub fn decompress(mut self, enabled: bool) -> Self {
        self.spec = self.spec.decompress(enabled);
        self
    }

    /// Per-request transfer stats callback.
    pub fn on_stats<F>(mut self, callback: F) -> Self
    where
        F: Fn(TransferStats) + Send + Sync + 'static,
    {
        self.spec = self.spec.on_stats(callback);
        self
    }

    /// Per-request progress callback.
    pub fn progress<F>(mut self, callback: F) -> Self
    where
        F: Fn(Progress) + Send + Sync + 'static,
    {
        self.spec = self.spec.progress(callback);
        self
    }

    /// Per-request sink for the response body.
    pub fn sink(mut self, sink: Sink) -> Self {
        self.spec = self.spec.sink(sink);
        self
    }

    /// Execute the request on the client's background runtime.
    pub fn send(self) -> Result<Response> {
        let handle = self.client.runtime.handle.clone();
        let config = self.client.config.clone();
        let stack = self.client.stack.clone();
        let spec = self.spec;
        let result = self.client.runtime.run(async move {
            let (req, opts) = spec.build(&config).await?;
            let sink = opts.sink.clone();
            let mut response = stack.execute(req, opts).await?;
            if let Some(sink) = sink {
                let body = std::mem::replace(response.body_mut(), Body::empty());
                sink.write_body(body).await?;
            }
            Ok(response)
        });
        match result {
            Ok(response) => Ok(Response::from_core(response, handle)),
            Err(err) => Err(map_core_error(err, &handle)),
        }
    }
}

impl std::fmt::Debug for RequestBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestBuilder")
            .field("method", &self.spec.method)
            .field("uri", &self.spec.uri)
            .finish()
    }
}

// Suppress warnings for imports used only in builder internals on some feature
// combinations.
#[allow(dead_code)]
fn _keep_imports(_: &Url, _: &str) {
    let _ = (
        #[cfg(feature = "cookies")]
        std::any::type_name::<Cookies>(),
        #[cfg(feature = "redirect")]
        std::any::type_name::<Redirect>(),
        #[cfg(feature = "retry")]
        std::any::type_name::<Retry>(),
        std::any::type_name::<HttpErrors>(),
        #[cfg(any(
            feature = "decompress",
            feature = "gzip",
            feature = "deflate",
            feature = "brotli",
            feature = "zstd"
        ))]
        std::any::type_name::<Decompress>(),
    );
}
