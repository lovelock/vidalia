//! Blocking facade (enabled by the default `blocking` feature).
//!
//! Each [`Client`] owns a private background thread running a single-threaded
//! Tokio runtime that drives transport I/O and timers. The calling thread polls
//! request preparation, the middleware stack and response-body collection
//! directly while entering the runtime handle, so a blocking client is safe to
//! use from inside another Tokio runtime without per-request channel roundtrips.

use std::error::Error as StdError;
use std::future::Future;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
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
    unwrap_shared_source, BodyError, BoxError, BuilderError, ConnectError, DecodeError,
    InvalidRequest, ProxyError, RedirectErrorReason, SharedSource, TimeoutError, TlsError,
    TooManyRedirects as CoreTooManyRedirects,
};
use crate::core::options::{
    HttpVersionPreference, Options, Progress, ProxyConfig, RedirectPolicy, RetryPolicy, Sink,
    TransferStats,
};
use crate::core::request::Request as CoreRequest;
use crate::core::response::Response as CoreResponse;
use crate::core::stack::{Handler, Middleware, Stack};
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
use crate::middleware::HttpErrors;
#[cfg(feature = "redirect")]
use crate::middleware::Redirect;
#[cfg(feature = "retry")]
use crate::middleware::Retry;
use crate::util::QueryPairs;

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
    /// Returns true if this error (or any error in its source chain) is a
    /// timeout.
    pub fn is_timeout(&self) -> bool {
        matches!(self, Error::Timeout(_)) || self.is::<TimeoutError>()
    }

    /// Returns true if this error (or any error in its source chain) is a
    /// connection failure.
    pub fn is_connect(&self) -> bool {
        matches!(self, Error::Connect(_)) || self.is::<ConnectError>()
    }

    /// Returns true if this error or any error in its source chain is `E`.
    pub fn is<E: StdError + 'static>(&self) -> bool {
        self.downcast_ref::<E>().is_some()
    }

    /// Downcast this error or any error in its source chain to `E`.
    pub fn downcast_ref<E: StdError + 'static>(&self) -> Option<&E> {
        let mut current: Option<&(dyn StdError + 'static)> = Some(self);
        while let Some(err) = current {
            if let Some(found) = err.downcast_ref::<E>() {
                return Some(found);
            }
            if let Some(shared) = err.downcast_ref::<SharedSource>() {
                if let Some(found) = shared.downcast_ref::<E>() {
                    return Some(found);
                }
            }
            current = err.source();
        }
        None
    }

    /// Convenience alias for [`Error::downcast_ref`].
    pub fn source_as<E: StdError + 'static>(&self) -> Option<&E> {
        self.downcast_ref::<E>()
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
            Error::Other(e) => Some(unwrap_shared_source(e.as_ref())),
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

#[derive(Clone)]
struct CachedFailure {
    kind: CachedFailureKind,
    message: String,
    source: Option<SharedSource>,
}

#[derive(Clone, Copy)]
enum CachedFailureKind {
    Builder,
    InvalidRequest,
    Connect,
    Timeout {
        phase: crate::core::error::TimeoutPhase,
        duration: Option<Duration>,
    },
    Tls,
    Proxy,
    Decode,
    Body,
    Other,
}

impl CachedFailure {
    fn build(kind: CachedFailureKind, message: String, source: Option<SharedSource>) -> Self {
        Self {
            kind,
            message,
            source,
        }
    }

    fn from_blocking_owned(err: Error) -> Self {
        match err {
            Error::Builder(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::Builder, message, source)
            }
            Error::InvalidRequest(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::InvalidRequest, message, source)
            }
            Error::Connect(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::Connect, message, source)
            }
            Error::Timeout(t) => {
                let message = t.to_string();
                let kind = CachedFailureKind::Timeout {
                    phase: t.phase(),
                    duration: t.duration(),
                };
                let source = t.into_source().map(SharedSource::new);
                Self::build(kind, message, source)
            }
            Error::Tls(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::Tls, message, source)
            }
            Error::Proxy(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::Proxy, message, source)
            }
            Error::Redirect(e) => {
                let message = e.to_string();
                Self::build(CachedFailureKind::Body, message, None)
            }
            Error::HttpStatus(e) => {
                let message = e.to_string();
                Self::build(CachedFailureKind::Body, message, None)
            }
            Error::Decode(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::Decode, message, source)
            }
            Error::Body(e) => {
                let message = e.to_string();
                let source = e.into_source().map(SharedSource::new);
                Self::build(CachedFailureKind::Body, message, source)
            }
            Error::Other(e) => {
                let message = e.to_string();
                Self::build(
                    CachedFailureKind::Other,
                    message,
                    Some(SharedSource::new(e)),
                )
            }
        }
    }

    fn replay_source(&self) -> Option<BoxError> {
        self.source
            .as_ref()
            .map(|source| Box::new(source.clone()) as BoxError)
    }

    fn to_blocking(&self) -> Error {
        let msg = self.message.clone();
        let source = self.replay_source();
        match self.kind {
            CachedFailureKind::Builder => Error::Builder(match source {
                Some(source) => BuilderError::with_source(msg, source),
                None => BuilderError::new(msg),
            }),
            CachedFailureKind::InvalidRequest => Error::InvalidRequest(match source {
                Some(source) => InvalidRequest::with_source(msg, source),
                None => InvalidRequest::new(msg),
            }),
            CachedFailureKind::Connect => Error::Connect(match source {
                Some(source) => ConnectError::with_source(msg, source),
                None => ConnectError::new(msg),
            }),
            CachedFailureKind::Timeout { phase, duration } => Error::Timeout(match source {
                Some(source) => TimeoutError::with_source(phase, duration, source),
                None => TimeoutError::new(phase, duration),
            }),
            CachedFailureKind::Tls => Error::Tls(match source {
                Some(source) => TlsError::with_source(msg, source),
                None => TlsError::new(msg),
            }),
            CachedFailureKind::Proxy => Error::Proxy(match source {
                Some(source) => ProxyError::with_source(msg, source),
                None => ProxyError::new(msg),
            }),
            CachedFailureKind::Decode => Error::Decode(match source {
                Some(source) => DecodeError::with_source(msg, source),
                None => DecodeError::new(msg),
            }),
            CachedFailureKind::Body => Error::Body(match source {
                Some(source) => BodyError::with_source(msg, source),
                None => BodyError::new(msg),
            }),
            CachedFailureKind::Other => match &self.source {
                Some(source) => Error::Other(Box::new(source.clone())),
                None => Error::Other(Box::new(BodyError::new(msg))),
            },
        }
    }

    fn to_core_error(&self) -> crate::core::error::Error {
        use crate::core::error::Error as CoreError;
        let msg = self.message.clone();
        let source = self.replay_source();
        match self.kind {
            CachedFailureKind::Builder => CoreError::Builder(match source {
                Some(source) => BuilderError::with_source(msg, source),
                None => BuilderError::new(msg),
            }),
            CachedFailureKind::InvalidRequest => CoreError::InvalidRequest(match source {
                Some(source) => InvalidRequest::with_source(msg, source),
                None => InvalidRequest::new(msg),
            }),
            CachedFailureKind::Connect => CoreError::Connect(match source {
                Some(source) => ConnectError::with_source(msg, source),
                None => ConnectError::new(msg),
            }),
            CachedFailureKind::Timeout { phase, duration } => CoreError::Timeout(match source {
                Some(source) => TimeoutError::with_source(phase, duration, source),
                None => TimeoutError::new(phase, duration),
            }),
            CachedFailureKind::Tls => CoreError::Tls(match source {
                Some(source) => TlsError::with_source(msg, source),
                None => TlsError::new(msg),
            }),
            CachedFailureKind::Proxy => CoreError::Proxy(match source {
                Some(source) => ProxyError::with_source(msg, source),
                None => ProxyError::new(msg),
            }),
            CachedFailureKind::Decode => CoreError::Decode(match source {
                Some(source) => DecodeError::with_source(msg, source),
                None => DecodeError::new(msg),
            }),
            CachedFailureKind::Body => CoreError::Body(match source {
                Some(source) => BodyError::with_source(msg, source),
                None => BodyError::new(msg),
            }),
            CachedFailureKind::Other => match &self.source {
                Some(source) => CoreError::Other(Box::new(source.clone())),
                None => CoreError::Other(Box::new(BodyError::new(msg))),
            },
        }
    }
}

fn error_body(failure: &CachedFailure) -> Body {
    let error = failure.to_core_error();
    Body::from_stream(futures_util::stream::once(async move { Err(error) }))
}

struct ResponseBodyState {
    body: Body,
    cached_ok: Option<Bytes>,
    cached_err: Option<CachedFailure>,
}

fn take_state_body(state: &mut ResponseBodyState) -> Body {
    if let Some(failure) = &state.cached_err {
        if state.body.is_empty() {
            return error_body(failure);
        }
    }
    std::mem::replace(&mut state.body, Body::Empty)
}

fn map_core_error(err: crate::core::error::Error, runtime: &Arc<BackgroundRuntime>) -> Error {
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
            let response = Response::from_core(e.into_response(), runtime.clone());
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

fn map_builder_error(err: crate::core::error::Error, runtime: &Arc<BackgroundRuntime>) -> Error {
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
            let response = Response::from_core(resp, runtime.clone());
            Error::HttpStatus(HttpStatusError {
                status,
                method,
                uri,
                response,
            })
        }
    }
}

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    static CALLER_WAKER: Waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
}

/// Poll a future directly on the calling thread while keeping the blocking
/// client's private runtime registered as the active Tokio context. This
/// mirrors reqwest's blocking execution model: request futures are driven on
/// the caller thread (bounded by the caller's concurrency), while the private
/// runtime thread only drives I/O, timers and transport tasks. Timers and
/// runtime-aware streams inside the pipeline still work because the runtime
/// handle is entered for the duration of the poll.
fn wait_on_caller<F: Future>(handle: &tokio::runtime::Handle, fut: F) -> F::Output {
    let _entered = handle.enter();
    let waker = CALLER_WAKER.with(Waker::clone);
    let mut cx = Context::from_waker(&waker);
    let mut fut = std::pin::pin!(fut);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}

/// Private I/O driver runtime used by the blocking client.
///
/// Request futures and body collection are polled on the caller thread via
/// [`wait_on_caller`]; this runtime only drives the I/O and timer tasks the
/// transport spawned.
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
            .map_err(|e| BuilderError::with_source("failed to spawn blocking runtime thread", e))?;
        let handle = ready_rx
            .recv()
            .map_err(|_| BuilderError::new("failed to start blocking runtime thread"))?;
        Ok(Arc::new(Self {
            handle,
            shutdown: Mutex::new(Some(shutdown_tx)),
            stopped: AtomicBool::new(false),
        }))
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
        let handler = Self::build_handler(&self.config)?;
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
    body: Arc<Mutex<ResponseBodyState>>,
    runtime: Arc<BackgroundRuntime>,
}

impl Response {
    fn from_core(response: CoreResponse, runtime: Arc<BackgroundRuntime>) -> Self {
        let (status, headers, body, extensions, version) = response.into_parts();
        Self {
            status,
            headers,
            extensions,
            version,
            body: Arc::new(Mutex::new(ResponseBodyState {
                body,
                cached_ok: None,
                cached_err: None,
            })),
            runtime,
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
        &mut Arc::get_mut(&mut self.body)
            .expect("response body state has unique owner")
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .body
    }

    /// Consume the response and return its body.
    pub fn into_body(self) -> Body {
        match Arc::try_unwrap(self.body) {
            Ok(mutex) => {
                let mut state = mutex.into_inner().unwrap_or_else(|e| e.into_inner());
                take_state_body(&mut state)
            }
            Err(arc) => {
                let mut guard = arc.lock().unwrap_or_else(|e| e.into_inner());
                take_state_body(&mut guard)
            }
        }
    }

    /// Read the whole response body into bytes. Successful bytes and failures
    /// are cached and serialized so repeated/concurrent calls return the same
    /// result; a failed read never turns into an empty success.
    pub fn bytes(&self) -> Result<Bytes> {
        let mut guard = self.body.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(bytes) = &guard.cached_ok {
            return Ok(bytes.clone());
        }
        if let Some(failure) = &guard.cached_err {
            return Err(failure.to_blocking());
        }
        let body = std::mem::replace(&mut guard.body, Body::empty());
        let result = wait_on_caller(&self.runtime.handle, body.collect());
        match result {
            Ok(bytes) => {
                guard.cached_ok = Some(bytes.clone());
                guard.body = Body::Bytes(bytes.clone());
                Ok(bytes)
            }
            Err(err) => {
                let blocking = map_core_error(err, &self.runtime);
                let failure = CachedFailure::from_blocking_owned(blocking);
                let first = failure.to_blocking();
                guard.body = error_body(&failure);
                guard.cached_err = Some(failure);
                Err(first)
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

    /// Convert the body into a synchronous reader. The reader keeps its own
    /// reference to the background runtime so it remains usable after the
    /// client is dropped.
    pub fn into_reader(self) -> SyncBodyReader {
        let body = match Arc::try_unwrap(self.body) {
            Ok(mutex) => {
                let mut state = mutex.into_inner().unwrap_or_else(|e| e.into_inner());
                take_state_body(&mut state)
            }
            Err(arc) => {
                let mut guard = arc.lock().unwrap_or_else(|e| e.into_inner());
                take_state_body(&mut guard)
            }
        };
        SyncBodyReader {
            runtime: self.runtime,
            stream: Some(body.into_stream()),
            current: Bytes::new(),
            done: false,
        }
    }

    /// Write the complete body into `writer`.
    pub fn copy_to<W: Write>(&self, writer: &mut W) -> Result<u64> {
        let bytes = self.bytes()?;
        writer
            .write_all(&bytes)
            .map_err(|e| Error::Body(BodyError::with_source("failed to write response body", e)))?;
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

/// Convert a pipeline error into an `io::Error` while preserving both the
/// error kind and the original error as the source node. This keeps the
/// standard `std::error::Error::source()` chain (and its downcasts) intact for
/// callers of [`SyncBodyReader::read`].
fn io_error_from_core(err: crate::core::error::Error) -> std::io::Error {
    use crate::core::error::Error as CoreError;
    let kind = if err.is_timeout() {
        std::io::ErrorKind::TimedOut
    } else if err.is_connect() {
        std::io::ErrorKind::ConnectionAborted
    } else {
        std::io::ErrorKind::Other
    };
    let source: BoxError = match err {
        CoreError::Builder(e) => Box::new(e),
        CoreError::InvalidRequest(e) => Box::new(e),
        CoreError::Connect(e) => Box::new(e),
        CoreError::Timeout(e) => Box::new(e),
        CoreError::Tls(e) => Box::new(e),
        CoreError::Proxy(e) => Box::new(e),
        CoreError::Redirect(e) => Box::new(e),
        CoreError::HttpStatus(e) => Box::new(BodyError::new(e.to_string())),
        CoreError::Decode(e) => Box::new(e),
        CoreError::Body(e) => Box::new(e),
        CoreError::Other(e) => e,
    };
    std::io::Error::new(kind, IoErrorSource(source))
}

/// `std::io::Error::source()` skips the custom payload itself and returns that
/// payload's own source. Wrapping the payload keeps the original pipeline error
/// as the first source node, so standard source-chain downcasts reach it.
struct IoErrorSource(BoxError);

impl std::fmt::Debug for IoErrorSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for IoErrorSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl StdError for IoErrorSource {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(unwrap_shared_source(self.0.as_ref()))
    }
}

/// Synchronous reader adaptor returned by [`Response::into_reader`].
pub struct SyncBodyReader {
    runtime: Arc<BackgroundRuntime>,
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
            let (stream, next) = wait_on_caller(&self.runtime.handle, async {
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
                    return Err(io_error_from_core(err));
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
    pub fn header(mut self, name: impl AsRef<str>, value: impl AsRef<str>) -> Result<Self> {
        self.spec = self
            .spec
            .header(name, value)
            .map_err(|e| map_builder_error(e, &self.client.runtime))?;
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
        self.spec = self
            .spec
            .json(value)
            .map_err(|e| map_builder_error(e, &self.client.runtime))?;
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
        self.spec = self.spec.body(Body::from_bytes(bytes));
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

    /// Execute the request, polling the middleware stack on the calling thread
    /// while the private runtime drives I/O and timers.
    pub fn send(self) -> Result<Response> {
        let runtime = self.client.runtime.clone();
        let config = self.client.config.clone();
        let stack = self.client.stack.clone();
        let spec = self.spec;
        let (req, opts) = wait_on_caller(&runtime.handle, spec.build(&config))
            .map_err(|err| map_core_error(err, &runtime))?;
        let result = wait_on_caller(&runtime.handle, async move {
            let sink = opts.sink.clone();
            let mut response = stack.execute(req, opts).await?;
            if let Some(sink) = sink {
                let body = std::mem::replace(response.body_mut(), Body::empty());
                sink.write_body(body).await?;
            }
            Ok(response)
        });
        match result {
            Ok(response) => Ok(Response::from_core(response, runtime)),
            Err(err) => Err(map_core_error(err, &runtime)),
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

#[cfg(test)]
mod round7_unit_tests {
    use super::*;
    use std::error::Error as StdError;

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

    fn assert_io_source(err: &Error, expected_message: &str) {
        assert_eq!(err.to_string(), expected_message);
        assert!(err.is::<std::io::Error>());
        let io = err
            .downcast_ref::<std::io::Error>()
            .expect("original io::Error must remain downcastable");
        assert_eq!(io.kind(), std::io::ErrorKind::ConnectionReset);
        assert_eq!(io.to_string(), "r7-cached-io-source");
        assert_eq!(
            chain_texts(err),
            vec![
                expected_message.to_string(),
                "r7-cached-io-source".to_string()
            ]
        );
    }

    #[test]
    fn r7_cached_connect_failure_preserves_shared_io_source_without_duplicates() {
        let message = "HTTP/2 connection failed before server preface: r7-cached-io-source";
        let err = Error::Connect(ConnectError::with_source(
            message,
            SharedSource::new(Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "r7-cached-io-source",
            ))),
        ));
        assert_io_source(&err, message);

        let cached = CachedFailure::from_blocking_owned(err);
        let first = cached.to_blocking();
        assert_io_source(&first, message);
        let repeated = cached.to_blocking();
        assert_io_source(&repeated, message);

        let core = cached.to_core_error();
        assert!(core.is::<std::io::Error>());
        let io = core
            .downcast_ref::<std::io::Error>()
            .expect("core error must expose the shared io source");
        assert_eq!(io.kind(), std::io::ErrorKind::ConnectionReset);
        assert_eq!(core.to_string(), message);
        assert_eq!(
            chain_texts(&core),
            vec![message.to_string(), "r7-cached-io-source".to_string()]
        );
    }
}
