//! Client configuration, shared builder logic and middleware stack assembly.

use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;
use url::Url;

use crate::core::error::{BuilderError, Error, Result};
use crate::core::options::{
    HttpVersionPreference, Options, Progress, ProxyConfig, RedirectPolicy, RetryPolicy, Sink,
    TransferStats,
};
use crate::core::stack::{Handler, Middleware, Stack};

/// Marker type for blocking client builders.
#[derive(Clone, Copy, Debug, Default)]
#[cfg_attr(not(feature = "blocking"), allow(dead_code))]
pub struct SyncMode;

/// Marker type for async client builders.
#[derive(Clone, Copy, Debug, Default)]
pub struct AsyncMode;

/// Shared configuration for both sync and async client builders.
#[derive(Clone)]
pub(crate) struct BuilderConfig {
    pub(crate) base_uri: Option<Url>,
    pub(crate) default_headers: HeaderMap,
    pub(crate) default_options: Options,
    /// User-pushed middleware layers. Default layers are assembled around
    /// these in [`Builder::build_stack`], keeping `Decompress` innermost.
    pub(crate) layers: Vec<Arc<dyn Middleware>>,
    pub(crate) default_middleware: bool,
    pub(crate) handler: Option<Arc<dyn Handler>>,
    pub(crate) tls: crate::core::tls::TlsConfig,
}

impl BuilderConfig {
    fn new() -> Self {
        Self {
            base_uri: None,
            default_headers: HeaderMap::new(),
            default_options: Options::default(),
            layers: Vec::new(),
            default_middleware: true,
            handler: None,
            tls: crate::core::tls::TlsConfig::default(),
        }
    }

    fn push<M: Middleware>(mut self, mw: M) -> Self {
        self.layers.push(Arc::new(mw));
        self
    }

    fn push_fn<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(crate::core::request::Request, Options, crate::core::stack::Next) -> Fut
            + Send
            + Sync
            + 'static,
        Fut: std::future::Future<Output = Result<crate::core::response::Response>>
            + Send
            + 'static,
    {
        self.layers.push(Arc::new(crate::core::stack::middleware_fn(f)));
        self
    }

    fn without_default_middleware(mut self) -> Self {
        self.default_middleware = false;
        self
    }

    fn handler<H: Handler>(mut self, handler: H) -> Self {
        self.handler = Some(Arc::new(handler));
        self
    }
}

/// Client builder generic over its execution mode.
pub struct Builder<M> {
    pub(crate) config: BuilderConfig,
    _mode: std::marker::PhantomData<M>,
}

impl<M> Builder<M> {
    /// Create a builder with the default middleware stack.
    pub fn new() -> Self {
        Self {
            config: BuilderConfig::new(),
            _mode: std::marker::PhantomData,
        }
    }

    /// Set the base URI used to resolve relative request URIs.
    pub fn base_uri(mut self, uri: impl AsRef<str>) -> Result<Self> {
        let raw = uri.as_ref();
        let url = Url::parse(raw).map_err(|e| {
            Error::Builder(BuilderError::with_source(
                format!("invalid base URI {raw:?}: {e}"),
                e,
            ))
        })?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Error::Builder(BuilderError::new(format!(
                "unsupported base URI scheme {:?}; expected http or https",
                url.scheme()
            ))));
        }
        if url.host_str().is_none() {
            return Err(Error::Builder(BuilderError::new(
                "base URI must include a host",
            )));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(Error::Builder(BuilderError::new(
                "base URI must not contain userinfo; pass credentials via the request URL or auth builder",
            )));
        }
        self.config.base_uri = Some(url);
        Ok(self)
    }

    /// Add a default header sent with every request unless overridden.
    pub fn default_header<N, V>(mut self, name: N, value: V) -> Result<Self>
    where
        N: TryInto<http::HeaderName>,
        N::Error: std::fmt::Display,
        V: TryInto<http::HeaderValue>,
        V::Error: std::fmt::Display,
    {
        let name = name.try_into().map_err(|e| {
            Error::Builder(BuilderError::new(format!("invalid header name: {e}")))
        })?;
        let value = value.try_into().map_err(|e| {
            Error::Builder(BuilderError::new(format!("invalid header value: {e}")))
        })?;
        self.config.default_headers.insert(name, value);
        Ok(self)
    }

    /// Replace default headers from a `HeaderMap`.
    pub fn default_headers(mut self, headers: HeaderMap) -> Self {
        self.config.default_headers = headers;
        self
    }

    /// Per-attempt total timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.default_options.timeout = Some(timeout);
        self
    }

    /// Connection establishment timeout.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.config.default_options.connect_timeout = Some(timeout);
        self
    }

    /// Preferred HTTP version.
    pub fn http_version(mut self, version: HttpVersionPreference) -> Self {
        self.config.default_options.http_version = version;
        self
    }

    /// Default proxy configuration.
    pub fn proxy(mut self, proxy: ProxyConfig) -> Self {
        self.config.default_options.proxy = Some(proxy);
        self
    }

    /// Enable or disable TLS certificate verification.
    pub fn verify_tls(mut self, verify: bool) -> Self {
        self.config.default_options.verify_tls = verify;
        self
    }

    /// Default retry policy.
    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.config.default_options.retry = Some(policy);
        self
    }

    /// Disable retries by default.
    pub fn no_retry(mut self) -> Self {
        self.config.default_options.retry = None;
        self
    }

    /// Default redirect policy.
    pub fn redirect(mut self, policy: RedirectPolicy) -> Self {
        self.config.default_options.redirect = policy;
        self
    }

    /// Turn 4xx/5xx responses into errors.
    pub fn http_errors(mut self, enabled: bool) -> Self {
        self.config.default_options.http_errors = enabled;
        self
    }

    /// Enable or disable transparent response decompression.
    pub fn decompress(mut self, enabled: bool) -> Self {
        self.config.default_options.decompress = enabled;
        self
    }

    /// Shared cookie store.
    #[cfg(feature = "cookies")]
    pub fn cookie_store(mut self, store: Arc<dyn crate::middleware::CookieStore>) -> Self {
        self.config.default_options.cookie_store = Some(store);
        self
    }

    /// Transfer statistics callback.
    pub fn on_stats<F>(mut self, callback: F) -> Self
    where
        F: Fn(TransferStats) + Send + Sync + 'static,
    {
        self.config.default_options.on_stats = Some(Arc::new(callback));
        self
    }

    /// Progress callback.
    pub fn progress<F>(mut self, callback: F) -> Self
    where
        F: Fn(Progress) + Send + Sync + 'static,
    {
        self.config.default_options.progress = Some(Arc::new(callback));
        self
    }

    /// Default response body sink.
    pub fn sink(mut self, sink: Sink) -> Self {
        self.config.default_options.sink = Some(sink);
        self
    }

    /// Push a user middleware layer. Layers run in push order.
    pub fn push<M2: Middleware>(mut self, mw: M2) -> Self {
        self.config = self.config.push(mw);
        self
    }

    /// Push a closure middleware layer.
    pub fn push_fn<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(
                crate::core::request::Request,
                Options,
                crate::core::stack::Next,
            ) -> Fut
            + Send
            + Sync
            + 'static,
        Fut: std::future::Future<Output = Result<crate::core::response::Response>>
            + Send
            + 'static,
    {
        self.config = self.config.push_fn(f);
        self
    }

    /// Replace the client-level TLS configuration (CA roots, client
    /// identity, backend selection).
    pub fn tls_config(mut self, tls: crate::core::tls::TlsConfig) -> Self {
        self.config.tls = tls;
        self
    }

    /// Explicitly choose the TLS backend (useful when both `rustls-tls` and
    /// `native-tls` features are enabled).
    pub fn tls_backend(mut self, backend: crate::core::tls::TlsBackend) -> Self {
        self.config.tls.backend = backend;
        self
    }

    /// Add a DER-encoded CA root certificate for TLS verification.
    pub fn tls_ca_cert_der(mut self, der: impl Into<Vec<u8>>) -> Self {
        self.config.tls.ca_certs_der.push(der.into());
        self
    }

    /// Configure a DER-encoded client certificate and PKCS#8 private key.
    pub fn tls_client_identity_pkcs8(
        mut self,
        cert_der: impl Into<Vec<u8>>,
        key_pkcs8_der: impl Into<Vec<u8>>,
    ) -> Self {
        self.config.tls.client_identity = Some(crate::core::tls::ClientIdentityDer {
            cert_der: cert_der.into(),
            key_pkcs8_der: key_pkcs8_der.into(),
        });
        self
    }

    /// Disable all built-in middleware layers (custom layers may be pushed).
    pub fn without_default_middleware(mut self) -> Self {
        self.config = self.config.without_default_middleware();
        self
    }

    /// Replace the innermost transport handler.
    pub fn handler<H: Handler>(mut self, handler: H) -> Self {
        self.config = self.config.handler(handler);
        self
    }
}

impl<M> Default for Builder<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M> Builder<M> {
    /// Resolve the transport handler (explicit, `hyper`, or mock).
    ///
    /// Returns a [`BuilderError`] when no transport feature is available or
    /// the selected TLS configuration cannot be served by the compiled
    /// features.
    pub(crate) fn build_handler(
        config: &BuilderConfig,
    ) -> std::result::Result<Arc<dyn Handler>, BuilderError> {
        if let Some(handler) = &config.handler {
            return Ok(handler.clone());
        }
        #[cfg(feature = "hyper")]
        {
            crate::transport::HyperHandler::try_new(&config.tls)
                .map(|handler| Arc::new(handler) as Arc<dyn Handler>)
        }
        #[cfg(all(not(feature = "hyper"), feature = "mock"))]
        {
            config.tls.resolve_backend()?;
            return Ok(Arc::new(crate::transport::MockHandler::ok("")));
        }
        #[cfg(not(any(feature = "hyper", feature = "mock")))]
        {
            let _ = config;
            Err(BuilderError::new(
                "no transport handler is available; enable feature `hyper` or `mock`, or configure `.handler(...)`",
            ))
        }
    }

    /// Assemble the middleware stack around `handler`.
    ///
    /// Default outer-to-inner order:
    /// `http_errors -> retry -> redirect -> cookies -> user layers -> decompress -> handler`.
    pub(crate) fn build_stack(config: &BuilderConfig, handler: Arc<dyn Handler>) -> Stack {
        let mut layers: Vec<Arc<dyn Middleware>> = Vec::new();
        if config.default_middleware {
            layers.push(Arc::new(crate::middleware::HttpErrors::new()));
            #[cfg(feature = "retry")]
            layers.push(Arc::new(crate::middleware::Retry::new()));
            #[cfg(feature = "redirect")]
            layers.push(Arc::new(crate::middleware::Redirect::new()));
            #[cfg(feature = "cookies")]
            layers.push(Arc::new(crate::middleware::Cookies::new()));
        }
        layers.extend(config.layers.iter().cloned());
        if config.default_middleware {
            #[cfg(any(
                feature = "decompress",
                feature = "gzip",
                feature = "deflate",
                feature = "brotli",
                feature = "zstd"
            ))]
            layers.push(Arc::new(crate::middleware::Decompress::new()));
        }
        Stack::new(layers, handler)
    }
}

#[cfg(feature = "blocking")]
#[allow(dead_code)]
pub type ClientBuilder = Builder<SyncMode>;

/// Builder type for the async facade.
pub type AsyncClientBuilder = Builder<AsyncMode>;
