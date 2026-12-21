//! Native async facade built on the same middleware stack as the blocking
//! client.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use http::{HeaderMap, Method};

use crate::client::config::{AsyncMode, Builder, BuilderConfig};
use crate::client::request_builder::RequestSpec;
use crate::core::body::Body;
use crate::core::error::{BuilderError, Result};
use crate::core::options::{
    HttpVersionPreference, Options, Progress, ProxyConfig, RedirectPolicy, RetryPolicy, Sink,
    TransferStats,
};
use crate::core::request::Request as CoreRequest;
use crate::core::response::Response;
use crate::core::stack::{Handler, Middleware, Next, Stack};
use crate::util::QueryPairs;

/// Builder for [`AsyncClient`].
pub type AsyncClientBuilder = Builder<AsyncMode>;

struct AsyncInner {
    config: Arc<BuilderConfig>,
    stack: Stack,
    handler: Arc<dyn Handler>,
}

/// An asynchronous HTTP client with a middleware-first onion pipeline.
#[derive(Clone)]
pub struct AsyncClient {
    inner: Arc<AsyncInner>,
}

impl AsyncClient {
    /// Start building an async client.
    pub fn builder() -> AsyncClientBuilder {
        Builder::new()
    }

    /// Create a client with default configuration.
    pub fn new() -> Self {
        Self::builder()
            .build()
            .expect("failed to build vidalia async client")
    }

    /// Start a GET request.
    pub fn get(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::GET, uri)
    }

    /// Start a POST request.
    pub fn post(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::POST, uri)
    }

    /// Start a PUT request.
    pub fn put(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::PUT, uri)
    }

    /// Start a PATCH request.
    pub fn patch(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::PATCH, uri)
    }

    /// Start a DELETE request.
    pub fn delete(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::DELETE, uri)
    }

    /// Start a HEAD request.
    pub fn head(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::HEAD, uri)
    }

    /// Start an OPTIONS request.
    pub fn options(&self, uri: impl Into<String>) -> AsyncRequestBuilder {
        self.request(Method::OPTIONS, uri)
    }

    /// Start a request with an arbitrary method.
    pub fn request(&self, method: Method, uri: impl Into<String>) -> AsyncRequestBuilder {
        AsyncRequestBuilder {
            client: self.inner.clone(),
            spec: RequestSpec::new(method, uri, &self.inner.config),
        }
    }

    /// Derive a client sharing the same transport with an additional
    /// middleware layer appended after existing layers.
    pub fn with_middleware<MW: Middleware>(&self, layer: MW) -> AsyncClient {
        self.derive(Arc::new(layer))
    }

    /// Derive a client with a closure middleware layer.
    pub fn with_middleware_fn<F, Fut>(&self, f: F) -> AsyncClient
    where
        F: Fn(CoreRequest, Options, Next) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Response>> + Send + 'static,
    {
        self.derive(Arc::new(crate::core::stack::middleware_fn(f)))
    }

    fn derive(&self, layer: Arc<dyn Middleware>) -> AsyncClient {
        let mut config = (*self.inner.config).clone();
        config.layers.push(layer);
        let stack = Builder::<AsyncMode>::build_stack(&config, self.inner.handler.clone());
        AsyncClient {
            inner: Arc::new(AsyncInner {
                config: Arc::new(config),
                stack,
                handler: self.inner.handler.clone(),
            }),
        }
    }
}

impl Default for AsyncClient {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for AsyncClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncClient").finish_non_exhaustive()
    }
}

impl Builder<AsyncMode> {
    /// Build the async client.
    pub fn build(self) -> std::result::Result<AsyncClient, BuilderError> {
        let handler = Self::build_handler(&self.config)?;
        let stack = Self::build_stack(&self.config, handler.clone());
        Ok(AsyncClient {
            inner: Arc::new(AsyncInner {
                config: Arc::new(self.config),
                stack,
                handler,
            }),
        })
    }
}

/// Per-request builder for [`AsyncClient`].
pub struct AsyncRequestBuilder {
    client: Arc<AsyncInner>,
    spec: RequestSpec,
}

impl AsyncRequestBuilder {
    /// Append a header (validated immediately).
    pub fn header(
        mut self,
        name: impl AsRef<str>,
        value: impl AsRef<str>,
    ) -> Result<Self> {
        self.spec = self.spec.header(name, value)?;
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

    /// Encode query-pairs as an `application/x-www-form-urlencoded` body.
    pub fn form<Q: QueryPairs>(mut self, form: Q) -> Self {
        self.spec = self.spec.form(form);
        self
    }

    /// Serialize `value` as a JSON body.
    #[cfg(feature = "json")]
    pub fn json<T: serde::Serialize + ?Sized>(mut self, value: &T) -> Result<Self> {
        self.spec = self.spec.json(value)?;
        Ok(self)
    }

    /// Set the request body.
    pub fn body(mut self, body: impl Into<Body>) -> Self {
        self.spec = self.spec.body(body);
        self
    }

    /// Set a multipart body.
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

    /// Buffer a streaming body before handing it to middleware.
    pub fn buffer_body(mut self) -> Self {
        self.spec = self.spec.buffer_body();
        self
    }

    /// Insert a typed request extension.
    pub fn extension<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.spec = self.spec.extension(value);
        self
    }

    /// Set `Authorization: Bearer <token>`.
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

    /// Per-request response body sink.
    pub fn sink(mut self, sink: Sink) -> Self {
        self.spec = self.spec.sink(sink);
        self
    }

    /// Execute the request through the middleware stack.
    pub async fn send(self) -> Result<Response> {
        let AsyncRequestBuilder { client, spec } = self;
        let (req, opts) = spec.build(&client.config).await?;
        let sink = opts.sink.clone();
        let mut resp = client.stack.execute(req, opts).await?;
        if let Some(sink) = sink {
            let body = std::mem::replace(resp.body_mut(), Body::empty());
            sink.write_body(body).await?;
        }
        Ok(resp)
    }
}

impl std::fmt::Debug for AsyncRequestBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncRequestBuilder")
            .field("method", &self.spec.method)
            .field("uri", &self.spec.uri)
            .finish()
    }
}
