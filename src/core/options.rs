//! Per-request options and supporting configuration types.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use http::header::{HeaderMap, HeaderValue, ACCEPT_ENCODING, RETRY_AFTER};
use http::{Method, StatusCode, Uri, Version};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use url::Url;

use crate::core::body::Body;
use crate::core::error::{BodyError, BoxError, BuilderError, Error, Result};

#[cfg(feature = "cookies")]
use crate::middleware::cookies::CookieStore;

/// Preferred HTTP version for a request / connection pool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum HttpVersionPreference {
    /// Automatically negotiate (HTTP/1.1 or HTTP/2 via ALPN).
    #[default]
    Auto,
    /// Use HTTP/1.1 only.
    Http1Only,
    /// Require HTTP/2 (ALPN for HTTPS, prior knowledge for cleartext).
    Http2Only,
    /// Send HTTP/2 prior knowledge directly, including cleartext.
    Http2PriorKnowledge,
}

impl HttpVersionPreference {
    /// The request version explicitly set for this preference, if any.
    pub(crate) fn request_version(self) -> Version {
        match self {
            HttpVersionPreference::Auto | HttpVersionPreference::Http1Only => Version::HTTP_11,
            HttpVersionPreference::Http2Only | HttpVersionPreference::Http2PriorKnowledge => {
                Version::HTTP_2
            }
        }
    }

    #[cfg_attr(not(feature = "http2"), allow(dead_code))]
    pub(crate) fn is_http2_only(self) -> bool {
        matches!(
            self,
            HttpVersionPreference::Http2Only | HttpVersionPreference::Http2PriorKnowledge
        )
    }

    #[cfg_attr(not(feature = "http2"), allow(dead_code))]
    pub(crate) fn allows_http2(self) -> bool {
        !matches!(self, HttpVersionPreference::Http1Only)
    }
}

/// Proxy configuration.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ProxyConfig {
    url: Url,
}

impl ProxyConfig {
    /// Parse an HTTP proxy URL.
    pub fn new(proxy_url: impl AsRef<str>) -> std::result::Result<Self, BuilderError> {
        Self::parse(proxy_url)
    }

    /// Parse an HTTP proxy URL. Alias for [`ProxyConfig::new`].
    pub fn parse(proxy_url: impl AsRef<str>) -> std::result::Result<Self, BuilderError> {
        let url = Url::parse(proxy_url.as_ref())
            .map_err(|e| BuilderError::with_source(format!("invalid proxy URL: {e}"), e))?;
        Self::from_url(url)
    }

    /// Build proxy configuration from a parsed URL.
    pub fn from_url(mut url: Url) -> std::result::Result<Self, BuilderError> {
        if url.scheme() != "http" {
            return Err(BuilderError::new(format!(
                "unsupported proxy scheme {:?}; only http proxies are supported",
                url.scheme()
            )));
        }
        if url.host_str().is_none() {
            return Err(BuilderError::new("proxy URL is missing a host"));
        }
        // The proxy endpoint itself does not use the path/query/fragment.
        url.set_path("");
        url.set_query(None);
        url.set_fragment(None);
        Ok(Self { url })
    }

    /// The parsed proxy URL.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Proxy host.
    pub fn host(&self) -> &str {
        self.url.host_str().unwrap_or("")
    }

    /// Proxy port (the scheme default is used when absent).
    pub fn port(&self) -> u16 {
        self.url.port_or_known_default().unwrap_or(80)
    }

    /// Proxy user name, if present.
    pub fn username(&self) -> Option<&str> {
        let user = self.url.username();
        if user.is_empty() {
            None
        } else {
            Some(user)
        }
    }

    /// Proxy password, if present.
    pub fn password(&self) -> Option<&str> {
        self.url.password()
    }

    /// The URI of the proxy destination used for CONNECT requests.
    #[allow(dead_code)]
    pub(crate) fn proxy_uri(&self) -> Result<Uri> {
        let host = self.host();
        let authority = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{}", self.port())
        } else {
            format!("{host}:{}", self.port())
        };
        format!("http://{authority}/")
            .parse::<Uri>()
            .map_err(|e| BuilderError::with_source(format!("invalid proxy URI: {e}"), e).into())
    }

    fn decoded_username(&self) -> String {
        percent_decode(self.url.username())
    }

    fn decoded_password(&self) -> Option<String> {
        self.url.password().map(percent_decode)
    }

    /// Build the `Proxy-Authorization` header for the CONNECT request, if
    /// credentials were supplied in the proxy URL.
    pub fn proxy_authorization(&self) -> Option<HeaderValue> {
        let password = self.decoded_password();
        if self.username().is_none() && password.is_none() {
            return None;
        }
        let credentials = format!(
            "{}:{}",
            self.decoded_username(),
            password.unwrap_or_default()
        );
        let encoded = base64::engine::general_purpose::STANDARD.encode(credentials.as_bytes());
        HeaderValue::from_str(&format!("Basic {encoded}")).ok()
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Do not print credentials by default.
        f.debug_struct("ProxyConfig")
            .field("host", &self.host())
            .field("port", &self.port())
            .field("authenticated", &self.proxy_authorization().is_some())
            .finish()
    }
}

impl fmt::Display for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "http://{}:{}", self.host(), self.port())
    }
}

impl FromStr for ProxyConfig {
    type Err = BuilderError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Self::new(s)
    }
}

/// Statistics delivered to `Options::on_stats` when a transfer finishes.
#[derive(Clone, Debug, Default)]
pub struct TransferStats {
    /// Effective request URI.
    pub url: Option<Uri>,
    /// Request method.
    pub method: Option<Method>,
    /// Response status, if response headers were received.
    pub status: Option<StatusCode>,
    /// Response HTTP version, if response headers were received.
    pub version: Option<Version>,
    /// Number of request body bytes handed to the transport.
    pub upload_bytes: u64,
    /// Number of response body bytes received from the transport.
    pub download_bytes: u64,
    /// Total wall-clock duration from start to completion/error.
    pub total_time: Duration,
    /// Time spent establishing the connection, if measured.
    pub connect_time: Option<Duration>,
    /// Time to response headers / first response byte.
    pub first_byte_time: Option<Duration>,
    /// Transport error message, if the transfer failed or was dropped early.
    pub error: Option<String>,
}

impl TransferStats {
    /// Effective URL.
    pub fn url(&self) -> Option<&Uri> {
        self.url.as_ref()
    }

    /// Request method.
    pub fn method(&self) -> Option<&Method> {
        self.method.as_ref()
    }

    /// Response status.
    pub fn status(&self) -> Option<StatusCode> {
        self.status
    }

    /// Response version.
    pub fn version(&self) -> Option<Version> {
        self.version
    }

    /// Uploaded bytes.
    pub fn upload_bytes(&self) -> u64 {
        self.upload_bytes
    }

    /// Downloaded bytes.
    pub fn download_bytes(&self) -> u64 {
        self.download_bytes
    }

    /// Total transfer duration.
    pub fn total_time(&self) -> Duration {
        self.total_time
    }

    /// Connection establishment duration.
    pub fn connect_time(&self) -> Option<Duration> {
        self.connect_time
    }

    /// Time to first byte / response headers.
    pub fn first_byte_time(&self) -> Option<Duration> {
        self.first_byte_time
    }

    /// Error message, if any.
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Whether the transfer completed without a transport error.
    pub fn is_ok(&self) -> bool {
        self.error.is_none()
    }
}

/// Direction of a progress callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
    /// Request body bytes being sent.
    Upload,
    /// Response body bytes being received.
    Download,
}

/// Alias for [`Direction`].
pub type ProgressDirection = Direction;

/// Progress notification emitted while streaming request/response bodies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// Upload or download.
    pub direction: Direction,
    /// Bytes transferred so far for this direction.
    pub transferred: u64,
    /// Total expected bytes, when known.
    pub total: Option<u64>,
}

/// A target for the response body stream.
#[derive(Clone)]
pub struct Sink {
    inner: Arc<SinkInner>,
}

enum SinkInner {
    Memory(Arc<StdMutex<Vec<u8>>>),
    Writer(tokio::sync::Mutex<Box<dyn AsyncWrite + Unpin + Send>>),
    File(PathBuf),
}

impl Sink {
    /// Create an in-memory sink. Use [`Sink::bytes`] afterwards to retrieve
    /// the buffered payload.
    pub fn memory() -> Self {
        Self {
            inner: Arc::new(SinkInner::Memory(Arc::new(StdMutex::new(Vec::new())))),
        }
    }

    /// Alias for [`Sink::memory`].
    pub fn buffer() -> Self {
        Self::memory()
    }

    /// Write the response body to an async writer.
    pub fn from_writer<W>(writer: W) -> Self
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Self {
            inner: Arc::new(SinkInner::Writer(tokio::sync::Mutex::new(Box::new(writer)))),
        }
    }

    /// Alias for [`Sink::from_writer`].
    pub fn writer<W>(writer: W) -> Self
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Self::from_writer(writer)
    }

    /// Write the response body to a file (created/truncated when sending).
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            inner: Arc::new(SinkInner::File(path.into())),
        }
    }

    /// Alias for [`Sink::file`].
    pub fn to_file(path: impl Into<PathBuf>) -> Self {
        Self::file(path)
    }

    /// Retrieve the contents written to an in-memory sink.
    pub fn bytes(&self) -> Vec<u8> {
        match &*self.inner {
            SinkInner::Memory(buf) => buf.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            _ => Vec::new(),
        }
    }

    /// Consume the sink and retrieve the contents written to an in-memory sink.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes()
    }

    /// Retrieve the contents as `Bytes`.
    pub fn as_bytes(&self) -> bytes::Bytes {
        bytes::Bytes::from(self.bytes())
    }

    /// Whether the in-memory sink currently has no bytes.
    pub fn is_empty(&self) -> bool {
        self.bytes().is_empty()
    }

    /// Write `body` to the sink completely and return the number of bytes written.
    pub async fn write_body(&self, body: Body) -> Result<u64> {
        use futures_util::StreamExt;

        match &*self.inner {
            SinkInner::Memory(buf) => {
                buf.lock().unwrap_or_else(|e| e.into_inner()).clear();
            }
            SinkInner::File(path) => {
                let _ = tokio::fs::File::create(path).await.map_err(|e| {
                    Error::Body(BodyError::with_source(
                        format!("failed to create sink file {}", path.display()),
                        e,
                    ))
                })?;
            }
            SinkInner::Writer(_) => {}
        }

        let mut written = 0u64;
        let mut stream = body.into_stream();

        match &*self.inner {
            SinkInner::Memory(buf) => {
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    written += chunk.len() as u64;
                    buf.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .extend_from_slice(&chunk);
                }
            }
            SinkInner::Writer(writer) => {
                let mut writer = writer.lock().await;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    written += chunk.len() as u64;
                    writer.write_all(&chunk).await.map_err(|e| {
                        Error::Body(BodyError::with_source(
                            "failed to write response body to sink writer",
                            e,
                        ))
                    })?;
                }
                writer.flush().await.map_err(|e| {
                    Error::Body(BodyError::with_source(
                        "failed to flush response body sink writer",
                        e,
                    ))
                })?;
            }
            SinkInner::File(path) => {
                let mut file = tokio::fs::File::create(path).await.map_err(|e| {
                    Error::Body(BodyError::with_source(
                        format!("failed to create sink file {}", path.display()),
                        e,
                    ))
                })?;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    written += chunk.len() as u64;
                    file.write_all(&chunk).await.map_err(|e| {
                        Error::Body(BodyError::with_source(
                            format!("failed to write sink file {}", path.display()),
                            e,
                        ))
                    })?;
                }
                file.flush().await.map_err(|e| {
                    Error::Body(BodyError::with_source(
                        format!("failed to flush sink file {}", path.display()),
                        e,
                    ))
                })?;
            }
        }

        Ok(written)
    }
}

impl fmt::Debug for Sink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &*self.inner {
            SinkInner::Memory(_) => f.write_str("Sink::Memory"),
            SinkInner::Writer(_) => f.write_str("Sink::Writer"),
            SinkInner::File(p) => f.debug_tuple("Sink::File").field(p).finish(),
        }
    }
}

/// Converts status-code-like values accepted by `RetryPolicy::retry_statuses`.
pub trait IntoStatusCode {
    /// Convert to a valid HTTP status code, or `None` if invalid.
    fn into_status_code(self) -> Option<StatusCode>;
}

impl IntoStatusCode for StatusCode {
    fn into_status_code(self) -> Option<StatusCode> {
        Some(self)
    }
}
impl IntoStatusCode for u16 {
    fn into_status_code(self) -> Option<StatusCode> {
        StatusCode::from_u16(self).ok()
    }
}
impl IntoStatusCode for i32 {
    fn into_status_code(self) -> Option<StatusCode> {
        u16::try_from(self)
            .ok()
            .and_then(|v| StatusCode::from_u16(v).ok())
    }
}
impl IntoStatusCode for u32 {
    fn into_status_code(self) -> Option<StatusCode> {
        u16::try_from(self)
            .ok()
            .and_then(|v| StatusCode::from_u16(v).ok())
    }
}

type RetryErrorPredicate = Arc<dyn Fn(&Error) -> bool + Send + Sync>;

/// Retry policy consumed by the built-in `Retry` middleware.
#[derive(Clone)]
pub struct RetryPolicy {
    max_retries: usize,
    base_delay: Duration,
    max_delay: Option<Duration>,
    jitter: bool,
    retry_statuses: Vec<StatusCode>,
    retry_errors: Option<RetryErrorPredicate>,
    retry_non_idempotent: bool,
    honor_retry_after: bool,
}

impl fmt::Debug for RetryPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryPolicy")
            .field("max_retries", &self.max_retries)
            .field("base_delay", &self.base_delay)
            .field("max_delay", &self.max_delay)
            .field("jitter", &self.jitter)
            .field("retry_statuses", &self.retry_statuses)
            .field("retry_non_idempotent", &self.retry_non_idempotent)
            .field("honor_retry_after", &self.honor_retry_after)
            .finish()
    }
}

impl RetryPolicy {
    /// Create an exponential-backoff retry policy allowing `max_retries`
    /// retries after the initial attempt.
    pub fn exponential(max_retries: usize) -> Self {
        Self {
            max_retries,
            base_delay: Duration::from_millis(100),
            max_delay: Some(Duration::from_secs(30)),
            jitter: true,
            retry_statuses: vec![
                StatusCode::TOO_MANY_REQUESTS,
                StatusCode::INTERNAL_SERVER_ERROR,
                StatusCode::BAD_GATEWAY,
                StatusCode::SERVICE_UNAVAILABLE,
                StatusCode::GATEWAY_TIMEOUT,
            ],
            retry_errors: None,
            retry_non_idempotent: false,
            honor_retry_after: true,
        }
    }

    /// Configured maximum number of retries.
    pub fn max_retries(&self) -> usize {
        self.max_retries
    }

    /// Maximum number of total attempts (initial attempt + retries).
    pub fn max_attempts(&self) -> usize {
        self.max_retries.saturating_add(1)
    }

    /// Base delay for the first retry.
    pub fn base_delay(mut self, delay: Duration) -> Self {
        self.base_delay = delay;
        self
    }

    /// Upper bound on the compute/backoff delay and `Retry-After`.
    ///
    /// `Retry-After` values larger than this cap are clamped to `max_delay`
    /// (configure a larger `max_delay` to honor longer server requests).
    pub fn max_delay(mut self, delay: Duration) -> Self {
        self.max_delay = Some(delay);
        self
    }

    /// Enable or disable random jitter on backoff delays.
    pub fn jitter(mut self, enabled: bool) -> Self {
        self.jitter = enabled;
        self
    }

    /// Replace the set of response statuses that trigger a retry.
    pub fn retry_statuses<I>(mut self, statuses: I) -> Self
    where
        I: IntoIterator,
        I::Item: IntoStatusCode,
    {
        self.retry_statuses = statuses
            .into_iter()
            .filter_map(IntoStatusCode::into_status_code)
            .collect();
        self
    }

    /// Set a custom error predicate. Replaces the default predicate
    /// (connection errors and timeouts).
    pub fn retry_errors<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&Error) -> bool + Send + Sync + 'static,
    {
        self.retry_errors = Some(Arc::new(predicate));
        self
    }

    /// Whether non-idempotent methods (POST, PATCH, ...) may be retried.
    pub fn retry_non_idempotent(mut self, enabled: bool) -> Self {
        self.retry_non_idempotent = enabled;
        self
    }

    /// Whether `Retry-After` response headers are honored.
    ///
    /// When honored, the parsed delay is capped by [`Self::max_delay`].
    pub fn honor_retry_after(mut self, enabled: bool) -> Self {
        self.honor_retry_after = enabled;
        self
    }

    #[cfg_attr(not(feature = "retry"), allow(dead_code))]
    pub(crate) fn should_retry_status(&self, status: StatusCode) -> bool {
        self.retry_statuses.contains(&status)
    }

    #[cfg_attr(not(feature = "retry"), allow(dead_code))]
    pub(crate) fn should_retry_error(&self, err: &Error) -> bool {
        match &self.retry_errors {
            Some(predicate) => predicate(err),
            None => err.is_connect() || err.is_timeout(),
        }
    }

    #[cfg_attr(not(feature = "retry"), allow(dead_code))]
    pub(crate) fn allows_method(&self, method: &Method) -> bool {
        self.retry_non_idempotent || is_idempotent_method(method)
    }

    /// Delay before retry number `retry_index` (1-based).
    #[cfg_attr(not(feature = "retry"), allow(dead_code))]
    pub(crate) fn backoff_delay(&self, retry_index: usize) -> Duration {
        if retry_index <= 1 {
            return self.apply_cap(self.apply_jitter(self.base_delay));
        }
        let factor = 1u32
            .checked_shl((retry_index - 1).min(31) as u32)
            .unwrap_or(u32::MAX);
        let delay = self.base_delay.checked_mul(factor).unwrap_or(Duration::MAX);
        self.apply_cap(self.apply_jitter(delay))
    }

    fn apply_cap(&self, delay: Duration) -> Duration {
        match self.max_delay {
            Some(max) => delay.min(max),
            None => delay,
        }
    }

    fn apply_jitter(&self, delay: Duration) -> Duration {
        if !self.jitter || delay.is_zero() {
            return delay;
        }
        // A small dependency-free xorshift random number in [0, 1).
        static STATE: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
        let mut x = STATE.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        x ^= seed;
        STATE.store(x, Ordering::Relaxed);
        let fraction = (x as f64) / (u64::MAX as f64);
        // Full jitter: uniform in [0, delay], with a tiny floor of 0.
        let nanos = (delay.as_nanos() as f64 * fraction) as u128;
        Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
    }

    #[cfg_attr(not(feature = "retry"), allow(dead_code))]
    pub(crate) fn delay_from_retry_after(&self, headers: &HeaderMap) -> Option<Duration> {
        if !self.honor_retry_after {
            return None;
        }
        let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
        let parsed = if let Ok(seconds) = value.parse::<u64>() {
            Some(Duration::from_secs(seconds))
        } else if let Ok(parsed) = httpdate::parse_http_date(value) {
            parsed
                .duration_since(SystemTime::now())
                .ok()
                .or(Some(Duration::ZERO))
        } else {
            None
        };
        parsed.map(|d| self.apply_cap(d))
    }
}

/// Returns true for methods that are safe/idempotent to retry by default.
pub fn is_idempotent_method(method: &Method) -> bool {
    matches!(
        *method,
        Method::GET | Method::HEAD | Method::PUT | Method::DELETE | Method::OPTIONS | Method::TRACE
    )
}

/// Redirect-following policy for the built-in `Redirect` middleware.
#[derive(Clone, Debug)]
pub struct RedirectPolicy {
    max_hops: usize,
    follow: bool,
    follow_https_only: bool,
}

impl RedirectPolicy {
    /// Follow at most `max_hops` redirects.
    pub fn limited(max_hops: usize) -> Self {
        Self {
            max_hops,
            follow: true,
            follow_https_only: false,
        }
    }

    /// Do not follow redirects. Alias for [`RedirectPolicy::disabled`] used as
    /// a builder method to disable an existing policy.
    pub fn none(mut self) -> Self {
        self.follow = false;
        self
    }

    /// Do not follow redirects.
    pub fn disabled() -> Self {
        Self {
            max_hops: 0,
            follow: false,
            follow_https_only: false,
        }
    }

    /// Set the maximum number of redirect hops.
    pub fn max_hops(mut self, max_hops: usize) -> Self {
        self.max_hops = max_hops;
        self
    }

    /// Refuse to follow a redirect that downgrades HTTPS to HTTP.
    pub fn follow_https_only(mut self, enabled: bool) -> Self {
        self.follow_https_only = enabled;
        self
    }

    /// Whether redirects are followed at all.
    pub fn is_following(&self) -> bool {
        self.follow
    }

    /// Configured hopped limit.
    pub fn max_hops_limit(&self) -> usize {
        self.max_hops
    }

    /// Configured hopped limit (alias).
    pub fn max_hops_value(&self) -> usize {
        self.max_hops
    }

    /// Whether HTTPS downgrades are rejected.
    pub fn follow_https_only_enabled(&self) -> bool {
        self.follow_https_only
    }
}

impl Default for RedirectPolicy {
    fn default() -> Self {
        Self::limited(5)
    }
}

/// Per-request options snapshot.
#[derive(Clone)]
#[non_exhaustive]
pub struct Options {
    /// Total transfer timeout for one attempt (connect + headers + body).
    pub timeout: Option<Duration>,
    /// Connection establishment timeout.
    pub connect_timeout: Option<Duration>,
    /// Preferred HTTP version.
    pub http_version: HttpVersionPreference,
    /// Per-request proxy override.
    pub proxy: Option<ProxyConfig>,
    /// Whether to verify TLS certificates.
    pub verify_tls: bool,

    /// Retry policy (`None` disables retries).
    pub retry: Option<RetryPolicy>,
    /// Redirect policy.
    pub redirect: RedirectPolicy,
    /// Turn 4xx/5xx responses into `Error::HttpStatus`.
    pub http_errors: bool,
    /// Decode compressed responses.
    pub decompress: bool,
    /// Cookie store.
    #[cfg(feature = "cookies")]
    pub cookie_store: Option<Arc<dyn CookieStore>>,

    /// Transfer statistics callback.
    pub on_stats: Option<Arc<dyn Fn(TransferStats) + Send + Sync>>,
    /// Progress callback.
    pub progress: Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    /// Destination for the response body.
    pub sink: Option<Sink>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            timeout: None,
            connect_timeout: None,
            http_version: HttpVersionPreference::Auto,
            proxy: None,
            verify_tls: true,
            retry: None,
            redirect: RedirectPolicy::limited(5),
            http_errors: true,
            decompress: true,
            #[cfg(feature = "cookies")]
            cookie_store: None,
            on_stats: None,
            progress: None,
            sink: None,
        }
    }
}

impl Options {
    /// Create default options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Total timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Connect timeout.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// HTTP version preference.
    pub fn http_version(mut self, version: HttpVersionPreference) -> Self {
        self.http_version = version;
        self
    }

    /// Proxy configuration.
    pub fn proxy(mut self, proxy: ProxyConfig) -> Self {
        self.proxy = Some(proxy);
        self
    }

    /// Enable/disable TLS verification.
    pub fn verify_tls(mut self, verify: bool) -> Self {
        self.verify_tls = verify;
        self
    }

    /// Retry policy.
    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }

    /// Redirect policy.
    pub fn redirect(mut self, policy: RedirectPolicy) -> Self {
        self.redirect = policy;
        self
    }

    /// Enable/disable HTTP status errors.
    pub fn http_errors(mut self, enabled: bool) -> Self {
        self.http_errors = enabled;
        self
    }

    /// Enable/disable response decompression.
    pub fn decompress(mut self, enabled: bool) -> Self {
        self.decompress = enabled;
        self
    }

    /// Transfer statistics callback.
    pub fn on_stats<F>(mut self, callback: F) -> Self
    where
        F: Fn(TransferStats) + Send + Sync + 'static,
    {
        self.on_stats = Some(Arc::new(callback));
        self
    }

    /// Progress callback.
    pub fn progress<F>(mut self, callback: F) -> Self
    where
        F: Fn(Progress) + Send + Sync + 'static,
    {
        self.progress = Some(Arc::new(callback));
        self
    }

    /// Sink for the response body.
    pub fn sink(mut self, sink: Sink) -> Self {
        self.sink = Some(sink);
        self
    }
}

/// Convenience constructor for an empty in-memory sink.
pub fn sink_memory() -> Sink {
    Sink::memory()
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("timeout", &self.timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("http_version", &self.http_version)
            .field("proxy", &self.proxy)
            .field("verify_tls", &self.verify_tls)
            .field("retry", &self.retry)
            .field("redirect", &self.redirect)
            .field("http_errors", &self.http_errors)
            .field("decompress", &self.decompress)
            .field("on_stats", &self.on_stats.is_some())
            .field("progress", &self.progress.is_some())
            .field("sink", &self.sink)
            .finish()
    }
}

/// Internal helper for creating accept-encoding values.
#[allow(clippy::vec_init_then_push, unused_mut)]
fn build_accept_encoding_header() -> Option<HeaderValue> {
    let mut encodings: Vec<&'static str> = Vec::new();
    #[cfg(feature = "gzip")]
    encodings.push("gzip");
    #[cfg(feature = "deflate")]
    encodings.push("deflate");
    #[cfg(feature = "brotli")]
    encodings.push("br");
    #[cfg(feature = "zstd")]
    encodings.push("zstd");
    if encodings.is_empty() {
        return None;
    }
    HeaderValue::from_str(&encodings.join(", ")).ok()
}

/// Internal helper for creating accept-encoding values.
///
/// The header value only depends on compile-time features, so build it once
/// and hand out cheap clones on every request.
pub(crate) fn accept_encoding_header() -> Option<HeaderValue> {
    static ACCEPT_ENCODING: std::sync::OnceLock<Option<HeaderValue>> = std::sync::OnceLock::new();
    ACCEPT_ENCODING
        .get_or_init(build_accept_encoding_header)
        .clone()
}

/// Internal helper: insert accept-encoding into a request before middleware.
pub(crate) fn maybe_add_accept_encoding(headers: &mut HeaderMap, decompress: bool) {
    if !decompress || headers.contains_key(ACCEPT_ENCODING) {
        return;
    }
    if let Some(value) = accept_encoding_header() {
        headers.insert(ACCEPT_ENCODING, value);
    }
}

/// Internal helper to silence unused import when no cookies feature.
#[allow(dead_code)]
fn _typecheck_box_error(_: BoxError) {}
