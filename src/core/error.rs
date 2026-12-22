//! Error model for the pipeline.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http::{Method, StatusCode, Uri};

use crate::core::response::Response;

/// Boxed error type used for sources and user custom errors.
pub type BoxError = Box<dyn StdError + Send + Sync>;

/// A cloneable, thread-safe error source that keeps the original concrete
/// error alive so downcast checks can still recover its type.
#[derive(Clone)]
pub(crate) struct SharedSource(Arc<dyn StdError + Send + Sync>);

impl SharedSource {
    #[cfg_attr(not(feature = "blocking"), allow(dead_code))]
    pub(crate) fn new(error: BoxError) -> Self {
        // Re-wrapping a shared source (for example when a blocking cached
        // failure captures a core error whose source is already a
        // `SharedSource`) would leave two adjacent source nodes with the same
        // Display text after one layer is unwrapped. Keep a single wrapper
        // around the original concrete error instead.
        let raw: &(dyn StdError + 'static) = &*error;
        if let Some(shared) = raw.downcast_ref::<SharedSource>() {
            return shared.clone();
        }
        Self(Arc::from(error))
    }

    pub(crate) fn downcast_ref<E: StdError + 'static>(&self) -> Option<&E> {
        self.0.downcast_ref::<E>()
    }

    pub(crate) fn as_error(&self) -> &(dyn StdError + 'static) {
        self.0.as_ref()
    }
}

/// Returns the error wrapped by a [`SharedSource`], or the error itself when
/// it is not a shared source wrapper.
///
/// Source-chain accessors use this so standard `std::error::Error::source()`
/// traversal exposes the original concrete error directly. Without it the
/// chain would contain a `SharedSource` node whose `Display` repeats the text
/// of the following node, producing duplicate text in user-visible chains.
pub(crate) fn unwrap_shared_source<'a>(
    error: &'a (dyn StdError + 'static),
) -> &'a (dyn StdError + 'static) {
    match error.downcast_ref::<SharedSource>() {
        Some(shared) => shared.as_error(),
        None => error,
    }
}

impl fmt::Debug for SharedSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedSource").field(&self.0.to_string()).finish()
    }
}

impl fmt::Display for SharedSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl StdError for SharedSource {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        // Expose the wrapped error as the next source node so callers that
        // walk the standard `std::error::Error::source()` chain can downcast
        // to the original concrete error type (for example `RootCause` or
        // `TimeoutError`). The previous implementation skipped this node by
        // returning `self.0.source()`, which made the wrapped type unreachable
        // through standard error-chain traversal.
        Some(self.0.as_ref())
    }
}

/// Convenient result alias. `E` defaults to the core pipeline error.
pub type Result<T, E = Error> = std::result::Result<T, E>;

macro_rules! simple_error {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug)]
        pub struct $name {
            message: String,
            source: Option<BoxError>,
        }

        impl $name {
            /// Create a new error with a human readable message.
            pub fn new(message: impl Into<String>) -> Self {
                Self {
                    message: message.into(),
                    source: None,
                }
            }

            /// Create a new error with a message and a source error.
            pub fn with_source(
                message: impl Into<String>,
                source: impl Into<BoxError>,
            ) -> Self {
                Self {
                    message: message.into(),
                    source: Some(source.into()),
                }
            }

            /// The message carried by this error.
            pub fn message(&self) -> &str {
                &self.message
            }

            #[cfg_attr(not(feature = "blocking"), allow(dead_code))]
            pub(crate) fn into_source(self) -> Option<BoxError> {
                self.source
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.message)
            }
        }

        impl StdError for $name {
            fn source(&self) -> Option<&(dyn StdError + 'static)> {
                self.source
                    .as_deref()
                    .map(|e| unwrap_shared_source(e as &(dyn StdError + 'static)))
            }
        }
    };
}

simple_error!(
    /// Invalid configuration of a client or request builder.
    BuilderError
);
simple_error!(
    /// A request could not be constructed (for example it has no base URI).
    InvalidRequest
);
simple_error!(
    /// A connection could not be established.
    ConnectError
);
simple_error!(
    /// TLS negotiation or certificate verification failed.
    TlsError
);
simple_error!(
    /// Proxy negotiation failed.
    ProxyError
);
simple_error!(
    /// A response could not be decoded (JSON, UTF-8, decompression).
    DecodeError
);
simple_error!(
    /// Reading a request or response body failed.
    BodyError
);

/// The phase in which a timeout elapsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TimeoutPhase {
    /// Establishing a connection (TCP, proxy tunnel, TLS handshake).
    Connect,
    /// Waiting for the response headers.
    ResponseHead,
    /// Reading the response body.
    Body,
}

impl TimeoutPhase {
    /// Lower-case name used in display output.
    pub fn as_str(self) -> &'static str {
        match self {
            TimeoutPhase::Connect => "connect",
            TimeoutPhase::ResponseHead => "response head",
            TimeoutPhase::Body => "body",
        }
    }
}

impl fmt::Display for TimeoutPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A transfer or connection timed out.
#[derive(Debug)]
pub struct TimeoutError {
    phase: TimeoutPhase,
    duration: Option<Duration>,
    source: Option<BoxError>,
}

impl TimeoutError {
    /// Create a timeout error for `phase`.
    pub fn new(phase: TimeoutPhase, duration: Option<Duration>) -> Self {
        Self {
            phase,
            duration,
            source: None,
        }
    }

    /// Create a timeout error with a source error.
    pub fn with_source(
        phase: TimeoutPhase,
        duration: Option<Duration>,
        source: impl Into<BoxError>,
    ) -> Self {
        Self {
            phase,
            duration,
            source: Some(source.into()),
        }
    }

    /// Which phase of the transfer timed out.
    pub fn phase(&self) -> TimeoutPhase {
        self.phase
    }

    /// The configured timeout duration, if known.
    pub fn duration(&self) -> Option<Duration> {
        self.duration
    }

    #[cfg_attr(not(feature = "blocking"), allow(dead_code))]
    pub(crate) fn into_source(self) -> Option<BoxError> {
        self.source
    }
}

impl fmt::Display for TimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.duration {
            Some(d) => write!(f, "timeout during {} after {:?}", self.phase, d),
            None => write!(f, "timeout during {}", self.phase),
        }
    }
}

impl StdError for TimeoutError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source
                    .as_deref()
                    .map(|e| unwrap_shared_source(e as &(dyn StdError + 'static)))
    }
}

/// Why a redirect could not be followed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RedirectErrorReason {
    /// The configured maximum number of hops would be exceeded.
    TooManyHops,
    /// Following the redirect would downgrade HTTPS to HTTP.
    HttpsDowngrade,
    /// The `Location` header could not be resolved.
    InvalidLocation,
    /// The request body required to follow the redirect cannot be replayed.
    BodyNotReplayable,
}

/// Redirect following failed.
#[derive(Debug)]
pub struct TooManyRedirects {
    max_hops: usize,
    reason: RedirectErrorReason,
    location: Option<String>,
    source: Option<BoxError>,
}

impl TooManyRedirects {
    /// Create a redirect error for exceeding the hop limit.
    pub fn new(max_hops: usize) -> Self {
        Self {
            max_hops,
            reason: RedirectErrorReason::TooManyHops,
            location: None,
            source: None,
        }
    }

    /// Create a redirect error with an explicit reason.
    pub fn with_reason(
        max_hops: usize,
        reason: RedirectErrorReason,
        location: Option<String>,
    ) -> Self {
        Self {
            max_hops,
            reason,
            location,
            source: None,
        }
    }

    /// The configured hop limit.
    pub fn max_hops(&self) -> usize {
        self.max_hops
    }

    /// Why redirect processing failed.
    pub fn reason(&self) -> RedirectErrorReason {
        self.reason
    }

    /// The offending `Location` value, if any.
    pub fn location(&self) -> Option<&str> {
        self.location.as_deref()
    }
}

impl fmt::Display for TooManyRedirects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.reason {
            RedirectErrorReason::TooManyHops => {
                write!(f, "too many redirects (maximum {})", self.max_hops)
            }
            RedirectErrorReason::HttpsDowngrade => {
                f.write_str("refusing to follow redirect that downgrades HTTPS to HTTP")
            }
            RedirectErrorReason::InvalidLocation => f.write_str("invalid redirect Location header"),
            RedirectErrorReason::BodyNotReplayable => {
                f.write_str("redirect requires replaying a request with a non-replayable body")
            }
        }
    }
}

impl StdError for TooManyRedirects {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source
                    .as_deref()
                    .map(|e| unwrap_shared_source(e as &(dyn StdError + 'static)))
    }
}

/// An HTTP error response (4xx/5xx) turned into an error by `HttpErrors`.
#[derive(Debug)]
pub struct HttpStatusError {
    response: Response,
    method: Method,
    uri: Uri,
}

impl HttpStatusError {
    /// Create an HTTP status error retaining the full response.
    pub fn new(response: Response, method: Method, uri: Uri) -> Self {
        Self {
            response,
            method,
            uri,
        }
    }

    /// The response status.
    pub fn status(&self) -> StatusCode {
        self.response.status()
    }

    /// The request method that produced the response.
    pub fn method(&self) -> &Method {
        &self.method
    }

    /// The request URI that produced the response.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// Borrow the error response.
    pub fn response(&self) -> &Response {
        &self.response
    }

    /// Mutably borrow the error response.
    pub fn response_mut(&mut self) -> &mut Response {
        &mut self.response
    }

    /// Consume the error and return the response.
    pub fn into_response(self) -> Response {
        self.response
    }
}

impl fmt::Display for HttpStatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "server returned HTTP status {} for {} {}",
            self.response.status(),
            self.method,
            self.uri
        )
    }
}

impl StdError for HttpStatusError {}

/// The unified core pipeline error.
#[non_exhaustive]
#[derive(Debug)]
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
    /// Returns true if this error represents a timeout (including a timeout
    /// wrapped as a source by a custom error).
    pub fn is_timeout(&self) -> bool {
        matches!(self, Error::Timeout(_)) || self.is::<TimeoutError>()
    }

    /// Returns true if this error represents a connection failure.
    pub fn is_connect(&self) -> bool {
        matches!(self, Error::Connect(_)) || self.is::<ConnectError>()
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

    /// Returns true if any error in this error's source chain has type `E`.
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

    /// Convenience alias for `downcast_ref`.
    pub fn source_as<E: StdError + 'static>(&self) -> Option<&E> {
        self.downcast_ref::<E>()
    }

    /// The message of the error.
    pub fn message(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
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
impl From<TooManyRedirects> for Error {
    fn from(e: TooManyRedirects) -> Self {
        Error::Redirect(e)
    }
}
impl From<HttpStatusError> for Error {
    fn from(e: HttpStatusError) -> Self {
        Error::HttpStatus(e)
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
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Other(Box::new(e))
    }
}
