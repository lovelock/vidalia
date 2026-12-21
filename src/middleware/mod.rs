//! Built-in middleware implementations.

pub mod http_errors;
#[cfg(feature = "retry")]
pub mod retry;

#[cfg(feature = "redirect")]
pub mod redirect;

#[cfg(feature = "cookies")]
pub mod cookies;

#[cfg(any(
    feature = "decompress",
    feature = "gzip",
    feature = "deflate",
    feature = "brotli",
    feature = "zstd"
))]
pub mod decompress;

#[cfg(feature = "history")]
pub mod history;

pub use crate::core::body::{Body, BoxBody, BoxStream};
pub use crate::core::request::Request;
pub use crate::core::response::Response;
pub use crate::core::stack::{handler_fn, middleware_fn, Handler, Middleware, Next, Stack};
pub use http::{
    HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version,
};
pub use crate::core::options::{
    is_idempotent_method, Direction, IntoStatusCode, Progress, ProgressDirection, RedirectPolicy,
    RetryPolicy,
};
pub use async_trait::async_trait;
pub use http_errors::HttpErrors;
pub use crate::core::error::{
    BoxError, BodyError, BuilderError, ConnectError, DecodeError, Error, HttpStatusError,
    InvalidRequest, ProxyError, RedirectErrorReason, Result, TimeoutError, TimeoutPhase, TlsError,
    TooManyRedirects,
};

#[cfg(feature = "retry")]
pub use retry::{Retry, RetryCount};

#[cfg(feature = "redirect")]
pub use redirect::{Redirect, RedirectHistory, RedirectHop};

#[cfg(feature = "cookies")]
pub use cookies::{CookieJar, CookieStore, Cookies, MemoryCookieStore};

#[cfg(any(
    feature = "decompress",
    feature = "gzip",
    feature = "deflate",
    feature = "brotli",
    feature = "zstd"
))]
pub use decompress::Decompress;

#[cfg(feature = "history")]
pub use history::{History, RequestSnapshot};
