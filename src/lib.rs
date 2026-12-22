//! Vidalia is a middleware-first HTTP client for Rust with a blocking default
//! facade and an async core.
//!
//! The crate is built around a small onion pipeline: every request passes
//! through configurable middleware layers before reaching a pluggable
//! transport handler. The blocking `Client` is the default API; the async
//! `AsyncClient` exposes the same pipeline for `tokio` users.
//!
//! ```no_run
//! # #[cfg(feature = "blocking")]
//! # fn main() -> Result<(), vidalia::Error> {
//! use vidalia::Client;
//!
//! let client = Client::new();
//! let response = client.get("https://example.com").send()?;
//! println!("{}", response.status());
//! # Ok(())
//! # }
//! #
//! # #[cfg(not(feature = "blocking"))]
//! # fn main() {}
//! ```
//!
//! See `DESIGN.md` for architecture details and feature flags.

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![allow(clippy::result_large_err)]

pub mod core;
pub mod middleware;
pub mod util;

pub mod client;
pub mod transport;

#[cfg(feature = "multipart")]
pub mod multipart;

pub use core::body::{Body, BoxBody, BoxStream};
pub use core::options::{
    is_idempotent_method, Direction, HttpVersionPreference, IntoStatusCode, Options, Progress,
    ProgressDirection, ProxyConfig, RedirectPolicy, RetryPolicy, Sink, TransferStats,
};
pub use core::request::Request;
pub use util::QueryPairs;

/// Common HTTP header name constants (re-exported from `http::header` plus
/// additional widely used `X-*` names).
pub use util::headers as header;

pub use client::AsyncClient;
pub use client::AsyncRequestBuilder;

#[cfg(feature = "blocking")]
pub use client::blocking::{
    Client, ClientBuilder, Error, HttpStatusError, RequestBuilder, Response, SyncBodyReader,
    TooManyRedirects,
};

pub use core::error::{
    BodyError, BoxError, BuilderError, ConnectError, DecodeError, InvalidRequest, ProxyError,
    RedirectErrorReason, Result, TimeoutError, TimeoutPhase, TlsError,
};
pub use core::tls::{TlsBackend, TlsConfig};

/// Async response alias for the blocking `Response` type.
pub type AsyncResponse = core::Response;

/// Async error alias for the blocking `Error` type.
pub type AsyncError = core::error::Error;

pub use client::config::AsyncClientBuilder;

#[cfg(feature = "mock")]
pub use transport::{MockHandler, RecordedRequest};
