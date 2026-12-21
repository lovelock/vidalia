//! Core middleware-first client types.
//!
//! Everything here is runtime-agnostic and shared by the async and blocking
//! facades.

pub mod body;
pub mod error;
pub mod options;
pub mod request;
pub mod response;
pub mod stack;
pub mod tls;

pub use body::{Body, BoxBody, BoxStream};
pub use error::{
    BodyError, BoxError, BuilderError, ConnectError, DecodeError, Error, HttpStatusError,
    InvalidRequest, ProxyError, RedirectErrorReason, Result, TimeoutError, TimeoutPhase, TlsError,
    TooManyRedirects,
};
pub use options::{
    is_idempotent_method, Direction, HttpVersionPreference, IntoStatusCode, Options, Progress,
    ProgressDirection, ProxyConfig, RedirectPolicy, RetryPolicy, Sink, TransferStats,
};
pub use request::Request;
pub use response::Response;
pub use stack::{handler_fn, middleware_fn, Handler, Middleware, Next, Stack};
pub use tls::{TlsBackend, TlsConfig};
