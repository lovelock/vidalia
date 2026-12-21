//! Client builders, request builders and facades.

pub mod async_client;
#[cfg(feature = "blocking")]
pub mod blocking;
pub(crate) mod config;
pub(crate) mod observe;
pub(crate) mod request_builder;

pub use async_client::{AsyncClient, AsyncClientBuilder, AsyncRequestBuilder};
#[cfg(feature = "blocking")]
pub use blocking::{
    Client, ClientBuilder, Error, HttpStatusError, RequestBuilder, Response, SyncBodyReader,
    TooManyRedirects,
};
