//! Turns 4xx/5xx responses into `Error::HttpStatus` while retaining the full
//! response.

use async_trait::async_trait;
use http::{Method, Uri};

use crate::core::error::{HttpStatusError, Result};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Internal response extension carrying the final request method/URI from
/// [`super::Redirect`] to [`HttpErrors`] when a response becomes an HTTP status
/// error. It is only inserted on error responses while `HttpErrors` is active,
/// and is removed before the response is wrapped in `HttpStatusError`.
#[derive(Clone, Debug)]
pub(crate) struct FinalRequestInfo {
    pub(crate) method: Method,
    pub(crate) uri: Uri,
}

/// Outer-most default middleware implementing `Options::http_errors`.
#[derive(Clone, Copy, Debug, Default)]
pub struct HttpErrors;

impl HttpErrors {
    /// Create the middleware.
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl Middleware for HttpErrors {
    fn is_noop(&self, opts: &Options) -> bool {
        !opts.http_errors
    }

    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        if !opts.http_errors {
            return next.run(req, opts).await;
        }
        let method = req.method().clone();
        let uri = req.uri().clone();
        req.set_http_errors_enabled(true);
        let mut resp = next.run(req, opts).await?;
        let status = resp.status();
        if !(status.is_client_error() || status.is_server_error()) {
            return Ok(resp);
        }
        let (method, uri) = match resp.extensions_mut().remove::<FinalRequestInfo>() {
            Some(info) => (info.method, info.uri),
            None => (method, uri),
        };
        Err(HttpStatusError::new(resp, method, uri).into())
    }
}
