//! Turns 4xx/5xx responses into `Error::HttpStatus` while retaining the full
//! response.

use async_trait::async_trait;
use http::{Method, Uri};

use crate::core::error::{HttpStatusError, Result};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Internal response extension recording the request that actually produced
/// the final response (after redirects). Used to keep `HttpStatusError`
/// method/URI accurate.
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
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        let method = req.method().clone();
        let uri = req.uri().clone();
        let enabled = opts.http_errors;
        let mut resp = next.run(req, opts).await?;
        if !enabled {
            return Ok(resp);
        }
        let status = resp.status();
        if status.is_client_error() || status.is_server_error() {
            let effective = resp
                .extensions()
                .get::<FinalRequestInfo>()
                .map(|info| (info.method.clone(), info.uri.clone()))
                .unwrap_or((method, uri));
            resp.extensions_mut().remove::<FinalRequestInfo>();
            return Err(HttpStatusError::new(resp, effective.0, effective.1).into());
        }
        resp.extensions_mut().remove::<FinalRequestInfo>();
        Ok(resp)
    }
}
