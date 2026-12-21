//! Turns 4xx/5xx responses into `Error::HttpStatus` while retaining the full
//! response.

use async_trait::async_trait;
use http::StatusCode;

use crate::core::error::{HttpStatusError, Result};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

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
        let resp = next.run(req, opts).await?;
        if !enabled {
            return Ok(resp);
        }
        let status = resp.status();
        if status.is_client_error() || status.is_server_error() {
            return Err(HttpStatusError::new(resp, method, uri).into());
        }
        let _ = StatusCode::OK;
        Ok(resp)
    }
}
