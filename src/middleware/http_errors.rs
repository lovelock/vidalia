//! Turns 4xx/5xx responses into `Error::HttpStatus` while retaining the full
//! response.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use http::{Method, Uri};

use crate::core::error::{HttpStatusError, Result};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Internal request-scoped slot recording the request that actually produced
/// the final response (after redirects). It is installed by [`HttpErrors`] on
/// the request, so stacks that do not include `HttpErrors` never leak an
/// internal marker extension onto responses.
#[derive(Clone, Default)]
pub(crate) struct FinalRequestSlot(Arc<Mutex<Option<(Method, Uri)>>>);

impl FinalRequestSlot {
    #[cfg_attr(not(feature = "redirect"), allow(dead_code))]
    pub(crate) fn set(&self, method: Method, uri: Uri) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some((method, uri));
    }

    pub(crate) fn get(&self) -> Option<(Method, Uri)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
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
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        let method = req.method().clone();
        let uri = req.uri().clone();
        let enabled = opts.http_errors;
        let slot = FinalRequestSlot::default();
        req.extensions_mut().insert(slot.clone());
        let resp = next.run(req, opts).await?;
        let effective = slot.get().unwrap_or((method, uri));
        if !enabled {
            return Ok(resp);
        }
        let status = resp.status();
        if status.is_client_error() || status.is_server_error() {
            return Err(HttpStatusError::new(resp, effective.0, effective.1).into());
        }
        Ok(resp)
    }
}
