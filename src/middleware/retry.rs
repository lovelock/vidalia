//! Retry middleware.

use async_trait::async_trait;

use crate::core::error::Result;
use crate::core::options::{Options, RetryPolicy};
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Number of retries performed before the final response.
///
/// Inserted into `Response.extensions` by the [`Retry`] middleware for
/// successful (non-error) final responses. A value of `0` means the first
/// attempt succeeded (or failed without a retryable condition).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RetryCount(pub u32);

impl RetryCount {
    /// Number of retries performed.
    pub fn count(&self) -> u32 {
        self.0
    }
}

/// Middleware applying `Options::retry`.
#[derive(Clone, Copy, Debug, Default)]
pub struct Retry;

impl Retry {
    /// Create the middleware.
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl Middleware for Retry {
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        let Some(policy): Option<RetryPolicy> = opts.retry.clone() else {
            return next.run(req, opts).await;
        };

        if !policy.allows_method(req.method()) {
            return next.run(req, opts).await;
        }

        // Keep a pristine, replayable copy of the request. If the body is a
        // one-shot stream we cannot retry; run the request once and return.
        let Some(replay_source) = req.try_clone() else {
            return next.run(req, opts).await;
        };

        let mut attempt_req = req;
        let mut retries_done: usize = 0;

        loop {
            let result = next.run(attempt_req, opts.clone()).await;

            let should_retry = match &result {
                Ok(resp) => policy.should_retry_status(resp.status()),
                Err(err) => policy.should_retry_error(err),
            };
            let retry_after = match &result {
                Ok(resp) => policy.delay_from_retry_after(resp.headers()),
                Err(_) => None,
            };

            if !should_retry || retries_done >= policy.max_retries() {
                return match result {
                    Ok(mut resp) => {
                        resp.extensions_mut().insert(RetryCount(retries_done as u32));
                        Ok(resp)
                    }
                    Err(err) => Err(err),
                };
            }

            let delay = retry_after.unwrap_or_else(|| policy.backoff_delay(retries_done + 1));
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }

            retries_done += 1;
            // The previous attempt consumed its request; clone from the
            // pristine source, preserving its replayable body.
            attempt_req = replay_source
                .try_clone()
                .expect("replay_source always has a replayable body");
        }
    }
}
