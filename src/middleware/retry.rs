//! Retry middleware.

use async_trait::async_trait;
use futures_util::StreamExt;

use crate::core::body::Body;
use crate::core::error::Result;
use crate::core::options::{Options, RetryPolicy};
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Number of retries performed before the final response.
///
/// Inserted into `Response.extensions` by the [`Retry`] middleware for every
/// `Ok` response it returns while a retry policy is active, including
/// non-idempotent / non-replayable early returns and responses whose final
/// attempt failed. A value of `0` means no retry was performed. Error results
/// (`Err`) have no response to carry the extension.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RetryCount(pub u32);

impl RetryCount {
    /// Number of retries performed.
    pub fn count(&self) -> u32 {
        self.0
    }
}

const MAX_RETRY_DRAIN_BYTES: usize = 64 * 1024;
const RETRY_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(250);

async fn drain_retry_body(body: Body) {
    let drain = async move {
        let mut stream = body.into_stream();
        let mut read = 0usize;
        while let Some(item) = stream.next().await {
            match item {
                Ok(chunk) => {
                    read = read.saturating_add(chunk.len());
                    if read >= MAX_RETRY_DRAIN_BYTES {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    };
    let _ = tokio::time::timeout(RETRY_DRAIN_TIMEOUT, drain).await;
}

fn finish(result: Result<Response>, retries_done: usize) -> Result<Response> {
    match result {
        Ok(mut resp) => {
            resp.extensions_mut()
                .insert(RetryCount(retries_done as u32));
            Ok(resp)
        }
        Err(err) => Err(err),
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
    fn is_noop(&self, opts: &Options) -> bool {
        opts.retry.is_none()
    }

    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        let Some(policy): Option<RetryPolicy> = opts.retry.clone() else {
            return next.run(req, opts).await;
        };

        if !policy.allows_method(req.method()) {
            let result = next.run(req, opts).await;
            return finish(result, 0);
        }

        // Keep a pristine, replayable copy of the request. If the body is a
        // one-shot stream we cannot retry; run the request once and return.
        let Some(replay_source) = req.try_clone() else {
            let result = next.run(req, opts).await;
            return finish(result, 0);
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
                return finish(result, retries_done);
            }

            // Discard a bounded prefix of the retryable response body before
            // the next attempt; dropping the rest releases its connection.
            if let Ok(resp) = result {
                drain_retry_body(resp.into_body()).await;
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
