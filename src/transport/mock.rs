//! In-memory mock transport for testing full pipelines without a network.
//!
//! Enabled by the `mock` feature and usable independently of `hyper`.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::BoxFuture;

use crate::core::body::Body;
use crate::core::error::Result;
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::Handler;

type MockFn = dyn Fn(Request, Options) -> BoxFuture<'static, Result<Response>> + Send + Sync;

/// A `Handler` that answers requests from a closure or a canned response.
///
/// It can be installed with `ClientBuilder::handler` / `AsyncClientBuilder::handler`
/// so the full middleware stack can be exercised without any network or
/// `hyper` dependency.
#[derive(Clone)]
pub struct MockHandler {
    responder: Arc<MockFn>,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

/// Snapshot of a request observed by [`MockHandler`].
#[derive(Clone, Debug)]
pub struct RecordedRequest {
    /// Request method.
    pub method: http::Method,
    /// Request URI.
    pub uri: http::Uri,
    /// Request headers.
    pub headers: http::HeaderMap,
    /// Request body snapshot (only populated for replayable/buffered bodies).
    pub body: Option<bytes::Bytes>,
}

impl MockHandler {
    /// Build a handler from an async closure.
    pub fn handler<F, Fut>(f: F) -> Self
    where
        F: Fn(Request, Options) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Response>> + Send + 'static,
    {
        Self {
            responder: Arc::new(move |req, opts| Box::pin(f(req, opts))),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Build a handler that replies with a clone of `response` to every
    /// request. The response body must be replayable (`Empty` or `Bytes`).
    pub fn new(response: Response) -> Self {
        let response = Arc::new(Mutex::new(response));
        Self::handler(move |_req, _opts| {
            let guard = response.lock().unwrap_or_else(|e| e.into_inner());
            let response = clone_response(&guard).expect(
                "MockHandler::new requires a replayable response body; use MockHandler::handler for streams",
            );
            async move { Ok(response) }
        })
    }

    /// Alias for [`MockHandler::new`].
    pub fn from_response(response: Response) -> Self {
        Self::new(response)
    }

    /// Build a handler that always responds `200 OK` with the given body.
    pub fn ok(body: impl Into<Body>) -> Self {
        let body = Arc::new(Mutex::new(body.into()));
        Self::handler(move |_req, _opts| {
            let guard = body.lock().unwrap_or_else(|e| e.into_inner());
            let body = guard
                .try_clone()
                .expect("MockHandler::ok requires a replayable body");
            async move {
                let mut resp = Response::new(http::StatusCode::OK, body);
                resp.headers_mut().insert(
                    http::header::CONTENT_TYPE,
                    http::HeaderValue::from_static("text/plain; charset=utf-8"),
                );
                Ok(resp)
            }
        })
    }

    /// Build a handler that always responds with the given status and an empty body.
    ///
    /// An out-of-range numeric status falls back to `500 Internal Server Error`.
    pub fn status(status: impl crate::core::options::IntoStatusCode) -> Self {
        let status = status
            .into_status_code()
            .unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
        Self::handler(move |_req, _opts| async move { Ok(Response::empty(status)) })
    }

    /// Record requests seen by the handler, including a body snapshot when the
    /// request body is replayable.
    pub fn record_requests(&self) -> Arc<Mutex<Vec<RecordedRequest>>> {
        self.requests.clone()
    }

    fn record(&self, req: &Request) {
        if let Ok(mut guard) = self.requests.lock() {
            guard.push(RecordedRequest {
                method: req.method().clone(),
                uri: req.uri().clone(),
                headers: req.headers().clone(),
                body: match req.body() {
                    Body::Empty => Some(bytes::Bytes::new()),
                    Body::Bytes(b) => Some(b.clone()),
                    Body::Stream(_) => None,
                },
            });
        }
    }
}

#[async_trait]
impl Handler for MockHandler {
    async fn handle(&self, req: Request, opts: Options) -> Result<Response> {
        self.record(&req);
        let responder = self.responder.clone();
        responder(req, opts).await
    }
}

impl std::fmt::Debug for MockHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockHandler").finish_non_exhaustive()
    }
}

fn clone_response(resp: &Response) -> Option<Response> {
    let body = resp.body().try_clone()?;
    let mut cloned = Response::from_parts(
        resp.status(),
        resp.headers().clone(),
        body,
        resp.extensions().clone(),
        resp.version(),
    );
    // from_parts may not preserve everything; keep the explicit copy clear.
    let _ = &mut cloned;
    Some(cloned)
}
