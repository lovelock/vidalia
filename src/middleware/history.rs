//! Request recording middleware.

use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderMap, Method, Uri};

use crate::core::error::Result;
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// A snapshot of a request entering the middleware stack.
#[derive(Clone, Debug)]
pub struct RequestSnapshot {
    /// Request method.
    pub method: Method,
    /// Request URI.
    pub uri: Uri,
    /// Request headers.
    pub headers: HeaderMap,
    /// Request body bytes, if body recording was enabled.
    pub body: Option<Bytes>,
}

impl RequestSnapshot {
    /// Request method.
    pub fn method(&self) -> &Method {
        &self.method
    }

    /// Request URI.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// Request headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// Recorded body bytes, if enabled.
    pub fn body(&self) -> Option<&Bytes> {
        self.body.as_ref()
    }
}

/// Records every request passing through this layer.
///
/// By default request bodies are not touched, preserving streaming and
/// zero-copy forwarding. Use [`History::with_bodies`] to buffer and record
/// bodies too.
#[derive(Clone, Debug)]
pub struct History {
    snapshots: Arc<StdMutex<Vec<RequestSnapshot>>>,
    with_bodies: bool,
}

impl History {
    /// Create a history recorder that does not record request bodies.
    pub fn new() -> Self {
        Self {
            snapshots: Arc::new(StdMutex::new(Vec::new())),
            with_bodies: false,
        }
    }

    /// Create a history recorder that buffers and records request bodies.
    pub fn with_bodies() -> Self {
        Self {
            snapshots: Arc::new(StdMutex::new(Vec::new())),
            with_bodies: true,
        }
    }

    /// Control whether request bodies are buffered and recorded.
    pub fn record_bodies(mut self, enabled: bool) -> Self {
        self.with_bodies = enabled;
        self
    }

    /// Borrow the shared snapshot list.
    pub fn snapshots(&self) -> Arc<StdMutex<Vec<RequestSnapshot>>> {
        self.snapshots.clone()
    }

    /// Return a copy of the currently recorded snapshots.
    pub fn records(&self) -> Vec<RequestSnapshot> {
        self.snapshots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Return a copy of the currently recorded snapshots.
    pub fn snapshot(&self) -> Vec<RequestSnapshot> {
        self.records()
    }

    /// Number of recorded requests.
    pub fn len(&self) -> usize {
        self.snapshots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Whether no request has been recorded.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clear all recorded requests.
    pub fn clear(&self) {
        self.snapshots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

impl Default for History {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Middleware for History {
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        let body = if self.with_bodies {
            Some(req.buffer_body().await?)
        } else {
            None
        };
        let snapshot = RequestSnapshot {
            method: req.method().clone(),
            uri: req.uri().clone(),
            headers: req.headers().clone(),
            body,
        };
        self.snapshots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(snapshot);
        next.run(req, opts).await
    }
}
