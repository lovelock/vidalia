//! Onion middleware stack: `Handler`, `Middleware`, `Next`, and `Stack`.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;

use crate::core::error::Result;
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;

/// Terminal layer of the middleware onion (the transport).
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Execute a single request attempt.
    async fn handle(&self, req: Request, opts: Options) -> Result<Response>;
}

/// A layer wrapped around the handler.
#[async_trait]
pub trait Middleware: Send + Sync + 'static {
    /// Process a request and optionally call `next.run(req, opts)` zero, one,
    /// or multiple times.
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response>;
}

/// The remaining inner layers and terminal handler.
///
/// `Next` is cloneable and `'static`: it can be moved into spawned futures and
/// invoked multiple times (retries, redirects, request hedging).
#[derive(Clone)]
pub struct Next {
    layers: Arc<[Arc<dyn Middleware>]>,
    index: usize,
    handler: Arc<dyn Handler>,
}

impl Next {
    /// Invoke the next layer, or the terminal handler if none remain.
    pub async fn run(&self, req: Request, opts: Options) -> Result<Response> {
        match self.layers.get(self.index).cloned() {
            Some(layer) => {
                let next = Next {
                    layers: self.layers.clone(),
                    index: self.index + 1,
                    handler: self.handler.clone(),
                };
                layer.handle(req, opts, next).await
            }
            None => self.handler.handle(req, opts).await,
        }
    }
}

impl fmt::Debug for Next {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Next")
            .field("index", &self.index)
            .field("remaining_layers", &self.layers.len().saturating_sub(self.index))
            .finish()
    }
}

/// An assembled middleware stack: ordered outer-to-inner layers over a
/// terminal handler.
#[derive(Clone)]
pub struct Stack {
    layers: Arc<[Arc<dyn Middleware>]>,
    handler: Arc<dyn Handler>,
}

impl Stack {
    /// Assemble a stack. Layers are ordered outermost first.
    pub fn new(layers: Vec<Arc<dyn Middleware>>, handler: Arc<dyn Handler>) -> Self {
        Self {
            layers: layers.into(),
            handler,
        }
    }

    /// Run a request through the whole stack.
    pub async fn execute(&self, req: Request, opts: Options) -> Result<Response> {
        let first = Next {
            layers: self.layers.clone(),
            index: 0,
            handler: self.handler.clone(),
        };
        first.run(req, opts).await
    }

    /// Return a copy of this stack with an additional layer pushed after all
    /// existing layers (still outside the handler), or at `position`.
    #[allow(dead_code)]
    pub(crate) fn layers(&self) -> &[Arc<dyn Middleware>] {
        &self.layers
    }

    /// The terminal handler.
    #[allow(dead_code)]
    pub(crate) fn handler(&self) -> &Arc<dyn Handler> {
        &self.handler
    }
}

impl fmt::Debug for Stack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stack")
            .field("layers", &self.layers.len())
            .finish()
    }
}

struct FnMiddleware<F>(F);

#[async_trait]
impl<F, Fut> Middleware for FnMiddleware<F>
where
    F: Fn(Request, Options, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response>> + Send + 'static,
{
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        (self.0)(req, opts, next).await
    }
}

/// Wrap a closure as a [`Middleware`].
pub fn middleware_fn<F, Fut>(f: F) -> impl Middleware
where
    F: Fn(Request, Options, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response>> + Send + 'static,
{
    FnMiddleware(f)
}

struct FnHandler<F>(F);

#[async_trait]
impl<F, Fut> Handler for FnHandler<F>
where
    F: Fn(Request, Options) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response>> + Send + 'static,
{
    async fn handle(&self, req: Request, opts: Options) -> Result<Response> {
        (self.0)(req, opts).await
    }
}

/// Wrap a closure as a [`Handler`] (convenience for custom transports).
pub fn handler_fn<F, Fut>(f: F) -> impl Handler
where
    F: Fn(Request, Options) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response>> + Send + 'static,
{
    FnHandler(f)
}
