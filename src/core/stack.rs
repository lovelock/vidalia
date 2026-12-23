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

    /// Whether this layer is a pure pass-through for `opts` and can be
    /// skipped entirely.
    ///
    /// Built-in layers override this when their early return is a plain
    /// `next.run(req, opts)`; users normally leave the default.
    fn is_noop(&self, _opts: &Options) -> bool {
        false
    }
}

struct Chain {
    layers: Box<[Arc<dyn Middleware>]>,
    handler: Arc<dyn Handler>,
}

/// The remaining inner layers and terminal handler.
///
/// `Next` is cloneable and `'static`: it can be moved into spawned futures and
/// invoked multiple times (retries, redirects, request hedging).
#[derive(Clone)]
pub struct Next {
    chain: Arc<Chain>,
    index: usize,
}

impl Next {
    /// Invoke the next layer, or the terminal handler if none remain.
    pub async fn run(&self, req: Request, opts: Options) -> Result<Response> {
        let mut index = self.index;
        while let Some(layer) = self.chain.layers.get(index) {
            if layer.is_noop(&opts) {
                index += 1;
                continue;
            }
            let next = Next {
                chain: Arc::clone(&self.chain),
                index: index + 1,
            };
            return layer.handle(req, opts, next).await;
        }
        self.chain.handler.handle(req, opts).await
    }
}

impl fmt::Debug for Next {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Next")
            .field("index", &self.index)
            .field("total_layers", &self.chain.layers.len())
            .finish()
    }
}

/// An assembled middleware stack: ordered outer-to-inner layers over a
/// terminal handler.
#[derive(Clone)]
pub struct Stack {
    chain: Arc<Chain>,
}

impl Stack {
    /// Assemble a stack. Layers are ordered outermost first.
    pub fn new(layers: Vec<Arc<dyn Middleware>>, handler: Arc<dyn Handler>) -> Self {
        Self {
            chain: Arc::new(Chain {
                layers: layers.into_boxed_slice(),
                handler,
            }),
        }
    }

    /// Run a request through the whole stack.
    pub async fn execute(&self, req: Request, opts: Options) -> Result<Response> {
        if self.chain.layers.is_empty() {
            return self.chain.handler.handle(req, opts).await;
        }
        let first = Next {
            chain: Arc::clone(&self.chain),
            index: 0,
        };
        first.run(req, opts).await
    }

    /// Return a copy of this stack with an additional layer pushed after all
    /// existing layers (still outside the handler), or at `position`.
    #[allow(dead_code)]
    pub(crate) fn layers(&self) -> &[Arc<dyn Middleware>] {
        &self.chain.layers
    }

    /// The terminal handler.
    #[allow(dead_code)]
    pub(crate) fn handler(&self) -> &Arc<dyn Handler> {
        &self.chain.handler
    }
}

impl fmt::Debug for Stack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stack")
            .field("layers", &self.chain.layers.len())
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
