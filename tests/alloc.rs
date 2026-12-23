//! Counting-allocator regression gate for the hot path.
//!
//! Verifies that a normal request through the onion pipeline:
//! - does not copy body bytes (the `Bytes` payload is moved/refcounted only),
//! - does not deep-copy the whole request `HeaderMap`.
//!
//! Only the known per-layer `BoxFuture` allocation is allowed.

#![allow(clippy::result_large_err)]
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use futures_util::FutureExt;
use http::{Extensions, HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version};
use vidalia::core::body::Body;
use vidalia::core::options::Options;
use vidalia::core::request::Request;
use vidalia::core::response::Response;
use vidalia::core::stack::{handler_fn, middleware_fn, Middleware, Stack};

struct CountingAllocator;

static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static ALLOCATED_BYTES: AtomicUsize = AtomicUsize::new(0);

impl CountingAllocator {
    fn record(size: usize) {
        if COUNTING.load(Ordering::SeqCst) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            ALLOCATED_BYTES.fetch_add(size, Ordering::Relaxed);
        }
    }
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        Self::record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        Self::record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        Self::record(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

#[derive(Clone, Copy, Debug)]
struct Measure {
    allocations: usize,
    bytes: usize,
}

fn measure<T>(f: impl FnOnce() -> T) -> (T, Measure) {
    ALLOCATIONS.store(0, Ordering::SeqCst);
    ALLOCATED_BYTES.store(0, Ordering::SeqCst);
    COUNTING.store(true, Ordering::SeqCst);
    let output = f();
    COUNTING.store(false, Ordering::SeqCst);
    (
        output,
        Measure {
            allocations: ALLOCATIONS.load(Ordering::SeqCst),
            bytes: ALLOCATED_BYTES.load(Ordering::SeqCst),
        },
    )
}

fn stack_with_layers(layers: usize) -> Stack {
    let mut stack_layers: Vec<Arc<dyn Middleware>> = Vec::with_capacity(layers);
    for _ in 0..layers {
        stack_layers.push(Arc::new(middleware_fn(|req, opts, next| async move {
            next.run(req, opts).await
        })));
    }
    let handler = handler_fn(|req: Request, _opts: Options| async move {
        let (_method, _uri, headers, body, _extensions, _version) = req.into_parts();
        let response = Response::from_parts(
            StatusCode::OK,
            headers,
            body,
            Extensions::new(),
            Version::HTTP_11,
        );
        Ok::<_, vidalia::AsyncError>(response)
    });
    Stack::new(stack_layers, Arc::new(handler))
}

fn run(stack: &Stack, req: Request) -> Response {
    let future = stack.execute(req, Options::default());
    future
        .now_or_never()
        .expect("pipeline should be ready")
        .expect("request should succeed")
}

#[test]
#[allow(clippy::vec_init_then_push)]
fn hot_path_does_not_copy_body_or_headers() {
    const LAYERS: usize = 5;
    const BODY_SIZE: usize = 256 * 1024;
    const HEADER_COUNT: usize = 32;
    const HEADER_VALUE_SIZE: usize = 1024;

    let stack = stack_with_layers(LAYERS);

    // Baseline: empty layers plus the handler's BoxFuture.
    let (_, empty_measure) = measure(|| {
        let req = Request::new(Method::GET, Uri::from_static("http://bench.invalid/empty"));
        run(&stack, req)
    });
    assert_eq!(
        empty_measure.allocations,
        LAYERS + 1,
        "expected one BoxFuture allocation per layer plus the handler"
    );

    // Body pass-through: the 256 KiB payload must not be copied.
    let payload = Bytes::from(vec![0xAB; BODY_SIZE]);
    let payload_ptr = payload.as_ptr();
    let req = {
        let mut req = Request::new(
            Method::POST,
            Uri::from_static("http://bench.invalid/upload"),
        );
        *req.body_mut() = Body::from_bytes(payload.clone());
        req
    };
    drop(payload);
    let (response, body_measure) = measure(|| run(&stack, req));
    assert_eq!(
        body_measure.allocations,
        LAYERS + 1,
        "body pass-through must not allocate extra buffers"
    );
    assert!(
        body_measure.bytes < BODY_SIZE / 8,
        "allocated {} bytes for a {BODY_SIZE}-byte body; body bytes were copied",
        body_measure.bytes
    );
    match response.into_body() {
        Body::Bytes(bytes) => assert_eq!(
            bytes.as_ptr(),
            payload_ptr,
            "body bytes changed address; expected zero-copy move/refcount"
        ),
        other => panic!("expected Bytes body, got {other:?}"),
    }

    // Header pass-through: the ~32 KiB HeaderMap must not be deep-cloned.
    let mut headers = HeaderMap::with_capacity(HEADER_COUNT);
    for index in 0..HEADER_COUNT {
        let name = HeaderName::from_bytes(format!("x-regression-{index}").as_bytes())
            .expect("valid header name");
        let value =
            HeaderValue::from_bytes(&vec![b'v'; HEADER_VALUE_SIZE]).expect("valid header value");
        headers.insert(name, value);
    }
    let header_payload_bytes = HEADER_COUNT * HEADER_VALUE_SIZE;
    let mut req = Request::new(
        Method::GET,
        Uri::from_static("http://bench.invalid/headers"),
    );
    *req.headers_mut() = headers;
    let (response, header_measure) = measure(|| run(&stack, req));
    assert_eq!(
        header_measure.allocations,
        LAYERS + 1,
        "header pass-through must not allocate extra buffers"
    );
    // Each BoxFuture state holds Request/Response/Options by value (~1.5 KiB
    // per layer); a HeaderMap deep copy would add at least `header_payload_bytes`.
    assert!(
        header_measure.bytes < header_payload_bytes / 2,
        "allocated {} bytes for {header_payload_bytes} bytes of headers; headers were deep-copied",
        header_measure.bytes
    );
    assert_eq!(response.headers().len(), HEADER_COUNT);

    // Inactive built-in layers must be skipped before their futures are
    // boxed, leaving only the terminal handler's BoxFuture allocation.
    // Kept in this same `#[test]` because the counting allocator is global:
    // parallel test threads would contaminate the measurement.
    {
        #[cfg(feature = "cookies")]
        use vidalia::middleware::Cookies;
        #[cfg(any(
            feature = "decompress",
            feature = "gzip",
            feature = "deflate",
            feature = "brotli",
            feature = "zstd"
        ))]
        use vidalia::middleware::Decompress;
        #[cfg(feature = "redirect")]
        use vidalia::middleware::Redirect;
        #[cfg(feature = "retry")]
        use vidalia::middleware::Retry;
        use vidalia::middleware::{HttpErrors, RedirectPolicy};

        let mut layers: Vec<Arc<dyn Middleware>> = Vec::new();
        layers.push(Arc::new(HttpErrors::new()));
        #[cfg(feature = "retry")]
        layers.push(Arc::new(Retry::new()));
        #[cfg(feature = "redirect")]
        layers.push(Arc::new(Redirect::new()));
        #[cfg(feature = "cookies")]
        layers.push(Arc::new(Cookies::new()));
        #[cfg(any(
            feature = "decompress",
            feature = "gzip",
            feature = "deflate",
            feature = "brotli",
            feature = "zstd"
        ))]
        layers.push(Arc::new(Decompress::new()));

        let handler = handler_fn(|_req: Request, _opts: Options| async move {
            Ok::<_, vidalia::AsyncError>(Response::empty(StatusCode::OK))
        });
        let stack = Stack::new(layers, Arc::new(handler));

        let mut opts = Options::default();
        opts.http_errors = false;
        opts.retry = None;
        opts.redirect = RedirectPolicy::disabled();
        #[cfg(feature = "cookies")]
        {
            opts.cookie_store = None;
        }
        opts.decompress = false;

        let req = Request::new(Method::GET, Uri::from_static("http://bench.invalid/"));
        let (result, measure) = measure(|| {
            stack
                .execute(req, opts)
                .now_or_never()
                .expect("pipeline should be ready")
                .expect("request should succeed")
        });
        assert_eq!(result.status(), StatusCode::OK);
        assert_eq!(
            measure.allocations, 1,
            "inactive built-in layers must be skipped, leaving only the handler BoxFuture"
        );
    }
}
