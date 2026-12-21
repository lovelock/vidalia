//! Criterion benchmarks for the middleware pipeline.
//!
//! Run with: `cargo bench --bench pipeline`

#![allow(clippy::result_large_err)]
use std::hint::black_box;
use std::sync::Arc;

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use futures_util::FutureExt;
use http::{Method, StatusCode, Uri, Version};
use vidalia::core::body::Body;
use vidalia::core::options::Options;
use vidalia::core::request::Request;
use vidalia::core::response::Response;
use vidalia::core::stack::{handler_fn, middleware_fn, Middleware, Stack};

fn empty_stack(layer_count: usize) -> Stack {
    let mut layers: Vec<Arc<dyn Middleware>> = Vec::with_capacity(layer_count);
    for _ in 0..layer_count {
        layers.push(Arc::new(middleware_fn(|req, opts, next| async move {
            next.run(req, opts).await
        })));
    }
    let handler = handler_fn(|_req: Request, _opts: Options| async move {
        Ok::<_, vidalia::AsyncError>(Response::new(StatusCode::OK, "ok"))
    });
    Stack::new(layers, Arc::new(handler))
}

fn header_stack(layer_count: usize) -> Stack {
    let mut layers: Vec<Arc<dyn Middleware>> = Vec::with_capacity(layer_count);
    for index in 0..layer_count {
        layers.push(Arc::new(middleware_fn(move |mut req, opts, next| async move {
            let name = format!("x-bench-{index}");
            if let Ok(name) = http::HeaderName::from_bytes(name.as_bytes()) {
                req.headers_mut().insert(name, http::HeaderValue::from_static("1"));
            }
            let mut resp = next.run(req, opts).await?;
            resp.headers_mut()
                .insert("x-bench-done", http::HeaderValue::from_static("1"));
            Ok(resp)
        })));
    }
    let handler = handler_fn(|req: Request, _opts: Options| async move {
        Ok::<_, vidalia::AsyncError>(Response::new(StatusCode::OK, req.into_body()))
    });
    Stack::new(layers, Arc::new(handler))
}

fn body_stack() -> Stack {
    let handler = handler_fn(|req: Request, _opts: Options| async move {
        Ok::<_, vidalia::AsyncError>(Response::new(StatusCode::OK, req.into_body()))
    });
    Stack::new(Vec::new(), Arc::new(handler))
}

fn request(method: Method, body: Body) -> Request {
    let mut req = Request::new(method, Uri::from_static("http://bench.invalid/items"));
    req.set_version(Version::HTTP_11);
    *req.body_mut() = body;
    req
}

fn stream_body(size: usize) -> Body {
    let chunk = Bytes::from(vec![0xCD; 4096]);
    let chunks = size.div_ceil(chunk.len());
    let stream = futures_util::stream::iter((0..chunks).map(move |_| Ok(chunk.clone())));
    Body::from_stream(stream)
}

fn bench_empty_and_header_layers(c: &mut Criterion) {
    let mut group = c.benchmark_group("empty_middleware");
    for layers in [0usize, 1, 5, 10] {
        let stack = empty_stack(layers);
        group.bench_with_input(BenchmarkId::from_parameter(layers), &layers, |b, _| {
            b.iter(|| {
                let req = request(Method::GET, Body::empty());
                let future = stack.execute(req, Options::default());
                black_box(future.now_or_never().expect("ready").expect("response"))
            });
        });
    }
    group.finish();

    let mut group = c.benchmark_group("header_middleware");
    for layers in [1usize, 5] {
        let stack = header_stack(layers);
        group.bench_with_input(BenchmarkId::from_parameter(layers), &layers, |b, _| {
            b.iter(|| {
                let req = request(Method::GET, Body::empty());
                let future = stack.execute(req, Options::default());
                black_box(future.now_or_never().expect("ready").expect("response"))
            });
        });
    }
    group.finish();
}

fn bench_body_passthrough(c: &mut Criterion) {
    const BODY_SIZE: usize = 64 * 1024;
    let stack = body_stack();
    let payload = Bytes::from(vec![0xEF; BODY_SIZE]);

    let mut group = c.benchmark_group("body_passthrough");
    group.throughput(Throughput::Bytes(BODY_SIZE as u64));

    group.bench_function("bytes", |b| {
        b.iter(|| {
            let req = request(Method::POST, Body::from_bytes(payload.clone()));
            let future = stack.execute(req, Options::default());
            black_box(future.now_or_never().expect("ready").expect("response"))
        });
    });

    group.bench_function("stream", |b| {
        b.iter(|| {
            let req = request(Method::POST, stream_body(BODY_SIZE));
            let future = stack.execute(req, Options::default());
            black_box(future.now_or_never().expect("ready").expect("response"))
        });
    });

    group.finish();
}

criterion_group!(benches, bench_empty_and_header_layers, bench_body_passthrough);
criterion_main!(benches);
