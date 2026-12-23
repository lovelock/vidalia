//! Criterion benchmarks for the middleware pipeline.
//!
//! Run with: `cargo bench --bench pipeline`

#![allow(clippy::result_large_err)]
use std::hint::black_box;
use std::sync::Arc;

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use futures_util::FutureExt;
use http::{HeaderName, Method, StatusCode, Uri, Version};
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
    // Pre-build header names once so the hot path performs no string
    // formatting/allocation per request.
    let names: Vec<HeaderName> = (0..layer_count)
        .map(|index| HeaderName::from_bytes(format!("x-bench-{index}").as_bytes()).unwrap())
        .collect();
    let mut layers: Vec<Arc<dyn Middleware>> = Vec::with_capacity(layer_count);
    for name in names {
        let name = Arc::new(name);
        layers.push(Arc::new(middleware_fn(move |mut req, opts, next| {
            let name = name.clone();
            async move {
                req.headers_mut()
                    .insert((*name).clone(), http::HeaderValue::from_static("1"));
                let mut resp = next.run(req, opts).await?;
                resp.headers_mut()
                    .insert("x-bench-done", http::HeaderValue::from_static("1"));
                Ok(resp)
            }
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

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    group.bench_function("stream", |b| {
        b.iter(|| {
            runtime.block_on(async {
                let req = request(Method::POST, stream_body(BODY_SIZE));
                let resp = stack.execute(req, Options::default()).await.unwrap();
                let collected = resp.into_body().collect().await.unwrap();
                black_box(collected);
            })
        });
    });

    group.finish();
}

fn bench_retry_clone(c: &mut Criterion) {
    let mut group = c.benchmark_group("retry_clone");
    for (label, size) in [("empty", 0usize), ("64kib", 64 * 1024)] {
        let mut req = request(
            Method::POST,
            Body::from_bytes(Bytes::from(vec![0xAB; size])),
        );
        req.headers_mut()
            .insert("x-retry-bench", http::HeaderValue::from_static("1"));
        group.bench_function(label, |b| {
            b.iter(|| {
                let cloned = req.try_clone().expect("bytes body is replayable");
                black_box(cloned);
            });
        });
    }
    group.finish();
}

#[cfg(not(feature = "blocking"))]
fn bench_blocking_facade(_: &mut Criterion) {}

#[cfg(not(feature = "hyper"))]
fn bench_hyper_util_baseline(_: &mut Criterion) {}

#[cfg(feature = "blocking")]
fn bench_blocking_facade(c: &mut Criterion) {
    use std::io::Read;
    use vidalia::Client;

    let make_client = |minimal: bool| {
        let handler = handler_fn(|_req: Request, _opts: Options| async move {
            Ok::<_, vidalia::AsyncError>(Response::new(StatusCode::OK, "ok"))
        });
        let builder = Client::builder()
            .base_uri("http://bench.invalid/")
            .unwrap()
            .handler(handler);
        let builder = if minimal {
            builder.without_default_middleware()
        } else {
            builder
        };
        builder.build().unwrap()
    };
    let default_client = make_client(false);
    let minimal_client = make_client(true);

    let mut group = c.benchmark_group("blocking_facade");
    group.bench_function("default_stack_bytes", |b| {
        b.iter(|| {
            let resp = default_client.get("/items").send().unwrap();
            black_box(resp.bytes().unwrap());
        });
    });
    group.bench_function("minimal_stack_bytes", |b| {
        b.iter(|| {
            let resp = minimal_client.get("/items").send().unwrap();
            black_box(resp.bytes().unwrap());
        });
    });
    group.bench_function("default_stack_reader", |b| {
        b.iter(|| {
            let resp = default_client.get("/items").send().unwrap();
            let mut reader = resp.into_reader();
            let mut out = Vec::with_capacity(2);
            reader.read_to_end(&mut out).unwrap();
            black_box(out);
        });
    });
    group.finish();
}

#[cfg(feature = "hyper")]
fn bench_hyper_util_baseline(c: &mut Criterion) {
    use hyper_util::client::legacy::Client as LegacyClient;
    use hyper_util::rt::TokioExecutor;
    use std::net::TcpListener as StdTcpListener;
    use std::sync::mpsc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use vidalia::AsyncClient;

    let std_listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std_listener.local_addr().unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let server_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        server_runtime.block_on(async move {
            let listener = TcpListener::from_std(std_listener).unwrap();
            let _ = ready_tx.send(());
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .await;
                });
            }
        });
    });
    ready_rx.recv().unwrap();

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let bare: LegacyClient<_, String> = LegacyClient::builder(TokioExecutor::new()).build_http();
    let url = format!("http://{addr}/baseline");
    let client = AsyncClient::builder().build().unwrap();
    #[cfg(feature = "blocking")]
    let blocking_client = vidalia::Client::builder().build().unwrap();
    #[cfg(feature = "blocking")]
    let blocking_minimal = vidalia::Client::builder()
        .without_default_middleware()
        .build()
        .unwrap();

    let mut group = c.benchmark_group("network_baseline");
    group.bench_function("bare_hyper_util", |b| {
        b.iter(|| {
            runtime.block_on(async {
                let req = http::Request::builder()
                    .method(Method::GET)
                    .uri(&url)
                    .body(String::new())
                    .unwrap();
                let resp = bare.request(req).await.unwrap();
                let body = http_body_util::BodyExt::collect(resp.into_body())
                    .await
                    .unwrap()
                    .to_bytes();
                black_box(body);
            })
        });
    });
    group.bench_function("vidalia_async", |b| {
        b.iter(|| {
            runtime.block_on(async {
                let resp = client.get(&url).send().await.unwrap();
                let body = resp.bytes().await.unwrap();
                black_box(body);
            })
        });
    });
    #[cfg(feature = "blocking")]
    {
        group.bench_function("vidalia_blocking", |b| {
            b.iter(|| {
                let resp = blocking_client.get(&url).send().unwrap();
                black_box(resp.bytes().unwrap());
            })
        });
        group.bench_function("vidalia_blocking_minimal", |b| {
            b.iter(|| {
                let resp = blocking_minimal.get(&url).send().unwrap();
                black_box(resp.bytes().unwrap());
            })
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_empty_and_header_layers,
    bench_body_passthrough,
    bench_retry_clone,
    bench_blocking_facade,
    bench_hyper_util_baseline
);
criterion_main!(benches);
