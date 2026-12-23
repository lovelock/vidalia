# vidalia

`vidalia` is a Rust HTTP client built around **onion middleware**:

- Provides a **blocking** facade `Client` by default (the calling thread drives requests and response bodies; a private single-threaded Tokio runtime drives I/O and timers in the background, without exposing async signatures to callers); it also provides an async facade `AsyncClient` that shares the same middleware and configuration model.
- Middleware are ordinary `async` trait implementations or closures (`Middleware` / `Next`). Each layer receives an owned `Request` and `Options`, modifies them in place, and moves them by value to the next layer; the response returns along the same path. `Next` is cloneable, `'static`, and callable 0..n times, so retry, redirect, request hedging, and other policies can be written as ordinary business middleware.
- No `tower` / `Service` / `Layer`; the protocol stack is built directly on `hyper` + `hyper-util` (HTTP/1.1, HTTP/2, connection pool, streaming body). TLS uses `rustls` (`hyper-rustls`) by default, with `native-tls` optional.
- Zero-copy hot path: normal requests do not copy body bytes or deep-copy the entire request headers (`tests/alloc.rs` uses a counting allocator as a regression allocation gate).

See [`DESIGN.md`](DESIGN.md) for design details.

## Default middleware stack

The default stack is assembled from outer to inner:

```text
HttpErrors → Retry → Redirect → Cookies → [user middleware added via .push, in push order] → Decompress → Handler
```

- `HttpErrors`: Converts 4xx/5xx into `Error::HttpStatus` while preserving the response, so `err.response()?.text()?` works.
- `Retry`: Retries idempotent requests when `Options.retry` is configured, replaying replayable bodies according to the policy; the response body is drained with a bound before retry (at most 64 KiB / 250 ms). When a policy is active, every `Ok` return is annotated with `RetryCount` (including the early return with 0 retries for non-replayable bodies); `Err` has no response to attach extensions to. Without a configured policy, this layer is skipped. `Retry-After` is truncated by `max_delay`.
- `Redirect`: Follows 301/302/303/307/308, supports relative `Location`, strips sensitive headers cross-origin, enforces a hop limit, and writes the `RedirectHistory` extension.
- `Cookies`: Maintains request/response cookies through `CookieStore` (with built-in `MemoryCookieStore`); `Secure` cookies from non-HTTPS origins are ignored and do not overwrite existing cookies; single-label TLD `Domain` values are rejected (no full public suffix list).
- `Decompress`: Streaming-decodes gzip/deflate/brotli/zstd according to `Content-Encoding` before the application sees the response, without buffering the whole body; `deflate` decodes as RFC 1950 zlib (with raw deflate fallback compatibility). When `Content-Encoding` is present, empty responses/HEAD/204/304/`Content-Length: 0` bypass the decoder; HEAD and 304 retain the `Content-Encoding`/`Content-Length` describing the selected representation, while 204/1xx and other known empty-body responses still have both headers removed. Error types carried in the decode stream, such as `Timeout`/`Body`, propagate unchanged.
- User middleware added via `.push()` sits between the built-in policies and `Decompress`, so it runs again on every retry/redirect, and it sees the decompressed streaming response.
- `.without_default_middleware()` disables the default built-in layers, allowing manual `push(HttpErrors)`, `push(Retry)`, etc.; built-in layers with no corresponding configuration in the default stack are skipped at dispatch time via `Middleware::is_noop(&opts)` (their futures are not boxed).

## Cargo features

`vidalia`'s features can be trimmed as needed:

| Feature | Default | Description |
| --- | :---: | --- |
| `blocking` | ✓ | Blocking facade `Client` / `Response` / `RequestBuilder` |
| `hyper` | ✓ | Real transport, connection pool, HTTP/1.1 based on `hyper` + `hyper-util` |
| `rustls-tls` | ✓ | Default TLS backend (`hyper-rustls` + `rustls`/ring + webpki roots) |
| `native-tls` |  | Optional native TLS backend (`hyper-tls` + `native-tls`) |
| `http2` | ✓ | HTTP/2 support (ALPN / prior knowledge / `http2_only`) |
| `proxy` |  | HTTP proxy (absolute-form) and HTTPS proxy (CONNECT tunnel) |
| `redirect` | ✓ | Redirect middleware |
| `retry` | ✓ | Retry middleware and `RetryPolicy` |
| `cookies` | ✓ | Cookie middleware, `CookieStore` trait and in-memory implementation |
| `decompress` | ✓ | Decompression middleware, equivalent to enabling `gzip` + `deflate` + `brotli` + `zstd` |
| `gzip` / `deflate` / `brotli` / `zstd` | via `decompress` | Individual streaming decoder |
| `json` | ✓ | `json()` convenience methods for request body/response body (`serde` / `serde_json`) |
| `multipart` |  | `Multipart` form body builder |
| `history` |  | Optional request snapshot middleware `History` (must be manually `.push()`ed) |
| `mock` |  | `MockHandler` for testing the full pipeline without network |
| `full` |  | Enables all common capabilities except `native-tls` |

## Quick Start

### Blocking client (default)

```rust
use std::time::Duration;
use vidalia::header;
use vidalia::Client;

fn main() -> Result<(), vidalia::Error> {
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    let response = client
        .get("https://example.com/")
        .header(header::ACCEPT, "application/json")?
        .send()?;

    println!("status: {}", response.status());
    println!("body: {}", response.text()?);
    Ok(())
}
```

### Async client

```rust
use vidalia::AsyncClient;

#[tokio::main]
async fn main() -> Result<(), vidalia::AsyncError> {
    let client = AsyncClient::builder().build()?;
    let response = client.get("https://example.com/").send().await?;
    println!("status: {}", response.status());
    Ok(())
}
```

### Custom middleware

```rust
use std::time::Instant;

use vidalia::core::error::Result;
use vidalia::core::response::Response;
use vidalia::middleware::{async_trait, HeaderValue, Middleware, Next};
use vidalia::{Client, Options, Request};

struct TimingMiddleware;

#[async_trait]
impl Middleware for TimingMiddleware {
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        let started = Instant::now();
        req.headers_mut()
            .insert("x-demo-client", HeaderValue::from_static("vidalia"));
        let mut response = next.run(req, opts).await?;
        let elapsed = started.elapsed().as_millis().to_string();
        if let Ok(value) = HeaderValue::from_str(&elapsed) {
            response.headers_mut().insert("x-elapsed-ms", value);
        }
        Ok(response)
    }
}

fn main() -> Result<(), vidalia::Error> {
    let client = Client::builder().push(TimingMiddleware).build()?;
    let response = client.get("https://example.com/").send()?;
    println!("status: {}", response.status());
    Ok(())
}
```

You can also write closure middleware with `push_fn(|req, opts, next| async move { ... })` or the middleware's `middleware_fn`.

### Header constants

`vidalia::header` re-exports the standard constants from `http::header` (`CONTENT_TYPE`, `ACCEPT`, `AUTHORIZATION`, `COOKIE`, `SET_COOKIE`, `LOCATION`, `USER_AGENT`, etc.) and additionally provides `HeaderName` constants for common custom headers: `X_REQUEST_ID`, `X_CORRELATION_ID`, `X_API_KEY`, `X_IDEMPOTENCY_KEY`, `X_FORWARDED_FOR`, `X_FORWARDED_HOST`, `X_FORWARDED_PROTO`, `X_REAL_IP`. These constants can be used directly with `default_header`, the request builder's `header`, and `headers().get()`, without hand-writing strings.

```rust
use vidalia::header;

let response = client
    .get("/items")
    .header(header::ACCEPT, "application/json")?
    .header(header::X_REQUEST_ID, "req-42")?
    .send()?;
let content_type = response.headers().get(header::CONTENT_TYPE);
```

### Offline testing with MockHandler

```rust
use vidalia::{AsyncClient, MockHandler};

#[tokio::main]
async fn main() -> Result<(), vidalia::AsyncError> {
    let mock = MockHandler::ok("hello from mock");
    let client = AsyncClient::builder().handler(mock.clone()).build()?;
    let response = client.get("https://example.invalid/").send().await?;
    assert_eq!(response.text().await?, "hello from mock");
    println!("recorded: {}", mock.record_requests().lock().unwrap().len());
    Ok(())
}
```

Requires enabling the `mock` feature (to omit `tokio::main`, you can hide it with `# #[tokio::main]`).

## TLS configuration

`rustls-tls` (`rustls` + ring + webpki roots) is enabled by default; `native-tls` is an optional backend. When both are enabled, the build script emits a compile-time warning and rustls is selected by default; you can explicitly choose a backend with `.tls_backend(TlsBackend::NativeTls)`. `TlsBackend::Auto` automatically selects when only one backend is enabled; with no backend enabled there is no TLS capability.

```rust
use vidalia::{AsyncClient, TlsBackend};

fn main() -> Result<(), vidalia::Error> {
    let client = AsyncClient::builder()
        .tls_backend(TlsBackend::Rustls)
        .tls_ca_cert_der(include_bytes!("tests/fixtures/ca.der"))
        .build()?;
    let _ = client;
    Ok(())
}
```

- `.tls_config(TlsConfig::new(...))` sets the backend, CA certificate DER list, and client certificate identity all at once.
- `.tls_ca_cert_der(der)` appends one DER-encoded X.509 certificate to the custom CA root list (can be called multiple times to accumulate); **once at least one custom CA is provided, it replaces the default trust roots**: rustls no longer loads webpki roots, and native-tls disables platform built-in roots (`disable_built_in_roots(true)`). When empty and `verify_tls` is true, rustls uses webpki roots and native-tls uses platform/built-in roots.
- `.tls_client_identity_pkcs8(cert_der, key_pkcs8_der)` configures an mTLS client certificate and PKCS#8 DER private key.
- `.verify_tls(false)` disables certificate verification; TLS handshake errors on both direct connections and after proxy CONNECT are mapped to `Error::Tls` (preserving the original error as `source`); only TCP/DNS connection failures are mapped to `Error::Connect`.
- When no TLS feature (`rustls-tls`/`native-tls`) is enabled, requesting `https://` returns `Error::Tls` before connecting, rather than falsely reporting `Error::Connect`.
- `.base_uri(...)` rejects base URLs containing userinfo (returns `Error::Builder`); put credentials in each request URL instead (they are converted to `Authorization: Basic` and userinfo is removed from the URI/Host), or use `.basic_auth()`/`.bearer_auth()`.

## Proxy

After configuring `ProxyConfig`:

- `http://` targets: the client sends an absolute-form request to the proxy (`GET http://host/path HTTP/1.1`), adding `Proxy-Authorization: Basic ...` if the proxy URL contains credentials. A 407 from a forward proxy is uniformly mapped to `Error::Proxy`.
- `https://` targets: first send `CONNECT host:port HTTP/1.1` to the proxy; after the proxy returns 2xx, complete the TLS handshake on that tunnel and then send a normal HTTP/1.1 request (requires `rustls-tls` or `native-tls`; with no TLS enabled, requesting `https://` returns `Error::Tls`). The CONNECT response header read limit is strictly 64 KiB (exceeding it returns `Error::Proxy`, without reading a single extra byte), and tunnel bytes remaining in the same TCP packet immediately after the response headers are preserved.
- Unreachable proxies, rejected CONNECTs (including 407), manual proxy exchange errors (including tunnel write/read failures), etc. are mapped to `Error::Proxy`, preserving the underlying error as `source`.
- Timeout semantics: `connect_timeout` constrains only the connection establishment phase (TCP connect, proxy CONNECT tunnel handshake, TLS handshake, protocol readiness of a new HTTP/2 connection — including through a proxy). Waiting for response headers (including `send_request` on a new HTTP/2 connection) and reading the response body are constrained only by the total `timeout`; on the manual connection path, every wait phase is constrained by both `min(connect_timeout deadline, timeout deadline)`, so the total `timeout` never becomes ineffective. If the total timeout is shorter than the connection phase's `connect_timeout`, the connection phase reports `TimeoutPhase::Connect` with the total timeout's deadline and duration; a response-header wait timeout reports `TimeoutPhase::ResponseHead`.
- "Protocol readiness" for a new HTTP/2 connection is defined by receiving a **complete and valid server initial `SETTINGS` frame**: it validates the 9-byte frame header (24-bit length, type `0x4`, ACK flag not set, stream id `0`, length a multiple of 6 and at most 16384 bytes) and the complete payload, supporting arbitrary fragmentation/byte-by-byte arrival (remaining bytes are left intact for hyper to read). Readiness is no longer decided by an arbitrary first byte, and a server sending the client connection preface magic is not accepted (it is an illegal prefix). On EOF, underlying I/O error, hyper connection task exiting early, or an illegal/oversized/non-`SETTINGS` prefix, it wakes immediately and returns a non-timeout `Error::Connect`, without waiting for the deadline or falsely reporting `Timeout(Connect)`/`Timeout(ResponseHead)`; the underlying read `std::io::Error` and hyper connection task error are preserved as the original `source` (`ConnectError::source()` / the standard `source()` chain can downcast back to the original type, and nested internal wrappers do not produce duplicate display nodes).
- Userinfo in URLs (the initial request URL and redirect `Location`) is converted to `Authorization: Basic` (if Authorization is not already set) and removed from the URI and `Host`; neither the direct nor the proxied absolute-form request line leaks userinfo. Cross-origin redirects also remove the old `Host`/sensitive headers. `Host` omits the port only for default ports (http:80, https:443); non-default ports such as `http://host:443` keep `:port`.
- IPv6 literal targets (`http://[::1]:port/`) and IPv6 proxy addresses are supported on direct and manual/pooled paths (brackets are stripped when connecting and zone identifiers are handled, while `Host` keeps brackets).

## Connection reuse and blocking facade

- Setting `proxy`, `connect_timeout`, or `on_stats` does not force a new connection per request: HTTP/1.1 and HTTP/2 senders are reused through an internal manual connection pool keyed by `(scheme, host, port, proxy, verify_tls, http_version)`, reconnecting only when a pooled connection is closed/expired. A new HTTP/2 connection is placed in the pool only after the first request successfully receives a response; handshake/request failures do not leave unusable senders behind. The manual pool retains at most 16 keys, up to 4 idle senders per key; senders idle for more than 60 seconds are cleaned up on subsequent `take`/`put` (no background timer task), and empty keys and over-limit keys are evicted by least recent use. `on_stats` and `progress` measure on pooled request/response bodies without breaking framing such as `Content-Length` (progress wrapping does not degrade to chunked).
- Response body wrappers preserve `HttpBody::is_end_stream` / `size_hint`: empty response bodies (204/304/HEAD, `Content-Length: 0`, or directly `Body::Empty`) immediately return manually pooled connections even if the caller drops the body without reading it. Conversely, a non-empty response body carried by a newly created HTTP/1.1 connection (direct, TLS, or proxied manual path) that is dropped with the response before being fully read causes the connection to be conservatively aborted and the underlying socket closed rather than returned to the pool, preventing half-read connections from being reused by later requests; the sender is returned only after the response body is fully read, and a body read error discards the connection. `on_stats` finalizes once when the response body finishes reading, errors, or the response is dropped early, and records the real connection establishment time `connect_time`.
- The blocking facade `Response`'s `bytes()` caches a replayable error after failure (preserving the `source` chain and inner known error types: repeated/concurrent calls can still use `is_timeout`/`is_connect`/`is::<E>()`/`downcast_ref::<E>()` to discriminate; `downcast_ref` on the standard `std::error::Error::source()` chain can also access the original inner error object, and the internal `SharedSource` wrapper is transparently skipped in the standard `source()` chain, producing no duplicate display text nodes), and repeated/concurrent calls return the same error; after failure, `into_body()`/`into_reader()` replays the error stream instead of returning an empty body; the `io::Error` returned by `SyncBodyReader::read` preserves the error kind (timeout is `TimedOut`, connection failure is `ConnectionAborted`, others are `Other`) as well as the full source chain and nested types. Response holds the runtime's `Arc`, so it remains readable after dropping `Client`. Degradation contract: `CoreError::HttpStatus(HttpStatusError)` contains a non-`Sync` `Response`/streaming body and cannot be preserved as a source object of `Box<dyn Error + Send + Sync>`; `io_error_from_core` downgrades it to `BodyError` (the message includes the status code and text), whose status/method/uri can still be read from the message, and the standard source chain can downcast to `BodyError` rather than `HttpStatusError`.
- Blocking facade request preparation, middleware stack execution, and response body reading are driven directly by the calling thread (entering the private runtime handle during this to preserve Tokio timer/IO context); the private background thread only drives transport I/O and timer tasks. Multiple synchronous calling threads therefore execute their own request futures in parallel, rather than serializing all requests of one client onto the background runtime. `Response` and `SyncBodyReader` still hold the runtime's `Arc`, so they remain readable after dropping `Client`.
- Middleware hot paths avoid irrelevant work for every request: `HttpErrors` only clones method/uri when enabled and marks via an internal request flag, no longer creating an `Arc<Mutex<...>>` slot per request; `Redirect` only parses the URL when it actually receives a followable `Location`, and attaches final request info as an internal extension only on error responses with error conversion enabled, which `HttpErrors` removes before wrapping `HttpStatusError`; `Decompress` does not clone `Options` per request and passes through directly when there is no `Content-Encoding`; `Next::run` skips built-in layers with `is_noop(&opts)` true (HttpErrors disabled, no `retry` policy, not following redirects, no cookie store, decompression disabled) before boxing futures; the `Accept-Encoding` header value is cached with `OnceLock` per codec enabled at compile time; when default request headers are empty, request construction moves `HeaderMap` directly without deep-copying the whole table; `Stack` uses a single shared `Chain` with an empty-layer fast path.
- Redirect's `HttpStatusError` records the final request (including post-redirect) method/uri; final request information is passed to `HttpErrors` via the request-scoped `http_errors_enabled` internal flag and the `FinalRequestInfo` used only for error responses, so internal extensions do not linger on normal responses or custom-stack responses; thus `http_errors(false)` or custom stacks (e.g., only `Redirect` without `HttpErrors`) never leak internal extensions; userinfo in a redirect `Location` is converted to Basic only when the caller has not explicitly set `Authorization`.

```rust
use vidalia::{Client, ProxyConfig};

fn main() -> Result<(), vidalia::Error> {
    let proxy = ProxyConfig::parse("http://user:pass@127.0.0.1:8080")?;
    let client = Client::builder().proxy(proxy).build()?;
    let response = client.get("https://example.com/").send()?;
    println!("status: {}", response.status());
    Ok(())
}
```

Full usage is in `examples/` (the shared minimal local server is in `examples/support/mod.rs`) and `tests/proxy.rs`.

## Examples / Tests / Benchmarks

```bash
# Examples (none access the external network; except for mock, all start the minimal HTTP/1.1 server built into examples/support/mod.rs on 127.0.0.1:0 and go through the real hyper transport)
cargo run --example sync
cargo run --example async
cargo run --example custom_middleware
cargo run --example mock --features mock  # the mock example also runs under default features (falls back to a closure handler)

# Feature examples (real TCP requests to a local server, printing and asserting results item by item)
cargo run --example request_builder  # base_uri/header constants/query/bearer+basic/json/form/body/extension/per-request overrides
cargo run --example onion            # custom Middleware + push_fn: onion order and short-circuit (http_errors(false) observes 401, short-circuit does not reach the server)
cargo run --example pipeline         # 503 retry → 302 redirect → Set-Cookie automatically echoed back
cargo run --example streaming        # Body::from_stream chunked upload (chunked) + into_reader streaming download + chunked response
cargo run --example multipart --features multipart
cargo run --example decompress       # default stack streaming gzip decode; decompress(false) reads the raw compressed body and response headers

# Tests
cargo test
cargo test --all-features
cargo test --doc

# Benchmarks (criterion: 0/1/5/10 layers of empty middleware, header-modifying layer (pre-constructed HeaderName), body passthrough (Bytes/Stream actually consumed), request try_clone retry cost, blocking facade (default stack/minimal/reader calling-thread path), async/blocking baseline on bare hyper-util and local loopback)
cargo bench --bench pipeline
# Equal-condition Podman container benchmarks vs reqwest and results are in bench-compare/README.md

# Checks
cargo check
cargo check --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo check --examples
```

Test coverage includes onion order and short-circuiting, retry, redirect, http_errors, streaming decompression (zlib/raw deflate, empty bodies and HEAD/304 header preservation, error propagation), Cookies, History, proxy (HTTP forwarding + CONNECT tunnel + large response headers/407), blocking/async facades, TLS configuration, real TCP end-to-end round trips on a pure `std::net` minimal local HTTP/1.1 server (`tests/local_server_e2e.rs`), and the counting-allocator zero-copy and built-in no-op layer skipping regression gates (`tests/alloc.rs`).

### Test coverage of default features and `--all-features`

- **Default features** (`blocking,hyper,rustls-tls,http2,redirect,retry,cookies,decompress,json`) — `cargo test` runs:
  - `tests/alloc.rs` (1 test: counting-allocator zero-copy and built-in no-op layer skipping gates)
  - `tests/mvp.rs` (18 by default; runs MVP/pipeline/decompression/retry/redirect/Cookie cases according to enabled features)
  - `tests/pipeline.rs` (11 tests; now uses an in-test local handler and no longer depends on the `mock` feature)
  - `tests/local_server_e2e.rs` (5 tests; a pure `std::net::TcpListener` minimal local HTTP/1.1 server bound to `127.0.0.1:0`, validating blocking/async facades, builder query/header/Bearer/Basic/JSON/form, chunked streaming upload/download, retry/redirect/Cookie/`http_errors`, and gzip streaming decode over real TCP, without relying on a closure handler or the external network throughout)
  - `tests/review_fixes.rs` (51 by default; covers the default-runnable H1/H2/M1–M10, L1–L5, second-round R1–R10, third-round R12/R1b/R12b/R13 (non-proxy)/R15/R16, fourth-round HTTP/2 slow response headers/new connection only pooled after success/standard source chain and reader errors, fifth-round complete server initial `SETTINGS` readiness parsing, immediate wakeup on EOF/read error/connection task exit, 1-byte pause still honoring `connect_timeout`, fast failure on illegal prefixes, byte-by-byte fragmented `SETTINGS`, HTTPS+ALPN h2 normal/delayed responses, `SharedSource` display deduplication and `HttpStatus` degradation contract regressions, as well as sixth-round regressions for H1/H2/TLS connection task aborting and closing the socket on request future cancellation, no pool residue, and typed blocking errors with no source not fabricating a source chain, with TLS-related tests using the default rustls backend; `mock`/`proxy`/`history`/`native-tls`/no-TLS dedicated cases are skipped by cfg)
  - lib unit tests (4 tests: manual connection pool idle/capacity limit regression, `FirstReadNotify` zero-capacity read not falsely judging EOF and readiness read bypassing parser regression, preface `Io`/`ConnectionFailed` preserving original `std::io::Error`/`hyper::Error` source and nested `SharedSource` deduplication regression, blocking error cache preserving shared io source and source chain without duplication regression; the `proxy`-specific response header boundary unit test is skipped by cfg in the default build)
  - doc tests (1 test)
  - `tests/proxy.rs` is gated by the `proxy` feature in the default build as 0 tests.
  - Total **91 tests** (4 in-crate unit tests + 86 integration tests + 1 doc test).
- **`cargo test --all-features`** additionally covers: lib unit tests (5 tests: connection pool limit + 64 KiB proxy response header strict boundary + `FirstReadNotify` zero-capacity read/post-readiness bypass regression + preface source preservation/deduplication regression + blocking cache shared source regression), `tests/mvp.rs` (20 tests, including history, etc.), `tests/pipeline.rs` (12 tests, including history), `tests/proxy.rs` (15 tests: HTTP absolute-form, CONNECT tunnel, 407→`Error::Proxy`, userinfo leak prevention, redirect Location userinfo, IPv6, `http:443` Host, total timeout/connect_timeout phases, large proxy response headers, forward proxy and CONNECT tunnel error `source` preservation, etc.), `tests/local_server_e2e.rs` (5 tests, additionally validating multipart upload in that real local server case), and `tests/review_fixes.rs` (54 tests, additionally enabling native-tls CA/backend selection/client certificates, manual pooled reuse/empty body return/new HTTP/2 connection pooled only after the first request succeeds, slow response headers constrained only by total timeout, same-origin redirect userinfo not overriding explicit Authorization, custom stack with no lingering extensions, cached errors preserving nested types and standard source chain, reader io::Error kind/source preservation, TLS source preservation, fifth-round HTTP/2 `SETTINGS` readiness/abnormal prefixes/fragmentation and `SharedSource`/`HttpStatus` degradation regressions, sixth-round cancellation closing connections (including proxy and TLS) and no-source typed error regressions, seventh-round post-cancellation normal request on the same client establishing a new connection with no stale pooled sender residue regressions, etc.) as well as `tests/alloc.rs` (1 test) and doc tests (1 test).
  - Total **113 tests** (5 in-crate unit tests + 107 integration tests + 1 doc test).
