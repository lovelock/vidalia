# vidalia — An Onion-Middleware-First Rust HTTP Client (Design Document)

> Status: v0.1.1 implemented; this document is updated with the current code
> Package name: `vidalia`

## 1. Goals and Principles

The primary aim of this project is not to "build another HTTP client", but to make **business middleware a first-class citizen**:

- Writing an authentication, signing, tenant routing, audit, caching, degradation, or response-preprocessing middleware should be as straightforward as writing an ordinary `async fn`.
- Onion model: requests pass from the outside inward through every layer, responses return from the inside outward; each layer can modify, short-circuit, retry, or wrap the body.
- Blocking API by default, with an async API from the same source. Middleware logic is written only once (async); the blocking client hides runtime details.
- No tower: do not use the `Service` / `Layer` / `poll_ready` abstractions; the core has only three concepts: `Handler`, `Middleware`, `Next`.
- No self-built protocol stack: the transport layer is based on `hyper` (HTTP/1.1, HTTP/2, connection pool, streaming body), and TLS is based on `hyper-rustls` (default) or `native-tls`.
- Zero-copy within the pipeline: requests/responses/Options move by value between middleware and are mutated in place; cloning happens only where requests must be replayed, such as retries and redirects, and body cloning uses `Bytes` reference-counted cloning.
- Declarative builder, autocomplete-friendly; Cargo features are grouped by capability and can be trimmed.

Non-goals:

- Do not copy Guzzle's PHP API names or array-style options.
- Do not provide a `tower::Service` compatibility layer.
- Do not implement the blocking API as a temporary `block_on` async call inside each layer method; blocking and async fork only at the client facade, and the blocking facade drives requests and response bodies from the calling thread.
- Per-request ad hoc middleware insertion is not supported for now; use a derived client (`with_middleware`) or request extensions to control existing middleware.

## 2. Layered Architecture

Requests go down (outer → inner), responses go up (inner → outer):

```
Request direction
──────────────────────────────────────────────────────────────►

  ┌──────────────┐  http_errors: on by default; when a response returns here, turns 4xx/5xx into Err
  │  http_errors │  (outermost; when disabled, 4xx/5xx are returned normally as Response)
  ├──────────────┤
  │    retry     │  Transparent when Options.retry is None; on retry, calls next repeatedly
  ├──────────────┤
  │   redirect   │  Follows 3xx; calls next on each hop
  ├──────────────┤
  │   cookies    │  Transparent when Options.cookie_store is None
  ├──────────────┤
  │  user .push  │  Business middleware, ordered by push order (pushed earlier is outer)
  │  middleware  │  Re-entered on every retry and every redirect
  ├──────────────┤
  │  decompress  │  Stream-decodes the response body according to Content-Encoding, without whole-body buffering
  ├──────────────┤
  │  handler     │  hyper transport (or MockHandler)
  └──────────────┘

◄──────────────────────────────────────────────────────────────
Response direction
```

Notes:

- **Business middleware is by default inside retry/redirect/cookies and outside decompress**. This way authentication headers, signatures, and timestamps are recomputed on every retry and every redirect hop; when the response body reaches the business layer it is already decompressed (as a stream wrapper, not read fully in advance); cookies receive `Set-Cookie` from the inner layer before deciding whether to redirect.
- `Accept-Encoding` is added by the client before the request enters the middleware stack, based on `Options.decompress` and the codecs enabled at compile time (an explicitly set user value is not overwritten; the header value is cached with `OnceLock`), rather than added by the decompress middleware on the request path. This lets the signing middleware see and sign the complete final headers that will be sent.
- For complete custom layer ordering, use `.without_default_middleware()` to disable the default stack, then `.push()` the public built-in middleware constructors and your own middleware in any order; the builder still attaches the handler at the end.
- Transport-related options (`on_stats`, `progress`, `sink`, timeouts) are not middleware layers:
  - `on_stats`, `progress`, and timeouts are executed by the handler/body wrapper;
  - `sink` is handled at the facade layer: after the middleware stack returns success, if sink is set, the (already decompressed, business-processed) response body stream is fully written to the target, then the body is emptied before returning. Thus `send` returns after the download has completed.
- A built-in layer returns true from `Middleware::is_noop(&opts)` when the corresponding Options has nothing to do, and `Next::run` skips it before boxing; this does not change layer order or the semantics of user middleware being re-entered on every retry/redirect.

## 3. Core Types and Traits

All are located in the core module; middleware authors import them via `use vidalia::middleware::*;`; the blocking facade re-exports blocking wrapper types of the same names.

### 3.1 Request / Response / Body

```rust
pub struct Request {
    method: Method,          // http::Method
    uri: Uri,                // http::Uri (relative addresses already resolved against the base URI in RequestBuilder)
    headers: HeaderMap,      // http::HeaderMap
    body: Body,
    extensions: Extensions,  // http::Extensions (values must be Clone + Send + Sync)
    version: Version,
}

pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    body: Body,
    extensions: Extensions,
    version: Version,
}
```

Convenience methods on the core `Response` (async, used by middleware and `AsyncClient`):

```rust
impl Response {
    pub fn status(&self) -> StatusCode;
    pub fn headers(&self) -> &HeaderMap;
    pub fn headers_mut(&mut self) -> &mut HeaderMap;
    pub fn body(&self) -> &Body;
    pub fn body_mut(&mut self) -> &mut Body;
    pub fn extensions(&self) -> &Extensions;
    pub fn extensions_mut(&mut self) -> &mut Extensions;
    pub fn into_body(self) -> Body;

    pub async fn bytes(self) -> Result<Bytes>;
    pub async fn text(self) -> Result<String>;          // UTF-8
    #[cfg(feature = "json")]
    pub async fn json<T: DeserializeOwned>(self) -> Result<T>;

    /// If the body is a stream, reads it fully and replaces it with replayable Bytes, returning a reference-counted clone.
    pub async fn buffer_body(&mut self) -> Result<Bytes>;
}
```

`Request` similarly has accessors for each field and `buffer_body`:

```rust
impl Request {
    pub fn method(&self) -> &Method;
    pub fn uri(&self) -> &Uri;
    pub fn headers(&self) -> &HeaderMap;
    pub fn headers_mut(&mut self) -> &mut HeaderMap;
    pub fn body(&self) -> &Body;
    pub fn body_mut(&mut self) -> &mut Body;
    pub fn extensions(&self) -> &Extensions;
    pub fn extensions_mut(&mut self) -> &mut Extensions;

    /// Returns Some only when the body is empty or Bytes; returns None for Stream.
    pub fn try_clone(&self) -> Option<Request>;
    /// Reads a streaming body into Bytes and replaces it, making it replayable.
    pub async fn buffer_body(&mut self) -> Result<Bytes>;
}
```

`Body` has three states:

```rust
pub enum Body {
    Empty,
    Bytes(Bytes),        // replayable; clone only increments the reference count, O(1)
    Stream(BoxBody),     // one-shot stream, not replayable, cannot be cloned
}

impl Body {
    pub fn empty() -> Body;
    pub fn from_bytes(impl Into<Bytes>) -> Body;
    pub fn from_stream<S>(stream: S) -> Body
    where
        S: Stream<Item = Result<Bytes>> + Send + 'static;
    pub fn is_replayable(&self) -> bool;
    pub fn try_clone(&self) -> Option<Body>;
    pub async fn collect(self) -> Result<Bytes>;
    pub fn into_stream(self) -> BoxStream<'static, Result<Bytes>>;
}
```

`Body` implements `http_body::Body<Data = Bytes, Error = Error>` for interoperability with hyper and `http-body-util`. When converting any string, `Vec<u8>`, or `Bytes` into `Body`, it takes the `Bytes` path (`Vec<u8>`/`String` to `Bytes` copies no bytes).

### 3.2 Options

`Options` is a per-request configuration snapshot, templated from `ClientBuilder` settings, with per-field overrides via `RequestBuilder`. Fields are public, `Clone`, `#[non_exhaustive]`; middleware can directly read or modify them and pass them to the next layer (modifications affect only downstream and this request). Internal callbacks and the cookie store are `Arc`, so cloning is cheap.

```rust
#[derive(Clone)]
#[non_exhaustive]
pub struct Options {
    // -- transport --
    pub timeout: Option<Duration>,                 // single-transfer total timeout (connection + response head + response body stream)
    pub connect_timeout: Option<Duration>,         // connection establishment timeout
    pub http_version: HttpVersionPreference,       // Auto / Http1Only / Http2Only / Http2PriorKnowledge
    pub proxy: Option<ProxyConfig>,                // overridable per request
    pub verify_tls: bool,                          // default true; overridable per request (goes through connection config cache)

    // -- built-in middleware behavior --
    pub retry: Option<RetryPolicy>,                // default None (no retry)
    pub redirect: RedirectPolicy,                  // default limited(5)
    pub http_errors: bool,                         // default true
    pub decompress: bool,                          // default true (requires the decompress feature)
    pub cookie_store: Option<Arc<dyn CookieStore>>,// default None

    // -- observability / finishing --
    pub on_stats: Option<Arc<dyn Fn(TransferStats) + Send + Sync>>,
    pub progress: Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    pub sink: Option<Sink>,
}
```

`Options` does not carry business custom data — that belongs in `Request` / `Response` `extensions`. In this way built-in settings and business extensions do not get mixed together.

Timeout semantics:

- `connect_timeout`: from attempting to establish a connection until connection setup completes.
- `timeout`: single transfer from start until the response body is fully consumed; the same timeout wrapper is applied to returned streaming response bodies, so slow bodies also fail with `Error::Timeout` after the timeout.
- Each retry attempt and each redirect hop restarts timing.
- The blocking client reading a body is likewise constrained by `timeout`.

TLS/proxy connection pool strategy: hyper's connector and protocol preference determine the connection pool. Internally the transport maintains a cache of `hyper_util::client::legacy::Client` keyed by `(proxy, verify_tls, http_version)` etc., so per-request overrides do not degrade into a connection pool per request; client-level CA, client certificate, and identity are still configured by `ClientBuilder`. The default-key client is created at build time.

### 3.3 Handler / Middleware / Next

```rust
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[async_trait::async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, req: Request, opts: Options) -> Result<Response>;
}

#[async_trait::async_trait]
pub trait Middleware: Send + Sync + 'static {
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response>;

    /// Returns true when this layer is pure passthrough under the current Options; Next::run skips this layer (does not call handle or box the future).
    fn is_noop(&self, _opts: &Options) -> bool { false }
}

#[derive(Clone)]
pub struct Next { /* Arc<layer list> + current index + handler, no lifetime parameter */ }

impl Next {
    /// Calls the next layer; may be called 0 times (short-circuit), 1 time (normal), or multiple times (retry/redirect).
    pub async fn run(&self, req: Request, opts: Options) -> Result<Response>;
}
```

Key points:

- `Next` is `Arc` internally, so it is `'static`, `Clone`, `Send + Sync`. It can be placed in `async move` blocks with no lifetime annotations; call it with `&self`, and it can also be invoked multiple times concurrently within the same layer (e.g., a later hedging extension).
- Uses `#[async_trait]` provided by `async-trait`, and re-exports the macro within the crate (`vidalia::async_trait`), so users do not have to align macro versions themselves. The cost is one `BoxFuture` allocation and dynamic dispatch per active layer per request, negligible relative to network I/O; built-in no-op layers skipped by `is_noop` incur none of this overhead, and layer objects are boxed only once at build time.
- There is no shared mutable request between layers: each layer receives an owned `Request`; modify in place to change it, move it to `next.run` to pass it down.
- Closure helper:

```rust
pub fn middleware_fn<F, Fut>(f: F) -> impl Middleware
where
    F: Fn(Request, Options, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response>> + Send + 'static;
```

### 3.4 Error Model

The core error is a single enum, not a `BoxError` alias; middleware can `match` on it directly or use predicate methods, and custom errors are placed into `Other` via `Error::custom` and can be downcast.

```rust
#[non_exhaustive]
pub enum Error {
    Builder(BuilderError),          // invalid base URI, TLS configuration, etc.
    InvalidRequest(InvalidRequest), // invalid request (e.g., unparseable header)
    Connect(ConnectError),          // DNS, connection refused, connection reset, etc.
    Timeout(TimeoutError),          // includes phase: Connect / ResponseHead / Body
    Tls(TlsError),
    Proxy(ProxyError),
    Redirect(TooManyRedirects),     // exceeded redirect limit
    HttpStatus(HttpStatusError),    // produced by the http_errors middleware; carries status + Response + method/uri
    Decode(DecodeError),            // JSON/text decoding, decompression failure
    Body(BodyError),                // failed to read request/response body
    Other(BoxError),                // Error::custom(...) / middleware custom error
}

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl Error {
    pub fn is_timeout(&self) -> bool;
    pub fn is_connect(&self) -> bool;
    pub fn status(&self) -> Option<StatusCode>;      // HttpStatus only
    pub fn response(&self) -> Option<&Response>;     // HttpStatus only, used on the async side
    pub fn into_response(self) -> Option<Response>;
    pub fn custom(err: impl Into<BoxError>) -> Self;
    pub fn is<E: std::error::Error + 'static>(&self) -> bool; // searches along the source chain
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E>;
}
```

`HttpStatusError` retains the full `Response` (including the error response body), so users can read the business error JSON rather than only seeing the status code. It also stores method and uri snapshots to compensate for context where the request has already been consumed/moved.

Blocking-side errors: `vidalia::Error` is the blocking facade error type, providing the same predicates and accessors; its `HttpStatus` carries the blocking `Response` (`err.response()?.text()?` can directly read the error body). Internally it is mapped from the core error.

### 3.5 Extensions

- Per-request business context: `RequestBuilder::extension(value)` stores into `Request.extensions`, and middleware reads it with `req.extensions().get::<TenantId>()`; middleware can also insert/modify extensions before passing down.
- Middleware passes results or metadata back: write into `Response.extensions` (built-in middleware writes optional metadata such as `RetryCount`, `RedirectHistory`).
- Values in `http::Extensions` require `Clone + Send + Sync + 'static`; wrap large objects in `Arc<T>` so that cloning the request on retry just increments the reference count.

## 4. Public API (Blocking Default + Async Same Source)

### 4.1 Blocking Facade (Default)

Root module exports: `Client`, `ClientBuilder`, `RequestBuilder`, `Response`, `Error`.

```rust
use std::time::Duration;
use vidalia::{Client, RetryPolicy, middleware_fn};

let client = Client::builder()
    .base_uri("https://api.example.com/")?
    .default_header("user-agent", "my-app/1.0")?
    .timeout(Duration::from_secs(10))
    .connect_timeout(Duration::from_secs(3))
    .retry(RetryPolicy::exponential(3))
    .push(Auth::new(token_fn))
    .push_fn(|mut req, opts, next| async move {
        let id = next_request_id();
        req.headers_mut().insert("x-trace-id", id.clone());
        let resp = next.run(req, opts).await?;
        tracing::info!(%id, status = %resp.status(), "done");
        Ok(resp)
    })
    .build()?;

let user: User = client
    .post("users")
    .query(&[("dry_run", "1")])
    .json(&serde_json::json!({ "name": "frost" }))?
    .extension(TenantId("acme".into()))
    .send()?
    .json()?;

// Error response bodies can still be read synchronously
let err = client.get("missing").send().unwrap_err();
if let Some(resp) = err.response() {
    eprintln!("status={} body={}", resp.status(), resp.text().unwrap_or_default());
}
```

Blocking client internal implementation:

- `blocking::Client` owns a background thread running a private single-threaded Tokio runtime; that runtime is responsible for driving transport I/O and timer tasks (hyper connection tasks, DNS/connection establishment, timer wakeups, etc.), and no longer receives each blocking request call via a channel.
- The calling thread enters that runtime context via `tokio::runtime::Handle::enter()`, and directly polls request construction (including `buffer_body`), the middleware stack/handler future, sink writes, and response body reads using a custom `ThreadWaker` (`thread::park`/`unpark`). Thus each blocking request has no extra cross-thread channel dispatch round trip, multiple blocking caller threads can execute their own request futures in parallel, and Tokio timer/IO context is still available (e.g., `sleep_until` used for response body timeouts and Tokio primitives in user handlers/middleware).
- Therefore the blocking API does not expose `async`/`.await` to callers, and does not panic because the caller is inside another async runtime (the cost is blocking the calling thread, which is expected behavior; calling from within a business async runtime also occupies the current thread until completion).
- Blocking `Response`: `status()`, `headers()`, `extensions()`, `bytes()?`, `text()?`, `json::<T>()?`, `into_reader() -> impl Read` (streaming read), `copy_to(&mut impl Write)?`. Response body reads poll on the calling thread and enter the client runtime handle that created them; `Response`/`SyncBodyReader` hold the runtime's `Arc`, so they can still be read after `Client` is dropped. The caching/error-replay semantics of `Response::bytes()` remain unchanged.
- `Client` is `Send + Sync`; clones share the underlying runtime and connection pool.

### 4.2 Async Facade

Root module exports: `AsyncClient`, `AsyncClientBuilder`, `AsyncRequestBuilder`, plus aliases `AsyncResponse` (= `core::Response`) and `AsyncError` (= `core::Error`).

```rust
let client = AsyncClient::builder()
    .base_uri("https://api.example.com/")?
    .timeout(Duration::from_secs(10))
    .build()?;

let resp = client.get("users/1").send().await?;
let text = resp.text().await?;
```

The async API requires a Tokio runtime context (a hyper/tokio requirement); this library makes no runtime-agnostic abstraction. The blocking facade enters the private runtime handle on the calling thread to drive requests and response bodies, thereby hiding this.

Blocking and async share the same builder configuration logic, middleware stack, and execution core; only the return form of `send()` and how the response body is read differ.

### 4.3 RequestBuilder

Blocking `RequestBuilder` and async `AsyncRequestBuilder` share the same method set (sharing the configuration structure internally; only `send` differs):

- Method shortcuts: `client.get(uri)`, `post`, `put`, `patch`, `delete`, `head`, `options`, `request(method, uri)`.
- URI: relative paths are joined against `base_uri` using the `url` crate per RFC 3986; absolute addresses are supported; query is appended via `.query(&[("k", "v")])` (preserving existing query); fragments are dropped at send time. No `base_uri` and the address is not absolute → `Error::Builder`/`InvalidRequest`.
- Headers: `.header(name, value) -> Result<Self>` (chainable with `?`), `.headers(HeaderMap) -> Self`; request headers take precedence over client default headers.
- Auth helpers: `.bearer_auth(token)`, `.basic_auth(user, Some(pass))`.
- Body: `.body(impl Into<Body>)`, `.json(&T)?` (feature `json`, sets `content-type: application/json`), `.form(&pairs)` (urlencoded), `.multipart(Multipart)` (feature `multipart`); `.buffer_body()` requires buffering a streaming body into replayable `Bytes` before `send` (for retry/redirect).
- Per-request overrides: `.timeout(..)`, `.connect_timeout(..)`, `.http_version(..)`, `.proxy(..)`, `.verify_tls(..)`, `.retry(option/policy)`, `.no_retry()`, `.redirect(policy)`, `.http_errors(bool)`, `.decompress(bool)`, `.on_stats(..)`, `.progress(..)`, `.sink(..)`.
- Extensions: `.extension(value) -> Self` (infallible, writes into `Request.extensions`).

## 5. Middleware and Built-in Capabilities

### 5.1 Default Stack and Assembly

Default configuration of `ClientBuilder::new()`: `http_errors = true`, `redirect = RedirectPolicy::limited(5)`, `decompress = true` (if the feature is enabled), the rest per `Options` defaults (`retry = None`, no cookie store). The default stack contains built-in middleware layers; without corresponding configuration these layers are transparent passthroughs and are skipped before boxing in `Next::run` via `is_noop`. Outer-to-inner order:

`http_errors → retry → redirect → cookies → [user .push layers, in push order] → decompress → handler`

- `.push(mw)` / `.push_fn(f)`: adds to the business middleware group; the one pushed earlier is outer. The `is_noop` conditions of built-in layers match their `handle` early-exit conditions: `HttpErrors` (`!http_errors`), `Retry` (`retry.is_none()`), `Redirect` (not following), `Cookies` (`cookie_store.is_none()`), `Decompress` (`!decompress`). `client.with_middleware(mw)` / `client.with_middleware_fn(f)` derive a new client from an existing client and insert the same business layer, sharing the connection pool, runtime, and middleware `Arc`s, with very low overhead.
- `.without_default_middleware()`: does not assemble built-in middleware; users push the public built-in middleware in any order (`HttpErrors`, `Retry`, `Redirect`, `Cookies`, `Decompress` all have public constructors) along with custom layers; the handler is still attached at the innermost position by the builder.
- `.handler(impl Handler)`: replaces the innermost transport. `MockHandler` and custom transports go through this entry; with the mock feature enabled, the full pipeline can run without hyper.

### 5.2 Built-in Middleware

All built-in middleware are ordinary `Middleware` implementations that depend only on public API and do not use privileged internal interfaces.

| Middleware | Options read | Behavior |
|---|---|---|
| `HttpErrors` | `http_errors` | When a response returns to the outermost layer, if the status is 400..=599, turns it into `Error::HttpStatus` with the full response attached; otherwise passes through. No-op on the request path. |
| `Retry` | `retry: Option<RetryPolicy>` | Decides whether to retry according to the policy: by default retries only idempotent methods (GET/HEAD/PUT/DELETE/OPTIONS/TRACE), default retry conditions include connect errors, timeouts, 429, 500, 502, 503, 504. Before each attempt `try_clone` the request (body must be replayable) and re-enter the inner layers; exponential backoff with jitter, supports `Retry-After` header and `max_delay`; on success writes `RetryCount` to the response extensions. When the body is not replayable, stops retrying and returns the last error/response. |
| `Redirect` | `redirect` | Follows 301/302/303/307/308 for up to N hops; resolves relative Location per RFC 3986; on cross-origin strips `Authorization`, `Cookie`, `Proxy-Authorization`; 301/302 POST and 303 convert to GET and drop the body; 307/308 keep method and body, requiring the request to be replayable (returns a clear `Error` when a streaming body cannot be replayed); exceeding the limit returns `Error::Redirect`; response extensions record redirect history/final URL. Without Location, returns the 3xx as-is. |
| `Cookies` | `cookie_store` | Request path fetches cookies matching the URL from the store and adds a `Cookie` header (does not overwrite user-set ones, merges as needed); response path parses `Set-Cookie` back into the store (completed before redirect decides to follow). `CookieStore` is a public trait; the default in-memory implementation satisfies basic domain/path/secure/expires rules, and custom persistent stores can be implemented and shared via `.cookie_store(Arc<dyn CookieStore>)`. |
| `Decompress` | `decompress` | Response path only: passes through directly without `Content-Encoding`; otherwise handles per `Content-Encoding` (gzip / x-gzip / deflate / br / zstd, supporting reverse-order decoding of multiple encodings). HEAD and 304 do not wrap the body, retaining `content-encoding` and `content-length` describing the selected representation; 204/1xx, `content-length: 0`, or other known empty-body responses skip decoding and remove these two headers; other responses wrap the body into a streaming decode stream (no whole-body buffering) and remove these two headers. Decode failures surface as `Error::Decode`/`Error::Body` when the stream is read. The request path does not modify headers (`Accept-Encoding` is added by the client before sending according to `decompress`). |
| `History` (feature) | none (standalone tool) | Optional public utility middleware that records a snapshot of every request passing through it (method/uri/headers, optionally buffered body); users attach it via `.push(history.clone())` and read `Arc<Mutex<Vec<RequestSnapshot>>>`. Not in the default stack. |

`RetryPolicy` and `RedirectPolicy` are independent configuration types supporting builder-style construction:

```rust
RetryPolicy::exponential(3)
    .base_delay(Duration::from_millis(200))
    .max_delay(Duration::from_secs(5))
    .jitter(true)
    .retry_statuses([429, 500, 502, 503, 504])
    .retry_errors(|e| e.is_timeout() || e.is_connect())
    .retry_non_idempotent(false)   // default false; when enabled, POST etc. can also be retried (requires a replayable body)
    .honor_retry_after(true);

RedirectPolicy::limited(5)         // default
    .max_hops(10)
    .none()                        // disable following
    .follow_https_only(true);      // optional: forbid downgrading to http
```

### 5.3 Business Middleware Examples

Stateful authentication (struct):

```rust
use vidalia::async_trait;
use vidalia::middleware::*;

struct Auth {
    token: Arc<dyn Fn() -> String + Send + Sync>,
}

#[async_trait]
impl Middleware for Auth {
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        let token = (self.token)();
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(Error::custom)?;
        req.headers_mut().insert(header::AUTHORIZATION, value);
        next.run(req, opts).await
    }
}
```

Signing/response preprocessing (read/write body):

```rust
#[async_trait]
impl Middleware for SignAndDecode {
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        // Buffer the request body on demand: the stream is read only once, then becomes replayable Bytes
        let body = req.buffer_body().await?;
        let sig = sign(self.key.as_ref(), req.method(), req.uri(), req.headers(), &body);
        req.headers_mut().insert("x-signature", sig.parse().map_err(Error::custom)?);
        let mut resp = next.run(req, opts).await?;

        // Response side: modify headers directly if no body access is needed; call buffer_body if needed
        resp.headers_mut().insert("x-served-by", HeaderValue::from_static("gw"));
        if resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            == Some("application/json")
        {
            let bytes = resp.buffer_body().await?;
            let decrypted = decrypt(self.key.as_ref(), &bytes)?; // one necessary copy/allocation
            *resp.body_mut() = Body::from_bytes(decrypted);
        }
        Ok(resp)
    }
}
```

One-off logic uses `push_fn` / `middleware_fn` closures; logic with lifetimes/shared state or that needs to form a named type implements the trait. The two can be mixed.

Short-circuit and fallback:

```rust
let cached = client.with_middleware_fn(|req, _opts, next| async move {
    if let Some(resp) = cache.get(req.uri()).await {
        return Ok(resp);           // do not call next
    }
    let resp = next.run(req, _opts).await?;
    if resp.status().is_server_error() {
        return Ok(fallback_response());  // catch inner error and fall back
    }
    Ok(resp)
});
```

Parallel hedging (naturally possible later because `Next: Clone + Sync` and `run(&self)`):

```rust
let (a, b) = tokio::join!(
    next.run(req.try_clone().unwrap(), opts.clone()),
    next.run(req, opts),
);
```

## 6. Body and Streaming Semantics

- **Replayable**: `Body::Bytes` / `Empty`. JSON, forms, strings, small files read into memory, etc. default to `Bytes`; retry, 307/308 redirects, and `try_clone` only perform reference-counted clones.
- **One-shot**: `Body::Stream`. For example, streaming uploads, `tokio::fs::File` streams, channel bodies.
  - Retry encountering a non-replayable body: no retry, returns the result of the last attempt.
  - 307/308 redirect encountering a non-replayable body: returns a clear error (does not silently drop the body or send an empty body); 301/302/303 converting to GET do not require replay.
  - Users who want retry/redirect for a one-shot stream can use `.buffer_body()` on RequestBuilder; or `req.buffer_body().await?` in middleware, leaving the memory cost to the business logic.
- **Buffering timing**: `buffer_body()` happens only once at the call site and returns a `Bytes` clone; the body remains replayable afterwards, and later middleware does not copy again.
- **Response streaming**: not buffered by default; `into_body()` / `into_stream()` / blocking `into_reader()` read chunk by chunk. Decompression, progress, and business wrappers are all streaming wrappers.
- **sink**: after setting `Options.sink`, internal execution writes the full response body stream to the target after the middleware stack returns success and before returning (the body is emptied, status/headers/extensions are preserved); transport progress is also triggered during the download. If the final response is converted to Err by `http_errors`, sink is not written; users can use `.http_errors(false)` so error response bodies can also be written to disk.
- **Errors and streams**: connection problems can surface as `Error::Connect`/`Timeout` when `handle` returns; mid-body disconnects or corrupt decompression surface as `Error::Body`/`Decode` when reading the response body (never pretending success).
- **progress**: transport-layer byte-level callback (upload = request on-wire bytes, download = on-wire bytes before decompression), triggered as streaming reads/writes occur; `Progress { direction, transferred, total: Option<u64> }`.

## 7. Ownership and Performance Design

### 7.1 Hot-Path Zero-Copy

Normal request (no retry/redirect/body read):

- Each layer receives an owned `Request` and `Options`, modifies headers/body/extensions in place, then moves ownership to `next.run`; moving does not copy the heap-allocated headers buffer, body bytes, or URL strings.
- Responses likewise move by value from the handler upward and are modified in place; there is no PSR-7 style per-layer new object.
- `Options` does not need cloning on the normal path; it is cloned only when retry/redirect needs replay (internal Arc fields are cheap).
- The middleware stack is shared via `Arc<Chain>` (`Box<[Arc<dyn Middleware>]>` + handler); derived clients clone only references.
- Fixed overhead excluding network I/O: one `BoxFuture` boxing + dynamic dispatch per active layer per request; built-in layers without corresponding configuration are skipped before boxing by `is_noop`.
- Request construction directly moves the request's own `HeaderMap` when `default_headers` is empty, without merging or deep-copying the whole table; the `Accept-Encoding` header value is cached by `OnceLock` after first construction and cloned.

### 7.2 Shared Data and Cloning Boundaries

- Body buffering, configuration callbacks, cookie store, derived clients: `Bytes` / `Arc` reference counting.
- `Request::try_clone`: clones method/uri/headers/version/extensions; the body is available only for `Bytes`/`Empty`. HeaderMap clone is a small allocating copy, occurring only on retry/redirect.
- If `default_headers` is configured, request construction merges default headers with request headers; request headers take precedence, and merging copies/merges the header table, a necessary cost when default headers are explicitly configured.
- Extension values require `Clone`: wrap heavy data in `Arc<T>` so extension cloning is just an Arc count.
- If middleware still needs request information after passing the request down, it must extract it before the move (usually a small method/uri snapshot or `Arc<T>` business context); this is enforced by the compiler, so implicit deep copies do not occur.

### 7.3 Verification Methods

- `criterion` benchmarks: throughput and latency of 0/1/5/10 empty middleware layers, header-modifying layer, body passthrough (Bytes and Stream), retry clone cost, blocking wrapper overhead.
- Counting allocator test (`tests/alloc.rs`): verifies the normal path has no body byte copies and no whole-request header deep copy, and with all built-in behavior disabled verifies that `is_noop` skipping leaves the entire stack with only the handler's 1 `BoxFuture` allocation; fixes allocation counts as a regression gate.
- Baseline comparison with bare hyper-util, confirming wrapper overhead comes only from the known BoxFuture boxing and layer logic.

## 8. Features and Dependencies

### 8.1 Cargo Features

```toml
[features]
default = [
  "blocking", "hyper", "rustls-tls", "http2",
  "redirect", "retry", "cookies", "decompress", "json",
]
full = [
  "blocking", "hyper", "mock", "rustls-tls", "http2", "proxy",
  "json", "multipart", "redirect", "retry", "cookies",
  "decompress", "history",
]

# Facade / transport
blocking   = []                          # blocking Client / Response (default on)
hyper      = ["dep:hyper", "dep:hyper-util"]  # real network
mock       = []                          # MockHandler (for tests, lightweight)
rustls-tls = ["hyper", "dep:hyper-rustls"]     # default TLS
native-tls = ["hyper", "dep:hyper-tls"]        # alternative TLS (exclusive with rustls-tls)
http2      = ["hyper"]                   # HTTP/2 ALPN / prior knowledge
proxy      = ["hyper"]                   # HTTP/HTTPS CONNECT proxy

# Convenience features / middleware
json       = ["dep:serde", "dep:serde_json"]
multipart  = ["dep:serde"]               # multipart form construction
redirect   = []
retry      = []
cookies    = ["dep:cookie"]
decompress = ["gzip", "deflate", "brotli", "zstd"]
gzip       = ["dep:async-compression"]   # fine-grained codec switches
deflate    = ["dep:async-compression"]
brotli     = ["dep:async-compression"]
zstd       = ["dep:async-compression"]
history    = []
```

Notes:

- The two TLS backends can be enabled individually or compiled together; when both are enabled, `rustls-tls` is selected by default (the build script emits a compile-time notice), and `.tls_backend(TlsBackend::NativeTls)` can explicitly select `native-tls`. `full` contains only `rustls-tls`.
- Blocking/async: `AsyncClient` is always available (the core is based on tokio); `blocking` only controls the blocking facade. The `blocking` feature introduces no extra runtime dependency and still reuses Tokio.
- Core streaming body, timeouts, `on_stats`, `progress`, `sink`, and `http_errors` are not feature-gated (dependencies are light, and these are basic semantics).
- `decompress` is split into codec-level switches so that only the needed decompressors can be kept; `Accept-Encoding` is generated from the compiled codecs.
- `proxy`, `multipart`, `mock`, and `history` are off by default; enable them individually when needed or use `full`.

### 8.2 Dependency Overview

- Base: `http`, `bytes`, `http-body`, `http-body-util`, `futures-core` / `futures-util`, `async-trait`, `url`, `tokio` (rt, time, net, io-util, sync), `pin-project-lite`, `thiserror` (or hand-written Display/source).
- Transport: `hyper` 1.x, `hyper-util` (client-legacy, http1, http2, tokio), `hyper-rustls` + rustls root certificates (webpki-roots / rustls-native-certs), optional `hyper-tls`/`native-tls`, optional proxy implementation (`hyper-http-proxy` or a custom implementation based on CONNECT).
- Optional features: `serde`/`serde_json`, `cookie`, `async-compression` (corresponding features gzip/brotli/zstd/deflate + tokio).
- Dev: `tokio` (test-util, macros), `criterion`, `tracing`, local test server (hyper server).

### 8.3 Code Structure (Single Crate First, Can Split Workspace Later)

```
vidalia/
├── Cargo.toml
├── DESIGN.md
├── bench-compare/             # equal-condition Podman container benchmarks and results vs reqwest
├── src/
│   ├── lib.rs                  # public exports: blocking facade, async aliases, Error, RetryPolicy, etc.
│   ├── core/
│   │   ├── mod.rs
│   │   ├── request.rs          # Request + construction/access/clone/buffering
│   │   ├── response.rs         # core Response (async)
│   │   ├── body.rs             # Body three states + http_body impl
│   │   ├── options.rs          # Options, HttpVersionPreference, ProxyConfig, TransferStats, Progress, Sink
│   │   ├── error.rs            # core Error and helper types
│   │   ├── tls.rs              # TLS configuration and backend selection
│   │   └── stack.rs            # Handler, Middleware, Next (including is_noop skipping), middleware_fn, stack assembly
│   ├── client/
│   │   ├── mod.rs
│   │   ├── config.rs           # builder configuration shared by blocking/async
│   │   ├── blocking.rs         # blocking::Client, RequestBuilder, Response (calling-thread execution + background I/O runtime)
│   │   ├── async_client.rs     # AsyncClient, AsyncRequestBuilder
│   │   └── request_builder.rs  # shared request construction logic
│   ├── middleware/
│   │   ├── mod.rs              # re-exports core middleware types + async_trait
│   │   ├── http_errors.rs
│   │   ├── retry.rs            # RetryPolicy (feature retry)
│   │   ├── redirect.rs         # RedirectPolicy
│   │   ├── cookies.rs          # CookieStore + in-memory implementation
│   │   ├── decompress.rs
│   │   └── history.rs
│   ├── multipart.rs            # Multipart form body (feature multipart)
│   ├── transport/
│   │   ├── mod.rs
│   │   ├── hyper_transport.rs  # hyper handler, manual connection pool, timeout/progress/statistics
│   │   └── mock.rs             # MockHandler
│   └── util/
│       ├── uri.rs              # base URI / query / redirect URL parsing
│       └── headers.rs
├── tests/                      # middleware, redirect, retry, cookie, decompression, streaming, error body, allocation tests
├── benches/                    # pipeline overhead benchmarks
└── examples/                   # blocking, async, custom middleware, Mock test examples
```

Rust modules are files/directories; start with a single crate + features, keep module boundaries clear, and split into a `vidalia-core`, `vidalia-hyper`, `vidalia-mock` workspace only when standalone releases of the transport/middleware are needed for third parties.

## 9. Tests and Benchmarks

1. **Core unit tests**: URI joining, query merging, Body three states/clone/buffering, Headers/Extensions, error predicates and downcast, Options builder overrides.
2. **Middleware pipeline tests (MockHandler)**: onion order (request forward, response reverse), short-circuit, retry counts and backoff, redirect method/body/sensitive-header rules, cookie storage/retrieval, decompress streaming decoding (gzip/br/zstd test vectors), http_errors default on/off, History recording, response extensions and body preprocessing.
3. **Blocking/async consistency tests**: the same set of cases runs against both `Client` and `AsyncClient`; the blocking client does not panic when called inside `#[tokio::test]`; sink writes to disk; timeout covers slow bodies.
4. **Local HTTP integration tests**: start a local hyper test server covering HTTP/1.1 keep-alive, HTTP/2 (feature), streaming upload/download, connection interruption, timeouts, TLS (test certificates), and proxy (local test proxy or CONNECT simulation, feature).
5. **Feature matrix**: at minimum check `--no-default-features`, `async + mock` only, `full`, and that each codec sub-feature combination compiles and passes the core tests; `cargo test --all-features` is the main CI entry point.
6. **Performance and allocation**: criterion benchmarks + counting allocator regression tests (Section 7.3).
7. **Doc tests**: README/`lib.rs` examples are runnable (`cargo test --doc`).

## 10. Implementation Phases

1. **Phase 1: core pipeline + both facades (runnable with Mock)**
   - Core types: Request/Response/Body/Options/Error/Extensions.
   - Handler/Middleware/Next/middleware_fn, stack assembly, default middleware configuration (placeholders/empty implementations first).
   - `MockHandler`, blocking facade (calling-thread execution + background I/O runtime + blocking Response), async facade, common RequestBuilder methods.
   - Onion order, short-circuit, zero-copy move, error wrapping, real `http_errors` behavior; all corresponding unit tests pass.
2. **Phase 2: hyper transport**
   - HTTP/1.1 connection pool, streaming body, timeouts (connect/total timeout/body wrapping), on_stats, progress, sink finishing, per-request config key caching, base URI/headers merging.
   - Local test server integration tests.
3. **Phase 3: built-in middleware**
   - redirect, retry, cookies, decompress, history; body replay rules and buffering; corresponding tests and test vectors.
4. **Phase 4: TLS / HTTP/2 / proxy**
   - rustls default + native-tls alternative; ALPN/prefer h2; HTTP proxy and CONNECT; cross-origin header stripping and other security tests.
5. **Phase 5: convenience layer and wrap-up**
   - json, multipart, auth helpers, blocking Response reader, feature matrix and documentation, examples, benchmarks, and allocation regression gate.

## 11. Settled Decisions and Future Options

Settled:

- Blocking by default, middleware written only once in async; the blocking facade has the calling thread enter a private Tokio runtime handle to drive requests and response bodies, while the background thread's runtime handles I/O and timers.
- No tower; the core API is the `Middleware` trait + closure helper + lifetime-free `Next`.
- All built-in middleware are implemented through public traits; the default layer order is as above; business layers are by default inside retry/redirect/cookies and outside decompress.
- Per-request/retry/redirect configuration is `Options` (checkable typed bag), while business context/metadata goes through `Request`/`Response` extensions.
- Single crate + features; `full` includes rustls-tls; TLS backends can compile together and be selected via `TlsBackend`.
- No-op determination for built-in layers is centralized in `Middleware::is_noop`, and `Next::run` skips before boxing; layers with no configuration or with the corresponding behavior disabled do not pay that layer's `BoxFuture` overhead.
- Errors carry responses: the async core error contains a core `Response`, and the blocking error contains a blocking `Response`.

Future options (not in phase 1, but the design leaves room):

- Outer insertion shortcuts such as `.push_outer()` (currently satisfied by manual assembly via `.without_default_middleware()`).
- Per-request ad hoc middleware (currently controlled by derived clients + request extensions).
- Named/anchor insertion for middleware (Guzzle HandlerStack style).
- HTTP/3, fine-grained connection pool configuration, dynamic selection when system TLS and rustls are compiled together, automatic charset detection, etc.
