# vidalia — 洋葱中间件优先的 Rust HTTP 客户端（设计文档）

> 状态：v0.1.0 已实现，本文档随当前代码更新
> 包名：`vidalia`

## 1. 目标与原则

这个项目首要解决的不是“再造一个 HTTP 客户端”，而是让**业务中间件成为一等公民**：

- 写一个认证、签名、租户路由、审计、缓存、降级、响应预处理中间件，应该像写普通 `async fn` 一样直接。
- 洋葱模型：请求从外向内穿过每一层，响应从内向外返回；每层可以修改、短路、重试或包装 body。
- 默认同步 API，同时提供同源的异步 API。中间件逻辑只写一份（异步），同步客户端负责屏蔽 runtime 细节。
- 不引 tower：不使用 `Service` / `Layer` / `poll_ready` 那套抽象，核心只有 `Handler`、`Middleware`、`Next` 三个概念。
- 协议栈不自研：传输层基于 `hyper`（HTTP/1.1、HTTP/2、连接池、流式 body），TLS 基于 `hyper-rustls`（默认）或 `native-tls`。
- 管道内零拷贝：请求/响应/Options 在中间件之间按值移动、原地修改；只有重试、重定向这类必须重放请求的地方才 clone，且 body 使用 `Bytes` 引用计数克隆。
- 声明式 builder，对自动补全友好；Cargo features 按能力分块，可裁剪。

非目标：

- 不照搬 Guzzle 的 PHP API 名称和数组式 options。
- 不提供 `tower::Service` 兼容层。
- 不把阻塞 API 做成每层方法内部临时 `block_on` 异步调用；同步与异步只在客户端门面分叉，同步门面由调用线程驱动请求与响应体。
- 暂不支持单请求临时插入中间件；用派生客户端（`with_middleware`）或请求扩展控制已有中间件。

## 2. 层次架构

请求向下（外 → 内），响应向上（内 → 外）：

```
请求方向
──────────────────────────────────────────────────────────────►

  ┌──────────────┐  http_errors：默认开，响应回到这里时把 4xx/5xx 转为 Err
  │  http_errors │  （最外层；关闭后 4xx/5xx 正常作为 Response 返回）
  ├──────────────┤
  │    retry     │  Options.retry 为 None 时是透明的；重试时重复调用 next
  ├──────────────┤
  │   redirect   │  跟随 3xx；每次跳转调用 next
  ├──────────────┤
  │   cookies    │  Options.cookie_store 为 None 时是透明的
  ├──────────────┤
  │  用户 .push  │  业务中间件，按 push 顺序排列（先 push 的在外层）
  │   的中间件   │  每次重试、每次重定向都会重新经过这里
  ├──────────────┤
  │  decompress  │  按 Content-Encoding 流式解码响应体，不整包缓冲
  ├──────────────┤
  │  handler     │  hyper 传输（或 MockHandler）
  └──────────────┘

◄──────────────────────────────────────────────────────────────
响应方向
```

说明：

- **业务中间件默认位于 retry/redirect/cookies 之内、decompress 之外**。这样认证头、签名、时间戳会在每次重试、每次重定向跳转时重新计算；响应 body 到达业务层时已经过解压（以流包装形式，不提前读全量）；cookies 从内层拿到 `Set-Cookie` 后再决定是否跳转。
- `Accept-Encoding` 在请求进入中间件栈之前由客户端根据 `Options.decompress` 与编译期启用的 codec 补上（用户已显式设置则不覆盖；头值用 `OnceLock` 缓存），而不是由 decompress 中间件在请求路径上加。这样签名中间件能看到并签名最终会发送的完整请求头。
- 需要完全自定义层序时，用 `.without_default_middleware()` 关掉默认栈，再用公开的内置中间件构造函数和自己写的中间件按任意顺序 `.push()`，最后仍由 builder 接上 handler。
- 传输相关选项（`on_stats`、`progress`、`sink`、超时）不是中间件层：
  - `on_stats`、`progress`、超时由 handler/body 包装执行；
  - `sink` 在门面层处理：中间件栈返回成功后，若设置了 sink，将（已解压、已过业务响应的）响应体流完整写入目标，再把 body 置空返回。因此 `send` 返回时下载已完成。
- 内置层在对应 Options 无操作可做时 `Middleware::is_noop(&opts)` 返回 true，`Next::run` 在装箱前直接跳过它们；这不会改变层序或用户中间件每次重试/重定向重新经过的语义。

## 3. 核心类型与 trait

全部位于核心模块，中间件作者通过 `use vidalia::middleware::*;` 引入；同步门面重导出同名的同步包装类型。

### 3.1 Request / Response / Body

```rust
pub struct Request {
    method: Method,          // http::Method
    uri: Uri,                // http::Uri（相对地址已在 RequestBuilder 中基于 base URI 解析）
    headers: HeaderMap,      // http::HeaderMap
    body: Body,
    extensions: Extensions,  // http::Extensions（值需 Clone + Send + Sync）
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

核心 `Response`（异步，供中间件和 `AsyncClient` 使用）的便捷方法：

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

    /// 若 body 是流，完整读入并替换为可重放的 Bytes，返回引用计数的克隆。
    pub async fn buffer_body(&mut self) -> Result<Bytes>;
}
```

`Request` 同样有各字段访问器和 `buffer_body`：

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

    /// 仅当 body 为空或 Bytes 时返回 Some；Stream 返回 None。
    pub fn try_clone(&self) -> Option<Request>;
    /// 把流式 body 读入并替换为 Bytes，之后可重放。
    pub async fn buffer_body(&mut self) -> Result<Bytes>;
}
```

`Body` 三态：

```rust
pub enum Body {
    Empty,
    Bytes(Bytes),        // 可重放；clone 仅增加引用计数，O(1)
    Stream(BoxBody),     // 一次性流，不可重放，不可 clone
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

`Body` 实现 `http_body::Body<Data = Bytes, Error = Error>`，便于与 hyper 和 `http-body-util` 互通。所有字符串、`Vec<u8>`、`Bytes` 转 `Body` 时走 `Bytes` 路径（`Vec<u8>`/`String` 转 `Bytes` 不复制字节）。

### 3.2 Options

`Options` 是每请求配置快照，模板来自 `ClientBuilder` 的设置，`RequestBuilder` 可逐项覆盖。字段公开、`Clone`、`#[non_exhaustive]`，中间件可以直接读取或修改后传给下一层（修改只影响下游和本次请求）。内部回调、cookie store 都是 `Arc`，clone 很便宜。

```rust
#[derive(Clone)]
#[non_exhaustive]
pub struct Options {
    // —— 传输 ——
    pub timeout: Option<Duration>,                 // 单次传输总超时（连接+响应头+响应体流）
    pub connect_timeout: Option<Duration>,         // 建立连接超时
    pub http_version: HttpVersionPreference,       // Auto / Http1Only / Http2Only / Http2PriorKnowledge
    pub proxy: Option<ProxyConfig>,                // 请求级可覆盖
    pub verify_tls: bool,                          // 默认 true；请求级可覆盖（走连接配置缓存）

    // —— 内置中间件行为 ——
    pub retry: Option<RetryPolicy>,                // 默认 None（不重试）
    pub redirect: RedirectPolicy,                  // 默认 limited(5)
    pub http_errors: bool,                         // 默认 true
    pub decompress: bool,                          // 默认 true（需 decompress feature）
    pub cookie_store: Option<Arc<dyn CookieStore>>,// 默认 None

    // —— 观测 / 收尾 ——
    pub on_stats: Option<Arc<dyn Fn(TransferStats) + Send + Sync>>,
    pub progress: Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    pub sink: Option<Sink>,
}
```

`Options` 不承载业务自定义数据——那属于 `Request` / `Response` 的 `extensions`。这样内置设置与业务扩展不会混在一起。

超时语义：

- `connect_timeout`：从尝试建立连接到连接建立完成。
- `timeout`：单次传输从开始到响应体完全消费；对返回的流式响应体施加同样的超时包装，因此慢速 body 也会在超时后以 `Error::Timeout` 失败。
- retry 的每次尝试、redirect 的每一跳都重新计时。
- 阻塞客户端在读 body 时同样受 `timeout` 约束。

TLS/代理的连接池策略：hyper 的 connector 和协议偏好决定连接池。传输层内部维护按 `(proxy, verify_tls, http_version)` 等键索引的 `hyper_util::client::legacy::Client` 缓存，使请求级覆盖不会退化成每请求建连接池；客户端级别的 CA、客户端证书、身份仍由 `ClientBuilder` 配置。默认键的 client 在 build 时建立。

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

    /// 当前 Options 下是纯透传时返回 true；Next::run 会跳过该层（不调用 handle，也不装箱 future）。
    fn is_noop(&self, _opts: &Options) -> bool { false }
}

#[derive(Clone)]
pub struct Next { /* Arc<层列表> + 当前下标 + handler，无生命周期参数 */ }

impl Next {
    /// 调用下一层；可调用 0 次（短路）、1 次（正常）、多次（重试/重定向）。
    pub async fn run(&self, req: Request, opts: Options) -> Result<Response>;
}
```

要点：

- `Next` 内部是 `Arc`，因此 `'static`、`Clone`、`Send + Sync`。它可以被放进 `async move` 块，不需要生命周期标注；`&self` 调用即可，也可以在同一层里并发调用多次（例如对冲请求的后续扩展）。
- 用 `async-trait` 提供的 `#[async_trait]`，并在 crate 内重导出宏（`vidalia::async_trait`），避免用户自己对齐宏版本。代价是每个活跃层每请求一次 `BoxFuture` 分配和动态派发，相对网络 IO 可忽略；被 `is_noop` 跳过的内置空操作层不产生这项开销，层对象只在 build 时装箱一次。
- 层与层之间没有共享可变请求：每层拿到拥有的 `Request`，要改就原地改，要往下传就 move 给 `next.run`。
- 闭包 helper：

```rust
pub fn middleware_fn<F, Fut>(f: F) -> impl Middleware
where
    F: Fn(Request, Options, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response>> + Send + 'static;
```

### 3.4 错误模型

核心错误是单一枚举，不是 `BoxError` 别名；中间件可以直接 `match` / 使用断言方法，自定义错误通过 `Error::custom` 放入 `Other` 并可 downcast。

```rust
#[non_exhaustive]
pub enum Error {
    Builder(BuilderError),          // 非法 base URI、TLS 配置等
    InvalidRequest(InvalidRequest), // 非法请求（例如无法解析的 header）
    Connect(ConnectError),          // DNS、拒绝连接、连接重置等
    Timeout(TimeoutError),          // 含 phase：Connect / ResponseHead / Body
    Tls(TlsError),
    Proxy(ProxyError),
    Redirect(TooManyRedirects),     // 超过 redirect 上限
    HttpStatus(HttpStatusError),    // http_errors 中间件产生；携带 status + Response + method/uri
    Decode(DecodeError),            // JSON/文本解码、解压失败
    Body(BodyError),                // 读取请求/响应体失败
    Other(BoxError),                // Error::custom(...) / 中间件自定义错误
}

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl Error {
    pub fn is_timeout(&self) -> bool;
    pub fn is_connect(&self) -> bool;
    pub fn status(&self) -> Option<StatusCode>;      // 仅 HttpStatus
    pub fn response(&self) -> Option<&Response>;     // 仅 HttpStatus，异步侧使用
    pub fn into_response(self) -> Option<Response>;
    pub fn custom(err: impl Into<BoxError>) -> Self;
    pub fn is<E: std::error::Error + 'static>(&self) -> bool; // 沿 source 链查找
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E>;
}
```

`HttpStatusError` 保留完整 `Response`（包括错误响应体），用户可读取业务错误 JSON，而不是只能看到状态码。它同时保存 method、uri 快照，弥补请求已被消费/移动的上下文。

同步侧错误：`vidalia::Error` 是同步门面错误类型，提供同样的断言和访问方法；其中 `HttpStatus` 携带的是同步 `Response`（`err.response()?.text()?` 可直接读取错误体）。内部由核心错误映射而来。

### 3.5 扩展数据（Extensions）

- 每请求业务上下文：`RequestBuilder::extension(value)` 存入 `Request.extensions`，中间件用 `req.extensions().get::<TenantId>()` 读取；中间件也可以在向下传递前插入/修改扩展。
- 中间件向后传递结果或元数据：写入 `Response.extensions`（内置中间件会写入如 `RetryCount`、`RedirectHistory` 这类可选元数据）。
- `http::Extensions` 的值要求 `Clone + Send + Sync + 'static`；大对象请包 `Arc<T>`，这样重试 clone 请求时只是引用计数加一。

## 4. 对外 API（同步默认 + 异步同源）

### 4.1 同步门面（默认）

根模块导出：`Client`、`ClientBuilder`、`RequestBuilder`、`Response`、`Error`。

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

// 错误响应体仍可同步读取
let err = client.get("missing").send().unwrap_err();
if let Some(resp) = err.response() {
    eprintln!("status={} body={}", resp.status(), resp.text().unwrap_or_default());
}
```

同步客户端内部实现：

- `blocking::Client` 拥有一个后台线程，运行私有的单线程 Tokio runtime；该 runtime 负责驱动传输 I/O 与定时器任务（hyper 连接任务、DNS/连接建立、定时器唤醒等），不再通过 channel 承接每次同步请求的调用。
- 调用线程通过 `tokio::runtime::Handle::enter()` 进入该 runtime 上下文，并用自定义 `ThreadWaker`（`thread::park`/`unpark`）直接 poll 请求构造（含 `buffer_body`）、中间件栈/handler future、sink 写入与响应体读取。这样每个同步请求没有额外的跨线程 channel 派发往返，多个同步调用线程可以并行执行各自的请求 future，同时仍具备 Tokio 定时器/IO 上下文（例如响应体超时使用的 `sleep_until` 以及用户 handler/中间件中的 Tokio 原语）。
- 因此同步 API 不会把 `async`/`.await` 暴露给调用方，也不会因为调用方处于别的 async runtime 中而 panic（代价是会阻塞调用线程，这是预期行为；在业务 async runtime 内调用时同样会占用当前线程直到完成）。
- 阻塞 `Response`：`status()`、`headers()`、`extensions()`、`bytes()?`、`text()?`、`json::<T>()?`、`into_reader() -> impl Read`（流式读）、`copy_to(&mut impl Write)?`。响应体读取在调用线程 poll，并进入创建它的客户端 runtime handle；`Response`/`SyncBodyReader` 持有 runtime 的 `Arc`，drop `Client` 后仍可读取。`Response::bytes()` 的缓存/错误重放语义保持不变。
- `Client` 是 `Send + Sync`，克隆共享底层 runtime 和连接池。

### 4.2 异步门面

根模块导出：`AsyncClient`、`AsyncClientBuilder`、`AsyncRequestBuilder`，以及别名 `AsyncResponse`（= `core::Response`）、`AsyncError`（= `core::Error`）。

```rust
let client = AsyncClient::builder()
    .base_uri("https://api.example.com/")?
    .timeout(Duration::from_secs(10))
    .build()?;

let resp = client.get("users/1").send().await?;
let text = resp.text().await?;
```

异步 API 需要 Tokio runtime 上下文（hyper/tokio 的要求），本库不做 runtime 无关抽象。同步门面在调用线程进入私有 runtime handle 后驱动请求与响应体，从而屏蔽这一点。

同步与异步共享同一套 builder 配置逻辑、中间件栈和执行核心；只有 `send()` 的返回形式和响应体读取方式不同。

### 4.3 RequestBuilder

同步 `RequestBuilder` 与异步 `AsyncRequestBuilder` 共享方法集（内部共用配置结构，仅 `send` 不同）：

- 方法快捷方式：`client.get(uri)`、`post`、`put`、`patch`、`delete`、`head`、`options`、`request(method, uri)`。
- URI：相对路径基于 `base_uri` 用 `url` crate 按 RFC 3986 拼接；支持绝对地址；query 通过 `.query(&[("k", "v")])` 追加（保留已有 query）；fragment 在发送时丢弃。没有 `base_uri` 且地址非绝对 → `Error::Builder`/`InvalidRequest`。
- 头：`.header(name, value) -> Result<Self>`（可链式 `?`）、`.headers(HeaderMap) -> Self`；请求头优先于客户端默认头。
- 认证辅助：`.bearer_auth(token)`、`.basic_auth(user, Some(pass))`。
- body：`.body(impl Into<Body>)`、`.json(&T)?`（feature `json`，设置 `content-type: application/json`）、`.form(&pairs)`（urlencoded）、`.multipart(Multipart)`（feature `multipart`）；`.buffer_body()` 要求 `send` 前把流式 body 缓冲为可重放 `Bytes`（供重试/重定向使用）。
- 每请求覆盖：`.timeout(..)`、`.connect_timeout(..)`、`.http_version(..)`、`.proxy(..)`、`.verify_tls(..)`、`.retry(option/policy)`、`.no_retry()`、`.redirect(policy)`、`.http_errors(bool)`、`.decompress(bool)`、`.on_stats(..)`、`.progress(..)`、`.sink(..)`。
- 扩展：`.extension(value) -> Self`（无失败，写入 `Request.extensions`）。

## 5. 中间件与内置能力

### 5.1 默认栈与组装

`ClientBuilder::new()` 的默认配置：`http_errors = true`、`redirect = RedirectPolicy::limited(5)`、`decompress = true`（若 feature 开启）、其余按 `Options` 默认值（`retry = None`、无 cookie store）。默认栈包含内置中间件层；无对应配置时这些层是透明直通，并通过 `is_noop` 在 `Next::run` 中装箱前跳过。外层到内层顺序：

`http_errors → retry → redirect → cookies → [用户 .push 层，按 push 顺序] → decompress → handler`

- `.push(mw)` / `.push_fn(f)`：加入业务中间件组，先 push 的在外层。内置层的 `is_noop` 与 `handle` 早退条件一致：`HttpErrors`（`!http_errors`）、`Retry`（`retry.is_none()`）、`Redirect`（不跟随）、`Cookies`（`cookie_store.is_none()`）、`Decompress`（`!decompress`）。`client.with_middleware(mw)` / `client.with_middleware_fn(f)` 从已有客户端派生新客户端并插入同样的业务层，共享连接池、runtime 和中间件 `Arc`，开销很小。
- `.without_default_middleware()`：不装配内置中间件，用户自行按任意顺序 push 公开的内置中间件（`HttpErrors`、`Retry`、`Redirect`、`Cookies`、`Decompress` 均有公开构造函数）和自定义层；handler 仍由 builder 接在最内层。
- `.handler(impl Handler)`：替换最内层传输。`MockHandler` 和自定义传输走这个入口；启用 mock feature 后无需 hyper 也可运行完整管道。

### 5.2 内置中间件

所有内置中间件都是普通 `Middleware` 实现，只依赖公开 API，不使用特权内部接口。

| 中间件 | 读取的 Options | 行为 |
|---|---|---|
| `HttpErrors` | `http_errors` | 响应回到最外层时，若状态为 400..=599 则转为 `Error::HttpStatus`，附带完整响应；否则透传。请求路径无操作。 |
| `Retry` | `retry: Option<RetryPolicy>` | 按策略决定是否重试：默认只重试幂等方法（GET/HEAD/PUT/DELETE/OPTIONS/TRACE），重试条件默认含连接错误、超时、429、500、502、503、504。每次尝试前 `try_clone` 请求（body 必须可重放）并重新走内层；指数退避加抖动，支持 `Retry-After` 头与 `max_delay`；成功后向响应扩展写入 `RetryCount`。body 不可重放时停止重试并返回最后一次的错误/响应。 |
| `Redirect` | `redirect` | 301/302/303/307/308 跟随最多 N 跳；按 RFC 3986 解析相对 Location；跨 origin 时移除 `Authorization`、`Cookie`、`Proxy-Authorization`；301/302 的 POST 和 303 转 GET 并丢弃 body；307/308 保持方法与 body，需要请求可重放（流式 body 无法重放时返回明确的 `Error`）；上限超出返回 `Error::Redirect`；响应扩展写入重定向历史/最终 URL。无 Location 时原样返回 3xx。 |
| `Cookies` | `cookie_store` | 请求路径从 store 取匹配 URL 的 cookie 加入 `Cookie` 头（用户已设置的不覆盖，按需合并）；响应路径解析 `Set-Cookie` 写回 store（在 redirect 决定跳转之前完成）。`CookieStore` 是公开 trait，默认内存实现满足 domain/path/secure/expires 基础规则，可自行实现持久化 store 并通过 `.cookie_store(Arc<dyn CookieStore>)` 共享。 |
| `Decompress` | `decompress` | 仅响应路径：无 `Content-Encoding` 时直接放行；否则根据 `Content-Encoding`（gzip / x-gzip / deflate / br / zstd，支持多重编码逆序解码）处理。HEAD 与 304 不包装 body，保留描述所选表示的 `content-encoding` 与 `content-length`；204/1xx、`content-length: 0` 或其他已知空 body 响应跳过解码并移除这两个头；其余响应把 body 包装成流式解码流（不整包缓冲）并移除这两个头。解码失败在读取流时以 `Error::Decode`/`Error::Body` 暴露。请求路径不修改头（`Accept-Encoding` 由客户端发请求前按 `decompress` 补充）。 |
| `History`（feature） | 无（独立工具） | 可选公开工具中间件，记录每次经过它的请求快照（method/uri/headers，可选 body 缓冲）；用户通过 `.push(history.clone())` 主动挂载，读取 `Arc<Mutex<Vec<RequestSnapshot>>>`。不在默认栈内。 |

`RetryPolicy` 与 `RedirectPolicy` 是独立配置类型，支持 builder 式构造：

```rust
RetryPolicy::exponential(3)
    .base_delay(Duration::from_millis(200))
    .max_delay(Duration::from_secs(5))
    .jitter(true)
    .retry_statuses([429, 500, 502, 503, 504])
    .retry_errors(|e| e.is_timeout() || e.is_connect())
    .retry_non_idempotent(false)   // 默认 false；开启后 POST 等也可重试（要求 body 可重放）
    .honor_retry_after(true);

RedirectPolicy::limited(5)         // 默认
    .max_hops(10)
    .none()                        // 关闭跟随
    .follow_https_only(true);      // 可选：禁止降级到 http
```

### 5.3 业务中间件写法示例

有状态认证（结构体）：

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

签名/响应预处理（读写 body）：

```rust
#[async_trait]
impl Middleware for SignAndDecode {
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        // 请求体按需缓冲：流只会被读一次，之后变成可重放 Bytes
        let body = req.buffer_body().await?;
        let sig = sign(self.key.as_ref(), req.method(), req.uri(), req.headers(), &body);
        req.headers_mut().insert("x-signature", sig.parse().map_err(Error::custom)?);
        let mut resp = next.run(req, opts).await?;

        // 响应侧：不需要 body 就直接改头；需要就 buffer_body
        resp.headers_mut().insert("x-served-by", HeaderValue::from_static("gw"));
        if resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            == Some("application/json")
        {
            let bytes = resp.buffer_body().await?;
            let decrypted = decrypt(self.key.as_ref(), &bytes)?; // 一次必要复制/分配
            *resp.body_mut() = Body::from_bytes(decrypted);
        }
        Ok(resp)
    }
}
```

一次性逻辑通过 `push_fn` / `middleware_fn` 闭包；有生命周期/共享状态、需要构成命名类型的逻辑实现 trait。两者可混用。

短路与回退：

```rust
let cached = client.with_middleware_fn(|req, _opts, next| async move {
    if let Some(resp) = cache.get(req.uri()).await {
        return Ok(resp);           // 不调用 next
    }
    let resp = next.run(req, _opts).await?;
    if resp.status().is_server_error() {
        return Ok(fallback_response());  // 捕获 inner 错误后降级
    }
    Ok(resp)
});
```

并行对冲（后续自然可做，因为 `Next: Clone + Sync` 且 `run(&self)`）：

```rust
let (a, b) = tokio::join!(
    next.run(req.try_clone().unwrap(), opts.clone()),
    next.run(req, opts),
);
```

## 6. Body 与流式语义

- **可重放**：`Body::Bytes` / `Empty`。JSON、表单、字符串、小文件读入内存等默认走 `Bytes`，重试、307/308 重定向、`try_clone` 都只做引用计数克隆。
- **一次性**：`Body::Stream`。例如流式上传、`tokio::fs::File` 流、channel body。
  - 重试遇到不可重放 body：不重试，返回最后一次尝试的结果。
  - 307/308 重定向遇到不可重放 body：返回明确错误（不静默丢 body 或发空 body）；301/302/303 转 GET 则不需要重放。
  - 用户想对一次性流启用重试/重定向，在 RequestBuilder 上 `.buffer_body()`；或中间件里 `req.buffer_body().await?`，由业务自行决定内存代价。
- **缓冲时机**：`buffer_body()` 只在调用处发生一次，返回 `Bytes` 克隆；之后 body 保持可重放，后续中间件不再复制。
- **响应流式**：默认不缓冲；`into_body()` / `into_stream()` / 阻塞 `into_reader()` 逐块读取。解压、进度、业务包装都是流式包装。
- **sink**：设置 `Options.sink` 后，内部执行在中间件栈成功返回后把响应体流完整写入目标再返回（响应体置空，状态/头/扩展保留）；下载过程中同样触发传输层进度。若最终响应被 `http_errors` 转为 Err，则不写 sink；用户可 `.http_errors(false)` 让错误响应体也可落盘。
- **错误与流**：连接问题可在 `handle` 返回时成为 `Error::Connect`/`Timeout`；body 中途断开或解压损坏则在读取响应体时以 `Error::Body`/`Decode` 出现（不会假装成功）。
- **progress**：传输层字节级回调（上传为请求线上字节，下载为解压前的线上字节），随流式读写触发；`Progress { direction, transferred, total: Option<u64> }`。

## 7. 所有权与性能设计

### 7.1 热路径零拷贝

正常请求（无重试/重定向/读 body）：

- 每层接收拥有的 `Request` 和 `Options`，原地改 headers/body/extensions，再把所有权 move 给 `next.run`；move 不复制堆上的 headers 缓冲、body 字节、URL 字符串。
- 响应从 handler 向上同样按值 move、原地修改；没有 PSR-7 式每层新建对象。
- `Options` 在普通路径上不需要 clone；只有 retry/redirect 需要重放时才 clone（内部 Arc 字段廉价）。
- 中间件栈用 `Arc<Chain>`（`Box<[Arc<dyn Middleware>]>` + handler）共享；派生客户端只克隆引用。
- 不计入网络 IO 的固定开销：每个活跃层每请求一次 `BoxFuture` 装箱 + 动态派发；无对应配置的内置层由 `is_noop` 在装箱前跳过。
- 请求构造在 `default_headers` 为空时直接 move 请求自身的 `HeaderMap`，不合并也不深拷贝整表；`Accept-Encoding` 头值在首次构造后由 `OnceLock` 缓存并克隆。

### 7.2 共享数据与克隆边界

- body 缓冲、配置回调、cookie store、派生客户端：`Bytes` / `Arc` 引用计数。
- `Request::try_clone`：克隆 method/uri/headers/version/extensions；body 仅 `Bytes`/`Empty` 可用。HeaderMap 的 clone 是有分配的小拷贝，只在重试/重定向时发生。
- 若配置了 `default_headers`，请求构造会把默认头与请求头合并；此时请求头优先，合并会复制/合并头表，这是显式配置默认头时的必要成本。
- 扩展值要求 `Clone`：把重数据包进 `Arc<T>`，扩展 clone 就是 Arc 计数。
- 中间件若在向下传递后仍需要请求信息，必须在 move 之前摘出（通常是小的 method/uri 快照或 `Arc<T>` 业务上下文）；这是编译器强制的，不会出现隐式深拷贝。

### 7.3 验证手段

- `criterion` 基准：0/1/5/10 层空中间件吞吐与延迟、header 修改层、body 直通（Bytes 与 Stream）、重试 clone 成本、阻塞封装开销。
- 计数分配器测试（`tests/alloc.rs`）：验证正常路径没有 body 字节复制、没有整请求 header 深拷贝，并在关闭全部内置行为时验证 `is_noop` 跳过使整条栈只剩 handler 的 1 次 `BoxFuture` 分配；把分配数固定为回归门禁。
- 与裸 hyper-util 的基线对比，确认封装开销只来自已知的 BoxFuture 装箱与层逻辑。

## 8. Feature 与依赖

### 8.1 Cargo features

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

# 门面 / 传输
blocking   = []                          # 同步 Client / Response（默认开）
hyper      = ["dep:hyper", "dep:hyper-util"]  # 真实网络
mock       = []                          # MockHandler（测试用，轻量）
rustls-tls = ["hyper", "dep:hyper-rustls"]     # 默认 TLS
native-tls = ["hyper", "dep:hyper-tls"]        # 备选 TLS（与 rustls-tls 二选一）
http2      = ["hyper"]                   # HTTP/2 ALPN / prior knowledge
proxy      = ["hyper"]                   # HTTP/HTTPS CONNECT 代理

# 便利功能 / 中间件
json       = ["dep:serde", "dep:serde_json"]
multipart  = ["dep:serde"]               # multipart 表单构造
redirect   = []
retry      = []
cookies    = ["dep:cookie"]
decompress = ["gzip", "deflate", "brotli", "zstd"]
gzip       = ["dep:async-compression"]   # 细粒度 codec 开关
deflate    = ["dep:async-compression"]
brotli     = ["dep:async-compression"]
zstd       = ["dep:async-compression"]
history    = []
```

说明：

- 两个 TLS 后端可单独启用，也可同时编译；同时启用时默认选择 `rustls-tls`（构建脚本给出编译期提示），并可用 `.tls_backend(TlsBackend::NativeTls)` 显式选择 `native-tls`。`full` 只含 `rustls-tls`。
- 同步/异步：`AsyncClient` 始终可用（核心基于 tokio）；`blocking` 只控制同步门面。`blocking` feature 不引入额外运行时依赖，仍复用 Tokio。
- 核心流式 body、超时、`on_stats`、`progress`、`sink`、`http_errors` 不做 feature 开关（依赖很轻，属于基础语义）。
- `decompress` 拆出 codec 级开关，方便只保留需要的解压器；`Accept-Encoding` 按已编译的 codec 生成。
- `proxy`、`multipart`、`mock`、`history` 默认不开，需要时单独启用或直接用 `full`。

### 8.2 依赖概览

- 基础：`http`、`bytes`、`http-body`、`http-body-util`、`futures-core` / `futures-util`、`async-trait`、`url`、`tokio`（rt、time、net、io-util、sync）、`pin-project-lite`、`thiserror`（或手写 Display/source）。
- 传输：`hyper` 1.x、`hyper-util`（client-legacy、http1、http2、tokio）、`hyper-rustls` + rustls 根证书（webpki-roots / rustls-native-certs）、可选 `hyper-tls`/`native-tls`、可选 proxy 实现（`hyper-http-proxy` 或基于 CONNECT 自实现）。
- 可选功能：`serde`/`serde_json`、`cookie`、`async-compression`（feature 对应 gzip/brotli/zstd/deflate + tokio）。
- 开发：`tokio`（test-util、macros）、`criterion`、`tracing`、本地测试 server（hyper server）。

### 8.3 代码结构（先单 crate，后续可拆 workspace）

```
vidalia/
├── Cargo.toml
├── DESIGN.md
├── bench-compare/             # 与 reqwest 的等条件 Podman 容器基准及结果
├── src/
│   ├── lib.rs                  # 对外导出：同步门面、异步别名、Error、RetryPolicy 等
│   ├── core/
│   │   ├── mod.rs
│   │   ├── request.rs          # Request + 构造/访问/克隆/缓冲
│   │   ├── response.rs         # core Response（异步）
│   │   ├── body.rs             # Body 三态 + http_body 实现
│   │   ├── options.rs          # Options、HttpVersionPreference、ProxyConfig、TransferStats、Progress、Sink
│   │   ├── error.rs            # core Error 及辅助类型
│   │   ├── tls.rs              # TLS 配置与后端选择
│   │   └── stack.rs            # Handler、Middleware、Next（含 is_noop 跳过）、middleware_fn、栈装配
│   ├── client/
│   │   ├── mod.rs
│   │   ├── config.rs           # 同步/异步共享的 builder 配置
│   │   ├── blocking.rs         # blocking::Client、RequestBuilder、Response（调用线程执行 + 后台 I/O runtime）
│   │   ├── async_client.rs     # AsyncClient、AsyncRequestBuilder
│   │   └── request_builder.rs  # 共享的请求构造逻辑
│   ├── middleware/
│   │   ├── mod.rs              # 重导出 core 中间件类型 + async_trait
│   │   ├── http_errors.rs
│   │   ├── retry.rs            # RetryPolicy（feature retry）
│   │   ├── redirect.rs         # RedirectPolicy
│   │   ├── cookies.rs          # CookieStore + 内存实现
│   │   ├── decompress.rs
│   │   └── history.rs
│   ├── multipart.rs            # Multipart 表单体（feature multipart）
│   ├── transport/
│   │   ├── mod.rs
│   │   ├── hyper_transport.rs  # hyper handler、手动连接池、超时/进度/统计
│   │   └── mock.rs             # MockHandler
│   └── util/
│       ├── uri.rs              # base URI / query / 重定向 URL 解析
│       └── headers.rs
├── tests/                      # 中间件、重定向、重试、cookie、解压、流式、错误体、分配测试
├── benches/                    # 管道开销基准
└── examples/                   # 同步、异步、自定义中间件、Mock 测试示例
```

Rust 模块就是文件/目录；先单 crate + features，模块边界保持清楚，等需要第三方独立发布传输/中间件时再按 `vidalia-core`、`vidalia-hyper`、`vidalia-mock` 拆 workspace。

## 9. 测试与基准

1. **核心单元测试**：URI 拼接、query 合并、Body 三态/克隆/缓冲、Headers/Extensions、错误断言与 downcast、Options builder 覆盖。
2. **中间件管道测试（MockHandler）**：洋葱顺序（请求正序、响应逆序）、短路、重试次数与退避、重定向方法/body/敏感头规则、cookie 存取、decompress 流式解码（gzip/br/zstd 测试向量）、http_errors 默认开/关、History 记录、响应扩展与 body 预处理。
3. **阻塞/异步一致性测试**：同一组用例分别走 `Client` 与 `AsyncClient`；同步客户端在 `#[tokio::test]` 内调用也不 panic；sink 落盘；超时覆盖慢速 body。
4. **本地 HTTP 集成测试**：起本地 hyper 测试 server，覆盖 HTTP/1.1 keep-alive、HTTP/2（feature）、流式上传/下载、连接中断、超时、TLS（测试证书）与代理（本地测试代理或 CONNECT 模拟，feature）。
5. **Feature 矩阵**：至少检查 `--no-default-features`、仅 `async + mock`、`full`、以及各 codec 子 feature 组合可编译并通过核心测试；`cargo test --all-features` 为 CI 主入口。
6. **性能与分配**：criterion 基准 + 计数分配器回归测试（第 7.3 节）。
7. **文档测试**：README/`lib.rs` 示例可运行（`cargo test --doc`）。

## 10. 实施阶段

1. **阶段 1：核心管道 + 双门面（Mock 可跑）**
   - 核心类型：Request/Response/Body/Options/Error/Extensions。
   - Handler/Middleware/Next/middleware_fn、栈装配、默认中间件配置（先用占位/空实现）。
   - `MockHandler`、阻塞门面（调用线程执行 + 后台 I/O runtime + blocking Response）、异步门面、RequestBuilder 常用方法。
   - 洋葱顺序、短路、零拷贝 move、错误包装、`http_errors` 真实行为；对应单元测试全部通过。
2. **阶段 2：hyper 传输**
   - HTTP/1.1 连接池、流式 body、超时（connect/总超时/body 包装）、on_stats、progress、sink 收尾、请求级配置键缓存、base URI/headers 合并。
   - 本地测试 server 集成测试。
3. **阶段 3：内置中间件**
   - redirect、retry、cookies、decompress、history；body 重放规则与缓冲；对应测试与测试向量。
4. **阶段 4：TLS / HTTP/2 / 代理**
   - rustls 默认 + native-tls 备选；ALPN/prefer h2；HTTP 代理与 CONNECT；跨源头剥离等安全测试。
5. **阶段 5：便利层与收尾**
   - json、multipart、auth 辅助、阻塞 Response reader、feature 矩阵与文档、示例、基准与分配回归门禁。

## 11. 已定决策与后续可选

已定：

- 同步默认，中间件只写一套 async；同步门面由调用线程进入私有 Tokio runtime handle 驱动请求与响应体，后台线程的 runtime 负责 I/O 与定时器。
- 不用 tower；核心 API 为 `Middleware` trait + 闭包 helper + `Next` 无生命周期。
- 内置中间件全部通过公开 trait 实现；默认层序如上；业务层默认在 retry/redirect/cookies 之内、decompress 之外。
- 每次请求/重试/重定向的配置为 `Options`（Checkable typed bag），业务上下文/元数据走 `Request`/`Response` extensions。
- 单 crate + features；`full` 含 rustls-tls；TLS 后端可同时编译并通过 `TlsBackend` 选择。
- 内置层的无操作判断集中为 `Middleware::is_noop`，`Next::run` 在装箱前跳过；默认无配置或关闭对应行为时不支付该层 `BoxFuture` 开销。
- 错误带响应：异步核心错误含核心 `Response`，同步错误含同步 `Response`。

后续可选（一期不做，设计上留口）：

- `.push_outer()` 一类的外层插入快捷方法（目前用 `.without_default_middleware()` 手动组装满足）。
- 单请求临时中间件（目前用派生客户端 + request extensions 控制）。
- 中间件的命名/锚点插入（Guzzle HandlerStack 风格）。
- HTTP/3、连接池细粒度配置、系统 TLS 与 rustls 同时编译的动态选择、字符集自动检测等。
