# vidalia

`vidalia` 是一个以 **洋葱中间件（onion middleware）** 为核心的 Rust HTTP 客户端：

- 默认提供**同步阻塞**门面 `Client`（调用线程驱动请求与响应体，私有单线程 Tokio runtime 在后台驱动 I/O 与定时器，不向调用方暴露 async 签名）；同时提供共享同一套中间件与配置模型的异步门面 `AsyncClient`。
- 中间件是普通的 `async` trait 实现或闭包（`Middleware` / `Next`），每层拿到拥有的 `Request` 和 `Options`，原地修改后按值 move 给下一层；响应沿原路返回。`Next` 可克隆、`'static`、可调用 0..n 次，因此重试、重定向、请求对冲等策略都能写成普通业务中间件。
- 不引入 `tower` / `Service` / `Layer`，协议栈直接基于 `hyper` + `hyper-util`（HTTP/1.1、HTTP/2、连接池、流式 body），TLS 默认用 `rustls`（`hyper-rustls`），也可选 `native-tls`。
- 零拷贝热路径：正常请求不会复制 body 字节，也不会深拷贝整份请求 headers（`tests/alloc.rs` 用计数分配器做回归门禁）。

设计细节见 [`DESIGN.md`](DESIGN.md)。

## 默认中间件栈

默认栈按外层 → 内层顺序装配：

```text
HttpErrors → Retry → Redirect → Cookies → [用户 .push 的中间件，按 push 顺序] → Decompress → Handler
```

- `HttpErrors`：把 4xx/5xx 转成 `Error::HttpStatus` 并保留响应，便于 `err.response()?.text()?`。
- `Retry`：在 `Options.retry` 配置时对幂等请求的重试，按策略重放可重放 body；响应体在重试前做有界丢弃（最多 64 KiB / 250 ms）。策略生效时所有 `Ok` 返回都会写入 `RetryCount`（包含不可重放 body 的 0 次重试提前返回），`Err` 没有响应可挂载扩展；未配置策略时该层被跳过。`Retry-After` 会被 `max_delay` 截断。
- `Redirect`：跟随 301/302/303/307/308，支持相对 `Location`、跨域剥离敏感头、跳数限制，写入 `RedirectHistory` 扩展。
- `Cookies`：通过 `CookieStore`（内置 `MemoryCookieStore`）维护请求/响应 Cookie；来自非 HTTPS 源的 `Secure` Cookie 会被忽略且不会覆盖已有 Cookie，拒绝单标签 TLD 形式 `Domain`（不含完整公共后缀列表）。
- `Decompress`：在应用层看到响应前按 `Content-Encoding` 流式解码 gzip/deflate/brotli/zstd，不整段缓冲；`deflate` 按 RFC 1950 zlib 解码（兼容 raw deflate 回退）。存在 `Content-Encoding` 时空响应/HEAD/204/304/`Content-Length: 0` 不经解码器；其中 HEAD 与 304 保留描述所选表示的 `Content-Encoding`/`Content-Length`，204/1xx 及其他已知空 body 响应仍移除这两个头。解码流中携带的 `Timeout`/`Body` 等错误类型会原样传播。
- 用户 `.push()` 的中间件位于内置策略与 `Decompress` 之间，因此每次重试/重定向都会重新经过它，且它看到的是已解压的流式响应。
- `.without_default_middleware()` 可关闭默认内置层，再手动 `push(HttpErrors)`、`push(Retry)` 等；默认栈中无对应配置的内置层通过 `Middleware::is_noop(&opts)` 在调度时跳过（不装箱其 future）。

## Cargo features

`vidalia` 的 feature 可以按需裁剪：

| Feature | 默认 | 说明 |
| --- | :---: | --- |
| `blocking` | ✓ | 同步门面 `Client` / `Response` / `RequestBuilder` |
| `hyper` | ✓ | 基于 `hyper` + `hyper-util` 的真实传输、连接池、HTTP/1.1 |
| `rustls-tls` | ✓ | 默认 TLS 后端（`hyper-rustls` + `rustls`/ring + webpki roots） |
| `native-tls` |  | 可选原生 TLS 后端（`hyper-tls` + `native-tls`） |
| `http2` | ✓ | HTTP/2 支持（ALPN / prior knowledge / `http2_only`） |
| `proxy` |  | HTTP 代理（absolute-form）与 HTTPS 代理（CONNECT 隧道） |
| `redirect` | ✓ | 重定向中间件 |
| `retry` | ✓ | 重试中间件与 `RetryPolicy` |
| `cookies` | ✓ | Cookie 中间件、`CookieStore` trait 与内存实现 |
| `decompress` | ✓ | 解压中间件，等价于启用 `gzip` + `deflate` + `brotli` + `zstd` |
| `gzip` / `deflate` / `brotli` / `zstd` | 经 `decompress` | 单个流式解码器 |
| `json` | ✓ | `json()` 请求体/响应体便捷方法（`serde` / `serde_json`） |
| `multipart` |  | `Multipart` 表单体构造器 |
| `history` |  | 可选的请求快照中间件 `History`（需手动 `.push()`） |
| `mock` |  | `MockHandler`，用于无网络测试完整管线 |
| `full` |  | 启用除 `native-tls` 外的全部常用能力 |

## 快速开始

### 同步客户端（默认）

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

### 异步客户端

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

### 自定义中间件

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

也可以用 `push_fn(|req, opts, next| async move { ... })` 或 middleware 的 `middleware_fn` 写闭包中间件。

### Header 常量

`vidalia::header` 重导出 `http::header` 的标准常量（`CONTENT_TYPE`、`ACCEPT`、`AUTHORIZATION`、`COOKIE`、`SET_COOKIE`、`LOCATION`、`USER_AGENT` 等），并额外提供常用自定义头的 `HeaderName` 常量：`X_REQUEST_ID`、`X_CORRELATION_ID`、`X_API_KEY`、`X_IDEMPOTENCY_KEY`、`X_FORWARDED_FOR`、`X_FORWARDED_HOST`、`X_FORWARDED_PROTO`、`X_REAL_IP`。`default_header`、请求 builder 的 `header` 以及 `headers().get()` 都可直接使用这些常量，无需手写字符串。

```rust
use vidalia::header;

let response = client
    .get("/items")
    .header(header::ACCEPT, "application/json")?
    .header(header::X_REQUEST_ID, "req-42")?
    .send()?;
let content_type = response.headers().get(header::CONTENT_TYPE);
```

### 使用 MockHandler 离线测试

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

需要启用 `mock` feature（省略 `tokio::main` 可用 `# #[tokio::main]` 隐藏）。

## TLS 配置

默认启用 `rustls-tls`（`rustls` + ring + webpki roots）；`native-tls` 为可选后端。两者同时启用时构建脚本会给出编译期 warning，默认选择 rustls；可用 `.tls_backend(TlsBackend::NativeTls)` 显式选择后端。`TlsBackend::Auto` 在仅启用一个后端时自动选择，未启用任何后端则没有 TLS 能力。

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

- `.tls_config(TlsConfig::new(...))` 一次性传入后端、CA 证书 DER 列表和客户端证书身份。
- `.tls_ca_cert_der(der)` 向自定义 CA 根列表追加一个 DER 编码 X.509 证书（可多次调用累积多个）；**一旦提供至少一个自定义 CA，就替换默认信任根**：rustls 不再加载 webpki roots，native-tls 关闭平台内置根（`disable_built_in_roots(true)`）。为空且 `verify_tls` 为真时，rustls 使用 webpki roots，native-tls 使用平台/内置根。
- `.tls_client_identity_pkcs8(cert_der, key_pkcs8_der)` 配置 mTLS 客户端证书与 PKCS#8 DER 私钥。
- `.verify_tls(false)` 禁用证书校验；直连与代理 CONNECT 后的 TLS 握手错误均映射为 `Error::Tls`（保留原始错误为 `source`），TCP/DNS 建连失败才映射为 `Error::Connect`。
- 未启用任何 TLS feature（`rustls-tls`/`native-tls`）时，请求 `https://` 会在建连前返回 `Error::Tls`，不会误报 `Error::Connect`。
- `.base_uri(...)` 拒绝包含 userinfo 的基础 URL（返回 `Error::Builder`）；凭据请放在每个请求 URL 中（会转为 `Authorization: Basic` 并清除 URI/Host 中的 userinfo）或使用 `.basic_auth()`/`.bearer_auth()`。

## 代理

配置 `ProxyConfig` 后：

- `http://` 目标：客户端向代理发送 absolute-form 请求（`GET http://host/path HTTP/1.1`），如代理 URL 带凭据则添加 `Proxy-Authorization: Basic ...`。前向代理返回 407 时统一映射为 `Error::Proxy`。
- `https://` 目标：先向代理发送 `CONNECT host:port HTTP/1.1`；代理返回 2xx 后在该隧道上完成 TLS 握手，再发送正常 HTTP/1.1 请求（需启用 `rustls-tls` 或 `native-tls`；未启用 TLS 时请求 `https://` 返回 `Error::Tls`）。CONNECT 响应头读取上限严格为 64 KiB（超过即返回 `Error::Proxy`，不会多读一个字节），并保留同一 TCP 包中紧跟在响应头后的隧道残留字节。
- 代理不可达、CONNECT 被拒绝（含 407）、手动代理交换错误（含隧道写入/读取失败）等映射为 `Error::Proxy`，并保留底层错误作为 `source`。
- 超时语义：`connect_timeout` 只约束建连阶段（TCP 连接、代理 CONNECT 隧道握手、TLS 握手、新 HTTP/2 连接的协议就绪——含经代理场景），等待响应头（包括新 HTTP/2 连接上的 `send_request`）和读取响应体只受总 `timeout` 约束；手动建连路径每个等待阶段都同时受 `min(connect_timeout 截止时间, timeout 截止时间)` 约束，总 `timeout` 不会失效。若总超时比建连阶段的 `connect_timeout` 更短，则在建连阶段以总超时的截止时间和时长报告 `TimeoutPhase::Connect`；响应头等待超时报告 `TimeoutPhase::ResponseHead`。
- 新 HTTP/2 连接的“协议就绪”以收到**完整且合法的服务端初始 `SETTINGS` 帧**为准：校验 9 字节帧头（24 位长度、类型 `0x4`、不置 ACK 标志、stream id 为 `0`、长度是 6 的倍数且不超过 16384 字节）及完整 payload，支持任意分片/逐字节到达（剩余字节原样留给 hyper 读取）。不再以任意首字节判就绪，也不接受服务端发送客户端连接前言 magic（属非法前缀）。读到 EOF、底层 I/O 错误、hyper 连接任务先退出、或非法/超大/非 `SETTINGS` 前缀时立即唤醒并返回非超时的 `Error::Connect`，不会等待 deadline 或误报 `Timeout(Connect)`/`Timeout(ResponseHead)`；其中底层读取 `std::io::Error` 与 hyper 连接任务错误作为原始 `source` 保留（`ConnectError::source()` / 标准 `source()` 链可 downcast 回原类型，嵌套内部包装不会产生重复展示节点）。
- URL 中的 userinfo（初始请求 URL 与重定向 `Location`）会转为 `Authorization: Basic`（若尚未设置 Authorization）并从 URI 与 `Host` 中清除；直连与经代理的 absolute-form 请求行均不泄漏 userinfo。重定向跨源时还会移除旧 `Host`/敏感头。`Host` 仅在默认端口（http:80、https:443）省略端口，`http://host:443` 等非默认端口保留 `:port`。
- IPv6 字面量目标（`http://[::1]:port/`）与 IPv6 代理地址在直连及手动/池化路径均受支持（连接时去方括号并处理 zone 标识，`Host` 保留方括号）。

## 连接复用与阻塞门面

- 设置 `proxy`、`connect_timeout` 或 `on_stats` 时不会逐请求强制新建连接：HTTP/1.1 与 HTTP/2 sender 通过内部手动连接池按 `(scheme, host, port, proxy, verify_tls, http_version)` 复用，仅当池中连接已关闭/过期时才重新建连。新的 HTTP/2 连接只在首个请求成功收到响应后才放入池中，握手/请求失败不会留下不可用的 sender。手动池最多保留 16 个 key、每个 key 最多 4 个空闲 sender；空闲超过 60 秒的 sender 在后续 `take`/`put` 时清理（无后台定时任务），空 key 与超限 key 按最近使用时间淘汰。`on_stats` 与 `progress` 在池化请求/响应体上统计，不破坏 `Content-Length` 等 framing（不会因进度包装退化为 chunked）。
- 响应体包装保留 `HttpBody::is_end_stream` / `size_hint`：空响应体（204/304/HEAD、`Content-Length: 0` 或直接 `Body::Empty`）即使调用方不读取 body 直接 drop，也会立即归还手动池中的连接。相反，由新建 HTTP/1.1 连接（直连、TLS 或经代理的手动路径）承载的非空响应体若未读完就随响应一起 drop，连接会被保守地中止并关闭底层 socket，不会归还连接池，避免半读连接被后续请求复用；完整读完响应体后才归还 sender，读取 body 出错则丢弃该连接。`on_stats` 会在响应体读取完成、出错或响应提前 drop 时收尾一次，并记录真实的连接建立耗时 `connect_time`。
- 阻塞门面 `Response` 的 `bytes()` 在失败后缓存可重放的错误（保留 `source` 链与内层已知错误类型：重复/并发调用仍可用 `is_timeout`/`is_connect`/`is::<E>()`/`downcast_ref::<E>()` 判别；标准 `std::error::Error::source()` 链上的 `downcast_ref` 也能访问原始内层错误对象，内部 `SharedSource` 包装在标准 `source()` 链中被透明跳过，不产生重复展示文本节点），重复/并发调用返回同一错误；失败后 `into_body()`/`into_reader()` 重放错误流而不是返回空 body；`SyncBodyReader::read` 返回的 `io::Error` 保留错误 kind（超时为 `TimedOut`、连接失败为 `ConnectionAborted`、其他为 `Other`）及完整 source 链与嵌套类型。Response 持有 runtime 的 `Arc`，drop `Client` 后仍可读取。降级约定：`CoreError::HttpStatus(HttpStatusError)` 内含非 `Sync` 的 `Response`/流式 body，无法作为 `Box<dyn Error + Send + Sync>` 的 source 对象保留；`io_error_from_core` 将其降级为 `BodyError`（消息包含状态码与文本），其 status/method/uri 仍可从消息读取，标准 source 链中可 downcast 到 `BodyError` 而非 `HttpStatusError`。
- 阻塞门面的请求准备、中间件栈执行与响应体读取直接由调用线程驱动（期间进入私有 runtime handle 以保留 Tokio 定时器/IO 上下文），私有后台线程只负责驱动传输 I/O 与定时器任务；多个同步调用线程因此并行执行各自的请求 future，不再把一个 client 的所有请求串行派发到后台 runtime。`Response` 与 `SyncBodyReader` 仍持有 runtime 的 `Arc`，drop `Client` 后仍可读取。
- 中间件热路径避免了对所有请求做无关工作：`HttpErrors` 只在启用时克隆 method/uri 并通过请求内部标志标记，不再逐请求创建 `Arc<Mutex<...>>` 槽位；`Redirect` 只在真正收到可跟随的 `Location` 时才解析 URL，并把最终请求信息以内部扩展仅附加在启用错误转换的错误响应上，由 `HttpErrors` 在包装 `HttpStatusError` 前移除；`Decompress` 不逐请求克隆 `Options` 且无 `Content-Encoding` 时直接放行；`Next::run` 对 `is_noop(&opts)` 为真的内置层（关闭 `HttpErrors`、无 `retry` 策略、不跟随重定向、无 cookie store、关闭解压）在装箱 future 前直接跳过；`Accept-Encoding` 头值按编译期启用的 codec 用 `OnceLock` 缓存；默认请求头为空时请求构造直接 move `HeaderMap`，不做整表深拷贝；`Stack` 用单个共享 `Chain` 并以空层快速路径执行。
- 重定向的 `HttpStatusError` 记录最终请求（含重定向后的）method/uri；最终请求信息通过请求作用域的 `http_errors_enabled` 内部标志与仅错误响应使用的 `FinalRequestInfo` 传给 `HttpErrors`，不会在正常响应或自定义栈响应上残留内部扩展，因此 `http_errors(false)` 或自定义栈（如只挂 `Redirect` 不挂 `HttpErrors`）都不会泄漏内部扩展；重定向 `Location` 的 userinfo 仅在调用方未显式设置 `Authorization` 时才转为 Basic。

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

完整用法见 `examples/`（共享的最小本地 server 在 `examples/support/mod.rs`）与 `tests/proxy.rs`。

## Examples / Tests / Benchmarks

```bash
# 示例（全部不访问外网；除 mock 外都会在 127.0.0.1:0 启动 examples/support/mod.rs 内置的最小 HTTP/1.1 server，并走真实 hyper 传输）
cargo run --example sync
cargo run --example async
cargo run --example custom_middleware
cargo run --example mock --features mock  # mock 示例在默认 features 下也可运行（回退为闭包 handler）

# 功能示例（真实 TCP 请求本地 server，逐项打印并断言结果）
cargo run --example request_builder  # base_uri/header 常量/query/bearer+basic/json/form/body/extension/每请求覆盖项
cargo run --example onion            # 自定义 Middleware + push_fn：洋葱顺序与短路（http_errors(false) 观察 401，短路不触达 server）
cargo run --example pipeline         # 503 retry → 302 redirect → Set-Cookie 自动回带
cargo run --example streaming        # Body::from_stream 分块上传（chunked）+ into_reader 流式下载 + chunked 响应
cargo run --example multipart --features multipart
cargo run --example decompress       # 默认栈流式 gzip 解码；decompress(false) 读取原始压缩体与响应头

# 测试
cargo test
cargo test --all-features
cargo test --doc

# 基准（criterion：0/1/5/10 层空中间件、header 修改层（预构造 HeaderName）、body 直通（Bytes/Stream 真实消费）、请求 try_clone 重试成本、阻塞门面（默认栈/minimal/reader 调用线程路径）、裸 hyper-util 与本地 loopback 上 async/blocking 基线）
cargo bench --bench pipeline
# 与 reqwest 的等条件 Podman 容器基准及结果见 bench-compare/README.md

# 检查
cargo check
cargo check --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo check --examples
```

测试覆盖洋葱顺序与短路、重试、重定向、http_errors、流式解压（zlib/raw deflate、空体及 HEAD/304 头保留、错误传播）、Cookie、History、代理（HTTP 转发 + CONNECT 隧道 + 大响应头/407）、同步/异步门面、TLS 配置、纯 `std::net` 最小本地 HTTP/1.1 server 上的真实 TCP 端到端往返（`tests/local_server_e2e.rs`）与计数分配器零拷贝及内置空操作层跳过回归门禁（`tests/alloc.rs`）。

### 默认 features 与 `--all-features` 的测试覆盖

- **默认 features**（`blocking,hyper,rustls-tls,http2,redirect,retry,cookies,decompress,json`）下 `cargo test` 运行：
  - `tests/alloc.rs`（1 条，计数分配器零拷贝与内置空操作层跳过门禁）
  - `tests/mvp.rs`（默认 18 条；按已启用 feature 运行 MVP/管线/解压/重试/重定向/Cookie 用例）
  - `tests/pipeline.rs`（11 条；已改为使用测试内本地 handler，不再依赖 `mock` feature）
  - `tests/local_server_e2e.rs`（5 条；纯 `std::net::TcpListener` 最小本地 HTTP/1.1 server 绑定 `127.0.0.1:0`，真实 TCP 上验证阻塞/异步门面、builder 的 query/header/Bearer/Basic/JSON/form、chunked 流式上传下载、重试/重定向/Cookie/`http_errors` 与 gzip 流式解码，全程不依赖闭包 handler 或外网）
  - `tests/review_fixes.rs`（默认 51 条；覆盖默认可运行的 H1/H2/M1–M10、L1–L5、第二轮 R1–R10、第三轮 R12/R1b/R12b/R13(非 proxy)/R15/R16、第四轮 HTTP/2 慢响应头/新连接成功后才入池/标准 source 链与 reader 错误、第五轮完整服务端初始 `SETTINGS` 就绪解析、EOF/读错误/连接任务退出即时唤醒、1 字节停顿仍走 `connect_timeout`、非法前缀快速失败、按字节分片 `SETTINGS`、HTTPS+ALPN h2 正常/延迟响应、`SharedSource` 展示去重与 `HttpStatus` 降级约定回归，以及第六轮请求 future 取消时 H1/H2/TLS 连接任务中止关 socket、无池残留与无 source 类型化阻塞错误不伪造 source 链回归，TLS 相关走默认 rustls 后端；`mock`/`proxy`/`history`/`native-tls`/无 TLS 专属用例按 cfg 跳过）
  - lib 单元测试（4 条：手动连接池空闲/容量限制回归、`FirstReadNotify` 零容量读不误判 EOF 与就绪后读旁路解析器回归、preface `Io`/`ConnectionFailed` 保留原始 `std::io::Error`/`hyper::Error` source 且嵌套 `SharedSource` 去重回归、阻塞错误缓存保留共享 io source 且 source 链无重复回归；`proxy` 专属的响应头边界单测在默认构建中按 cfg 跳过）
  - doc tests（1 条）
  - `tests/proxy.rs` 在默认构建中按 `proxy` feature 门控为 0 条。
  - 合计 **91 条**（库内单测 4 + 集成测试 86 + 文档测试 1）。
- **`cargo test --all-features`** 额外覆盖：lib 单元测试（5 条：连接池限制 + 64 KiB 代理响应头严格边界 + `FirstReadNotify` 零容量读/就绪后旁路回归 + preface source 保留/去重回归 + 阻塞缓存共享 source 回归）、`tests/mvp.rs`（20 条，含 history 等）、`tests/pipeline.rs`（12 条，含 history）、`tests/proxy.rs`（15 条：HTTP absolute-form、CONNECT 隧道、407→`Error::Proxy`、userinfo 去泄漏、重定向 Location userinfo、IPv6、`http:443` Host、总超时/connect_timeout 阶段、大代理响应头、前向代理与 CONNECT 隧道错误 `source` 保留等）、`tests/local_server_e2e.rs`（5 条，额外在该真实本地 server 用例中验证 multipart 上传）与 `tests/review_fixes.rs`（54 条，额外启用 native-tls CA/后端选择/客户端证书、手动池化复用/空 body 归还/新 HTTP/2 连接首个请求成功后才入池、慢响应头只受总超时约束、同源重定向 userinfo 不覆盖显式 Authorization、自定义栈无扩展残留、缓存错误保留嵌套类型与标准 source 链、reader io::Error kind/source 保留、TLS source 保留、第五轮 HTTP/2 `SETTINGS` 就绪/异常前缀/分片与 `SharedSource`/`HttpStatus` 降级回归、第六轮取消关连接（含代理与 TLS）与无 source 类型化错误回归、第七轮取消后同一客户端正常请求建立新连接且无陈旧池化 sender 残留回归等）以及 `tests/alloc.rs`（1 条）与 doc tests（1 条）。
  - 合计 **113 条**（库内单测 5 + 集成测试 107 + 文档测试 1）。
