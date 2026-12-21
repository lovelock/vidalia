# vidalia

`vidalia` 是一个以 **洋葱中间件（onion middleware）** 为核心的 Rust HTTP 客户端：

- 默认提供**同步阻塞**门面 `Client`（内部自带单线程 Tokio runtime，不向调用方暴露 async 签名）；同时提供共享同一套中间件与配置模型的异步门面 `AsyncClient`。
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
- `Retry`：在 `Options.retry` 配置时对幂等请求的重试，按策略重放可重放 body；成功响应写入 `RetryCount` 扩展。
- `Redirect`：跟随 301/302/303/307/308，支持相对 `Location`、跨域剥离敏感头、跳数限制，写入 `RedirectHistory` 扩展。
- `Cookies`：通过 `CookieStore`（内置 `MemoryCookieStore`）维护请求/响应 Cookie。
- `Decompress`：在应用层看到响应前按 `Content-Encoding` 流式解码 gzip/deflate/brotli/zstd，不整段缓冲。
- 用户 `.push()` 的中间件位于内置策略与 `Decompress` 之间，因此每次重试/重定向都会重新经过它，且它看到的是已解压的流式响应。
- `.without_default_middleware()` 可关闭默认内置层，再手动 `push(HttpErrors)`、`push(Retry)` 等。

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
use vidalia::Client;

fn main() -> Result<(), vidalia::Error> {
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    let response = client
        .get("https://example.com/")
        .header("accept", "application/json")?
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

## 代理

配置 `ProxyConfig` 后：

- `http://` 目标：客户端向代理发送 absolute-form 请求（`GET http://host/path HTTP/1.1`），如代理 URL 带凭据则添加 `Proxy-Authorization: Basic ...`。
- `https://` 目标：先向代理发送 `CONNECT host:port HTTP/1.1`；代理返回 2xx 后在该隧道上完成 TLS 握手，再发送正常 HTTP/1.1 请求（需启用 `rustls-tls` 或 `native-tls`）。
- 代理不可达、CONNECT 被拒绝等映射为 `Error::Proxy`；`connect_timeout` 覆盖代理建连与 CONNECT 隧道，`timeout` 照常覆盖整个请求。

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

完整用法见 `examples/` 与 `tests/proxy.rs`。

## Examples / Tests / Benchmarks

```bash
# 示例（examples/sync.rs、async.rs、custom_middleware.rs、mock.rs）
cargo run --example sync
cargo run --example async
cargo run --example custom_middleware
cargo run --example mock --features mock  # mock 示例在默认 features 下也可运行（回退为闭包 handler）

# 测试
cargo test
cargo test --all-features
cargo test --doc

# 基准（criterion：0/1/5/10 层空中间件、header 修改层、body 直通）
cargo bench --bench pipeline

# 检查
cargo check
cargo check --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo check --examples
```

测试覆盖洋葱顺序与短路、重试、重定向、http_errors、流式解压、Cookie、History、代理（HTTP 转发 + CONNECT 隧道）、同步/异步门面以及计数分配器零拷贝回归门禁（`tests/alloc.rs`）。
