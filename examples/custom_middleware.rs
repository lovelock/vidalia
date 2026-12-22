//! Custom middleware example against a minimal local HTTP/1.1 server.
//!
//! Run with: `cargo run --example custom_middleware`

#![allow(clippy::result_large_err)]
mod support;

use std::time::Instant;

use support::LocalServer;
use vidalia::core::error::Result;
use vidalia::core::response::Response;
use vidalia::header::{self, HeaderName, HeaderValue};
use vidalia::middleware::{async_trait, Middleware, Next, StatusCode};
use vidalia::{Client, Options, Request};

const X_DEMO_CLIENT: HeaderName = HeaderName::from_static("x-demo-client");
const X_ELAPSED_MS: HeaderName = HeaderName::from_static("x-elapsed-ms");

/// Injects a request header and records elapsed time on the response.
struct TimingMiddleware;

#[async_trait]
impl Middleware for TimingMiddleware {
    async fn handle(&self, mut req: Request, opts: Options, next: Next) -> Result<Response> {
        let started = Instant::now();
        req.headers_mut()
            .insert(X_DEMO_CLIENT, HeaderValue::from_static("vidalia"));

        let mut response = next.run(req, opts).await?;
        let elapsed = started.elapsed().as_millis().to_string();
        if let Ok(value) = HeaderValue::from_str(&elapsed) {
            response.headers_mut().insert(X_ELAPSED_MS, value);
        }
        Ok(response)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = Client::builder()
        .base_uri(server.base_url())?
        .push(TimingMiddleware)
        .build()?;

    let response = client
        .get("/hello")
        .header(header::ACCEPT, "text/plain")?
        .send()?;

    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(X_ELAPSED_MS).is_some());
    // The local server echoes the injected request header back to the client.
    assert_eq!(
        response
            .headers()
            .get("x-echo-x-demo-client")
            .and_then(|value| value.to_str().ok()),
        Some("vidalia")
    );
    assert_eq!(response.text()?, "hello from local server");

    let records = server.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].header("x-demo-client"), Some("vidalia"));

    println!("status: {}", response.status());
    println!("elapsed header: {:?}", response.headers().get(X_ELAPSED_MS));
    println!(
        "server saw x-demo-client: {:?}",
        records[0].header("x-demo-client")
    );
    println!("custom_middleware example passed");
    Ok(())
}
