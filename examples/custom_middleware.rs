//! Custom middleware example.
//!
//! Run with: `cargo run --example custom_middleware`

#![allow(clippy::result_large_err)]
use std::time::Instant;

use vidalia::core::error::Result;
use vidalia::core::response::Response;
use vidalia::middleware::{async_trait, HeaderValue, Middleware, Next};
use vidalia::{Client, Options, Request};

/// Injects a request header and records elapsed time on the response.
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
    let client = Client::builder()
        .push(TimingMiddleware)
        .build()?;

    let response = client.get("https://example.com/").send()?;
    println!("status: {}", response.status());
    println!("elapsed header: {:?}", response.headers().get("x-elapsed-ms"));
    Ok(())
}
