//! Async `AsyncClient` request against a minimal local HTTP/1.1 server.
//!
//! Run with: `cargo run --example async`

#![allow(clippy::result_large_err)]
mod support;

use std::time::Duration;

use support::LocalServer;
use vidalia::header;
use vidalia::middleware::StatusCode;
use vidalia::AsyncClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = AsyncClient::builder()
        .base_uri(server.base_url())?
        .timeout(Duration::from_secs(10))
        .build()?;

    let response = client
        .get("/json")
        .header(header::ACCEPT, "application/json")?
        .send()
        .await?;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );

    let body: serde_json::Value = response.json().await?;
    assert_eq!(body["message"], "hello from local server");
    assert_eq!(body["ok"], true);

    println!("status: {}", StatusCode::OK);
    println!("body: {body}");
    assert_eq!(server.record_count(), 1);
    assert_eq!(
        server.records()[0].header("accept"),
        Some("application/json")
    );
    println!("async example passed (1 real HTTP request to local server)");
    Ok(())
}
