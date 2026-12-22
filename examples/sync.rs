//! Blocking `Client` request against a minimal local HTTP/1.1 server.
//!
//! No external network is needed; the server listens on `127.0.0.1:0`.
//!
//! Run with: `cargo run --example sync`

#![allow(clippy::result_large_err)]
mod support;

use std::time::Duration;

use support::LocalServer;
use vidalia::header;
use vidalia::middleware::StatusCode;
use vidalia::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = Client::builder()
        .base_uri(server.base_url())?
        .timeout(Duration::from_secs(10))
        .connect_timeout(Duration::from_secs(5))
        .build()?;

    let response = client
        .get("/hello")
        .header(header::ACCEPT, "text/plain")?
        .header(header::USER_AGENT, "vidalia-sync-example/1.0")?
        .send()?;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        response
            .headers()
            .get("x-local-server")
            .and_then(|value| value.to_str().ok()),
        Some("vidalia")
    );
    assert_eq!(
        response
            .headers()
            .get("x-echo-user-agent")
            .and_then(|value| value.to_str().ok()),
        Some("vidalia-sync-example/1.0")
    );

    println!("status: {}", response.status());
    println!(
        "content-type: {:?}",
        response.headers().get(header::CONTENT_TYPE)
    );
    let body = response.text()?;
    println!("body: {body:?}");
    assert_eq!(body, "hello from local server");

    let records = server.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].header("accept"), Some("text/plain"));
    assert_eq!(
        records[0].header("user-agent"),
        Some("vidalia-sync-example/1.0")
    );
    println!("sync example passed (1 real HTTP request to local server)");
    Ok(())
}
