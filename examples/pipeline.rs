//! Retry, redirect and cookie middleware working together against a minimal
//! local HTTP/1.1 server.
//!
//! Run with: `cargo run --example pipeline`

#![allow(clippy::result_large_err)]
mod support;

use std::sync::Arc;
use std::time::Duration;

use support::LocalServer;
use vidalia::header;
use vidalia::middleware::{CookieStore, MemoryCookieStore, StatusCode};
use vidalia::{Client, RedirectPolicy, RetryPolicy};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();

    // Cookies only activate when a store is configured.
    let store: Arc<dyn CookieStore> = Arc::new(MemoryCookieStore::new());
    let client = Client::builder()
        .base_uri(server.base_url())?
        .cookie_store(Arc::clone(&store))
        .retry(
            RetryPolicy::exponential(2)
                .base_delay(Duration::from_millis(1))
                .jitter(false)
                .honor_retry_after(false),
        )
        .redirect(RedirectPolicy::limited(5))
        .build()?;

    let response = client.get("/pipeline/start").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text()?, "pipeline complete");

    // 503 (retried) -> 302 + Set-Cookie (stored, then followed) -> 200.
    assert_eq!(server.pipeline_hits(), 2);
    assert!(
        server.saw_pipeline_cookie(),
        "cookie layer should attach the stored cookie to the redirected request"
    );
    let records = server.records();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].path(), "/pipeline/start");
    assert_eq!(records[1].path(), "/pipeline/start");
    assert_eq!(records[2].path(), "/pipeline/final");
    assert_eq!(
        records[2]
            .headers
            .get("cookie")
            .map(String::as_str)
            .unwrap_or(""),
        "session=demo-session"
    );
    assert!(response.headers().get(header::CONTENT_TYPE).is_none());

    println!("attempts on /pipeline/start: {}", server.pipeline_hits());
    println!(
        "cookie attached to /pipeline/final: {}",
        server.saw_pipeline_cookie()
    );
    for (index, record) in records.iter().enumerate() {
        println!(
            "  #{} {} {} cookie={}",
            index + 1,
            record.method,
            record.path(),
            record.header("cookie").unwrap_or("-")
        );
    }
    println!("pipeline example passed (3 real requests to local server)");
    Ok(())
}
