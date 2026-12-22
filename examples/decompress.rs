//! Transparent gzip decompression in the default middleware stack, exercised
//! against a minimal local HTTP/1.1 server.
//!
//! Run with: `cargo run --example decompress`

#![allow(clippy::result_large_err)]
mod support;

use support::{LocalServer, GZIP_BODY};
use vidalia::header;
use vidalia::middleware::StatusCode;
use vidalia::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = Client::builder().base_uri(server.base_url())?.build()?;

    // Default stack decodes the gzip stream while it is read.
    let response = client.get("/gzip").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(header::CONTENT_ENCODING).is_none());
    assert!(response.headers().get(header::CONTENT_LENGTH).is_none());
    let text = response.text()?;
    assert_eq!(text, "vidalia decompress example\n");
    println!("decoded text: {text:?}");

    // Opt out per request to inspect the raw gzip payload and headers.
    let response = client.get("/gzip").decompress(false).send()?;
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok()),
        Some("gzip")
    );
    let raw = response.bytes()?;
    assert_eq!(raw.as_ref(), GZIP_BODY);
    assert_eq!(raw.len(), 47);
    println!("raw gzip bytes: {}", raw.len());

    assert_eq!(server.gzip_hits(), 2);
    assert_eq!(server.record_count(), 2);
    println!("decompress example passed (2 real requests to local server)");
    Ok(())
}
