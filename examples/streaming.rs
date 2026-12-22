//! Streaming request and response bodies against a minimal local HTTP/1.1
//! server with the blocking client.
//!
//! Run with: `cargo run --example streaming`

#![allow(clippy::result_large_err)]
mod support;

use bytes::Bytes;
use futures_util::stream;
use support::LocalServer;
use vidalia::core::error::Error as CoreError;
use vidalia::header;
use vidalia::middleware::StatusCode;
use vidalia::{Body, Client};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = Client::builder().base_uri(server.base_url())?.build()?;

    // Upload unknown-length chunks; hyper uses chunked transfer encoding.
    let upload = stream::iter([
        Ok::<Bytes, CoreError>(Bytes::from_static(b"chunk-one ")),
        Ok(Bytes::from_static(b"chunk-two ")),
        Ok(Bytes::from_static(b"chunk-three")),
    ]);

    let response = client
        .post("/echo")
        .header(header::CONTENT_TYPE, "text/plain")?
        .body(Body::from_stream(upload))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);

    // Read the echoed response incrementally through the synchronous reader.
    let mut reader = response.into_reader();
    let mut downloaded = Vec::new();
    std::io::copy(&mut reader, &mut downloaded)?;

    let expected_upload = b"chunk-one chunk-two chunk-three";
    assert_eq!(downloaded.as_slice(), expected_upload);

    let records = server.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].path(), "/echo");
    assert_eq!(records[0].body.as_slice(), expected_upload);
    assert_eq!(records[0].header("content-length"), None);
    assert_eq!(records[0].header("transfer-encoding"), Some("chunked"));

    // Consume a chunked response streamed by the local server.
    let response = client.get("/chunked").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    let mut reader = response.into_reader();
    let mut chunked = Vec::new();
    std::io::copy(&mut reader, &mut chunked)?;
    assert_eq!(chunked.as_slice(), b"streamed-from-local-server");

    println!(
        "uploaded:   {} bytes (chunked request body)",
        expected_upload.len()
    );
    println!(
        "downloaded: {} bytes ({:?}, chunked response body)",
        chunked.len(),
        String::from_utf8_lossy(&chunked)
    );
    println!("streaming example passed (2 real requests to local server)");
    Ok(())
}
