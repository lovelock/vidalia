//! Multipart form upload built with `Multipart` and sent through the blocking
//! request builder to a minimal local HTTP/1.1 server.
//!
//! Run with: `cargo run --example multipart --features multipart`

#![allow(clippy::result_large_err)]
mod support;

use support::LocalServer;
use vidalia::header;
use vidalia::middleware::StatusCode;
use vidalia::multipart::Multipart;
use vidalia::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let form = Multipart::with_boundary("vidalia-demo-boundary")
        .field("title", "quarterly report")
        .file_with_type(
            "attachment",
            "notes.txt",
            "text/plain",
            "hello from multipart",
        )
        .file("blob", "data.bin", [0_u8, 1, 2, 3]);

    let client = Client::builder().base_uri(server.base_url())?.build()?;
    let response = client.post("/echo").multipart(form).send()?;

    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("-")
        .to_string();
    assert_eq!(
        content_type,
        "multipart/form-data; boundary=vidalia-demo-boundary"
    );

    let echoed = response.text()?;
    assert!(echoed.contains(
        "--vidalia-demo-boundary\r\nContent-Disposition: form-data; name=\"title\"\r\n\r\nquarterly report\r\n"
    ));
    assert!(echoed.contains(
        "Content-Disposition: form-data; name=\"attachment\"; filename=\"notes.txt\"\r\nContent-Type: text/plain\r\n\r\nhello from multipart\r\n"
    ));
    assert!(echoed.contains(
        "Content-Disposition: form-data; name=\"blob\"; filename=\"data.bin\"\r\nContent-Type: application/octet-stream\r\n\r\n"
    ));
    assert!(echoed.ends_with("--vidalia-demo-boundary--\r\n"));

    let records = server.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].method, "POST");
    assert_eq!(records[0].path(), "/echo");
    assert_eq!(
        records[0].header("content-type"),
        Some(content_type.as_str())
    );
    assert_eq!(records[0].body, echoed.as_bytes());

    println!("content-type: {content_type}");
    println!(
        "multipart body: {} bytes echoed by local server, final boundary intact",
        echoed.len()
    );
    println!("multipart example passed (1 real request to local server)");
    Ok(())
}
