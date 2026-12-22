//! Request builder tour against a minimal local HTTP/1.1 server: base URI,
//! queries, header constants, auth, JSON/form/raw bodies, per-request
//! overrides and typed extensions.
//!
//! Run with: `cargo run --example request_builder`

#![allow(clippy::result_large_err)]
mod support;

use std::time::Duration;

use support::{LocalServer, RecordedRequest};
use vidalia::core::error::Result as CoreResult;
use vidalia::core::response::Response;
use vidalia::header::{self, HeaderName, HeaderValue};
use vidalia::middleware::{async_trait, Method, Middleware, Next, StatusCode};
use vidalia::{Client, Options, Request};

const X_CLIENT: HeaderName = HeaderName::from_static("x-client");
const X_REQUEST_TAG: HeaderName = HeaderName::from_static("x-request-tag");

/// Typed request extension: cloned along with the request and visible to
/// user middleware.
#[derive(Clone, Debug)]
struct RequestTag(&'static str);

/// Copies a request extension into a response header so callers can observe
/// that extensions survive the onion stack.
struct TagResponseHeader;

#[async_trait]
impl Middleware for TagResponseHeader {
    async fn handle(&self, req: Request, opts: Options, next: Next) -> CoreResult<Response> {
        let tag = req
            .extensions()
            .get::<RequestTag>()
            .map(|tag| tag.0)
            .unwrap_or("missing");
        let mut response = next.run(req, opts).await?;
        let value = HeaderValue::from_str(tag).expect("example tags are ASCII");
        response.headers_mut().insert(X_REQUEST_TAG, value);
        Ok(response)
    }
}

fn header_or_dash<'a>(record: &'a RecordedRequest, name: &str) -> &'a str {
    record.header(name).unwrap_or("-")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = Client::builder()
        .base_uri(server.base_url())?
        .default_header(X_CLIENT, "vidalia-request-builder-example")?
        .push(TagResponseHeader)
        .build()?;

    // 1. GET with query pairs, header constants, bearer auth, extension and
    //    timeout; the local server answers with JSON.
    let response = client
        .get("/json")
        .query([("page", "2"), ("limit", "10")])
        .header(header::ACCEPT, "application/json")?
        .header(header::X_REQUEST_ID, "req-001")?
        .bearer_auth("secret-token")
        .extension(RequestTag("get-json"))
        .timeout(Duration::from_secs(5))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        response
            .headers()
            .get(X_REQUEST_TAG)
            .and_then(|value| value.to_str().ok()),
        Some("get-json")
    );
    let body: serde_json::Value = response.json()?;
    assert_eq!(body["message"], "hello from local server");
    assert_eq!(body["ok"], true);

    // 2. POST with a JSON body and basic auth; the server echoes the payload.
    let response = client
        .post("/echo")
        .json(&serde_json::json!({ "name": "widget", "quantity": 3 }))?
        .basic_auth("demo", Some("s3cret"))
        .extension(RequestTag("create-item"))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(X_REQUEST_TAG)
            .and_then(|value| value.to_str().ok()),
        Some("create-item")
    );
    let echoed: serde_json::Value = response.json()?;
    assert_eq!(echoed["name"], "widget");
    assert_eq!(echoed["quantity"], 3);

    // 3. POST a form body (application/x-www-form-urlencoded).
    let response = client
        .post("/echo")
        .form([
            ("grant_type", "client_credentials"),
            ("scope", "read write"),
        ])
        .basic_auth("demo", Some("s3cret"))
        .extension(RequestTag("token"))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.text()?,
        "grant_type=client_credentials&scope=read+write"
    );

    // 4. PUT a raw body with an explicit content type.
    let response = client
        .put("/echo")
        .header(header::CONTENT_TYPE, "text/plain")?
        .body("raw payload")
        .extension(RequestTag("replace-item"))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text()?, "raw payload");

    // 5. Arbitrary method with per-request overrides.
    let response = client
        .request(Method::PATCH, "/echo")
        .header(header::CONTENT_TYPE, "text/plain")?
        .body("patched")
        .no_retry()
        .http_errors(false)
        .decompress(false)
        .extension(RequestTag("patch-item"))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text()?, "patched");

    let records = server.records();
    assert_eq!(records.len(), 5);

    assert_eq!(records[0].method, "GET");
    assert_eq!(records[0].target, "/json?page=2&limit=10");
    assert_eq!(records[0].header("accept"), Some("application/json"));
    assert_eq!(
        header_or_dash(&records[0], "authorization"),
        "Bearer secret-token"
    );
    assert_eq!(
        header_or_dash(&records[0], "x-client"),
        "vidalia-request-builder-example"
    );
    assert_eq!(records[0].header("x-request-id"), Some("req-001"));

    assert_eq!(records[1].method, "POST");
    assert_eq!(
        header_or_dash(&records[1], "authorization"),
        "Basic ZGVtbzpzM2NyZXQ="
    );
    assert_eq!(records[1].header("content-type"), Some("application/json"));
    let json_body = String::from_utf8_lossy(&records[1].body);
    assert!(json_body.contains(r#""name":"widget""#));
    assert!(json_body.contains(r#""quantity":3"#));

    assert_eq!(records[2].method, "POST");
    assert_eq!(
        records[2].header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(
        records[2].body.as_slice(),
        b"grant_type=client_credentials&scope=read+write"
    );

    assert_eq!(records[3].method, "PUT");
    assert_eq!(records[3].header("content-type"), Some("text/plain"));
    assert_eq!(records[3].body.as_slice(), b"raw payload");

    assert_eq!(records[4].method, "PATCH");
    assert_eq!(records[4].body.as_slice(), b"patched");

    println!(
        "request builder example: {} real requests observed",
        records.len()
    );
    for (index, record) in records.iter().enumerate() {
        println!(
            "  #{} {} {} auth={} content-type={} client={} request-id={} body={}",
            index + 1,
            record.method,
            record.target,
            header_or_dash(record, "authorization"),
            header_or_dash(record, "content-type"),
            header_or_dash(record, "x-client"),
            header_or_dash(record, "x-request-id"),
            String::from_utf8_lossy(&record.body)
        );
    }
    Ok(())
}
