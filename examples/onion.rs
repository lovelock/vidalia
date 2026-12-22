//! Onion middleware example: a custom `Middleware` implementation, a closure
//! layer, execution order and short-circuiting against a minimal local server.
//!
//! User layers run in push order, after the built-in layers and before
//! `decompress -> handler`.
//!
//! Run with: `cargo run --example onion`

#![allow(clippy::result_large_err)]
mod support;

use std::sync::{Arc, Mutex};

use support::LocalServer;
use vidalia::core::error::{Error as CoreError, Result as CoreResult};
use vidalia::core::response::Response;
use vidalia::header::{self, HeaderValue};
use vidalia::middleware::{async_trait, Middleware, Next, StatusCode};
use vidalia::{Client, Options, Request};

type Log = Arc<Mutex<Vec<&'static str>>>;

/// Rejects unauthenticated requests before they reach the transport.
struct BearerGuard {
    log: Log,
}

#[async_trait]
impl Middleware for BearerGuard {
    async fn handle(&self, req: Request, opts: Options, next: Next) -> CoreResult<Response> {
        if req.headers().get(header::AUTHORIZATION).is_some() {
            self.log.lock().unwrap().push("bearer-guard:forward");
            next.run(req, opts).await
        } else {
            self.log.lock().unwrap().push("bearer-guard:short-circuit");
            Ok(Response::new(
                StatusCode::UNAUTHORIZED,
                "missing bearer token",
            ))
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let log: Log = Arc::new(Mutex::new(Vec::new()));

    let client = Client::builder()
        .base_uri(server.base_url())?
        .push_fn({
            let log = Arc::clone(&log);
            move |req: Request, opts: Options, next: Next| {
                let log = Arc::clone(&log);
                async move {
                    log.lock().unwrap().push("outer:before");
                    let mut response = next.run(req, opts).await?;
                    log.lock().unwrap().push("outer:after");
                    response
                        .headers_mut()
                        .insert("x-outer-layer", HeaderValue::from_static("applied"));
                    Ok::<_, CoreError>(response)
                }
            }
        })
        .push(BearerGuard {
            log: Arc::clone(&log),
        })
        .build()?;

    // Missing Authorization: BearerGuard short-circuits, so the request never
    // reaches the local server, but the response still unwinds through the
    // outer layer.
    let response = client.get("/admin").http_errors(false).send()?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response
            .headers()
            .get("x-outer-layer")
            .and_then(|value| value.to_str().ok()),
        Some("applied")
    );
    assert_eq!(response.text()?, "missing bearer token");
    assert_eq!(
        &*log.lock().unwrap(),
        &["outer:before", "bearer-guard:short-circuit", "outer:after"]
    );
    assert_eq!(
        server.record_count(),
        0,
        "short-circuit must not reach the local server"
    );
    println!("short-circuit order: outer:before -> bearer-guard:short-circuit -> outer:after");

    // With credentials the full onion runs and reaches the local server.
    log.lock().unwrap().clear();
    let response = client
        .get("/private")
        .header(header::AUTHORIZATION, "Bearer demo-token")?
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-outer-layer")
            .and_then(|value| value.to_str().ok()),
        Some("applied")
    );
    assert_eq!(response.text()?, "hello from local server");
    assert_eq!(
        &*log.lock().unwrap(),
        &["outer:before", "bearer-guard:forward", "outer:after"]
    );
    let records = server.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].path(), "/private");
    assert_eq!(
        records[0].header("authorization"),
        Some("Bearer demo-token")
    );
    println!("authorized order: outer:before -> bearer-guard:forward -> server -> outer:after");
    println!("onion example passed (1 request reached local server, 1 was short-circuited)");
    Ok(())
}
