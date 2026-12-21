//! Mock transport example: exercise the full pipeline without a network.
//!
//! Run with: `cargo run --example mock`
//! With the `mock` feature, this uses the built-in `MockHandler`; otherwise it
//! uses a plain closure handler as a stand-in.

#![allow(clippy::result_large_err)]
use vidalia::AsyncClient;

#[tokio::main]
async fn main() -> Result<(), vidalia::AsyncError> {
    #[cfg(feature = "mock")]
    let (client, response) = {
        let mock = vidalia::MockHandler::ok("hello from MockHandler");
        let client = AsyncClient::builder().handler(mock.clone()).build()?;
        let response = client.get("https://example.invalid/mock").send().await?;
        let recorded = mock.record_requests();
        println!("recorded requests: {}", recorded.lock().unwrap().len());
        (client, response)
    };

    #[cfg(not(feature = "mock"))]
    let (client, response) = {
        use vidalia::core::response::Response;
        use vidalia::core::stack::handler_fn;
        use vidalia::middleware::StatusCode;
        use vidalia::{Options, Request};

        let handler = handler_fn(|_req: Request, _opts: Options| async move {
            Ok::<_, vidalia::AsyncError>(Response::new(
                StatusCode::OK,
                "hello from a closure handler (enable `mock` for MockHandler)",
            ))
        });
        let client = AsyncClient::builder().handler(handler).build()?;
        let response = client.get("https://example.invalid/mock").send().await?;
        (client, response)
    };

    println!("status: {}", response.status());
    println!("body: {}", response.text().await?);
    let _ = client;
    Ok(())
}
