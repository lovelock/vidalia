//! Async client example.
//!
//! Run with: `cargo run --example async`

#![allow(clippy::result_large_err)]
use std::time::Duration;

use vidalia::AsyncClient;

#[tokio::main]
async fn main() -> Result<(), vidalia::AsyncError> {
    let client = AsyncClient::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    let response = client
        .get("https://example.com/")
        .header("accept", "application/json")?
        .send()
        .await?;

    println!("status: {}", response.status());
    println!("body: {}", response.text().await?);
    Ok(())
}
