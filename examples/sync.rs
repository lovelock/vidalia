//! Blocking client example.
//!
//! Run with: `cargo run --example sync`

#![allow(clippy::result_large_err)]
use std::time::Duration;

use vidalia::Client;

fn main() -> Result<(), vidalia::Error> {
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .connect_timeout(Duration::from_secs(5))
        .build()?;

    let response = client
        .get("https://example.com/")
        .header("accept", "text/html")?
        .send()?;

    println!("status: {}", response.status());
    println!("content-type: {:?}", response.headers().get("content-type"));
    println!("body bytes: {}", response.bytes()?.len());
    Ok(())
}
