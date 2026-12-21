//! Build-time hints for mutually compiled TLS backends.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let rustls = std::env::var_os("CARGO_FEATURE_RUSTLS_TLS").is_some();
    let native = std::env::var_os("CARGO_FEATURE_NATIVE_TLS").is_some();
    if rustls && native {
        println!(
            "cargo:warning=vidalia: both `rustls-tls` and `native-tls` are enabled; the default TLS backend is rustls. Call ClientBuilder::tls_backend(TlsBackend::NativeTls) to explicitly select native-tls."
        );
    }
}
