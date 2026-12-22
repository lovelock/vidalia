//! Common HTTP header name constants and internal header helpers.
//!
//! The standard header names from [`http::header`] are re-exported here (and
//! at the crate root as [`crate::header`]) so callers do not have to spell
//! header names as strings. A few widely used `X-*` names are provided as
//! additional constants.

pub use http::header::*;

use base64::Engine as _;

use crate::core::error::{InvalidRequest, Result};

/// `x-request-id`: request correlation identifier.
pub const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
/// `x-correlation-id`: correlation identifier propagated across services.
pub const X_CORRELATION_ID: HeaderName = HeaderName::from_static("x-correlation-id");
/// `x-api-key`: API key authentication header.
pub const X_API_KEY: HeaderName = HeaderName::from_static("x-api-key");
/// `x-idempotency-key`: idempotency key for safe request retries.
pub const X_IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("x-idempotency-key");
/// `x-forwarded-for`: originating client address in a proxy chain.
pub const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
/// `x-forwarded-host`: original `Host` in a proxy chain.
pub const X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");
/// `x-forwarded-proto`: original scheme in a proxy chain.
pub const X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");
/// `x-real-ip`: client address reported by a reverse proxy.
pub const X_REAL_IP: HeaderName = HeaderName::from_static("x-real-ip");

/// Validate and construct a header name/value pair.
pub(crate) fn parse_header(
    name: impl AsRef<str>,
    value: impl AsRef<str>,
) -> Result<(HeaderName, HeaderValue)> {
    let name_ref = name.as_ref();
    let name = HeaderName::from_bytes(name_ref.as_bytes())
        .map_err(|e| InvalidRequest::with_source(format!("invalid header name {name_ref:?}"), e))?;
    let value_ref = value.as_ref();
    let value = HeaderValue::from_str(value_ref).map_err(|e| {
        InvalidRequest::with_source(format!("invalid header value for {name_ref:?}"), e)
    })?;
    Ok((name, value))
}

/// Merge request headers over client default headers.
///
/// For any header name present on the request, all default values for that
/// name are replaced by the request values.
pub(crate) fn merge_headers(defaults: &HeaderMap, request: &HeaderMap) -> HeaderMap {
    let mut merged = defaults.clone();
    for name in request.keys() {
        merged.remove(name);
        for value in request.get_all(name) {
            merged.append(name.clone(), value.clone());
        }
    }
    merged
}

/// Add an `Authorization: Basic ...` header.
pub(crate) fn insert_basic_auth(
    headers: &mut HeaderMap,
    username: &str,
    password: Option<&str>,
) -> Result<()> {
    let raw = format!("{}:{}", username, password.unwrap_or(""));
    let encoded = base64::engine::general_purpose::STANDARD.encode(raw.as_bytes());
    let value = HeaderValue::from_str(&format!("Basic {encoded}"))
        .map_err(|e| InvalidRequest::with_source("invalid basic auth credentials", e))?;
    headers.insert(AUTHORIZATION, value);
    Ok(())
}

/// Add an `Authorization: Bearer ...` header.
pub(crate) fn insert_bearer_auth(headers: &mut HeaderMap, token: &str) -> Result<()> {
    let value = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|e| InvalidRequest::with_source("invalid bearer token", e))?;
    headers.insert(AUTHORIZATION, value);
    Ok(())
}
