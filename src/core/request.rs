//! Request type used inside the middleware pipeline.

use std::fmt;

use bytes::Bytes;
use http::{Extensions, HeaderMap, HeaderName, HeaderValue, Method, Uri, Version};

use crate::core::body::Body;
use crate::core::error::{InvalidRequest, Result};

/// An owned HTTP request travelling through the middleware onion.
pub struct Request {
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
    extensions: Extensions,
    version: Version,
    // Internal flag indicating that the outermost `HttpErrors` middleware is
    // active for this request and needs the final request method/URI if the
    // response becomes an HTTP status error. This avoids allocating a shared
    // request-scoped slot on every successful request.
    pub(crate) http_errors_enabled: bool,
}

impl Request {
    /// Create a request with the given method and URI.
    pub fn new(method: Method, uri: Uri) -> Self {
        Self {
            method,
            uri,
            headers: HeaderMap::new(),
            body: Body::Empty,
            extensions: Extensions::new(),
            version: Version::HTTP_11,
            http_errors_enabled: false,
        }
    }

    /// Construct a request from all parts.
    pub fn from_parts(
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Body,
        extensions: Extensions,
        version: Version,
    ) -> Self {
        Self {
            method,
            uri,
            headers,
            body,
            extensions,
            version,
            http_errors_enabled: false,
        }
    }

    /// Record that the outermost `HttpErrors` middleware is tracking the
    /// final request method/URI for this request.
    #[cfg_attr(not(feature = "redirect"), allow(dead_code))]
    pub(crate) fn set_http_errors_enabled(&mut self, enabled: bool) {
        self.http_errors_enabled = enabled;
    }

    /// Whether `HttpErrors` is active for this request.
    #[cfg_attr(not(feature = "redirect"), allow(dead_code))]
    pub(crate) fn http_errors_enabled(&self) -> bool {
        self.http_errors_enabled
    }

    /// Consume the request into its parts.
    pub fn into_parts(self) -> (Method, Uri, HeaderMap, Body, Extensions, Version) {
        (
            self.method,
            self.uri,
            self.headers,
            self.body,
            self.extensions,
            self.version,
        )
    }

    /// Request method.
    pub fn method(&self) -> &Method {
        &self.method
    }

    /// Request method (mutable).
    pub fn method_mut(&mut self) -> &mut Method {
        &mut self.method
    }

    /// Request URI.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// Request URI (mutable).
    pub fn uri_mut(&mut self) -> &mut Uri {
        &mut self.uri
    }

    /// Request headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// Request headers (mutable).
    pub fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.headers
    }

    /// Request body.
    pub fn body(&self) -> &Body {
        &self.body
    }

    /// Request body (mutable).
    pub fn body_mut(&mut self) -> &mut Body {
        &mut self.body
    }

    /// Consume the request and return its body.
    pub fn into_body(self) -> Body {
        self.body
    }

    /// Request extensions.
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Request extensions (mutable).
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// HTTP version.
    pub fn version(&self) -> Version {
        self.version
    }

    /// Set the HTTP version.
    pub fn set_version(&mut self, version: Version) {
        self.version = version;
    }

    /// Set a header, returning an error for an invalid name/value.
    pub fn set_header(
        &mut self,
        name: impl AsRef<str>,
        value: impl AsRef<str>,
    ) -> Result<&mut Self> {
        let name = HeaderName::from_bytes(name.as_ref().as_bytes()).map_err(|e| {
            InvalidRequest::with_source(format!("invalid header name {:?}", name.as_ref()), e)
        })?;
        let value = HeaderValue::from_str(value.as_ref()).map_err(|e| {
            InvalidRequest::with_source(format!("invalid header value for {:?}", name), e)
        })?;
        self.headers.insert(name, value);
        Ok(self)
    }

    /// Clone the request if its body is replayable (`Empty` or `Bytes`).
    pub fn try_clone(&self) -> Option<Request> {
        Some(Request {
            method: self.method.clone(),
            uri: self.uri.clone(),
            headers: self.headers.clone(),
            body: self.body.try_clone()?,
            extensions: self.extensions.clone(),
            version: self.version,
            http_errors_enabled: self.http_errors_enabled,
        })
    }

    /// Buffer a streaming body into `Bytes`, making the request replayable.
    pub async fn buffer_body(&mut self) -> Result<Bytes> {
        match std::mem::replace(&mut self.body, Body::Empty) {
            Body::Empty => Ok(Bytes::new()),
            Body::Bytes(bytes) => {
                self.body = Body::Bytes(bytes.clone());
                Ok(bytes)
            }
            body @ Body::Stream(_) => {
                let bytes = body.collect().await?;
                self.body = Body::Bytes(bytes.clone());
                Ok(bytes)
            }
        }
    }
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .field("uri", &self.uri)
            .field("headers", &self.headers)
            .field("body", &self.body)
            .field("version", &self.version)
            .finish()
    }
}
