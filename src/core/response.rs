//! Response type used inside the middleware pipeline and async facade.

use std::fmt;

use bytes::Bytes;
use http::{Extensions, HeaderMap, HeaderName, HeaderValue, StatusCode, Version};

use crate::core::body::Body;
use crate::core::error::{DecodeError, InvalidRequest, Result};

/// An owned HTTP response travelling back through the middleware onion.
pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    body: Body,
    extensions: Extensions,
    version: Version,
}

impl Response {
    /// Create a response with the given status and body.
    pub fn new(status: StatusCode, body: impl Into<Body>) -> Self {
        Self {
            status,
            headers: HeaderMap::new(),
            body: body.into(),
            extensions: Extensions::new(),
            version: Version::HTTP_11,
        }
    }

    /// Create an empty response with the given status.
    pub fn empty(status: StatusCode) -> Self {
        Self::new(status, Body::Empty)
    }

    /// Construct a response from all parts.
    pub fn from_parts(
        status: StatusCode,
        headers: HeaderMap,
        body: Body,
        extensions: Extensions,
        version: Version,
    ) -> Self {
        Self {
            status,
            headers,
            body,
            extensions,
            version,
        }
    }

    /// Consume the response into its parts.
    pub fn into_parts(self) -> (StatusCode, HeaderMap, Body, Extensions, Version) {
        (
            self.status,
            self.headers,
            self.body,
            self.extensions,
            self.version,
        )
    }

    /// Response status.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// Response status (mutable).
    pub fn status_mut(&mut self) -> &mut StatusCode {
        &mut self.status
    }

    /// Response headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// Response headers (mutable).
    pub fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.headers
    }

    /// Response body.
    pub fn body(&self) -> &Body {
        &self.body
    }

    /// Response body (mutable).
    pub fn body_mut(&mut self) -> &mut Body {
        &mut self.body
    }

    /// Consume the response and return its body.
    pub fn into_body(self) -> Body {
        self.body
    }

    /// Response extensions.
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Response extensions (mutable).
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// HTTP version of the response.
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

    /// Consume the response and collect its body bytes.
    pub async fn bytes(self) -> Result<Bytes> {
        self.body.collect().await
    }

    /// Consume the response and decode its body as UTF-8 text.
    pub async fn text(self) -> Result<String> {
        let bytes = self.bytes().await?;
        String::from_utf8(bytes.to_vec()).map_err(|e| {
            DecodeError::with_source("response body is not valid UTF-8", e).into()
        })
    }

    /// Consume the response and deserialize its JSON body.
    #[cfg(feature = "json")]
    pub async fn json<T>(self) -> Result<T>
    where
        T: serde::de::DeserializeOwned,
    {
        let bytes = self.bytes().await?;
        serde_json::from_slice(&bytes)
            .map_err(|e| DecodeError::with_source("failed to decode JSON response body", e).into())
    }

    /// If the body is a stream, read it completely and replace it with
    /// replayable `Bytes`, returning a clone.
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

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .field("body", &self.body)
            .field("version", &self.version)
            .finish()
    }
}
