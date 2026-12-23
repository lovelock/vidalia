//! Shared request builder state for the blocking and async facades.

use std::sync::Arc;

use http::header::AUTHORIZATION;
use http::{Extensions, HeaderMap, HeaderValue, Method, Uri};

use crate::client::config::BuilderConfig;
use crate::core::body::Body;
use crate::core::error::{Error, InvalidRequest, Result};
use crate::core::options::{
    HttpVersionPreference, Options, Progress, ProxyConfig, RedirectPolicy, RetryPolicy, Sink,
    TransferStats,
};
use crate::core::request::Request as CoreRequest;
use crate::util::{
    append_query, encode_form, insert_basic_auth, insert_bearer_auth, merge_headers, parse_header,
    resolve_uri, QueryPairs,
};

/// Specification of a request collected by a request builder before it is
/// handed to the middleware stack.
pub(crate) struct RequestSpec {
    pub(crate) method: Method,
    pub(crate) uri: String,
    pub(crate) headers: HeaderMap,
    pub(crate) query: Vec<(String, String)>,
    pub(crate) body: Body,
    pub(crate) extensions: Extensions,
    pub(crate) options: Options,
    pub(crate) buffer_body: bool,
    pub(crate) pending_error: Option<Error>,
}

impl RequestSpec {
    pub(crate) fn new(method: Method, uri: impl Into<String>, config: &BuilderConfig) -> Self {
        Self {
            method,
            uri: uri.into(),
            headers: HeaderMap::new(),
            query: Vec::new(),
            body: Body::Empty,
            extensions: Extensions::new(),
            options: config.default_options.clone(),
            buffer_body: false,
            pending_error: None,
        }
    }

    pub(crate) fn header(mut self, name: impl AsRef<str>, value: impl AsRef<str>) -> Result<Self> {
        let (name, value) = parse_header(name, value)?;
        self.headers.append(name, value);
        Ok(self)
    }

    pub(crate) fn headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    #[allow(dead_code)]
    pub(crate) fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.headers
    }

    pub(crate) fn query<Q: QueryPairs>(mut self, query: Q) -> Self {
        self.query.extend(query.into_query_pairs());
        self
    }

    pub(crate) fn form<Q: QueryPairs>(mut self, form: Q) -> Self {
        let pairs = form.into_query_pairs();
        let encoded = encode_form(&pairs);
        self.headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        self.body = Body::from_bytes(encoded);
        self
    }

    #[cfg(feature = "json")]
    pub(crate) fn json<T: serde::Serialize + ?Sized>(mut self, value: &T) -> Result<Self> {
        let bytes = serde_json::to_vec(value).map_err(|e| {
            InvalidRequest::with_source(format!("failed to serialize JSON body: {e}"), e)
        })?;
        self.headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        self.body = Body::from_bytes(bytes);
        Ok(self)
    }

    pub(crate) fn body(mut self, body: impl Into<Body>) -> Self {
        self.body = body.into();
        self
    }

    pub(crate) fn buffer_body(mut self) -> Self {
        self.buffer_body = true;
        self
    }

    pub(crate) fn extension<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.extensions.insert(value);
        self
    }

    pub(crate) fn bearer_auth(mut self, token: impl AsRef<str>) -> Self {
        if let Err(e) = insert_bearer_auth(&mut self.headers, token.as_ref()) {
            self.pending_error.get_or_insert(e);
        }
        self
    }

    pub(crate) fn basic_auth(mut self, username: impl AsRef<str>, password: Option<&str>) -> Self {
        if let Err(e) = insert_basic_auth(&mut self.headers, username.as_ref(), password) {
            self.pending_error.get_or_insert(e);
        }
        self
    }

    pub(crate) fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.options.timeout = Some(timeout);
        self
    }

    pub(crate) fn connect_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.options.connect_timeout = Some(timeout);
        self
    }

    pub(crate) fn http_version(mut self, version: HttpVersionPreference) -> Self {
        self.options.http_version = version;
        self
    }

    pub(crate) fn proxy(mut self, proxy: ProxyConfig) -> Self {
        self.options.proxy = Some(proxy);
        self
    }

    pub(crate) fn verify_tls(mut self, verify: bool) -> Self {
        self.options.verify_tls = verify;
        self
    }

    pub(crate) fn retry<P: Into<Option<RetryPolicy>>>(mut self, policy: P) -> Self {
        self.options.retry = policy.into();
        self
    }

    pub(crate) fn no_retry(mut self) -> Self {
        self.options.retry = None;
        self
    }

    pub(crate) fn redirect(mut self, policy: RedirectPolicy) -> Self {
        self.options.redirect = policy;
        self
    }

    pub(crate) fn http_errors(mut self, enabled: bool) -> Self {
        self.options.http_errors = enabled;
        self
    }

    pub(crate) fn decompress(mut self, enabled: bool) -> Self {
        self.options.decompress = enabled;
        self
    }

    pub(crate) fn on_stats<F>(mut self, callback: F) -> Self
    where
        F: Fn(TransferStats) + Send + Sync + 'static,
    {
        self.options.on_stats = Some(Arc::new(callback));
        self
    }

    pub(crate) fn progress<F>(mut self, callback: F) -> Self
    where
        F: Fn(Progress) + Send + Sync + 'static,
    {
        self.options.progress = Some(Arc::new(callback));
        self
    }

    pub(crate) fn sink(mut self, sink: Sink) -> Self {
        self.options.sink = Some(sink);
        self
    }

    pub(crate) async fn build(mut self, config: &BuilderConfig) -> Result<(CoreRequest, Options)> {
        if let Some(err) = self.pending_error {
            return Err(err);
        }
        let (mut url, userinfo) = resolve_uri(config.base_uri.as_ref(), &self.uri)?;
        append_query(&mut url, &self.query);
        let uri: Uri = url
            .as_str()
            .parse()
            .map_err(|e| InvalidRequest::with_source("failed to build request URI", e))?;

        let mut headers = if config.default_headers.is_empty() {
            std::mem::take(&mut self.headers)
        } else {
            merge_headers(&config.default_headers, &self.headers)
        };
        if let Some((username, password)) = userinfo {
            if !headers.contains_key(AUTHORIZATION) {
                insert_basic_auth(&mut headers, &username, Some(&password))?;
            }
        }
        crate::core::options::maybe_add_accept_encoding(&mut headers, self.options.decompress);

        let mut body = self.body;
        if self.buffer_body {
            if let Body::Stream(_) = body {
                let mut bytes = Vec::new();
                let mut stream = body.into_stream();
                use futures_util::StreamExt;
                while let Some(chunk) = stream.next().await {
                    bytes.extend_from_slice(&chunk?);
                }
                body = Body::from_bytes(bytes);
            }
        }

        let version = self.options.http_version.request_version();
        let request =
            CoreRequest::from_parts(self.method, uri, headers, body, self.extensions, version);
        Ok((request, self.options))
    }
}
