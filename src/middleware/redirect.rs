//! Redirect following middleware.

use async_trait::async_trait;
use std::time::Duration;

use futures_util::StreamExt;
use http::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HOST, LOCATION, TRANSFER_ENCODING,
};
use http::{HeaderMap, HeaderName, Method, StatusCode, Uri};
use url::Url;

use crate::core::error::{RedirectErrorReason, Result, TooManyRedirects};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};
use crate::middleware::http_errors::FinalRequestInfo;
use crate::util::headers::insert_basic_auth;
use crate::util::uri::extract_userinfo;

/// One followed redirect hop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedirectHop {
    status: StatusCode,
    location: String,
    url: Uri,
    method: Method,
}

impl RedirectHop {
    /// The redirect response status.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The raw `Location` header value.
    pub fn location(&self) -> &str {
        &self.location
    }

    /// The resolved URL that was requested next.
    pub fn url(&self) -> &Uri {
        &self.url
    }

    /// The method used for the next request.
    pub fn method(&self) -> &Method {
        &self.method
    }
}

/// Redirect chain metadata attached to a final response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RedirectHistory {
    hops: Vec<RedirectHop>,
    final_url: Option<Uri>,
}

impl RedirectHistory {
    /// Create a redirect history.
    pub fn new(hops: Vec<RedirectHop>, final_url: Option<Uri>) -> Self {
        Self { hops, final_url }
    }

    /// Followed redirect hops.
    pub fn hops(&self) -> &[RedirectHop] {
        &self.hops
    }

    /// The URL of the final request.
    pub fn final_url(&self) -> Option<&Uri> {
        self.final_url.as_ref()
    }

    /// Number of followed hops.
    pub fn len(&self) -> usize {
        self.hops.len()
    }

    /// Whether no redirect was followed.
    pub fn is_empty(&self) -> bool {
        self.hops.is_empty()
    }

    /// Iterate over followed hops.
    pub fn iter(&self) -> std::slice::Iter<'_, RedirectHop> {
        self.hops.iter()
    }
}

/// Middleware implementing [`crate::core::options::RedirectPolicy`].
#[derive(Clone, Copy, Debug, Default)]
pub struct Redirect;

impl Redirect {
    /// Create the middleware.
    pub fn new() -> Self {
        Self
    }
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn invalid_location(max_hops: usize, location: Option<String>) -> crate::core::error::Error {
    TooManyRedirects::with_reason(max_hops, RedirectErrorReason::InvalidLocation, location).into()
}

fn resolve_location(
    base: &Url,
    location: &str,
    max_hops: usize,
) -> Result<(Url, Option<(String, String)>)> {
    let mut next = base
        .join(location)
        .map_err(|_| invalid_location(max_hops, Some(location.to_string())))?;
    if !matches!(next.scheme(), "http" | "https") || next.host_str().is_none() {
        return Err(invalid_location(max_hops, Some(location.to_string())));
    }
    next.set_fragment(None);
    // Userinfo in Location must never leak into the next request-target or
    // Host header. Strip it and hand it to the request headers as Basic auth
    // (same policy as credentials in the initial request URL).
    let userinfo = extract_userinfo(&mut next)
        .map_err(|_| invalid_location(max_hops, Some(location.to_string())))?;
    Ok((next, userinfo))
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme().eq_ignore_ascii_case(b.scheme())
        && a.host_str()
            .map(|h| h.eq_ignore_ascii_case(b.host_str().unwrap_or("")))
            == Some(true)
        && a.port_or_known_default() == b.port_or_known_default()
}

fn url_to_uri(url: &Url, max_hops: usize, location: &str) -> Result<Uri> {
    url.as_str()
        .parse::<Uri>()
        .map_err(|_| invalid_location(max_hops, Some(location.to_string())))
}

fn strip_host_headers(headers: &mut HeaderMap) {
    headers.remove(AUTHORIZATION);
    headers.remove(COOKIE);
    headers.remove(HeaderName::from_static("proxy-authorization"));
    // `Host` is generated from the new URI by the transport.
    headers.remove(HOST);
}

fn strip_body_headers(headers: &mut HeaderMap) {
    headers.remove(CONTENT_LENGTH);
    headers.remove(CONTENT_TYPE);
    headers.remove(TRANSFER_ENCODING);
}

/// Upper bound of bytes read (and then discarded) from a redirect response
/// body before opening the next hop. Deleting the body after this point drops
/// the underlying stream/connection instead of buffering without bound.
const MAX_REDIRECT_DRAIN_BYTES: usize = 64 * 1024;
/// Redirect responses are discarded with a short bounded wait so a stalled
/// redirect body cannot hang the redirect chain.
const REDIRECT_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);

async fn drain_redirect_body(body: crate::core::body::Body) {
    let drain = async move {
        let mut stream = body.into_stream();
        let mut read = 0usize;
        while let Some(item) = stream.next().await {
            match item {
                Ok(chunk) => {
                    read = read.saturating_add(chunk.len());
                    if read >= MAX_REDIRECT_DRAIN_BYTES {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    };
    let _ = tokio::time::timeout(REDIRECT_DRAIN_TIMEOUT, drain).await;
}

#[async_trait]
impl Middleware for Redirect {
    fn is_noop(&self, opts: &Options) -> bool {
        !opts.redirect.is_following()
    }

    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        if !opts.redirect.is_following() {
            return next.run(req, opts).await;
        }

        let follow_https_only = opts.redirect.follow_https_only_enabled();
        let max_hops = opts.redirect.max_hops_limit();
        let http_errors_enabled = req.http_errors_enabled();
        let mut current = req;
        let mut hops: Vec<RedirectHop> = Vec::new();

        loop {
            let (method, uri, headers, body, extensions, version) = current.into_parts();
            let replay_body = body.try_clone();
            let sent = Request::from_parts(
                method.clone(),
                uri.clone(),
                headers.clone(),
                body,
                extensions.clone(),
                version,
            );
            let resp = next.run(sent, opts.clone()).await?;

            let location = if is_redirect(resp.status()) {
                match resp.headers().get(LOCATION).and_then(|v| v.to_str().ok()) {
                    Some(value) if !value.trim().is_empty() => Some(value.trim().to_string()),
                    _ => None,
                }
            } else {
                None
            };

            let Some(location) = location else {
                let mut resp = resp;
                let status = resp.status();
                if http_errors_enabled && (status.is_client_error() || status.is_server_error()) {
                    resp.extensions_mut().insert(FinalRequestInfo {
                        method: method.clone(),
                        uri: uri.clone(),
                    });
                }
                if !hops.is_empty() {
                    resp.extensions_mut()
                        .insert(RedirectHistory::new(hops, Some(uri)));
                }
                return Ok(resp);
            };

            if hops.len() >= max_hops {
                return Err(TooManyRedirects::new(max_hops).into());
            }

            let current_url = Url::parse(&uri.to_string())
                .map_err(|_| invalid_location(max_hops, Some(location.clone())))?;
            let (next_url, next_userinfo) = resolve_location(&current_url, &location, max_hops)?;

            if follow_https_only && current_url.scheme() == "https" && next_url.scheme() == "http" {
                return Err(TooManyRedirects::with_reason(
                    max_hops,
                    RedirectErrorReason::HttpsDowngrade,
                    Some(location),
                )
                .into());
            }

            let status = resp.status();
            // Bounded drain: read at most 64 KiB (or until a short timeout) so
            // a huge or stalled redirect body cannot buffer indefinitely or
            // block the next hop. Dropping the stream closes the connection
            // when the body is larger than the bound.
            drain_redirect_body(resp.into_body()).await;

            let (next_method, drop_body) = match status {
                StatusCode::SEE_OTHER => {
                    let next_method = if method == Method::HEAD {
                        Method::HEAD
                    } else {
                        Method::GET
                    };
                    (next_method, true)
                }
                StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND if method == Method::POST => {
                    (Method::GET, true)
                }
                _ => (method.clone(), false),
            };

            let mut next_headers = headers;
            if !same_origin(&current_url, &next_url) {
                strip_host_headers(&mut next_headers);
            }
            if let Some((username, password)) = next_userinfo {
                if !next_headers.contains_key(AUTHORIZATION) {
                    insert_basic_auth(&mut next_headers, &username, Some(&password))?;
                }
            }

            let next_body = if drop_body {
                strip_body_headers(&mut next_headers);
                crate::core::body::Body::Empty
            } else {
                replay_body.ok_or_else(|| {
                    TooManyRedirects::with_reason(
                        max_hops,
                        RedirectErrorReason::BodyNotReplayable,
                        Some(location.clone()),
                    )
                })?
            };

            let next_uri = url_to_uri(&next_url, max_hops, &location)?;
            hops.push(RedirectHop {
                status,
                location,
                url: next_uri.clone(),
                method: next_method.clone(),
            });

            let mut next_request = Request::from_parts(
                next_method,
                next_uri,
                next_headers,
                next_body,
                extensions,
                version,
            );
            next_request.set_http_errors_enabled(http_errors_enabled);
            current = next_request;
        }
    }
}
