//! Redirect following middleware.

use async_trait::async_trait;
use http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, LOCATION, TRANSFER_ENCODING};
use http::{HeaderMap, HeaderName, Method, StatusCode, Uri};
use url::Url;

use crate::core::error::{RedirectErrorReason, Result, TooManyRedirects};
use crate::core::options::Options;
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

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

fn resolve_location(current: &Uri, location: &str, max_hops: usize) -> Result<Url> {
    let base = Url::parse(&current.to_string()).map_err(|_| {
        invalid_location(max_hops, Some(location.to_string()))
    })?;
    let mut next = base.join(location).map_err(|_| {
        invalid_location(max_hops, Some(location.to_string()))
    })?;
    if !matches!(next.scheme(), "http" | "https") || next.host_str().is_none() {
        return Err(invalid_location(max_hops, Some(location.to_string())));
    }
    next.set_fragment(None);
    Ok(next)
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme().eq_ignore_ascii_case(b.scheme())
        && a.host_str().map(|h| h.eq_ignore_ascii_case(b.host_str().unwrap_or("")))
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
}

fn strip_body_headers(headers: &mut HeaderMap) {
    headers.remove(CONTENT_LENGTH);
    headers.remove(CONTENT_TYPE);
    headers.remove(TRANSFER_ENCODING);
}

#[async_trait]
impl Middleware for Redirect {
    async fn handle(&self, req: Request, opts: Options, next: Next) -> Result<Response> {
        if !opts.redirect.is_following() {
            return next.run(req, opts).await;
        }

        let max_hops = opts.redirect.max_hops_limit();
        let mut current = req;
        let mut hops: Vec<RedirectHop> = Vec::new();

        loop {
            let (method, uri, headers, body, extensions, version) = current.into_parts();
            let replay_body = body.try_clone();
            let current_url = Url::parse(&uri.to_string());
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
                if !hops.is_empty() {
                    resp.extensions_mut()
                        .insert(RedirectHistory::new(hops, Some(uri)));
                }
                return Ok(resp);
            };

            if hops.len() >= max_hops {
                return Err(TooManyRedirects::new(max_hops).into());
            }

            let next_url = resolve_location(&uri, &location, max_hops)?;
            let current_url = current_url.map_err(|_| {
                invalid_location(max_hops, Some(location.clone()))
            })?;

            if opts.redirect.follow_https_only_enabled()
                && current_url.scheme() == "https"
                && next_url.scheme() == "http"
            {
                return Err(TooManyRedirects::with_reason(
                    max_hops,
                    RedirectErrorReason::HttpsDowngrade,
                    Some(location),
                )
                .into());
            }

            let status = resp.status();
            // Drain the redirect response before opening the next attempt so
            // its connection can be reused.
            let _ = resp.into_body().collect().await;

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

            current = Request::from_parts(
                next_method,
                next_uri,
                next_headers,
                next_body,
                extensions,
                version,
            );
        }
    }
}
