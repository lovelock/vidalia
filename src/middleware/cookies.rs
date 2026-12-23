//! Cookie middleware with a pluggable cookie store.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use http::header::{COOKIE, SET_COOKIE};
use http::{HeaderValue, Request};
use url::Url;

use crate::core::error::Result;
use crate::core::options::Options;
use crate::core::request::Request as CoreRequest;
use crate::core::response::Response;
use crate::core::stack::{Middleware, Next};

/// Pluggable storage for cookies.
///
/// `cookies_for_url` returns `name=value` pairs to send for the URL.
/// `store_cookies` receives raw `Set-Cookie` header values from a response at
/// that URL.
pub trait CookieStore: Send + Sync + 'static {
    /// Return the `name=value` cookie pairs applicable to `url`.
    fn cookies_for_url(&self, url: &Url) -> Vec<String>;

    /// Store response `Set-Cookie` header values for `url`.
    fn store_cookies(&self, url: &Url, set_cookie_headers: &[String]);
}

#[derive(Clone, Debug)]
struct StoredCookie {
    name: String,
    value: String,
    domain: String,
    host_only: bool,
    path: String,
    secure: bool,
    expires_at: Option<SystemTime>,
    // Metadata preserved for future public cookie inspection APIs.
    #[allow(dead_code)]
    http_only: bool,
    #[allow(dead_code)]
    same_site: Option<String>,
}

impl StoredCookie {
    fn is_expired(&self, now: SystemTime) -> bool {
        self.expires_at.map(|at| at <= now).unwrap_or(false)
    }

    fn matches_url(&self, host: &str, path: &str, is_https: bool) -> bool {
        if self.secure && !is_https {
            return false;
        }
        if self.host_only {
            if !host.eq_ignore_ascii_case(&self.domain) {
                return false;
            }
        } else if !domain_matches(host, &self.domain) {
            return false;
        }
        path_matches(path, &self.path)
    }
}

fn domain_matches(host: &str, domain: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    let domain = domain
        .trim_start_matches('.')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if domain.is_empty() {
        return false;
    }
    host == domain
        || (host.ends_with(&domain)
            && host.len() > domain.len()
            && host.as_bytes()[host.len() - domain.len() - 1] == b'.')
}

fn path_matches(request_path: &str, cookie_path: &str) -> bool {
    if request_path == cookie_path {
        return true;
    }
    if !request_path.starts_with(cookie_path) {
        return false;
    }
    cookie_path.ends_with('/') || request_path.as_bytes().get(cookie_path.len()) == Some(&b'/')
}

fn default_path(url: &Url) -> String {
    let path = url.path();
    if path.is_empty() || !path.starts_with('/') {
        return "/".to_string();
    }
    match path.rfind('/') {
        None | Some(0) => "/".to_string(),
        Some(idx) => path[..idx].to_string(),
    }
}

/// In-memory cookie store implementing basic domain, path, secure and expiry
/// rules.
#[derive(Clone, Debug, Default)]
pub struct MemoryCookieStore {
    cookies: Arc<Mutex<Vec<StoredCookie>>>,
}

/// Alias for the default in-memory cookie store.
pub type CookieJar = MemoryCookieStore;

impl MemoryCookieStore {
    /// Create an empty in-memory cookie store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Remove all stored cookies.
    pub fn clear(&self) {
        self.cookies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Number of stored cookies, including not-yet-purged expired entries.
    pub fn len(&self) -> usize {
        self.cookies.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return a snapshot of stored `name=value` pairs.
    pub fn cookies(&self) -> Vec<(String, String)> {
        self.cookies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|c| (c.name.clone(), c.value.clone()))
            .collect()
    }

    fn purge_expired(entries: &mut Vec<StoredCookie>, now: SystemTime) {
        entries.retain(|c| !c.is_expired(now));
    }

    fn remove_matching(
        entries: &mut Vec<StoredCookie>,
        name: &str,
        domain: &str,
        host_only: bool,
        path: &str,
    ) {
        entries.retain(|c| {
            !(c.name == name
                && c.domain.eq_ignore_ascii_case(domain)
                && c.host_only == host_only
                && c.path == path)
        });
    }

    fn store_one(&self, url: &Url, header: &str) {
        let Some(host) = url.host_str().map(|h| h.to_ascii_lowercase()) else {
            return;
        };
        let parsed = match ::cookie::Cookie::parse(header.trim()) {
            Ok(cookie) => cookie.into_owned(),
            Err(_) => return,
        };
        let name = parsed.name().to_string();
        if name.is_empty() {
            return;
        }
        let value = parsed.value().to_string();

        let attr_domain = parsed.domain().map(|d| {
            d.trim_start_matches('.')
                .trim_end_matches('.')
                .to_ascii_lowercase()
        });
        let host_only = attr_domain.is_none();
        let domain = match attr_domain {
            Some(ref d) => {
                // Reject single-label domains (top-level-domain style
                // values such as `Domain=com`) and domain attributes on IP
                // address literals. A full public-suffix list is out of scope.
                if d.is_empty()
                    || !d.contains('.')
                    || !domain_matches(&host, d)
                    || host.parse::<IpAddr>().is_ok()
                {
                    return;
                }
                d.clone()
            }
            None => host.clone(),
        };

        let path = match parsed.path() {
            Some(p) if p.starts_with('/') => p.to_string(),
            _ => default_path(url),
        };
        let secure = parsed.secure().unwrap_or(false);
        let is_https = url.scheme().eq_ignore_ascii_case("https");
        // A `Secure` cookie received over plain HTTP must be ignored entirely:
        // it may neither be stored nor overwrite/delete an existing cookie.
        if secure && !is_https {
            return;
        }
        if parsed.name().starts_with("__Host-") && !is_https {
            return;
        }
        if parsed.name().starts_with("__Secure-") && (!secure || !is_https) {
            return;
        }
        if parsed.name().starts_with("__Host-")
            && (!secure || !is_https || !host_only || path != "/")
        {
            return;
        }

        let now = SystemTime::now();
        let max_age = parsed.max_age();
        let mut expired = false;
        let expires_at = if let Some(max_age) = max_age {
            let secs = max_age.whole_seconds();
            if secs <= 0 {
                expired = true;
                None
            } else {
                Some(now + Duration::from_secs(secs as u64))
            }
        } else if let Some(dt) = parsed.expires_datetime() {
            let secs = dt.unix_timestamp();
            let at = if secs >= 0 {
                UNIX_EPOCH + Duration::from_secs(secs as u64)
            } else {
                UNIX_EPOCH - Duration::from_secs(secs.unsigned_abs())
            };
            if at <= now {
                expired = true;
                None
            } else {
                Some(at)
            }
        } else {
            None
        };

        let mut entries = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        Self::purge_expired(&mut entries, now);
        Self::remove_matching(&mut entries, &name, &domain, host_only, &path);
        if expired {
            return;
        }
        entries.push(StoredCookie {
            name,
            value,
            domain,
            host_only,
            path,
            secure,
            expires_at,
            http_only: parsed.http_only().unwrap_or(false),
            same_site: parsed.same_site().map(|s| format!("{s:?}")),
        });
    }
}

impl CookieStore for MemoryCookieStore {
    fn cookies_for_url(&self, url: &Url) -> Vec<String> {
        let Some(host) = url.host_str() else {
            return Vec::new();
        };
        let host = host.to_ascii_lowercase();
        let path = if url.path().is_empty() {
            "/"
        } else {
            url.path()
        };
        let is_https = url.scheme().eq_ignore_ascii_case("https");
        let now = SystemTime::now();

        let mut entries = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        Self::purge_expired(&mut entries, now);
        let mut matched: Vec<&StoredCookie> = entries
            .iter()
            .filter(|c| c.matches_url(&host, path, is_https))
            .collect();
        matched.sort_by_key(|c| std::cmp::Reverse(c.path.len()));
        matched
            .into_iter()
            .map(|c| format!("{}={}", c.name, c.value))
            .collect()
    }

    fn store_cookies(&self, url: &Url, set_cookie_headers: &[String]) {
        for header in set_cookie_headers {
            self.store_one(url, header);
        }
    }
}

/// Middleware that attaches stored cookies and records `Set-Cookie` headers.
#[derive(Clone, Copy, Debug, Default)]
pub struct Cookies;

impl Cookies {
    /// Create the middleware.
    pub fn new() -> Self {
        Self
    }
}

fn header_names(value: &str) -> Vec<&str> {
    value
        .split(';')
        .filter_map(|part| part.trim().split_once('='))
        .map(|(name, _)| name.trim())
        .collect()
}

#[async_trait]
impl Middleware for Cookies {
    fn is_noop(&self, opts: &Options) -> bool {
        opts.cookie_store.is_none()
    }

    async fn handle(&self, req: CoreRequest, opts: Options, next: Next) -> Result<Response> {
        let Some(store) = opts.cookie_store.clone() else {
            return next.run(req, opts).await;
        };
        let url = match Url::parse(&req.uri().to_string()) {
            Ok(url) => url,
            Err(_) => return next.run(req, opts).await,
        };

        let mut req = req;
        let stored = store.cookies_for_url(&url);
        if !stored.is_empty() {
            let existing_values: Vec<String> = req
                .headers()
                .get_all(COOKIE)
                .iter()
                .filter_map(|v| v.to_str().ok().map(ToString::to_string))
                .collect();
            if existing_values.is_empty() {
                if let Ok(value) = HeaderValue::from_str(&stored.join("; ")) {
                    req.headers_mut().insert(COOKIE, value);
                }
            } else {
                let existing = existing_values.join("; ");
                let existing_names: Vec<&str> = existing_values
                    .iter()
                    .flat_map(|v| header_names(v))
                    .collect();
                let extras: Vec<String> = stored
                    .into_iter()
                    .filter(|pair| {
                        let name = pair.split_once('=').map(|(n, _)| n).unwrap_or("");
                        !existing_names.contains(&name)
                    })
                    .collect();
                if !extras.is_empty() {
                    if let Ok(value) =
                        HeaderValue::from_str(&format!("{}; {}", existing, extras.join("; ")))
                    {
                        req.headers_mut().insert(COOKIE, value);
                    }
                }
            }
        }

        let resp = next.run(req, opts).await?;
        let set_cookies: Vec<String> = resp
            .headers()
            .get_all(SET_COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok().map(ToString::to_string))
            .collect();
        if !set_cookies.is_empty() {
            store.store_cookies(&url, &set_cookies);
        }
        Ok(resp)
    }
}

// Keep `http::Request` import meaningful when this module is compiled with
// feature combinations that don't otherwise reference it.
#[allow(dead_code)]
fn _request_type_hint(_: Option<Request<()>>) {}

#[allow(dead_code)]
type _Unused = BTreeMap<(), ()>;
