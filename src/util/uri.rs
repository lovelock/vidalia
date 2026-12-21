//! URI resolution and query encoding.

use url::Url;

use crate::core::error::{InvalidRequest, Result};

fn percent_decode(input: &str) -> Result<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(InvalidRequest::new(
                    "invalid percent-encoding in URL userinfo",
                )
                .into());
            }
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            match (hi, lo) {
                (Some(hi), Some(lo)) => {
                    out.push(((hi << 4) | lo) as u8);
                    i += 3;
                }
                _ => {
                    return Err(InvalidRequest::new(
                        "invalid percent-encoding in URL userinfo",
                    )
                    .into());
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| {
        InvalidRequest::new("URL userinfo is not valid UTF-8 after percent-decoding").into()
    })
}

fn extract_userinfo(url: &mut Url) -> Result<Option<(String, String)>> {
    let raw_user = url.username();
    let raw_password = url.password();
    if raw_user.is_empty() && raw_password.is_none() {
        return Ok(None);
    }
    if raw_user.is_empty() {
        return Err(InvalidRequest::new("URL userinfo is missing a username").into());
    }
    let username = percent_decode(raw_user)?;
    let password = percent_decode(raw_password.unwrap_or(""))?;
    if username.contains(':')
        || username.chars().any(|c| c.is_control())
        || password.chars().any(|c| c.is_control())
    {
        return Err(InvalidRequest::new(
            "URL userinfo contains invalid characters (colon in username or control characters)",
        )
        .into());
    }
    url.set_username("")
        .map_err(|_| InvalidRequest::new("failed to strip URL username"))?;
    url.set_password(None)
        .map_err(|_| InvalidRequest::new("failed to strip URL password"))?;
    Ok(Some((username, password)))
}

/// Resolve a request target against an optional base URI.
///
/// URL userinfo is removed from the returned URL and returned separately so
/// the caller can turn it into an `Authorization` header; it must never leak
/// into the request-target or `Host` header (including forward-proxy
/// absolute-form requests).
pub(crate) fn resolve_uri(
    base: Option<&Url>,
    raw: &str,
) -> Result<(Url, Option<(String, String)>)> {
    let absolute = Url::parse(raw);
    let mut url = match (base, absolute) {
        (_, Ok(url)) => url,
        (Some(base), Err(_)) => base.join(raw).map_err(|e| {
            InvalidRequest::with_source(format!("invalid request URI {raw:?}"), e)
        })?,
        (None, Err(e)) => {
            // An absolute-path reference without a base cannot be resolved.
            return Err(InvalidRequest::with_source(
                format!("relative request URI {raw:?} requires a base URI"),
                e,
            )
            .into());
        }
    };
    if !matches!(url.scheme(), "http" | "https") {
        return Err(InvalidRequest::new(format!(
            "unsupported URI scheme {:?}",
            url.scheme()
        ))
        .into());
    }
    if url.host_str().is_none() {
        return Err(InvalidRequest::new("request URI is missing a host").into());
    }
    url.set_fragment(None);
    let userinfo = extract_userinfo(&mut url)?;
    Ok((url, userinfo))
}

/// Parse and validate a base URI for a client builder.
#[allow(dead_code)]
pub(crate) fn parse_base_uri(raw: &str) -> Result<Url> {
    let mut url = Url::parse(raw).map_err(|e| {
        crate::core::error::BuilderError::with_source(format!("invalid base URI {raw:?}"), e)
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(crate::core::error::BuilderError::new(format!(
            "unsupported base URI scheme {:?}",
            url.scheme()
        ))
        .into());
    }
    if url.host_str().is_none() {
        return Err(crate::core::error::BuilderError::new(
            "base URI is missing a host",
        )
        .into());
    }
    url.set_fragment(None);
    if !url.username().is_empty() || url.password().is_some() {
        return Err(crate::core::error::BuilderError::new(
            "base URI must not contain userinfo; pass credentials via request URL or auth builder",
        )
        .into());
    }
    Ok(url)
}

/// A collection of key/value pairs accepted by `.query(..)` and `.form(..)`.
///
/// Implemented for slices/arrays/vectors of `(key, value)` tuples and
/// `HashMap`/`BTreeMap`. Keys use `AsRef<str>` and values use `ToString`.
pub trait QueryPairs {
    /// Convert the collection into owned key/value pairs.
    fn into_query_pairs(self) -> Vec<(String, String)>;
}

impl<K, V, const N: usize> QueryPairs for [(K, V); N]
where
    K: AsRef<str>,
    V: ToString,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

impl<K, V> QueryPairs for &[(K, V)]
where
    K: AsRef<str>,
    V: ToString,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

impl<K, V, const N: usize> QueryPairs for &[(K, V); N]
where
    K: AsRef<str>,
    V: ToString,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

impl<K, V> QueryPairs for Vec<(K, V)>
where
    K: AsRef<str>,
    V: ToString,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

impl<K, V> QueryPairs for &Vec<(K, V)>
where
    K: AsRef<str>,
    V: ToString,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

impl<K, V, S> QueryPairs for std::collections::HashMap<K, V, S>
where
    K: AsRef<str> + std::hash::Hash + Eq,
    V: ToString,
    S: std::hash::BuildHasher,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

impl<K, V> QueryPairs for std::collections::BTreeMap<K, V>
where
    K: AsRef<str> + Ord,
    V: ToString,
{
    fn into_query_pairs(self) -> Vec<(String, String)> {
        self.into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.to_string()))
            .collect()
    }
}

/// Apply already-collected query pairs to a URL, preserving existing query.
pub(crate) fn append_query(url: &mut Url, pairs: &[(String, String)]) {
    if pairs.is_empty() {
        return;
    }
    let mut serializer = url.query_pairs_mut();
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
}

/// Percent-encode pairs as `application/x-www-form-urlencoded`.
pub(crate) fn encode_form(pairs: &[(String, String)]) -> String {
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}
