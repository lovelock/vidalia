//! URI resolution and query encoding.

use url::Url;

use crate::core::error::{InvalidRequest, Result};

/// Resolve a request target against an optional base URI.
pub(crate) fn resolve_uri(base: Option<&Url>, raw: &str) -> Result<Url> {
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
    Ok(url)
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
