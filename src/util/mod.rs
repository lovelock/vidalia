//! Internal URI, query and header helpers shared by both facades.

pub mod headers;
pub mod uri;

pub use uri::QueryPairs;
pub(crate) use headers::{insert_basic_auth, insert_bearer_auth, merge_headers, parse_header};
pub(crate) use uri::{append_query, encode_form, resolve_uri};
