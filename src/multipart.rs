//! Small synchronous `multipart/form-data` builder (feature `multipart`).

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{BufMut, Bytes, BytesMut};

static NEXT_BOUNDARY: AtomicU64 = AtomicU64::new(1);

/// One part of a multipart body.
#[derive(Clone, Debug)]
pub struct Part {
    name: String,
    filename: Option<String>,
    content_type: Option<String>,
    body: Bytes,
}

impl Part {
    /// Create a plain form field part.
    pub fn new(name: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        Self {
            name: name.into(),
            filename: None,
            content_type: None,
            body: Bytes::copy_from_slice(value.as_ref()),
        }
    }

    /// Create a file part.
    pub fn file(
        name: impl Into<String>,
        filename: impl Into<String>,
        content_type: impl Into<String>,
        content: impl AsRef<[u8]>,
    ) -> Self {
        Self {
            name: name.into(),
            filename: Some(filename.into()),
            content_type: Some(content_type.into()),
            body: Bytes::copy_from_slice(content.as_ref()),
        }
    }

    /// The form field name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The filename, if this is a file part.
    pub fn filename(&self) -> Option<&str> {
        self.filename.as_deref()
    }

    /// The explicit content type, if any.
    pub fn content_type(&self) -> Option<&str> {
        self.content_type.as_deref()
    }

    /// The part payload.
    pub fn body(&self) -> &Bytes {
        &self.body
    }
}

/// Multipart form body builder.
#[derive(Clone, Debug)]
pub struct Multipart {
    parts: Vec<Part>,
    boundary: String,
}

impl Multipart {
    /// Create an empty multipart form with a generated boundary.
    pub fn new() -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let n = NEXT_BOUNDARY.fetch_add(1, Ordering::Relaxed);
        let boundary = format!("vidalia-boundary-{now:x}-{n:x}");
        Self {
            parts: Vec::new(),
            boundary,
        }
    }

    /// Create an empty multipart form with an explicit boundary.
    pub fn with_boundary(boundary: impl Into<String>) -> Self {
        Self {
            parts: Vec::new(),
            boundary: boundary.into(),
        }
    }

    /// The boundary string (also exposed through the Content-Type header).
    pub fn boundary(&self) -> &str {
        &self.boundary
    }

    /// Append a plain form field.
    pub fn field(mut self, name: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        self.parts.push(Part::new(name, value));
        self
    }

    /// Append a file part.
    pub fn file(
        mut self,
        name: impl Into<String>,
        filename: impl Into<String>,
        content: impl AsRef<[u8]>,
    ) -> Self {
        self.parts.push(Part::file(
            name,
            filename,
            "application/octet-stream",
            content,
        ));
        self
    }

    /// Append a file part with an explicit content type.
    pub fn file_with_type(
        mut self,
        name: impl Into<String>,
        filename: impl Into<String>,
        content_type: impl Into<String>,
        content: impl AsRef<[u8]>,
    ) -> Self {
        self.parts
            .push(Part::file(name, filename, content_type, content));
        self
    }

    /// Append a raw part.
    pub fn part(mut self, part: Part) -> Self {
        self.parts.push(part);
        self
    }

    /// Number of appended parts.
    pub fn len(&self) -> usize {
        self.parts.len()
    }

    /// Whether there are no parts.
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    /// Encode the multipart payload.
    pub fn into_body(self) -> Bytes {
        let mut out = BytesMut::new();
        for part in &self.parts {
            out.put_slice(b"--");
            out.put_slice(self.boundary.as_bytes());
            out.put_slice(b"\r\nContent-Disposition: form-data; name=\"");
            write_escaped(&mut out, &part.name);
            out.put_slice(b"\"");
            if let Some(filename) = &part.filename {
                out.put_slice(b"; filename=\"");
                write_escaped(&mut out, filename);
                out.put_slice(b"\"");
            }
            out.put_slice(b"\r\n");
            if let Some(content_type) = &part.content_type {
                out.put_slice(b"Content-Type: ");
                out.put_slice(content_type.as_bytes());
                out.put_slice(b"\r\n");
            }
            out.put_slice(b"\r\n");
            out.put_slice(&part.body);
            out.put_slice(b"\r\n");
        }
        out.put_slice(b"--");
        out.put_slice(self.boundary.as_bytes());
        out.put_slice(b"--\r\n");
        out.freeze()
    }
}

fn write_escaped(out: &mut BytesMut, value: &str) {
    for ch in value.chars() {
        match ch {
            '"' => out.put_slice(b"\\\""),
            '\\' => out.put_slice(b"\\\\"),
            '\r' => out.put_slice(b"\\r"),
            '\n' => out.put_slice(b"\\n"),
            _ => {
                let mut buf = [0u8; 4];
                out.put_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
}

impl Default for Multipart {
    fn default() -> Self {
        Self::new()
    }
}
