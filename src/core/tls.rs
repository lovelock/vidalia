//! Client-level TLS configuration shared by both transport backends.

use crate::core::error::BuilderError;

/// TLS implementation backend.
///
/// With the default `Auto` choice, `rustls` is preferred when the
/// `rustls-tls` feature is enabled and `native-tls` is used otherwise. When
/// both TLS features are compiled in, enable the desired backend explicitly
/// with [`TlsConfig::backend`] or the client builder's `tls_backend` method.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TlsBackend {
    /// Automatically select an enabled backend (`rustls` preferred).
    #[default]
    Auto,
    /// Use `rustls`.
    Rustls,
    /// Use `native-tls`.
    NativeTls,
}

impl TlsBackend {
    /// Human-readable backend name.
    pub fn as_str(&self) -> &'static str {
        match self {
            TlsBackend::Auto => "auto",
            TlsBackend::Rustls => "rustls",
            TlsBackend::NativeTls => "native-tls",
        }
    }
}

/// DER-encoded client certificate and PKCS#8 private key.
#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct ClientIdentityDer {
    pub(crate) cert_der: Vec<u8>,
    pub(crate) key_pkcs8_der: Vec<u8>,
}

/// Client-level TLS settings: backend selection, custom CA roots and optional
/// client identity. Per-request [`verify_tls`](crate::core::Options::verify_tls)
/// still controls certificate verification.
#[derive(Clone, Default)]
pub struct TlsConfig {
    pub(crate) backend: TlsBackend,
    pub(crate) ca_certs_der: Vec<Vec<u8>>,
    pub(crate) client_identity: Option<ClientIdentityDer>,
}

impl TlsConfig {
    /// Create a default automatic TLS configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Explicitly choose the TLS backend.
    pub fn backend(mut self, backend: TlsBackend) -> Self {
        self.backend = backend;
        self
    }

    /// Add a DER-encoded CA certificate to trust. When at least one CA
    /// certificate is supplied, these roots are used instead of the bundled
    /// webpki roots (rustls) / platform defaults (native-tls).
    pub fn add_ca_cert_der(mut self, der: impl Into<Vec<u8>>) -> Self {
        self.ca_certs_der.push(der.into());
        self
    }

    /// Add a DER-encoded CA certificate to trust (alias of
    /// [`TlsConfig::add_ca_cert_der`]).
    pub fn ca_cert_der(self, der: impl Into<Vec<u8>>) -> Self {
        self.add_ca_cert_der(der)
    }

    /// Set a DER-encoded client certificate and DER-encoded PKCS#8 private key.
    pub fn client_identity_pkcs8(
        mut self,
        cert_der: impl Into<Vec<u8>>,
        key_pkcs8_der: impl Into<Vec<u8>>,
    ) -> Self {
        self.client_identity = Some(ClientIdentityDer {
            cert_der: cert_der.into(),
            key_pkcs8_der: key_pkcs8_der.into(),
        });
        self
    }

    /// Resolve the backend that will be used, validating feature availability.
    #[allow(dead_code)]
    pub(crate) fn resolve_backend(&self) -> Result<TlsBackend, BuilderError> {
        match self.backend {
            TlsBackend::Rustls => {
                #[cfg(feature = "rustls-tls")]
                {
                    Ok(TlsBackend::Rustls)
                }
                #[cfg(not(feature = "rustls-tls"))]
                {
                    Err(BuilderError::new(
                        "TLS backend `rustls` requested, but the `rustls-tls` feature is not enabled",
                    ))
                }
            }
            TlsBackend::NativeTls => {
                #[cfg(feature = "native-tls")]
                {
                    Ok(TlsBackend::NativeTls)
                }
                #[cfg(not(feature = "native-tls"))]
                {
                    Err(BuilderError::new(
                        "TLS backend `native-tls` requested, but the `native-tls` feature is not enabled",
                    ))
                }
            }
            TlsBackend::Auto => {
                #[allow(unused_variables)]
                let has_material =
                    !self.ca_certs_der.is_empty() || self.client_identity.is_some();
                #[cfg(feature = "rustls-tls")]
                {
                    Ok(TlsBackend::Rustls)
                }
                #[cfg(all(not(feature = "rustls-tls"), feature = "native-tls"))]
                {
                    Ok(TlsBackend::NativeTls)
                }
                #[cfg(not(any(feature = "rustls-tls", feature = "native-tls")))]
                {
                    if has_material {
                        Err(BuilderError::new(
                            "TLS certificates were configured, but neither `rustls-tls` nor `native-tls` is enabled",
                        ))
                    } else {
                        Ok(TlsBackend::Auto)
                    }
                }
            }
        }
    }
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsConfig")
            .field("backend", &self.backend)
            .field("ca_cert_count", &self.ca_certs_der.len())
            .field("has_client_identity", &self.client_identity.is_some())
            .finish()
    }
}
