//! TLS towards the services behind the ports of Lenticel.

use std::sync::Arc;

use rustls::{ClientConfig, RootCertStore};

/// Trusts the public certificate authorities.
///
/// # Errors
///
/// Fails if the cryptography library supports no version of TLS.
pub fn public_authorities() -> Result<ClientConfig, rustls::Error> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth())
}
