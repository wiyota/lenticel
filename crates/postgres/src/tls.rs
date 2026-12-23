//! TLS towards the database.

use std::sync::Arc;

use lenticel_core::PlotError;
use rustls::{ClientConfig, RootCertStore};

/// Trusts the public certificate authorities.
pub(crate) fn public_authorities() -> Result<ClientConfig, PlotError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| PlotError::Backend(error.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth())
}
