//! Optional TLS helpers for the Worker V2 gRPC runtime.
//!
//! TLS is provided by tonic's rustls transport (`tls` feature). All material
//! is supplied by the embedder as in-memory PEM bytes; this module never reads
//! certificate files, stores private keys, rotates certificates or integrates
//! with a secret manager. Certificate and hostname verification use rustls'
//! standard webpki verifier: verification is never disabled and no custom
//! verifier is installed.
//!
//! Validation here is deliberately eager (empty input, unparsable PEM, no
//! certificate, no supported private key, whitespace-only hostname), so a
//! malformed TLS configuration is reported as [`WorkerGrpcError::InvalidConfig`]
//! before any socket is served or connected.

use std::io::BufReader;

use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

use crate::grpc::WorkerGrpcError;

fn invalid(message: impl Into<String>) -> WorkerGrpcError {
    WorkerGrpcError::InvalidConfig(message.into())
}

/// Reject empty input, malformed PEM and PEM without a certificate.
pub(crate) fn validate_cert_pem(pem: &[u8], what: &str) -> Result<(), WorkerGrpcError> {
    if pem.is_empty() {
        return Err(invalid(format!("{what} must not be empty")));
    }
    let mut reader = BufReader::new(pem);
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| invalid(format!("{what} is not valid PEM: {error}")))?;
    if certs.is_empty() {
        return Err(invalid(format!(
            "{what} contains no PEM CERTIFICATE section"
        )));
    }
    Ok(())
}

/// Reject empty input, malformed PEM and PEM without a supported private key.
pub(crate) fn validate_key_pem(pem: &[u8], what: &str) -> Result<(), WorkerGrpcError> {
    if pem.is_empty() {
        return Err(invalid(format!("{what} must not be empty")));
    }
    let mut reader = BufReader::new(pem);
    match rustls_pemfile::private_key(&mut reader) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(invalid(format!(
            "{what} contains no supported PEM private key (PKCS#8, PKCS#1 or SEC1)"
        ))),
        Err(error) => Err(invalid(format!("{what} is not valid PEM: {error}"))),
    }
}

/// A TLS domain override must be a non-empty hostname or IP literal without
/// surrounding or embedded whitespace. The actual DNS/IP SAN match is performed
/// by rustls during the handshake.
pub(crate) fn validate_domain_name(domain: &str) -> Result<(), WorkerGrpcError> {
    if domain.is_empty()
        || domain.trim() != domain
        || domain.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(invalid(
            "TLS domain name must be a non-empty hostname or IP literal without whitespace"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Validate the server identity (and optional client CA for mTLS) and build the
/// tonic server TLS configuration. Setting `client_ca_pem` makes client
/// certificates mandatory; tonic's default is `client_auth_optional = false`.
pub(crate) fn server_tls_config(
    identity_cert_pem: &[u8],
    identity_key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
) -> Result<ServerTlsConfig, WorkerGrpcError> {
    validate_cert_pem(identity_cert_pem, "server TLS certificate chain")?;
    validate_key_pem(identity_key_pem, "server TLS private key")?;
    let mut config =
        ServerTlsConfig::new().identity(Identity::from_pem(identity_cert_pem, identity_key_pem));
    if let Some(client_ca_pem) = client_ca_pem {
        validate_cert_pem(client_ca_pem, "client CA certificate")?;
        config = config.client_ca_root(Certificate::from_pem(client_ca_pem));
    }
    Ok(config)
}

/// Validate the client trust root, optional domain override and optional client
/// identity (for mTLS) and build the tonic client TLS configuration. The root
/// store contains exactly the supplied CA; system/native roots are not enabled
/// by this crate.
pub(crate) fn client_tls_config(
    ca_pem: &[u8],
    domain_name: Option<&str>,
    client_identity: Option<(&[u8], &[u8])>,
) -> Result<ClientTlsConfig, WorkerGrpcError> {
    validate_cert_pem(ca_pem, "TLS CA certificate")?;
    let mut config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca_pem));
    if let Some(domain_name) = domain_name {
        validate_domain_name(domain_name)?;
        config = config.domain_name(domain_name.to_owned());
    }
    if let Some((cert_pem, key_pem)) = client_identity {
        validate_cert_pem(cert_pem, "TLS client certificate chain")?;
        validate_key_pem(key_pem, "TLS client private key")?;
        config = config.identity(Identity::from_pem(cert_pem, key_pem));
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cert_and_key_validation_reject_empty_and_garbage() {
        for bad in [
            &b""[..],
            &b"not pem"[..],
            &b"-----BEGIN CERTIFICATE-----\nnotbase64!\n-----END CERTIFICATE-----\n"[..],
        ] {
            assert!(matches!(
                validate_cert_pem(bad, "test cert"),
                Err(WorkerGrpcError::InvalidConfig(_))
            ));
            assert!(matches!(
                validate_key_pem(bad, "test key"),
                Err(WorkerGrpcError::InvalidConfig(_))
            ));
        }
        // A key is not a certificate and a certificate is not a key.
        let cert_only = b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";
        assert!(validate_cert_pem(cert_only, "test cert").is_ok());
        assert!(validate_key_pem(cert_only, "test key").is_err());
    }

    #[test]
    fn domain_validation_rejects_empty_and_whitespace() {
        for bad in [
            "",
            " ",
            " localhost",
            "localhost ",
            "local host",
            "local\thost",
        ] {
            assert!(
                matches!(
                    validate_domain_name(bad),
                    Err(WorkerGrpcError::InvalidConfig(_))
                ),
                "{bad:?}"
            );
        }
        for good in ["localhost", "127.0.0.1", "worker.example.test"] {
            assert!(validate_domain_name(good).is_ok(), "{good:?}");
        }
    }
}
