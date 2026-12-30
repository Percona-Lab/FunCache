use crate::config::{self, BackendTls, TlsMode};
use anyhow::{Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs::default_provider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use std::sync::Arc;

/// Accepts TLS from clients.
pub struct Acceptor {
    pub tls: tokio_rustls::TlsAcceptor,
    /// Our certificate.
    pub cert: CertificateDer<'static>,
}

/// `protocol`: for clients that ask for it by name (ALPN).
pub fn acceptor(c: &config::Tls, protocol: Option<&str>) -> Result<Option<Acceptor>> {
    if c.mode == TlsMode::Off {
        return Ok(None);
    }
    let (certs, key) = match (&c.cert, &c.key) {
        (Some(cert), Some(key)) => (
            CertificateDer::pem_file_iter(cert)
                .with_context(|| format!("reading {cert}"))?
                .collect::<Result<Vec<_>, _>>()?,
            PrivateKeyDer::from_pem_file(key).with_context(|| format!("reading {key}"))?,
        ),
        _ => {
            let k = rcgen::generate_simple_self_signed(vec!["funcache".to_string()])?;
            (
                vec![k.cert.der().clone()],
                PrivateKeyDer::try_from(k.key_pair.serialize_der()).map_err(anyhow::Error::msg)?,
            )
        }
    };
    let cert = certs.first().context("tls.cert: no certificate in the file")?.clone();
    let mut cfg = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    cfg.alpn_protocols = protocol.into_iter().map(|p| p.as_bytes().to_vec()).collect();
    Ok(Some(Acceptor { tls: Arc::new(cfg).into(), cert }))
}

pub fn connector(c: &config::Backend) -> Result<tokio_rustls::TlsConnector> {
    let b = ClientConfig::builder_with_provider(Arc::new(default_provider())).with_safe_default_protocol_versions()?;
    let cfg = if c.tls == BackendTls::Verify {
        let ca = c.ca.as_ref().context("backend.ca is needed for tls = \"verify\"")?;
        let mut roots = RootCertStore::empty();
        for x in CertificateDer::pem_file_iter(ca).with_context(|| format!("reading {ca}"))? {
            roots.add(x?)?;
        }
        b.with_root_certificates(roots).with_no_client_auth()
    } else {
        b.dangerous().with_custom_certificate_verifier(Arc::new(NoCheck(default_provider()))).with_no_client_auth()
    };
    Ok(Arc::new(cfg).into())
}

/// `preferred` and `required` encrypt without checking who is on the other side, like the MySQL client.
#[derive(Debug)]
struct NoCheck(CryptoProvider);
impl ServerCertVerifier for NoCheck {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
