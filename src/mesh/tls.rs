//! Dev self-signed TLS credentials for the mesh control plane.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use rcgen::{CertifiedKey, DnType, KeyPair};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::CertificateDer;
use rustls::{ClientConfig, RootCertStore, ServerConfig, SignatureScheme};
use tokio_rustls::TlsAcceptor;

pub struct MeshTls {
    pub server: Arc<ServerConfig>,
    pub client: Arc<ClientConfig>,
}

impl MeshTls {
    pub fn load_or_generate(
        data_dir: &Path,
        insecure: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let crypto = mesh_crypto_provider();
        let dir = data_dir.join("mesh-tls");
        fs::create_dir_all(&dir)?;
        let cert_path = dir.join("cert.pem");
        let key_path = dir.join("key.pem");

        let (cert_pem, key_pem) = if cert_path.is_file() && key_path.is_file() {
            (
                fs::read_to_string(&cert_path)?,
                fs::read_to_string(&key_path)?,
            )
        } else {
            let CertifiedKey { cert, key_pair } = generate_cert()?;
            let cert_pem = cert.pem();
            let key_pem = key_pair.serialize_pem();
            fs::write(&cert_path, &cert_pem)?;
            fs::write(&key_path, &key_pem)?;
            (cert_pem, key_pem)
        };

        let certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut cert_pem.as_bytes()).collect::<Result<Vec<_>, _>>()?;
        let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())?
            .ok_or("missing private key in mesh-tls/key.pem")?;

        let server = ServerConfig::builder_with_provider(crypto.clone())
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(certs.clone(), key)?;
        let server = Arc::new(server);

        let client = if insecure {
            let cfg = ClientConfig::builder_with_provider(crypto.clone())
                .with_safe_default_protocol_versions()?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SkipServerVerify::new(&crypto)))
                .with_no_client_auth();
            Arc::new(cfg)
        } else {
            let mut roots = RootCertStore::empty();
            for c in &certs {
                roots.add(c.clone())?;
            }
            let cfg = ClientConfig::builder_with_provider(crypto)
                .with_safe_default_protocol_versions()?
                .with_root_certificates(roots)
                .with_no_client_auth();
            Arc::new(cfg)
        };

        Ok(Self { server, client })
    }

    pub fn server_acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(Arc::clone(&self.server))
    }
}

fn mesh_crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn generate_cert() -> Result<CertifiedKey, rcgen::Error> {
    let key_pair = KeyPair::generate()?;
    let mut params = rcgen::CertificateParams::new(vec!["qpub-mesh".into()])?;
    params
        .distinguished_name
        .push(DnType::CommonName, "qpub-mesh");
    params.key_usages = vec![
        rcgen::KeyUsagePurpose::DigitalSignature,
        rcgen::KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let cert = params.self_signed(&key_pair)?;
    Ok(CertifiedKey { cert, key_pair })
}

#[derive(Debug)]
struct SkipServerVerify {
    schemes: Vec<SignatureScheme>,
}

impl SkipServerVerify {
    fn new(crypto: &CryptoProvider) -> Self {
        Self {
            schemes: crypto.signature_verification_algorithms.supported_schemes(),
        }
    }
}

impl rustls::client::danger::ServerCertVerifier for SkipServerVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes.clone()
    }
}
