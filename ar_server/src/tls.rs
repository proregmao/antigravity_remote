use rcgen::{CertificateParams, KeyPair, DistinguishedName};
use std::sync::Arc;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

pub fn generate_self_signed() -> anyhow::Result<ServerConfig> {
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(rcgen::DnType::CommonName, "antigravity-remote");
    params.subject_alt_names = vec![rcgen::SanType::DnsName("localhost".parse()?)];

    let key_pair = KeyPair::generate()?;
    let cert = params.self_signed(&key_pair)?;
    
    let cert_der = cert.der().to_vec();
    let key_der = key_pair.serialize_der();

    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(cert_der)],
            PrivateKeyDer::Pkcs8(key_der.into()),
        )?;

    Ok(config)
}
