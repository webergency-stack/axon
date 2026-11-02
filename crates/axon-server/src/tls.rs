use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};

use crate::config::TlsConfig;

pub fn create_tls_acceptor(
    config: &TlsConfig,
) -> Result<TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
    // 1. Load server certs
    let certs = load_certs(&config.cert_path)?;
    let key = load_private_key(&config.key_path)?;

    // 2. Build server config with or without client authentication (mTLS)
    let server_config = if config.require_client_cert {
        let ca_path = config
            .ca_cert_path
            .as_ref()
            .ok_or("require_client_cert is true but ca_cert_path is not provided")?;

        let mut roots = RootCertStore::empty();
        let ca_certs = load_certs(ca_path)?;
        for cert in ca_certs {
            roots.add(cert)?;
        }

        let client_verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;

        ServerConfig::builder()
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(certs, key)?
    } else if let Some(ref ca_path) = config.ca_cert_path {
        // Optional client cert verification if CA is provided
        let mut roots = RootCertStore::empty();
        let ca_certs = load_certs(ca_path)?;
        for cert in ca_certs {
            roots.add(cert)?;
        }

        let client_verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .allow_unauthenticated()
            .build()?;

        ServerConfig::builder()
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(certs, key)?
    } else {
        ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)?
    };

    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

fn load_certs<P: AsRef<Path>>(
    path: P,
) -> Result<Vec<CertificateDer<'static>>, Box<dyn std::error::Error + Send + Sync>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let certs = rustls_pemfile::certs(&mut reader).collect::<Result<Vec<_>, _>>()?;
    if certs.is_empty() {
        return Err("No certificates found in certificate file".into());
    }
    Ok(certs)
}

fn load_private_key<P: AsRef<Path>>(
    path: P,
) -> Result<PrivateKeyDer<'static>, Box<dyn std::error::Error + Send + Sync>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let key =
        rustls_pemfile::private_key(&mut reader)?.ok_or("No private key found in key file")?;
    Ok(key)
}
