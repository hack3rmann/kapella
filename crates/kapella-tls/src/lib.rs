use std::{io, path::PathBuf, sync::Arc, time::Duration};
pub use tokio_rustls::client::TlsStream as ClientStream;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
};
pub use tokio_rustls::server::TlsStream as ServerStream;
pub use tokio_rustls::{TlsAcceptor, TlsConnector, rustls::pki_types::ServerName};

pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(clap::Args, Debug)]
pub struct Credentials {
    #[arg(long, default_value = "/etc/kapella/ca.pem")]
    tls_ca: PathBuf,
    #[arg(long, default_value = "/etc/kapella/tls.pem")]
    tls_cert: PathBuf,
    #[arg(long)]
    tls_key: PathBuf,
}

impl Credentials {
    async fn load(
        &self,
    ) -> io::Result<(
        RootCertStore,
        Vec<CertificateDer<'static>>,
        PrivateKeyDer<'static>,
    )> {
        let ca = tokio::fs::read(&self.tls_ca).await?;
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(&ca) {
            roots
                .add(cert.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        if roots.is_empty() {
            return Err(io::Error::other("empty TLS CA bundle"));
        }
        let pem = tokio::fs::read(&self.tls_cert).await?;
        let certs = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let key = PrivateKeyDer::from_pem_slice(&tokio::fs::read(&self.tls_key).await?)
            .map_err(io::Error::other)?;
        Ok((roots, certs, key))
    }

    pub async fn server(&self) -> io::Result<TlsAcceptor> {
        let (roots, certs, key) = self.load().await?;
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(io::Error::other)?;
        let mut config = ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(io::Error::other)?;
        config.alpn_protocols = vec![b"kapella-control/1".to_vec(), b"kapella-data/1".to_vec()];
        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    pub async fn client(&self, control: bool) -> io::Result<TlsConnector> {
        let (roots, certs, key) = self.load().await?;
        let mut config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .map_err(io::Error::other)?;
        config.alpn_protocols = vec![if control {
            b"kapella-control/1".to_vec()
        } else {
            b"kapella-data/1".to_vec()
        }];
        Ok(TlsConnector::from(Arc::new(config)))
    }
}

pub enum Peer {
    Master,
    Worker,
}

/// The cluster CA issues role-scoped leaves. PKIX also permits leaves with no
/// EKU at all, so require our explicit role after normal TLS verification.
pub fn verify_role(chain: Option<&[CertificateDer<'_>]>, role: Peer) -> io::Result<()> {
    use x509_parser::prelude::{FromDer, X509Certificate};
    let der = chain
        .and_then(|c| c.first())
        .ok_or_else(|| io::Error::other("missing peer certificate"))?;
    let (_, leaf) =
        X509Certificate::from_der(der).map_err(|_| io::Error::other("invalid peer certificate"))?;
    let usage = leaf.extended_key_usage().map_err(io::Error::other)?;
    if usage.is_some_and(|ext| match role {
        Peer::Master => ext.value.server_auth,
        Peer::Worker => ext.value.client_auth,
    }) {
        Ok(())
    } else {
        Err(io::Error::other(
            "peer certificate lacks required extended key usage",
        ))
    }
}

/// Common name signed by the cluster CA, when the certificate carries one.
pub fn peer_name(leaf: &CertificateDer<'_>) -> Option<String> {
    use x509_parser::prelude::{FromDer, X509Certificate};
    let (_, cert) = X509Certificate::from_der(leaf).ok()?;
    cert.subject()
        .iter_common_name()
        .next()?
        .as_str()
        .ok()
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
}
