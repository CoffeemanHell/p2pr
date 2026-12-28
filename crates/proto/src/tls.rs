use std::{sync::Arc, time::Duration};

use data_encoding::BASE64;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, Error, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, WebPkiSupportedAlgorithms, ring},
    pki_types::{
        CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime, pem::PemObject,
    },
    server::{
        ParsedCertificate,
        danger::{ClientCertVerified, ClientCertVerifier},
    },
    sign::{CertifiedKey, SingleCertAndKey},
    version::TLS13,
};

pub struct Identity {
    pub cert: CertificateDer<'static>,
    pub key: PrivatePkcs8KeyDer<'static>,
    pub fp: [u8; 32],
}

impl Identity {
    pub fn generate() -> anyhow::Result<Self> {
        let ck = rcgen::generate_simple_self_signed(vec!["p2ps".to_string()])?;
        let cert = ck.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der());
        let fp = spki_fingerprint(&cert)?;
        Ok(Self { cert, key, fp })
    }

    pub fn from_pem(pem: &str) -> anyhow::Result<Self> {
        let cert = CertificateDer::from_pem_slice(pem.as_bytes())?;
        let key = PrivatePkcs8KeyDer::from_pem_slice(pem.as_bytes())?;
        let fp = spki_fingerprint(&cert)?;
        Ok(Self { cert, key, fp })
    }

    pub fn to_pem(&self) -> String {
        pem_block("CERTIFICATE", &self.cert)
            + &pem_block("PRIVATE KEY", self.key.secret_pkcs8_der())
    }
}

fn pem_block(label: &str, der: &[u8]) -> String {
    let b64 = BASE64.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for line in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(line).expect("base64 is ascii"));
        out.push('\n');
    }
    out + &format!("-----END {label}-----\n")
}

pub fn spki_fingerprint(cert: &CertificateDer) -> anyhow::Result<[u8; 32]> {
    let parsed = ParsedCertificate::try_from(cert)?;
    Ok(*blake3::hash(parsed.subject_public_key_info().as_ref()).as_bytes())
}

// ring has no post-quantum key exchange; accepted to keep aws-lc out of the tree.
#[allow(deprecated)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

fn certified_key(me: &Identity, p: &CryptoProvider) -> anyhow::Result<Arc<CertifiedKey>> {
    let key = p
        .key_provider
        .load_private_key(PrivateKeyDer::Pkcs8(me.key.clone_key()))?;
    Ok(Arc::new(CertifiedKey::new(vec![me.cert.clone()], key)))
}

fn check_fp(cert: &CertificateDer, expected: &[u8; 32]) -> Result<(), Error> {
    let fp = spki_fingerprint(cert)
        .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
    if blake3::Hash::from(fp) == blake3::Hash::from(*expected) {
        Ok(())
    } else {
        Err(Error::InvalidCertificate(
            CertificateError::ApplicationVerificationFailure,
        ))
    }
}

// Pin alone is public knowledge; the CertificateVerify signature proves key possession.
fn verify13(
    algs: &WebPkiSupportedAlgorithms,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
) -> Result<HandshakeSignatureValid, Error> {
    rustls::crypto::verify_tls13_signature(message, cert, dss, algs)
}

#[derive(Debug)]
struct PinnedServer {
    fp: [u8; 32],
    algs: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for PinnedServer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        check_fp(end_entity, &self.fp).map(|_| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::PeerIncompatible(
            rustls::PeerIncompatible::Tls12NotOffered,
        ))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify13(&self.algs, message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algs.supported_schemes()
    }
}

/// Decides which client certificate fingerprints a server accepts.
pub type ClientFilter = Arc<dyn Fn(&[u8; 32]) -> bool + Send + Sync>;

struct PinnedClient {
    allow: ClientFilter,
    algs: WebPkiSupportedAlgorithms,
}

impl std::fmt::Debug for PinnedClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PinnedClient")
    }
}

impl ClientCertVerifier for PinnedClient {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        let fp = spki_fingerprint(end_entity)
            .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
        if (self.allow)(&fp) {
            Ok(ClientCertVerified::assertion())
        } else {
            Err(Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::PeerIncompatible(
            rustls::PeerIncompatible::Tls12NotOffered,
        ))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify13(&self.algs, message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algs.supported_schemes()
    }
}

pub fn client_config(
    expected_fp: [u8; 32],
    alpn: &[u8],
    me: Option<&Identity>,
) -> anyhow::Result<quinn::ClientConfig> {
    let p = provider();
    let verifier = Arc::new(PinnedServer {
        fp: expected_fp,
        algs: p.signature_verification_algorithms,
    });
    let builder = rustls::ClientConfig::builder_with_provider(p.clone())
        .with_protocol_versions(&[&TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let mut tls = match me {
        Some(me) => builder
            .with_client_cert_resolver(Arc::new(SingleCertAndKey::from(certified_key(me, &p)?))),
        None => builder.with_no_client_auth(),
    };
    tls.alpn_protocols = vec![alpn.to_vec()];
    Ok(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(tls)?,
    )))
}

pub fn server_config(
    me: &Identity,
    alpn: &[u8],
    require_client_fp: Option<[u8; 32]>,
) -> anyhow::Result<quinn::ServerConfig> {
    let allow = require_client_fp.map(|fp| -> ClientFilter { Arc::new(move |c| *c == fp) });
    server_config_with(me, alpn, allow)
}

/// Like `server_config`, but `allow` may admit several pinned clients.
pub fn server_config_with(
    me: &Identity,
    alpn: &[u8],
    allow: Option<ClientFilter>,
) -> anyhow::Result<quinn::ServerConfig> {
    let p = provider();
    let builder =
        rustls::ServerConfig::builder_with_provider(p.clone()).with_protocol_versions(&[&TLS13])?;
    let builder = match allow {
        Some(allow) => builder.with_client_cert_verifier(Arc::new(PinnedClient {
            allow,
            algs: p.signature_verification_algorithms,
        })),
        None => builder.with_no_client_auth(),
    };
    let mut tls =
        builder.with_cert_resolver(Arc::new(SingleCertAndKey::from(certified_key(me, &p)?)));
    tls.alpn_protocols = vec![alpn.to_vec()];
    Ok(quinn::ServerConfig::with_crypto(Arc::new(
        QuicServerConfig::try_from(tls)?,
    )))
}

/// The pinned fingerprint of the certificate the peer of `conn` presented.
pub fn peer_fingerprint(conn: &quinn::Connection) -> Option<[u8; 32]> {
    let certs = conn
        .peer_identity()?
        .downcast::<Vec<CertificateDer<'static>>>()
        .ok()?;
    spki_fingerprint(certs.first()?).ok()
}

pub fn peer_transport() -> quinn::TransportConfig {
    const WINDOW: u32 = 64 << 20;
    // quinn closes the connection when a stream has more than 1024 separate pieces waiting for lost
    // packets. With every other 1200-byte packet lost, this window holds about 900. A file is spread
    // over `LANES` streams, so the data in flight is not limited to one window per round trip.
    const STREAM_WINDOW: u32 = 2 << 20;
    // Unacknowledged data is buffered per connection, and a sender may serve several receivers.
    const SEND_WINDOW: u64 = 16 << 20;
    let mut t = quinn::TransportConfig::default();
    t.congestion_controller_factory(std::sync::Arc::new(quinn::congestion::Bbr3Config::default()));
    t.receive_window(WINDOW.into())
        .stream_receive_window(STREAM_WINDOW.into())
        .send_window(SEND_WINDOW)
        .keep_alive_interval(Some(Duration::from_secs(5)))
        .max_idle_timeout(Some(
            Duration::from_secs(30)
                .try_into()
                .expect("idle timeout fits"),
        ))
        .max_concurrent_uni_streams(quinn::VarInt::from_u32(crate::LANES as u32))
        .max_concurrent_bidi_streams(1u32.into())
        .datagram_receive_buffer_size(None);
    t
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use super::*;
    use crate::ALPN_PEER;

    enum Pin {
        Correct,
        WrongServer,
        WrongClient,
        StolenCertServer,
        StolenCertClient,
    }

    fn steal(victim: &Identity) -> Identity {
        let other = Identity::generate().unwrap();
        Identity {
            cert: victim.cert.clone(),
            key: other.key,
            fp: victim.fp,
        }
    }

    async fn pair(
        server_id: &Identity,
        client_fp: [u8; 32],
        client_id: &Identity,
        server_fp: [u8; 32],
    ) -> (
        anyhow::Result<quinn::Connection>,
        anyhow::Result<quinn::Connection>,
    ) {
        let mut sc = server_config(server_id, ALPN_PEER, Some(client_fp)).unwrap();
        sc.transport_config(Arc::new(peer_transport()));
        let server = quinn::Endpoint::server(sc, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let mut cc = client_config(server_fp, ALPN_PEER, Some(client_id)).unwrap();
        cc.transport_config(Arc::new(peer_transport()));
        let client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(cc);
        let accept = async {
            let inc = server
                .accept()
                .await
                .ok_or_else(|| anyhow::anyhow!("closed"))?;
            let conn = inc.await?;
            let mut s = conn.accept_uni().await?;
            s.read_to_end(16).await?;
            Ok::<_, anyhow::Error>(conn)
        };
        let connect = async {
            let conn = client.connect(addr, "p2ps")?.await?;
            let mut s = conn.open_uni().await?;
            s.write_all(b"hi").await?;
            s.finish()?;
            Ok::<_, anyhow::Error>(conn)
        };
        let t = Duration::from_secs(5);
        let (a, c) = tokio::join!(
            tokio::time::timeout(t, accept),
            tokio::time::timeout(t, connect)
        );
        (
            a.unwrap_or_else(|e| Err(e.into())),
            c.unwrap_or_else(|e| Err(e.into())),
        )
    }

    async fn handshake(pin: Pin) -> anyhow::Result<()> {
        let s = Identity::generate()?;
        let c = Identity::generate()?;
        let random = [0x55; 32];
        let (a, b) = match pin {
            Pin::Correct => pair(&s, c.fp, &c, s.fp).await,
            Pin::WrongServer => pair(&s, c.fp, &c, random).await,
            Pin::WrongClient => pair(&s, random, &c, s.fp).await,
            Pin::StolenCertServer => pair(&steal(&s), c.fp, &c, s.fp).await,
            Pin::StolenCertClient => pair(&s, c.fp, &steal(&c), s.fp).await,
        };
        a?;
        b?;
        Ok(())
    }

    #[tokio::test]
    async fn pinned_handshake_ok() {
        handshake(Pin::Correct).await.unwrap();
    }

    #[tokio::test]
    async fn wrong_server_pin_rejected() {
        assert!(handshake(Pin::WrongServer).await.is_err());
    }

    #[tokio::test]
    async fn wrong_client_fp_rejected() {
        assert!(handshake(Pin::WrongClient).await.is_err());
    }

    #[tokio::test]
    async fn same_cert_other_key_rejected_server() {
        assert!(handshake(Pin::StolenCertServer).await.is_err());
    }

    #[tokio::test]
    async fn same_cert_other_key_rejected_client() {
        assert!(handshake(Pin::StolenCertClient).await.is_err());
    }

    #[tokio::test]
    async fn server_without_client_auth() {
        let s = Identity::generate().unwrap();
        let server = quinn::Endpoint::server(
            server_config(&s, ALPN_PEER, None).unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .unwrap();
        let addr = server.local_addr().unwrap();
        let client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(client_config(s.fp, ALPN_PEER, None).unwrap());
        let srv = tokio::spawn(async move { server.accept().await.unwrap().await.map(|_| ()) });
        client.connect(addr, "p2ps").unwrap().await.unwrap();
        srv.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn peer_stream_limits() {
        let s = Identity::generate().unwrap();
        let c = Identity::generate().unwrap();
        let (_a, conn) = pair(&s, c.fp, &c, s.fp).await;
        let conn = conn.unwrap();
        let mut open = Vec::new();
        while let Ok(s) = tokio::time::timeout(Duration::from_secs(1), conn.open_uni()).await {
            let mut s = s.unwrap();
            s.write_all(b"x").await.unwrap();
            open.push(s);
        }
        // The stream `pair` used may not have been credited back yet.
        assert!(
            (crate::LANES - 1..=crate::LANES).contains(&open.len()),
            "{}",
            open.len()
        );
        assert_eq!(conn.max_datagram_size(), None);
    }

    #[test]
    fn fp_stable_across_pem() {
        let id = Identity::generate().unwrap();
        assert_eq!(Identity::from_pem(&id.to_pem()).unwrap().fp, id.fp);
    }
}
