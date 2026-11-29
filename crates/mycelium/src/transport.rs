//! QUIC plumbing, identities and framing.
//!
//! `Cert`: real certificates (e.g. from `tailscale cert`), verified against the
//! system trust store. Nodes also present their certificate when they dial a
//! peer, so a peer is recognised by the name on its certificate.
//! `Local`: self-signed, unverified. Loopback only, enforced by the callers.

use quinn::{
    ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig, TransportConfig,
    VarInt,
};
use rustls::client::danger::HandshakeSignatureValid;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use std::error::Error as StdError;
use std::fs::File;
use std::io::BufReader;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub type Error = Box<dyn StdError + Send + Sync>;
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Largest frame accepted from the wire.
pub(crate) const MAX_FRAME: usize = 64 << 20;

/// Wire protocol version negotiated via TLS ALPN.
pub(crate) const PROTOCOL_VERSION: &str = "mycelium/2";

pub(crate) fn install_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn transport_config() -> TransportConfig {
    let mut t = TransportConfig::default();
    t.max_concurrent_bidi_streams(VarInt::from_u32(1024));
    t.max_concurrent_uni_streams(VarInt::from_u32(1024));
    t.datagram_receive_buffer_size(Some(65536));
    t.datagram_send_buffer_size(65536);
    // Tailnet paths are tens of milliseconds, not quinn's 333 ms guess. This
    // also shortens the drain after close, so a restart finds its port free.
    t.initial_rtt(Duration::from_millis(100));
    // A node that dies without closing is noticed within 5 s; until then a
    // client cannot tell it from a slow one. Costs one tiny packet a second.
    t.keep_alive_interval(Some(Duration::from_secs(1)));
    t.max_idle_timeout(Duration::from_secs(5).try_into().ok());
    t
}

/// Turn a QUIC connection error into a clear protocol-mismatch message when
/// ALPN negotiation rejected the peer's version.
pub(crate) fn connect_err(e: quinn::ConnectionError) -> Error {
    let is_alpn = match &e {
        quinn::ConnectionError::ConnectionClosed(c) => {
            u64::from(c.error_code) == 0x178
                || String::from_utf8_lossy(&c.reason)
                    .to_ascii_lowercase()
                    .contains("application protocol")
        }
        quinn::ConnectionError::TransportError(t) => {
            t.code == quinn_proto::TransportErrorCode::crypto(120)
                || t.reason
                    .to_ascii_lowercase()
                    .contains("application protocol")
        }
        _ => false,
    };
    if is_alpn
        || e.to_string()
            .to_ascii_lowercase()
            .contains("application protocol")
    {
        format!("protocol mismatch: this node speaks {PROTOCOL_VERSION} ({e})").into()
    } else {
        e.into()
    }
}

/// Ephemeral bind address in the right address family for a mesh participant
/// dialing `target`. Uses loopback when `target` is loopback so `local_addr()`
/// is directly dialable on both Linux and Windows.
pub(crate) fn client_bind_addr(target: SocketAddr) -> SocketAddr {
    if target.is_ipv6() {
        if target.ip().is_loopback() {
            "[::1]:0"
        } else {
            "[::]:0"
        }
    } else if target.ip().is_loopback() {
        "127.0.0.1:0"
    } else {
        "0.0.0.0:0"
    }
    .parse()
    .expect("valid bind addr")
}

/// This node's certificate chain and key.
pub(crate) struct Identity {
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

impl Identity {
    pub fn load(cert: &Path, key: &Path) -> Result<Self> {
        let certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(File::open(cert)?))
                .collect::<std::result::Result<_, _>>()?;
        if certs.is_empty() {
            return Err(format!("no certificate in {}", cert.display()).into());
        }
        let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
            .ok_or_else(|| format!("no private key in {}", key.display()))?;
        Ok(Self { certs, key })
    }

    /// The first DNS name on this node's certificate: how peers know it.
    pub fn name(&self) -> Option<String> {
        dns_names(&self.certs[0]).into_iter().next()
    }
}

fn dns_names(der: &CertificateDer<'_>) -> Vec<String> {
    webpki::EndEntityCert::try_from(der)
        .map(|c| c.valid_dns_names().map(str::to_string).collect())
        .unwrap_or_default()
}

fn system_roots() -> Result<Arc<RootCertStore>> {
    let native = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    for cert in native.certs {
        let _ = roots.add(cert);
    }
    if roots.is_empty() {
        return Err("no system root certificates available".into());
    }
    Ok(Arc::new(roots))
}

/// The key behind a node's QUIC connection IDs and stateless resets. Kept in
/// its data dir, so after a crash the restarted node recognises the IDs its
/// previous run handed out and can prove to peers still using them that the
/// connection is gone: they reconnect at once instead of waiting seconds for
/// a request to time out. `None`: a fresh key.
pub(crate) fn reset_key(dir: Option<&Path>) -> Result<[u8; 32]> {
    use ring::rand::SecureRandom;
    let fresh = || {
        let mut k = [0u8; 32];
        ring::rand::SystemRandom::new()
            .fill(&mut k)
            .map_err(|_| "no system randomness")?;
        Ok::<_, Error>(k)
    };
    let Some(dir) = dir else { return fresh() };
    let path = dir.join(RESET_KEY);
    match std::fs::read(&path) {
        Ok(b) => {
            if let Ok(k) = b.try_into() {
                return Ok(k);
            }
            // Damaged: a new key only costs peers the slow way, once.
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("{}: {e}", path.display()).into()),
    }
    let k = fresh()?;
    std::fs::create_dir_all(dir)?;
    crate::wal::write_atomic(dir, RESET_KEY, &k)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(k)
}

const RESET_KEY: &str = "quic-reset-key";

fn server(
    mut crypto: rustls::ServerConfig,
    bind: SocketAddr,
    reset_key: &[u8; 32],
    alpn: &str,
) -> Result<Endpoint> {
    crypto.alpn_protocols = vec![alpn.as_bytes().to_vec()];
    let quic = quinn::crypto::rustls::QuicServerConfig::try_from(crypto)?;
    let mut cfg = ServerConfig::with_crypto(Arc::new(quic));
    cfg.transport_config(Arc::new(transport_config()));
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, reset_key);
    // quinn drops packets whose connection ID it did not sign, before it
    // would send a reset, so the ID signing key must outlive the process too.
    let tag = ring::hmac::sign(&key, b"mycelium connection ids");
    let cid_key = u64::from_be_bytes(tag.as_ref()[..8].try_into()?);
    let mut endpoint = quinn::EndpointConfig::new(Arc::new(key));
    endpoint.cid_generator(move || {
        Box::new(quinn_proto::HashedConnectionIdGenerator::from_key(cid_key))
    });
    let runtime = quinn::default_runtime().ok_or("no async runtime")?;
    Ok(Endpoint::new(
        endpoint,
        Some(cfg),
        std::net::UdpSocket::bind(bind)?,
        runtime,
    )?)
}

/// Serves `id`, and checks any certificate a caller offers against the system
/// roots. Callers without one are still admitted, as plain clients.
pub(crate) fn server_endpoint_cert(
    bind: SocketAddr,
    id: &Identity,
    reset_key: &[u8; 32],
) -> Result<Endpoint> {
    install_crypto();
    let verifier = Arc::new(PeerCerts {
        roots: system_roots()?,
        provider: provider(),
        mandatory: false,
    });
    let crypto = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(id.certs.clone(), id.key.clone_key())?;
    server(crypto, bind, reset_key, PROTOCOL_VERSION)
}

/// Self-signed, unverified. Only for loopback; callers enforce that.
pub(crate) fn server_endpoint_local(bind: SocketAddr, reset_key: &[u8; 32]) -> Result<Endpoint> {
    server_endpoint_local_alpn(bind, reset_key, PROTOCOL_VERSION)
}

pub(crate) fn server_endpoint_local_alpn(
    bind: SocketAddr,
    reset_key: &[u8; 32],
    alpn: &str,
) -> Result<Endpoint> {
    install_crypto();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let der = cert.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der());
    let crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![der], key.into())?;
    server(crypto, bind, reset_key, alpn)
}

/// `verified`: check the server against the system roots, and present `id` if
/// given. Otherwise accept any server, which callers allow on loopback only.
pub(crate) fn client_config(verified: bool, id: Option<&Identity>) -> Result<ClientConfig> {
    client_config_alpn(verified, id, PROTOCOL_VERSION)
}

pub(crate) fn client_config_alpn(
    verified: bool,
    id: Option<&Identity>,
    alpn: &str,
) -> Result<ClientConfig> {
    install_crypto();
    let mut inner = if verified {
        let b = rustls::ClientConfig::builder().with_root_certificates(system_roots()?);
        match id {
            Some(id) => b.with_client_auth_cert(id.certs.clone(), id.key.clone_key())?,
            None => b.with_no_client_auth(),
        }
    } else {
        rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SkipVerify(provider())))
            .with_no_client_auth()
    };
    inner.alpn_protocols = vec![alpn.as_bytes().to_vec()];
    let mut cfg = ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(
        inner,
    )?));
    cfg.transport_config(Arc::new(transport_config()));
    Ok(cfg)
}

/// A dial-only endpoint in the right address family.
#[allow(dead_code)]
pub(crate) fn client_endpoint(target: SocketAddr) -> Result<Endpoint> {
    Ok(Endpoint::client(client_bind_addr(target))?)
}

/// DNS names on the caller's certificate. Only root-verified certificates
/// get this far (PeerCerts), so the names can be trusted. Empty: no certificate.
pub(crate) fn caller_names(conn: &Connection) -> Vec<String> {
    conn.peer_identity()
        .and_then(|i| i.downcast::<Vec<CertificateDer<'static>>>().ok())
        .and_then(|certs| certs.first().map(dns_names))
        .unwrap_or_default()
}

pub(crate) async fn put(send: &mut SendStream, bytes: &[u8]) -> Result<()> {
    if bytes.len() > MAX_FRAME {
        return Err(format!("frame of {} bytes exceeds {MAX_FRAME}", bytes.len()).into());
    }
    send.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    send.write_all(bytes).await?;
    Ok(())
}

pub(crate) async fn get(recv: &mut RecvStream) -> Result<Vec<u8>> {
    let mut l = [0u8; 4];
    recv.read_exact(&mut l).await?;
    let n = u32::from_be_bytes(l) as usize;
    if n > MAX_FRAME {
        return Err(format!("frame of {n} bytes exceeds {MAX_FRAME}").into());
    }
    let mut v = vec![0u8; n];
    recv.read_exact(&mut v).await?;
    Ok(v)
}

/// A message body is a sequence of length-prefixed blobs.
pub(crate) fn parts(pieces: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(pieces.iter().map(|p| 4 + p.len()).sum());
    for p in pieces {
        out.extend_from_slice(&(p.len() as u32).to_be_bytes());
        out.extend_from_slice(p);
    }
    out
}

pub(crate) struct Blobs<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Blobs<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, at: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.at >= self.buf.len()
    }

    /// Everything not taken yet.
    pub fn rest(&self) -> &'a [u8] {
        self.buf.get(self.at..).unwrap_or_default()
    }

    pub fn take(&mut self) -> Result<&'a [u8]> {
        let head = self
            .buf
            .get(self.at..self.at + 4)
            .ok_or("truncated message")?;
        let n = u32::from_be_bytes(head.try_into()?) as usize;
        let start = self.at + 4;
        let out = self.buf.get(start..start + n).ok_or("truncated message")?;
        self.at = start + n;
        Ok(out)
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take()?.try_into().map_err(|_| "bad integer")?,
        ))
    }

    pub fn text(&mut self) -> Result<String> {
        Ok(String::from_utf8(self.take()?.to_vec())?)
    }
}

// ------------------------------------------------------- cluster secret

/// Names inside a cluster that shares a secret. Nodes are named after their
/// address, clients get a random name; nothing is looked up in DNS.
const NODE_SUFFIX: &str = ".node.mycelium";
const CLIENT_SUFFIX: &str = ".client.mycelium";
const SECRET_PREFIX: &str = "mycelium-";

/// The name a node at `ip` carries in a cluster with a secret. Nodes on one
/// machine share it, as they share a certificate name otherwise.
pub(crate) fn node_name(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(v4) => format!("{}{NODE_SUFFIX}", v4.to_string().replace('.', "-")),
        IpAddr::V6(v6) => format!("v6-{}{NODE_SUFFIX}", crate::maps::hex(&v6.octets())),
    }
}

fn random_bytes<const N: usize>() -> [u8; N] {
    use ring::rand::SecureRandom;
    let mut b = [0u8; N];
    ring::rand::SystemRandom::new()
        .fill(&mut b)
        .expect("system randomness");
    b
}

/// A new cluster secret: 32 random bytes. Generated rather than chosen, so it
/// cannot be guessed from a recorded handshake. Give the same one to every
/// node (`Node::with_secret`) and client (`Client::with_secret`).
pub fn new_secret() -> String {
    format!("{SECRET_PREFIX}{}", crate::maps::hex(&random_bytes::<32>()))
}

struct Len(usize);

impl ring::hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

/// A CA derived from the cluster secret. Every holder of the secret derives
/// the same one, mints its own certificate under it at startup, and trusts
/// only certificates it signed: mutual TLS with no CA to run, nothing issued
/// by anyone else, nothing published and nothing that expires.
pub(crate) struct ClusterCa {
    key: rcgen::KeyPair,
    cert: rcgen::Certificate,
    roots: Arc<RootCertStore>,
}

impl ClusterCa {
    pub fn from_secret(secret: &str) -> Result<Self> {
        let secret = secret.trim();
        let bytes = crate::maps::unhex(secret.strip_prefix(SECRET_PREFIX).unwrap_or(secret))
            .filter(|b| b.len() == 32)
            .ok_or("not a cluster secret; make one with mycelium::new_secret()")?;
        let mut seed = [0u8; 32];
        ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, b"mycelium cluster")
            .extract(&bytes)
            .expand(&[b"ca ed25519 seed"], Len(32))
            .and_then(|okm| okm.fill(&mut seed))
            .map_err(|_| "cannot derive the cluster key")?;
        // PKCS#8 v1 wrapping of an Ed25519 seed (RFC 8410).
        let mut pkcs8 = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ];
        pkcs8.extend_from_slice(&seed);
        let key = rcgen::KeyPair::try_from(pkcs8.as_slice())?;
        let mut p = rcgen::CertificateParams::new(Vec::<String>::new())?;
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        p.distinguished_name
            .push(rcgen::DnType::CommonName, "mycelium cluster");
        p.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::DigitalSignature,
        ];
        let cert = p.self_signed(&key)?;
        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone())?;
        Ok(Self {
            key,
            cert,
            roots: Arc::new(roots),
        })
    }

    /// A fresh key and a certificate for `name`, signed by the cluster.
    #[cfg(test)]
    pub fn issue(&self, name: &str) -> Result<Identity> {
        self.issue_with_sans(name, &[])
    }

    /// A fresh key and a certificate for `name` plus additional DNS SANs
    /// (such as `<device-id>.device.mycelium`), signed by the cluster.
    pub fn issue_with_sans(&self, name: &str, extra_sans: &[String]) -> Result<Identity> {
        let key = rcgen::KeyPair::generate()?;
        let mut sans = vec![name.to_string()];
        sans.extend_from_slice(extra_sans);
        let mut p = rcgen::CertificateParams::new(sans)?;
        p.distinguished_name.push(rcgen::DnType::CommonName, name);
        p.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        p.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = p.signed_by(&key, &self.cert, &self.key)?;
        Ok(Identity {
            certs: vec![cert.der().clone()],
            key: rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        })
    }

    #[cfg(test)]
    pub fn client_identity(&self) -> Result<Identity> {
        self.client_identity_with_sans(&[])
    }

    pub fn client_identity_with_sans(&self, extra_sans: &[String]) -> Result<Identity> {
        let name = format!("{}{CLIENT_SUFFIX}", crate::maps::hex(&random_bytes::<8>()));
        self.issue_with_sans(&name, extra_sans)
    }
}

/// Serves `id` and admits only callers holding a certificate from the cluster.
pub(crate) fn server_endpoint_cluster(
    bind: SocketAddr,
    id: &Identity,
    ca: &ClusterCa,
    reset_key: &[u8; 32],
) -> Result<Endpoint> {
    install_crypto();
    let verifier = Arc::new(PeerCerts {
        roots: ca.roots.clone(),
        provider: provider(),
        mandatory: true,
    });
    let crypto = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(id.certs.clone(), id.key.clone_key())?;
    server(crypto, bind, reset_key, PROTOCOL_VERSION)
}

/// Presents `id`, and accepts any node of the cluster: they are trusted
/// alike, and a node checks who its caller is on its own side.
pub(crate) fn client_config_cluster(id: &Identity, ca: &ClusterCa) -> Result<ClientConfig> {
    client_config_cluster_peers(id, ca, false)
}

/// Like `client_config_cluster`, optionally also accepting client-signed
/// cluster participants (for peer-to-peer mesh traffic between clients).
pub(crate) fn client_config_cluster_peers(
    id: &Identity,
    ca: &ClusterCa,
    allow_clients: bool,
) -> Result<ClientConfig> {
    install_crypto();
    let mut inner = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(ClusterNodes {
            roots: ca.roots.clone(),
            provider: provider(),
            allow_clients,
        }))
        .with_client_auth_cert(id.certs.clone(), id.key.clone_key())?;
    inner.alpn_protocols = vec![PROTOCOL_VERSION.as_bytes().to_vec()];
    let mut cfg = ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(
        inner,
    )?));
    cfg.transport_config(Arc::new(transport_config()));
    Ok(cfg)
}

/// A server is fine if the cluster signed its certificate, for a node name
/// (or a client name when `allow_clients` is set).
#[derive(Debug)]
struct ClusterNodes {
    roots: Arc<RootCertStore>,
    provider: Arc<rustls::crypto::CryptoProvider>,
    allow_clients: bool,
}

impl rustls::client::danger::ServerCertVerifier for ClusterNodes {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )?;
        if !dns_names(end_entity)
            .iter()
            .any(|n| n.ends_with(NODE_SUFFIX) || (self.allow_clients && n.ends_with(CLIENT_SUFFIX)))
        {
            return Err(rustls::Error::General("not a node of this cluster".into()));
        }
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            m,
            c,
            d,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            m,
            c,
            d,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Verifies a caller's chain like a server certificate (tailnet certificates
/// carry the serverAuth usage, not clientAuth). Which name it carries is
/// checked per connection, against the peer list.
#[derive(Debug)]
struct PeerCerts {
    roots: Arc<RootCertStore>,
    provider: Arc<rustls::crypto::CryptoProvider>,
    /// Refuse callers without a certificate: a cluster with a secret admits
    /// only those who hold it.
    mandatory: bool,
}

impl ClientCertVerifier for PeerCerts {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        self.mandatory
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            m,
            c,
            d,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            m,
            c,
            d,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Accepts any certificate. Reachable only through `client_config(false, _)`,
/// which callers gate on loopback.
#[derive(Debug)]
struct SkipVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for SkipVerify {
    fn verify_server_cert(
        &self,
        _e: &CertificateDer<'_>,
        _i: &[CertificateDer<'_>],
        _s: &ServerName<'_>,
        _o: &[u8],
        _n: UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_secret_makes_the_same_trust_everywhere() {
        let secret = new_secret();
        let (a, b) = (
            ClusterCa::from_secret(&secret).unwrap(),
            ClusterCa::from_secret(&format!("  {secret}\n")).unwrap(),
        );
        let id = a.issue(&node_name("10.0.0.1".parse().unwrap())).unwrap();
        assert_eq!(id.name().as_deref(), Some("10-0-0-1.node.mycelium"));
        let cert = rustls::server::ParsedCertificate::try_from(&id.certs[0]).unwrap();
        let trusted_by = |ca: &ClusterCa| {
            rustls::client::verify_server_cert_signed_by_trust_anchor(
                &cert,
                &ca.roots,
                &[],
                UnixTime::now(),
                provider().signature_verification_algorithms.all,
            )
            .is_ok()
        };
        assert!(
            trusted_by(&b),
            "every holder of the secret derives the same CA"
        );
        let other = ClusterCa::from_secret(&new_secret()).unwrap();
        assert!(!trusted_by(&other), "another secret, another cluster");
        for chosen in ["hunter2", "", "mycelium-abcd", &secret[..secret.len() - 2]] {
            assert!(
                ClusterCa::from_secret(chosen).is_err(),
                "{chosen:?} is not a secret"
            );
        }
        let client = a.client_identity().unwrap().name().unwrap();
        assert!(client.ends_with(".client.mycelium"), "{client}");
    }

    #[test]
    fn the_reset_key_is_kept_per_node() {
        let base = std::env::temp_dir().join(format!("mycelium-key-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let (a, b) = (base.join("a"), base.join("b"));
        let ka = reset_key(Some(&a)).unwrap();
        assert_eq!(reset_key(Some(&a)).unwrap(), ka, "the same after a restart");
        assert_ne!(reset_key(Some(&b)).unwrap(), ka, "different per node");
        std::fs::write(a.join(RESET_KEY), b"short").unwrap();
        let fixed = reset_key(Some(&a)).unwrap();
        assert_eq!(
            reset_key(Some(&a)).unwrap(),
            fixed,
            "a damaged key is replaced, once"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Relays a client's UDP to whichever server `to` names, and only that
    /// server's replies back: switching `to` looks, to the client, like a
    /// node that crashed and came back at the same address.
    async fn relay(to: Arc<std::sync::Mutex<SocketAddr>>) -> SocketAddr {
        let front = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let back = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = front.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut a, mut b) = (vec![0u8; 65536], vec![0u8; 65536]);
            let mut client = None;
            loop {
                tokio::select! {
                    r = front.recv_from(&mut a) => {
                        let Ok((n, from)) = r else { return };
                        client = Some(from);
                        let t = *to.lock().unwrap();
                        let _ = back.send_to(&a[..n], t).await;
                    }
                    r = back.recv_from(&mut b) => {
                        let Ok((n, from)) = r else { return };
                        let current = *to.lock().unwrap();
                        if let (Some(c), true) = (client, from == current) {
                            let _ = front.send_to(&b[..n], c).await;
                        }
                    }
                }
            }
        });
        addr
    }

    #[tokio::test]
    async fn a_restarted_node_resets_its_old_connections_at_once() {
        let key = reset_key(None).unwrap();
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let (old, new) = (
            server_endpoint_local(any, &key).unwrap(),
            server_endpoint_local(any, &key).unwrap(),
        );
        let to = Arc::new(std::sync::Mutex::new(old.local_addr().unwrap()));
        let front = relay(to.clone()).await;
        // The old run takes a request and never answers it.
        tokio::spawn(async move {
            let conn = old.accept().await.unwrap().await.unwrap();
            let (_send, mut recv) = conn.accept_bi().await.unwrap();
            let _ = get(&mut recv).await;
            std::future::pending::<()>().await;
        });
        let ep = client_endpoint(front).unwrap();
        let conn = ep
            .connect_with(client_config(false, None).unwrap(), front, "localhost")
            .unwrap()
            .await
            .unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        put(&mut send, b"request").await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;

        // The node "crashes" and its next run, with the same key, takes over.
        *to.lock().unwrap() = new.local_addr().unwrap();
        let t = std::time::Instant::now();
        let got = tokio::time::timeout(Duration::from_secs(4), get(&mut recv)).await;
        assert!(
            matches!(got, Ok(Err(_))),
            "the pending request fails rather than hanging: {got:?}"
        );
        assert!(
            t.elapsed() < Duration::from_secs(3),
            "within a keepalive or so, not the 5 s idle timeout: {:?}",
            t.elapsed()
        );
    }

    #[test]
    fn blobs_roundtrip_and_reject_truncation() {
        let body = parts(&[b"name", &7u64.to_be_bytes(), b""]);
        let mut b = Blobs::new(&body);
        assert_eq!(b.text().unwrap(), "name");
        assert_eq!(b.u64().unwrap(), 7);
        assert_eq!(b.take().unwrap(), b"");
        assert!(b.is_empty());
        assert_eq!(b.rest(), b"");
        let mut b = Blobs::new(&body);
        b.take().unwrap();
        assert_eq!(b.rest(), &body[8..]);
        let mut cut = Blobs::new(&body[..body.len() - 9]);
        cut.take().unwrap();
        assert!(cut.take().is_err());
    }
}
