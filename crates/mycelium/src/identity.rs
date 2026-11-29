//! Identity: people (`User`), devices (`Device`), cryptographic `DeviceKey`s,
//! tailnet `whois` verification (behind `WhoisClient` for testing), and
//! six-digit device enrollment recorded in the durable `_identity` stream.

use crate::maps::hex;
use crate::mesh::DeviceId;
use crate::wal::write_atomic;
use crate::Result;
use ring::digest;
use ring::hkdf;
use ring::rand::SecureRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use zeroize::Zeroizing;

/// Durable stream recording all user, device, and enrollment events.
pub(crate) const IDENTITY_STREAM: &str = "_identity";

/// SAN suffix embedded in cluster certificates carrying a `DeviceId`.
pub(crate) const DEVICE_SAN_SUFFIX: &str = ".device.mycelium";

/// Identifies a person on the network.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UserId(pub String);

impl UserId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for UserId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for UserId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for UserId {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

/// Form factor of a device on the mesh.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DeviceKind {
    Desktop,
    Laptop,
    Phone,
    Tablet,
    Server,
}

/// A device belonging to a person on the mesh.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Device {
    pub id: DeviceId,
    pub user: UserId,
    pub name: String,
    pub kind: DeviceKind,
    pub platform: String,
    /// X25519 public key used to wrap per-secret data keys for this device.
    #[serde(default)]
    pub encryption_key: Option<[u8; 32]>,
}

/// A person on the mesh.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    pub id: UserId,
    pub name: String,
    pub colour: String,
}

const PALETTE: &[&str] = &[
    "#e06c75", "#61afef", "#98c379", "#e5c07b", "#c678dd", "#56b6c2", "#d19a66", "#e86671",
    "#528bff", "#7ec699", "#f0c674", "#b294bb",
];

/// Deterministic cursor/presence colour for a user id.
pub fn colour_for(user_id: &str) -> String {
    let h = user_id.bytes().fold(0xcbf2_9ce4_8422_2325u64, |acc, b| {
        (acc ^ b as u64).wrapping_mul(0x100_0000_01b3)
    });
    PALETTE[(h as usize) % PALETTE.len()].to_string()
}

/// Default platform string for this build (`linux`, `windows`, `macos`, etc.).
pub fn current_platform() -> String {
    std::env::consts::OS.to_string()
}

/// Default local hostname, falling back to `"device"`.
pub fn default_device_name() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "device".to_string())
}

// --------------------------------------------------------------- device keys

const DEVICE_KEY_FILE: &str = "device.key";

struct HkdfLen(usize);
impl hkdf::KeyType for HkdfLen {
    fn len(&self) -> usize {
        self.0
    }
}

/// Persistent Ed25519 identity key for a device. Its `DeviceId` is derived
/// from the SHA-256 hash of its public key, and a companion static X25519
/// keypair is derived from the same seed for secret key wrapping (M6).
#[derive(Clone)]
pub struct DeviceKey {
    pkcs8: Arc<Zeroizing<Vec<u8>>>,
    pub_bytes: [u8; 32],
    x25519_priv: Arc<Zeroizing<[u8; 32]>>,
    x25519_pub: [u8; 32],
    id: DeviceId,
}

impl std::fmt::Debug for DeviceKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceKey").field("id", &self.id).finish()
    }
}

impl DeviceKey {
    /// Generate a fresh in-memory device key.
    pub fn generate() -> Result<Self> {
        let rng = ring::rand::SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng)
            .map_err(|_| "cannot generate device key")?
            .as_ref()
            .to_vec();
        Self::from_pkcs8(pkcs8)
    }

    fn from_pkcs8(pkcs8: Vec<u8>) -> Result<Self> {
        let pkcs8 = Zeroizing::new(pkcs8);
        let kp = Ed25519KeyPair::from_pkcs8(&pkcs8).map_err(|_| "invalid device.key")?;
        let pub_bytes: [u8; 32] = kp
            .public_key()
            .as_ref()
            .try_into()
            .map_err(|_| "unexpected Ed25519 public key length")?;
        let d = digest::digest(&digest::SHA256, &pub_bytes);
        let id = DeviceId(format!("dev-{}", hex(&d.as_ref()[..16])));

        let mut x_seed = Zeroizing::new([0u8; 32]);
        hkdf::Salt::new(hkdf::HKDF_SHA256, b"mycelium device x25519")
            .extract(&pkcs8)
            .expand(&[b"x25519 static key"], HkdfLen(32))
            .and_then(|okm| okm.fill(x_seed.as_mut()))
            .map_err(|_| "cannot derive device X25519 key")?;
        let x_priv = aws_lc_rs::agreement::PrivateKey::from_private_key(
            &aws_lc_rs::agreement::X25519,
            x_seed.as_ref(),
        )
        .map_err(|_| "invalid X25519 key material")?;
        let x_pub_raw = x_priv
            .compute_public_key()
            .map_err(|_| "cannot compute X25519 public key")?;
        let x25519_pub: [u8; 32] = x_pub_raw
            .as_ref()
            .try_into()
            .map_err(|_| "unexpected X25519 public key length")?;

        Ok(Self {
            pkcs8: Arc::new(pkcs8),
            pub_bytes,
            x25519_priv: Arc::new(x_seed),
            x25519_pub,
            id,
        })
    }

    /// Load `<dir>/device.key` or create it atomically (mode 0600 on Unix).
    pub fn load_or_create(dir: &Path) -> Result<Self> {
        let path = dir.join(DEVICE_KEY_FILE);
        match std::fs::read(&path) {
            Ok(bytes) => Self::from_pkcs8(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let key = Self::generate()?;
                std::fs::create_dir_all(dir)?;
                write_atomic(dir, DEVICE_KEY_FILE, &key.pkcs8)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
                }
                Ok(key)
            }
            Err(e) => Err(format!("{}: {e}", path.display()).into()),
        }
    }

    /// Stable device id derived from the SHA-256 of this key's public key.
    pub fn device_id(&self) -> DeviceId {
        self.id.clone()
    }

    /// Raw 32-byte Ed25519 public key.
    pub fn public_key_bytes(&self) -> [u8; 32] {
        self.pub_bytes
    }

    /// Raw 32-byte X25519 public key for secret key wrapping.
    pub fn x25519_public_key(&self) -> [u8; 32] {
        self.x25519_pub
    }

    /// Perform static X25519 Diffie-Hellman against `peer_pub`, returning a
    /// zeroizing 32-byte shared secret.
    pub(crate) fn x25519_agree(&self, peer_pub: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>> {
        let priv_key = aws_lc_rs::agreement::PrivateKey::from_private_key(
            &aws_lc_rs::agreement::X25519,
            &self.x25519_priv[..],
        )
        .map_err(|_| "cannot load X25519 private key")?;
        let peer =
            aws_lc_rs::agreement::UnparsedPublicKey::new(&aws_lc_rs::agreement::X25519, peer_pub);
        aws_lc_rs::agreement::agree(&priv_key, peer, "x25519 agreement failed", |ss| {
            let mut out = Zeroizing::new([0u8; 32]);
            out.copy_from_slice(ss);
            Ok(out)
        })
        .map_err(|e| e.into())
    }

    /// DNS SAN embedded in cluster-secret certificates for this device.
    pub(crate) fn cert_san(&self) -> String {
        format!("{}{DEVICE_SAN_SUFFIX}", self.id.as_str())
    }
}

/// Extract a verified `DeviceId` from certificate DNS SANs, if present.
pub fn cert_device_id(cert_names: &[String]) -> Option<DeviceId> {
    cert_names.iter().find_map(|n| {
        n.to_ascii_lowercase()
            .strip_suffix(DEVICE_SAN_SUFFIX)
            .filter(|id| !id.is_empty())
            .map(|id| DeviceId(id.to_string()))
    })
}

// --------------------------------------------------- identity source / whois

/// Verified identity resolved for a connecting peer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerIdentity {
    pub user: User,
    pub device_name: String,
    pub device_kind: DeviceKind,
    pub platform: String,
}

/// Resolves who a connecting peer is, or refuses unrecognized peers.
pub trait IdentitySource: Send + Sync + 'static {
    fn identify(&self, addr: SocketAddr, cert_names: &[String]) -> Result<PeerIdentity>;
}

/// Result of a tailscaled `whois` lookup for an IP address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WhoisRecord {
    pub login: String,
    pub display_name: String,
    pub machine_name: String,
    pub os: String,
}

/// Tailscale `whois` backend (real tailscaled or a fake in tests).
pub trait WhoisClient: Send + Sync + 'static {
    fn whois(&self, ip: IpAddr) -> Result<Option<WhoisRecord>>;
}

/// Real `whois` lookup via the `tailscale` CLI (`tailscale whois --json <ip>`).
pub struct TailscaledWhois;

impl WhoisClient for TailscaledWhois {
    fn whois(&self, ip: IpAddr) -> Result<Option<WhoisRecord>> {
        let out = std::process::Command::new("tailscale")
            .args(["whois", "--json", &ip.to_string()])
            .output()
            .map_err(|e| format!("cannot run tailscale whois: {e}"))?;
        if !out.status.success() {
            return Ok(None);
        }
        let v: serde_json::Value = serde_json::from_slice(&out.stdout)?;
        let login = v["UserProfile"]["LoginName"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if login.is_empty() {
            return Ok(None);
        }
        let display_name = v["UserProfile"]["DisplayName"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(&login)
            .to_string();
        let machine_name = v["Node"]["ComputedName"]
            .as_str()
            .or_else(|| v["Node"]["Name"].as_str())
            .unwrap_or("unknown")
            .trim_end_matches('.')
            .to_string();
        let os = v["Node"]["Hostinfo"]["OS"]
            .as_str()
            .unwrap_or("unknown")
            .to_string();
        Ok(Some(WhoisRecord {
            login,
            display_name,
            machine_name,
            os,
        }))
    }
}

/// Identity source backed by a `WhoisClient` (tailscaled or fake).
/// Refuses any peer address that `whois` does not recognize.
pub struct TailnetIdentitySource<W: WhoisClient> {
    client: W,
}

impl<W: WhoisClient> TailnetIdentitySource<W> {
    pub fn new(client: W) -> Self {
        Self { client }
    }
}

fn kind_from_os(os: &str) -> DeviceKind {
    match os.to_ascii_lowercase().as_str() {
        "android" | "ios" => DeviceKind::Phone,
        "ipados" => DeviceKind::Tablet,
        "macos" => DeviceKind::Laptop,
        "linux" | "windows" => DeviceKind::Desktop,
        _ => DeviceKind::Server,
    }
}

impl<W: WhoisClient> IdentitySource for TailnetIdentitySource<W> {
    fn identify(&self, addr: SocketAddr, _cert_names: &[String]) -> Result<PeerIdentity> {
        let rec = self
            .client
            .whois(addr.ip())?
            .ok_or_else(|| format!("tailnet whois does not recognize {}", addr.ip()))?;
        Ok(PeerIdentity {
            user: User {
                colour: colour_for(&rec.login),
                id: UserId(rec.login),
                name: rec.display_name,
            },
            device_name: rec.machine_name,
            device_kind: kind_from_os(&rec.os),
            platform: rec.os,
        })
    }
}

// ------------------------------------------------ _identity stream & enroll

/// Events appended to the durable `_identity` stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IdentityEvent {
    RegisterUser(User),
    BindDevice(Device),
    RevokeDevice(DeviceId),
    EnrollmentRequested {
        code: String,
        device: Device,
        requested_ms: u64,
    },
    EnrollmentApproved {
        code: String,
        device_id: DeviceId,
        user: UserId,
        approved_by: DeviceId,
    },
}

/// Materialized view of the `_identity` stream.
#[derive(Clone, Debug, Default)]
pub struct IdentityRegistry {
    pub users: HashMap<UserId, User>,
    pub devices: HashMap<DeviceId, Device>,
    pub pending: HashMap<String, Device>,
}

impl IdentityRegistry {
    pub fn apply(&mut self, ev: IdentityEvent) {
        match ev {
            IdentityEvent::RegisterUser(u) => {
                self.users.insert(u.id.clone(), u);
            }
            IdentityEvent::BindDevice(d) => {
                self.users.entry(d.user.clone()).or_insert_with(|| User {
                    colour: colour_for(d.user.as_str()),
                    name: d.user.as_str().to_string(),
                    id: d.user.clone(),
                });
                self.devices.insert(d.id.clone(), d);
            }
            IdentityEvent::RevokeDevice(id) => {
                self.devices.remove(&id);
            }
            IdentityEvent::EnrollmentRequested { code, device, .. } => {
                self.pending.insert(code, device);
            }
            IdentityEvent::EnrollmentApproved {
                code,
                device_id,
                user,
                ..
            } => {
                if let Some(mut dev) = self.pending.remove(&code) {
                    if dev.id == device_id {
                        dev.user = user;
                        self.devices.insert(dev.id.clone(), dev);
                    }
                }
            }
        }
    }
}

/// Generate a random six-digit enrollment code (e.g. `"482913"`).
pub(crate) fn generate_enrollment_code() -> String {
    let mut bytes = [0u8; 4];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .expect("system randomness");
    let n = u32::from_be_bytes(bytes) % 1_000_000;
    format!("{n:06}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Client, Mycelium, Node};
    use std::sync::Mutex;

    struct FakeWhois {
        records: Mutex<HashMap<IpAddr, WhoisRecord>>,
    }

    impl FakeWhois {
        fn new(entries: Vec<(IpAddr, WhoisRecord)>) -> Self {
            Self {
                records: Mutex::new(entries.into_iter().collect()),
            }
        }
    }

    impl WhoisClient for FakeWhois {
        fn whois(&self, ip: IpAddr) -> Result<Option<WhoisRecord>> {
            Ok(self.records.lock().unwrap().get(&ip).cloned())
        }
    }

    fn free_addr() -> SocketAddr {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    }

    fn fresh_dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("mycelium-id-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn device_key_persists_and_derives_stable_id() {
        let dir = fresh_dir("key");
        let k1 = DeviceKey::load_or_create(&dir).unwrap();
        let k2 = DeviceKey::load_or_create(&dir).unwrap();
        assert_eq!(k1.device_id(), k2.device_id());
        assert_eq!(k1.public_key_bytes(), k2.public_key_bytes());
        assert!(k1.device_id().as_str().starts_with("dev-"));

        let san = k1.cert_san();
        assert_eq!(cert_device_id(&[san]), Some(k1.device_id()));
        assert_eq!(cert_device_id(&["other.node.mycelium".into()]), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tailnet_whois_identifies_two_people_and_refuses_strangers() {
        let alice_ip: IpAddr = "100.64.0.1".parse().unwrap();
        let bob_ip: IpAddr = "100.64.0.2".parse().unwrap();
        let stranger_ip: IpAddr = "100.64.0.99".parse().unwrap();

        let src = TailnetIdentitySource::new(FakeWhois::new(vec![
            (
                alice_ip,
                WhoisRecord {
                    login: "alice@example.com".into(),
                    display_name: "Alice".into(),
                    machine_name: "alice-laptop".into(),
                    os: "macos".into(),
                },
            ),
            (
                bob_ip,
                WhoisRecord {
                    login: "bob@example.com".into(),
                    display_name: "Bob".into(),
                    machine_name: "bob-phone".into(),
                    os: "android".into(),
                },
            ),
        ]));

        let a = src.identify(SocketAddr::new(alice_ip, 7777), &[]).unwrap();
        let b = src.identify(SocketAddr::new(bob_ip, 7777), &[]).unwrap();
        assert_eq!(a.user.id, UserId::from("alice@example.com"));
        assert_eq!(a.device_kind, DeviceKind::Laptop);
        assert_eq!(b.user.id, UserId::from("bob@example.com"));
        assert_eq!(b.device_kind, DeviceKind::Phone);
        assert_ne!(a.user.id, b.user.id);

        assert!(
            src.identify(SocketAddr::new(stranger_ip, 7777), &[])
                .is_err(),
            "unrecognized tailnet address must be refused"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn node_with_whois_source_admits_known_and_refuses_unknown() {
        let dir = fresh_dir("whois-node");
        let lo: IpAddr = "127.0.0.1".parse().unwrap();

        // 1. Node whose whois recognizes 127.0.0.1 -> client connects and works.
        let known = Arc::new(TailnetIdentitySource::new(FakeWhois::new(vec![(
            lo,
            WhoisRecord {
                login: "alice@tailnet".into(),
                display_name: "Alice".into(),
                machine_name: "workstation".into(),
                os: "linux".into(),
            },
        )])));
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .with_identity_source(known)
            .start()
            .await
            .unwrap();
        let c = Client::to(node.addr).connect().await.unwrap();
        assert_eq!(c.stream::<u64>("ok").len().await.unwrap(), 0);
        node.shutdown();

        // 2. Node whose whois knows nobody -> client request is refused.
        let dir2 = fresh_dir("whois-deny");
        let empty = Arc::new(TailnetIdentitySource::new(FakeWhois::new(vec![])));
        let node2 = Node::bind(free_addr())
            .with_data_dir(&dir2)
            .with_identity_source(empty)
            .start()
            .await
            .unwrap();
        let c2 = Client::to(node2.addr).connect().await.unwrap();
        let err = c2
            .stream::<u64>("denied")
            .len()
            .await
            .expect_err("unrecognized whois peer must be refused");
        assert!(
            err.to_string().contains("tailnet whois"),
            "unexpected error: {err}"
        );
        node2.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_people_device_keys_and_enrollment_flow() {
        let dir = fresh_dir("enroll");
        let secret = crate::new_secret();
        let node_key = DeviceKey::generate().unwrap();
        let node = Node::bind(free_addr())
            .with_secret(&secret)
            .with_device_key(node_key.clone())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let alice_key = DeviceKey::generate().unwrap();
        let alice_phone_key = DeviceKey::generate().unwrap();
        let bob_key = DeviceKey::generate().unwrap();

        let alice = Client::to(node.addr)
            .with_secret(&secret)
            .with_device_key(alice_key.clone())
            .connect()
            .await
            .unwrap();
        let alice_phone = Client::to(node.addr)
            .with_secret(&secret)
            .with_device_key(alice_phone_key.clone())
            .connect()
            .await
            .unwrap();
        let bob = Client::to(node.addr)
            .with_secret(&secret)
            .with_device_key(bob_key.clone())
            .connect()
            .await
            .unwrap();

        assert_eq!(alice.device_id(), alice_key.device_id());
        assert_eq!(alice_phone.device_id(), alice_phone_key.device_id());
        assert_eq!(bob.device_id(), bob_key.device_id());

        // Bootstrap Alice's laptop and Bob's desktop in `_identity`.
        alice
            .register_identity(
                User {
                    id: UserId::from("alice"),
                    name: "Alice".into(),
                    colour: colour_for("alice"),
                },
                "alice-laptop",
                DeviceKind::Laptop,
            )
            .await
            .unwrap();
        bob.register_identity(
            User {
                id: UserId::from("bob"),
                name: "Bob".into(),
                colour: colour_for("bob"),
            },
            "bob-desktop",
            DeviceKind::Desktop,
        )
        .await
        .unwrap();

        // Alice's phone requests enrollment -> gets a 6-digit code.
        let code = alice_phone
            .request_enrollment(UserId::from("alice"), "alice-phone", DeviceKind::Phone)
            .await
            .unwrap();
        assert_eq!(code.len(), 6);
        assert!(code.chars().all(|c| c.is_ascii_digit()));

        // Bob cannot approve Alice's device!
        assert!(
            bob.approve_device(&code).await.is_err(),
            "another person must not approve Alice's device"
        );

        // Alice's laptop approves her phone using the 6-digit code.
        let approved = alice.approve_device(&code).await.unwrap();
        assert_eq!(approved.id, alice_phone_key.device_id());
        assert_eq!(approved.user, UserId::from("alice"));
        assert_eq!(approved.kind, DeviceKind::Phone);

        // Every participant sees both users and all three bound devices.
        let users = bob.users().await.unwrap();
        let devices = bob.devices().await.unwrap();
        assert_eq!(users.len(), 2);
        assert_eq!(devices.len(), 3);
        assert!(devices
            .iter()
            .any(|d| d.id == alice_phone_key.device_id() && d.name == "alice-phone"));

        // Channel messages carry the cryptographic `DeviceId`.
        let mut rx = bob.channel::<String>("chat").subscribe().await.unwrap();
        alice
            .channel::<String>("chat")
            .publish(&"hi bob".into())
            .await
            .unwrap();
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ev,
            crate::ChannelEvent::Message(alice_key.device_id(), "hi bob".into())
        );

        // Revocation removes the device from active devices.
        alice
            .revoke_device(&alice_phone_key.device_id())
            .await
            .unwrap();
        let devices = alice.devices().await.unwrap();
        assert!(!devices.iter().any(|d| d.id == alice_phone_key.device_id()));

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn local_identity_works_in_memory() {
        let db = Mycelium::local();
        let dev = db
            .register_identity(
                User {
                    id: UserId::from("local"),
                    name: "Local User".into(),
                    colour: colour_for("local"),
                },
                "local-box",
                DeviceKind::Desktop,
            )
            .await
            .unwrap();
        assert_eq!(db.me().id, dev.id);
        assert_eq!(db.me().user, UserId::from("local"));
        assert_eq!(db.users().await.unwrap().len(), 1);
        assert_eq!(db.devices().await.unwrap().len(), 1);
    }
}
