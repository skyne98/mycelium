//! Sealed secrets (`db.secrets()`): each secret is encrypted with a fresh
//! random 32-byte data key using ChaCha20-Poly1305 (`ring`), and the data key
//! is wrapped per authorized reader device using ephemeral-static X25519
//! (`aws-lc-rs`) + HKDF-SHA256 + ChaCha20-Poly1305.
//!
//! Sealed envelopes live in the `_secrets` doc; plaintext is never logged,
//! never written to disk, and wiped from memory on drop (`zeroize`).

use crate::identity::{DeviceKey, UserId};
use crate::mesh::DeviceId;
use crate::{Mycelium, Result};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305};
use ring::hkdf;
use ring::rand::SecureRandom;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Deref;
use zeroize::Zeroizing;

pub(crate) const SECRETS_DOC: &str = "_secrets";

struct HkdfLen(usize);
impl hkdf::KeyType for HkdfLen {
    fn len(&self) -> usize {
        self.0
    }
}

/// Plaintext secret bytes that are redacted in `Debug` output and wiped from
/// memory on drop.
pub struct SecretBytes {
    inner: Zeroizing<Vec<u8>>,
}

impl SecretBytes {
    pub(crate) fn new(bytes: Vec<u8>) -> Self {
        Self {
            inner: Zeroizing::new(bytes),
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.inner
    }

    pub fn as_str(&self) -> Result<&str> {
        Ok(std::str::from_utf8(&self.inner)?)
    }
}

impl Deref for SecretBytes {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl AsRef<[u8]> for SecretBytes {
    fn as_ref(&self) -> &[u8] {
        &self.inner
    }
}

impl std::fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretBytes(<redacted>)")
    }
}

/// Who is allowed to decrypt a secret: a specific device or every bound device
/// belonging to a user.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Reader {
    Device(DeviceId),
    User(UserId),
}

impl From<DeviceId> for Reader {
    fn from(id: DeviceId) -> Self {
        Self::Device(id)
    }
}

impl From<UserId> for Reader {
    fn from(id: UserId) -> Self {
        Self::User(id)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct WrappedKey {
    device: DeviceId,
    ephemeral_pub: [u8; 32],
    nonce: [u8; 12],
    ciphertext: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
struct SealedEnvelope {
    version: u8,
    nonce: [u8; 12],
    ciphertext: Vec<u8>,
    wrapped: Vec<WrappedKey>,
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut out = [0u8; N];
    ring::rand::SystemRandom::new()
        .fill(&mut out)
        .map_err(|_| "no system randomness")?;
    Ok(out)
}

fn derive_kek(
    shared: &[u8; 32],
    ephem_pub: &[u8; 32],
    recipient_pub: &[u8; 32],
) -> Result<Zeroizing<[u8; 32]>> {
    let mut salt_bytes = [0u8; 64];
    salt_bytes[..32].copy_from_slice(ephem_pub);
    salt_bytes[32..].copy_from_slice(recipient_pub);
    let mut kek = Zeroizing::new([0u8; 32]);
    hkdf::Salt::new(hkdf::HKDF_SHA256, &salt_bytes)
        .extract(shared)
        .expand(&[b"mycelium-secret-wrap:v1"], HkdfLen(32))
        .and_then(|okm| okm.fill(kek.as_mut()))
        .map_err(|_| "cannot derive key-wrapping key")?;
    Ok(kek)
}

fn seal_chacha(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    let unbound = UnboundKey::new(&CHACHA20_POLY1305, key).map_err(|_| "invalid AEAD key")?;
    let aead = LessSafeKey::new(unbound);
    let mut buf = plaintext.to_vec();
    aead.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(*nonce),
        Aad::from(aad),
        &mut buf,
    )
    .map_err(|_| "secret encryption failed")?;
    Ok(buf)
}

fn open_chacha(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    let unbound = UnboundKey::new(&CHACHA20_POLY1305, key).map_err(|_| "invalid AEAD key")?;
    let aead = LessSafeKey::new(unbound);
    let mut buf = Zeroizing::new(ciphertext.to_vec());
    let pt_len = aead
        .open_in_place(
            Nonce::assume_unique_for_key(*nonce),
            Aad::from(aad),
            &mut buf,
        )
        .map_err(|_| "secret decryption failed")?
        .len();
    buf.truncate(pt_len);
    Ok(buf)
}

fn wrap_dek_for(dek: &[u8; 32], dev_id: &DeviceId, recipient_pub: &[u8; 32]) -> Result<WrappedKey> {
    let rng = aws_lc_rs::rand::SystemRandom::new();
    let ephem_priv =
        aws_lc_rs::agreement::EphemeralPrivateKey::generate(&aws_lc_rs::agreement::X25519, &rng)
            .map_err(|_| "cannot generate ephemeral X25519 key")?;
    let ephem_pub_raw = ephem_priv
        .compute_public_key()
        .map_err(|_| "cannot compute ephemeral X25519 public key")?;
    let ephemeral_pub: [u8; 32] = ephem_pub_raw
        .as_ref()
        .try_into()
        .map_err(|_| "unexpected X25519 public key length")?;
    let peer =
        aws_lc_rs::agreement::UnparsedPublicKey::new(&aws_lc_rs::agreement::X25519, recipient_pub);
    let shared: Zeroizing<[u8; 32]> =
        aws_lc_rs::agreement::agree_ephemeral(ephem_priv, peer, "x25519 wrap failed", |ss| {
            let mut out = Zeroizing::new([0u8; 32]);
            out.copy_from_slice(ss);
            Ok(out)
        })
        .map_err(|e| -> crate::Error { e.into() })?;
    let kek = derive_kek(&shared, &ephemeral_pub, recipient_pub)?;
    let nonce = random_bytes::<12>()?;
    let ciphertext = seal_chacha(&kek, &nonce, dev_id.as_str().as_bytes(), dek)?;
    Ok(WrappedKey {
        device: dev_id.clone(),
        ephemeral_pub,
        nonce,
        ciphertext,
    })
}

fn unwrap_dek(wk: &WrappedKey, key: &DeviceKey) -> Result<Zeroizing<[u8; 32]>> {
    let shared = key.x25519_agree(&wk.ephemeral_pub)?;
    let kek = derive_kek(&shared, &wk.ephemeral_pub, &key.x25519_public_key())?;
    let raw = open_chacha(
        &kek,
        &wk.nonce,
        key.device_id().as_str().as_bytes(),
        &wk.ciphertext,
    )?;
    if raw.len() != 32 {
        return Err("corrupt wrapped secret key".into());
    }
    let mut dek = Zeroizing::new([0u8; 32]);
    dek.copy_from_slice(&raw);
    Ok(dek)
}

/// Handle for storing and retrieving end-to-end sealed secrets (`db.secrets()`).
#[derive(Clone)]
pub struct Secrets {
    db: Mycelium,
}

impl Secrets {
    pub(crate) fn new(db: Mycelium) -> Self {
        Self { db }
    }

    async fn resolve_readers(
        &self,
        readers: impl IntoIterator<Item = Reader>,
    ) -> Result<BTreeMap<DeviceId, [u8; 32]>> {
        let reg = self.db.identity_registry().await?;
        let me = self.db.me();
        let mut all_devices = reg.devices;
        if me.encryption_key.is_some() {
            all_devices.entry(me.id.clone()).or_insert(me);
        }
        let mut targets = BTreeMap::new();
        for r in readers {
            match r {
                Reader::Device(id) => {
                    let dev = all_devices
                        .get(&id)
                        .ok_or_else(|| format!("unknown reader device {id}"))?;
                    let pk = dev
                        .encryption_key
                        .ok_or_else(|| format!("device {id} has no X25519 encryption key"))?;
                    targets.insert(id, pk);
                }
                Reader::User(uid) => {
                    let mut matched = false;
                    for dev in all_devices.values().filter(|d| d.user == uid) {
                        if let Some(pk) = dev.encryption_key {
                            targets.insert(dev.id.clone(), pk);
                            matched = true;
                        }
                    }
                    if !matched {
                        return Err(format!(
                            "no devices with encryption keys bound for user {uid}"
                        )
                        .into());
                    }
                }
            }
        }
        if targets.is_empty() {
            return Err("a secret needs at least one reader".into());
        }
        Ok(targets)
    }

    /// Seal `plaintext` under a fresh random data key wrapped for every device
    /// in `readers`, and store it in `_secrets`.
    pub async fn put(
        &self,
        name: &str,
        plaintext: &[u8],
        readers: impl IntoIterator<Item = Reader>,
    ) -> Result<()> {
        if name.is_empty() {
            return Err("a secret needs a name".into());
        }
        let targets = self.resolve_readers(readers).await?;
        let dek = Zeroizing::new(random_bytes::<32>()?);
        let nonce = random_bytes::<12>()?;
        let aad = format!("mycelium-secret:v1:{name}");
        let ciphertext = seal_chacha(&dek, &nonce, aad.as_bytes(), plaintext)?;

        let mut wrapped = Vec::with_capacity(targets.len());
        for (dev_id, pk) in targets {
            wrapped.push(wrap_dek_for(&dek, &dev_id, &pk)?);
        }
        let env = SealedEnvelope {
            version: 1,
            nonce,
            ciphertext,
            wrapped,
        };
        let doc = self.db.doc(SECRETS_DOC);
        doc.set(name, &env)?;
        doc.sync().await
    }

    /// Fetch and decrypt `name` using this device's `DeviceKey`.
    /// Returns `Ok(None)` if the secret does not exist, or `Err` if this device
    /// is not among its authorized readers.
    pub async fn get(&self, name: &str) -> Result<Option<SecretBytes>> {
        let doc = self.db.doc(SECRETS_DOC);
        let _ = doc.sync().await;
        let Some(env) = doc.get::<SealedEnvelope>(name) else {
            return Ok(None);
        };
        if env.version != 1 {
            return Err(format!("unsupported secret envelope version {}", env.version).into());
        }
        let key = self
            .db
            .device_key()
            .ok_or("this participant has no DeviceKey to decrypt secrets")?;
        let my_id = key.device_id();
        let wk = env
            .wrapped
            .iter()
            .find(|w| w.device == my_id)
            .ok_or_else(|| format!("device {my_id} is not authorized to read secret {name:?}"))?;
        let dek = unwrap_dek(wk, &key)?;
        let aad = format!("mycelium-secret:v1:{name}");
        let pt = open_chacha(&dek, &env.nonce, aad.as_bytes(), &env.ciphertext)?;
        Ok(Some(SecretBytes::new(pt.to_vec())))
    }

    /// Rotate `name` under a fresh random data key for `readers`. If
    /// `new_plaintext` is `None`, keeps the existing secret value (requires
    /// this device to currently be a reader).
    pub async fn rotate(
        &self,
        name: &str,
        new_plaintext: Option<&[u8]>,
        readers: impl IntoIterator<Item = Reader>,
    ) -> Result<()> {
        match new_plaintext {
            Some(pt) => self.put(name, pt, readers).await,
            None => {
                let current = self
                    .get(name)
                    .await?
                    .ok_or_else(|| format!("secret {name:?} not found"))?;
                self.put(name, current.as_bytes(), readers).await
            }
        }
    }

    /// Remove `name` from `_secrets`.
    pub async fn remove(&self, name: &str) -> Result<()> {
        let doc = self.db.doc(SECRETS_DOC);
        doc.remove(name)?;
        doc.sync().await
    }

    /// Names of all sealed secrets stored in `_secrets`.
    pub async fn list(&self) -> Result<Vec<String>> {
        let doc = self.db.doc(SECRETS_DOC);
        let _ = doc.sync().await;
        let mut names: Vec<String> = doc.entries_raw().into_keys().collect();
        names.sort();
        Ok(names)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{colour_for, DeviceKind, User};
    use crate::{Client, Node};
    use std::net::SocketAddr;
    use std::path::Path;

    fn free_addr() -> SocketAddr {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    }

    fn fresh_dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("mycelium-sec-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn dir_contains_bytes(dir: &Path, needle: &[u8]) -> bool {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return false;
        };
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                if dir_contains_bytes(&p, needle) {
                    return true;
                }
            } else if let Ok(data) = std::fs::read(&p) {
                if data.windows(needle.len()).any(|w| w == needle) {
                    return true;
                }
            }
        }
        false
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sealed_secrets_enforce_readers_rotate_and_never_hit_disk_in_plaintext() {
        let dir = fresh_dir("sealed");
        let cache_alice = fresh_dir("cache-alice");
        let cache_bob = fresh_dir("cache-bob");
        let node = Node::bind(free_addr())
            .with_device_key(DeviceKey::generate().unwrap())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let ka = DeviceKey::generate().unwrap();
        let kb = DeviceKey::generate().unwrap();
        let kc = DeviceKey::generate().unwrap();

        let alice = Client::to(node.addr)
            .with_device_key(ka.clone())
            .with_cache_dir(&cache_alice)
            .connect()
            .await
            .unwrap();
        let bob = Client::to(node.addr)
            .with_device_key(kb.clone())
            .with_cache_dir(&cache_bob)
            .connect()
            .await
            .unwrap();
        let charlie = Client::to(node.addr)
            .with_device_key(kc.clone())
            .connect()
            .await
            .unwrap();

        alice
            .register_identity(
                User {
                    id: UserId::from("alice"),
                    name: "Alice".into(),
                    colour: colour_for("alice"),
                },
                "alice-runner",
                DeviceKind::Desktop,
            )
            .await
            .unwrap();
        bob.register_identity(
            User {
                id: UserId::from("bob"),
                name: "Bob".into(),
                colour: colour_for("bob"),
            },
            "bob-laptop",
            DeviceKind::Laptop,
        )
        .await
        .unwrap();
        charlie
            .register_identity(
                User {
                    id: UserId::from("charlie"),
                    name: "Charlie".into(),
                    colour: colour_for("charlie"),
                },
                "charlie-phone",
                DeviceKind::Phone,
            )
            .await
            .unwrap();

        let plaintext = b"sk-ant-super-secret-api-key-987654321";

        // Alice seals the API key for Alice and Bob only (not Charlie).
        alice
            .secrets()
            .put(
                "anthropic_api_key",
                plaintext,
                [
                    Reader::Device(ka.device_id()),
                    Reader::User(UserId::from("bob")),
                ],
            )
            .await
            .unwrap();

        let got_a = alice
            .secrets()
            .get("anthropic_api_key")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_a.as_bytes(), plaintext);
        assert_eq!(format!("{got_a:?}"), "SecretBytes(<redacted>)");

        let got_b = bob
            .secrets()
            .get("anthropic_api_key")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_b.as_bytes(), plaintext);

        // Charlie is NOT among the readers and cannot decrypt.
        assert!(
            charlie.secrets().get("anthropic_api_key").await.is_err(),
            "unauthorized device must not decrypt secret"
        );

        // Rotate: revoke Bob, add Charlie, and update the key value.
        let rotated = b"sk-ant-rotated-secret-value-111222333";
        alice
            .secrets()
            .rotate(
                "anthropic_api_key",
                Some(rotated),
                [
                    Reader::Device(ka.device_id()),
                    Reader::Device(kc.device_id()),
                ],
            )
            .await
            .unwrap();

        assert_eq!(
            charlie
                .secrets()
                .get("anthropic_api_key")
                .await
                .unwrap()
                .unwrap()
                .as_bytes(),
            rotated
        );
        assert!(
            bob.secrets().get("anthropic_api_key").await.is_err(),
            "revoked reader must fail after rotation"
        );

        // Flush everything to disk and grep every data & cache directory: zero plaintext!
        drop(alice);
        drop(bob);
        drop(charlie);
        node.shutdown();
        for d in [&dir, &cache_alice, &cache_bob] {
            assert!(
                !dir_contains_bytes(d, plaintext),
                "original plaintext leaked to disk in {}",
                d.display()
            );
            assert!(
                !dir_contains_bytes(d, rotated),
                "rotated plaintext leaked to disk in {}",
                d.display()
            );
            let _ = std::fs::remove_dir_all(d);
        }
    }
}
