//! Mycelium: ordered streams and merged maps shared by every machine on a tailnet.
//!
//! ```text
//! let node = Mycelium::local();                        // or Client::to(addr).connect()
//! let chat = node.stream::<Msg>("chat");               // ordered log, linearizable
//! chat.append(&msg).await?;
//! let presence = node.map::<String, Status>("online"); // merged state, always writable
//! presence.set(&"laptop".into(), &Status::Up).await?;
//! ```
//!
//! Streams are replicated with Raft (PreVote, CheckQuorum, ReadIndex, client
//! sessions) and acknowledged only once a majority holds them on disk. Maps are
//! loro CRDTs: every node accepts writes, even when partitioned, and replicas
//! converge by push plus anti-entropy pull.
//!
//! Types are a local lens, not a wire contract. Every value carries an 8-byte
//! type fingerprint; entries that do not decode are skipped and counted
//! (`skipped()`), never fatal.
//!
//! Identity: with `Node::with_tls` every node serves a real certificate (for
//! example from `tailscale cert`) and presents it when it calls a peer, so
//! only members can vote or replicate, and `Node::allow` limits clients.
//! Without TLS everything must be on loopback, by construction.
//!
//! Membership changes one server at a time (`Node::join`, `Running::remove`),
//! the log is compacted into snapshots, and `Running::stop` hands leadership
//! over before leaving.

// The request handler's future is deep; older compilers need more room to
// prove it Send.
#![recursion_limit = "256"]

/// MYCELIUM_TRACE=1: elections, leadership changes and slow requests on stderr.
fn tracing() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("MYCELIUM_TRACE").is_some())
}

macro_rules! trace {
    ($($a:tt)*) => {
        if crate::tracing() {
            eprintln!("[mycelium] {}", format!($($a)*));
        }
    };
}

mod app;
mod channel;
mod docs;
#[cfg(any(test, feature = "fault-injection"))]
pub mod faults;
mod identity;
mod maps;
mod mesh;
mod mmap;
mod node;
mod pairing;
mod presence;
mod raft;
mod secrets;
mod tailnet;
mod transport;
mod wal;

pub use app::{App, app_port};
pub use channel::ChannelEvent;
pub use docs::{DocChange, TextDelta, TextOp};
pub use identity::{
    Device, DeviceKey, DeviceKind, IdentityEvent, IdentityRegistry, IdentitySource, PeerIdentity,
    TailnetIdentitySource, TailscaledWhois, User, UserId, WhoisClient, WhoisRecord, cert_device_id,
    colour_for,
};
pub use maps::MAX_MAP_NAME;
pub use mesh::{DeviceId, Route};
pub use pairing::{
    PAIRING_TTL, PairingGrant, accept_pairing, generate_pairing_code, local_pairing_grant,
    normalize_code, pairing_port, request_pairing,
};
pub use presence::{Activity, Cursor, Here, Presence};
pub use secrets::{Reader, SecretBytes, Secrets};
pub use tailnet::{tailnet_peers, tailnet_secret, tailnet_self};
pub use transport::{Error, Result, new_secret};

use bincode::config::standard;
use bytes::Bytes;
use channel::{ChannelHub, ChannelMode, RawChannelEvent, RawChannelRx, SubLease};
use docs::Docs;
use mesh::{Mesh, MeshHandler, MeshSubscription, PeerEntry, PeerInfo, RelayMode};
use node::Shared;
use quinn::{Connection, RecvStream, SendStream};
use serde::{Serialize, de::DeserializeOwned};
use std::future::Future;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use transport::{Blobs, parts};

const FP_LEN: usize = 8;

/// Raw bytes from a stream, fingerprint stripped.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Raw(pub Vec<u8>);

/// Another node in the cluster: where it listens, and the name on its certificate.
#[derive(Clone, Debug)]
pub struct Peer {
    pub addr: SocketAddr,
    pub name: Option<String>,
}

impl Peer {
    /// Unverified, loopback only.
    pub fn local(addr: SocketAddr) -> Self {
        Self { addr, name: None }
    }

    /// A node known by its address alone: on loopback, or anywhere in a
    /// cluster that shares a secret (`Node::with_secret`).
    pub fn new(addr: SocketAddr) -> Self {
        Self { addr, name: None }
    }

    /// A cluster-secret node reached through a local UDP relay at `relay_addr`
    /// (for example an embedded userspace Tailscale UDP bridge), whose TLS
    /// certificate is minted for `target_ip`.
    pub fn relayed(relay_addr: SocketAddr, target_ip: std::net::IpAddr) -> Self {
        Self {
            addr: relay_addr,
            name: Some(target_ip.to_string()),
        }
    }

    /// Verified against the system trust store under `name`.
    pub fn verified(addr: SocketAddr, name: impl Into<String>) -> Self {
        Self {
            addr,
            name: Some(name.into()),
        }
    }

    fn server_name(&self) -> &str {
        self.name.as_deref().unwrap_or("localhost")
    }
}

/// The default type tag: the type's name with every module path and space
/// removed, e.g. `Option<(u64, String)>`. So moving a type to another module
/// or crate, or building with another compiler, keeps its streams readable;
/// rustc only promises the path parts of `type_name`, not their spelling.
/// Two different types with the same name in one stream need `type_tag`.
fn type_tag<T>() -> String {
    let full = std::any::type_name::<T>();
    let mut out = String::with_capacity(full.len());
    let mut token = String::new();
    let flush = |token: &mut String, out: &mut String| {
        out.push_str(token.rsplit("::").next().unwrap_or_default());
        token.clear();
    };
    for c in full.chars() {
        if c.is_alphanumeric() || c == '_' || c == ':' {
            token.push(c);
        } else {
            flush(&mut token, &mut out);
            if !c.is_whitespace() {
                out.push(c);
            }
        }
    }
    flush(&mut token, &mut out);
    out
}

/// FNV-1a of a type tag: fully specified, so every build agrees.
fn fingerprint(tag: &str) -> u64 {
    tag.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ b as u64).wrapping_mul(0x100_0000_01b3)
    })
}

fn encode<T: Serialize>(fp: u64, v: &T) -> Result<Vec<u8>> {
    let mut out = fp.to_be_bytes().to_vec();
    bincode::serde::encode_into_std_write(v, &mut out, standard())?;
    Ok(out)
}

/// None means "written as another type", not "corrupt".
fn decode<T: DeserializeOwned>(fp: u64, bytes: &[u8]) -> Result<Option<T>> {
    if bytes.len() < FP_LEN || bytes[..FP_LEN] != fp.to_be_bytes() {
        return Ok(None);
    }
    let (v, _) = bincode::serde::decode_from_slice(&bytes[FP_LEN..], standard())?;
    Ok(Some(v))
}

fn key_text<K: Serialize>(key: &K) -> Result<String> {
    Ok(maps::hex(&bincode::serde::encode_to_vec(key, standard())?))
}

// -------------------------------------------------------------------- client

/// Lightweight handler for incoming peer-to-peer traffic on a mesh client.
/// Holds no strong reference to `MeshClient` so dropping the last `Mycelium`
/// handle tears down the endpoint cleanly.
struct ClientHandler {
    channels: Arc<ChannelHub>,
}

impl MeshHandler for ClientHandler {
    fn on_request(
        self: Arc<Self>,
        _conn: Connection,
        _names: Arc<Vec<String>>,
        role: u8,
        body: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
        Box::pin(async move {
            let reply = match role {
                mesh::MESH_PING => Ok(body),
                channel::CHAN_PUSH_MSG => self
                    .channels
                    .handle_reliable_batch(&body)
                    .map(|()| Vec::new()),
                mesh::MESH_RELAYED => {
                    let mut b = Blobs::new(&body);
                    (|| -> Result<Vec<u8>> {
                        let _origin = b.text()?;
                        let inner = *b.take()?.first().ok_or("mesh relayed without role")?;
                        let inner_body = b.take()?.to_vec();
                        if !mesh::mesh_relayable(inner) {
                            return Err(format!("request {inner} cannot be mesh-relayed").into());
                        }
                        match inner {
                            mesh::MESH_PING => Ok(inner_body),
                            channel::CHAN_PUSH_MSG => self
                                .channels
                                .handle_reliable_batch(&inner_body)
                                .map(|()| Vec::new()),
                            _ => Err(format!("unsupported client request {inner}").into()),
                        }
                    })()
                }
                _ => Err(format!("unsupported client request {role}").into()),
            };
            mesh::encode_reply(reply)
        })
    }

    fn on_subscribe(
        self: Arc<Self>,
        _conn: Connection,
        _names: Arc<Vec<String>>,
        role: u8,
        _body: Vec<u8>,
        mut send: SendStream,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
        Box::pin(async move {
            let frame = mesh::encode_reply(Err(format!("unsupported subscription {role}").into()));
            let _ = transport::put(&mut send, &frame).await;
            let _ = send.finish();
            Ok(())
        })
    }

    fn on_push(
        self: Arc<Self>,
        _conn: Connection,
        _names: Arc<Vec<String>>,
        role: u8,
        recv: RecvStream,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
        Box::pin(async move { self.channels.handle_push(None, role, recv).await })
    }

    fn on_datagram(
        self: Arc<Self>,
        _conn: Connection,
        _names: Arc<Vec<String>>,
        role: u8,
        body: Bytes,
    ) {
        self.channels.handle_datagram(role, body);
    }
}

/// A mesh participant that talks to any cluster node (moving to the next on
/// failure) and can also open routes to other mesh participants directly or
/// through a member.
struct MeshClient {
    mesh: Arc<Mesh>,
    channels: Arc<ChannelHub>,
    docs: Arc<Docs>,
    synced_docs: std::sync::Mutex<std::collections::HashSet<String>>,
    device_key: Option<DeviceKey>,
    local_device: std::sync::Mutex<Device>,
    server_name: String,
    targets: Vec<DeviceId>,
    /// Index into `targets` of the cluster node currently in use.
    at: std::sync::atomic::AtomicUsize,
}

impl Drop for MeshClient {
    fn drop(&mut self) {
        let _ = self.docs.flush();
        self.channels.shutdown();
        self.mesh.shutdown();
    }
}

impl MeshClient {
    async fn target_entry(&self) -> Result<(usize, Arc<PeerEntry>)> {
        let start = self.at.load(Ordering::Relaxed);
        let mut last: Error = "no address to connect to".into();
        for k in 0..self.targets.len() {
            let i = (start + k) % self.targets.len();
            let Some(entry) = self.mesh.peer(&self.targets[i]) else {
                continue;
            };
            // Long enough for a handshake on a loaded machine, short enough to
            // move on from a dead node quickly.
            match tokio::time::timeout(Duration::from_secs(5), self.mesh.conn(&entry)).await {
                Ok(Ok(_)) => {
                    self.at.store(i, Ordering::Relaxed);
                    return Ok((i, entry));
                }
                Ok(Err(e)) => last = e,
                Err(_) => last = format!("{} did not answer", entry.info.addr).into(),
            }
        }
        Err(last)
    }

    /// Forget a connection that failed, and advance to the next cluster node.
    fn drop_target(&self, i: usize) {
        if let Some(id) = self.targets.get(i) {
            self.mesh.drop_conn(id);
            let _ = self.at.compare_exchange(
                i,
                (i + 1) % self.targets.len(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    /// Retries lost connections, across every cluster node, until the deadline.
    async fn call(&self, role: u8, body: Vec<u8>) -> Result<Vec<u8>> {
        let deadline = Instant::now() + node::DEADLINE;
        loop {
            let attempt = match self.target_entry().await {
                Ok((i, entry)) => match self
                    .mesh
                    .request_direct(&entry, role, &body, node::DEADLINE + Duration::from_secs(2))
                    .await
                {
                    Ok(frame) => match node::reply(frame) {
                        // That node cannot serve this now (stopped, or no
                        // leader in reach); another may. Retries are safe.
                        Err(e) if e.is::<node::Unavailable>() => {
                            self.drop_target(i);
                            e
                        }
                        done => return done,
                    },
                    Err(e) => {
                        self.drop_target(i);
                        e
                    }
                },
                Err(e) => e,
            };
            if Instant::now() + Duration::from_millis(200) > deadline {
                return Err(attempt);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Opens a long-lived subscription stream on the active cluster node.
    async fn open(&self, role: u8, body: &[u8], acked: bool) -> Result<(usize, MeshSubscription)> {
        let (i, entry) = self.target_entry().await?;
        match self
            .mesh
            .open_subscribe(&entry, role, body, acked, node::DEADLINE)
            .await
        {
            Ok(sub) => Ok((i, sub)),
            Err(e) => {
                self.drop_target(i);
                Err(e)
            }
        }
    }

    /// A long-lived subscription that reconnects, to any cluster node, on failure.
    #[allow(clippy::too_many_arguments)]
    fn subscribe<T: Send + 'static>(
        self: Arc<Self>,
        role: u8,
        mut request: Vec<u8>,
        mut first: Option<(usize, MeshSubscription)>,
        acked: bool,
        mut next_request: impl FnMut(&T) -> Option<Vec<u8>> + Send + 'static,
        decode: impl Fn(&[u8]) -> Option<T> + Send + 'static,
    ) -> mpsc::Receiver<T> {
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let opened = match first.take() {
                    Some(o) => Ok(o),
                    None => self.open(role, &request, acked).await,
                };
                // `sub` holds both `send` and the idle-reaper subscription guard.
                if let Ok((i, mut sub)) = opened {
                    loop {
                        let frame = tokio::select! {
                            f = transport::get(&mut sub.recv) => f,
                            _ = tx.closed() => return,
                        };
                        let Ok(frame) = frame else {
                            self.drop_target(i);
                            break;
                        };
                        let Some(item) = decode(&frame) else { break };
                        if let Some(r) = next_request(&item) {
                            request = r;
                        }
                        if tx.send(item).await.is_err() {
                            return;
                        }
                    }
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    _ = tx.closed() => return,
                }
            }
        });
        rx
    }

    fn follow(
        self: Arc<Self>,
        name: String,
        from: u64,
        ephemeral: bool,
    ) -> mpsc::Receiver<(u64, Bytes)> {
        let req =
            move |n: &str, at: u64| parts(&[n.as_bytes(), &at.to_be_bytes(), &[ephemeral as u8]]);
        let first = req(&name, from);
        self.subscribe(
            node::FOLLOW,
            first,
            None,
            false,
            move |(idx, _): &(u64, Bytes)| Some(req(&name, idx + 1)),
            |frame| {
                let mut b = Blobs::new(frame);
                Some((b.u64().ok()?, Bytes::copy_from_slice(b.take().ok()?)))
            },
        )
    }

    /// Returns once the node is subscribed, so no change made after this
    /// returns can be missed.
    async fn map_watch(
        self: Arc<Self>,
        name: String,
    ) -> Result<mpsc::Receiver<(String, Option<Vec<u8>>)>> {
        let req = parts(&[name.as_bytes()]);
        let deadline = Instant::now() + node::DEADLINE;
        let first = loop {
            match self.open(node::MAP_WATCH, &req, true).await {
                Ok(o) => break o,
                Err(e) if Instant::now() + Duration::from_millis(200) > deadline => return Err(e),
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        };
        Ok(self.subscribe(
            node::MAP_WATCH,
            req,
            Some(first),
            true,
            |_| None,
            |frame| {
                let mut b = Blobs::new(frame);
                let key = b.text().ok()?;
                let present = b.take().ok()? == [1];
                let v = b.take().ok()?.to_vec();
                Some((key, present.then_some(v)))
            },
        ))
    }
    /// Like `map_watch`, but holds only a weak reference to `MeshClient` so an
    /// internal subscription registry watcher never prevents client drop.
    async fn map_watch_weak(
        self: &Arc<Self>,
        name: String,
    ) -> Result<mpsc::Receiver<(String, Option<Vec<u8>>)>> {
        let req = parts(&[name.as_bytes()]);
        let deadline = Instant::now() + node::DEADLINE;
        let first = loop {
            match self.open(node::MAP_WATCH, &req, true).await {
                Ok(o) => break o,
                Err(e) if Instant::now() + Duration::from_millis(200) > deadline => return Err(e),
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        };
        let weak = Arc::downgrade(self);
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            let mut first = Some(first);
            loop {
                let opened = match first.take() {
                    Some(o) => Ok(o),
                    None => match weak.upgrade() {
                        Some(c) => c.open(node::MAP_WATCH, &req, true).await,
                        None => return,
                    },
                };
                if let Ok((i, mut sub)) = opened {
                    loop {
                        let frame = tokio::select! {
                            f = transport::get(&mut sub.recv) => f,
                            _ = tx.closed() => return,
                        };
                        let Ok(frame) = frame else {
                            if let Some(c) = weak.upgrade() {
                                c.drop_target(i);
                            }
                            break;
                        };
                        let mut b = Blobs::new(&frame);
                        let Some(item) = (|| {
                            let key = b.text().ok()?;
                            let present = b.take().ok()? == [1];
                            let v = b.take().ok()?.to_vec();
                            Some((key, present.then_some(v)))
                        })() else {
                            break;
                        };
                        if tx.send(item).await.is_err() {
                            return;
                        }
                    }
                }
                if weak.strong_count() == 0 {
                    return;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    _ = tx.closed() => return,
                }
            }
        });
        Ok(rx)
    }

    /// Start (once per doc name) an interest-based `DOC_WATCH` background task
    /// that keeps this client's local Loro replica synced and survives node
    /// failover, pushing any local offline edits on reconnect.
    fn ensure_doc_sync(self: &Arc<Self>, name: &str) {
        {
            let mut synced = self.synced_docs.lock().unwrap_or_else(|e| e.into_inner());
            if !synced.insert(name.to_string()) {
                return;
            }
        }
        let weak = Arc::downgrade(self);
        let doc_name = name.to_string();
        tokio::spawn(async move {
            loop {
                let Some(c) = weak.upgrade() else { return };
                // Push any local offline edits first (best-effort).
                if let Ok(local_all) = c.docs.export_all(&doc_name) {
                    if !local_all.is_empty() {
                        let body = parts(&[doc_name.as_bytes(), &local_all, &[0]]);
                        let _ = c.call(docs::DOC_PUSH, body).await;
                    }
                }
                let vv = c.docs.version_vector(&doc_name);
                let req = parts(&[doc_name.as_bytes(), &vv]);
                let opened = c.open(docs::DOC_WATCH, &req, true).await;
                drop(c);
                if let Ok((i, mut sub)) = opened {
                    loop {
                        let Ok(frame) = transport::get(&mut sub.recv).await else {
                            if let Some(c) = weak.upgrade() {
                                c.drop_target(i);
                            }
                            break;
                        };
                        let Some(c) = weak.upgrade() else { return };
                        if c.docs.import(&doc_name, &frame).unwrap_or(false) {
                            let d = c.docs.clone();
                            tokio::task::spawn_blocking(move || {
                                let _ = d.flush();
                            });
                        }
                    }
                }
                if weak.strong_count() == 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
    }

    async fn sync_doc_now(&self, name: &str) -> Result<()> {
        let local = self.docs.export_all(name)?;
        if !local.is_empty() {
            let body = parts(&[name.as_bytes(), &local, &[0]]);
            self.call(docs::DOC_PUSH, body).await?;
        }
        let vv = self.docs.version_vector(name);
        let missing = self
            .call(docs::DOC_PULL, parts(&[name.as_bytes(), &vv]))
            .await?;
        if self.docs.import(name, &missing)? {
            let d = self.docs.clone();
            let _ = tokio::task::spawn_blocking(move || d.flush()).await;
        }
        Ok(())
    }
}

#[derive(Clone)]
enum Backend {
    Local(Arc<Shared>),
    Remote(Arc<MeshClient>),
}

enum WeakBackend {
    Local(std::sync::Weak<Shared>),
    Remote(std::sync::Weak<MeshClient>),
}

impl Backend {
    fn downgrade(&self) -> WeakBackend {
        match self {
            Backend::Local(s) => WeakBackend::Local(Arc::downgrade(s)),
            Backend::Remote(r) => WeakBackend::Remote(Arc::downgrade(r)),
        }
    }

    fn channels(&self) -> Arc<ChannelHub> {
        match self {
            Backend::Local(s) => s.channels(),
            Backend::Remote(r) => r.channels.clone(),
        }
    }

    fn docs(&self) -> Arc<Docs> {
        match self {
            Backend::Local(s) => s.docs(),
            Backend::Remote(r) => r.docs.clone(),
        }
    }

    fn doc_after_write(&self, name: &str, update: Vec<u8>) {
        match self {
            Backend::Local(s) => s.doc_share(name, update),
            Backend::Remote(r) => {
                r.ensure_doc_sync(name);
                let d = r.docs.clone();
                tokio::task::spawn_blocking(move || {
                    let _ = d.flush();
                });
                if !update.is_empty() {
                    let weak = Arc::downgrade(r);
                    let body = parts(&[name.as_bytes(), &update, &[0]]);
                    tokio::spawn(async move {
                        if let Some(c) = weak.upgrade() {
                            let _ = c.call(docs::DOC_PUSH, body).await;
                        }
                    });
                }
            }
        }
    }

    fn doc_ensure_watch(&self, name: &str) {
        if let Backend::Remote(r) = self {
            r.ensure_doc_sync(name);
        }
    }

    async fn doc_sync_now(&self, name: &str) -> Result<()> {
        match self {
            Backend::Local(_) => Ok(()),
            Backend::Remote(r) => {
                r.ensure_doc_sync(name);
                r.sync_doc_now(name).await
            }
        }
    }

    fn server_name(&self) -> String {
        match self {
            Backend::Local(s) => s.server_name(),
            Backend::Remote(r) => r.server_name.clone(),
        }
    }

    async fn map_watch_weak(
        &self,
        name: &str,
    ) -> Result<mpsc::Receiver<(String, Option<Vec<u8>>)>> {
        match self {
            Backend::Local(s) => Ok(s.map_watch(name.to_string())),
            Backend::Remote(r) => r.map_watch_weak(name.to_string()).await,
        }
    }
}

impl WeakBackend {
    fn upgrade(&self) -> Option<Backend> {
        match self {
            WeakBackend::Local(w) => w.upgrade().map(Backend::Local),
            WeakBackend::Remote(w) => w.upgrade().map(Backend::Remote),
        }
    }
}

impl Backend {
    async fn append(
        &self,
        ephemeral: bool,
        body: Vec<u8>,
        name: &str,
        payloads: &[&[u8]],
    ) -> Result<u64> {
        match self {
            Backend::Local(s) if ephemeral => Ok(s.append_ephemeral(
                name,
                payloads.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
            )),
            Backend::Local(s) => s.append(body, true).await,
            Backend::Remote(r) => {
                let wire = if ephemeral {
                    let mut pieces: Vec<&[u8]> = vec![name.as_bytes()];
                    pieces.extend_from_slice(payloads);
                    [&parts(&[&[1]])[..], &parts(&pieces)].concat()
                } else {
                    [&parts(&[&[0]])[..], &body].concat()
                };
                node::index(&r.call(node::APPEND, wire).await?)
            }
        }
    }

    async fn len(&self, name: &str, ephemeral: bool) -> Result<u64> {
        match self {
            Backend::Local(s) if ephemeral => Ok(s.ephemeral_len(name)),
            Backend::Local(s) => s.len(name).await,
            Backend::Remote(r) => node::index(
                &r.call(node::LEN, parts(&[name.as_bytes(), &[ephemeral as u8]]))
                    .await?,
            ),
        }
    }

    async fn first(&self, name: &str) -> Result<u64> {
        match self {
            Backend::Local(s) => s.first(name).await,
            Backend::Remote(r) => {
                node::index(&r.call(node::FIRST, parts(&[name.as_bytes()])).await?)
            }
        }
    }

    async fn trim(&self, name: &str, before: u64) -> Result<()> {
        match self {
            Backend::Local(s) => s.trim(name, before).await,
            Backend::Remote(r) => r
                .call(node::TRIM, parts(&[name.as_bytes(), &before.to_be_bytes()]))
                .await
                .map(drop),
        }
    }

    async fn follow(
        &self,
        name: &str,
        from: u64,
        ephemeral: bool,
    ) -> Result<mpsc::Receiver<(u64, Bytes)>> {
        match self {
            Backend::Local(s) if ephemeral => Ok(s.follow_ephemeral(name.to_string(), from)),
            Backend::Local(s) => Ok(s.follow(name.to_string(), from)),
            Backend::Remote(r) => {
                r.target_entry().await?;
                Ok(r.clone().follow(name.to_string(), from, ephemeral))
            }
        }
    }

    async fn map_set(&self, name: &str, key: &str, val: Vec<u8>) -> Result<()> {
        match self {
            Backend::Local(s) => s.map_set(name, key, val).await,
            Backend::Remote(r) => r
                .call(
                    node::MAP_SET,
                    parts(&[name.as_bytes(), key.as_bytes(), &val]),
                )
                .await
                .map(drop),
        }
    }

    async fn map_remove(&self, name: &str, key: &str) -> Result<()> {
        match self {
            Backend::Local(s) => s.map_remove(name, key).await,
            Backend::Remote(r) => r
                .call(node::MAP_REMOVE, parts(&[name.as_bytes(), key.as_bytes()]))
                .await
                .map(drop),
        }
    }

    async fn map_remove_many(&self, name: &str, keys: &[String]) -> Result<()> {
        match self {
            Backend::Local(s) => s.map_remove_many(name, keys).await,
            Backend::Remote(r) => {
                for key in keys {
                    r.call(node::MAP_REMOVE, parts(&[name.as_bytes(), key.as_bytes()]))
                        .await
                        .map(drop)?;
                }
                Ok(())
            }
        }
    }

    async fn map_compact(&self, name: &str) -> Result<()> {
        match self {
            Backend::Local(s) => s.map_compact(name).await,
            Backend::Remote(_) => Err("map compaction is local-only".into()),
        }
    }

    async fn map_get(&self, name: &str, key: &str) -> Result<Option<Vec<u8>>> {
        match self {
            Backend::Local(s) => Ok(s.map_get(name, key)),
            Backend::Remote(r) => {
                let out = r
                    .call(node::MAP_GET, parts(&[name.as_bytes(), key.as_bytes()]))
                    .await?;
                Ok(match out.split_first() {
                    Some((1, v)) => Some(v.to_vec()),
                    _ => None,
                })
            }
        }
    }

    async fn map_entries(&self, name: &str) -> Result<Vec<(String, Vec<u8>)>> {
        match self {
            Backend::Local(s) => Ok(s.map_entries(name)),
            Backend::Remote(r) => {
                let out = r.call(node::MAP_ENTRIES, parts(&[name.as_bytes()])).await?;
                let mut b = Blobs::new(&out);
                let mut v = Vec::new();
                while !b.is_empty() {
                    v.push((b.text()?, b.take()?.to_vec()));
                }
                Ok(v)
            }
        }
    }

    async fn map_keys(&self, name: &str) -> Result<Vec<String>> {
        match self {
            Backend::Local(s) => Ok(s.map_keys(name)),
            Backend::Remote(r) => {
                let out = r.call(node::MAP_KEYS, parts(&[name.as_bytes()])).await?;
                let mut b = Blobs::new(&out);
                let mut v = Vec::new();
                while !b.is_empty() {
                    v.push(b.text()?);
                }
                Ok(v)
            }
        }
    }

    async fn map_watch(&self, name: &str) -> Result<mpsc::Receiver<(String, Option<Vec<u8>>)>> {
        match self {
            Backend::Local(s) => Ok(s.map_watch(name.to_string())),
            Backend::Remote(r) => r.clone().map_watch(name.to_string()).await,
        }
    }

    async fn members(&self) -> Result<Vec<raft::Member>> {
        match self {
            Backend::Local(s) => Ok(s.members()),
            Backend::Remote(r) => node::decode_members(&r.call(node::MEMBERS, Vec::new()).await?),
        }
    }

    async fn status(&self) -> Result<Status> {
        match self {
            Backend::Local(s) => Ok(s.status()),
            Backend::Remote(r) => node::decode_status(&r.call(node::STATUS, Vec::new()).await?),
        }
    }
}

// ------------------------------------------------------------------ handles

/// How long a stream keeps entries. Applies to the whole stream once any
/// append carries it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Retention {
    /// Keep at most this many newest entries.
    pub keep_last: Option<u64>,
    /// Drop entries older than this, by the leader's clock.
    pub max_age: Option<Duration>,
}

/// An ordered log. Every node sees the same entries at the same indices.
///
/// Durable streams (the default) are replicated with Raft and survive any
/// minority of nodes failing. `ephemeral()` streams are ordered by the node
/// you are connected to, kept in its memory only, and gone when it restarts:
/// for presence pings, progress ticks and other data that is stale in seconds.
pub struct Stream<T> {
    name: String,
    fp: u64,
    db: Mycelium,
    skipped: Arc<AtomicU64>,
    ephemeral: bool,
    retention: raft::Retention,
    _t: PhantomData<fn() -> T>,
}

impl<T> Stream<T> {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Name the entry type explicitly, instead of by its Rust name: for a
    /// renamed type, or to keep two types called the same apart.
    pub fn type_tag(mut self, tag: &str) -> Self {
        self.fp = fingerprint(tag);
        self
    }

    /// Memory-only on the node this handle talks to: no consensus, no disk.
    pub fn ephemeral(mut self) -> Self {
        self.ephemeral = true;
        self
    }

    /// Bound the stream by count or age. Stored with the stream on the next append.
    pub fn retain(mut self, r: Retention) -> Self {
        self.retention = raft::Retention {
            keep_last: r.keep_last.unwrap_or(0),
            max_age_ms: r.max_age.map_or(0, |d| d.as_millis().max(1) as u64),
        };
        self
    }

    /// Entries a watcher skipped because they were written as another type.
    pub fn skipped(&self) -> u64 {
        self.skipped.load(Ordering::Relaxed)
    }

    /// Linearizable: includes every append acknowledged before the call.
    /// Counts trimmed entries too: it is the next index, not what is stored.
    pub async fn len(&self) -> Result<u64> {
        self.db.backend.len(&self.name, self.ephemeral).await
    }

    /// The first index still stored; everything before it was trimmed or expired.
    pub async fn first(&self) -> Result<u64> {
        if self.ephemeral {
            return Err("first() is for durable streams".into());
        }
        self.db.backend.first(&self.name).await
    }

    /// Drop every entry before `index`, on every node.
    pub async fn trim(&self, before: u64) -> Result<()> {
        if self.ephemeral {
            return Err("trim() is for durable streams".into());
        }
        self.db.backend.trim(&self.name, before).await
    }

    async fn push(&self, payloads: &[&[u8]]) -> Result<u64> {
        let seq = self.db.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let body = raft::append_body(&self.name, self.db.client, seq, self.retention, payloads);
        self.db
            .backend
            .append(self.ephemeral, body, &self.name, payloads)
            .await
    }

    pub async fn append_raw(&self, bytes: &[u8]) -> Result<u64> {
        let mut out = 0u64.to_be_bytes().to_vec();
        out.extend_from_slice(bytes);
        self.push(&[&out]).await
    }

    pub async fn watch_raw(&self, from: u64) -> Result<mpsc::Receiver<(u64, Raw)>> {
        let mut raw = self
            .db
            .backend
            .follow(&self.name, from, self.ephemeral)
            .await?;
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let next = tokio::select! {
                    r = raw.recv() => r,
                    _ = tx.closed() => None,
                };
                let Some((idx, bytes)) = next else { return };
                let body = bytes.get(FP_LEN..).unwrap_or(&bytes).to_vec();
                if tx.send((idx, Raw(body))).await.is_err() {
                    return;
                }
            }
        });
        Ok(rx)
    }
}

impl<T: Serialize + DeserializeOwned> Stream<T> {
    /// Durable: returns once a majority holds the entry on disk.
    pub async fn append(&self, value: &T) -> Result<u64> {
        self.push(&[&encode(self.fp, value)?]).await
    }

    /// One atomic, contiguous batch in one round trip.
    pub async fn append_many(&self, values: &[T]) -> Result<Vec<u64>> {
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let items = values
            .iter()
            .map(|v| encode(self.fp, v))
            .collect::<Result<Vec<_>>>()?;
        let refs: Vec<&[u8]> = items.iter().map(Vec::as_slice).collect();
        let first = self.push(&refs).await?;
        Ok((first..first + values.len() as u64).collect())
    }

    /// Every committed entry from `from` on, then new ones as they commit.
    /// Over the network it resumes after reconnecting, on any node. If
    /// entries were trimmed meanwhile it continues at the first one left.
    pub async fn watch(&self, from: u64) -> Result<mpsc::Receiver<(u64, T)>>
    where
        T: Send + 'static,
    {
        let mut raw = self
            .db
            .backend
            .follow(&self.name, from, self.ephemeral)
            .await?;
        let (tx, rx) = mpsc::channel(256);
        let (fp, skipped) = (self.fp, self.skipped.clone());
        tokio::spawn(async move {
            loop {
                let next = tokio::select! {
                    r = raw.recv() => r,
                    _ = tx.closed() => None,
                };
                let Some((idx, bytes)) = next else { return };
                match decode::<T>(fp, &bytes) {
                    Ok(Some(v)) => {
                        if tx.send((idx, v)).await.is_err() {
                            return;
                        }
                    }
                    _ => {
                        skipped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        });
        Ok(rx)
    }
}

/// Merged state: every node accepts writes, concurrent writes converge.
pub struct Map<K, V> {
    name: String,
    fp: u64,
    db: Mycelium,
    _t: PhantomData<fn() -> (K, V)>,
}

impl<K, V> Map<K, V> {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Name the value type explicitly, instead of by its Rust name: for a
    /// renamed type, or to keep two types called the same apart.
    pub fn type_tag(mut self, tag: &str) -> Self {
        self.fp = fingerprint(tag);
        self
    }
}

impl<K: Serialize + DeserializeOwned, V: Serialize + DeserializeOwned> Map<K, V> {
    /// Returns once the write is on this node's disk; peers get it by push now
    /// and by pull within a second, even after a partition heals.
    pub async fn set(&self, key: &K, value: &V) -> Result<()> {
        let v = encode(self.fp, value)?;
        self.db
            .backend
            .map_set(&self.name, &key_text(key)?, v)
            .await
    }

    pub async fn remove(&self, key: &K) -> Result<()> {
        self.db
            .backend
            .map_remove(&self.name, &key_text(key)?)
            .await
    }

    /// Removes every key with one edit and one flush to disk.
    pub async fn remove_many(&self, keys: &[K]) -> Result<()> {
        let keys: Vec<String> = keys.iter().map(key_text).collect::<Result<Vec<_>>>()?;
        self.db.backend.map_remove_many(&self.name, &keys).await
    }

    /// Drops this map's history, keeping only its current state. Local nodes
    /// only: peers' old versions are no longer mergeable afterwards.
    pub async fn compact(&self) -> Result<()> {
        self.db.backend.map_compact(&self.name).await
    }

    /// This replica's view. None also when the value was written as another type.
    pub async fn get(&self, key: &K) -> Result<Option<V>> {
        match self.db.backend.map_get(&self.name, &key_text(key)?).await? {
            Some(bytes) => decode::<V>(self.fp, &bytes),
            None => Ok(None),
        }
    }

    /// Every entry of this type, sorted by encoded key.
    pub async fn entries(&self) -> Result<Vec<(K, V)>> {
        let mut out = Vec::new();
        for (k, v) in self.db.backend.map_entries(&self.name).await? {
            let Some(kb) = maps::unhex(&k) else { continue };
            let (Ok((k, _)), Ok(Some(v))) = (
                bincode::serde::decode_from_slice::<K, _>(&kb, standard()),
                decode::<V>(self.fp, &v),
            ) else {
                continue;
            };
            out.push((k, v));
        }
        Ok(out)
    }

    /// Every key present in this map, sorted by encoded key, without cloning
    /// or decoding values.
    pub async fn keys(&self) -> Result<Vec<K>> {
        let mut out = Vec::new();
        for k in self.db.backend.map_keys(&self.name).await? {
            let Some(kb) = maps::unhex(&k) else { continue };
            let Ok((k, _)) = bincode::serde::decode_from_slice::<K, _>(&kb, standard()) else {
                continue;
            };
            out.push(k);
        }
        Ok(out)
    }

    /// Every change from now on, local or remote: (key, value, or None when
    /// removed). Changes may coalesce; the value is the latest at delivery.
    pub async fn watch(&self) -> Result<mpsc::Receiver<(K, Option<V>)>>
    where
        K: Send + 'static,
        V: Send + 'static,
    {
        let mut raw = self.db.backend.map_watch(&self.name).await?;
        let (tx, rx) = mpsc::channel(256);
        let fp = self.fp;
        tokio::spawn(async move {
            loop {
                let next = tokio::select! {
                    r = raw.recv() => r,
                    _ = tx.closed() => None,
                };
                let Some((k, v)) = next else { return };
                let Some(kb) = maps::unhex(&k) else { continue };
                let Ok((k, _)) = bincode::serde::decode_from_slice::<K, _>(&kb, standard()) else {
                    continue;
                };
                let v = match v {
                    Some(bytes) => match decode::<V>(fp, &bytes) {
                        Ok(Some(v)) => Some(v),
                        _ => continue,
                    },
                    None => None,
                };
                if tx.send((k, v)).await.is_err() {
                    return;
                }
            }
        });
        Ok(rx)
    }
}

// ------------------------------------------------------------------ channel

/// A live, non-persistent pub/sub channel over the mesh.
///
/// Reliable by default (FIFO per publisher; slow subscribers get
/// `ChannelEvent::Gap(n)` without slowing the publisher). Call `.latest()` for
/// datagram / latest-only semantics where only the newest value per publisher
/// is kept.
pub struct Channel<T> {
    name: String,
    fp: u64,
    db: Mycelium,
    mode: ChannelMode,
    capacity: usize,
    _t: PhantomData<fn() -> T>,
}

/// Active subscription to a `Channel<T>`. Dropping it unsubscribes and cancels
/// lease renewal immediately.
pub struct ChannelReceiver<T> {
    raw: RawChannelRx,
    fp: u64,
    _t: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> ChannelReceiver<T> {
    /// Receive the next event (`Message`, `Gap`, or `PublisherClosed`).
    /// Messages written with a different type tag are skipped.
    pub async fn recv(&mut self) -> Option<ChannelEvent<T>> {
        loop {
            match self.raw.recv().await? {
                RawChannelEvent::Message(from, bytes) => {
                    if let Ok(Some(v)) = decode::<T>(self.fp, &bytes) {
                        return Some(ChannelEvent::Message(from, v));
                    }
                }
                RawChannelEvent::Gap(n) => return Some(ChannelEvent::Gap(n)),
                RawChannelEvent::PublisherClosed(from) => {
                    return Some(ChannelEvent::PublisherClosed(from));
                }
            }
        }
    }
}

impl<T> Channel<T> {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Name the message type explicitly instead of by its Rust type name.
    pub fn type_tag(mut self, tag: &str) -> Self {
        self.fp = fingerprint(tag);
        self
    }

    /// Switch to latest-only delivery: QUIC datagrams up to ~1 KiB, or a
    /// drop-oldest stream for larger payloads; newest per publisher wins.
    pub fn latest(mut self) -> Self {
        self.mode = ChannelMode::Latest;
        self
    }

    /// Set the bounded queue capacity for reliable subscriptions before
    /// cutting off with `ChannelEvent::Gap`. Default: 256.
    pub fn capacity(mut self, cap: usize) -> Self {
        self.capacity = cap.max(1);
        self
    }
}

impl<T: Serialize + DeserializeOwned> Channel<T> {
    /// Publish a live value to all current subscribers. Nothing is stored.
    pub async fn publish(&self, value: &T) -> Result<()> {
        let mesh = self.db.mesh();
        let hub = self.db.backend.channels();
        if mesh.is_some() && !hub.is_subs_synced() {
            let backend = self.db.backend.clone();
            hub.ensure_subs_synced(async move {
                // Subscribe before reading entries so no update in between is missed.
                let rx = backend.map_watch_weak(channel::SUBS_MAP).await?;
                let entries = backend.map_entries(channel::SUBS_MAP).await?;
                Ok((entries, rx))
            })
            .await?;
        }
        let payload = Bytes::from(encode(self.fp, value)?);
        hub.publish(mesh.as_ref(), &self.name, self.mode, payload)
            .await
    }

    /// Subscribe to live messages on this channel. Returns once the
    /// subscription is registered in `_subs` (for networked participants).
    pub async fn subscribe(&self) -> Result<ChannelReceiver<T>> {
        let hub = self.db.backend.channels();
        let mesh = self.db.mesh();
        let extra_drop = if let Some(m) = mesh {
            let key = channel::sub_key(&self.name, &m.id, self.mode);
            let make_lease = {
                let channel = self.name.clone();
                let device = m.id.clone();
                let addr = m.addr;
                let server_name = self.db.backend.server_name();
                let mode = self.mode as u8;
                move || {
                    SubLease {
                        channel: channel.clone(),
                        device: device.clone(),
                        addr,
                        server_name: server_name.clone(),
                        mode,
                        expires_ms: channel::now_ms() + channel::LEASE_TTL.as_millis() as u64,
                    }
                    .encode()
                }
            };
            self.db
                .backend
                .map_set(channel::SUBS_MAP, &key, make_lease())
                .await?;

            let (unsub_tx, mut unsub_rx) = tokio::sync::oneshot::channel::<()>();
            let weak = self.db.backend.downgrade();
            let mut stop = hub.stop_rx();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut unsub_rx => {
                            if let Some(b) = weak.upgrade() {
                                let _ = b.map_remove(channel::SUBS_MAP, &key).await;
                            }
                            return;
                        }
                        _ = stop.changed() => return,
                        _ = tokio::time::sleep(channel::LEASE_RENEW) => {
                            let Some(b) = weak.upgrade() else { return };
                            let _ = b.map_set(channel::SUBS_MAP, &key, make_lease()).await;
                        }
                    }
                }
            });
            Some(Box::new(move || {
                let _ = unsub_tx.send(());
            }) as Box<dyn FnOnce() + Send>)
        } else {
            None
        };

        let raw = hub.subscribe_local(self.name.clone(), self.mode, self.capacity, extra_drop);
        Ok(ChannelReceiver {
            raw,
            fp: self.fp,
            _t: PhantomData,
        })
    }
}

// -------------------------------------------------------- local-first docs

/// Collaborative CRDT text document (`db.text(name)`).
/// Reads are immediate from the local Loro replica; writes apply locally and
/// sync in the background.
pub struct Text {
    name: String,
    db: Mycelium,
}

impl Text {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn insert(&self, pos: usize, s: &str) -> Result<()> {
        let up = self
            .db
            .backend
            .docs()
            .text_insert(&self.name, pos, s, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn delete(&self, pos: usize, len: usize) -> Result<()> {
        let up = self
            .db
            .backend
            .docs()
            .text_delete(&self.name, pos, len, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn splice(&self, pos: usize, len: usize, s: &str) -> Result<()> {
        let up =
            self.db
                .backend
                .docs()
                .text_splice(&self.name, pos, len, s, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    /// Immediate read from the local replica.
    pub fn get(&self) -> String {
        self.db.backend.docs().text_get(&self.name)
    }

    pub fn len(&self) -> usize {
        self.get().chars().count()
    }

    pub fn is_empty(&self) -> bool {
        self.get().is_empty()
    }

    pub fn writer(&self) -> Option<DeviceId> {
        self.db.backend.docs().writer(&self.name, "t")
    }

    /// Explicitly push local edits and pull missing updates from the cluster.
    pub async fn sync(&self) -> Result<()> {
        self.db.backend.doc_sync_now(&self.name).await
    }

    /// Watch text changes as `TextDelta { text, ops }`, surviving node failover.
    pub fn watch(&self) -> mpsc::Receiver<TextDelta> {
        self.db.backend.doc_ensure_watch(&self.name);
        let docs = self.db.backend.docs();
        let name = self.name.clone();
        let mut sub = docs.subscribe_updates();
        let mut prev = docs.text_get(&name);
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = sub.recv() => r,
                    _ = tx.closed() => return,
                };
                match ev {
                    Ok((n, _)) if n == name => {}
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
                let next = docs.text_get(&name);
                if next != prev {
                    let ops = docs::diff_text(&prev, &next);
                    prev = next.clone();
                    if tx.send(TextDelta { text: next, ops }).await.is_err() {
                        return;
                    }
                }
            }
        });
        rx
    }
}

/// Collaborative CRDT list (`db.list::<T>(name)`).
pub struct List<T> {
    name: String,
    fp: u64,
    db: Mycelium,
    _t: PhantomData<fn() -> T>,
}

impl<T> List<T> {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn type_tag(mut self, tag: &str) -> Self {
        self.fp = fingerprint(tag);
        self
    }

    pub fn writer(&self) -> Option<DeviceId> {
        self.db.backend.docs().writer(&self.name, "l")
    }

    pub async fn sync(&self) -> Result<()> {
        self.db.backend.doc_sync_now(&self.name).await
    }
}

impl<T: Serialize + DeserializeOwned> List<T> {
    pub fn push(&self, value: &T) -> Result<()> {
        let up = self.db.backend.docs().list_push(
            &self.name,
            encode(self.fp, value)?,
            &self.db.device_id(),
        )?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn insert(&self, idx: usize, value: &T) -> Result<()> {
        let up = self.db.backend.docs().list_insert(
            &self.name,
            idx,
            encode(self.fp, value)?,
            &self.db.device_id(),
        )?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn remove(&self, idx: usize) -> Result<()> {
        let up = self
            .db
            .backend
            .docs()
            .list_remove(&self.name, idx, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn items(&self) -> Vec<T> {
        self.db
            .backend
            .docs()
            .list_items(&self.name)
            .into_iter()
            .filter_map(|b| decode::<T>(self.fp, &b).ok().flatten())
            .collect()
    }

    pub fn get(&self, idx: usize) -> Option<T> {
        self.items().into_iter().nth(idx)
    }

    pub fn len(&self) -> usize {
        self.items().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn watch(&self) -> mpsc::Receiver<Vec<T>>
    where
        T: PartialEq + Send + 'static,
    {
        self.db.backend.doc_ensure_watch(&self.name);
        let docs = self.db.backend.docs();
        let name = self.name.clone();
        let fp = self.fp;
        let mut sub = docs.subscribe_updates();
        let decode_all = move |d: &Docs| -> Vec<T> {
            d.list_items(&name)
                .into_iter()
                .filter_map(|b| decode::<T>(fp, &b).ok().flatten())
                .collect()
        };
        let mut prev = decode_all(&docs);
        let watch_name = self.name.clone();
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = sub.recv() => r,
                    _ = tx.closed() => return,
                };
                match ev {
                    Ok((n, _)) if n == watch_name => {}
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
                let next = decode_all(&docs);
                if next != prev {
                    prev = docs
                        .list_items(&watch_name)
                        .into_iter()
                        .filter_map(|b| decode::<T>(fp, &b).ok().flatten())
                        .collect();
                    if tx.send(next).await.is_err() {
                        return;
                    }
                }
            }
        });
        rx
    }
}

/// Collaborative CRDT counter (`db.counter(name)`).
pub struct Counter {
    name: String,
    db: Mycelium,
}

impl Counter {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn inc(&self, delta: i64) -> Result<()> {
        let up = self
            .db
            .backend
            .docs()
            .counter_inc(&self.name, delta, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn dec(&self, delta: i64) -> Result<()> {
        self.inc(-delta)
    }

    pub fn value(&self) -> i64 {
        self.db.backend.docs().counter_value(&self.name)
    }

    pub fn writer(&self) -> Option<DeviceId> {
        self.db.backend.docs().writer(&self.name, "c")
    }

    pub async fn sync(&self) -> Result<()> {
        self.db.backend.doc_sync_now(&self.name).await
    }

    pub fn watch(&self) -> mpsc::Receiver<i64> {
        self.db.backend.doc_ensure_watch(&self.name);
        let docs = self.db.backend.docs();
        let name = self.name.clone();
        let mut sub = docs.subscribe_updates();
        let mut prev = docs.counter_value(&name);
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = sub.recv() => r,
                    _ = tx.closed() => return,
                };
                match ev {
                    Ok((n, _)) if n == name => {}
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
                let next = docs.counter_value(&name);
                if next != prev {
                    prev = next;
                    if tx.send(next).await.is_err() {
                        return;
                    }
                }
            }
        });
        rx
    }
}

/// Local-first structured Loro document (`db.doc(name)`) supporting typed keys,
/// nested maps and text, per-key writer tracking, and failover-safe watches
/// that diff local state to catch missed updates and deletions.
pub struct Doc {
    name: String,
    db: Mycelium,
}

impl Doc {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn set<V: Serialize>(&self, key: &str, value: &V) -> Result<()> {
        let fp = fingerprint(&type_tag::<V>());
        self.set_raw(key, encode(fp, value)?)
    }

    pub fn get<V: DeserializeOwned>(&self, key: &str) -> Option<V> {
        let fp = fingerprint(&type_tag::<V>());
        let bytes = self.get_raw(key)?;
        decode::<V>(fp, &bytes).ok().flatten()
    }

    pub fn set_raw(&self, key: &str, val: Vec<u8>) -> Result<()> {
        let up = self
            .db
            .backend
            .docs()
            .map_set(&self.name, key, val, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn remove(&self, key: &str) -> Result<()> {
        let up = self
            .db
            .backend
            .docs()
            .map_remove(&self.name, key, &self.db.device_id())?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn get_raw(&self, key: &str) -> Option<Vec<u8>> {
        self.db.backend.docs().map_get(&self.name, key)
    }

    pub fn entries_raw(&self) -> std::collections::HashMap<String, Vec<u8>> {
        self.db.backend.docs().map_entries(&self.name)
    }

    pub fn set_nested<V: Serialize>(&self, sub_map: &str, key: &str, value: &V) -> Result<()> {
        let fp = fingerprint(&type_tag::<V>());
        let up = self.db.backend.docs().nested_map_set(
            &self.name,
            sub_map,
            key,
            encode(fp, value)?,
            &self.db.device_id(),
        )?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn get_nested<V: DeserializeOwned>(&self, sub_map: &str, key: &str) -> Option<V> {
        let fp = fingerprint(&type_tag::<V>());
        let bytes = self
            .db
            .backend
            .docs()
            .nested_map_get(&self.name, sub_map, key)?;
        decode::<V>(fp, &bytes).ok().flatten()
    }

    pub fn insert_nested_text(&self, field: &str, pos: usize, s: &str) -> Result<()> {
        let up = self.db.backend.docs().nested_text_insert(
            &self.name,
            field,
            pos,
            s,
            &self.db.device_id(),
        )?;
        self.db.backend.doc_after_write(&self.name, up);
        Ok(())
    }

    pub fn get_nested_text(&self, field: &str) -> String {
        self.db.backend.docs().nested_text_get(&self.name, field)
    }

    /// The `DeviceId` that last wrote `key` (or `"sub_map/key"` for nested maps).
    pub fn writer(&self, key: &str) -> Option<DeviceId> {
        self.db.backend.docs().writer(&self.name, key)
    }

    pub async fn sync(&self) -> Result<()> {
        self.db.backend.doc_sync_now(&self.name).await
    }

    /// Watch top-level key changes and deletions. On reconnect/failover, the
    /// local replica imports missed updates and diffs against the previous
    /// snapshot, so missed deletions are emitted too.
    pub fn watch(&self) -> mpsc::Receiver<DocChange> {
        self.db.backend.doc_ensure_watch(&self.name);
        let docs = self.db.backend.docs();
        let name = self.name.clone();
        let mut sub = docs.subscribe_updates();
        let mut prev = docs.map_entries(&name);
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = sub.recv() => r,
                    _ = tx.closed() => return,
                };
                match ev {
                    Ok((n, _)) if n == name => {}
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
                let after = docs.map_entries(&name);
                let mut keys: Vec<String> = prev
                    .keys()
                    .chain(after.keys())
                    .filter(|k| prev.get(*k) != after.get(*k))
                    .cloned()
                    .collect();
                keys.sort();
                keys.dedup();
                for k in keys {
                    let change = DocChange {
                        value: after.get(&k).cloned(),
                        writer: docs.writer(&name, &k),
                        key: k,
                    };
                    if tx.send(change).await.is_err() {
                        return;
                    }
                }
                prev = after;
            }
        });
        rx
    }
}

// ------------------------------------------------------------------- facade

/// A handle to a node: in this process, or over the network.
#[derive(Clone)]
pub struct Mycelium {
    backend: Backend,
    /// Names this handle's writes, so a retried append lands once.
    client: u64,
    seq: Arc<AtomicU64>,
}

impl Mycelium {
    fn with(backend: Backend) -> Self {
        Self {
            backend,
            client: raft::random_u64(),
            seq: Arc::new(AtomicU64::new(0)),
        }
    }

    /// One process, in memory, no sockets.
    pub fn local() -> Self {
        Self::with(Backend::Local(Shared::memory()))
    }

    /// One process, durable on disk, no sockets or ports. What is written
    /// here survives a restart and can be read by another handle later.
    pub fn local_at(dir: impl Into<PathBuf>) -> Result<Self> {
        Ok(Self::with(Backend::Local(node::local_on_disk(
            &dir.into(),
        )?)))
    }

    /// Serve a standalone node on `addr` (loopback without TLS) until the process ends.
    pub async fn serve(addr: SocketAddr) -> Result<()> {
        Node::bind(addr).serve().await
    }

    /// Connect to a node on loopback.
    pub async fn join(addr: SocketAddr) -> Result<Self> {
        Client::to(addr).connect().await
    }

    pub fn stream<T: Serialize + DeserializeOwned>(&self, name: &str) -> Stream<T> {
        Stream {
            name: name.to_string(),
            fp: fingerprint(&type_tag::<T>()),
            db: self.clone(),
            skipped: Arc::new(AtomicU64::new(0)),
            ephemeral: false,
            retention: raft::Retention::default(),
            _t: PhantomData,
        }
    }

    pub fn map<K: Serialize, V: Serialize + DeserializeOwned>(&self, name: &str) -> Map<K, V> {
        Map {
            name: name.to_string(),
            fp: fingerprint(&type_tag::<V>()),
            db: self.clone(),
            _t: PhantomData,
        }
    }

    pub fn channel<T: Serialize + DeserializeOwned>(&self, name: &str) -> Channel<T> {
        Channel {
            name: name.to_string(),
            fp: fingerprint(&type_tag::<T>()),
            db: self.clone(),
            mode: ChannelMode::Reliable,
            capacity: channel::DEFAULT_CAPACITY,
            _t: PhantomData,
        }
    }

    /// Presence handle for advertising activity, watching online peers, and
    /// sharing 120 Hz rate-limited cursors.
    pub fn presence(&self) -> Presence {
        Presence::new(self.clone())
    }

    /// Local-first collaborative CRDT text document.
    pub fn text(&self, name: &str) -> Text {
        self.backend.doc_ensure_watch(name);
        Text {
            name: name.to_string(),
            db: self.clone(),
        }
    }

    /// Local-first collaborative CRDT list.
    pub fn list<T: Serialize + DeserializeOwned>(&self, name: &str) -> List<T> {
        self.backend.doc_ensure_watch(name);
        List {
            name: name.to_string(),
            fp: fingerprint(&type_tag::<T>()),
            db: self.clone(),
            _t: PhantomData,
        }
    }

    /// Local-first collaborative CRDT counter.
    pub fn counter(&self, name: &str) -> Counter {
        self.backend.doc_ensure_watch(name);
        Counter {
            name: name.to_string(),
            db: self.clone(),
        }
    }

    /// Local-first structured CRDT document (typed keys, nested maps/text,
    /// writer attribution, and failover-safe watches).
    pub fn doc(&self, name: &str) -> Doc {
        self.backend.doc_ensure_watch(name);
        Doc {
            name: name.to_string(),
            db: self.clone(),
        }
    }

    /// End-to-end sealed secrets (`put`, `get`, `rotate`, `remove`, `list`),
    /// wrapped per reader device via X25519 + ChaCha20-Poly1305.
    pub fn secrets(&self) -> Secrets {
        Secrets::new(self.clone())
    }

    /// The cluster's members, as the node you talk to sees them.
    pub async fn members(&self) -> Result<Vec<Member>> {
        Ok(self
            .backend
            .members()
            .await?
            .into_iter()
            .map(Member::from)
            .collect())
    }

    /// The status of the node this handle talks to. Ask a leader for every
    /// member's lag; a follower knows only its own progress.
    pub async fn status(&self) -> Result<Status> {
        self.backend.status().await
    }

    fn mesh(&self) -> Option<Arc<Mesh>> {
        match &self.backend {
            Backend::Local(s) => s.mesh(),
            Backend::Remote(r) => Some(r.mesh.clone()),
        }
    }

    /// This participant's device id on the mesh.
    pub fn device_id(&self) -> DeviceId {
        match &self.backend {
            Backend::Local(s) => s.id.clone(),
            Backend::Remote(r) => r.mesh.id.clone(),
        }
    }

    /// This participant's own `Device` record.
    pub fn me(&self) -> Device {
        match &self.backend {
            Backend::Local(s) => s.local_device(),
            Backend::Remote(r) => r
                .local_device
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        }
    }

    /// This participant's `DeviceKey`, if configured.
    pub fn device_key(&self) -> Option<DeviceKey> {
        match &self.backend {
            Backend::Local(s) => s.device_key(),
            Backend::Remote(r) => r.device_key.clone(),
        }
    }

    fn set_me(&self, dev: Device) {
        match &self.backend {
            Backend::Local(s) => s.set_local_device(dev),
            Backend::Remote(r) => {
                *r.local_device.lock().unwrap_or_else(|e| e.into_inner()) = dev;
            }
        }
    }

    /// Replay the durable `_identity` stream up to its current linearizable
    /// length to reconstruct all registered users, devices, and pending
    /// enrollments.
    pub async fn identity_registry(&self) -> Result<IdentityRegistry> {
        let s = self.stream::<IdentityEvent>(identity::IDENTITY_STREAM);
        let len = s.len().await?;
        let mut reg = IdentityRegistry::default();
        if len == 0 {
            return Ok(reg);
        }
        let mut rx = s.watch(0).await?;
        loop {
            let Some((idx, ev)) = rx.recv().await else {
                break;
            };
            reg.apply(ev);
            if idx + 1 >= len {
                break;
            }
        }
        Ok(reg)
    }

    /// All devices bound in `_identity`, sorted by device id.
    pub async fn devices(&self) -> Result<Vec<Device>> {
        let reg = self.identity_registry().await?;
        let mut out: Vec<Device> = reg.devices.into_values().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(out)
    }

    /// All users registered in `_identity`, sorted by user id.
    pub async fn users(&self) -> Result<Vec<User>> {
        let reg = self.identity_registry().await?;
        let mut out: Vec<User> = reg.users.into_values().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(out)
    }

    /// Register `user` and bind this device in `_identity`, updating `me()`.
    pub async fn register_identity(
        &self,
        user: User,
        device_name: &str,
        kind: DeviceKind,
    ) -> Result<Device> {
        let dev = Device {
            id: self.device_id(),
            user: user.id.clone(),
            name: device_name.to_string(),
            kind,
            platform: identity::current_platform(),
            encryption_key: self.device_key().map(|k| k.x25519_public_key()),
        };
        let s = self.stream::<IdentityEvent>(identity::IDENTITY_STREAM);
        s.append_many(&[
            IdentityEvent::RegisterUser(user),
            IdentityEvent::BindDevice(dev.clone()),
        ])
        .await?;
        self.set_me(dev.clone());
        Ok(dev)
    }

    /// Request enrollment for this device under `user`, returning a six-digit
    /// code for an existing device of the same person to approve via
    /// `approve_device` (or `myc devices approve <code>`).
    pub async fn request_enrollment(
        &self,
        user: UserId,
        device_name: &str,
        kind: DeviceKind,
    ) -> Result<String> {
        let code = identity::generate_enrollment_code();
        let dev = Device {
            id: self.device_id(),
            user,
            name: device_name.to_string(),
            kind,
            platform: identity::current_platform(),
            encryption_key: self.device_key().map(|k| k.x25519_public_key()),
        };
        self.stream::<IdentityEvent>(identity::IDENTITY_STREAM)
            .append(&IdentityEvent::EnrollmentRequested {
                code: code.clone(),
                device: dev.clone(),
                requested_ms: channel::now_ms(),
            })
            .await?;
        self.set_me(dev);
        Ok(code)
    }

    /// Approve a pending six-digit enrollment code from an existing device of
    /// the same user, binding the new device in `_identity`.
    pub async fn approve_device(&self, code: &str) -> Result<Device> {
        let code = code.trim();
        let reg = self.identity_registry().await?;
        let pending = reg
            .pending
            .get(code)
            .cloned()
            .ok_or_else(|| format!("no pending enrollment for code {code}"))?;
        let approver = self.me();
        let approver_user = reg
            .devices
            .get(&approver.id)
            .map(|d| d.user.clone())
            .unwrap_or(approver.user);
        if approver_user != pending.user {
            return Err(format!(
                "device {} belongs to {}, not {}",
                pending.id, pending.user, approver_user
            )
            .into());
        }
        let s = self.stream::<IdentityEvent>(identity::IDENTITY_STREAM);
        s.append_many(&[
            IdentityEvent::EnrollmentApproved {
                code: code.to_string(),
                device_id: pending.id.clone(),
                user: pending.user.clone(),
                approved_by: approver.id,
            },
            IdentityEvent::BindDevice(pending.clone()),
        ])
        .await?;
        Ok(pending)
    }

    /// Revoke a bound device in `_identity`.
    pub async fn revoke_device(&self, id: &DeviceId) -> Result<()> {
        self.stream::<IdentityEvent>(identity::IDENTITY_STREAM)
            .append(&IdentityEvent::RevokeDevice(id.clone()))
            .await?;
        Ok(())
    }

    /// This participant's listening address on the mesh, if networked.
    pub fn addr(&self) -> Option<SocketAddr> {
        self.mesh().map(|m| m.addr)
    }

    /// Register another mesh participant (node or client) so traffic can be
    /// routed to it directly or via a cluster member.
    pub fn add_peer(&self, peer: Peer) {
        if let Some(m) = self.mesh() {
            m.ensure_peer(
                DeviceId::from_addr(peer.addr),
                peer.addr,
                peer.server_name().to_string(),
                false,
            );
        }
    }

    /// Current route to `peer` on the mesh (`Route::Direct` or `Route::Via(member)`).
    pub fn route(&self, peer: &DeviceId) -> Option<Route> {
        self.mesh().and_then(|m| m.route(peer))
    }

    /// Whether there is currently a live QUIC connection open to `peer`.
    pub fn is_connected(&self, peer: &DeviceId) -> bool {
        self.mesh().is_some_and(|m| m.has_live_conn(peer))
    }

    /// Send a request to any mesh participant (direct, or relayed one hop
    /// through a cluster member if the direct link is unavailable) and return
    /// its echoed payload.
    pub async fn mesh_ping(&self, peer: &DeviceId, payload: &[u8]) -> Result<Vec<u8>> {
        let m = self.mesh().ok_or("local in-memory handle has no mesh")?;
        m.request(
            peer,
            mesh::MESH_PING,
            payload.to_vec(),
            node::DEADLINE,
            RelayMode::Mesh,
        )
        .await
    }
}

/// What a node is doing right now. `Display` prints a short report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub addr: SocketAddr,
    pub role: Role,
    pub term: u64,
    /// Who this node believes leads. None during an election.
    pub leader: Option<SocketAddr>,
    /// The newest entry in this node's log, committed or not.
    pub last_index: u64,
    /// Entries up to here are on a majority and will never change.
    pub commit: u64,
    /// Entries up to here are in this node's streams.
    pub applied: u64,
    /// Entries up to here were compacted into the snapshot.
    pub snapshot: u64,
    pub members: Vec<MemberStatus>,
    /// Why this node stopped taking part (shutdown, a failed disk), if it did.
    pub stopped: Option<String>,
}

/// One member, as this node sees it. Replication progress is known only on
/// the leader; elsewhere `matched` and `last_heard` are None.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberStatus {
    pub addr: SocketAddr,
    pub name: Option<String>,
    pub voter: bool,
    /// The last log index known to be on that node's disk.
    pub matched: Option<u64>,
    /// How long ago it last answered the leader.
    pub last_heard: Option<Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Leader,
    Follower,
    Candidate,
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let leader = self.leader.map_or("none".into(), |l| l.to_string());
        writeln!(
            f,
            "{} {:?}, term {}, leader {leader}",
            self.addr, self.role, self.term
        )?;
        write!(
            f,
            "log {} (commit {}, applied {}, snapshot {})",
            self.last_index, self.commit, self.applied, self.snapshot
        )?;
        if let Some(why) = &self.stopped {
            write!(f, ", stopped: {why}")?;
        }
        for m in &self.members {
            let kind = if m.voter { "voter" } else { "learner" };
            write!(f, "\n  {} {kind}", m.addr)?;
            if let Some(n) = &m.name {
                write!(f, " ({n})")?;
            }
            if let Some(i) = m.matched {
                write!(f, ", behind {}", self.last_index.saturating_sub(i))?;
            }
            if let Some(t) = m.last_heard {
                write!(f, ", heard {}ms ago", t.as_millis())?;
            }
        }
        Ok(())
    }
}

/// A member of the cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub addr: SocketAddr,
    /// The name on its certificate, if it uses one.
    pub name: Option<String>,
    /// Learners receive the log while catching up, but do not vote yet.
    pub voter: bool,
}

impl From<raft::Member> for Member {
    fn from(m: raft::Member) -> Self {
        Self {
            addr: m.addr,
            name: m.name,
            voter: m.voter,
        }
    }
}

/// How to reach a cluster: one or more of its nodes.
#[derive(Clone, Debug)]
pub struct Client {
    targets: Vec<(SocketAddr, Option<String>)>,
    tls: Option<(PathBuf, PathBuf)>,
    secret: Option<String>,
    idle_timeout: Duration,
    device_key: Option<DeviceKey>,
    cache_dir: Option<PathBuf>,
}

impl Client {
    /// Unverified, loopback only.
    pub fn to(addr: SocketAddr) -> Self {
        Self {
            targets: vec![(addr, None)],
            tls: None,
            secret: None,
            idle_timeout: mesh::DEFAULT_IDLE_TIMEOUT,
            device_key: None,
            cache_dir: None,
        }
    }

    /// Verified against the system trust store under `name`.
    pub fn verified(addr: SocketAddr, name: impl Into<String>) -> Self {
        Self {
            targets: vec![(addr, Some(name.into()))],
            tls: None,
            secret: None,
            idle_timeout: mesh::DEFAULT_IDLE_TIMEOUT,
            device_key: None,
            cache_dir: None,
        }
    }

    /// Any of these nodes; the client moves to the next one when one fails.
    pub fn any(peers: impl IntoIterator<Item = Peer>) -> Self {
        Self {
            targets: peers.into_iter().map(|p| (p.addr, p.name)).collect(),
            tls: None,
            secret: None,
            idle_timeout: mesh::DEFAULT_IDLE_TIMEOUT,
            device_key: None,
            cache_dir: None,
        }
    }

    /// Also try this node when others fail.
    pub fn or(mut self, peer: Peer) -> Self {
        self.targets.push((peer.addr, peer.name));
        self
    }

    /// Present this certificate to the nodes, e.g. from `tailscale cert`, so
    /// a node with `Node::allow` can admit this client by name. Verified
    /// addresses only.
    pub fn with_tls(mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        self.tls = Some((cert.into(), key.into()));
        self
    }

    /// The cluster's secret (`mycelium::new_secret`): this client proves it
    /// holds it, and trusts only nodes that do. No certificates involved;
    /// nodes are given by address (`Client::to`, `Peer::new`).
    pub fn with_secret(mut self, secret: impl Into<String>) -> Self {
        self.secret = Some(secret.into());
        self
    }

    /// Close idle mesh connections with no active subscriptions after `timeout`.
    /// Default: 30 s.
    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Identify this client with a cryptographic `DeviceKey`: sets its mesh
    /// `DeviceId` and embeds it in cluster-secret certificates.
    pub fn with_device_key(mut self, key: DeviceKey) -> Self {
        self.device_key = Some(key);
        self
    }

    /// Persist this client's local-first Loro doc replicas under `dir`.
    pub fn with_cache_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(dir.into());
        self
    }

    pub async fn connect(self) -> Result<Mycelium> {
        let first = self.targets.first().ok_or("no address to connect to")?;
        let bind = transport::client_bind_addr(first.0);
        let reset_key = transport::reset_key(None)?;
        let docs = match &self.cache_dir {
            Some(dir) => Docs::open(dir.clone())?,
            None => Docs::memory(),
        };
        if let Some(secret) = &self.secret {
            if self.tls.is_some() {
                return Err("Client::with_secret or Client::with_tls, not both".into());
            }
            if let Some((a, _)) = self.targets.iter().find(|(_, n)| {
                n.as_deref()
                    .is_some_and(|s| s.parse::<std::net::IpAddr>().is_err())
            }) {
                return Err(format!("{a}: with a secret, nodes are addresses (Peer::new)").into());
            }
            let ca = transport::ClusterCa::from_secret(secret)?;
            let extra_sans: Vec<String> = self
                .device_key
                .as_ref()
                .map(|k| vec![k.cert_san()])
                .unwrap_or_default();
            let id = ca.client_identity_with_sans(&extra_sans)?;
            let endpoint = transport::server_endpoint_cluster(bind, &id, &ca, &reset_key)?;
            let me_addr = endpoint.local_addr()?;
            let node_cfg = transport::client_config_cluster(&id, &ca)?;
            let peer_cfg = transport::client_config_cluster_peers(&id, &ca, true)?;
            let me_id = self
                .device_key
                .as_ref()
                .map(DeviceKey::device_id)
                .unwrap_or_else(|| DeviceId::from_addr(me_addr));
            let local_device = Device {
                id: me_id.clone(),
                user: UserId::from("local"),
                name: identity::default_device_name(),
                kind: DeviceKind::Desktop,
                platform: identity::current_platform(),
                encryption_key: self.device_key.as_ref().map(DeviceKey::x25519_public_key),
            };
            let channels = ChannelHub::new(me_id.clone());
            let mesh = Mesh::new(me_id, me_addr, endpoint, peer_cfg, self.idle_timeout);
            let mut targets = Vec::with_capacity(self.targets.len());
            for (addr, name) in &self.targets {
                let cert_ip = name
                    .as_deref()
                    .and_then(|s| s.parse::<std::net::IpAddr>().ok())
                    .unwrap_or_else(|| addr.ip());
                let peer_id = DeviceId::from_addr(*addr);
                mesh.upsert_peer(
                    PeerInfo {
                        id: peer_id.clone(),
                        addr: *addr,
                        server_name: transport::node_name(cert_ip),
                        is_member: true,
                    },
                    node_cfg.clone(),
                );
                targets.push(peer_id);
            }
            mesh.start_accept(Arc::new(ClientHandler {
                channels: channels.clone(),
            }));
            let client = MeshClient {
                mesh,
                channels,
                docs,
                synced_docs: std::sync::Mutex::new(std::collections::HashSet::new()),
                device_key: self.device_key,
                local_device: std::sync::Mutex::new(local_device),
                server_name: id.name().unwrap_or_else(|| "localhost".into()),
                targets,
                at: std::sync::atomic::AtomicUsize::new(0),
            };
            client.target_entry().await?;
            return Ok(Mycelium::with(Backend::Remote(Arc::new(client))));
        }
        let verified = first.1.is_some();
        for (addr, name) in &self.targets {
            if name.is_some() != verified {
                return Err("mix of verified and unverified addresses".into());
            }
            if name.is_none() && !addr.ip().is_loopback() {
                return Err(format!(
                    "refusing unverified TLS off loopback ({addr}); use Client::verified"
                )
                .into());
            }
        }
        let identity = match &self.tls {
            Some(_) if !verified => {
                return Err("Client::with_tls needs verified addresses (Client::verified)".into());
            }
            Some((cert, key)) => Some(transport::Identity::load(cert, key)?),
            None => None,
        };
        let endpoint = match &identity {
            Some(id) => transport::server_endpoint_cert(bind, id, &reset_key)?,
            None => transport::server_endpoint_local(bind, &reset_key)?,
        };
        let me_addr = endpoint.local_addr()?;
        let cfg = transport::client_config(verified, identity.as_ref())?;
        let me_id = self
            .device_key
            .as_ref()
            .map(DeviceKey::device_id)
            .unwrap_or_else(|| DeviceId::from_addr(me_addr));
        let local_device = Device {
            id: me_id.clone(),
            user: UserId::from("local"),
            name: identity::default_device_name(),
            kind: DeviceKind::Desktop,
            platform: identity::current_platform(),
            encryption_key: self.device_key.as_ref().map(DeviceKey::x25519_public_key),
        };
        let channels = ChannelHub::new(me_id.clone());
        let mesh = Mesh::new(me_id, me_addr, endpoint, cfg.clone(), self.idle_timeout);
        let mut targets = Vec::with_capacity(self.targets.len());
        for (addr, name) in &self.targets {
            let peer_id = DeviceId::from_addr(*addr);
            mesh.upsert_peer(
                PeerInfo {
                    id: peer_id.clone(),
                    addr: *addr,
                    server_name: name.clone().unwrap_or_else(|| "localhost".into()),
                    is_member: true,
                },
                cfg.clone(),
            );
            targets.push(peer_id);
        }
        mesh.start_accept(Arc::new(ClientHandler {
            channels: channels.clone(),
        }));
        let client = MeshClient {
            mesh,
            channels,
            docs,
            synced_docs: std::sync::Mutex::new(std::collections::HashSet::new()),
            device_key: self.device_key,
            local_device: std::sync::Mutex::new(local_device),
            server_name: identity
                .as_ref()
                .and_then(|i| i.name())
                .unwrap_or_else(|| "localhost".into()),
            targets,
            at: std::sync::atomic::AtomicUsize::new(0),
        };
        client.target_entry().await?;
        Ok(Mycelium::with(Backend::Remote(Arc::new(client))))
    }
}

/// Describe a node, then `start` it.
#[derive(Clone)]
pub struct Node {
    bind: SocketAddr,
    tls: Option<(PathBuf, PathBuf)>,
    secret: Option<String>,
    peers: Vec<Peer>,
    join: Option<Vec<Peer>>,
    allow: Option<Vec<String>>,
    data_dir: PathBuf,
    snapshot_every: u64,
    device_key: Option<DeviceKey>,
    identity_source: Option<Arc<dyn IdentitySource>>,
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("bind", &self.bind)
            .field("peers", &self.peers)
            .field("data_dir", &self.data_dir)
            .field("device_key", &self.device_key)
            .finish()
    }
}

impl Node {
    /// A node with no peers: its own cluster, leading immediately.
    pub fn bind(addr: SocketAddr) -> Self {
        Self {
            bind: addr,
            tls: None,
            secret: None,
            peers: Vec::new(),
            join: None,
            allow: None,
            data_dir: default_data_dir(),
            snapshot_every: raft::SNAPSHOT_EVERY,
            device_key: None,
            identity_source: None,
        }
    }

    /// One node of a new cluster. `addr` is where the other nodes reach this
    /// one; each node lists every other node. Used only on first start: after
    /// that, membership lives in the replicated log.
    pub fn cluster(addr: SocketAddr, peers: Vec<Peer>) -> Self {
        Self {
            peers,
            ..Self::bind(addr)
        }
    }

    /// A new node joining a running cluster through any of `via`. It catches
    /// up as a non-voting learner, then becomes a voter.
    pub fn join(addr: SocketAddr, via: Vec<Peer>) -> Self {
        Self {
            join: Some(via),
            ..Self::bind(addr)
        }
    }

    /// Serve this certificate (e.g. from `tailscale cert`) and present it to peers.
    pub fn with_tls(mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        self.tls = Some((cert.into(), key.into()));
        self
    }

    /// Secure the cluster with a shared secret (`mycelium::new_secret`)
    /// instead of certificates: every node and client holding it derives the
    /// same private CA, mints its own certificate at startup, and admits only
    /// the others that hold it. Peers are addresses (`Peer::new`); works on
    /// any network, with nothing to issue, renew or publish.
    pub fn with_secret(mut self, secret: impl Into<String>) -> Self {
        self.secret = Some(secret.into());
        self
    }

    /// Only clients whose verified certificate carries one of these names may
    /// use this node (members always may; a client presents its certificate
    /// with `Client::with_tls`), and only these names may join the cluster
    /// through it. Without an allowlist anyone may use the node, and only
    /// nodes in this node's own domain (its tailnet) may join. Needs TLS.
    pub fn allow(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.allow = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Where the log, (term, vote), snapshots and maps live. Default:
    /// `$XDG_DATA_HOME/mycelium`, else `~/.local/share/mycelium`. Never a temp
    /// dir: a node that forgets its vote on reboot can vote twice in a term.
    pub fn with_data_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.data_dir = dir.into();
        self
    }

    /// Snapshot and compact the log after this many entries. Default 10 000.
    pub fn snapshot_every(mut self, entries: u64) -> Self {
        self.snapshot_every = entries.max(1);
        self
    }

    /// Identify this node with a cryptographic `DeviceKey` (e.g. from
    /// `DeviceKey::load_or_create`), embedding its `DeviceId` in cluster
    /// certificates and mesh headers.
    pub fn with_device_key(mut self, key: DeviceKey) -> Self {
        self.device_key = Some(key);
        self
    }

    /// Verify every incoming connection against `src` (such as
    /// `TailnetIdentitySource`), refusing unrecognized peers.
    pub fn with_identity_source(mut self, src: Arc<dyn IdentitySource>) -> Self {
        self.identity_source = Some(src);
        self
    }

    fn check(&self) -> Result<()> {
        let clustered = !self.peers.is_empty() || self.join.is_some();
        if clustered && self.bind.ip().is_unspecified() {
            return Err(format!(
                "a cluster node binds the address its peers use, not {}",
                self.bind
            )
            .into());
        }
        let others: Vec<&Peer> = self
            .peers
            .iter()
            .chain(self.join.iter().flatten())
            .collect();
        if let Some(secret) = &self.secret {
            if self.tls.is_some() {
                return Err("Node::with_secret or Node::with_tls, not both".into());
            }
            if self.allow.is_some() {
                return Err(
                    "Node::allow needs Node::with_tls; with a secret, holders are admitted".into(),
                );
            }
            if let Some(p) = others.iter().find(|p| p.name.is_some()) {
                return Err(format!(
                    "peer {}: with a secret, peers are addresses (Peer::new)",
                    p.addr
                )
                .into());
            }
            transport::ClusterCa::from_secret(secret)?;
            return Ok(());
        }
        if self.tls.is_some() {
            if let Some(p) = others.iter().find(|p| p.name.is_none()) {
                return Err(
                    format!("peer {} needs a certificate name (Peer::verified)", p.addr).into(),
                );
            }
            return Ok(());
        }
        if self.allow.is_some() {
            return Err("Node::allow needs Node::with_tls: names come from certificates".into());
        }
        if !self.bind.ip().is_loopback() {
            return Err(format!(
                "refusing unverified TLS off loopback ({}); use Node::with_tls",
                self.bind
            )
            .into());
        }
        if let Some(p) = others
            .iter()
            .find(|p| p.name.is_some() || !p.addr.ip().is_loopback())
        {
            return Err(format!("peer {} needs Node::with_tls on this node too", p.addr).into());
        }
        Ok(())
    }

    /// Bind and run in the background.
    pub async fn start(self) -> Result<Running> {
        self.check()?;
        let cluster = match &self.secret {
            Some(s) => Some(Arc::new(transport::ClusterCa::from_secret(s)?)),
            None => None,
        };
        let identity = match (&self.tls, &cluster) {
            (Some((cert, key)), _) => Some(transport::Identity::load(cert, key)?),
            (None, Some(ca)) => {
                let extra_sans: Vec<String> = self
                    .device_key
                    .as_ref()
                    .map(|k| vec![k.cert_san()])
                    .unwrap_or_default();
                Some(ca.issue_with_sans(&transport::node_name(self.bind.ip()), &extra_sans)?)
            }
            (None, None) => None,
        };
        // With a secret, a node's name follows from its address.
        let named = |peers: Vec<Peer>| -> Vec<Peer> {
            if cluster.is_none() {
                return peers;
            }
            peers
                .into_iter()
                .map(|p| Peer::verified(p.addr, transport::node_name(p.addr.ip())))
                .collect()
        };
        let shared = node::start(node::Config {
            bind: self.bind,
            peers: named(self.peers),
            identity,
            dir: self.data_dir,
            join: self.join.map(named),
            allow: self.allow,
            snapshot_every: self.snapshot_every,
            cluster,
            device_key: self.device_key,
            identity_source: self.identity_source,
        })?;
        Ok(Running {
            addr: shared.me,
            shared,
        })
    }

    /// Start and run until the process gets Ctrl-C or SIGTERM, then hand over
    /// leadership and stop.
    pub async fn serve(self) -> Result<()> {
        let running = self.start().await?;
        shutdown_signal().await;
        running.stop().await;
        Ok(())
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

pub(crate) fn default_data_dir() -> PathBuf {
    #[cfg(windows)]
    let base = std::env::var_os("LOCALAPPDATA")
        .or_else(|| std::env::var_os("APPDATA"))
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    #[cfg(not(windows))]
    let base = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")))
        .unwrap_or_else(std::env::temp_dir);
    base.join("mycelium")
}

/// A running node. Dropping it stops it at once.
pub struct Running {
    pub addr: SocketAddr,
    shared: Arc<Shared>,
}

impl Running {
    pub async fn is_leader(&self) -> bool {
        self.shared.is_leader()
    }

    /// Use this node from its own process, without a socket.
    pub fn handle(&self) -> Mycelium {
        Mycelium::with(Backend::Local(self.shared.clone()))
    }

    /// Role, term, commit progress, and on the leader how far behind each
    /// member is. `println!("{}", running.status())` for a quick report.
    pub fn status(&self) -> Status {
        self.shared.status()
    }

    /// The membership this node has.
    pub fn members(&self) -> Vec<Member> {
        self.shared
            .members()
            .into_iter()
            .map(Member::from)
            .collect()
    }

    /// Add a node to the cluster: it catches up as a learner, then votes.
    pub async fn add(&self, peer: Peer) -> Result<()> {
        self.shared.add_member(peer).await
    }

    /// Remove a node from the cluster, for good.
    pub async fn remove(&self, addr: SocketAddr) -> Result<()> {
        self.shared.remove_member(addr).await
    }

    /// Hand leadership to a caught-up voter, then stop. Writes pause for one
    /// round trip instead of a full election timeout.
    pub async fn stop(&self) {
        self.shared.shutdown_gracefully().await;
    }

    /// Stop at once: release the disk and close every connection. Idempotent.
    /// The port is free once QUIC finishes draining, about a second later.
    pub fn shutdown(&self) {
        self.shared.shutdown();
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.shared.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    mod deep {
        pub mod inside {
            pub struct Note;
        }
    }

    #[test]
    fn type_tags_drop_module_paths_and_spaces() {
        assert_eq!(type_tag::<String>(), "String");
        assert_eq!(type_tag::<Vec<u64>>(), "Vec<u64>");
        assert_eq!(type_tag::<Option<(u64, String)>>(), "Option<(u64,String)>");
        assert_eq!(
            type_tag::<HashMap<String, Vec<deep::inside::Note>>>(),
            "HashMap<String,Vec<Note>>"
        );
        assert_eq!(type_tag::<[u8; 4]>(), "[u8;4]");
        assert_eq!(type_tag::<deep::inside::Note>(), "Note");
    }

    #[test]
    fn fingerprints_are_fixed_values() {
        // FNV-1a test vectors: a change here breaks every stored stream.
        assert_eq!(fingerprint(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fingerprint("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fingerprint("foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn status_roundtrips_over_the_wire() {
        let s = Status {
            addr: "100.1.2.3:7777".parse().unwrap(),
            role: Role::Leader,
            term: 7,
            leader: Some("100.1.2.3:7777".parse().unwrap()),
            last_index: 42,
            commit: 41,
            applied: 40,
            snapshot: 10,
            members: vec![
                MemberStatus {
                    addr: "100.1.2.3:7777".parse().unwrap(),
                    name: Some("a.ts.net".into()),
                    voter: true,
                    matched: Some(42),
                    last_heard: None,
                },
                MemberStatus {
                    addr: "[fd7a::1]:7777".parse().unwrap(),
                    name: None,
                    voter: false,
                    matched: None,
                    last_heard: Some(Duration::from_millis(120)),
                },
            ],
            stopped: Some("disk full".into()),
        };
        assert_eq!(node::decode_status(&node::encode_status(&s)).unwrap(), s);
        let quiet = Status {
            leader: None,
            members: Vec::new(),
            stopped: None,
            role: Role::Candidate,
            ..s
        };
        assert_eq!(
            node::decode_status(&node::encode_status(&quiet)).unwrap(),
            quiet
        );
    }
}
