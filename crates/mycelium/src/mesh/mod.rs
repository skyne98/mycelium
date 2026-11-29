//! Generalized QUIC mesh: one endpoint per process (dialing and accepting),
//! peer table keyed by `DeviceId`, direct or one-hop relayed routes, idle
//! connection reaping, three stream kinds (request, subscribe, push), and
//! QUIC datagrams.

use crate::transport::{self, parts, Blobs};
use crate::{Error, Result};
use bytes::Bytes;
use quinn::{Connection, Endpoint, RecvStream, SendStream};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Notify};

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const PROBE_EVERY: Duration = Duration::from_secs(1);
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_millis(500);
pub(crate) const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Mesh-level wire roles (64+). Raft and client-to-node roles live in `node.rs`;
/// higher-level services (e.g. channels) allocate roles >= 70.
pub(crate) const MESH_RELAY: u8 = 64;
pub(crate) const MESH_RELAYED: u8 = 65;
pub(crate) const MESH_PING: u8 = 66;

/// Stream kind byte carried at the start of every QUIC stream.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamKind {
    Request = 1,
    Subscribe = 2,
    Push = 3,
}

/// Pseudo-kind used inside `MESH_RELAY` envelopes to carry a datagram over a relay.
pub(crate) const KIND_DATAGRAM: u8 = 4;

impl StreamKind {
    pub fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Request),
            2 => Some(Self::Subscribe),
            3 => Some(Self::Push),
            _ => None,
        }
    }
}

/// Identifies a participant on the mesh. Until M3 introduces cryptographic
/// device keys, this is the participant's address string.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DeviceId(pub String);

impl DeviceId {
    pub fn from_addr(addr: SocketAddr) -> Self {
        Self(addr.to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for DeviceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<SocketAddr> for DeviceId {
    fn from(addr: SocketAddr) -> Self {
        Self::from_addr(addr)
    }
}

impl From<String> for DeviceId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for DeviceId {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

/// How traffic to a peer is currently travelling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Direct,
    Via(DeviceId),
}

/// Whether a mesh request may fall back to a one-hop relay through a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RelayMode {
    None,
    /// Raft member-to-member relay (uses `relay_role`, checked against member certs).
    Raft {
        relay_role: u8,
    },
    /// General mesh participant relay (uses `MESH_RELAY`, roles >= 66).
    Mesh,
}

/// Roles eligible for `MESH_RELAY` (strictly one hop; never Raft roles).
pub(crate) fn mesh_relayable(role: u8) -> bool {
    role >= 66
}

/// This node cannot serve the request now (stopped, or no leader in reach),
/// but another node may: clients move on when they get it.
#[derive(Debug)]
pub(crate) struct Unavailable(pub String);

impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unavailable {}

pub(crate) fn unavailable(why: impl Into<String>) -> Error {
    Box::new(Unavailable(why.into()))
}

/// A reply frame is `[1] payload`, `[0] error` or `[2] unavailable here`.
pub(crate) fn reply(out: Vec<u8>) -> Result<Vec<u8>> {
    let text = || String::from_utf8_lossy(&out[1..]).into_owned();
    match out.first() {
        Some(1) => Ok(out[1..].to_vec()),
        Some(0) => Err(text().into()),
        Some(2) => Err(unavailable(text())),
        _ => Err("malformed reply".into()),
    }
}

pub(crate) fn encode_reply(r: Result<Vec<u8>>) -> Vec<u8> {
    match r {
        Ok(p) => [&[1u8][..], &p].concat(),
        Err(e) if e.is::<Unavailable>() => [&[2u8][..], e.to_string().as_bytes()].concat(),
        Err(e) => [&[0u8][..], e.to_string().as_bytes()].concat(),
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PeerInfo {
    pub id: DeviceId,
    pub addr: SocketAddr,
    pub server_name: String,
    pub is_member: bool,
}

#[derive(Clone)]
struct LiveConn {
    conn: Connection,
    last_used: Instant,
}

/// How the direct path to a peer has been doing.
#[derive(Default)]
pub(crate) struct Path {
    /// The last request that went through directly.
    pub ok: Option<Instant>,
    /// Requests have been failing directly since then: go through others.
    pub down: Option<Instant>,
    /// The last dial to see whether the direct path is back.
    pub probed: Option<Instant>,
    /// No member could carry a request either: until a second has passed,
    /// fail at once rather than ship requests nobody can deliver.
    pub relay_failed: Option<Instant>,
    /// The member last used to relay to this peer while direct is down.
    pub via: Option<DeviceId>,
}

pub(crate) struct PeerEntry {
    pub info: PeerInfo,
    cfg: quinn::ClientConfig,
    conn: Mutex<Option<LiveConn>>,
    dial: tokio::sync::Mutex<()>,
    active_subs: Arc<AtomicUsize>,
    pub kick: Notify,
    path: Mutex<Path>,
}

impl PeerEntry {
    pub fn path(&self) -> MutexGuard<'_, Path> {
        self.path.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn relaying(&self) -> bool {
        self.path().down.is_some()
    }

    pub fn route(&self) -> Route {
        let p = self.path();
        if p.down.is_some() {
            if let Some(via) = &p.via {
                return Route::Via(via.clone());
            }
        }
        Route::Direct
    }

    pub fn direct_ok(&self) {
        let mut p = self.path();
        p.ok = Some(Instant::now());
        p.down = None;
        p.relay_failed = None;
        p.via = None;
    }

    pub fn relayed(&self, via: Option<DeviceId>) {
        let mut p = self.path();
        p.relay_failed = via.is_none().then(Instant::now);
        if let Some(v) = via {
            p.via = Some(v);
        }
    }

    pub fn relay_failed_recently(&self) -> bool {
        self.path()
            .relay_failed
            .is_some_and(|t| t.elapsed() < PROBE_EVERY)
    }

    pub fn direct_failed(&self) {
        let mut p = self.path();
        p.down.get_or_insert_with(Instant::now);
    }

    /// While relaying, whether it is time to dial the peer again; claims the slot.
    pub fn probe_due(&self) -> bool {
        let mut p = self.path();
        if p.down.is_none() || p.probed.is_some_and(|t| t.elapsed() < PROBE_EVERY) {
            return false;
        }
        p.probed = Some(Instant::now());
        true
    }

    fn slot(&self) -> MutexGuard<'_, Option<LiveConn>> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn live(&self) -> Option<Connection> {
        let mut slot = self.slot();
        if let Some(live) = slot.as_mut() {
            if live.conn.close_reason().is_none() {
                live.last_used = Instant::now();
                return Some(live.conn.clone());
            }
            *slot = None;
        }
        None
    }

    pub fn has_live_conn(&self) -> bool {
        self.slot()
            .as_ref()
            .is_some_and(|l| l.conn.close_reason().is_none())
    }

    pub fn touch(&self) {
        if let Some(live) = self.slot().as_mut() {
            live.last_used = Instant::now();
        }
    }

    pub fn clear_conn(&self) {
        self.slot().take();
    }

    fn reap_if_idle(&self, idle_timeout: Duration) -> bool {
        if self.active_subs.load(Ordering::Relaxed) > 0 {
            return false;
        }
        let mut slot = self.slot();
        if let Some(live) = slot.as_ref() {
            if live.conn.close_reason().is_some() {
                *slot = None;
                return false;
            }
            if live.last_used.elapsed() >= idle_timeout {
                live.conn.close(0u32.into(), b"idle");
                *slot = None;
                return true;
            }
        }
        false
    }
}

struct SubGuard {
    entry: Arc<PeerEntry>,
}

impl Drop for SubGuard {
    fn drop(&mut self) {
        self.entry.active_subs.fetch_sub(1, Ordering::Relaxed);
        self.entry.touch();
    }
}

/// An open long-lived subscription stream. While held, the underlying peer
/// connection will not be closed by the idle reaper, and `_send` stays open
/// until dropped so the remote side knows when the subscriber leaves.
pub(crate) struct MeshSubscription {
    _send: SendStream,
    pub recv: RecvStream,
    _guard: SubGuard,
}

pub(crate) trait MeshHandler: Send + Sync + 'static {
    fn on_request(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        body: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>>;

    fn on_subscribe(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        body: Vec<u8>,
        send: SendStream,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>>;

    fn on_push(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        recv: RecvStream,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>>;

    fn on_datagram(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        body: Bytes,
    );
}

pub(crate) struct Mesh {
    pub id: DeviceId,
    pub addr: SocketAddr,
    endpoint: Mutex<Option<Endpoint>>,
    default_cfg: quinn::ClientConfig,
    peers: Mutex<HashMap<DeviceId, Arc<PeerEntry>>>,
    by_addr: Mutex<HashMap<SocketAddr, DeviceId>>,
    stop: watch::Sender<bool>,
    idle_timeout: Duration,
}

impl Mesh {
    pub fn new(
        id: DeviceId,
        addr: SocketAddr,
        endpoint: Endpoint,
        default_cfg: quinn::ClientConfig,
        idle_timeout: Duration,
    ) -> Arc<Self> {
        let m = Arc::new(Self {
            id,
            addr,
            endpoint: Mutex::new(Some(endpoint)),
            default_cfg,
            peers: Mutex::new(HashMap::new()),
            by_addr: Mutex::new(HashMap::new()),
            stop: watch::channel(false).0,
            idle_timeout,
        });
        tokio::spawn(m.clone().reap_idle());
        m
    }

    pub fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    pub fn endpoint(&self) -> Option<Endpoint> {
        self.endpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn start_accept(self: &Arc<Self>, handler: Arc<dyn MeshHandler>) {
        let Some(ep) = self.endpoint() else { return };
        let mesh = self.clone();
        tokio::spawn(async move {
            mesh.accept_loop(ep, handler).await;
        });
    }

    async fn accept_loop(self: Arc<Self>, ep: Endpoint, handler: Arc<dyn MeshHandler>) {
        let mut stop = self.stop.subscribe();
        loop {
            let incoming = tokio::select! {
                _ = stop.changed() => return,
                inc = ep.accept() => match inc {
                    Some(i) => i,
                    None => return,
                },
            };
            let h = handler.clone();
            let mut conn_stop = self.stop.subscribe();
            tokio::spawn(async move {
                let conn = tokio::select! {
                    _ = conn_stop.changed() => return,
                    c = incoming => match c {
                        Ok(c) => c,
                        Err(_) => return,
                    },
                };
                let names: Arc<Vec<String>> = Arc::new(transport::caller_names(&conn));

                // Bi-directional streams (Request and Subscribe)
                let (c_bi, h_bi, n_bi, mut s_bi) =
                    (conn.clone(), h.clone(), names.clone(), conn_stop.clone());
                tokio::spawn(async move {
                    loop {
                        let (mut send, mut recv) = tokio::select! {
                            _ = s_bi.changed() => return,
                            r = c_bi.accept_bi() => match r {
                                Ok(pair) => pair,
                                Err(_) => return,
                            },
                        };
                        let (c, h, n) = (c_bi.clone(), h_bi.clone(), n_bi.clone());
                        tokio::spawn(async move {
                            let mut head = [0u8; 2];
                            if recv.read_exact(&mut head).await.is_err() {
                                return;
                            }
                            let Some(kind) = StreamKind::from_byte(head[0]) else {
                                return;
                            };
                            let role = head[1];
                            let Ok(body) = transport::get(&mut recv).await else {
                                return;
                            };
                            match kind {
                                StreamKind::Request => {
                                    let frame = h.on_request(c, n, role, body).await;
                                    let _ = transport::put(&mut send, &frame).await;
                                    let _ = send.finish();
                                }
                                StreamKind::Subscribe => {
                                    let _ = h.on_subscribe(c, n, role, body, send).await;
                                }
                                StreamKind::Push => {}
                            }
                        });
                    }
                });

                // Uni-directional streams (Push)
                let (c_uni, h_uni, n_uni, mut s_uni) =
                    (conn.clone(), h.clone(), names.clone(), conn_stop.clone());
                tokio::spawn(async move {
                    loop {
                        let mut recv = tokio::select! {
                            _ = s_uni.changed() => return,
                            r = c_uni.accept_uni() => match r {
                                Ok(r) => r,
                                Err(_) => return,
                            },
                        };
                        let (c, h, n) = (c_uni.clone(), h_uni.clone(), n_uni.clone());
                        tokio::spawn(async move {
                            let mut head = [0u8; 2];
                            if recv.read_exact(&mut head).await.is_err() {
                                return;
                            }
                            if head[0] != StreamKind::Push as u8 {
                                return;
                            }
                            let _ = h.on_push(c, n, head[1], recv).await;
                        });
                    }
                });

                // QUIC Datagrams
                let (c_dg, h_dg, n_dg, mut s_dg) = (conn, h, names, conn_stop);
                tokio::spawn(async move {
                    loop {
                        let dg = tokio::select! {
                            _ = s_dg.changed() => return,
                            r = c_dg.read_datagram() => match r {
                                Ok(d) => d,
                                Err(_) => return,
                            },
                        };
                        if let Some((&role, rest)) = dg.split_first() {
                            h_dg.clone().on_datagram(
                                c_dg.clone(),
                                n_dg.clone(),
                                role,
                                dg.slice_ref(rest),
                            );
                        }
                    }
                });
            });
        }
    }

    async fn reap_idle(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let tick = (self.idle_timeout / 4).clamp(Duration::from_millis(50), Duration::from_secs(5));
        loop {
            tokio::select! {
                _ = stop.changed() => return,
                _ = tokio::time::sleep(tick) => {}
            }
            for p in self.all_peers() {
                if p.reap_if_idle(self.idle_timeout) {
                    trace!("{} closed idle connection to {}", self.id, p.info.id);
                }
            }
        }
    }

    pub fn shutdown(&self) {
        if self.stop.send_replace(true) {
            return;
        }
        if let Some(ep) = self
            .endpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            ep.close(0u32.into(), b"shutdown");
        }
        for p in self.all_peers() {
            p.clear_conn();
        }
    }

    pub async fn shutdown_and_wait(&self) {
        let ep = self.endpoint();
        self.shutdown();
        if let Some(ep) = ep {
            let _ = tokio::time::timeout(Duration::from_secs(1), ep.wait_idle()).await;
        }
    }

    // --------------------------------------------------------- peer table

    pub fn upsert_peer(&self, info: PeerInfo, cfg: quinn::ClientConfig) -> Arc<PeerEntry> {
        let mut peers = self.peers.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = peers.get(&info.id) {
            return existing.clone();
        }
        let entry = Arc::new(PeerEntry {
            info: info.clone(),
            cfg,
            conn: Mutex::new(None),
            dial: tokio::sync::Mutex::new(()),
            active_subs: Arc::new(AtomicUsize::new(0)),
            kick: Notify::new(),
            path: Mutex::new(Path::default()),
        });
        peers.insert(info.id.clone(), entry.clone());
        self.by_addr
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(info.addr, info.id);
        entry
    }

    pub fn ensure_peer(
        &self,
        id: DeviceId,
        addr: SocketAddr,
        server_name: String,
        is_member: bool,
    ) -> Arc<PeerEntry> {
        self.upsert_peer(
            PeerInfo {
                id,
                addr,
                server_name,
                is_member,
            },
            self.default_cfg.clone(),
        )
    }

    pub fn peer(&self, id: &DeviceId) -> Option<Arc<PeerEntry>> {
        self.peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
    }

    pub fn peer_by_addr(&self, addr: SocketAddr) -> Option<Arc<PeerEntry>> {
        let id = self
            .by_addr
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&addr)
            .cloned()?;
        self.peer(&id)
    }

    pub fn all_peers(&self) -> Vec<Arc<PeerEntry>> {
        self.peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub fn members(&self) -> Vec<Arc<PeerEntry>> {
        self.all_peers()
            .into_iter()
            .filter(|p| p.info.is_member)
            .collect()
    }

    pub fn route(&self, id: &DeviceId) -> Option<Route> {
        self.peer(id).map(|p| p.route())
    }

    pub fn has_live_conn(&self, id: &DeviceId) -> bool {
        self.peer(id).is_some_and(|p| p.has_live_conn())
    }

    pub fn drop_conn(&self, id: &DeviceId) {
        if let Some(p) = self.peer(id) {
            p.clear_conn();
        }
    }

    // -------------------------------------------------------- connections

    pub async fn conn(&self, entry: &PeerEntry) -> Result<Connection> {
        #[cfg(any(test, feature = "fault-injection"))]
        if crate::faults::blocked(self.addr, entry.info.addr) {
            return Err("blocked by the test".into());
        }
        if let Some(c) = entry.live() {
            return Ok(c);
        }
        let _one = entry.dial.lock().await;
        if let Some(c) = entry.live() {
            return Ok(c);
        }
        let ep = self.endpoint().ok_or("mesh stopped")?;
        let mut stop = self.stop.subscribe();
        let connecting =
            ep.connect_with(entry.cfg.clone(), entry.info.addr, &entry.info.server_name)?;
        let c = tokio::select! {
            _ = stop.changed() => return Err("mesh stopped".into()),
            res = connecting => res.map_err(transport::connect_err)?,
        };
        if self.stopped() {
            return Err("mesh stopped".into());
        }
        *entry.slot() = Some(LiveConn {
            conn: c.clone(),
            last_used: Instant::now(),
        });
        Ok(c)
    }

    // --------------------------------------------------- request/response

    /// One direct request/response stream, returning the raw reply frame.
    pub async fn request_direct(
        &self,
        entry: &PeerEntry,
        role: u8,
        body: &[u8],
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        #[cfg(any(test, feature = "fault-injection"))]
        if crate::faults::blocked(self.addr, entry.info.addr) {
            return Err(format!("{} blocked by the test", entry.info.addr).into());
        }
        let started = Instant::now();
        let call = async {
            let conn = match tokio::time::timeout(RPC_TIMEOUT.min(timeout), self.conn(entry)).await
            {
                Ok(c) => c?,
                Err(_) => return Err(format!("cannot reach {}", entry.info.addr).into()),
            };
            let before = crate::tracing().then(|| conn.stats().path);
            let (mut send, mut recv) = conn.open_bi().await?;
            send.write_all(&[StreamKind::Request as u8, role]).await?;
            transport::put(&mut send, body).await?;
            let _ = send.finish();
            let out = transport::get(&mut recv).await;
            entry.touch();
            if let Some(before) = before {
                if started.elapsed() > Duration::from_millis(40) {
                    let after = conn.stats().path;
                    trace!(
                        "slow request {role} to {}: {:?}, lost {} -> {}, sent {} -> {}, rtt {:?}",
                        conn.remote_address(),
                        started.elapsed(),
                        before.lost_packets,
                        after.lost_packets,
                        before.sent_packets,
                        after.sent_packets,
                        after.rtt
                    );
                }
            }
            out
        };
        match tokio::time::timeout(timeout, call).await {
            Ok(Ok(out)) => Ok(out),
            Ok(Err(e)) => {
                entry.clear_conn();
                Err(e)
            }
            Err(_) => {
                entry.clear_conn();
                Err(format!("{} did not answer within {timeout:?}", entry.info.addr).into())
            }
        }
    }

    /// Send a request to `entry`, falling back to a one-hop relay through a
    /// cluster member when direct fails and `relay_mode != RelayMode::None`.
    /// Returns the unwrapped reply payload.
    pub async fn request_entry(
        &self,
        entry: &PeerEntry,
        role: u8,
        body: Vec<u8>,
        timeout: Duration,
        relay_mode: RelayMode,
    ) -> Result<Vec<u8>> {
        if entry.probe_due() {
            if let Ok(Ok(_)) = tokio::time::timeout(PROBE_TIMEOUT, self.conn(entry)).await {
                entry.direct_ok();
            }
        }
        if entry.relaying() && relay_mode != RelayMode::None {
            if entry.relay_failed_recently() {
                return Err(format!(
                    "{} is unreachable, directly and through other members",
                    entry.info.id
                )
                .into());
            }
            let (frame, via) = match self
                .request_via(entry, role, &body, timeout, relay_mode)
                .await
            {
                Ok((f, v)) => (Ok(f), Some(v)),
                Err(e) => (Err(e), None),
            };
            entry.relayed(via);
            return reply(frame?);
        }
        let started = Instant::now();
        match self.request_direct(entry, role, &body, timeout).await {
            Ok(frame) => {
                entry.direct_ok();
                reply(frame)
            }
            Err(e) => {
                entry.direct_failed();
                let left = timeout.saturating_sub(started.elapsed());
                if relay_mode == RelayMode::None || left < Duration::from_millis(100) {
                    return Err(e);
                }
                match self.request_via(entry, role, &body, left, relay_mode).await {
                    Ok((frame, via)) => {
                        entry.relayed(Some(via));
                        reply(frame)
                    }
                    Err(r) => {
                        entry.relayed(None);
                        Err(format!("{e}; through other members: {r}").into())
                    }
                }
            }
        }
    }

    pub async fn request(
        &self,
        target: &DeviceId,
        role: u8,
        body: Vec<u8>,
        timeout: Duration,
        relay_mode: RelayMode,
    ) -> Result<Vec<u8>> {
        let entry = self
            .peer(target)
            .ok_or_else(|| format!("{target} is not a known peer"))?;
        self.request_entry(&entry, role, body, timeout, relay_mode)
            .await
    }

    /// Through a cluster member this participant reaches directly, best first.
    /// Returns the target's raw reply frame and the relay member's id.
    async fn request_via(
        &self,
        target: &PeerEntry,
        role: u8,
        body: &[u8],
        timeout: Duration,
        relay_mode: RelayMode,
    ) -> Result<(Vec<u8>, DeviceId)> {
        let deadline = Instant::now() + timeout;
        let mut via: Vec<Arc<PeerEntry>> = self
            .members()
            .into_iter()
            .filter(|l| l.info.id != target.info.id && !l.relaying())
            .collect();
        via.sort_by_key(|l| std::cmp::Reverse(l.path().ok));
        let mut why: Error = format!("no member to reach {} through", target.info.id).into();
        for m in via {
            let left = deadline.saturating_duration_since(Instant::now());
            if left < Duration::from_millis(100) {
                break;
            }
            let (outer_role, envelope) = match relay_mode {
                RelayMode::Raft { relay_role } => (
                    relay_role,
                    parts(&[
                        target.info.addr.to_string().as_bytes(),
                        self.addr.to_string().as_bytes(),
                        &(left.as_millis() as u64).to_be_bytes(),
                        &[role],
                        body,
                    ]),
                ),
                RelayMode::Mesh => (
                    MESH_RELAY,
                    parts(&[
                        target.info.id.as_str().as_bytes(),
                        target.info.addr.to_string().as_bytes(),
                        self.id.as_str().as_bytes(),
                        &(left.as_millis() as u64).to_be_bytes(),
                        &[StreamKind::Request as u8],
                        &[role],
                        body,
                    ]),
                ),
                RelayMode::None => unreachable!(),
            };
            match self.request_direct(&m, outer_role, &envelope, left).await {
                Ok(frame) => {
                    m.direct_ok();
                    match reply(frame) {
                        Ok(theirs) => return Ok((theirs, m.info.id.clone())),
                        Err(e) => why = e,
                    }
                }
                Err(e) => {
                    m.direct_failed();
                    why = e;
                }
            }
        }
        Err(why)
    }

    // ------------------------------------------------------ subscriptions

    /// Open a long-lived subscription stream on `entry`. Keeps the connection
    /// alive while the returned `MeshSubscription` is held.
    pub async fn open_subscribe(
        &self,
        entry: &Arc<PeerEntry>,
        role: u8,
        body: &[u8],
        acked: bool,
        timeout: Duration,
    ) -> Result<MeshSubscription> {
        let conn = tokio::time::timeout(RPC_TIMEOUT.min(timeout), self.conn(entry))
            .await
            .map_err(|_| format!("cannot reach {}", entry.info.addr))??;
        let opened = async {
            let (mut send, mut recv) = conn.open_bi().await?;
            send.write_all(&[StreamKind::Subscribe as u8, role]).await?;
            transport::put(&mut send, body).await?;
            if acked {
                let ack = tokio::time::timeout(timeout, transport::get(&mut recv))
                    .await
                    .map_err(|_| "the node did not confirm the subscription")??;
                if !ack.is_empty() {
                    return Err(reply(ack)
                        .err()
                        .unwrap_or_else(|| "unexpected reply".into()));
                }
            }
            Ok::<_, Error>((send, recv))
        };
        match opened.await {
            Ok((send, recv)) => {
                entry.active_subs.fetch_add(1, Ordering::Relaxed);
                entry.direct_ok();
                Ok(MeshSubscription {
                    _send: send,
                    recv,
                    _guard: SubGuard {
                        entry: entry.clone(),
                    },
                })
            }
            Err(e) => {
                entry.clear_conn();
                Err(e)
            }
        }
    }

    // --------------------------------------------------- push & datagrams

    /// Open a long-lived uni-directional push stream to `entry`.
    pub async fn open_push(
        &self,
        entry: &PeerEntry,
        role: u8,
        timeout: Duration,
    ) -> Result<SendStream> {
        let conn = tokio::time::timeout(RPC_TIMEOUT.min(timeout), self.conn(entry))
            .await
            .map_err(|_| format!("cannot reach {}", entry.info.addr))??;
        let mut send = conn.open_uni().await?;
        send.write_all(&[StreamKind::Push as u8, role]).await?;
        entry.touch();
        Ok(send)
    }

    /// Push a single framed payload to `entry` over a uni-directional stream,
    /// falling back to a one-hop `MESH_RELAY` if direct fails and `allow_relay`.
    pub async fn push_once(
        &self,
        entry: &PeerEntry,
        role: u8,
        body: &[u8],
        timeout: Duration,
        allow_relay: bool,
    ) -> Result<()> {
        if entry.probe_due() {
            if let Ok(Ok(_)) = tokio::time::timeout(PROBE_TIMEOUT, self.conn(entry)).await {
                entry.direct_ok();
            }
        }
        if entry.relaying() && allow_relay {
            if entry.relay_failed_recently() {
                return Err(format!("{} is unreachable", entry.info.id).into());
            }
            let r = self
                .relay_oneway(entry, StreamKind::Push as u8, role, body, timeout)
                .await;
            entry.relayed(r.as_ref().ok().cloned());
            return r.map(drop);
        }
        match self.push_direct(entry, role, body, timeout).await {
            Ok(()) => {
                entry.direct_ok();
                Ok(())
            }
            Err(e) => {
                entry.direct_failed();
                if !allow_relay {
                    return Err(e);
                }
                let r = self
                    .relay_oneway(entry, StreamKind::Push as u8, role, body, timeout)
                    .await;
                entry.relayed(r.as_ref().ok().cloned());
                r.map(drop)
            }
        }
    }

    pub async fn push_direct(
        &self,
        entry: &PeerEntry,
        role: u8,
        body: &[u8],
        timeout: Duration,
    ) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        if crate::faults::blocked(self.addr, entry.info.addr) {
            return Err(format!("{} blocked by the test", entry.info.addr).into());
        }
        let call = async {
            let mut send = self.open_push(entry, role, timeout).await?;
            transport::put(&mut send, body).await?;
            let _ = send.finish();
            Ok::<_, Error>(())
        };
        match tokio::time::timeout(timeout, call).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                entry.clear_conn();
                Err(e)
            }
            Err(_) => {
                entry.clear_conn();
                Err(format!("push to {} timed out", entry.info.addr).into())
            }
        }
    }

    /// Send an unreliable QUIC datagram `[role][body]` directly, or relay it
    /// through a member if direct is down and `allow_relay` is set.
    /// Returns `Ok(false)` if the payload exceeds the QUIC datagram MTU (caller
    /// should fall back to a stream).
    pub async fn send_datagram(
        &self,
        entry: &PeerEntry,
        role: u8,
        body: &[u8],
        allow_relay: bool,
    ) -> Result<bool> {
        if entry.probe_due() {
            if let Ok(Ok(_)) = tokio::time::timeout(PROBE_TIMEOUT, self.conn(entry)).await {
                entry.direct_ok();
            }
        }
        if entry.relaying() && allow_relay {
            if entry.relay_failed_recently() {
                return Err(format!("{} is unreachable", entry.info.id).into());
            }
            let r = self
                .relay_oneway(entry, KIND_DATAGRAM, role, body, RPC_TIMEOUT)
                .await;
            entry.relayed(r.as_ref().ok().cloned());
            r?;
            return Ok(true);
        }
        match self.send_datagram_direct(entry, role, body).await {
            Ok(sent) => {
                if sent {
                    entry.direct_ok();
                }
                Ok(sent)
            }
            Err(e) => {
                entry.direct_failed();
                if !allow_relay {
                    return Err(e);
                }
                let r = self
                    .relay_oneway(entry, KIND_DATAGRAM, role, body, RPC_TIMEOUT)
                    .await;
                entry.relayed(r.as_ref().ok().cloned());
                r?;
                Ok(true)
            }
        }
    }

    pub async fn send_datagram_direct(
        &self,
        entry: &PeerEntry,
        role: u8,
        body: &[u8],
    ) -> Result<bool> {
        #[cfg(any(test, feature = "fault-injection"))]
        if crate::faults::blocked(self.addr, entry.info.addr) {
            return Err(format!("{} blocked by the test", entry.info.addr).into());
        }
        let conn = tokio::time::timeout(RPC_TIMEOUT, self.conn(entry))
            .await
            .map_err(|_| format!("cannot reach {}", entry.info.addr))??;
        let max = conn.max_datagram_size().unwrap_or(0);
        if 1 + body.len() > max {
            return Ok(false);
        }
        let mut buf = Vec::with_capacity(1 + body.len());
        buf.push(role);
        buf.extend_from_slice(body);
        conn.send_datagram(Bytes::from(buf))?;
        entry.touch();
        Ok(true)
    }

    async fn relay_oneway(
        &self,
        target: &PeerEntry,
        kind: u8,
        role: u8,
        body: &[u8],
        timeout: Duration,
    ) -> Result<DeviceId> {
        let deadline = Instant::now() + timeout;
        let mut via: Vec<Arc<PeerEntry>> = self
            .members()
            .into_iter()
            .filter(|l| l.info.id != target.info.id && !l.relaying())
            .collect();
        via.sort_by_key(|l| std::cmp::Reverse(l.path().ok));
        let mut why: Error = format!("no member to reach {} through", target.info.id).into();
        for m in via {
            let left = deadline.saturating_duration_since(Instant::now());
            if left < Duration::from_millis(100) {
                break;
            }
            let envelope = parts(&[
                target.info.id.as_str().as_bytes(),
                target.info.addr.to_string().as_bytes(),
                self.id.as_str().as_bytes(),
                &(left.as_millis() as u64).to_be_bytes(),
                &[kind],
                &[role],
                body,
            ]);
            match self.request_direct(&m, MESH_RELAY, &envelope, left).await {
                Ok(frame) => {
                    m.direct_ok();
                    match reply(frame) {
                        Ok(_) => return Ok(m.info.id.clone()),
                        Err(e) => why = e,
                    }
                }
                Err(e) => {
                    m.direct_failed();
                    why = e;
                }
            }
        }
        Err(why)
    }

    /// Handle an inbound `MESH_RELAY` request on a cluster member, forwarding
    /// one hop to the target participant.
    pub async fn handle_mesh_relay(&self, body: &[u8], max_timeout: Duration) -> Result<Vec<u8>> {
        let mut b = Blobs::new(body);
        let target_id = DeviceId(b.text()?);
        let target_addr: SocketAddr = b.text()?.parse()?;
        let origin_id = DeviceId(b.text()?);
        let ms = b.u64()?;
        let kind = *b.take()?.first().ok_or("mesh relay without kind")?;
        let inner = *b.take()?.first().ok_or("mesh relay without role")?;
        let inner_body = b.take()?;
        if !mesh_relayable(inner) {
            return Err(format!("request {inner} cannot be mesh-relayed").into());
        }
        let server_name = self
            .peer(&target_id)
            .map(|p| p.info.server_name.clone())
            .unwrap_or_else(|| "localhost".to_string());
        let entry = self.ensure_peer(target_id.clone(), target_addr, server_name, false);
        if entry.relaying() && !entry.probe_due() {
            return Err(format!("{target_id} is unreachable from {} too", self.id).into());
        }
        let timeout = Duration::from_millis(ms).min(max_timeout);
        let relayed_body = parts(&[origin_id.as_str().as_bytes(), &[inner], inner_body]);
        match kind {
            1 => {
                // Request/Response
                match self
                    .request_direct(&entry, MESH_RELAYED, &relayed_body, timeout)
                    .await
                {
                    Ok(frame) => {
                        entry.direct_ok();
                        Ok(frame)
                    }
                    Err(e) => {
                        entry.direct_failed();
                        Err(e)
                    }
                }
            }
            3 => {
                // Push
                match self
                    .push_direct(&entry, MESH_RELAYED, &relayed_body, timeout)
                    .await
                {
                    Ok(()) => {
                        entry.direct_ok();
                        Ok(Vec::new())
                    }
                    Err(e) => {
                        entry.direct_failed();
                        Err(e)
                    }
                }
            }
            KIND_DATAGRAM => {
                // Try direct datagram first; if too large, fall back to direct push.
                match self
                    .send_datagram_direct(&entry, MESH_RELAYED, &relayed_body)
                    .await
                {
                    Ok(true) => {
                        entry.direct_ok();
                        Ok(Vec::new())
                    }
                    Ok(false) => {
                        self.push_direct(&entry, MESH_RELAYED, &relayed_body, timeout)
                            .await?;
                        entry.direct_ok();
                        Ok(Vec::new())
                    }
                    Err(e) => {
                        entry.direct_failed();
                        Err(e)
                    }
                }
            }
            _ => Err(format!("unknown mesh relay kind {kind}").into()),
        }
    }
}

#[cfg(test)]
mod tests;
