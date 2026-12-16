//! The runtime around raft::Core: elections, replication, snapshots, the
//! disk, membership, map gossip, and the request handlers.
//!
//! Core sits behind a std mutex that is never held across an await. Every
//! state change bumps `changed`; anything waiting re-checks on a bump.

use crate::channel::ChannelHub;
use crate::docs::{self, Docs};
use crate::identity::{self, Device, DeviceKey, DeviceKind, IdentitySource, UserId};
use crate::maps::Maps;
use crate::mesh::{
    self, encode_reply, DeviceId, Mesh, MeshHandler, PeerEntry, PeerInfo, RelayMode,
};
pub(crate) use crate::mesh::{reply, Unavailable};
use crate::raft::{
    self, AppendReq, AppendResp, Core, Machine, Member, Outbound, Role, SnapChunk, VoteReq,
    VoteResp,
};
use crate::transport::{self, parts, Blobs, Identity};
use crate::wal::{Snapshot, Wal};
use crate::{Peer, Result};
use bytes::Bytes;
use quinn::{Connection, RecvStream, SendStream};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch, Notify};
use tokio::task::JoinSet;

// Client requests: anyone who can reach the node (and passes `allow`).
pub(crate) const APPEND: u8 = 1;
pub(crate) const FOLLOW: u8 = 2;
pub(crate) const LEN: u8 = 3;
pub(crate) const MAP_SET: u8 = 4;
pub(crate) const MAP_REMOVE: u8 = 5;
pub(crate) const MAP_GET: u8 = 6;
pub(crate) const MAP_ENTRIES: u8 = 7;
pub(crate) const MAP_WATCH: u8 = 8;
pub(crate) const MEMBERS: u8 = 9;
pub(crate) const TRIM: u8 = 10;
pub(crate) const FIRST: u8 = 11;
pub(crate) const STATUS: u8 = 12;
pub(crate) const MAP_KEYS: u8 = 13;
// Peer requests: only from a member of the cluster.
const VOTE: u8 = 20;
const APPEND_ENTRIES: u8 = 21;
const FORWARD: u8 = 22;
const READ_INDEX: u8 = 23;
const MAP_PUSH: u8 = 24;
const MAP_PULL: u8 = 25;
const SNAPSHOT_CHUNK: u8 = 26;
const TIMEOUT_NOW: u8 = 27;
const PROPOSE: u8 = 28;
const JOIN: u8 = 29;
const LEAVE: u8 = 30;
/// "Deliver this to that member for me": when one member cannot reach
/// another directly, a third that reaches both carries the request.
const RELAY: u8 = 31;
/// A request carried by RELAY, as it arrives at its target.
const RELAYED: u8 = 32;

/// Requests a member may carry for another. Never RELAY or RELAYED: one hop.
fn relayable(role: u8) -> bool {
    matches!(
        role,
        VOTE | APPEND_ENTRIES
            | FORWARD
            | READ_INDEX
            | MAP_PUSH
            | MAP_PULL
            | SNAPSHOT_CHUNK
            | TIMEOUT_NOW
            | PROPOSE
            | JOIN
            | LEAVE
            | docs::DOC_PUSH
            | docs::DOC_VERSIONS
    )
}

const RPC_TIMEOUT: Duration = mesh::RPC_TIMEOUT;
/// A follower that has heard from no leader for this long cannot serve
/// streams; it says so, and clients go elsewhere. Longer than an election.
const CUT_OFF: Duration = Duration::from_secs(5);
/// How long a write or a read keeps trying across leader changes.
pub(crate) const DEADLINE: Duration = Duration::from_secs(10);
const PULL_EVERY: Duration = Duration::from_secs(1);
const FOLLOW_BATCH: usize = 256;
const SNAPSHOT_CHUNK_BYTES: usize = 1 << 20;
const EPHEMERAL_CAP: usize = 100_000;

#[derive(Clone)]
enum Caller {
    /// Not a cluster member: may use streams and maps, if allowed.
    Client(Option<Vec<String>>),
    /// A member. With certificates: the addresses its certificate covers
    /// (several nodes on one machine share a name).
    Peer(Option<Arc<Vec<SocketAddr>>>),
}

pub(crate) struct Config {
    pub bind: SocketAddr,
    pub peers: Vec<Peer>,
    pub identity: Option<Identity>,
    pub dir: PathBuf,
    /// Join a running cluster through these nodes instead of bootstrapping.
    pub join: Option<Vec<Peer>>,
    /// Certificate names allowed to act as clients. None: anyone.
    pub allow: Option<Vec<String>>,
    pub snapshot_every: u64,
    /// A cluster secured by a shared secret: its derived CA.
    pub cluster: Option<Arc<transport::ClusterCa>>,
    pub device_key: Option<DeviceKey>,
    pub identity_source: Option<Arc<dyn IdentitySource>>,
}

/// Memory-only streams: ordered by this node, gone on restart.
#[derive(Default)]
struct Ephemeral {
    streams: HashMap<String, (u64, VecDeque<Bytes>)>,
}

pub(crate) struct Shared {
    pub me: SocketAddr,
    pub id: DeviceId,
    device_key: Option<DeviceKey>,
    local_device: Mutex<Device>,
    core: Mutex<Core>,
    maps: Maps,
    docs: Arc<Docs>,
    map_tx: broadcast::Sender<(String, Vec<u8>)>,
    ephemeral: Mutex<Ephemeral>,
    changed: watch::Sender<u64>,
    disk_kick: Notify,
    mesh: Option<Arc<Mesh>>,
    channels: Arc<ChannelHub>,
    replicators: Mutex<HashMap<SocketAddr, tokio::task::JoinHandle<()>>>,
    stop: watch::Sender<bool>,
    identity: Option<Identity>,
    identity_source: Option<Arc<dyn IdentitySource>>,
    /// Certificates in use: peer requests must carry a member's certificate.
    secure: bool,
    allow: Option<Vec<String>>,
    /// With a cluster secret: the CA its links trust and are trusted by.
    cluster: Option<Arc<transport::ClusterCa>>,
    /// A snapshot arriving from the leader, chunk by chunk.
    incoming: Mutex<Option<(u64, Vec<u8>)>>,
    /// The membership version links were last built for.
    linked_version: std::sync::atomic::AtomicU64,
    /// While joining: the membership the cluster reported, so this node can
    /// recognise the leader before its own log says who the members are.
    trusted: Mutex<Vec<Member>>,
    started: Instant,
}

fn unavailable(why: impl Into<String>) -> crate::Error {
    mesh::unavailable(why)
}

pub(crate) fn index(out: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(
        out.try_into().map_err(|_| "malformed index")?,
    ))
}

fn member(p: &Peer, voter: bool) -> Member {
    Member {
        addr: p.addr,
        name: p.name.clone(),
        voter,
    }
}

pub(crate) fn encode_members(c: &[Member]) -> Vec<u8> {
    raft::encode_config(c)
}

pub(crate) fn decode_members(b: &[u8]) -> Result<Vec<Member>> {
    raft::decode_config(b)
}

const NONE: u64 = u64::MAX;

/// `parts[addr, role, term, leader, last, commit, applied, snapshot, stopped,
/// then per member: addr, name, voter, matched, heard_ms]`. NONE marks absent.
pub(crate) fn encode_status(s: &crate::Status) -> Vec<u8> {
    let opt = |v: Option<u64>| v.unwrap_or(NONE).to_be_bytes();
    let role = [match s.role {
        crate::Role::Leader => 0u8,
        crate::Role::Follower => 1,
        crate::Role::Candidate => 2,
    }];
    let head: Vec<Vec<u8>> = vec![
        s.addr.to_string().into_bytes(),
        role.to_vec(),
        s.term.to_be_bytes().to_vec(),
        s.leader
            .map(|l| l.to_string())
            .unwrap_or_default()
            .into_bytes(),
        s.last_index.to_be_bytes().to_vec(),
        s.commit.to_be_bytes().to_vec(),
        s.applied.to_be_bytes().to_vec(),
        s.snapshot.to_be_bytes().to_vec(),
        s.stopped.clone().unwrap_or_default().into_bytes(),
    ];
    let mut pieces: Vec<Vec<u8>> = head;
    for m in &s.members {
        pieces.push(m.addr.to_string().into_bytes());
        pieces.push(m.name.clone().unwrap_or_default().into_bytes());
        pieces.push(vec![m.voter as u8]);
        pieces.push(opt(m.matched).to_vec());
        pieces.push(opt(m.last_heard.map(|d| d.as_millis() as u64)).to_vec());
    }
    let refs: Vec<&[u8]> = pieces.iter().map(Vec::as_slice).collect();
    parts(&refs)
}

pub(crate) fn decode_status(body: &[u8]) -> Result<crate::Status> {
    let mut b = Blobs::new(body);
    let opt = |v: u64| (v != NONE).then_some(v);
    let text = |s: String| (!s.is_empty()).then_some(s);
    let addr = b.text()?.parse()?;
    let role = match b.take()? {
        [0] => crate::Role::Leader,
        [2] => crate::Role::Candidate,
        _ => crate::Role::Follower,
    };
    let term = b.u64()?;
    let leader = match b.text()? {
        s if s.is_empty() => None,
        s => Some(s.parse()?),
    };
    let (last_index, commit, applied, snapshot) = (b.u64()?, b.u64()?, b.u64()?, b.u64()?);
    let stopped = text(b.text()?);
    let mut members = Vec::new();
    while !b.is_empty() {
        members.push(crate::MemberStatus {
            addr: b.text()?.parse()?,
            name: text(b.text()?),
            voter: b.take()? == [1],
            matched: opt(b.u64()?),
            last_heard: opt(b.u64()?).map(Duration::from_millis),
        });
    }
    Ok(crate::Status {
        addr,
        role,
        term,
        leader,
        last_index,
        commit,
        applied,
        snapshot,
        members,
        stopped,
    })
}

/// Where a node keeps its log, maps and keys: one directory per address.
fn node_dir(base: &std::path::Path, addr: SocketAddr) -> PathBuf {
    base.join(addr.to_string().replace([':', '.', '[', ']'], "_"))
}

pub(crate) fn start(cfg: Config) -> Result<Arc<Shared>> {
    // Port 0 is a new address, and so a new node, every time: nothing to keep.
    let reset_key = transport::reset_key(
        (cfg.bind.port() != 0)
            .then(|| node_dir(&cfg.dir, cfg.bind))
            .as_deref(),
    )?;
    let endpoint = match (&cfg.identity, &cfg.cluster) {
        (Some(id), Some(ca)) => transport::server_endpoint_cluster(cfg.bind, id, ca, &reset_key)?,
        (Some(id), None) => transport::server_endpoint_cert(cfg.bind, id, &reset_key)?,
        (None, _) => transport::server_endpoint_local(cfg.bind, &reset_key)?,
    };
    let solo = cfg.peers.is_empty() && cfg.join.is_none();
    let me = if solo {
        endpoint.local_addr()?
    } else {
        cfg.bind
    };
    let my_name = cfg.identity.as_ref().and_then(|i| i.name());
    let dir = node_dir(&cfg.dir, me);
    let (wal, loaded) = Wal::open(&dir.join("raft"))?;
    let maps = Maps::open(dir.join("maps"))?;
    let docs = Docs::open(dir.join("docs"))?;
    let bootstrap = if cfg.join.is_some() {
        Vec::new()
    } else {
        let mut all = vec![Member {
            addr: me,
            name: my_name,
            voter: true,
        }];
        all.extend(cfg.peers.iter().map(|p| member(p, true)));
        all
    };
    let mut core = Core::new(me, bootstrap, Some(wal), loaded, Instant::now())?;
    core.snapshot_every = cfg.snapshot_every;
    let default_peer_cfg = match (&cfg.cluster, &cfg.identity) {
        (Some(ca), Some(id)) => transport::client_config_cluster_peers(id, ca, true)?,
        (None, Some(id)) => transport::client_config(true, Some(id))?,
        _ => transport::client_config(false, None)?,
    };
    let device_id = cfg
        .device_key
        .as_ref()
        .map(DeviceKey::device_id)
        .unwrap_or_else(|| DeviceId::from_addr(me));
    let mesh = Mesh::new(
        device_id.clone(),
        me,
        endpoint,
        default_peer_cfg,
        mesh::DEFAULT_IDLE_TIMEOUT,
    );
    let s = Shared::new(
        me,
        device_id,
        cfg.device_key,
        core,
        maps,
        docs,
        Some(mesh.clone()),
        cfg.identity,
        cfg.identity_source,
        cfg.allow,
        cfg.cluster,
    );
    for p in cfg.peers.iter().chain(cfg.join.iter().flatten()) {
        s.link_for(p)?;
    }
    s.sync_links();
    mesh.start_accept(s.clone());
    tokio::spawn(s.clone().elections());
    tokio::spawn(s.clone().disk());
    tokio::spawn(s.clone().snapshots());
    tokio::spawn(s.clone().gossip());
    tokio::spawn(s.clone().expiry());
    if let Some(seeds) = cfg.join {
        tokio::spawn(s.clone().join(seeds));
    }
    s.kick();
    Ok(s)
}

/// One process, durable on disk, no sockets or ports. A local cluster of one;
/// the log, maps and docs live under `dir` across restarts.
pub(crate) fn local_on_disk(dir: &std::path::Path) -> Result<Arc<Shared>> {
    std::fs::create_dir_all(dir)?;
    // No network identity is needed; only a stable id inside the raft log.
    let me = SocketAddr::from(([127, 0, 0, 1], 1));
    let solo = vec![Member {
        addr: me,
        name: None,
        voter: true,
    }];
    let (wal, loaded) = Wal::open(&dir.join("raft"))?;
    let maps = Maps::open(dir.join("maps"))?;
    let docs = Docs::open(dir.join("docs"))?;
    let core = Core::new(me, solo, Some(wal), loaded, Instant::now())?;
    let id = DeviceId::from_addr(me);
    let s = Shared::new(me, id, None, core, maps, docs, None, None, None, None, None);
    tokio::spawn(s.clone().elections());
    tokio::spawn(s.clone().disk());
    tokio::spawn(s.clone().snapshots());
    tokio::spawn(s.clone().expiry());
    s.kick();
    Ok(s)
}

impl Shared {
    #[allow(clippy::too_many_arguments)]
    fn new(
        me: SocketAddr,
        id: DeviceId,
        device_key: Option<DeviceKey>,
        core: Core,
        maps: Maps,
        docs: Arc<Docs>,
        mesh: Option<Arc<Mesh>>,
        identity: Option<Identity>,
        identity_source: Option<Arc<dyn IdentitySource>>,
        allow: Option<Vec<String>>,
        cluster: Option<Arc<transport::ClusterCa>>,
    ) -> Arc<Self> {
        let local_device = Device {
            id: id.clone(),
            user: UserId::from("local"),
            name: identity::default_device_name(),
            kind: DeviceKind::Server,
            platform: identity::current_platform(),
            encryption_key: device_key.as_ref().map(DeviceKey::x25519_public_key),
        };
        Arc::new(Self {
            me,
            channels: ChannelHub::new(id.clone()),
            id,
            device_key,
            local_device: Mutex::new(local_device),
            core: Mutex::new(core),
            maps,
            docs,
            map_tx: broadcast::channel(1024).0,
            ephemeral: Mutex::new(Ephemeral::default()),
            changed: watch::channel(0).0,
            disk_kick: Notify::new(),
            mesh,
            replicators: Mutex::new(HashMap::new()),
            stop: watch::channel(false).0,
            secure: identity.is_some(),
            identity,
            identity_source,
            allow,
            cluster,
            incoming: Mutex::new(None),
            linked_version: std::sync::atomic::AtomicU64::new(u64::MAX),
            trusted: Mutex::new(Vec::new()),
            started: Instant::now(),
        })
    }

    pub fn docs(&self) -> Arc<Docs> {
        self.docs.clone()
    }

    pub fn local_device(&self) -> Device {
        self.local_device
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn device_key(&self) -> Option<DeviceKey> {
        self.device_key.clone()
    }

    pub fn set_local_device(&self, dev: Device) {
        *self.local_device.lock().unwrap_or_else(|e| e.into_inner()) = dev;
    }

    pub fn mesh(&self) -> Option<Arc<Mesh>> {
        self.mesh.clone()
    }

    pub fn channels(&self) -> Arc<ChannelHub> {
        self.channels.clone()
    }

    pub fn server_name(&self) -> String {
        self.identity
            .as_ref()
            .and_then(|i| i.name())
            .unwrap_or_else(|| "localhost".to_string())
    }

    /// One process, no sockets, no disk.
    pub fn memory() -> Arc<Self> {
        let me = SocketAddr::from(([127, 0, 0, 1], 0));
        let solo = vec![Member {
            addr: me,
            name: None,
            voter: true,
        }];
        let core =
            Core::new(me, solo, None, Default::default(), Instant::now()).expect("an empty core");
        let s = Self::new(
            me,
            DeviceId::from_addr(me),
            None,
            core,
            Maps::memory(),
            Docs::memory(),
            None,
            None,
            None,
            None,
            None,
        );
        tokio::spawn(s.clone().elections());
        tokio::spawn(s.clone().snapshots());
        tokio::spawn(s.clone().expiry());
        s
    }

    fn core(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn bump(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }

    fn kick(&self) {
        self.disk_kick.notify_one();
        for l in self.all_links() {
            l.kick.notify_one();
        }
    }

    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    /// Shut down, or stopped by a disk error: either way this node will
    /// commit and apply nothing more, so a watch here would wait forever.
    fn finished(&self) -> bool {
        self.stopped() || self.core().io_error.is_some()
    }

    /// No leader in reach for a while: streams cannot be served from here.
    /// Maps still can; they need no leader.
    fn cut_off(&self) -> bool {
        if self.started.elapsed() < CUT_OFF {
            return false;
        }
        let c = self.core();
        !c.is_leader() && c.last_contact.is_none_or(|t| t.elapsed() >= CUT_OFF)
    }

    /// Resolves once this node is cut off.
    async fn until_cut_off(&self) {
        while !self.cut_off() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn cut_off_error(&self) -> crate::Error {
        unavailable(format!(
            "{} has heard from no leader for {CUT_OFF:?}",
            self.me
        ))
    }

    pub fn is_leader(&self) -> bool {
        self.core().is_leader()
    }

    pub fn members(&self) -> Vec<Member> {
        self.core().config.clone()
    }

    pub fn status(&self) -> crate::Status {
        let c = self.core();
        let now = Instant::now();
        let leading = c.is_leader();
        let members = c
            .config
            .iter()
            .map(|m| {
                let me = m.addr == self.me;
                let p = c.progress.get(&m.addr);
                crate::MemberStatus {
                    addr: m.addr,
                    name: m.name.clone(),
                    voter: m.voter,
                    matched: match (leading, me) {
                        (true, true) => Some(c.durable),
                        (true, false) => p.map(|p| p.matched),
                        _ => None,
                    },
                    last_heard: p
                        .filter(|_| leading && !me)
                        .map(|p| now.saturating_duration_since(p.last_ack)),
                }
            })
            .collect();
        crate::Status {
            addr: self.me,
            role: match c.role {
                Role::Leader => crate::Role::Leader,
                Role::Follower => crate::Role::Follower,
                Role::Candidate => crate::Role::Candidate,
            },
            term: c.term,
            leader: c.leader,
            last_index: c.last_index(),
            commit: c.commit,
            applied: c.applied,
            snapshot: c.snapshot_index(),
            members,
            stopped: c.io_error.clone(),
        }
    }

    /// Hand leadership to the most caught-up voter, then stop. Without a
    /// voter to take over, just stop.
    pub async fn shutdown_gracefully(self: &Arc<Self>) {
        if self.is_leader() {
            let _ = self.transfer(Instant::now() + 2 * raft::ELECTION_MIN).await;
        }
        let mesh = self.mesh.clone();
        self.shutdown();
        // Let the close reach every client and peer before the process exits,
        // or they only notice at the idle timeout.
        if let Some(m) = mesh {
            m.shutdown_and_wait().await;
        }
    }

    pub fn shutdown(&self) {
        if self.stop.send_replace(true) {
            return;
        }
        trace!("{} shutting down", self.me);
        {
            let mut c = self.core();
            c.stop("node shut down".into());
            c.release_disk();
        }
        self.channels.shutdown();
        for (_, h) in self
            .replicators
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            h.abort();
        }
        if let Some(m) = &self.mesh {
            m.shutdown();
        }
        let _ = self.maps.flush();
        let _ = self.docs.flush();
        self.bump();
    }

    // -------------------------------------------------------------- links

    fn all_links(&self) -> Vec<Arc<PeerEntry>> {
        self.mesh.as_ref().map(|m| m.members()).unwrap_or_default()
    }

    fn link(&self, addr: SocketAddr) -> Option<Arc<PeerEntry>> {
        self.mesh.as_ref().and_then(|m| m.peer_by_addr(addr))
    }

    fn link_for(&self, p: &Peer) -> Result<Arc<PeerEntry>> {
        let mesh = self.mesh.as_ref().ok_or("node has no mesh")?;
        if let Some(l) = mesh.peer_by_addr(p.addr) {
            return Ok(l);
        }
        let cfg = match (&self.cluster, &self.identity) {
            (Some(ca), Some(id)) => transport::client_config_cluster(id, ca)?,
            _ => transport::client_config(p.name.is_some(), self.identity.as_ref())?,
        };
        Ok(mesh.upsert_peer(
            PeerInfo {
                id: DeviceId::from_addr(p.addr),
                addr: p.addr,
                server_name: p.server_name().to_string(),
                is_member: true,
            },
            cfg,
        ))
    }

    /// Links and replicators follow the membership in the log.
    fn sync_links(self: &Arc<Self>) {
        let members = self.members();
        for m in &members {
            if m.addr != self.me {
                let _ = self.link_for(&Peer {
                    addr: m.addr,
                    name: m.name.clone(),
                });
            }
        }
        let mut reps = self.replicators.lock().unwrap_or_else(|e| e.into_inner());
        reps.retain(|addr, h| {
            let keep = members.iter().any(|m| m.addr == *addr) && !h.is_finished();
            if !keep {
                h.abort();
            }
            keep
        });
        for m in &members {
            if m.addr == self.me || reps.contains_key(&m.addr) {
                continue;
            }
            if let Some(l) = self.link(m.addr) {
                reps.insert(m.addr, tokio::spawn(self.clone().replicate(l)));
            }
        }
    }

    /// Wait for the next state change. Err on stop or at `deadline`.
    async fn wait(&self, rx: &mut watch::Receiver<u64>, deadline: Instant) -> Result<()> {
        if self.stopped() {
            return Err("node stopped".into());
        }
        match tokio::time::timeout_at(deadline.into(), rx.changed()).await {
            Ok(Ok(())) if !self.stopped() => Ok(()),
            Ok(_) => Err("node stopped".into()),
            Err(_) => Err("timed out".into()),
        }
    }

    /// Like wait, but returns after 100 ms anyway: for retrying a peer.
    async fn pause(&self, rx: &mut watch::Receiver<u64>, deadline: Instant) -> Result<()> {
        let soon = deadline.min(Instant::now() + Duration::from_millis(100));
        let _ = tokio::time::timeout_at(soon.into(), rx.changed()).await;
        if self.stopped() {
            return Err("node stopped".into());
        }
        if Instant::now() >= deadline {
            return Err("timed out".into());
        }
        Ok(())
    }

    // ------------------------------------------------------------- writes

    /// Commit a command, from here or via the leader. Retries across leader
    /// changes; appends carry (client, seq), so a retry applies once.
    async fn commit(self: &Arc<Self>, cmd: Bytes, forward: Option<(u8, Vec<u8>)>) -> Result<u64> {
        let started = Instant::now();
        let out = self.commit_inner(cmd, forward.clone()).await;
        if crate::tracing() && started.elapsed() > Duration::from_millis(40) {
            let how = if forward.is_some() && !self.is_leader() {
                "forwarded"
            } else {
                "local"
            };
            trace!(
                "{} slow commit ({how}): {:?} -> {:?}",
                self.me,
                started.elapsed(),
                out.as_ref().map(|_| ())
            );
        }
        out
    }

    async fn commit_inner(
        self: &Arc<Self>,
        cmd: Bytes,
        forward: Option<(u8, Vec<u8>)>,
    ) -> Result<u64> {
        let deadline = Instant::now() + DEADLINE;
        let mut rx = self.changed.subscribe();
        let mut why = String::from("no leader");
        loop {
            if self.stopped() {
                return Err(unavailable("node stopped"));
            }
            if self.cut_off() {
                return Err(self.cut_off_error());
            }
            let proposed = {
                let mut c = self.core();
                let r = c.propose(cmd.clone());
                if r.is_ok() {
                    c.apply();
                }
                r
            };
            match proposed {
                Ok(done) => {
                    self.bump();
                    self.kick();
                    match tokio::time::timeout_at(deadline.into(), done).await {
                        Ok(Ok(Ok(idx))) => return Ok(idx),
                        Ok(Ok(Err(e))) => why = e,
                        Ok(Err(_)) => why = "node stopped".into(),
                        Err(_) => {
                            return Err(format!(
                                "write not confirmed within {DEADLINE:?}; it may still commit"
                            )
                            .into())
                        }
                    }
                    continue;
                }
                Err(Some(leader)) => match &forward {
                    None => return Err("not the leader".into()),
                    Some((role, body)) => {
                        // A leader killed outright closes nothing, so waiting
                        // on it can take the whole deadline. Retry as soon as
                        // a new leader is known: (client, seq) makes it safe.
                        let left = deadline.saturating_duration_since(Instant::now());
                        tokio::select! {
                            r = self.call_peer(leader, *role, body.clone(), left) => match r {
                                Ok(out) => return index(&out),
                                Err(e) => why = e.to_string(),
                            },
                            _ = self.leader_moved(leader) => {
                                why = format!("{leader} stopped leading");
                                continue;
                            }
                        }
                    }
                },
                Err(None) => {}
            }
            if self.pause(&mut rx, deadline).await.is_err() {
                return Err(format!("write failed: {why}").into());
            }
        }
    }

    /// Resolves once this node knows a leader other than `from` (itself
    /// included), or stops.
    async fn leader_moved(&self, from: SocketAddr) {
        let mut rx = self.changed.subscribe();
        loop {
            if self.stopped() || self.core().leader.is_some_and(|l| l != from) {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub async fn append(self: &Arc<Self>, body: Vec<u8>, forward: bool) -> Result<u64> {
        let cmd = raft::append_command(&body, raft::wall_ms())?;
        self.commit(cmd, forward.then_some((FORWARD, body))).await
    }

    pub async fn trim(self: &Arc<Self>, name: &str, before: u64) -> Result<()> {
        let body = parts(&[&[0u8], name.as_bytes(), &before.to_be_bytes()]);
        self.commit(raft::trim_command(name, before), Some((PROPOSE, body)))
            .await
            .map(drop)
    }

    async fn call_peer(
        &self,
        addr: SocketAddr,
        role: u8,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        let link = self.link(addr).ok_or("the leader is not a known member")?;
        self.rpc(&link, role, body, timeout).await
    }

    // -------------------------------------------------------------- reads

    /// ReadIndex: an index such that reading once it is applied is
    /// linearizable. The leader confirms it still leads; followers ask it.
    async fn read_index(self: &Arc<Self>, forward: bool, deadline: Instant) -> Result<u64> {
        enum Next {
            Confirm(u64),
            Ask(SocketAddr),
            Wait,
        }
        let mut rx = self.changed.subscribe();
        loop {
            if forward && self.cut_off() {
                return Err(self.cut_off_error());
            }
            let next = {
                let c = self.core();
                if c.is_leader() {
                    if c.commit >= c.term_start {
                        Next::Confirm(c.commit)
                    } else {
                        Next::Wait
                    }
                } else if !forward {
                    return Err("not the leader".into());
                } else if let Some(l) = c.leader {
                    Next::Ask(l)
                } else {
                    Next::Wait
                }
            };
            match next {
                Next::Confirm(idx) => {
                    let since = Instant::now();
                    self.kick();
                    loop {
                        {
                            let c = self.core();
                            if !c.is_leader() {
                                break;
                            }
                            if c.confirmed_since(since) {
                                return Ok(idx);
                            }
                        }
                        self.wait(&mut rx, deadline).await?;
                    }
                }
                Next::Ask(l) => {
                    if let Ok(out) = self.call_peer(l, READ_INDEX, Vec::new(), RPC_TIMEOUT).await {
                        if let Ok(idx) = index(&out) {
                            return Ok(idx);
                        }
                    }
                    self.pause(&mut rx, deadline).await?;
                }
                Next::Wait => self.pause(&mut rx, deadline).await?,
            }
        }
    }

    async fn applied(&self, idx: u64, deadline: Instant) -> Result<()> {
        let mut rx = self.changed.subscribe();
        loop {
            if self.core().applied >= idx {
                return Ok(());
            }
            self.wait(&mut rx, deadline).await?;
        }
    }

    /// Linearizable: counts every append acknowledged before the call.
    pub async fn len(self: &Arc<Self>, name: &str) -> Result<u64> {
        let deadline = Instant::now() + DEADLINE;
        let idx = self.read_index(true, deadline).await?;
        self.applied(idx, deadline).await?;
        Ok(self.core().machine.len(name))
    }

    /// The first index still held, after trimming and expiry. Linearizable.
    pub async fn first(self: &Arc<Self>, name: &str) -> Result<u64> {
        let deadline = Instant::now() + DEADLINE;
        let idx = self.read_index(true, deadline).await?;
        self.applied(idx, deadline).await?;
        Ok(self.core().machine.first(name))
    }

    /// Committed entries of `name` from `next`, waiting when caught up.
    /// Returns where the batch starts: later than `next` if entries were trimmed.
    /// None once the node is finished and the caller has everything it applied:
    /// a remote watcher then moves to another node and resumes there.
    async fn batch(
        &self,
        name: &str,
        next: u64,
        rx: &mut watch::Receiver<u64>,
    ) -> Option<(u64, Vec<Bytes>)> {
        loop {
            let (start, b) = self.core().machine.since(name, next, FOLLOW_BATCH);
            if !b.is_empty() {
                return Some((start, b));
            }
            if self.finished() || rx.changed().await.is_err() {
                return None;
            }
        }
    }

    pub fn follow(self: &Arc<Self>, name: String, from: u64) -> mpsc::Receiver<(u64, Bytes)> {
        let (tx, out) = mpsc::channel(FOLLOW_BATCH);
        let s = self.clone();
        tokio::spawn(async move {
            let mut rx = s.changed.subscribe();
            let mut next = from;
            loop {
                let batch = tokio::select! {
                    b = s.batch(&name, next, &mut rx) => b,
                    _ = tx.closed() => None,
                };
                let Some((start, batch)) = batch else { return };
                next = start;
                for e in batch {
                    if tx.send((next, e)).await.is_err() {
                        return;
                    }
                    next += 1;
                }
            }
        });
        out
    }

    async fn follow_remote(self: &Arc<Self>, body: &[u8], send: &mut SendStream) -> Result<()> {
        let mut b = Blobs::new(body);
        let (name, mut next, ephemeral) = (b.text()?, b.u64()?, b.take()? == [1]);
        let gone = send.stopped();
        tokio::pin!(gone);
        if ephemeral {
            let mut rx = self.follow_ephemeral(name, next);
            loop {
                // A quiet stream must not keep a departed watcher's task alive.
                let item = tokio::select! {
                    r = rx.recv() => r,
                    _ = &mut gone => None,
                };
                let Some((i, e)) = item else { return Ok(()) };
                transport::put(send, &parts(&[&i.to_be_bytes(), &e])).await?;
            }
        }
        let mut rx = self.changed.subscribe();
        loop {
            let batch = tokio::select! {
                b = self.batch(&name, next, &mut rx) => b,
                _ = &mut gone => None,
                // Nothing new can arrive here: end the watch, so the client
                // resumes it on a node that can still follow the log.
                _ = self.until_cut_off() => None,
            };
            let Some((start, batch)) = batch else {
                return Ok(());
            };
            next = start;
            for e in batch {
                transport::put(send, &parts(&[&next.to_be_bytes(), &e])).await?;
                next += 1;
            }
        }
    }

    // --------------------------------------------------- ephemeral streams

    /// Ordered by this node alone: no consensus, no disk, no replication.
    pub fn append_ephemeral(&self, name: &str, payloads: Vec<Bytes>) -> u64 {
        let first = {
            let mut e = self.ephemeral.lock().unwrap_or_else(|e| e.into_inner());
            let (base, q) = e.streams.entry(name.to_string()).or_default();
            let first = *base + q.len() as u64;
            q.extend(payloads);
            // ponytail: a fixed in-memory cap; make it per stream if needed.
            let over = q.len().saturating_sub(EPHEMERAL_CAP);
            q.drain(..over);
            *base += over as u64;
            first
        };
        self.bump();
        first
    }

    pub fn ephemeral_len(&self, name: &str) -> u64 {
        let e = self.ephemeral.lock().unwrap_or_else(|e| e.into_inner());
        e.streams.get(name).map_or(0, |(b, q)| b + q.len() as u64)
    }

    fn ephemeral_since(&self, name: &str, from: u64) -> (u64, Vec<Bytes>) {
        let e = self.ephemeral.lock().unwrap_or_else(|e| e.into_inner());
        match e.streams.get(name) {
            Some((base, q)) => {
                let start = from.max(*base);
                let out = q
                    .iter()
                    .skip((start - base) as usize)
                    .take(FOLLOW_BATCH)
                    .cloned()
                    .collect();
                (start, out)
            }
            None => (from, Vec::new()),
        }
    }

    pub fn follow_ephemeral(
        self: &Arc<Self>,
        name: String,
        from: u64,
    ) -> mpsc::Receiver<(u64, Bytes)> {
        let (tx, out) = mpsc::channel(FOLLOW_BATCH);
        let s = self.clone();
        tokio::spawn(async move {
            let mut rx = s.changed.subscribe();
            let mut next = from;
            loop {
                let (start, batch) = s.ephemeral_since(&name, next);
                if batch.is_empty() {
                    tokio::select! {
                        r = rx.changed() => if r.is_err() || s.stopped() { return },
                        _ = tx.closed() => return,
                    }
                    continue;
                }
                next = start;
                for e in batch {
                    if tx.send((next, e)).await.is_err() {
                        return;
                    }
                    next += 1;
                }
            }
        });
        out
    }

    // --------------------------------------------------------------- maps

    pub async fn map_set(self: &Arc<Self>, name: &str, key: &str, val: Vec<u8>) -> Result<()> {
        let update = self.maps.set(name, key, val)?;
        let _ = self
            .map_tx
            .send((name.to_string(), key.as_bytes().to_vec()));
        self.share(name, update).await
    }

    pub async fn map_remove(self: &Arc<Self>, name: &str, key: &str) -> Result<()> {
        let update = self.maps.remove(name, key)?;
        let _ = self
            .map_tx
            .send((name.to_string(), key.as_bytes().to_vec()));
        self.share(name, update).await
    }

    pub async fn map_remove_many(self: &Arc<Self>, name: &str, keys: &[String]) -> Result<()> {
        let update = self.maps.remove_many(name, keys)?;
        for key in keys {
            let _ = self
                .map_tx
                .send((name.to_string(), key.as_bytes().to_vec()));
        }
        self.share(name, update).await
    }

    /// Rewrite a local map's snapshot with only its live values. Refused on
    /// a networked node: other members may still need the dropped history.
    pub async fn map_compact(self: &Arc<Self>, name: &str) -> Result<()> {
        if self.mesh.is_some() {
            return Err("map compaction is only for a local node".into());
        }
        self.maps.compact(name)
    }

    pub fn map_get(&self, name: &str, key: &str) -> Option<Vec<u8>> {
        self.maps.get(name, key)
    }

    pub fn map_entries(&self, name: &str) -> Vec<(String, Vec<u8>)> {
        self.maps.entries(name)
    }

    pub fn map_keys(&self, name: &str) -> Vec<String> {
        self.maps.keys(name)
    }

    fn map_import(&self, name: &str, update: &[u8]) -> Result<()> {
        for key in self.maps.import(name, update)? {
            let _ = self.map_tx.send((name.to_string(), key.into_bytes()));
        }
        Ok(())
    }

    /// Every change to `name`, local or remote: (key, new value or None).
    pub fn map_watch(self: &Arc<Self>, name: String) -> mpsc::Receiver<(String, Option<Vec<u8>>)> {
        let (tx, out) = mpsc::channel(256);
        let mut sub = self.map_tx.subscribe();
        let s = self.clone();
        tokio::spawn(async move {
            loop {
                let key = tokio::select! {
                    k = sub.recv() => k,
                    _ = tx.closed() => return,
                };
                let keys = match key {
                    Ok((n, k)) if n == name => vec![String::from_utf8_lossy(&k).into_owned()],
                    Ok(_) => continue,
                    // Fell behind: report every key, so nothing is missed.
                    Err(broadcast::error::RecvError::Lagged(_)) => s.maps.keys(&name),
                    Err(broadcast::error::RecvError::Closed) => return,
                };
                for k in keys {
                    let v = s.maps.get(&name, &k);
                    if tx.send((k, v)).await.is_err() {
                        return;
                    }
                }
            }
        });
        out
    }

    async fn map_watch_remote(self: &Arc<Self>, body: &[u8], send: &mut SendStream) -> Result<()> {
        let name = Blobs::new(body).text()?;
        let mut rx = self.map_watch(name);
        // Subscribed: an empty frame tells the client so, and its watch() returns
        // only now, so no change made after that can slip past.
        transport::put(send, &[]).await?;
        let gone = send.stopped();
        tokio::pin!(gone);
        loop {
            let change = tokio::select! {
                c = rx.recv() => c,
                _ = &mut gone => None,
            };
            let Some((k, v)) = change else { return Ok(()) };
            let frame = match v {
                Some(v) => parts(&[k.as_bytes(), &[1], &v]),
                None => parts(&[k.as_bytes(), &[0], b""]),
            };
            transport::put(send, &frame).await?;
        }
    }

    /// Push to every member now, and be on local disk before returning.
    async fn share(self: &Arc<Self>, name: &str, update: Vec<u8>) -> Result<()> {
        let body = parts(&[name.as_bytes(), &update]);
        for l in self.all_links() {
            let (s, body) = (self.clone(), body.clone());
            tokio::spawn(async move {
                let _ = s.rpc(&l, MAP_PUSH, body, RPC_TIMEOUT).await;
            });
        }
        let s = self.clone();
        let failed = tokio::task::spawn_blocking(move || s.maps.flush())
            .await
            .map_err(|e| e.to_string())?;
        // Another map failing to save is not this write's problem.
        match failed.into_iter().find(|(n, _)| n == name) {
            Some((_, e)) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// Push a local doc update to voting members (for durability) and flush to
    /// local disk. Interested subscribers receive it via `doc_watch_remote`.
    pub fn doc_share(self: &Arc<Self>, name: &str, update: Vec<u8>) {
        if update.is_empty() {
            return;
        }
        let body = parts(&[name.as_bytes(), &update, &[1]]);
        let voters: Vec<SocketAddr> = self
            .core()
            .config
            .iter()
            .filter(|m| m.voter && m.addr != self.me)
            .map(|m| m.addr)
            .collect();
        for l in self.all_links() {
            if !voters.contains(&l.info.addr) {
                continue;
            }
            let (s, body) = (self.clone(), body.clone());
            tokio::spawn(async move {
                let _ = s.rpc(&l, docs::DOC_PUSH, body, RPC_TIMEOUT).await;
            });
        }
        let s = self.clone();
        tokio::task::spawn_blocking(move || {
            let _ = s.docs.flush();
        });
    }

    async fn doc_watch_remote(self: &Arc<Self>, body: &[u8], send: &mut SendStream) -> Result<()> {
        let mut b = Blobs::new(body);
        let name = b.text()?;
        let client_vv = b.take()?.to_vec();
        // Subscribe BEFORE exporting missing updates so nothing slips between.
        let mut rx = self.docs.subscribe_updates();
        self.docs.add_interest(&name);
        struct InterestGuard(Arc<Docs>, String);
        impl Drop for InterestGuard {
            fn drop(&mut self) {
                self.0.remove_interest(&self.1);
            }
        }
        let _guard = InterestGuard(self.docs.clone(), name.clone());

        // Ack: subscribed.
        transport::put(send, &[]).await?;
        let initial = self.docs.export_missing(&name, &client_vv)?;
        if !initial.is_empty() {
            transport::put(send, &initial).await?;
        }
        let gone = send.stopped();
        tokio::pin!(gone);
        let mut stop = self.stop.subscribe();
        loop {
            let ev = tokio::select! {
                r = rx.recv() => r,
                _ = &mut gone => return Ok(()),
                _ = stop.changed() => return Ok(()),
            };
            match ev {
                Ok((n, up)) if n == name && !up.is_empty() => {
                    transport::put(send, &up).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let full = self.docs.export_all(&name)?;
                    if !full.is_empty() {
                        transport::put(send, &full).await?;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return Ok(()),
            }
        }
    }

    /// Anti-entropy: pull whatever a push missed, and snapshot to disk.
    async fn gossip(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        loop {
            tokio::select! {
                _ = stop.changed() => return,
                _ = tokio::time::sleep(PULL_EVERY) => {}
            }
            for l in self.all_links() {
                if let Ok(missing) = self
                    .rpc(&l, MAP_PULL, self.maps.versions(), RPC_TIMEOUT)
                    .await
                {
                    for (name, keys) in self.maps.import_all(&missing).unwrap_or_default() {
                        for k in keys {
                            let _ = self.map_tx.send((name.clone(), k.into_bytes()));
                        }
                    }
                }
                if let Ok(missing_docs) = self
                    .rpc(
                        &l,
                        docs::DOC_VERSIONS,
                        self.docs.all_versions(),
                        RPC_TIMEOUT,
                    )
                    .await
                {
                    let _ = self.docs.import_all(&missing_docs);
                }
            }
            let s = self.clone();
            if let Ok(failed) = tokio::task::spawn_blocking(move || {
                let f = s.maps.flush();
                let _ = s.docs.flush();
                f
            })
            .await
            {
                for (name, e) in failed {
                    trace!("{} could not save map {name:?}: {e}", self.me);
                }
            }
        }
    }

    // --------------------------------------------------------- membership

    /// Ask the cluster to add this node, then wait until it is a voter.
    async fn join(self: Arc<Self>, seeds: Vec<Peer>) {
        let me = Member {
            addr: self.me,
            name: self.identity.as_ref().and_then(|i| i.name()),
            voter: true,
        };
        let body = encode_members(std::slice::from_ref(&me));
        let mut stop = self.stop.subscribe();
        loop {
            if self.core().is_voter(self.me) {
                trace!("{} joined the cluster", self.me);
                return;
            }
            for p in &seeds {
                if let Some(l) = self.link(p.addr) {
                    match self.rpc(&l, JOIN, body.clone(), DEADLINE).await {
                        Ok(config) => {
                            if let Ok(c) = decode_members(&config) {
                                for m in c.iter().filter(|m| m.addr != self.me) {
                                    let _ = self.link_for(&Peer {
                                        addr: m.addr,
                                        name: m.name.clone(),
                                    });
                                }
                                *self.trusted.lock().unwrap_or_else(|e| e.into_inner()) = c;
                            }
                            break;
                        }
                        Err(e) => trace!("{} join via {}: {e}", self.me, p.addr),
                    }
                }
            }
            tokio::select! {
                _ = stop.changed() => return,
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    }

    /// Commit a membership change, one server at a time.
    async fn change(
        self: &Arc<Self>,
        edit: impl Fn(&[Member]) -> Option<Vec<Member>>,
    ) -> Result<()> {
        let deadline = Instant::now() + DEADLINE;
        let mut rx = self.changed.subscribe();
        loop {
            let proposed = {
                let mut c = self.core();
                if !c.is_leader() {
                    return Err("not the leader".into());
                }
                match edit(&c.config) {
                    None => return Ok(()),
                    Some(next) => c.propose_config(next),
                }
            };
            match proposed {
                Ok(done) => {
                    self.bump();
                    self.sync_links();
                    self.kick();
                    match tokio::time::timeout_at(deadline.into(), done).await {
                        Ok(Ok(Ok(_))) => continue,
                        Ok(Ok(Err(e))) => return Err(e.into()),
                        _ => return Err("membership change not confirmed".into()),
                    }
                }
                Err(e) if e.contains("in progress") => self.pause(&mut rx, deadline).await?,
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Leader side of a join: add as a learner now; catching up and the
    /// promotion to voter follow (thesis 4.2.1), so a slow joiner never
    /// stalls commits. `wait`: return only once it votes.
    async fn admit(self: &Arc<Self>, m: Member, wait: bool) -> Result<()> {
        let learner = Member {
            voter: false,
            ..m.clone()
        };
        self.change(|c| {
            if c.iter().any(|x| x.addr == m.addr) {
                return None;
            }
            let mut next = c.to_vec();
            next.push(learner.clone());
            Some(next)
        })
        .await?;
        if wait {
            return self.promote(m).await;
        }
        let s = self.clone();
        tokio::spawn(async move {
            if let Err(e) = s.promote(m.clone()).await {
                trace!("{} could not promote {}: {e}", s.me, m.addr);
            }
        });
        Ok(())
    }

    async fn promote(self: &Arc<Self>, m: Member) -> Result<()> {
        // A large snapshot can take a while to reach a new node.
        let deadline = Instant::now() + 6 * DEADLINE;
        let mut rx = self.changed.subscribe();
        while !self.core().caught_up(m.addr) {
            self.wait(&mut rx, deadline).await?;
        }
        self.change(|c| {
            let mut next = c.to_vec();
            let x = next.iter_mut().find(|x| x.addr == m.addr)?;
            if x.voter {
                return None;
            }
            x.voter = true;
            Some(next)
        })
        .await
    }

    pub async fn remove_member(self: &Arc<Self>, addr: SocketAddr) -> Result<()> {
        if !self.is_leader() {
            let leader = self.core().leader.ok_or("no leader")?;
            return self
                .call_peer(leader, LEAVE, addr.to_string().into_bytes(), DEADLINE)
                .await
                .map(drop);
        }
        self.change(|c| {
            let mut next = c.to_vec();
            let before = next.len();
            next.retain(|x| x.addr != addr);
            (next.len() != before).then_some(next)
        })
        .await
    }

    pub async fn add_member(self: &Arc<Self>, p: Peer) -> Result<()> {
        let m = member(&p, true);
        if self.is_leader() {
            self.link_for(&p)?;
            return self.admit(m, true).await;
        }
        let leader = self.core().leader.ok_or("no leader")?;
        self.call_peer(leader, JOIN, encode_members(&[m]), DEADLINE)
            .await
            .map(drop)
    }

    /// Leadership transfer (thesis 3.10): bring the best voter up to date,
    /// tell it to campaign at once, and stop taking writes meanwhile.
    async fn transfer(self: &Arc<Self>, deadline: Instant) -> Result<()> {
        let target = {
            let mut c = self.core();
            let t = c.transfer_target().ok_or("no other voter")?;
            c.transferring = true;
            t
        };
        self.kick();
        let mut rx = self.changed.subscribe();
        while !self.core().caught_up(target) {
            if self.wait(&mut rx, deadline).await.is_err() {
                self.core().transferring = false;
                return Err("transfer target did not catch up".into());
            }
        }
        let term = self.core().term;
        trace!("{} hands leadership to {target}", self.me);
        let _ = self
            .call_peer(
                target,
                TIMEOUT_NOW,
                parts(&[&term.to_be_bytes(), self.me.to_string().as_bytes()]),
                RPC_TIMEOUT,
            )
            .await;
        while self.is_leader() {
            if self.wait(&mut rx, deadline).await.is_err() {
                self.core().transferring = false;
                return Err("transfer did not complete".into());
            }
        }
        Ok(())
    }

    // ---------------------------------------------------------- elections

    async fn elections(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        loop {
            let wake = {
                let c = self.core();
                if c.is_leader() {
                    Instant::now() + raft::HEARTBEAT
                } else {
                    c.deadline
                }
            };
            tokio::select! {
                _ = stop.changed() => return,
                _ = tokio::time::sleep_until(wake.into()) => {}
            }
            let round = {
                let mut c = self.core();
                let now = Instant::now();
                if c.is_leader() {
                    if c.check_quorum(now) {
                        trace!("{} lost touch with a majority, stepping down", self.me);
                        drop(c);
                        self.bump();
                    }
                    continue;
                }
                if c.io_error.is_some() || now < c.deadline || !c.is_voter(self.me) {
                    if now >= c.deadline {
                        c.reset_deadline(now);
                    }
                    continue;
                }
                c.reset_deadline(now);
                c.deadline
            };
            self.campaign(Some(round), false).await;
        }
    }

    /// PreVote, then a real election. `force`: after a transfer, skip both
    /// the PreVote and the voters' stickiness.
    async fn campaign(self: &Arc<Self>, round: Option<Instant>, force: bool) {
        if !force && !self.poll(true, false).await {
            return;
        }
        let term = {
            let mut c = self.core();
            let stale = round.is_some_and(|r| c.deadline != r);
            if stale || c.role == Role::Leader || c.io_error.is_some() {
                return;
            }
            c.start_election(Instant::now());
            c.term
        };
        trace!("{} campaigning in term {term}", self.me);
        if self.persisted(0).await.is_err() {
            return;
        }
        let won = self.poll(false, force).await;
        let mut c = self.core();
        if won && c.role == Role::Candidate && c.term == term {
            c.become_leader(Instant::now());
            c.apply();
            trace!("{} leads term {term}", self.me);
            drop(c);
            self.bump();
            self.sync_links();
            self.kick();
        }
    }

    /// One round of (pre-)votes. True once a majority of voters grants.
    async fn poll(self: &Arc<Self>, pre: bool, force: bool) -> bool {
        let (req, quorum, term, voters, me_votes) = {
            let c = self.core();
            (
                c.vote_req(pre, force),
                c.quorum(),
                c.term,
                c.other_voters(),
                c.is_voter(self.me),
            )
        };
        let mut granted = me_votes as usize;
        if granted >= quorum {
            return true;
        }
        let body = req.encode();
        let mut set = JoinSet::new();
        for addr in voters {
            let Some(l) = self.link(addr) else { continue };
            let (s, body) = (self.clone(), body.clone());
            set.spawn(async move { s.rpc(&l, VOTE, body, RPC_TIMEOUT).await });
        }
        while let Some(r) = set.join_next().await {
            let Some(resp) = r
                .ok()
                .and_then(Result::ok)
                .and_then(|o| VoteResp::decode(&o).ok())
            else {
                continue;
            };
            if resp.granted {
                granted += 1;
                if granted >= quorum {
                    return true;
                }
            } else if resp.term > term {
                let mut c = self.core();
                if resp.term > c.term {
                    c.become_follower(resp.term, None);
                }
                drop(c);
                self.bump();
                self.disk_kick.notify_one();
                return false;
            }
        }
        false
    }

    // -------------------------------------------------------- replication

    /// Keeps one follower in sync, one request in flight at a time. Entries
    /// that arrive meanwhile ride in the next request, so batching is free.
    async fn replicate(self: Arc<Self>, link: Arc<PeerEntry>) {
        let mut stop = self.stop.subscribe();
        let peer = link.info.addr;
        loop {
            let out = self.core().outbound(peer);
            let mut again = false;
            match out {
                None => {
                    tokio::select! {
                        _ = stop.changed() => return,
                        _ = link.kick.notified() => {}
                    }
                    continue;
                }
                Some(Outbound::Snapshot) => {
                    again = self.send_snapshot(&link).await;
                }
                Some(Outbound::Append(req)) => {
                    let sent_at = Instant::now();
                    let timeout = if req.entries.is_empty() {
                        RPC_TIMEOUT
                    } else {
                        2 * RPC_TIMEOUT
                    };
                    let sent = self.rpc(&link, APPEND_ENTRIES, req.encode(), timeout).await;
                    if crate::tracing()
                        && !req.entries.is_empty()
                        && sent_at.elapsed() > Duration::from_millis(40)
                    {
                        trace!(
                            "{} slow append to {peer}: {:?}, {} entries",
                            self.me,
                            sent_at.elapsed(),
                            req.entries.len()
                        );
                    }
                    if let Ok(out) = sent {
                        if let Ok(resp) = AppendResp::decode(&out) {
                            let moved = {
                                let mut c = self.core();
                                let moved =
                                    c.on_append_resp(peer, &req, resp, sent_at, Instant::now());
                                if moved {
                                    c.apply();
                                }
                                again = c.has_work(peer) && (resp.ok || resp.index > 0);
                                moved
                            };
                            self.after_commit(moved);
                        }
                    }
                }
            }
            if again {
                continue;
            }
            tokio::select! {
                _ = stop.changed() => return,
                _ = link.kick.notified() => {}
                _ = tokio::time::sleep(raft::HEARTBEAT) => {}
            }
        }
    }

    fn after_commit(self: &Arc<Self>, moved: bool) {
        let version = self.core().config_version;
        self.bump();
        if moved {
            for l in self.all_links() {
                l.kick.notify_one();
            }
        }
        // Membership may have changed with this commit or this append.
        if self
            .linked_version
            .swap(version, std::sync::atomic::Ordering::Relaxed)
            != version
        {
            self.sync_links();
        }
    }

    /// Stream the latest snapshot to a follower that is too far behind.
    async fn send_snapshot(self: &Arc<Self>, link: &PeerEntry) -> bool {
        // Not even through others: do not copy out a chunk nobody can take.
        if link.relaying() && link.relay_failed_recently() {
            return false;
        }
        let (snap, term) = {
            let c = self.core();
            (c.snapshot.clone(), c.term)
        };
        let Some(snap) = snap else { return false };
        trace!(
            "{} sends snapshot {} to {}",
            self.me,
            snap.index,
            link.info.addr
        );
        let sent_at = Instant::now();
        let total = snap.data.len() as u64;
        let mut offset = 0u64;
        loop {
            let end = (offset as usize + SNAPSHOT_CHUNK_BYTES).min(snap.data.len());
            let chunk = SnapChunk {
                term,
                leader: self.me,
                index: snap.index,
                snap_term: snap.term,
                offset,
                total,
                data: Bytes::copy_from_slice(&snap.data[offset as usize..end]),
            };
            let Ok(out) = self
                .rpc(link, SNAPSHOT_CHUNK, chunk.encode(), 4 * RPC_TIMEOUT)
                .await
            else {
                return false;
            };
            let Ok(resp) = AppendResp::decode(&out) else {
                return false;
            };
            if !resp.ok || resp.term > term || end == snap.data.len() {
                let moved = {
                    let mut c = self.core();
                    let m = c.on_snapshot_resp(
                        link.info.addr,
                        term,
                        snap.index,
                        resp,
                        sent_at,
                        Instant::now(),
                    );
                    if m {
                        c.apply();
                    }
                    m
                };
                self.after_commit(moved);
                return resp.ok;
            }
            offset = end as u64;
        }
    }

    async fn receive_snapshot(self: &Arc<Self>, chunk: SnapChunk) -> Result<AppendResp> {
        if let Err(term) =
            self.core()
                .handle_snapshot_chunk(chunk.term, chunk.leader, Instant::now())
        {
            return Ok(AppendResp {
                term,
                ok: false,
                index: 0,
            });
        }
        let complete = {
            let mut slot = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
            if chunk.offset == 0 {
                *slot = Some((
                    chunk.index,
                    Vec::with_capacity(chunk.total.min(1 << 30) as usize),
                ));
            }
            match slot.as_mut() {
                Some((idx, buf)) if *idx == chunk.index && buf.len() as u64 == chunk.offset => {
                    buf.extend_from_slice(&chunk.data);
                    if buf.len() as u64 == chunk.total {
                        slot.take().map(|(_, b)| b)
                    } else {
                        None
                    }
                }
                _ => return Err("snapshot chunk out of order".into()),
            }
        };
        let term = self.core().term;
        let Some(data) = complete else {
            return Ok(AppendResp {
                term,
                ok: true,
                index: 0,
            });
        };
        // A retry, or a leader with stale progress: this node is already past
        // it, and writing it would put an older snapshot on disk.
        let file = {
            let c = self.core();
            if chunk.index <= c.commit {
                return Ok(AppendResp {
                    term: c.term,
                    ok: true,
                    index: chunk.index,
                });
            }
            c.snapshot_file()
        };
        let machine = Machine::decode(&data)?;
        let snap = Arc::new(Snapshot {
            index: chunk.index,
            term: chunk.snap_term,
            data,
        });
        if let Some(file) = file {
            let s = snap.clone();
            tokio::task::spawn_blocking(move || file.write(&s))
                .await
                .map_err(|e| e.to_string())??;
        }
        let resp = self.core().install_snapshot(snap, machine);
        trace!("{} installed snapshot {}", self.me, chunk.index);
        self.bump();
        self.sync_links();
        self.persisted(0).await?;
        Ok(resp)
    }

    // --------------------------------------------------------------- disk

    /// Group commit: one fsync covers every entry written since the last.
    async fn disk(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        loop {
            let job = self.core().job();
            let Some(job) = job else {
                tokio::select! {
                    _ = stop.changed() => return,
                    _ = self.disk_kick.notified() => {}
                }
                continue;
            };
            let done = tokio::task::spawn_blocking(move || job.run())
                .await
                .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())));
            let moved = {
                let mut c = self.core();
                c.synced(done);
                if let Some(e) = &c.io_error {
                    trace!("{} stopped: {e}", self.me);
                }
                let moved = c.advance_commit();
                c.apply();
                moved
            };
            self.after_commit(moved);
        }
    }

    /// Compaction: snapshot the state machine and cut the log behind it.
    async fn snapshots(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let mut rx = self.changed.subscribe();
        loop {
            tokio::select! {
                _ = stop.changed() => return,
                r = rx.changed() => if r.is_err() { return },
            }
            let Some(job) = self.core().snapshot_job() else {
                continue;
            };
            let file = self.core().snapshot_file();
            let written = tokio::task::spawn_blocking(move || {
                let snap = job.encode();
                if let Some(file) = file {
                    // Skipped only when a newer snapshot arrived from the
                    // leader meanwhile; `compact` then finds nothing to cut.
                    file.write(&snap)?;
                }
                Ok::<_, std::io::Error>((Arc::new(snap), job.config()))
            })
            .await;
            {
                let mut c = self.core();
                match written {
                    Ok(Ok((snap, config))) => {
                        trace!("{} snapshot at {}", self.me, snap.index);
                        c.compact(snap, config);
                    }
                    Ok(Err(e)) => c.snapshot_failed(e.to_string()),
                    Err(e) => c.snapshot_failed(e.to_string()),
                }
            }
            // A failure stops the node: wake whatever waits on it.
            self.bump();
        }
    }

    /// The leader proposes trims for entries past their streams' max age.
    async fn expiry(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        loop {
            tokio::select! {
                _ = stop.changed() => return,
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            let due = {
                let c = self.core();
                if !c.is_leader() {
                    continue;
                }
                c.machine.expired(raft::wall_ms())
            };
            for (name, before) in due {
                let _ = self.commit(raft::trim_command(&name, before), None).await;
            }
        }
    }

    /// Term, vote and the log up to `idx` are durable.
    async fn persisted(&self, idx: u64) -> Result<()> {
        let started = Instant::now();
        let out = self.persisted_inner(idx).await;
        if crate::tracing() && started.elapsed() > Duration::from_millis(40) {
            trace!(
                "{} slow fsync wait for {idx}: {:?}",
                self.me,
                started.elapsed()
            );
        }
        out
    }

    async fn persisted_inner(&self, idx: u64) -> Result<()> {
        let mut rx = self.changed.subscribe();
        let deadline = Instant::now() + DEADLINE;
        loop {
            {
                let c = self.core();
                if let Some(e) = &c.io_error {
                    return Err(e.clone().into());
                }
                if c.persisted(idx) {
                    return Ok(());
                }
            }
            self.disk_kick.notify_one();
            self.wait(&mut rx, deadline).await?;
        }
    }

    // ------------------------------------------------------------ network

    /// A request to a peer: directly, or, while the direct path is down,
    /// through another member that reaches it. Raft does not care which way a
    /// message travels, only that it is from who it says.
    async fn rpc(
        &self,
        link: &PeerEntry,
        role: u8,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        let mesh = self.mesh.as_ref().ok_or("node stopped")?;
        let mode = if relayable(role) {
            RelayMode::Raft { relay_role: RELAY }
        } else {
            RelayMode::None
        };
        mesh.request_entry(link, role, body, timeout, mode).await
    }

    async fn rpc_direct(
        &self,
        link: &PeerEntry,
        role: u8,
        body: &[u8],
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        let mesh = self.mesh.as_ref().ok_or("node stopped")?;
        mesh.request_direct(link, role, body, timeout).await
    }

    fn caller(&self, names: &[String], loopback: bool) -> Caller {
        if !self.secure {
            // Unverified mode only runs on loopback, where any process could
            // speak for a peer anyway.
            return if loopback {
                Caller::Peer(None)
            } else {
                Caller::Client(None)
            };
        }
        let names = names.to_vec();
        let known: Vec<Member> = {
            let c = self.core();
            let trusted = self.trusted.lock().unwrap_or_else(|e| e.into_inner());
            c.config.iter().chain(trusted.iter()).cloned().collect()
        };
        let covered: Vec<SocketAddr> = known
            .iter()
            .filter(|m| {
                m.name
                    .as_ref()
                    .is_some_and(|n| names.iter().any(|x| x.eq_ignore_ascii_case(n)))
            })
            .map(|m| m.addr)
            .collect();
        if covered.is_empty() {
            Caller::Client(Some(names))
        } else {
            Caller::Peer(Some(Arc::new(covered)))
        }
    }

    fn allowed(&self, caller: &Caller) -> bool {
        let Some(allow) = &self.allow else {
            return true;
        };
        match caller {
            Caller::Peer(_) => true,
            Caller::Client(None) => false,
            Caller::Client(Some(names)) => names
                .iter()
                .any(|n| allow.iter().any(|a| a.eq_ignore_ascii_case(n))),
        }
    }

    async fn dispatch(
        self: &Arc<Self>,
        caller: Caller,
        role: u8,
        body: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let mut b = Blobs::new(&body);
        match role {
            APPEND => {
                let ephemeral = b.take()? == [1];
                let rest = b.rest();
                if ephemeral {
                    let mut r = Blobs::new(rest);
                    let name = r.text()?;
                    let mut payloads = Vec::new();
                    while !r.is_empty() {
                        payloads.push(Bytes::copy_from_slice(r.take()?));
                    }
                    return Ok(self
                        .append_ephemeral(&name, payloads)
                        .to_be_bytes()
                        .to_vec());
                }
                return Ok(self
                    .append(rest.to_vec(), true)
                    .await?
                    .to_be_bytes()
                    .to_vec());
            }
            LEN => {
                let (name, ephemeral) = (b.text()?, b.take()? == [1]);
                let n = if ephemeral {
                    self.ephemeral_len(&name)
                } else {
                    self.len(&name).await?
                };
                return Ok(n.to_be_bytes().to_vec());
            }
            FIRST => return Ok(self.first(&b.text()?).await?.to_be_bytes().to_vec()),
            TRIM => {
                let (name, before) = (b.text()?, b.u64()?);
                self.trim(&name, before).await?;
                return Ok(Vec::new());
            }
            MAP_SET => {
                let (name, key) = (b.text()?, b.text()?);
                self.map_set(&name, &key, b.take()?.to_vec()).await?;
                return Ok(Vec::new());
            }
            MAP_REMOVE => {
                let (name, key) = (b.text()?, b.text()?);
                self.map_remove(&name, &key).await?;
                return Ok(Vec::new());
            }
            MAP_GET => {
                let (name, key) = (b.text()?, b.text()?);
                return Ok(match self.maps.get(&name, &key) {
                    Some(v) => [&[1u8][..], &v].concat(),
                    None => vec![0],
                });
            }
            MAP_ENTRIES => {
                let e = self.maps.entries(&b.text()?);
                let pieces: Vec<&[u8]> = e
                    .iter()
                    .flat_map(|(k, v)| [k.as_bytes(), v.as_slice()])
                    .collect();
                return Ok(parts(&pieces));
            }
            MAP_KEYS => {
                let keys = self.maps.keys(&b.text()?);
                let pieces: Vec<&[u8]> = keys.iter().map(String::as_bytes).collect();
                return Ok(parts(&pieces));
            }
            MEMBERS => return Ok(encode_members(&self.members())),
            STATUS => return Ok(encode_status(&self.status())),
            mesh::MESH_PING => return Ok(body),
            crate::channel::CHAN_PUSH_MSG => {
                self.channels.handle_reliable_batch(&body)?;
                return Ok(Vec::new());
            }
            docs::DOC_PUSH => {
                let name = b.text()?;
                let update = b.take()?.to_vec();
                let from_peer = !b.is_empty() && b.take()? == [1];
                let changed = self.docs.import(&name, &update)?;
                if changed && !from_peer {
                    self.doc_share(&name, update);
                } else if changed {
                    let s = self.clone();
                    tokio::task::spawn_blocking(move || {
                        let _ = s.docs.flush();
                    });
                }
                return Ok(Vec::new());
            }
            docs::DOC_PULL => {
                let name = b.text()?;
                let vv = b.take()?;
                return self.docs.export_missing(&name, vv);
            }
            docs::DOC_VERSIONS => {
                return self.docs.all_missing(&body);
            }
            mesh::MESH_RELAY => {
                let mesh = self.mesh.as_ref().ok_or("node stopped")?;
                return mesh.handle_mesh_relay(&body, DEADLINE).await;
            }
            mesh::MESH_RELAYED => {
                let _origin = b.text()?;
                let inner = *b.take()?.first().ok_or("mesh relayed without role")?;
                let inner_body = b.take()?.to_vec();
                if !mesh::mesh_relayable(inner) {
                    return Err(format!("request {inner} cannot be mesh-relayed").into());
                }
                return Box::pin(self.dispatch(caller, inner, inner_body)).await;
            }
            _ => {}
        }
        let Caller::Peer(who) = caller else {
            return Err("peer requests need a member's certificate".into());
        };
        let forged = |claimed: SocketAddr| who.as_ref().is_some_and(|w| !w.contains(&claimed));
        match role {
            RELAY => {
                let target: SocketAddr = b.text()?.parse()?;
                let origin: SocketAddr = b.text()?.parse()?;
                let ms = b.u64()?;
                let inner = *b.take()?.first().ok_or("relay without a request")?;
                let inner_body = b.take()?;
                if forged(origin) {
                    return Err("relay origin does not match the caller's certificate".into());
                }
                if !relayable(inner) {
                    return Err(format!("request {inner} cannot be relayed").into());
                }
                let link = self
                    .link(target)
                    .ok_or_else(|| format!("{target} is not a member here"))?;
                if link.relaying() && !link.probe_due() {
                    return Err(format!("{target} is unreachable from {} too", self.me).into());
                }
                let body = parts(&[origin.to_string().as_bytes(), &[inner], inner_body]);
                let timeout = Duration::from_millis(ms).min(DEADLINE);
                // Hand back the target's frame as it is: the origin reads it.
                match self.rpc_direct(&link, RELAYED, &body, timeout).await {
                    Ok(frame) => {
                        link.direct_ok();
                        Ok(frame)
                    }
                    Err(e) => {
                        link.direct_failed();
                        Err(e)
                    }
                }
            }
            RELAYED => {
                // A member carried this from `origin`; it checked the origin
                // against its caller's certificate, and members are trusted to
                // vote and replicate, so also to carry.
                let origin: SocketAddr = b.text()?.parse()?;
                let inner = *b.take()?.first().ok_or("relayed without a request")?;
                let inner_body = b.take()?.to_vec();
                if !relayable(inner) {
                    return Err(format!("request {inner} cannot be relayed").into());
                }
                let known = {
                    let c = self.core();
                    let trusted = self.trusted.lock().unwrap_or_else(|e| e.into_inner());
                    c.config
                        .iter()
                        .chain(trusted.iter())
                        .any(|m| m.addr == origin)
                };
                if !known {
                    return Err(format!("relayed from {origin}, not a member").into());
                }
                let caller = Caller::Peer(who.as_ref().map(|_| Arc::new(vec![origin])));
                if inner == JOIN {
                    return Box::pin(self.handle_join(&caller, &[], &inner_body)).await;
                }
                Box::pin(self.dispatch(caller, inner, inner_body)).await
            }
            VOTE => {
                let req = VoteReq::decode(&body)?;
                if forged(req.candidate) {
                    return Err("candidate does not match the caller's certificate".into());
                }
                let resp = self.core().handle_vote(req, Instant::now());
                self.bump();
                self.persisted(0).await?;
                Ok(resp.encode())
            }
            APPEND_ENTRIES => {
                let req = AppendReq::decode(&Bytes::from(body))?;
                if forged(req.leader) {
                    return Err("leader does not match the caller's certificate".into());
                }
                let resp = {
                    let mut c = self.core();
                    let r = c.handle_append(req, Instant::now());
                    c.apply();
                    r
                };
                self.after_commit(false);
                self.persisted(if resp.ok { resp.index } else { 0 }).await?;
                Ok(resp.encode())
            }
            SNAPSHOT_CHUNK => {
                let chunk = SnapChunk::decode(&Bytes::from(body))?;
                if forged(chunk.leader) {
                    return Err("leader does not match the caller's certificate".into());
                }
                Ok(self.receive_snapshot(chunk).await?.encode())
            }
            TIMEOUT_NOW => {
                let (term, leader) = (b.u64()?, b.text()?.parse()?);
                if forged(leader) {
                    return Err("leader does not match the caller's certificate".into());
                }
                if self.core().timeout_now(term, leader) {
                    let s = self.clone();
                    tokio::spawn(async move { s.campaign(None, true).await });
                }
                Ok(Vec::new())
            }
            FORWARD => Ok(self.append(body, false).await?.to_be_bytes().to_vec()),
            PROPOSE => {
                let (_, name, before) = (b.take()?, b.text()?, b.u64()?);
                Ok(self
                    .commit(raft::trim_command(&name, before), None)
                    .await?
                    .to_be_bytes()
                    .to_vec())
            }
            READ_INDEX => {
                let idx = self.read_index(false, Instant::now() + RPC_TIMEOUT).await?;
                Ok(idx.to_be_bytes().to_vec())
            }
            MAP_PUSH => {
                let name = b.text()?;
                self.map_import(&name, b.take()?)?;
                Ok(Vec::new())
            }
            MAP_PULL => self.maps.missing(&body),
            LEAVE => {
                let addr: SocketAddr = String::from_utf8_lossy(&body).parse()?;
                Box::pin(self.remove_member(addr)).await?;
                Ok(Vec::new())
            }
            _ => Err(format!("unknown request {role}").into()),
        }
    }

    /// Joins arrive from nodes that are not members yet, so they are checked
    /// against the caller's certificate. A join relayed by a member was
    /// checked by that member, whose own certificate is what arrives here.
    async fn handle_join(
        self: &Arc<Self>,
        caller: &Caller,
        conn_names: &[String],
        body: &[u8],
    ) -> Result<Vec<u8>> {
        let m = decode_members(body)?
            .into_iter()
            .next()
            .ok_or("empty join")?;
        let relayed = matches!(caller, Caller::Peer(_));
        if self.secure && !relayed {
            let name = m
                .name
                .as_deref()
                .ok_or("a joining node needs a certificate name")?;
            if !conn_names.iter().any(|n| n.eq_ignore_ascii_case(name)) {
                return Err("join does not match the caller's certificate".into());
            }
            let own = self.identity.as_ref().and_then(|i| i.name());
            if !may_join(own.as_deref(), self.allow.as_deref(), conn_names) {
                return Err("this node's certificate is not allowed to join".into());
            }
        }
        if !self.is_leader() {
            let leader = self.core().leader.ok_or("no leader")?;
            return self.call_peer(leader, JOIN, body.to_vec(), DEADLINE).await;
        }
        self.link_for(&Peer {
            addr: m.addr,
            name: m.name.clone(),
        })?;
        self.admit(m, false).await?;
        Ok(encode_members(&self.members()))
    }
}

impl Shared {
    fn check_identity(&self, conn: &Connection, names: &[String]) -> Result<()> {
        if let Some(src) = &self.identity_source {
            src.identify(conn.remote_address(), names)?;
        }
        Ok(())
    }
}

impl MeshHandler for Shared {
    fn on_request(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        body: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
        let loopback = conn.remote_address().ip().is_loopback();
        let caller = self.caller(&names, loopback);
        Box::pin(async move {
            let reply = if let Err(e) = self.check_identity(&conn, &names) {
                Err(e)
            } else if role == JOIN {
                self.handle_join(&caller, &names, &body).await
            } else if !self.allowed(&caller) {
                Err("this client's certificate is not allowed".into())
            } else {
                self.dispatch(caller, role, body).await
            };
            encode_reply(reply)
        })
    }

    fn on_subscribe(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        body: Vec<u8>,
        mut send: SendStream,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
        let loopback = conn.remote_address().ip().is_loopback();
        let caller = self.caller(&names, loopback);
        Box::pin(async move {
            if let Err(e) = self.check_identity(&conn, &names) {
                let frame = encode_reply(Err(e));
                let _ = transport::put(&mut send, &frame).await;
                let _ = send.finish();
                return Ok(());
            }
            if !self.allowed(&caller) {
                let frame = encode_reply(Err("this client's certificate is not allowed".into()));
                let _ = transport::put(&mut send, &frame).await;
                let _ = send.finish();
                return Ok(());
            }
            match role {
                FOLLOW => self.follow_remote(&body, &mut send).await,
                MAP_WATCH => self.map_watch_remote(&body, &mut send).await,
                docs::DOC_WATCH => self.doc_watch_remote(&body, &mut send).await,
                _ => {
                    let frame = encode_reply(Err(format!("unknown subscription {role}").into()));
                    let _ = transport::put(&mut send, &frame).await;
                    let _ = send.finish();
                    Ok(())
                }
            }
        })
    }

    fn on_push(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        recv: RecvStream,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
        let loopback = conn.remote_address().ip().is_loopback();
        let caller = self.caller(&names, loopback);
        Box::pin(async move {
            self.check_identity(&conn, &names)?;
            if !self.allowed(&caller) {
                return Err("this client's certificate is not allowed".into());
            }
            self.channels
                .handle_push(self.mesh.as_ref(), role, recv)
                .await
        })
    }

    fn on_datagram(
        self: Arc<Self>,
        conn: Connection,
        names: Arc<Vec<String>>,
        role: u8,
        body: Bytes,
    ) {
        let loopback = conn.remote_address().ip().is_loopback();
        let caller = self.caller(&names, loopback);
        if self.check_identity(&conn, &names).is_ok() && self.allowed(&caller) {
            self.channels.handle_datagram(role, body);
        }
    }
}

/// May a node whose certificate carries `names` join? With an allowlist, only
/// the names on it. Without one, only names in this node's own domain: on a
/// tailnet, `<machine>.<tailnet>.ts.net`, so the tailnet's own machines. A
/// stranger holding some other publicly trusted certificate cannot make
/// itself a voter.
fn may_join(own: Option<&str>, allow: Option<&[String]>, names: &[String]) -> bool {
    if let Some(allow) = allow {
        return names
            .iter()
            .any(|n| allow.iter().any(|a| a.eq_ignore_ascii_case(n)));
    }
    // The domain is what follows the first label, and must itself have two
    // labels or more, so `host.example` never trusts all of `.example`.
    let Some(domain) = own
        .and_then(|n| n.split_once('.'))
        .map(|(_, d)| d.to_ascii_lowercase())
        .filter(|d| d.contains('.'))
    else {
        return false;
    };
    let suffix = format!(".{domain}");
    names
        .iter()
        .any(|n| n.to_ascii_lowercase().ends_with(&suffix))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(n: &[&str]) -> Vec<String> {
        n.iter().map(|s| s.to_string()).collect()
    }

    // ------------------------------------------- partitions, in process

    // Each test's nodes have their own ports, so tests running at once do
    // not see each other's cut links.
    fn block(a: &Shared, b: &Shared) {
        crate::faults::block(a.me, b.me);
    }

    fn unblock(a: &Shared, b: &Shared) {
        crate::faults::unblock(a.me, b.me);
    }

    async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
        for _ in 0..400 {
            if ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("not within 20 s: {what}");
    }

    /// `n` nodes on loopback that all know each other, with a leader.
    async fn cluster(n: usize, tag: &str) -> Vec<Arc<Shared>> {
        let addrs: Vec<SocketAddr> = (0..n)
            .map(|_| {
                let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                s.local_addr().unwrap()
            })
            .collect();
        let dir = std::env::temp_dir().join(format!("mycelium-node-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut nodes = Vec::new();
        for (i, a) in addrs.iter().enumerate() {
            let peers = addrs
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, p)| Peer::local(*p))
                .collect();
            nodes.push(
                start(Config {
                    bind: *a,
                    peers,
                    identity: None,
                    dir: dir.clone(),
                    join: None,
                    allow: None,
                    snapshot_every: raft::SNAPSHOT_EVERY,
                    cluster: None,
                    device_key: None,
                    identity_source: None,
                })
                .unwrap(),
            );
        }
        eventually("a leader", || nodes.iter().any(|s| s.is_leader())).await;
        nodes
    }

    async fn write(s: &Arc<Shared>, v: u64) -> Result<u64> {
        let body = raft::append_body(
            "x",
            7,
            v + 1,
            raft::Retention::default(),
            &[&v.to_be_bytes()],
        );
        s.append(body, true).await
    }

    fn len(s: &Shared) -> u64 {
        s.core().machine.len("x")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_follower_cut_off_from_the_leader_follows_through_another() {
        let nodes = cluster(3, "relay").await;
        let l = nodes.iter().position(|s| s.is_leader()).unwrap();
        let f = (l + 1) % 3;
        let term = nodes[l].core().term;
        block(&nodes[l], &nodes[f]);
        for v in 0..20 {
            write(&nodes[l], v).await.unwrap();
        }
        eventually("the cut-off follower has every entry", || {
            len(&nodes[f]) == 20
        })
        .await;
        // Its writes reach the leader the same way, the other way round.
        write(&nodes[f], 20).await.unwrap();
        eventually("everyone has it", || nodes.iter().all(|s| len(s) == 21)).await;
        assert!(
            nodes[l].is_leader() && nodes[l].core().term == term,
            "and nobody was disrupted"
        );
        assert!(nodes[l].link(nodes[f].me).unwrap().relaying());
        unblock(&nodes[l], &nodes[f]);
        eventually("the direct path is used again once it is back", || {
            !nodes[l].link(nodes[f].me).unwrap().relaying()
        })
        .await;
        for s in &nodes {
            s.shutdown();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_even_split_recovers_through_one_link() {
        // Four nodes in two halves, neither a majority, rejoined by one link,
        // with logs left so that without relays no node can win a vote:
        //   L(+3) - P(+2) - B1(+0) - B2(+0)
        // P and B1 reach three voters but are refused by the one ahead of
        // them; L and B2 reach only two. Through relays P (or L) gets three.
        let nodes = cluster(4, "even-split").await;
        let l = nodes.iter().position(|s| s.is_leader()).unwrap();
        let (p, b1, b2) = ((l + 1) % 4, (l + 2) % 4, (l + 3) % 4);
        write(&nodes[l], 0).await.unwrap();
        eventually("everyone has the first write", || {
            nodes.iter().all(|s| len(s) == 1)
        })
        .await;
        let base = nodes[l].core().last_index();
        // The leader has two seconds before CheckQuorum deposes it.
        for (a, b) in [(l, b1), (l, b2), (p, b1), (p, b2)] {
            block(&nodes[a], &nodes[b]);
        }
        for v in 1..3 {
            let s = nodes[l].clone();
            tokio::spawn(async move { write(&s, v).await });
        }
        eventually("P has the two writes too", || {
            nodes[p].core().last_index() == base + 2
        })
        .await;
        block(&nodes[l], &nodes[p]);
        let s = nodes[l].clone();
        tokio::spawn(async move { write(&s, 3).await });
        eventually("no leader anywhere", || {
            !nodes.iter().any(|s| s.is_leader())
        })
        .await;
        let lasts: Vec<u64> = [l, p, b1, b2]
            .iter()
            .map(|i| nodes[*i].core().last_index())
            .collect();
        assert_eq!(
            lasts,
            vec![base + 3, base + 2, base, base],
            "the logs the test needs"
        );
        unblock(&nodes[l], &nodes[p]);
        unblock(&nodes[p], &nodes[b1]);
        eventually("a leader again", || nodes.iter().any(|s| s.is_leader())).await;
        let leader = nodes.iter().find(|s| s.is_leader()).unwrap().clone();
        let at = write(&leader, 4).await.unwrap();
        assert!(at > 0);
        eventually("writes commit again", || {
            nodes.iter().filter(|s| s.core().commit >= base + 4).count() >= 3
        })
        .await;
        for s in &nodes {
            s.shutdown();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_client_and_its_watch_move_off_a_cut_off_node() {
        let nodes = cluster(3, "move-off").await;
        let f = nodes.iter().position(|s| !s.is_leader()).unwrap();
        let mut order = vec![nodes[f].me];
        order.extend(nodes.iter().filter(|s| s.me != nodes[f].me).map(|s| s.me));
        let client = crate::Client::any(order.into_iter().map(Peer::local))
            .connect()
            .await
            .unwrap();
        let s = client.stream::<u64>("m");
        assert_eq!(s.append(&0).await.unwrap(), 0);
        let mut rx = s.watch(0).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        assert_eq!(got.unwrap(), Some((0, 0)));
        // Nothing can reach f now, through anyone; the client still can.
        for o in nodes.iter().filter(|o| o.me != nodes[f].me) {
            block(&nodes[f], o);
        }
        let t = Instant::now();
        let idx = tokio::time::timeout(Duration::from_secs(20), s.append(&1)).await;
        assert_eq!(
            idx.expect("the write did not hang").unwrap(),
            1,
            "it landed elsewhere"
        );
        let got = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await;
        assert_eq!(got.expect("the watch moved on").unwrap(), (1, 1));
        assert!(t.elapsed() < Duration::from_secs(12), "{:?}", t.elapsed());
        for n in &nodes {
            n.shutdown();
        }
    }

    #[tokio::test]
    async fn relays_carry_only_member_requests() {
        let s = Shared::memory();
        let vote = raft::VoteReq {
            term: 1,
            candidate: "10.9.9.9:1".parse().unwrap(),
            last_index: 0,
            last_term: 0,
            pre: false,
            force: false,
        }
        .encode();
        let from_stranger = parts(&[b"10.9.9.9:1", &[VOTE], &vote]);
        let r = s.dispatch(Caller::Peer(None), RELAYED, from_stranger).await;
        assert!(r.unwrap_err().to_string().contains("not a member"));
        let me = s.me.to_string();
        for role in [APPEND, RELAY, RELAYED] {
            let nested = parts(&[me.as_bytes(), &[role], b""]);
            let r = s.dispatch(Caller::Peer(None), RELAYED, nested).await;
            assert!(
                r.unwrap_err().to_string().contains("cannot be relayed"),
                "{role}"
            );
        }
        let envelope = parts(&[
            me.as_bytes(),
            me.as_bytes(),
            &1000u64.to_be_bytes(),
            &[RELAY],
            b"",
        ]);
        let r = s.dispatch(Caller::Peer(None), RELAY, envelope).await;
        assert!(r.unwrap_err().to_string().contains("cannot be relayed"));
        let r = s.dispatch(Caller::Client(None), RELAY, Vec::new()).await;
        assert!(r.is_err(), "clients cannot ask for relays");
    }

    #[test]
    fn only_this_tailnet_joins_without_an_allowlist() {
        let own = Some("fox-workstation.tail1234.ts.net");
        assert!(may_join(own, None, &names(&["fox-laptop.tail1234.ts.net"])));
        assert!(may_join(own, None, &names(&["VPS.Tail1234.TS.net"])));
        assert!(!may_join(own, None, &names(&["evil.example.com"])));
        assert!(!may_join(own, None, &names(&["laptop.other.ts.net"])));
        assert!(!may_join(own, None, &names(&["tail1234.ts.net.evil.com"])));
        assert!(!may_join(own, None, &[]));
        // No usable domain of its own: nobody joins without an allowlist.
        assert!(!may_join(Some("host.local"), None, &names(&["x.local"])));
        assert!(!may_join(None, None, &names(&["x.tail1234.ts.net"])));
    }

    #[tokio::test]
    async fn watches_end_when_the_disk_fails() {
        let s = Shared::memory();
        let body = raft::append_body("x", 0, 0, raft::Retention::default(), &[b"one"]);
        tokio::time::timeout(Duration::from_secs(5), s.append(body, false))
            .await
            .expect("elected")
            .unwrap();
        let mut rx = s.follow("x".into(), 0);
        async fn next(
            rx: &mut mpsc::Receiver<(u64, Bytes)>,
        ) -> std::result::Result<Option<(u64, Bytes)>, tokio::time::error::Elapsed> {
            tokio::time::timeout(Duration::from_secs(2), rx.recv()).await
        }
        assert_eq!(
            next(&mut rx).await.unwrap().unwrap().0,
            0,
            "applied entries first"
        );
        assert!(next(&mut rx).await.is_err(), "then it waits");

        s.core().stop("disk write failed: test".into());
        s.bump();
        assert_eq!(
            next(&mut rx).await,
            Ok(None),
            "and ends, so clients move on"
        );
    }

    #[tokio::test]
    async fn malformed_appends_are_refused_not_a_panic() {
        let s = Shared::memory();
        for body in [vec![0, 0, 0, 0], vec![0, 0, 0, 1], vec![0, 0, 0, 2, 1]] {
            let out = s.dispatch(Caller::Client(None), APPEND, body.clone()).await;
            assert!(out.is_err(), "{body:?}");
        }
    }

    #[test]
    fn an_allowlist_decides_alone() {
        let own = Some("fox-workstation.tail1234.ts.net");
        let allow = names(&["vps.example.com"]);
        assert!(may_join(own, Some(&allow), &names(&["VPS.example.com"])));
        assert!(!may_join(
            own,
            Some(&allow),
            &names(&["fox-laptop.tail1234.ts.net"])
        ));
    }
}
