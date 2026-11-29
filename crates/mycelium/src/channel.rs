//! Live channels: nothing is stored; publishers send directly to subscribers
//! over the mesh, falling back to a one-hop relay or member fan-out when
//! needed.
//!
//! Two delivery modes:
//! - **Reliable** (default): FIFO per publisher over a persistent QUIC uni
//!   stream; a slow subscriber is never allowed to slow the publisher and
//!   receives `ChannelEvent::Gap(n)` before resuming.
//! - **Latest-only** (`.latest()`): QUIC datagrams up to ~1 KiB, or a
//!   drop-oldest stream for larger payloads; newest per publisher wins and
//!   nothing queues.

use crate::mesh::{self, DeviceId, Mesh};
use crate::transport::{self, parts, Blobs};
use crate::Result;
use bytes::Bytes;
use quinn::RecvStream;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch, Notify};

pub(crate) const SUBS_MAP: &str = "_subs";
pub(crate) const LEASE_TTL: Duration = Duration::from_secs(10);
pub(crate) const LEASE_RENEW: Duration = Duration::from_secs(5);

/// Maximum wire size sent as a single QUIC datagram for latest-only channels.
pub(crate) const LATEST_DATAGRAM_MAX: usize = 1024;
/// Default reliable subscriber queue capacity before cutting off with `Gap`.
pub(crate) const DEFAULT_CAPACITY: usize = 256;
/// Bounded per-subscriber outbound queue on the publisher side.
const OUTBOUND_CAP: usize = 512;
/// When a channel has at least this many remote subscribers, ask a cluster
/// member to fan out instead of uploading `N` copies from the publisher.
const FANOUT_THRESHOLD: usize = 8;

/// Channel wire roles (all >= 70, eligible for one-hop `MESH_RELAY`).
pub(crate) const CHAN_PUSH_STREAM: u8 = 70;
pub(crate) const CHAN_PUSH_MSG: u8 = 71;
pub(crate) const CHAN_DATAGRAM: u8 = 72;
pub(crate) const CHAN_LATEST_STREAM: u8 = 73;
pub(crate) const CHAN_FANOUT: u8 = 74;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChannelMode {
    Reliable = 0,
    Latest = 1,
}

impl ChannelMode {
    fn from_byte(b: u8) -> Self {
        if b == 1 {
            Self::Latest
        } else {
            Self::Reliable
        }
    }
}

/// An item yielded by a channel subscription.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChannelEvent<T> {
    /// A message from a publisher on the mesh.
    Message(DeviceId, T),
    /// At least this many messages were dropped because this subscriber fell
    /// behind (reliable channels only).
    Gap(u64),
    /// A publisher disconnected or crashed; its stream ended.
    PublisherClosed(DeviceId),
}

/// Stored in the `_subs` CRDT map for each active subscriber.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SubLease {
    pub channel: String,
    pub device: DeviceId,
    pub addr: SocketAddr,
    pub server_name: String,
    pub mode: u8,
    pub expires_ms: u64,
}

impl SubLease {
    pub(crate) fn encode(&self) -> Vec<u8> {
        bincode::serde::encode_to_vec(self, bincode::config::standard()).unwrap_or_default()
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        bincode::serde::decode_from_slice(bytes, bincode::config::standard())
            .ok()
            .map(|(v, _)| v)
    }

    fn is_live(&self, now_ms: u64) -> bool {
        self.expires_ms > now_ms
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn sub_key(channel: &str, device: &DeviceId, mode: ChannelMode) -> String {
    format!("{}|{}|{channel}", mode as u8, device.as_str())
}

// ----------------------------------------------------------------- raw inbox

#[derive(Clone, Debug)]
pub(crate) enum RawChannelEvent {
    Message(DeviceId, Bytes),
    Gap(u64),
    PublisherClosed(DeviceId),
}

enum Inbox {
    Reliable(Arc<ReliableInbox>),
    Latest(Arc<LatestInbox>),
}

struct ReliableState {
    buf: VecDeque<RawChannelEvent>,
    cap: usize,
    gap: u64,
    expected: HashMap<DeviceId, u64>,
    closed: bool,
}

struct ReliableInbox {
    state: Mutex<ReliableState>,
    wake: Notify,
}

impl ReliableInbox {
    fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ReliableState {
                buf: VecDeque::with_capacity(cap.min(256)),
                cap: cap.max(1),
                gap: 0,
                expected: HashMap::new(),
                closed: false,
            }),
            wake: Notify::new(),
        })
    }

    fn deliver(&self, from: DeviceId, seq: u64, payload: Bytes) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed {
            return;
        }
        if let Some(&exp) = s.expected.get(&from) {
            if seq < exp {
                return;
            }
            if seq > exp {
                s.gap = s.gap.saturating_add(seq - exp);
            }
            s.expected.insert(from.clone(), seq + 1);
        } else {
            s.expected.insert(from.clone(), seq + 1);
        }
        if s.buf.len() >= s.cap {
            // Cut off stale queued messages rather than slowing the publisher.
            s.buf.pop_front();
            s.gap = s.gap.saturating_add(1);
        }
        s.buf.push_back(RawChannelEvent::Message(from, payload));
        drop(s);
        self.wake.notify_one();
    }

    fn publisher_closed(&self, from: DeviceId) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed {
            return;
        }
        s.expected.remove(&from);
        if s.buf.len() >= s.cap {
            s.buf.pop_front();
            s.gap = s.gap.saturating_add(1);
        }
        s.buf.push_back(RawChannelEvent::PublisherClosed(from));
        drop(s);
        self.wake.notify_one();
    }

    fn close(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.wake.notify_waiters();
    }

    async fn recv(&self) -> Option<RawChannelEvent> {
        loop {
            let notified = self.wake.notified();
            {
                let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if s.gap > 0 {
                    let g = s.gap;
                    s.gap = 0;
                    return Some(RawChannelEvent::Gap(g));
                }
                if let Some(ev) = s.buf.pop_front() {
                    return Some(ev);
                }
                if s.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

struct LatestState {
    latest: HashMap<DeviceId, Bytes>,
    seen: HashMap<DeviceId, u64>,
    ready: VecDeque<DeviceId>,
    closed_pubs: VecDeque<DeviceId>,
    closed: bool,
}

struct LatestInbox {
    state: Mutex<LatestState>,
    wake: Notify,
}

impl LatestInbox {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(LatestState {
                latest: HashMap::new(),
                seen: HashMap::new(),
                ready: VecDeque::new(),
                closed_pubs: VecDeque::new(),
                closed: false,
            }),
            wake: Notify::new(),
        })
    }

    fn deliver(&self, from: DeviceId, seq: u64, payload: Bytes) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed {
            return;
        }
        if s.seen.get(&from).is_some_and(|&prev| seq <= prev) {
            return;
        }
        s.seen.insert(from.clone(), seq);
        if s.latest.insert(from.clone(), payload).is_none() {
            s.ready.push_back(from);
        }
        drop(s);
        self.wake.notify_one();
    }

    fn publisher_closed(&self, from: DeviceId) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed {
            return;
        }
        s.seen.remove(&from);
        s.closed_pubs.push_back(from);
        drop(s);
        self.wake.notify_one();
    }

    fn close(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.wake.notify_waiters();
    }

    async fn recv(&self) -> Option<RawChannelEvent> {
        loop {
            let notified = self.wake.notified();
            {
                let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(from) = s.ready.pop_front() {
                    if let Some(payload) = s.latest.remove(&from) {
                        return Some(RawChannelEvent::Message(from, payload));
                    }
                }
                if let Some(from) = s.closed_pubs.pop_front() {
                    return Some(RawChannelEvent::PublisherClosed(from));
                }
                if s.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

/// Raw subscription handle returned by `ChannelHub::subscribe_local`.
/// Dropping it removes the local inbox and notifies the lease task to clean up.
pub(crate) struct RawChannelRx {
    inbox: Inbox,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl RawChannelRx {
    pub async fn recv(&mut self) -> Option<RawChannelEvent> {
        match &self.inbox {
            Inbox::Reliable(r) => r.recv().await,
            Inbox::Latest(l) => l.recv().await,
        }
    }
}

impl Drop for RawChannelRx {
    fn drop(&mut self) {
        match &self.inbox {
            Inbox::Reliable(r) => r.close(),
            Inbox::Latest(l) => l.close(),
        }
        if let Some(f) = self.on_drop.take() {
            f();
        }
    }
}

// ------------------------------------------------------ outbound pub senders

fn encode_reliable_batch(channel: &str, pub_id: &DeviceId, items: &[(u64, Bytes)]) -> Vec<u8> {
    let mut seqs: Vec<[u8; 8]> = Vec::with_capacity(items.len());
    for (seq, _) in items {
        seqs.push(seq.to_be_bytes());
    }
    let mut pieces: Vec<&[u8]> = Vec::with_capacity(2 + items.len() * 2);
    pieces.push(channel.as_bytes());
    pieces.push(pub_id.as_str().as_bytes());
    for (i, (_, payload)) in items.iter().enumerate() {
        pieces.push(&seqs[i]);
        pieces.push(payload);
    }
    parts(&pieces)
}

/// Per-(channel, subscriber) reliable sender: coalesces queued frames onto a
/// single persistent QUIC uni-stream, falling back to `MESH_RELAY` if direct
/// fails. Never slows the publisher.
struct ReliableSender {
    tx: mpsc::Sender<(u64, Bytes)>,
}

impl ReliableSender {
    fn spawn(
        mesh: Arc<Mesh>,
        channel: String,
        target: DeviceId,
        mut stop: watch::Receiver<bool>,
    ) -> Arc<Self> {
        let (tx, mut rx) = mpsc::channel::<(u64, Bytes)>(OUTBOUND_CAP);
        tokio::spawn(async move {
            let mut stream: Option<quinn::SendStream> = None;
            let mut batch_buf = Vec::with_capacity(16 * 1024);
            let header = parts(&[channel.as_bytes(), mesh.id.as_str().as_bytes()]);
            loop {
                let first = tokio::select! {
                    _ = stop.changed() => break,
                    m = rx.recv() => match m {
                        Some(m) => m,
                        None => break,
                    },
                };
                let Some(entry) = mesh.peer(&target) else {
                    continue;
                };
                // Collect a contiguous batch of immediately available items.
                let mut items = vec![first];
                while items.len() < 128 {
                    match rx.try_recv() {
                        Ok(m) => items.push(m),
                        Err(_) => break,
                    }
                }
                // Check if direct path is blocked/relaying.
                #[cfg(any(test, feature = "fault-injection"))]
                let blocked_direct = crate::faults::blocked(mesh.addr, entry.info.addr);
                #[cfg(not(any(test, feature = "fault-injection")))]
                let blocked_direct = false;

                if blocked_direct {
                    stream = None;
                }

                // If currently relaying, probe occasionally for direct recovery.
                if entry.probe_due() {
                    if let Ok(Ok(_)) =
                        tokio::time::timeout(mesh::PROBE_TIMEOUT, mesh.conn(&entry)).await
                    {
                        entry.direct_ok();
                    }
                }

                if entry.relaying() || blocked_direct {
                    stream = None;
                    let batch = encode_reliable_batch(&channel, &mesh.id, &items);
                    let _ = mesh
                        .request_entry(
                            &entry,
                            CHAN_PUSH_MSG,
                            batch,
                            mesh::RPC_TIMEOUT,
                            mesh::RelayMode::Mesh,
                        )
                        .await;
                    continue;
                }

                // Ensure persistent uni-stream is open.
                if stream.is_none() {
                    match mesh
                        .open_push(&entry, CHAN_PUSH_STREAM, mesh::RPC_TIMEOUT)
                        .await
                    {
                        Ok(mut s) => {
                            if transport::put(&mut s, &header).await.is_ok() {
                                entry.direct_ok();
                                stream = Some(s);
                            } else {
                                entry.direct_failed();
                            }
                        }
                        Err(_) => {
                            entry.direct_failed();
                        }
                    }
                }

                if let Some(s) = stream.as_mut() {
                    batch_buf.clear();
                    for (seq, payload) in &items {
                        batch_buf.extend_from_slice(&seq.to_be_bytes());
                        batch_buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                        batch_buf.extend_from_slice(payload);
                    }
                    if s.write_all(&batch_buf).await.is_ok() {
                        entry.touch();
                        continue;
                    }
                    // Stream failed: drop it and try relay for this batch.
                    stream = None;
                    entry.direct_failed();
                }

                // Fallback: relay the batch in order one hop through a cluster member.
                let batch = encode_reliable_batch(&channel, &mesh.id, &items);
                let _ = mesh
                    .request_entry(
                        &entry,
                        CHAN_PUSH_MSG,
                        batch,
                        mesh::RPC_TIMEOUT,
                        mesh::RelayMode::Mesh,
                    )
                    .await;
            }
            if let Some(mut s) = stream {
                let _ = s.finish();
            }
        });
        Arc::new(Self { tx })
    }

    fn try_send(&self, seq: u64, payload: Bytes) {
        let _ = self.tx.try_send((seq, payload));
    }
}

/// Per-(channel, subscriber) latest-only sender for payloads exceeding the
/// datagram size limit: holds only the single newest item, overwriting any
/// unsent older one.
struct LatestStreamSender {
    slot: Mutex<Option<(u64, Bytes)>>,
    wake: Notify,
}

impl LatestStreamSender {
    fn spawn(
        mesh: Arc<Mesh>,
        channel: String,
        target: DeviceId,
        mut stop: watch::Receiver<bool>,
    ) -> Arc<Self> {
        let sender = Arc::new(Self {
            slot: Mutex::new(None),
            wake: Notify::new(),
        });
        let s_clone = sender.clone();
        tokio::spawn(async move {
            let mut stream: Option<quinn::SendStream> = None;
            let header = parts(&[channel.as_bytes(), mesh.id.as_str().as_bytes()]);
            loop {
                let item = loop {
                    let notified = s_clone.wake.notified();
                    if let Some(it) = s_clone
                        .slot
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                    {
                        break Some(it);
                    }
                    tokio::select! {
                        _ = stop.changed() => break None,
                        _ = notified => {}
                    }
                };
                let Some((seq, payload)) = item else { break };
                let Some(entry) = mesh.peer(&target) else {
                    continue;
                };

                #[cfg(any(test, feature = "fault-injection"))]
                let blocked_direct = crate::faults::blocked(mesh.addr, entry.info.addr);
                #[cfg(not(any(test, feature = "fault-injection")))]
                let blocked_direct = false;

                if blocked_direct || entry.relaying() {
                    stream = None;
                    let body = parts(&[
                        channel.as_bytes(),
                        mesh.id.as_str().as_bytes(),
                        &seq.to_be_bytes(),
                        &payload,
                    ]);
                    let _ = mesh
                        .push_once(&entry, CHAN_DATAGRAM, &body, mesh::RPC_TIMEOUT, true)
                        .await;
                    continue;
                }

                if stream.is_none() {
                    if let Ok(mut s) = mesh
                        .open_push(&entry, CHAN_LATEST_STREAM, mesh::RPC_TIMEOUT)
                        .await
                    {
                        if transport::put(&mut s, &header).await.is_ok() {
                            entry.direct_ok();
                            stream = Some(s);
                        } else {
                            entry.direct_failed();
                        }
                    } else {
                        entry.direct_failed();
                    }
                }

                if let Some(s) = stream.as_mut() {
                    let mut buf = Vec::with_capacity(12 + payload.len());
                    buf.extend_from_slice(&seq.to_be_bytes());
                    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    buf.extend_from_slice(&payload);
                    if s.write_all(&buf).await.is_ok() {
                        entry.touch();
                        continue;
                    }
                    stream = None;
                    entry.direct_failed();
                }

                let body = parts(&[
                    channel.as_bytes(),
                    mesh.id.as_str().as_bytes(),
                    &seq.to_be_bytes(),
                    &payload,
                ]);
                let _ = mesh
                    .push_once(&entry, CHAN_DATAGRAM, &body, mesh::RPC_TIMEOUT, true)
                    .await;
            }
            if let Some(mut s) = stream {
                let _ = s.finish();
            }
        });
        sender
    }

    fn set(&self, seq: u64, payload: Bytes) {
        *self.slot.lock().unwrap_or_else(|e| e.into_inner()) = Some((seq, payload));
        self.wake.notify_one();
    }
}

// ---------------------------------------------------------------- ChannelHub

type LocalSubsMap = HashMap<(String, u8), Vec<(u64, Inbox)>>;

/// Per-participant hub managing local channel subscriptions, the cached `_subs`
/// registry, and outbound per-subscriber publisher streams.
pub(crate) struct ChannelHub {
    pub me: DeviceId,
    next_sub_id: AtomicU64,
    next_seq: AtomicU64,
    /// Local subscribers: (channel, mode_byte) -> Vec<(sub_id, Inbox)>
    local_subs: RwLock<LocalSubsMap>,
    /// Cached remote subscriptions from `_subs` map: key -> SubLease.
    remote_subs: RwLock<HashMap<String, SubLease>>,
    /// Per-(channel, target) reliable stream senders.
    reliable_senders: Mutex<HashMap<(String, DeviceId), Arc<ReliableSender>>>,
    /// Per-(channel, target) latest-only stream senders (for large values).
    latest_senders: Mutex<HashMap<(String, DeviceId), Arc<LatestStreamSender>>>,
    /// Whether the `_subs` map watcher has been started for this hub.
    subs_synced: tokio::sync::OnceCell<()>,
    stop: watch::Sender<bool>,
}

impl ChannelHub {
    pub fn new(me: DeviceId) -> Arc<Self> {
        Arc::new(Self {
            me,
            next_sub_id: AtomicU64::new(1),
            next_seq: AtomicU64::new(0),
            local_subs: RwLock::new(HashMap::new()),
            remote_subs: RwLock::new(HashMap::new()),
            reliable_senders: Mutex::new(HashMap::new()),
            latest_senders: Mutex::new(HashMap::new()),
            subs_synced: tokio::sync::OnceCell::new(),
            stop: watch::channel(false).0,
        })
    }

    pub fn shutdown(&self) {
        let _ = self.stop.send(true);
        self.reliable_senders
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.latest_senders
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let subs = self
            .local_subs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .collect::<Vec<_>>();
        for (_, list) in subs {
            for (_, inbox) in list {
                match inbox {
                    Inbox::Reliable(r) => r.close(),
                    Inbox::Latest(l) => l.close(),
                }
            }
        }
    }

    pub fn stop_rx(&self) -> watch::Receiver<bool> {
        self.stop.subscribe()
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn is_subs_synced(&self) -> bool {
        self.subs_synced.initialized()
    }

    /// Initialize the remote subscription cache from initial `_subs` map
    /// entries and feed live updates from `watch_rx`.
    pub async fn ensure_subs_synced(
        self: &Arc<Self>,
        init: impl std::future::Future<
            Output = Result<(
                Vec<(String, Vec<u8>)>,
                mpsc::Receiver<(String, Option<Vec<u8>>)>,
            )>,
        >,
    ) -> Result<()> {
        let hub = self.clone();
        self.subs_synced
            .get_or_try_init(|| async move {
                let (entries, mut rx) = init.await?;
                {
                    let mut cache = hub.remote_subs.write().unwrap_or_else(|e| e.into_inner());
                    for (k, v) in entries {
                        if let Some(lease) = SubLease::decode(&v) {
                            cache.insert(k, lease);
                        }
                    }
                }
                let mut stop = hub.stop.subscribe();
                let h = hub.clone();
                tokio::spawn(async move {
                    loop {
                        let change = tokio::select! {
                            _ = stop.changed() => return,
                            c = rx.recv() => c,
                        };
                        let Some((k, v)) = change else { return };
                        let mut cache = h.remote_subs.write().unwrap_or_else(|e| e.into_inner());
                        match v.and_then(|b| SubLease::decode(&b)) {
                            Some(lease) => {
                                cache.insert(k, lease);
                            }
                            None => {
                                cache.remove(&k);
                            }
                        }
                    }
                });
                Ok::<(), crate::Error>(())
            })
            .await
            .map(drop)
    }

    /// Register a local subscriber inbox.
    pub fn subscribe_local(
        self: &Arc<Self>,
        channel: String,
        mode: ChannelMode,
        capacity: usize,
        extra_drop: Option<Box<dyn FnOnce() + Send>>,
    ) -> RawChannelRx {
        let sub_id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let inbox = match mode {
            ChannelMode::Reliable => Inbox::Reliable(ReliableInbox::new(capacity)),
            ChannelMode::Latest => Inbox::Latest(LatestInbox::new()),
        };
        let key = (channel.clone(), mode as u8);
        {
            let mut map = self.local_subs.write().unwrap_or_else(|e| e.into_inner());
            let entry = map.entry(key.clone()).or_default();
            entry.push((
                sub_id,
                match &inbox {
                    Inbox::Reliable(r) => Inbox::Reliable(r.clone()),
                    Inbox::Latest(l) => Inbox::Latest(l.clone()),
                },
            ));
        }
        let weak = Arc::downgrade(self);
        let on_drop = Box::new(move || {
            if let Some(hub) = weak.upgrade() {
                let mut map = hub.local_subs.write().unwrap_or_else(|e| e.into_inner());
                if let Some(list) = map.get_mut(&key) {
                    list.retain(|(id, _)| *id != sub_id);
                    if list.is_empty() {
                        map.remove(&key);
                    }
                }
            }
            if let Some(f) = extra_drop {
                f();
            }
        });
        RawChannelRx {
            inbox,
            on_drop: Some(on_drop),
        }
    }

    /// Deliver an incoming message to any local subscribers of `(channel, mode)`.
    pub fn deliver_local(
        &self,
        channel: &str,
        mode: ChannelMode,
        from: &DeviceId,
        seq: u64,
        payload: Bytes,
    ) {
        let map = self.local_subs.read().unwrap_or_else(|e| e.into_inner());
        let Some(list) = map.get(&(channel.to_string(), mode as u8)) else {
            return;
        };
        for (_, inbox) in list {
            match inbox {
                Inbox::Reliable(r) => r.deliver(from.clone(), seq, payload.clone()),
                Inbox::Latest(l) => l.deliver(from.clone(), seq, payload.clone()),
            }
        }
    }

    pub fn notify_publisher_closed(&self, channel: &str, mode: ChannelMode, from: &DeviceId) {
        let map = self.local_subs.read().unwrap_or_else(|e| e.into_inner());
        let Some(list) = map.get(&(channel.to_string(), mode as u8)) else {
            return;
        };
        for (_, inbox) in list {
            match inbox {
                Inbox::Reliable(r) => r.publisher_closed(from.clone()),
                Inbox::Latest(l) => l.publisher_closed(from.clone()),
            }
        }
    }

    /// Active, non-expired remote subscribers for `(channel, mode)`.
    pub fn active_remote_subs(&self, channel: &str, mode: ChannelMode) -> Vec<SubLease> {
        let now = now_ms();
        let cache = self.remote_subs.read().unwrap_or_else(|e| e.into_inner());
        cache
            .values()
            .filter(|s| {
                s.channel == channel
                    && s.mode == mode as u8
                    && s.device != self.me
                    && s.is_live(now)
            })
            .cloned()
            .collect()
    }

    /// Publish `payload` on `(channel, mode)` locally and to all remote
    /// subscribers over `mesh` (direct, relayed one hop, or member fan-out).
    pub async fn publish(
        &self,
        mesh: Option<&Arc<Mesh>>,
        channel: &str,
        mode: ChannelMode,
        payload: Bytes,
    ) -> Result<()> {
        let seq = self.next_seq();
        // Deliver to any subscribers on this same participant immediately.
        self.deliver_local(channel, mode, &self.me, seq, payload.clone());

        let Some(mesh) = mesh else {
            return Ok(());
        };
        let subs = self.active_remote_subs(channel, mode);
        if subs.is_empty() {
            return Ok(());
        }

        // Ensure every remote subscriber is in the mesh peer table.
        for s in &subs {
            mesh.ensure_peer(s.device.clone(), s.addr, s.server_name.clone(), false);
        }

        // Member fan-out when there are many subscribers, or multiple
        // subscribers are all unreachable directly.
        let all_relaying = subs.len() > 1
            && subs
                .iter()
                .all(|s| mesh.peer(&s.device).is_some_and(|p| p.relaying()));
        if (subs.len() >= FANOUT_THRESHOLD || all_relaying)
            && !mesh.members().is_empty()
            && self
                .publish_via_fanout(mesh, channel, mode, seq, &payload, &subs)
                .await
                .is_ok()
        {
            return Ok(());
        }

        match mode {
            ChannelMode::Reliable => {
                for s in subs {
                    let sender = {
                        let mut map = self
                            .reliable_senders
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.entry((channel.to_string(), s.device.clone()))
                            .or_insert_with(|| {
                                ReliableSender::spawn(
                                    mesh.clone(),
                                    channel.to_string(),
                                    s.device.clone(),
                                    self.stop.subscribe(),
                                )
                            })
                            .clone()
                    };
                    sender.try_send(seq, payload.clone());
                }
            }
            ChannelMode::Latest => {
                let wire = parts(&[
                    channel.as_bytes(),
                    self.me.as_str().as_bytes(),
                    &seq.to_be_bytes(),
                    &payload,
                ]);
                let fits_datagram = wire.len() < LATEST_DATAGRAM_MAX;
                for s in subs {
                    if fits_datagram {
                        if let Some(entry) = mesh.peer(&s.device) {
                            if let Ok(true) =
                                mesh.send_datagram(&entry, CHAN_DATAGRAM, &wire, true).await
                            {
                                continue;
                            }
                        }
                    }
                    let sender = {
                        let mut map = self
                            .latest_senders
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.entry((channel.to_string(), s.device.clone()))
                            .or_insert_with(|| {
                                LatestStreamSender::spawn(
                                    mesh.clone(),
                                    channel.to_string(),
                                    s.device.clone(),
                                    self.stop.subscribe(),
                                )
                            })
                            .clone()
                    };
                    sender.set(seq, payload.clone());
                }
            }
        }
        Ok(())
    }

    async fn publish_via_fanout(
        &self,
        mesh: &Arc<Mesh>,
        channel: &str,
        mode: ChannelMode,
        seq: u64,
        payload: &[u8],
        subs: &[SubLease],
    ) -> Result<()> {
        let mut via = mesh.members();
        via.retain(|m| !m.relaying());
        via.sort_by_key(|m| std::cmp::Reverse(m.path().ok));
        let member = via.into_iter().next().ok_or("no member for fanout")?;
        let mut target_pieces: Vec<Vec<u8>> = Vec::with_capacity(subs.len() * 2);
        for s in subs {
            target_pieces.push(s.device.as_str().as_bytes().to_vec());
            target_pieces.push(s.addr.to_string().into_bytes());
        }
        let target_refs: Vec<&[u8]> = target_pieces.iter().map(Vec::as_slice).collect();
        let targets_blob = parts(&target_refs);
        let body = parts(&[
            channel.as_bytes(),
            self.me.as_str().as_bytes(),
            &[mode as u8],
            &seq.to_be_bytes(),
            payload,
            &targets_blob,
        ]);
        mesh.push_direct(&member, CHAN_FANOUT, &body, mesh::RPC_TIMEOUT)
            .await
    }

    // --------------------------------------------------- incoming handlers

    /// Handle an incoming persistent uni-stream (`CHAN_PUSH_STREAM` or `CHAN_LATEST_STREAM`).
    pub async fn handle_stream(&self, mode: ChannelMode, mut recv: RecvStream) -> Result<()> {
        let header = transport::get(&mut recv).await?;
        let mut hb = Blobs::new(&header);
        let channel = hb.text()?;
        let pub_id = DeviceId(hb.text()?);

        let mut head = [0u8; 12];
        loop {
            match recv.read_exact(&mut head).await {
                Ok(()) => {}
                Err(_) => {
                    self.notify_publisher_closed(&channel, mode, &pub_id);
                    return Ok(());
                }
            }
            let seq = u64::from_be_bytes(head[..8].try_into().unwrap());
            let len = u32::from_be_bytes(head[8..12].try_into().unwrap()) as usize;
            if len > transport::MAX_FRAME {
                self.notify_publisher_closed(&channel, mode, &pub_id);
                return Err(format!("channel frame of {len} bytes exceeds limit").into());
            }
            let mut payload = vec![0u8; len];
            if recv.read_exact(&mut payload).await.is_err() {
                self.notify_publisher_closed(&channel, mode, &pub_id);
                return Ok(());
            }
            self.deliver_local(&channel, mode, &pub_id, seq, Bytes::from(payload));
        }
    }

    /// Handle a relayed reliable batch (`[channel, pub_id, (seq, payload)...]`).
    pub fn handle_reliable_batch(&self, body: &[u8]) -> Result<()> {
        let mut b = Blobs::new(body);
        let channel = b.text()?;
        let pub_id = DeviceId(b.text()?);
        while !b.is_empty() {
            let seq = b.u64()?;
            let payload = Bytes::copy_from_slice(b.take()?);
            self.deliver_local(&channel, ChannelMode::Reliable, &pub_id, seq, payload);
        }
        Ok(())
    }

    /// Handle a single relayed reliable or latest message body.
    pub fn handle_single_msg(&self, mode: ChannelMode, body: &[u8]) -> Result<()> {
        let mut b = Blobs::new(body);
        let channel = b.text()?;
        let pub_id = DeviceId(b.text()?);
        let seq = b.u64()?;
        let payload = Bytes::copy_from_slice(b.take()?);
        self.deliver_local(&channel, mode, &pub_id, seq, payload);
        Ok(())
    }

    /// Handle an incoming uni-stream push for any channel or mesh-relayed role.
    pub async fn handle_push(
        &self,
        mesh: Option<&Arc<Mesh>>,
        role: u8,
        mut recv: RecvStream,
    ) -> Result<()> {
        match role {
            CHAN_PUSH_STREAM => self.handle_stream(ChannelMode::Reliable, recv).await,
            CHAN_LATEST_STREAM => self.handle_stream(ChannelMode::Latest, recv).await,
            CHAN_PUSH_MSG => {
                let body = transport::get(&mut recv).await?;
                self.handle_single_msg(ChannelMode::Reliable, &body)
            }
            CHAN_DATAGRAM => {
                let body = transport::get(&mut recv).await?;
                self.handle_single_msg(ChannelMode::Latest, &body)
            }
            CHAN_FANOUT => {
                let body = transport::get(&mut recv).await?;
                self.handle_fanout(mesh, &body).await
            }
            mesh::MESH_RELAYED => {
                let body = transport::get(&mut recv).await?;
                let mut b = Blobs::new(&body);
                let _origin = b.text()?;
                let inner = *b.take()?.first().ok_or("mesh relayed push without role")?;
                let inner_body = b.take()?;
                match inner {
                    CHAN_PUSH_MSG => self.handle_single_msg(ChannelMode::Reliable, inner_body),
                    CHAN_DATAGRAM => self.handle_single_msg(ChannelMode::Latest, inner_body),
                    _ => Ok(()),
                }
            }
            _ => Ok(()),
        }
    }

    /// Handle an incoming QUIC datagram for channels or relayed channel datagrams.
    pub fn handle_datagram(&self, role: u8, body: Bytes) {
        match role {
            CHAN_DATAGRAM => {
                let _ = self.handle_single_msg(ChannelMode::Latest, &body);
            }
            mesh::MESH_RELAYED => {
                let mut b = Blobs::new(&body);
                if let (Ok(_origin), Ok(role_slice), Ok(inner_body)) =
                    (b.text(), b.take(), b.take())
                {
                    if role_slice.first().copied() == Some(CHAN_DATAGRAM) {
                        let _ = self.handle_single_msg(ChannelMode::Latest, inner_body);
                    }
                }
            }
            _ => {}
        }
    }

    /// Member-side fan-out: deliver once locally if subscribed and push/datagram
    /// to each listed remote subscriber.
    async fn handle_fanout(&self, mesh: Option<&Arc<Mesh>>, body: &[u8]) -> Result<()> {
        let mut b = Blobs::new(body);
        let channel = b.text()?;
        let pub_id = DeviceId(b.text()?);
        let mode = ChannelMode::from_byte(*b.take()?.first().unwrap_or(&0));
        let seq = b.u64()?;
        let payload = Bytes::copy_from_slice(b.take()?);
        let targets_blob = b.take()?;

        let mut tb = Blobs::new(targets_blob);
        let mut targets = Vec::new();
        while !tb.is_empty() {
            let tid = DeviceId(tb.text()?);
            let taddr: SocketAddr = tb.text()?.parse()?;
            targets.push((tid, taddr));
        }

        let single_body = parts(&[
            channel.as_bytes(),
            pub_id.as_str().as_bytes(),
            &seq.to_be_bytes(),
            &payload,
        ]);

        for (tid, taddr) in targets {
            if tid == self.me {
                self.deliver_local(&channel, mode, &pub_id, seq, payload.clone());
                continue;
            }
            let Some(mesh) = mesh else { continue };
            let server_name = mesh
                .peer(&tid)
                .map(|p| p.info.server_name.clone())
                .unwrap_or_else(|| "localhost".to_string());
            let entry = mesh.ensure_peer(tid, taddr, server_name, false);
            let m = mesh.clone();
            let sb = single_body.clone();
            tokio::spawn(async move {
                match mode {
                    ChannelMode::Reliable => {
                        let _ = m
                            .push_direct(&entry, CHAN_PUSH_MSG, &sb, mesh::RPC_TIMEOUT)
                            .await;
                    }
                    ChannelMode::Latest => {
                        if sb.len() < LATEST_DATAGRAM_MAX {
                            if let Ok(true) =
                                m.send_datagram_direct(&entry, CHAN_DATAGRAM, &sb).await
                            {
                                return;
                            }
                        }
                        let _ = m
                            .push_direct(&entry, CHAN_DATAGRAM, &sb, mesh::RPC_TIMEOUT)
                            .await;
                    }
                }
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Client, Mycelium, Node};
    use std::time::Instant;

    fn free_addr() -> SocketAddr {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    }

    fn fresh_dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("mycelium-chan-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[tokio::test]
    async fn local_channel_reliable_latest_and_type_filter() {
        let db = Mycelium::local();
        let ch = db.channel::<u64>("ticks");
        let mut rx = ch.subscribe().await.unwrap();
        ch.publish(&1).await.unwrap();
        ch.publish(&2).await.unwrap();
        // Different type on same channel is skipped.
        db.channel::<String>("ticks")
            .publish(&"ignored".into())
            .await
            .unwrap();
        ch.publish(&3).await.unwrap();

        let me = db.device_id();
        assert_eq!(rx.recv().await, Some(ChannelEvent::Message(me.clone(), 1)));
        assert_eq!(rx.recv().await, Some(ChannelEvent::Message(me.clone(), 2)));
        assert_eq!(rx.recv().await, Some(ChannelEvent::Message(me.clone(), 3)));

        let latest = db.channel::<u64>("cursor").latest();
        let mut lrx = latest.subscribe().await.unwrap();
        for i in 0..100u64 {
            latest.publish(&i).await.unwrap();
        }
        assert_eq!(
            lrx.recv().await,
            Some(ChannelEvent::Message(me, 99)),
            "latest-only keeps only the newest value"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fanout_to_three_subscribers() {
        let dir = fresh_dir("fanout3");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let pub_c = Client::to(node.addr).connect().await.unwrap();
        let pub_id = pub_c.device_id();
        let mut subs = Vec::new();
        for _ in 0..3 {
            let c = Client::to(node.addr).connect().await.unwrap();
            let rx = c.channel::<u64>("live/fanout").subscribe().await.unwrap();
            subs.push((c, rx));
        }

        let ch = pub_c.channel::<u64>("live/fanout");
        for i in 0..50u64 {
            ch.publish(&i).await.unwrap();
        }

        for (idx, (_c, mut rx)) in subs.into_iter().enumerate() {
            for want in 0..50u64 {
                let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap_or_else(|_| panic!("sub {idx} timed out at {want}"))
                    .expect("event");
                assert_eq!(
                    ev,
                    ChannelEvent::Message(pub_id.clone(), want),
                    "sub {idx} mismatch at {want}"
                );
            }
        }

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn latest_only_drops_small_and_large_payloads() {
        let dir = fresh_dir("latest");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let pub_c = Client::to(node.addr).connect().await.unwrap();
        let sub_c = Client::to(node.addr).connect().await.unwrap();
        let pub_id = pub_c.device_id();

        // 1. Small datagrams (<= 1 KiB)
        let mut rx = sub_c
            .channel::<u64>("cursors/1")
            .latest()
            .subscribe()
            .await
            .unwrap();
        let ch = pub_c.channel::<u64>("cursors/1").latest();
        for i in 0..200u64 {
            ch.publish(&i).await.unwrap();
        }
        // Wait briefly so all datagrams land before reading.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("latest datagram")
            .unwrap();
        match ev {
            ChannelEvent::Message(from, val) => {
                assert_eq!(from, pub_id);
                assert!(
                    val >= 100,
                    "expected dropped intermediate values, got {val}"
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }
        // Nothing else should be queued from that burst.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "nothing should remain queued in latest-only mode"
        );

        // 2. Large payloads (> 1 KiB -> drop-oldest uni stream)
        let mut lrx = sub_c
            .channel::<(u64, Vec<u8>)>("frames/1")
            .latest()
            .subscribe()
            .await
            .unwrap();
        let lch = pub_c.channel::<(u64, Vec<u8>)>("frames/1").latest();
        let blob = vec![0xABu8; 4096];
        for i in 0..40u64 {
            lch.publish(&(i, blob.clone())).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mut last_seen = None;
        while let Ok(Some(ChannelEvent::Message(from, (id, data)))) =
            tokio::time::timeout(Duration::from_millis(150), lrx.recv()).await
        {
            assert_eq!(from, pub_id);
            assert_eq!(data.len(), 4096);
            last_seen = Some(id);
        }
        assert_eq!(
            last_seen,
            Some(39),
            "large latest-only channel delivers the newest payload"
        );

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn slow_subscriber_gets_gap_while_fast_is_unaffected() {
        let dir = fresh_dir("slow-gap");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let pub_c = Client::to(node.addr).connect().await.unwrap();
        let fast_c = Client::to(node.addr).connect().await.unwrap();
        let slow_c = Client::to(node.addr).connect().await.unwrap();
        let pub_id = pub_c.device_id();

        let mut fast_rx = fast_c
            .channel::<u64>("stream/tokens")
            .capacity(256)
            .subscribe()
            .await
            .unwrap();
        let mut slow_rx = slow_c
            .channel::<u64>("stream/tokens")
            .capacity(8)
            .subscribe()
            .await
            .unwrap();

        // Fast subscriber drains concurrently.
        let fast_pub_id = pub_id.clone();
        let fast_task = tokio::spawn(async move {
            let mut got = Vec::new();
            for _ in 0..100 {
                let ev = tokio::time::timeout(Duration::from_secs(5), fast_rx.recv())
                    .await
                    .expect("fast sub")
                    .unwrap();
                match ev {
                    ChannelEvent::Message(from, v) => {
                        assert_eq!(from, fast_pub_id);
                        got.push(v);
                    }
                    other => panic!("fast subscriber should never gap: {other:?}"),
                }
            }
            got
        });

        let ch = pub_c.channel::<u64>("stream/tokens");
        for i in 0..100u64 {
            ch.publish(&i).await.unwrap();
        }
        let fast_got = fast_task.await.unwrap();
        assert_eq!(fast_got, (0..100u64).collect::<Vec<_>>());

        // Give slow subscriber's inbox a moment to receive the burst, then read.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let first = tokio::time::timeout(Duration::from_secs(5), slow_rx.recv())
            .await
            .expect("slow sub gap")
            .unwrap();
        match first {
            ChannelEvent::Gap(n) => assert!(n >= 50, "expected substantial gap, got {n}"),
            other => panic!("expected Gap for slow subscriber, got {other:?}"),
        }

        // After resuming, fresh messages arrive cleanly.
        ch.publish(&999).await.unwrap();
        let mut saw_fresh = false;
        for _ in 0..20 {
            match tokio::time::timeout(Duration::from_secs(2), slow_rx.recv()).await {
                Ok(Some(ChannelEvent::Message(from, 999))) if from == pub_id => {
                    saw_fresh = true;
                    break;
                }
                Ok(Some(_)) => continue,
                _ => break,
            }
        }
        assert!(saw_fresh, "slow subscriber resumes receiving live messages");

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn publisher_crash_ends_subscribers_streams() {
        let dir = fresh_dir("pub-crash");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let pub_c = Client::to(node.addr).connect().await.unwrap();
        let sub_c = Client::to(node.addr).connect().await.unwrap();
        let pub_id = pub_c.device_id();

        let mut rx = sub_c.channel::<u64>("crash/ch").subscribe().await.unwrap();
        pub_c.channel::<u64>("crash/ch").publish(&42).await.unwrap();

        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("initial message")
            .unwrap();
        assert_eq!(first, ChannelEvent::Message(pub_id.clone(), 42));

        // Publisher crashes / disconnects.
        drop(pub_c);

        let closed = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("publisher close notification")
            .unwrap();
        assert_eq!(closed, ChannelEvent::PublisherClosed(pub_id));

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn channel_delivers_via_relay_when_direct_link_blocked() {
        let dir = fresh_dir("chan-relay");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let pub_c = Client::to(node.addr).connect().await.unwrap();
        let sub_c = Client::to(node.addr).connect().await.unwrap();
        let pub_addr = pub_c.addr().unwrap();
        let sub_addr = sub_c.addr().unwrap();
        let pub_id = pub_c.device_id();

        // Cut direct link between publisher and subscriber: must travel via `node`.
        crate::faults::block(pub_addr, sub_addr);

        let mut rel_rx = sub_c.channel::<u64>("relayed/r").subscribe().await.unwrap();
        let rel_ch = pub_c.channel::<u64>("relayed/r");
        for i in 0..10u64 {
            rel_ch.publish(&i).await.unwrap();
        }
        for i in 0..10u64 {
            let ev = tokio::time::timeout(Duration::from_secs(5), rel_rx.recv())
                .await
                .unwrap_or_else(|_| panic!("relayed reliable timed out at {i}"))
                .unwrap();
            assert_eq!(ev, ChannelEvent::Message(pub_id.clone(), i));
        }

        let mut lat_rx = sub_c
            .channel::<u64>("relayed/l")
            .latest()
            .subscribe()
            .await
            .unwrap();
        let lat_ch = pub_c.channel::<u64>("relayed/l").latest();
        lat_ch.publish(&777).await.unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(5), lat_rx.recv())
            .await
            .expect("relayed latest")
            .unwrap();
        assert_eq!(ev, ChannelEvent::Message(pub_id, 777));

        crate::faults::unblock(pub_addr, sub_addr);
        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn member_fanout_delivers_to_many_subscribers() {
        let dir = fresh_dir("fanout-many");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let pub_c = Client::to(node.addr).connect().await.unwrap();
        let pub_id = pub_c.device_id();
        let mut subs = Vec::new();
        for _ in 0..FANOUT_THRESHOLD {
            let c = Client::to(node.addr).connect().await.unwrap();
            let rx = c.channel::<u64>("many/ch").subscribe().await.unwrap();
            subs.push((c, rx));
        }

        let ch = pub_c.channel::<u64>("many/ch");
        let started = Instant::now();
        ch.publish(&123).await.unwrap();
        for (i, (_c, mut rx)) in subs.into_iter().enumerate() {
            let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("fanout sub {i} timed out"))
                .unwrap();
            assert_eq!(ev, ChannelEvent::Message(pub_id.clone(), 123));
        }
        assert!(started.elapsed() < Duration::from_secs(5));

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
