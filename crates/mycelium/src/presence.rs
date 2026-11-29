//! Presence: live activity ("who is here") with lease expiry, persistent
//! per-person colours, and 120 Hz rate-limited window-relative cursors, built
//! on latest-only channels.

use crate::channel::ChannelEvent;
use crate::identity::{colour_for, Device, User};
use crate::mesh::DeviceId;
use crate::{Mycelium, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

pub(crate) const PRESENCE_CHANNEL: &str = "_presence/here";
pub(crate) const COLOURS_MAP: &str = "_colours";
pub(crate) const DEFAULT_PRESENCE_TTL: Duration = Duration::from_secs(10);
/// Minimum interval between cursor sends per app: 1 / 120 s ≈ 8.333 ms.
pub(crate) const MIN_CURSOR_INTERVAL: Duration = Duration::from_micros(8333);

/// What a person is doing right now.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Activity {
    Idle,
    Viewing(String),
    Controlling(String),
    Typing(String),
    Custom(String),
}

/// Presence payload advertised by a participant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Here {
    pub activity: Activity,
    pub status: Option<String>,
}

/// Window-relative cursor position (`0.0..=1.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Cursor {
    pub app: String,
    pub x: f32,
    pub y: f32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PresenceBeat {
    user: User,
    device: Device,
    here: Option<Here>,
    ttl_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CursorBeat {
    user: User,
    device: Device,
    cursor: Cursor,
}

struct Renewal {
    stop: watch::Sender<bool>,
}

impl Drop for Renewal {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

/// Presence handle (`db.presence()`): advertise activity, watch who is online,
/// and publish/watch 120 Hz rate-limited cursors.
#[derive(Clone)]
pub struct Presence {
    db: Mycelium,
    ttl: Duration,
    renewal: Arc<Mutex<Option<Renewal>>>,
    last_cursor: Arc<Mutex<HashMap<String, Instant>>>,
    cached_user: Arc<Mutex<Option<User>>>,
}

impl Presence {
    pub(crate) fn new(db: Mycelium) -> Self {
        Self {
            db,
            ttl: DEFAULT_PRESENCE_TTL,
            renewal: Arc::new(Mutex::new(None)),
            last_cursor: Arc::new(Mutex::new(HashMap::new())),
            cached_user: Arc::new(Mutex::new(None)),
        }
    }

    /// Override the presence expiry TTL (default 10 s). Useful for tests.
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl.max(Duration::from_millis(50));
        self
    }

    /// Resolve this participant's `User`, persisting its colour once in `_colours`.
    async fn resolve_user(&self) -> Result<User> {
        let dev = self.db.me();
        if let Some(u) = self
            .cached_user
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .filter(|u| u.id == dev.user)
        {
            return Ok(u);
        }
        let colours = self.db.map::<String, String>(COLOURS_MAP);
        let key = dev.user.as_str().to_string();
        let colour = match colours.get(&key).await? {
            Some(c) => c,
            None => {
                let c = colour_for(&key);
                colours.set(&key, &c).await?;
                c
            }
        };
        let name = self
            .db
            .users()
            .await
            .ok()
            .and_then(|us| us.into_iter().find(|u| u.id == dev.user).map(|u| u.name))
            .unwrap_or_else(|| dev.user.as_str().to_string());
        let user = User {
            id: dev.user,
            name,
            colour,
        };
        *self.cached_user.lock().unwrap_or_else(|e| e.into_inner()) = Some(user.clone());
        Ok(user)
    }

    /// Advertise `here` and automatically renew it until `clear()` is called
    /// or this `Presence` handle is dropped.
    pub async fn set(&self, here: Here) -> Result<()> {
        let user = self.resolve_user().await?;
        let device = self.db.me();
        let ttl = self.ttl;
        let beat = PresenceBeat {
            user,
            device,
            here: Some(here),
            ttl_ms: ttl.as_millis() as u64,
        };
        let ch = self.db.channel::<PresenceBeat>(PRESENCE_CHANNEL).latest();
        ch.publish(&beat).await?;

        let (stop_tx, mut stop_rx) = watch::channel(false);
        *self.renewal.lock().unwrap_or_else(|e| e.into_inner()) = Some(Renewal { stop: stop_tx });

        let renew_every = (ttl / 2).max(Duration::from_millis(25));
        let db = self.db.clone();
        tokio::spawn(async move {
            let ch = db.channel::<PresenceBeat>(PRESENCE_CHANNEL).latest();
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => return,
                    _ = tokio::time::sleep(renew_every) => {}
                }
                let _ = ch.publish(&beat).await;
            }
        });
        Ok(())
    }

    /// Stop renewing and immediately notify peers that this device left.
    pub async fn clear(&self) -> Result<()> {
        self.renewal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let user = self.resolve_user().await?;
        let device = self.db.me();
        let beat = PresenceBeat {
            user,
            device,
            here: None,
            ttl_ms: 0,
        };
        self.db
            .channel::<PresenceBeat>(PRESENCE_CHANNEL)
            .latest()
            .publish(&beat)
            .await
    }

    /// Stop renewing without sending a leave message (simulates sudden loss /
    /// lets watchers observe TTL expiry).
    pub fn stop_renewing(&self) {
        self.renewal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }

    /// Watch presence updates across the mesh: `(User, Device, Some(Here))` on
    /// join/update and `(User, Device, None)` on leave or TTL expiry.
    pub async fn watch(&self) -> Result<mpsc::Receiver<(User, Device, Option<Here>)>> {
        let mut rx = self
            .db
            .channel::<PresenceBeat>(PRESENCE_CHANNEL)
            .latest()
            .subscribe()
            .await?;
        let (tx, out) = mpsc::channel(256);
        let default_ttl = self.ttl;
        tokio::spawn(async move {
            let mut active: HashMap<DeviceId, (User, Device, Instant)> = HashMap::new();
            let tick =
                (default_ttl / 4).clamp(Duration::from_millis(20), Duration::from_millis(500));
            loop {
                tokio::select! {
                    _ = tx.closed() => return,
                    ev = rx.recv() => {
                        let Some(ev) = ev else { return };
                        match ev {
                            ChannelEvent::Message(_, beat) => {
                                let id = beat.device.id.clone();
                                match beat.here {
                                    Some(h) => {
                                        let ttl = Duration::from_millis(beat.ttl_ms.max(1));
                                        active.insert(
                                            id,
                                            (beat.user.clone(), beat.device.clone(), Instant::now() + ttl),
                                        );
                                        if tx.send((beat.user, beat.device, Some(h))).await.is_err() {
                                            return;
                                        }
                                    }
                                    None => {
                                        active.remove(&id);
                                        if tx.send((beat.user, beat.device, None)).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                            ChannelEvent::PublisherClosed(id) => {
                                if let Some((u, d, _)) = active.remove(&id) {
                                    if tx.send((u, d, None)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            ChannelEvent::Gap(_) => {}
                        }
                    }
                    _ = tokio::time::sleep(tick) => {
                        let now = Instant::now();
                        let expired: Vec<DeviceId> = active
                            .iter()
                            .filter(|(_, (_, _, exp))| *exp <= now)
                            .map(|(id, _)| id.clone())
                            .collect();
                        for id in expired {
                            if let Some((u, d, _)) = active.remove(&id) {
                                if tx.send((u, d, None)).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        });
        Ok(out)
    }

    /// Publish a window-relative cursor position for `app` (latest-only,
    /// rate-limited to at most 120 Hz). Returns `Ok(true)` if published or
    /// `Ok(false)` if suppressed by the rate limiter.
    pub async fn cursor(&self, app: &str, x: f32, y: f32) -> Result<bool> {
        let user = self.resolve_user().await?;
        let device = self.db.me();
        let now = Instant::now();
        {
            let mut map = self.last_cursor.lock().unwrap_or_else(|e| e.into_inner());
            if map
                .get(app)
                .is_some_and(|prev| now.duration_since(*prev) < MIN_CURSOR_INTERVAL)
            {
                return Ok(false);
            }
            map.insert(app.to_string(), now);
        }
        let ch_name = format!("_presence/cursor/{app}");
        self.db
            .channel::<CursorBeat>(&ch_name)
            .latest()
            .publish(&CursorBeat {
                user,
                device,
                cursor: Cursor {
                    app: app.to_string(),
                    x,
                    y,
                },
            })
            .await?;
        Ok(true)
    }

    /// Watch live cursors on `app`, yielding `(User, Device, Cursor)`.
    pub async fn watch_cursors(&self, app: &str) -> Result<mpsc::Receiver<(User, Device, Cursor)>> {
        let ch_name = format!("_presence/cursor/{app}");
        let mut rx = self
            .db
            .channel::<CursorBeat>(&ch_name)
            .latest()
            .subscribe()
            .await?;
        let (tx, out) = mpsc::channel(128);
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    _ = tx.closed() => return,
                    e = rx.recv() => e,
                };
                let Some(ev) = ev else { return };
                if let ChannelEvent::Message(_, beat) = ev {
                    if tx
                        .send((beat.user, beat.device, beat.cursor))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        });
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{DeviceKey, DeviceKind, UserId};
    use crate::{Client, Node};
    use std::net::SocketAddr;

    fn free_addr() -> SocketAddr {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    }

    fn fresh_dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("mycelium-pres-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn presence_join_leave_and_expiry() {
        let dir = fresh_dir("lifecycle");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let alice = Client::to(node.addr)
            .with_device_key(DeviceKey::generate().unwrap())
            .connect()
            .await
            .unwrap();
        let watcher = Client::to(node.addr)
            .with_device_key(DeviceKey::generate().unwrap())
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
                "alice-laptop",
                DeviceKind::Laptop,
            )
            .await
            .unwrap();

        let pa = alice.presence().with_ttl(Duration::from_millis(200));
        let pw = watcher.presence().with_ttl(Duration::from_millis(200));
        let mut who = pw.watch().await.unwrap();

        // Join
        pa.set(Here {
            activity: Activity::Viewing("app-7".into()),
            status: Some("online".into()),
        })
        .await
        .unwrap();

        let (u, d, h) = tokio::time::timeout(Duration::from_secs(3), who.recv())
            .await
            .expect("join")
            .unwrap();
        assert_eq!(u.id, UserId::from("alice"));
        assert_eq!(d.id, alice.device_id());
        assert_eq!(h.unwrap().activity, Activity::Viewing("app-7".into()));

        // Explicit leave
        pa.clear().await.unwrap();
        let mut saw_leave = false;
        for _ in 0..5 {
            if let Ok(Some((u, _, h))) =
                tokio::time::timeout(Duration::from_secs(2), who.recv()).await
            {
                if u.id == UserId::from("alice") && h.is_none() {
                    saw_leave = true;
                    break;
                }
            }
        }
        assert!(saw_leave, "explicit leave must emit None");

        // Rejoin, then stop renewing -> TTL expiry emits None.
        pa.set(Here {
            activity: Activity::Typing("chat".into()),
            status: None,
        })
        .await
        .unwrap();
        let (_, _, h) = tokio::time::timeout(Duration::from_secs(2), who.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(h.is_some());

        pa.stop_renewing();
        let mut saw_expiry = false;
        for _ in 0..10 {
            if let Ok(Some((u, _, h))) =
                tokio::time::timeout(Duration::from_secs(2), who.recv()).await
            {
                if u.id == UserId::from("alice") && h.is_none() {
                    saw_expiry = true;
                    break;
                }
            }
        }
        assert!(saw_expiry, "stopped renewal must expire after TTL");

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cursor_rate_limiting_caps_at_120_hz() {
        let db = Mycelium::local();
        let p = db.presence();
        let mut sent = 0usize;
        for i in 0..50 {
            if p.cursor("app-1", i as f32 * 0.01, 0.5).await.unwrap() {
                sent += 1;
            }
        }
        assert_eq!(
            sent, 1,
            "tight burst within <8.3 ms must send only the first cursor"
        );
        tokio::time::sleep(MIN_CURSOR_INTERVAL + Duration::from_millis(2)).await;
        assert!(
            p.cursor("app-1", 0.9, 0.9).await.unwrap(),
            "after 1/120 s the next cursor is allowed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_peoples_cursors_on_one_app() {
        let dir = fresh_dir("cursors");
        let node = Node::bind(free_addr())
            .with_data_dir(&dir)
            .start()
            .await
            .unwrap();

        let alice = Client::to(node.addr)
            .with_device_key(DeviceKey::generate().unwrap())
            .connect()
            .await
            .unwrap();
        let bob = Client::to(node.addr)
            .with_device_key(DeviceKey::generate().unwrap())
            .connect()
            .await
            .unwrap();
        let host = Client::to(node.addr)
            .with_device_key(DeviceKey::generate().unwrap())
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
                "alice-mac",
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
            "bob-phone",
            DeviceKind::Phone,
        )
        .await
        .unwrap();

        let mut rx = host.presence().watch_cursors("app-7").await.unwrap();
        assert!(alice.presence().cursor("app-7", 0.25, 0.75).await.unwrap());
        assert!(bob.presence().cursor("app-7", 0.80, 0.10).await.unwrap());

        let mut seen = HashMap::new();
        for _ in 0..2 {
            let (u, d, c) = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("cursor")
                .unwrap();
            seen.insert(u.id.clone(), (u, d, c));
        }
        assert_eq!(seen.len(), 2);
        let (au, _, ac) = &seen[&UserId::from("alice")];
        let (bu, _, bc) = &seen[&UserId::from("bob")];
        assert!((ac.x - 0.25).abs() < 1e-5 && (ac.y - 0.75).abs() < 1e-5);
        assert!((bc.x - 0.80).abs() < 1e-5 && (bc.y - 0.10).abs() < 1e-5);
        assert!(!au.colour.is_empty() && !bu.colour.is_empty());

        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
