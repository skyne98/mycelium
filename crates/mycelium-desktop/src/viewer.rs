//! Remote app overview (grouped by host machine with host name and owner's
//! colour) and `RemoteWindowHandle` for placing, viewing, and controlling
//! remote windows.

use crate::host::{CTRL_LEASE_TAG, CTRL_REQ_TAG, CTRL_RES_TAG, INPUT_TAG};
use crate::model::{
    ctrl_lease_channel, ctrl_req_channel, ctrl_res_channel, input_channel, AppRecord,
    ControlLeaseBeat, HostReply, HostRequest, InputEvent, MachineGroup, APPS_DOC,
};
use mycelium::{colour_for, ChannelEvent, DeviceId, Mycelium, Result};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

static NEXT_REQ_ID: AtomicU64 = AtomicU64::new(1);

fn next_request_id(device: &DeviceId) -> String {
    let n = NEXT_REQ_ID.fetch_add(1, Ordering::Relaxed);
    format!("{}-{n}", device.as_str())
}

/// Read all published apps from doc `desktop/apps`.
pub async fn list_apps(db: &Mycelium) -> Result<Vec<AppRecord>> {
    let doc = db.doc(APPS_DOC);
    let _ = doc.sync().await;
    let mut out: Vec<AppRecord> = doc
        .entries_raw()
        .into_values()
        .filter_map(|b| serde_json::from_slice::<AppRecord>(&b).ok())
        .collect();
    out.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(out)
}

/// Read a single app record by its `<device>/<window>` key.
pub async fn get_app(db: &Mycelium, app_key: &str) -> Result<Option<AppRecord>> {
    let doc = db.doc(APPS_DOC);
    let _ = doc.sync().await;
    let Some(raw) = doc.get_raw(app_key) else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&raw)?))
}

/// Build an overview of apps grouped by host machine, annotated with each
/// host's device name and owner's colour.
pub async fn overview_snapshot(db: &Mycelium) -> Result<Vec<MachineGroup>> {
    let apps = list_apps(db).await?;
    let reg = db.identity_registry().await.unwrap_or_default();

    let mut by_host: BTreeMap<DeviceId, Vec<AppRecord>> = BTreeMap::new();
    for app in apps {
        by_host.entry(app.host.clone()).or_default().push(app);
    }

    let mut groups = Vec::with_capacity(by_host.len());
    for (host_id, mut host_apps) in by_host {
        host_apps.sort_by(|a, b| a.window_id.cmp(&b.window_id));
        let owner_id = host_apps[0].owner.clone();
        let host_name = reg
            .devices
            .get(&host_id)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| host_id.as_str().to_string());
        let (owner_name, owner_colour) = reg
            .users
            .get(&owner_id)
            .map(|u| (u.name.clone(), u.colour.clone()))
            .unwrap_or_else(|| (owner_id.as_str().to_string(), colour_for(owner_id.as_str())));

        groups.push(MachineGroup {
            host: host_id,
            host_name,
            owner: owner_id,
            owner_name,
            owner_colour,
            apps: host_apps,
        });
    }
    groups.sort_by(|a, b| a.host_name.cmp(&b.host_name).then(a.host.cmp(&b.host)));
    Ok(groups)
}

/// Watch `desktop/apps` and emit updated machine-grouped overviews whenever
/// windows open, update, change controller/viewers, or close.
pub fn watch_overview(db: Mycelium) -> mpsc::Receiver<Vec<MachineGroup>> {
    let doc = db.doc(APPS_DOC);
    let mut doc_rx = doc.watch();
    let (tx, rx) = mpsc::channel(64);
    tokio::spawn(async move {
        if let Ok(initial) = overview_snapshot(&db).await {
            if tx.send(initial).await.is_err() {
                return;
            }
        }
        let mut last_raw: HashMap<String, Vec<u8>> = db.doc(APPS_DOC).entries_raw();
        loop {
            let ev = tokio::select! {
                r = doc_rx.recv() => r,
                _ = tx.closed() => return,
            };
            if ev.is_none() {
                return;
            }
            // Drain coalesced updates briefly.
            while doc_rx.try_recv().is_ok() {}
            let cur_raw = db.doc(APPS_DOC).entries_raw();
            if cur_raw != last_raw {
                last_raw = cur_raw;
                if let Ok(snap) = overview_snapshot(&db).await {
                    if tx.send(snap).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    rx
}

/// Send a mesh request to `host` and wait for its matching `HostReply`.
pub async fn send_host_request(
    db: &Mycelium,
    host: &DeviceId,
    request_id: &str,
    req: &HostRequest,
    timeout: Duration,
) -> Result<HostReply> {
    let res_ch = db
        .channel::<String>(&ctrl_res_channel(request_id))
        .type_tag(CTRL_RES_TAG);
    let mut rx = res_ch.subscribe().await?;

    let req_ch = db
        .channel::<String>(&ctrl_req_channel(host))
        .type_tag(CTRL_REQ_TAG);
    let payload = serde_json::to_string(req)?;

    let deadline = tokio::time::Instant::now() + timeout;
    let mut attempts = 0u32;
    loop {
        if attempts < 4 {
            let _ = req_ch.publish(&payload).await;
            attempts += 1;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!("host {} timed out answering request {request_id}", host).into());
        }
        let step = (deadline - now).min(Duration::from_millis(200));
        match tokio::time::timeout(step, rx.recv()).await {
            Ok(Some(ChannelEvent::Message(_, raw))) => {
                if let Ok(reply) = serde_json::from_str::<HostReply>(&raw) {
                    if reply.request_id == request_id {
                        return Ok(reply);
                    }
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => return Err("host reply channel closed".into()),
            Err(_) => {}
        }
    }
}

/// Request control of `app` directly from its host.
pub async fn request_control(
    db: &Mycelium,
    app: &AppRecord,
    timeout: Duration,
) -> Result<HostReply> {
    let me = db.me();
    let request_id = next_request_id(&me.id);
    let req = HostRequest::RequestControl {
        request_id: request_id.clone(),
        app_key: app.key.clone(),
        requester_device: me.id,
        requester_user: me.user,
    };
    send_host_request(db, &app.host, &request_id, &req, timeout).await
}

/// Represents a remote window placed in a viewer's layout (placeholder until
/// M9 video attaches). Handles viewer registration, control request/release,
/// controller lease heartbeats, and input/cursor sending.
pub struct RemoteWindowHandle {
    db: Mycelium,
    app_key: String,
    host: DeviceId,
    lease_interval: Duration,
    state_rx: watch::Receiver<Option<AppRecord>>,
    lease_stop: Arc<Mutex<Option<watch::Sender<bool>>>>,
    watch_stop: watch::Sender<bool>,
}

impl RemoteWindowHandle {
    /// Open a remote window in this viewer's layout and register as a viewer
    /// with its host.
    pub async fn open(db: Mycelium, app: AppRecord) -> Result<Self> {
        Self::open_with_lease_interval(db, app, Duration::from_secs(1)).await
    }

    /// Like `open`, with a custom controller lease heartbeat interval.
    pub async fn open_with_lease_interval(
        db: Mycelium,
        app: AppRecord,
        lease_interval: Duration,
    ) -> Result<Self> {
        let me = db.me();
        let req_id = next_request_id(&me.id);
        let join = HostRequest::JoinViewer {
            request_id: req_id.clone(),
            app_key: app.key.clone(),
            viewer_device: me.id,
        };
        let reply =
            send_host_request(&db, &app.host, &req_id, &join, Duration::from_secs(5)).await?;
        if !reply.granted {
            return Err(reply
                .reason
                .unwrap_or_else(|| "host refused viewer join".to_string())
                .into());
        }

        let (state_tx, state_rx) = watch::channel(Some(app.clone()));
        let (watch_stop, mut watch_stop_rx) = watch::channel(false);
        let lease_stop: Arc<Mutex<Option<watch::Sender<bool>>>> = Arc::new(Mutex::new(None));

        // Watch desktop/apps for live metadata/controller updates to this window.
        let doc = db.doc(APPS_DOC);
        let mut doc_rx = doc.watch();
        let key_c = app.key.clone();
        let db_c = db.clone();
        let lease_stop_c = lease_stop.clone();
        let my_id = db.device_id();
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = doc_rx.recv() => r,
                    _ = watch_stop_rx.changed() => return,
                };
                let Some(ch) = ev else { return };
                if ch.key != key_c {
                    continue;
                }
                let next = ch
                    .value
                    .and_then(|b| serde_json::from_slice::<AppRecord>(&b).ok());
                // If we lost control (preempted or closed), stop heartbeat task.
                let still_ctrl = next.as_ref().and_then(|r| r.controller.as_ref()) == Some(&my_id);
                if !still_ctrl {
                    if let Some(stop_tx) = lease_stop_c
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                    {
                        let _ = stop_tx.send(true);
                    }
                }
                if state_tx.send(next).is_err() {
                    return;
                }
            }
        });

        let _ = db_c;
        Ok(Self {
            db,
            app_key: app.key,
            host: app.host,
            lease_interval: lease_interval.max(Duration::from_millis(20)),
            state_rx,
            lease_stop,
            watch_stop,
        })
    }

    pub fn app_key(&self) -> &str {
        &self.app_key
    }

    pub fn current(&self) -> Option<AppRecord> {
        self.state_rx.borrow().clone()
    }

    pub fn subscribe_state(&self) -> watch::Receiver<Option<AppRecord>> {
        self.state_rx.clone()
    }

    /// Ask the host for control of this remote window. When granted, starts
    /// sending controller lease heartbeats automatically until control is
    /// released, preempted, or this handle is dropped.
    pub async fn request_control(&self, timeout: Duration) -> Result<HostReply> {
        let me = self.db.me();
        let req_id = next_request_id(&me.id);
        let req = HostRequest::RequestControl {
            request_id: req_id.clone(),
            app_key: self.app_key.clone(),
            requester_device: me.id,
            requester_user: me.user,
        };
        let reply = send_host_request(&self.db, &self.host, &req_id, &req, timeout).await?;
        if reply.granted {
            self.start_lease_heartbeat();
        }
        Ok(reply)
    }

    /// Explicitly hand control back to the host.
    pub async fn release_control(&self) -> Result<()> {
        self.stop_lease_heartbeat();
        let me = self.db.me();
        let req_id = next_request_id(&me.id);
        let req = HostRequest::ReleaseControl {
            request_id: req_id.clone(),
            app_key: self.app_key.clone(),
            requester_device: me.id,
        };
        let _ =
            send_host_request(&self.db, &self.host, &req_id, &req, Duration::from_secs(3)).await;
        Ok(())
    }

    /// Send an input event over `input/<app_key>` (the host enforces that only
    /// the current controller's events are accepted).
    pub async fn send_input(&self, event: &InputEvent) -> Result<()> {
        let json = serde_json::to_string(event)?;
        self.db
            .channel::<String>(&input_channel(&self.app_key))
            .type_tag(INPUT_TAG)
            .publish(&json)
            .await
    }

    /// Publish a window-relative cursor (`0.0..=1.0`, 120 Hz rate-limited via M4).
    /// Returns `Ok(true)` if sent or `Ok(false)` if rate-limited.
    pub async fn set_cursor(&self, x: f32, y: f32) -> Result<bool> {
        self.db.presence().cursor(&self.app_key, x, y).await
    }

    /// Stop sending control heartbeats (useful in tests to simulate a hung
    /// controller without dropping the entire client).
    pub fn stop_lease_heartbeat(&self) {
        if let Some(tx) = self
            .lease_stop
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tx.send(true);
        }
    }

    /// Cleanly release control, unregister as a viewer, and stop background tasks.
    pub async fn close(self) -> Result<()> {
        let _ = self.release_control().await;
        let me = self.db.me();
        let req_id = next_request_id(&me.id);
        let leave = HostRequest::LeaveViewer {
            request_id: req_id.clone(),
            app_key: self.app_key.clone(),
            viewer_device: me.id,
        };
        let _ = send_host_request(
            &self.db,
            &self.host,
            &req_id,
            &leave,
            Duration::from_secs(2),
        )
        .await;
        let _ = self.watch_stop.send(true);
        Ok(())
    }

    fn start_lease_heartbeat(&self) {
        self.stop_lease_heartbeat();
        let (tx, mut rx) = watch::channel(false);
        *self.lease_stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);

        let db = self.db.clone();
        let app_key = self.app_key.clone();
        let controller = self.db.device_id();
        let period = self.lease_interval;
        tokio::spawn(async move {
            let mut seq = 0u64;
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        seq += 1;
                        let beat = ControlLeaseBeat {
                            app_key: app_key.clone(),
                            controller: controller.clone(),
                            seq,
                        };
                        if let Ok(json) = serde_json::to_string(&beat) {
                            let _ = db
                                .channel::<String>(&ctrl_lease_channel(&app_key))
                                .type_tag(CTRL_LEASE_TAG)
                                .latest()
                                .publish(&json)
                                .await;
                        }
                    }
                    _ = rx.changed() => return,
                }
            }
        });
    }
}

impl Drop for RemoteWindowHandle {
    fn drop(&mut self) {
        self.stop_lease_heartbeat();
        let _ = self.watch_stop.send(true);
    }
}
