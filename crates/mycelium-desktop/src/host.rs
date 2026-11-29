//! Host-side window publisher, control arbitrator, controller-liveness
//! watchdog, and controller-only input gate (`DesktopHost`).

use crate::model::{
    app_key, ctrl_lease_channel, ctrl_req_channel, ctrl_res_channel, input_channel, AppRecord,
    ControlEvent, ControlLeaseBeat, HostReply, HostRequest, InputEvent, WindowInfo, APPS_DOC,
};
use mycelium::{ChannelEvent, DeviceId, Mycelium, Result, UserId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, oneshot, watch};

pub(crate) const CTRL_REQ_TAG: &str = "mycelium_desktop::ctrl_req";
pub(crate) const CTRL_RES_TAG: &str = "mycelium_desktop::ctrl_res";
pub(crate) const CTRL_LEASE_TAG: &str = "mycelium_desktop::ctrl_lease";
pub(crate) const INPUT_TAG: &str = "mycelium_desktop::input";

/// Configuration for `DesktopHost`.
#[derive(Clone, Debug)]
pub struct HostConfig {
    /// How long without a lease beat before the host reclaims control from a
    /// silent/crashed remote controller. Default: 5 s.
    pub controller_lease_ttl: Duration,
    /// How long to wait for a manual approval decision when a non-owner
    /// requests control of an already-controlled app. Default: 30 s.
    pub approval_timeout: Duration,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            controller_lease_ttl: Duration::from_secs(5),
            approval_timeout: Duration::from_secs(30),
        }
    }
}

struct HostedWindow {
    record: AppRecord,
    controller_last_seen: Option<Instant>,
    lease_stop: watch::Sender<bool>,
}

struct HostState {
    windows: HashMap<String, HostedWindow>,
    pending_approvals: HashMap<String, oneshot::Sender<bool>>,
}

/// Manages this machine's published windows in doc `desktop/apps`, arbitrates
/// control handover, reclaims control when a remote controller disconnects,
/// and gates `input/<app>` strictly to the active controller's `DeviceId`.
#[derive(Clone)]
pub struct DesktopHost {
    db: Mycelium,
    cfg: HostConfig,
    state: Arc<Mutex<HostState>>,
    events_tx: broadcast::Sender<ControlEvent>,
    stop: Arc<StopGuard>,
}

struct StopGuard {
    tx: watch::Sender<bool>,
}

impl Drop for StopGuard {
    fn drop(&mut self) {
        let _ = self.tx.send(true);
    }
}

impl DesktopHost {
    /// Start hosting windows for this device. Immediately cleans up any stale
    /// `<me.id>/*` entries left in `desktop/apps` from an earlier crash or
    /// restart, leaving other hosts' keys untouched.
    pub async fn start(db: Mycelium, cfg: HostConfig) -> Result<Self> {
        let (events_tx, _) = broadcast::channel(128);
        let (stop_tx, stop_rx) = watch::channel(false);
        let state = Arc::new(Mutex::new(HostState {
            windows: HashMap::new(),
            pending_approvals: HashMap::new(),
        }));

        let host = Self {
            db: db.clone(),
            cfg: cfg.clone(),
            state: state.clone(),
            events_tx: events_tx.clone(),
            stop: Arc::new(StopGuard { tx: stop_tx }),
        };

        // Reconcile stale entries owned by this device from any previous run.
        host.cleanup_own_stale_keys().await?;

        // Subscribe to control & viewer requests targeting this host.
        let req_ch = ctrl_req_channel(&db.device_id());
        let mut req_rx = db
            .channel::<String>(&req_ch)
            .type_tag(CTRL_REQ_TAG)
            .subscribe()
            .await?;

        // Spawn request handler loop.
        let host_req = host.clone();
        let mut stop_req = stop_rx.clone();
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = req_rx.recv() => r,
                    _ = stop_req.changed() => return,
                };
                let Some(ev) = ev else { return };
                let ChannelEvent::Message(from_dev, raw) = ev else {
                    continue;
                };
                let Ok(req) = serde_json::from_str::<HostRequest>(&raw) else {
                    continue;
                };
                host_req.handle_request(from_dev, req).await;
            }
        });

        // Spawn controller liveness watchdog.
        let host_wd = host.clone();
        let mut stop_wd = stop_rx;
        let tick = (cfg.controller_lease_ttl / 3).max(Duration::from_millis(25));
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        host_wd.reap_expired_controllers().await;
                    }
                    _ = stop_wd.changed() => return,
                }
            }
        });

        Ok(host)
    }

    /// Subscribe to host-side `ControlEvent`s (granted, reclaimed, approval needed).
    pub fn subscribe_events(&self) -> broadcast::Receiver<ControlEvent> {
        self.events_tx.subscribe()
    }

    /// Remove any stale `<me.id>/*` keys in `desktop/apps` (called automatically
    /// on `start`). Never touches keys owned by other hosts.
    async fn cleanup_own_stale_keys(&self) -> Result<()> {
        let doc = self.db.doc(APPS_DOC);
        let _ = doc.sync().await;
        let prefix = format!("{}/", self.db.device_id().as_str());
        let stale: Vec<String> = doc
            .entries_raw()
            .into_keys()
            .filter(|k| k.starts_with(&prefix))
            .collect();
        if !stale.is_empty() {
            for k in stale {
                let _ = doc.remove(&k);
            }
            let _ = doc.sync().await;
        }
        Ok(())
    }

    /// Publish (or replace) a local toplevel window under `<me.id>/<window_id>`.
    pub async fn publish_window(&self, info: WindowInfo) -> Result<AppRecord> {
        let me = self.db.me();
        let key = app_key(&me.id, &info.window_id);

        let (record, need_lease_task) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = st.windows.get_mut(&key) {
                existing.record.app_id = info.app_id;
                existing.record.title = info.title;
                existing.record.size = info.size;
                existing.record.scale = info.scale;
                existing.record.profile = info.profile;
                (existing.record.clone(), None)
            } else {
                let (lease_stop, lease_rx) = watch::channel(false);
                let rec = AppRecord {
                    key: key.clone(),
                    window_id: info.window_id,
                    app_id: info.app_id,
                    title: info.title,
                    size: info.size,
                    scale: info.scale,
                    host: me.id,
                    owner: me.user,
                    controller: None,
                    viewers: Vec::new(),
                    profile: info.profile,
                };
                st.windows.insert(
                    key.clone(),
                    HostedWindow {
                        record: rec.clone(),
                        controller_last_seen: None,
                        lease_stop,
                    },
                );
                (rec, Some(lease_rx))
            }
        };

        if let Some(lease_rx) = need_lease_task {
            self.spawn_lease_listener(key.clone(), lease_rx).await?;
        }

        self.write_app_record(&record).await?;
        Ok(record)
    }

    /// Update metadata for an existing local window (title, size, scale, profile).
    pub async fn update_window(&self, info: WindowInfo) -> Result<AppRecord> {
        self.publish_window(info).await
    }

    /// Unpublish a local window and remove its `<me.id>/<window_id>` key.
    pub async fn close_window(&self, window_id: &str) -> Result<()> {
        let key = app_key(&self.db.device_id(), window_id);
        let removed = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.windows.remove(&key)
        };
        if let Some(w) = removed {
            let _ = w.lease_stop.send(true);
        }
        let doc = self.db.doc(APPS_DOC);
        doc.remove(&key)?;
        doc.sync().await?;
        Ok(())
    }

    /// Snapshot of a window currently hosted by this device.
    pub fn get_window(&self, window_id: &str) -> Option<AppRecord> {
        let key = app_key(&self.db.device_id(), window_id);
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.windows.get(&key).map(|w| w.record.clone())
    }

    /// List all windows currently hosted by this device.
    pub fn list_local_windows(&self) -> Vec<AppRecord> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<AppRecord> = st.windows.values().map(|w| w.record.clone()).collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    /// Approve or deny a pending non-owner control request notified via
    /// `ControlEvent::ApprovalNeeded`.
    pub fn decide_control(&self, request_id: &str, approve: bool) -> bool {
        let tx = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pending_approvals.remove(request_id)
        };
        match tx {
            Some(tx) => tx.send(approve).is_ok(),
            None => false,
        }
    }

    /// Explicitly reclaim control of a local window on the host.
    pub async fn reclaim_control(&self, window_id: &str, reason: &str) -> Result<()> {
        let key = app_key(&self.db.device_id(), window_id);
        self.reclaim_by_key(&key, reason).await
    }

    /// Subscribe to input events for `window_id`. Events are strictly filtered
    /// so ONLY input originating from the window's active `controller` device
    /// is delivered. If the active controller's stream disconnects, control is
    /// reclaimed automatically.
    pub async fn subscribe_input(
        &self,
        window_id: &str,
    ) -> Result<mpsc::Receiver<(DeviceId, InputEvent)>> {
        let key = app_key(&self.db.device_id(), window_id);
        let mut raw_rx = self
            .db
            .channel::<String>(&input_channel(&key))
            .type_tag(INPUT_TAG)
            .subscribe()
            .await?;
        let (tx, rx) = mpsc::channel(256);
        let host = self.clone();
        let mut stop = self.stop.tx.subscribe();

        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = raw_rx.recv() => r,
                    _ = stop.changed() => return,
                    _ = tx.closed() => return,
                };
                let Some(ev) = ev else { return };
                match ev {
                    ChannelEvent::Message(from_dev, raw) => {
                        let allowed = {
                            let mut st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(w) = st.windows.get_mut(&key) {
                                if w.record.controller.as_ref() == Some(&from_dev) {
                                    w.controller_last_seen = Some(Instant::now());
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            }
                        };
                        if !allowed {
                            continue;
                        }
                        if let Ok(input_ev) = serde_json::from_str::<InputEvent>(&raw) {
                            if tx.send((from_dev, input_ev)).await.is_err() {
                                return;
                            }
                        }
                    }
                    ChannelEvent::PublisherClosed(from_dev) => {
                        let is_ctrl = {
                            let st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.windows
                                .get(&key)
                                .and_then(|w| w.record.controller.as_ref())
                                == Some(&from_dev)
                        };
                        if is_ctrl {
                            let _ = host
                                .reclaim_by_key(&key, "controller input stream closed")
                                .await;
                        }
                    }
                    ChannelEvent::Gap(_) => {}
                }
            }
        });

        Ok(rx)
    }

    /// Cleanly remove all local windows and stop background tasks.
    pub async fn shutdown(self) -> Result<()> {
        let keys: Vec<String> = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let keys: Vec<String> = st.windows.keys().cloned().collect();
            for (_, w) in st.windows.drain() {
                let _ = w.lease_stop.send(true);
            }
            keys
        };
        let doc = self.db.doc(APPS_DOC);
        for k in keys {
            let _ = doc.remove(&k);
        }
        let _ = doc.sync().await;
        let _ = self.stop.tx.send(true);
        Ok(())
    }

    async fn spawn_lease_listener(
        &self,
        key: String,
        mut lease_stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut rx = self
            .db
            .channel::<String>(&ctrl_lease_channel(&key))
            .type_tag(CTRL_LEASE_TAG)
            .latest()
            .subscribe()
            .await?;
        let host = self.clone();
        let mut host_stop = self.stop.tx.subscribe();
        tokio::spawn(async move {
            loop {
                let ev = tokio::select! {
                    r = rx.recv() => r,
                    _ = lease_stop.changed() => return,
                    _ = host_stop.changed() => return,
                };
                let Some(ev) = ev else { return };
                match ev {
                    ChannelEvent::Message(from_dev, raw) => {
                        if let Ok(beat) = serde_json::from_str::<ControlLeaseBeat>(&raw) {
                            if beat.app_key == key && beat.controller == from_dev {
                                let mut st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(w) = st.windows.get_mut(&key) {
                                    if w.record.controller.as_ref() == Some(&from_dev) {
                                        w.controller_last_seen = Some(Instant::now());
                                    }
                                }
                            }
                        }
                    }
                    ChannelEvent::PublisherClosed(from_dev) => {
                        let is_ctrl = {
                            let st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.windows
                                .get(&key)
                                .and_then(|w| w.record.controller.as_ref())
                                == Some(&from_dev)
                        };
                        if is_ctrl {
                            let _ = host.reclaim_by_key(&key, "controller disconnected").await;
                        }
                    }
                    ChannelEvent::Gap(_) => {}
                }
            }
        });
        Ok(())
    }

    async fn resolve_verified_user(&self, from_dev: &DeviceId, claimed_user: UserId) -> UserId {
        if *from_dev == self.db.device_id() {
            return self.db.me().user;
        }
        if let Ok(reg) = self.db.identity_registry().await {
            if let Some(dev) = reg.devices.get(from_dev) {
                return dev.user.clone();
            }
        }
        claimed_user
    }

    async fn handle_request(&self, from_dev: DeviceId, req: HostRequest) {
        match req {
            HostRequest::RequestControl {
                request_id,
                app_key,
                requester_device,
                requester_user,
            } => {
                if from_dev != requester_device {
                    self.send_reply(
                        &request_id,
                        HostReply {
                            request_id: request_id.clone(),
                            granted: false,
                            controller: None,
                            reason: Some("requester device mismatch".to_string()),
                        },
                    )
                    .await;
                    return;
                }
                let verified_user = self.resolve_verified_user(&from_dev, requester_user).await;
                self.handle_control_request(request_id, app_key, from_dev, verified_user)
                    .await;
            }
            HostRequest::ReleaseControl {
                request_id,
                app_key,
                requester_device,
            } => {
                if from_dev == requester_device {
                    let should_reclaim = {
                        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.windows
                            .get(&app_key)
                            .and_then(|w| w.record.controller.as_ref())
                            == Some(&from_dev)
                    };
                    if should_reclaim {
                        let _ = self
                            .reclaim_by_key(&app_key, "released by controller")
                            .await;
                    }
                }
                let ctrl = {
                    let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.windows
                        .get(&app_key)
                        .and_then(|w| w.record.controller.clone())
                };
                self.send_reply(
                    &request_id,
                    HostReply {
                        request_id: request_id.clone(),
                        granted: true,
                        controller: ctrl,
                        reason: None,
                    },
                )
                .await;
            }
            HostRequest::JoinViewer {
                request_id,
                app_key,
                viewer_device,
            } => {
                let updated = if from_dev == viewer_device {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.windows.get_mut(&app_key).map(|w| {
                        if !w.record.viewers.contains(&from_dev) {
                            w.record.viewers.push(from_dev.clone());
                            w.record.viewers.sort();
                        }
                        w.record.clone()
                    })
                } else {
                    None
                };
                if let Some(rec) = updated {
                    let _ = self.write_app_record(&rec).await;
                    self.send_reply(
                        &request_id,
                        HostReply {
                            request_id: request_id.clone(),
                            granted: true,
                            controller: rec.controller,
                            reason: None,
                        },
                    )
                    .await;
                } else {
                    self.send_reply(
                        &request_id,
                        HostReply {
                            request_id: request_id.clone(),
                            granted: false,
                            controller: None,
                            reason: Some(format!("window '{app_key}' not found on host")),
                        },
                    )
                    .await;
                }
            }
            HostRequest::LeaveViewer {
                request_id,
                app_key,
                viewer_device,
            } => {
                let updated = if from_dev == viewer_device {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.windows.get_mut(&app_key).map(|w| {
                        w.record.viewers.retain(|d| d != &from_dev);
                        w.record.clone()
                    })
                } else {
                    None
                };
                if let Some(rec) = updated {
                    let _ = self.write_app_record(&rec).await;
                    self.send_reply(
                        &request_id,
                        HostReply {
                            request_id: request_id.clone(),
                            granted: true,
                            controller: rec.controller,
                            reason: None,
                        },
                    )
                    .await;
                } else {
                    self.send_reply(
                        &request_id,
                        HostReply {
                            request_id: request_id.clone(),
                            granted: false,
                            controller: None,
                            reason: Some(format!("window '{app_key}' not found on host")),
                        },
                    )
                    .await;
                }
            }
        }
    }

    async fn handle_control_request(
        &self,
        request_id: String,
        app_key: String,
        requester_device: DeviceId,
        requester_user: UserId,
    ) {
        enum Action {
            GrantImmediately {
                record: Box<AppRecord>,
                previous: Option<DeviceId>,
            },
            WaitForApproval {
                rx: oneshot::Receiver<bool>,
            },
        }

        let action = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(w) = st.windows.get_mut(&app_key) else {
                self.send_not_found_later(&request_id);
                return;
            };
            let is_owner = requester_user == w.record.owner;
            let is_idle = w.record.controller.is_none();
            let already_ctrl = w.record.controller.as_ref() == Some(&requester_device);

            if is_owner || is_idle || already_ctrl {
                let previous = w.record.controller.replace(requester_device.clone());
                w.controller_last_seen = Some(Instant::now());
                Action::GrantImmediately {
                    record: Box::new(w.record.clone()),
                    previous,
                }
            } else {
                let (tx, rx) = oneshot::channel();
                st.pending_approvals.insert(request_id.clone(), tx);
                Action::WaitForApproval { rx }
            }
        };

        match action {
            Action::GrantImmediately { record, previous } => {
                let _ = self.write_app_record(&record).await;
                let _ = self.events_tx.send(ControlEvent::Granted {
                    app_key,
                    controller: requester_device.clone(),
                    previous_controller: previous,
                });
                self.send_reply(
                    &request_id,
                    HostReply {
                        request_id: request_id.clone(),
                        granted: true,
                        controller: Some(requester_device),
                        reason: None,
                    },
                )
                .await;
            }
            Action::WaitForApproval { rx } => {
                let _ = self.events_tx.send(ControlEvent::ApprovalNeeded {
                    request_id: request_id.clone(),
                    app_key: app_key.clone(),
                    requester_device: requester_device.clone(),
                    requester_user,
                });
                let host = self.clone();
                let timeout = self.cfg.approval_timeout;
                tokio::spawn(async move {
                    let approved = match tokio::time::timeout(timeout, rx).await {
                        Ok(Ok(true)) => Ok(()),
                        Ok(Ok(false)) => Err("denied by host".to_string()),
                        Ok(Err(_)) => Err("approval cancelled".to_string()),
                        Err(_) => {
                            let mut st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.pending_approvals.remove(&request_id);
                            Err("approval timed out".to_string())
                        }
                    };
                    match approved {
                        Ok(()) => {
                            let res = {
                                let mut st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                                st.windows.get_mut(&app_key).map(|w| {
                                    let prev =
                                        w.record.controller.replace(requester_device.clone());
                                    w.controller_last_seen = Some(Instant::now());
                                    (w.record.clone(), prev)
                                })
                            };
                            if let Some((rec, prev)) = res {
                                let _ = host.write_app_record(&rec).await;
                                let _ = host.events_tx.send(ControlEvent::Granted {
                                    app_key,
                                    controller: requester_device.clone(),
                                    previous_controller: prev,
                                });
                                host.send_reply(
                                    &request_id,
                                    HostReply {
                                        request_id: request_id.clone(),
                                        granted: true,
                                        controller: Some(requester_device),
                                        reason: None,
                                    },
                                )
                                .await;
                            } else {
                                host.send_reply(
                                    &request_id,
                                    HostReply {
                                        request_id: request_id.clone(),
                                        granted: false,
                                        controller: None,
                                        reason: Some("window closed before approval".to_string()),
                                    },
                                )
                                .await;
                            }
                        }
                        Err(reason) => {
                            let current = {
                                let st = host.state.lock().unwrap_or_else(|e| e.into_inner());
                                st.windows
                                    .get(&app_key)
                                    .and_then(|w| w.record.controller.clone())
                            };
                            host.send_reply(
                                &request_id,
                                HostReply {
                                    request_id: request_id.clone(),
                                    granted: false,
                                    controller: current,
                                    reason: Some(reason),
                                },
                            )
                            .await;
                        }
                    }
                });
            }
        }
    }

    fn send_not_found_later(&self, request_id: &str) {
        let host = self.clone();
        let req_id = request_id.to_string();
        tokio::spawn(async move {
            host.send_reply(
                &req_id,
                HostReply {
                    request_id: req_id.clone(),
                    granted: false,
                    controller: None,
                    reason: Some("window not found on host".to_string()),
                },
            )
            .await;
        });
    }

    async fn reap_expired_controllers(&self) {
        let now = Instant::now();
        let ttl = self.cfg.controller_lease_ttl;
        let my_id = self.db.device_id();
        let expired: Vec<String> = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.windows
                .iter()
                .filter_map(|(k, w)| {
                    let ctrl = w.record.controller.as_ref()?;
                    if *ctrl == my_id {
                        return None;
                    }
                    let last = w.controller_last_seen?;
                    if now.duration_since(last) > ttl {
                        Some(k.clone())
                    } else {
                        None
                    }
                })
                .collect()
        };

        for key in expired {
            let _ = self.reclaim_by_key(&key, "controller lease expired").await;
        }
    }

    async fn reclaim_by_key(&self, app_key: &str, reason: &str) -> Result<()> {
        let updated = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.windows.get_mut(app_key).and_then(|w| {
                let prev = w.record.controller.take()?;
                w.controller_last_seen = None;
                Some((w.record.clone(), prev))
            })
        };
        if let Some((rec, prev)) = updated {
            self.write_app_record(&rec).await?;
            let _ = self.events_tx.send(ControlEvent::Reclaimed {
                app_key: app_key.to_string(),
                previous_controller: prev,
                reason: reason.to_string(),
            });
        }
        Ok(())
    }

    async fn write_app_record(&self, rec: &AppRecord) -> Result<()> {
        let doc = self.db.doc(APPS_DOC);
        doc.set_raw(&rec.key, serde_json::to_vec(rec)?)?;
        doc.sync().await?;
        Ok(())
    }

    async fn send_reply(&self, request_id: &str, reply: HostReply) {
        if let Ok(json) = serde_json::to_string(&reply) {
            let ch = self
                .db
                .channel::<String>(&ctrl_res_channel(request_id))
                .type_tag(CTRL_RES_TAG);
            let _ = ch.publish(&json).await;
        }
    }
}
