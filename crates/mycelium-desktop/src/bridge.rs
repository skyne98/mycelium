//! Dedicated Tokio runtime thread bridged to a synchronous compositor event
//! loop (such as `niri`'s `calloop`) through plain channels and an optional
//! wake callback.

use crate::host::{DesktopHost, HostConfig};
use crate::model::{AppRecord, ControlEvent, HostReply, InputEvent, MachineGroup, WindowInfo};
use crate::viewer::{get_app, overview_snapshot, watch_overview, RemoteWindowHandle};
use mycelium::{DeviceId, Mycelium, Result};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::mpsc as tokio_mpsc;

/// Commands sent from the compositor's main loop (e.g. `calloop`) into the
/// mycelium tokio runtime thread.
#[derive(Clone, Debug)]
pub enum CompositorCommand {
    PublishWindow(WindowInfo),
    UpdateWindow(WindowInfo),
    CloseWindow { window_id: String },
    OpenRemoteWindow { app_key: String },
    CloseRemoteWindow { app_key: String },
    RequestControl { app_key: String, timeout: Duration },
    ReleaseControl { app_key: String },
    DecideControl { request_id: String, approve: bool },
    SendInput { app_key: String, event: InputEvent },
    RefreshOverview,
    Shutdown,
}

/// Events pushed from mycelium back to the compositor's main loop.
#[derive(Clone, Debug)]
pub enum DesktopEvent {
    Ready {
        device_id: DeviceId,
    },
    OverviewUpdated(Vec<MachineGroup>),
    RemoteWindowOpened(AppRecord),
    RemoteWindowUpdated(AppRecord),
    RemoteWindowClosed {
        app_key: String,
    },
    ControlReply {
        app_key: String,
        reply: HostReply,
    },
    ControlEvent(ControlEvent),
    InputReceived {
        window_id: String,
        from: DeviceId,
        event: InputEvent,
    },
    Error(String),
}

/// Bridge handle owned by the synchronous compositor thread.
pub struct DesktopBridge {
    cmd_tx: tokio_mpsc::UnboundedSender<CompositorCommand>,
    ev_rx: std_mpsc::Receiver<DesktopEvent>,
    thread: Option<JoinHandle<()>>,
}

impl DesktopBridge {
    /// Spawn a dedicated OS thread running its own Tokio runtime, connecting
    /// to mycelium inside that runtime via `connect` so the caller (e.g.
    /// `niri`'s `calloop` main thread) needs no Tokio runtime at all.
    ///
    /// Pass `wake` (e.g. `Arc::new(move || ping.ping())` for `calloop`) to be
    /// notified whenever a `DesktopEvent` is queued.
    pub fn spawn_connector<F>(
        connect: F,
        host_cfg: HostConfig,
        wake: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self
    where
        F: FnOnce() -> Pin<Box<dyn Future<Output = Result<Mycelium>> + Send>> + Send + 'static,
    {
        let (cmd_tx, cmd_rx) = tokio_mpsc::unbounded_channel();
        let (ev_tx, ev_rx) = std_mpsc::channel();

        let thread = std::thread::Builder::new()
            .name("mycelium-desktop-bridge".to_string())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .expect("build mycelium-desktop tokio runtime");
                rt.block_on(async move {
                    match connect().await {
                        Ok(db) => run_bridge(db, host_cfg, cmd_rx, ev_tx, wake).await,
                        Err(e) => {
                            emit(&ev_tx, &wake, DesktopEvent::Error(format!("connect: {e}")));
                        }
                    }
                });
            })
            .expect("spawn mycelium-desktop-bridge thread");

        Self {
            cmd_tx,
            ev_rx,
            thread: Some(thread),
        }
    }

    /// Spawn a dedicated OS thread running its own Tokio runtime around an
    /// already-connected `Mycelium` handle.
    pub fn spawn(
        db: Mycelium,
        host_cfg: HostConfig,
        wake: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        Self::spawn_connector(move || Box::pin(async move { Ok(db) }), host_cfg, wake)
    }

    /// Non-blocking send from the compositor thread into the mycelium runtime.
    pub fn send(&self, cmd: CompositorCommand) -> bool {
        self.cmd_tx.send(cmd).is_ok()
    }

    /// Non-blocking poll of the next event for the compositor thread.
    pub fn try_recv(&self) -> Option<DesktopEvent> {
        self.ev_rx.try_recv().ok()
    }

    /// Blocking wait for the next event up to `timeout` (useful in tests or
    /// simple loops).
    pub fn recv_timeout(&self, timeout: Duration) -> Option<DesktopEvent> {
        self.ev_rx.recv_timeout(timeout).ok()
    }

    /// Request graceful shutdown and join the runtime thread.
    pub fn shutdown(mut self) {
        let _ = self.cmd_tx.send(CompositorCommand::Shutdown);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for DesktopBridge {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(CompositorCommand::Shutdown);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn emit(
    tx: &std_mpsc::Sender<DesktopEvent>,
    wake: &Option<Arc<dyn Fn() + Send + Sync>>,
    ev: DesktopEvent,
) {
    if tx.send(ev).is_ok() {
        if let Some(w) = wake {
            w();
        }
    }
}

async fn run_bridge(
    db: Mycelium,
    host_cfg: HostConfig,
    mut cmd_rx: tokio_mpsc::UnboundedReceiver<CompositorCommand>,
    ev_tx: std_mpsc::Sender<DesktopEvent>,
    wake: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    let host = match DesktopHost::start(db.clone(), host_cfg.clone()).await {
        Ok(h) => h,
        Err(e) => {
            emit(
                &ev_tx,
                &wake,
                DesktopEvent::Error(format!("host start: {e}")),
            );
            return;
        }
    };

    emit(
        &ev_tx,
        &wake,
        DesktopEvent::Ready {
            device_id: db.device_id(),
        },
    );

    // Forward overview updates.
    let mut overview_rx = watch_overview(db.clone());
    let ev_ov = ev_tx.clone();
    let wake_ov = wake.clone();
    let ov_task = tokio::spawn(async move {
        while let Some(groups) = overview_rx.recv().await {
            emit(&ev_ov, &wake_ov, DesktopEvent::OverviewUpdated(groups));
        }
    });

    // Forward host control events.
    let mut ctrl_rx = host.subscribe_events();
    let ev_ctrl = ev_tx.clone();
    let wake_ctrl = wake.clone();
    let ctrl_task = tokio::spawn(async move {
        while let Ok(ce) = ctrl_rx.recv().await {
            emit(&ev_ctrl, &wake_ctrl, DesktopEvent::ControlEvent(ce));
        }
    });

    let mut remotes: HashMap<String, RemoteWindowHandle> = HashMap::new();
    let mut input_tasks: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();

    while let Some(cmd) = cmd_rx.recv().await {
        match cmd {
            CompositorCommand::PublishWindow(info) => {
                let wid = info.window_id.clone();
                match host.publish_window(info).await {
                    Ok(_) => {
                        if let std::collections::hash_map::Entry::Vacant(slot) =
                            input_tasks.entry(wid.clone())
                        {
                            if let Ok(mut in_rx) = host.subscribe_input(&wid).await {
                                let ev_in = ev_tx.clone();
                                let wake_in = wake.clone();
                                let wid_c = wid;
                                let h = tokio::spawn(async move {
                                    while let Some((from, event)) = in_rx.recv().await {
                                        emit(
                                            &ev_in,
                                            &wake_in,
                                            DesktopEvent::InputReceived {
                                                window_id: wid_c.clone(),
                                                from,
                                                event,
                                            },
                                        );
                                    }
                                });
                                slot.insert(h);
                            }
                        }
                    }
                    Err(e) => emit(
                        &ev_tx,
                        &wake,
                        DesktopEvent::Error(format!("publish_window: {e}")),
                    ),
                }
            }
            CompositorCommand::UpdateWindow(info) => {
                if let Err(e) = host.update_window(info).await {
                    emit(
                        &ev_tx,
                        &wake,
                        DesktopEvent::Error(format!("update_window: {e}")),
                    );
                }
            }
            CompositorCommand::CloseWindow { window_id } => {
                if let Some(h) = input_tasks.remove(&window_id) {
                    h.abort();
                }
                if let Err(e) = host.close_window(&window_id).await {
                    emit(
                        &ev_tx,
                        &wake,
                        DesktopEvent::Error(format!("close_window: {e}")),
                    );
                }
            }
            CompositorCommand::OpenRemoteWindow { app_key } => match get_app(&db, &app_key).await {
                Ok(Some(app)) => {
                    let lease_interval =
                        (host_cfg.controller_lease_ttl / 3).max(Duration::from_millis(25));
                    match RemoteWindowHandle::open_with_lease_interval(
                        db.clone(),
                        app.clone(),
                        lease_interval,
                    )
                    .await
                    {
                        Ok(handle) => {
                            let mut state_rx = handle.subscribe_state();
                            let ev_r = ev_tx.clone();
                            let wake_r = wake.clone();
                            let ak = app_key.clone();
                            tokio::spawn(async move {
                                while state_rx.changed().await.is_ok() {
                                    let cur = state_rx.borrow().clone();
                                    match cur {
                                        Some(rec) => emit(
                                            &ev_r,
                                            &wake_r,
                                            DesktopEvent::RemoteWindowUpdated(rec),
                                        ),
                                        None => {
                                            emit(
                                                &ev_r,
                                                &wake_r,
                                                DesktopEvent::RemoteWindowClosed { app_key: ak },
                                            );
                                            return;
                                        }
                                    }
                                }
                            });
                            remotes.insert(app_key, handle);
                            emit(&ev_tx, &wake, DesktopEvent::RemoteWindowOpened(app));
                        }
                        Err(e) => emit(
                            &ev_tx,
                            &wake,
                            DesktopEvent::Error(format!("open_remote: {e}")),
                        ),
                    }
                }
                Ok(None) => emit(
                    &ev_tx,
                    &wake,
                    DesktopEvent::Error(format!("remote window '{app_key}' not found")),
                ),
                Err(e) => emit(&ev_tx, &wake, DesktopEvent::Error(format!("get_app: {e}"))),
            },
            CompositorCommand::CloseRemoteWindow { app_key } => {
                if let Some(handle) = remotes.remove(&app_key) {
                    let _ = handle.close().await;
                    emit(&ev_tx, &wake, DesktopEvent::RemoteWindowClosed { app_key });
                }
            }
            CompositorCommand::RequestControl { app_key, timeout } => {
                if let Some(handle) = remotes.get(&app_key) {
                    match handle.request_control(timeout).await {
                        Ok(reply) => {
                            emit(&ev_tx, &wake, DesktopEvent::ControlReply { app_key, reply })
                        }
                        Err(e) => emit(
                            &ev_tx,
                            &wake,
                            DesktopEvent::Error(format!("request_control: {e}")),
                        ),
                    }
                } else {
                    emit(
                        &ev_tx,
                        &wake,
                        DesktopEvent::Error(format!("remote window '{app_key}' is not open")),
                    );
                }
            }
            CompositorCommand::ReleaseControl { app_key } => {
                if let Some(handle) = remotes.get(&app_key) {
                    let _ = handle.release_control().await;
                }
            }
            CompositorCommand::DecideControl {
                request_id,
                approve,
            } => {
                host.decide_control(&request_id, approve);
            }
            CompositorCommand::SendInput { app_key, event } => {
                if let Some(handle) = remotes.get(&app_key) {
                    if let Err(e) = handle.send_input(&event).await {
                        emit(
                            &ev_tx,
                            &wake,
                            DesktopEvent::Error(format!("send_input: {e}")),
                        );
                    }
                }
            }
            CompositorCommand::RefreshOverview => {
                if let Ok(snap) = overview_snapshot(&db).await {
                    emit(&ev_tx, &wake, DesktopEvent::OverviewUpdated(snap));
                }
            }
            CompositorCommand::Shutdown => {
                break;
            }
        }
    }

    for (_, handle) in remotes.drain() {
        let _ = handle.close().await;
    }
    for (_, h) in input_tasks.drain() {
        h.abort();
    }
    ov_task.abort();
    ctrl_task.abort();
    let _ = host.shutdown().await;
}
