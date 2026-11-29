//! Shared data model and wire types for mycelium desktop app directory,
//! control handover, and input forwarding (M8, foundation for M9–M11).
//!
//! - Doc `desktop/apps`: key `<device>/<window>` -> `AppRecord`.
//!   Each host writes only its own `<me.id>/*` keys.
//! - Reliable channel `_desktop/ctrl/req/<host>`: control & viewer requests.
//! - Reliable channel `_desktop/ctrl/res/<req_id>`: request replies.
//! - Latest-only channel `_desktop/ctrl/lease/<app_key>`: controller heartbeats.
//! - Reliable channel `input/<app_key>`: input events accepted only from the
//!   current `controller` device.

use mycelium::{DeviceId, UserId};
use serde::{Deserialize, Serialize};

/// Doc storing all published toplevel windows across the mesh.
pub const APPS_DOC: &str = "desktop/apps";

pub fn app_key(host: &DeviceId, window_id: &str) -> String {
    format!("{}/{window_id}", host.as_str())
}

pub fn ctrl_req_channel(host: &DeviceId) -> String {
    format!("_desktop/ctrl/req/{}", host.as_str())
}

pub fn ctrl_res_channel(request_id: &str) -> String {
    format!("_desktop/ctrl/res/{request_id}")
}

pub fn ctrl_lease_channel(app_key: &str) -> String {
    format!("_desktop/ctrl/lease/{app_key}")
}

pub fn input_channel(app_key: &str) -> String {
    format!("input/{app_key}")
}

/// Streaming profile advertised per window (used by M9/M11 codecs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamProfile {
    /// Sharpness and variable frame rate (damage-driven).
    #[default]
    App,
    /// Fixed high frame rate, latency first.
    Game,
}

/// Local window metadata supplied by a compositor (e.g. niri) to `DesktopHost`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WindowInfo {
    pub window_id: String,
    pub app_id: String,
    pub title: String,
    pub size: (u32, u32),
    pub scale: f32,
    pub profile: StreamProfile,
}

/// Entry stored in doc `desktop/apps` under `<device>/<window>`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AppRecord {
    pub key: String,
    pub window_id: String,
    pub app_id: String,
    pub title: String,
    pub size: (u32, u32),
    pub scale: f32,
    pub host: DeviceId,
    pub owner: UserId,
    pub controller: Option<DeviceId>,
    pub viewers: Vec<DeviceId>,
    pub profile: StreamProfile,
}

/// Machine-grouped overview of remote apps for UI rendering.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineGroup {
    pub host: DeviceId,
    pub host_name: String,
    pub owner: UserId,
    pub owner_name: String,
    pub owner_colour: String,
    pub apps: Vec<AppRecord>,
}

/// Mesh request sent from a viewer to a window's host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HostRequest {
    RequestControl {
        request_id: String,
        app_key: String,
        requester_device: DeviceId,
        requester_user: UserId,
    },
    ReleaseControl {
        request_id: String,
        app_key: String,
        requester_device: DeviceId,
    },
    JoinViewer {
        request_id: String,
        app_key: String,
        viewer_device: DeviceId,
    },
    LeaveViewer {
        request_id: String,
        app_key: String,
        viewer_device: DeviceId,
    },
}

/// Mesh reply sent from a host back to the requesting device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostReply {
    pub request_id: String,
    pub granted: bool,
    pub controller: Option<DeviceId>,
    pub reason: Option<String>,
}

/// Heartbeat sent by the active controller so the host can reclaim control if
/// the controller disappears.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlLeaseBeat {
    pub app_key: String,
    pub controller: DeviceId,
    pub seq: u64,
}

/// Host-side notification for compositor UI (badges, notices, approval prompt).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlEvent {
    Granted {
        app_key: String,
        controller: DeviceId,
        previous_controller: Option<DeviceId>,
    },
    Reclaimed {
        app_key: String,
        previous_controller: DeviceId,
        reason: String,
    },
    ApprovalNeeded {
        request_id: String,
        app_key: String,
        requester_device: DeviceId,
        requester_user: UserId,
    },
}

/// Input events forwarded from the active controller over `input/<app>` (M8/M9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InputEvent {
    Key {
        keycode: u32,
        pressed: bool,
        time_ms: u32,
    },
    Keymap {
        format: String,
        keymap: String,
    },
    PointerMotion {
        /// Window-relative coordinates in logical pixels.
        x: f64,
        y: f64,
        time_ms: u32,
    },
    PointerButton {
        button: u32,
        pressed: bool,
        time_ms: u32,
    },
    Scroll {
        dx: f64,
        dy: f64,
        time_ms: u32,
    },
    Touch {
        slot: i32,
        phase: TouchPhase,
        x: f64,
        y: f64,
        time_ms: u32,
    },
    Stylus {
        x: f64,
        y: f64,
        pressure: f32,
        tilt_x: f32,
        tilt_y: f32,
        rotation: f32,
        hover: bool,
        time_ms: u32,
    },
    /// Controller's viewport sets the remote app's logical size.
    ViewportResize {
        width: u32,
        height: u32,
        scale: f32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TouchPhase {
    Down,
    Move,
    Up,
    Cancel,
}
