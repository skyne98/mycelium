//! Desktop app directory, control arbitration, controller-only input gate, and
//! synchronous compositor bridge (M8) for `mycelium`.
//!
//! Designed to plug directly into `niri` (via `DesktopBridge` on a dedicated
//! Tokio runtime thread bridged to `calloop`) as well as future Windows,
//! Android, and iPad hosts/viewers.

pub mod bridge;
pub mod host;
pub mod model;
pub mod viewer;

pub use bridge::{CompositorCommand, DesktopBridge, DesktopEvent};
pub use host::{DesktopHost, HostConfig};
pub use model::{
    app_key, ctrl_lease_channel, ctrl_req_channel, ctrl_res_channel, input_channel, AppRecord,
    ControlEvent, ControlLeaseBeat, HostReply, HostRequest, InputEvent, MachineGroup,
    StreamProfile, TouchPhase, WindowInfo, APPS_DOC,
};
pub use viewer::{
    get_app, list_apps, overview_snapshot, request_control, send_host_request, watch_overview,
    RemoteWindowHandle,
};
