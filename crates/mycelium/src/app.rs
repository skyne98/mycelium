//! The app platform entry point: one name, no configuration.
//!
//! ```no_run
//! # async fn run() -> mycelium::Result<()> {
//! let app = mycelium::App::open("notes").await?;
//! let notes = app.map::<String, String>("notes");
//! let log = app.stream::<String>("log");
//! # Ok(()) }
//! ```

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::tailnet::Tailnet;
use crate::{Mycelium, Result, Running};

/// An app open on the Mycelium mesh.
///
/// `App::open` is the whole setup: the app name selects its tailnet cluster,
/// its shared secret and its port; the Mycelium layer discovers the machine
/// through Tailscale, joins an existing app node or serves one, and retries
/// nothing that the app has to manage. Keep the `App` alive while it should
/// serve; cloning it is cheap and shares the same node.
#[derive(Clone)]
pub struct App {
    name: String,
    dir: PathBuf,
    db: Mycelium,
    /// Keeps the served node alive while this app is open.
    _node: Option<Arc<Running>>,
}

impl App {
    /// Open the app with zero configuration. Its data lives under the
    /// platform data directory, keyed by the app name.
    pub async fn open(name: &str) -> Result<Self> {
        let dir = crate::default_data_dir().join("apps").join(name);
        Self::open_in(name, dir).await
    }

    /// Open the app with its data in `dir`. Same as [`App::open`], for apps
    /// that keep their own data directory.
    pub async fn open_in(name: &str, dir: impl Into<PathBuf>) -> Result<Self> {
        let dir = dir.into();
        let tailnet = Tailnet::discover(app_port(name))?;
        let (node, db) = tailnet.open(name, &dir).await?;
        Ok(Self {
            name: name.to_string(),
            dir,
            db,
            _node: node.map(Arc::new),
        })
    }

    /// The app name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Where this app keeps its state.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The underlying Mycelium handle, for passing to helpers.
    pub fn mycelium(&self) -> &Mycelium {
        &self.db
    }
}

impl Deref for App {
    type Target = Mycelium;

    fn deref(&self) -> &Mycelium {
        &self.db
    }
}

/// A stable port per app name, so every machine on the tailnet agrees
/// without configuring one.
pub fn app_port(name: &str) -> u16 {
    let hash = name.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ b as u64).wrapping_mul(0x100_0000_01b3)
    });
    20000 + (hash % 20000) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn app_names_map_to_stable_distinct_ports() {
        assert_eq!(app_port("notes"), app_port("notes"));
        assert_ne!(app_port("notes"), app_port("shroom"));
        assert!((20000..40000).contains(&app_port("shroom")));
    }
}
