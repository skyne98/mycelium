//! Zero-configuration tailnet membership.
//!
//! Every machine on a tailnet shares its tailnet identity in
//! `tailscale status --json`. `Tailnet::discover(port)` reads it, derives the
//! same cluster secret on every machine (namespaced by app), and
//! `Tailnet::open(app, dir)` joins an existing node or serves one. No env,
//! file or manual serve/join setup is required: being logged into Tailscale
//! is enough.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use ring::digest::{Context, SHA256};

use crate::{Client, Mycelium, Node, Peer, Result, Running};

/// This machine and the other online machines on its tailnet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tailnet {
    /// This machine address on the chosen port.
    pub me: SocketAddr,
    /// Other online machines on the tailnet, on the chosen port.
    pub peers: Vec<SocketAddr>,
    /// The tailnet identity shared by all its machines.
    pub id: String,
}

impl Tailnet {
    /// Discover this machine and the other online machines on its tailnet.
    pub(crate) fn discover(port: u16) -> Result<Self> {
        let v = tailscale_status()?;
        Self::from_status(&v, port)
    }

    /// Parse a `tailscale status --json` document.
    #[cfg(test)]
    pub fn from_status_json(text: &str, port: u16) -> Result<Self> {
        let v: serde_json::Value = serde_json::from_str(text)?;
        Self::from_status(&v, port)
    }

    fn from_status(v: &serde_json::Value, port: u16) -> Result<Self> {
        if let Some(state) = v["BackendState"].as_str() {
            if state != "Running" {
                return Err(format!("tailscale is {state}").into());
            }
        }
        let me = tailnet_addr(
            v.get("Self")
                .ok_or("tailscale reports no address for this machine")?,
            port,
        )
        .ok_or("tailscale reports no address for this machine")?;
        // Prefer MagicDNSSuffix over StableID so embedded tsnet clients
        // (e.g. Android/iOS where TailscaleStatus exposes MagicDNSSuffix
        // without the tailscale CLI) derive the exact same cluster secret
        // automatically with zero manual configuration.
        let id = v["CurrentTailnet"]["MagicDNSSuffix"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| v["MagicDNSSuffix"].as_str().filter(|s| !s.is_empty()))
            .or_else(|| {
                v["CurrentTailnet"]["StableID"]
                    .as_str()
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("tailnet")
            .trim()
            .trim_end_matches('.')
            .to_ascii_lowercase();
        let mut peers: Vec<SocketAddr> = v
            .get("Peer")
            .and_then(|p| p.as_object())
            .into_iter()
            .flat_map(|m| m.values())
            .filter(|p| p["Online"].as_bool() != Some(false))
            .filter_map(|p| tailnet_addr(p, port))
            .filter(|addr| *addr != me)
            .collect();
        peers.sort();
        peers.dedup();
        Ok(Self { me, peers, id })
    }

    /// A Mycelium cluster secret (32 hex bytes) shared by every machine on
    /// the same tailnet, namespaced to one app.
    pub fn secret(&self, app: &str) -> String {
        tailnet_secret(app, &self.id)
    }

    /// Join an existing node on this tailnet, or become the node if there is
    /// none. The returned handle is either a client or the running node;
    /// keep `Running` alive for as long as the node should serve.
    pub(crate) async fn open(
        &self,
        app: &str,
        dir: impl Into<PathBuf>,
    ) -> Result<(Option<Running>, Mycelium)> {
        let secret = self.secret(app);
        if let Some(db) = find_node(&self.peers, &secret).await {
            return Ok((None, db));
        }
        if let Some(db) = find_node(&[self.me], &secret).await {
            return Ok((None, db));
        }
        match Node::bind(self.me)
            .with_secret(secret.as_str())
            .with_data_dir(dir)
            .start()
            .await
        {
            Ok(running) => {
                // Two machines that come up together must not both serve a
                // separate store: the lowest address keeps serving and the
                // other becomes its client. Wait a moment to see it.
                let lower: Vec<SocketAddr> = self
                    .peers
                    .iter()
                    .copied()
                    .filter(|peer| *peer < self.me)
                    .collect();
                let mut winner = None;
                for _ in 0..4 {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    if let Some(db) = find_node(&lower, &secret).await {
                        winner = Some(db);
                        break;
                    }
                }
                if let Some(db) = winner {
                    drop(running);
                    Ok((None, db))
                } else {
                    let db = running.handle();
                    Ok((Some(running), db))
                }
            }
            // Another app on this machine took the port: the caller retries.
            Err(err) => Err(err),
        }
    }
}

async fn find_node(peers: &[SocketAddr], secret: &str) -> Option<Mycelium> {
    for addr in peers {
        let peer = Peer::new(*addr);
        let attempt = Client::any([peer]).with_secret(secret).connect();
        if let Ok(Ok(db)) = tokio::time::timeout(Duration::from_millis(250), attempt).await {
            return Some(db);
        }
    }
    None
}

/// Prefer IPv4, but use IPv6 when that is all this machine has.
fn tailnet_addr(node: &serde_json::Value, port: u16) -> Option<SocketAddr> {
    let ips = node["TailscaleIPs"].as_array()?;
    let parsed: Vec<IpAddr> = ips
        .iter()
        .filter_map(|v| v.as_str()?.parse().ok())
        .collect();
    let ip = parsed
        .iter()
        .copied()
        .find(IpAddr::is_ipv4)
        .or_else(|| parsed.first().copied())?;
    Some(SocketAddr::new(ip, port))
}

fn tailscale_status() -> Result<serde_json::Value> {
    let out = std::process::Command::new("tailscale")
        .args(["status", "--json"])
        .output()
        .map_err(|e| format!("cannot run tailscale: {e}"))?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).into_owned().into());
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn tailnet_peer(p: &serde_json::Value, port: u16) -> Option<Peer> {
    let ip = p["TailscaleIPs"][0].as_str()?.parse().ok()?;
    let name = p["DNSName"].as_str()?.trim_end_matches('.');
    Some(Peer::verified(SocketAddr::new(ip, port), name))
}

/// Derive the deterministic cluster secret shared by every node of `app` on
/// the tailnet identified by `tailnet_id` (typically `MagicDNSSuffix`, e.g.
/// `my-tailnet.ts.net`).
pub fn tailnet_secret(app: &str, tailnet_id: &str) -> String {
    let norm = tailnet_id.trim().trim_end_matches('.').to_ascii_lowercase();
    let mut ctx = Context::new(&SHA256);
    ctx.update(b"mycelium-tailnet-v1\0");
    ctx.update(app.as_bytes());
    ctx.update(b"\0");
    ctx.update(norm.as_bytes());
    let digest = ctx.finish();
    let mut out = String::from("mycelium-");
    for byte in digest.as_ref() {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// This machine on the tailnet: its address on `port`, and the name its
/// `tailscale cert` certificate carries.
pub fn tailnet_self(port: u16) -> Result<Peer> {
    tailnet_peer(&tailscale_status()?["Self"], port)
        .ok_or_else(|| "tailscale reports no address for this machine".into())
}

/// Every online machine on this tailnet, as a verified peer on `port`. Feed
/// it to `Node::cluster`, `Node::join` or `Client::any`. Requires the
/// `tailscale` CLI.
pub fn tailnet_peers(port: u16) -> Result<Vec<Peer>> {
    let v = tailscale_status()?;
    let peer = |p: &serde_json::Value| tailnet_peer(p, port);
    let mut peers: Vec<Peer> = v["Peer"]
        .as_object()
        .into_iter()
        .flat_map(|m| m.values())
        .filter(|p| p["Online"].as_bool() == Some(true))
        .filter_map(peer)
        .collect();
    peers.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(peers)
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUS: &str = r#"{
      "BackendState": "Running",
      "MagicDNSSuffix": "fox.ts.net",
      "CurrentTailnet": {"StableID": "T123abc"},
      "Self": {"DNSName": "workstation.fox.ts.net.", "TailscaleIPs": ["100.64.0.2", "fd7a::2"]},
      "Peer": {
        "a": {"Online": true, "DNSName": "laptop.fox.ts.net.", "TailscaleIPs": ["100.64.0.1", "fd7a::1"]},
        "b": {"Online": true, "DNSName": "phone.fox.ts.net.", "TailscaleIPs": ["100.64.0.3"]},
        "c": {"Online": false, "DNSName": "offline.fox.ts.net.", "TailscaleIPs": ["100.64.0.4"]},
        "d": {"Online": true, "DNSName": "self.fox.ts.net.", "TailscaleIPs": ["100.64.0.2"]}
      }
    }"#;

    #[test]
    fn discovers_online_tailnet_peers_and_a_stable_secret() {
        let t = Tailnet::from_status_json(STATUS, 7777).unwrap();
        assert_eq!(t.me, "100.64.0.2:7777".parse().unwrap());
        assert_eq!(
            t.peers,
            vec![
                "100.64.0.1:7777".parse::<SocketAddr>().unwrap(),
                "100.64.0.3:7777".parse().unwrap()
            ]
        );
        assert_eq!(t.id, "fox.ts.net");
        assert_eq!(t.secret("shroom"), tailnet_secret("shroom", "fox.ts.net."));
        assert!(t.secret("shroom").starts_with("mycelium-"));
        assert_eq!(t.secret("shroom").len(), 9 + 64);
        assert_eq!(t.secret("shroom"), t.secret("shroom"));
        assert_ne!(t.secret("shroom"), t.secret("other"));
        assert_ne!(
            t.secret("shroom"),
            Tailnet::from_status_json(&STATUS.replace("fox.ts.net", "other.ts.net"), 7777,)
                .unwrap()
                .secret("shroom")
        );
    }

    #[test]
    fn discovery_requires_a_running_tailnet() {
        assert!(Tailnet::from_status_json(r#"{"BackendState": "Stopped"}"#, 7777).is_err());
        assert!(Tailnet::from_status_json("not json", 7777).is_err());
    }
}
