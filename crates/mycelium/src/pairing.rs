//! Short-lived 6-digit code pairing for transferring a cluster key to a new
//! device (e.g. `myc accept` on a PC, code entered on a phone).
//!
//! Uses a one-time `ClusterCa` derived from `(app, 6-digit code)` over QUIC
//! mutual TLS: any device without the code fails at the TLS handshake, the
//! listener expires automatically after a short window or one successful
//! transfer, and brute-force attempts are capped.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use ring::digest::{Context, SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};

use crate::transport::{self, ClusterCa};
use crate::{Peer, Result, app_port};

/// Default pairing window duration for `accept_pairing`.
pub const PAIRING_TTL: Duration = Duration::from_secs(120);
/// Maximum failed handshakes/connections before closing the pairing window.
const MAX_ATTEMPTS: usize = 8;

/// Well-known pairing port for `app` (adjacent to `app_port(app)`).
pub fn pairing_port(app: &str) -> u16 {
    app_port(app).saturating_add(1)
}

/// Generate a cryptographically random 6-digit numeric pairing code.
pub fn generate_pairing_code() -> String {
    let mut buf = [0u8; 4];
    let _ = SystemRandom::new().fill(&mut buf);
    let n = u32::from_be_bytes(buf) % 1_000_000;
    format!("{n:06}")
}

/// Normalize a user-entered pairing code (strip spaces and dashes).
pub fn normalize_code(code: &str) -> String {
    code.chars().filter(|c| c.is_ascii_digit()).collect()
}

/// Derive a one-time cluster secret from `(app, code)` for mutual-TLS pairing.
fn pairing_secret(app: &str, code: &str) -> String {
    let norm = normalize_code(code);
    let mut ctx = Context::new(&SHA256);
    ctx.update(b"mycelium-pair-v1\0");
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

/// Credentials transferred from an existing mesh machine to a joining device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingGrant {
    pub app: String,
    pub secret: String,
    pub tailnet_id: String,
    pub peers: Vec<String>,
    pub host: String,
}

/// Open a one-time pairing listener on `bind` for `grant` gated by `code`.
/// Returns the joining device's self-reported label once the grant is
/// acknowledged, or an error on timeout / too many bad attempts.
pub async fn accept_pairing(
    bind: SocketAddr,
    code: &str,
    grant: PairingGrant,
    ttl: Duration,
) -> Result<String> {
    let norm = normalize_code(code);
    if norm.len() != 6 {
        return Err("pairing code must be 6 digits".into());
    }
    let ca = ClusterCa::from_secret(&pairing_secret(&grant.app, &norm))?;
    let id = ca.issue_with_sans(&transport::node_name(bind.ip()), &[])?;
    let reset_key = transport::reset_key(None)?;
    let endpoint = transport::server_endpoint_cluster(bind, &id, &ca, &reset_key)?;
    let payload = serde_json::to_vec(&grant)?;
    let deadline = Instant::now() + ttl;
    let mut attempts = 0usize;

    let result = loop {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break Err("pairing window expired".into());
        };
        let incoming = match tokio::time::timeout(remaining, endpoint.accept()).await {
            Ok(Some(inc)) => inc,
            Ok(None) => break Err("pairing listener closed".into()),
            Err(_) => break Err("pairing window expired".into()),
        };
        attempts += 1;
        if attempts > MAX_ATTEMPTS {
            break Err("too many pairing attempts".into());
        }
        let Ok(conn) = tokio::time::timeout(Duration::from_secs(5), incoming).await else {
            continue;
        };
        let Ok(conn) = conn else {
            // Wrong code fails mutual TLS here.
            continue;
        };
        let Ok((mut send, mut recv)) =
            tokio::time::timeout(Duration::from_secs(5), conn.accept_bi()).await?
        else {
            continue;
        };
        let requester =
            match tokio::time::timeout(Duration::from_secs(5), transport::get(&mut recv)).await {
                Ok(Ok(bytes)) => String::from_utf8_lossy(&bytes).trim().to_string(),
                _ => continue,
            };
        if transport::put(&mut send, &payload).await.is_err() {
            continue;
        }
        let _ = send.finish();
        // Wait briefly for the client to confirm receipt before closing.
        let _ = tokio::time::timeout(Duration::from_secs(3), transport::get(&mut recv)).await;
        conn.close(0u32.into(), b"paired");
        break Ok(if requester.is_empty() {
            "device".into()
        } else {
            requester
        });
    };
    endpoint.close(0u32.into(), b"done");
    result
}

/// Contact any pairing listener among `candidates` using `code`, returning the
/// transferred `PairingGrant`. Tries candidates in parallel so the right PC on
/// the tailnet answers immediately.
pub async fn request_pairing(
    app: &str,
    code: &str,
    device_label: &str,
    candidates: Vec<Peer>,
    timeout: Duration,
) -> Result<PairingGrant> {
    let norm = normalize_code(code);
    if norm.len() != 6 {
        return Err("pairing code must be 6 digits".into());
    }
    if candidates.is_empty() {
        return Err("no candidate hosts to pair with".into());
    }
    let ca = ClusterCa::from_secret(&pairing_secret(app, &norm))?;
    let id = ca.client_identity_with_sans(&[])?;
    let client_cfg = transport::client_config_cluster(&id, &ca)?;
    let first = candidates[0].addr;
    let bind = transport::client_bind_addr(first);
    let reset_key = transport::reset_key(None)?;
    let endpoint = transport::server_endpoint_cluster(bind, &id, &ca, &reset_key)?;

    let mut set = tokio::task::JoinSet::new();
    for peer in candidates {
        let ep = endpoint.clone();
        let cfg = client_cfg.clone();
        let label = device_label.to_string();
        set.spawn(async move {
            let cert_ip = peer
                .name
                .as_deref()
                .and_then(|s| s.parse::<std::net::IpAddr>().ok())
                .unwrap_or_else(|| peer.addr.ip());
            let server_name = transport::node_name(cert_ip);
            let connecting = ep
                .connect_with(cfg, peer.addr, &server_name)
                .map_err(|e| format!("connect {}: {e}", peer.addr))?;
            let conn = tokio::time::timeout(timeout, connecting)
                .await
                .map_err(|_| format!("{} timed out", peer.addr))?
                .map_err(|e| format!("{} rejected code or unreachable: {e}", peer.addr))?;
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| format!("open stream: {e}"))?;
            transport::put(&mut send, label.as_bytes())
                .await
                .map_err(|e| e.to_string())?;
            let grant_bytes = tokio::time::timeout(timeout, transport::get(&mut recv))
                .await
                .map_err(|_| "pairing grant timed out".to_string())?
                .map_err(|e| e.to_string())?;
            let grant: PairingGrant =
                serde_json::from_slice(&grant_bytes).map_err(|e| e.to_string())?;
            let _ = transport::put(&mut send, b"OK").await;
            let _ = send.finish();
            conn.close(0u32.into(), b"ok");
            Ok::<PairingGrant, String>(grant)
        });
    }

    let mut last_err = "no pairing host answered (run `myc accept` on your PC)".to_string();
    let result = loop {
        match set.join_next().await {
            Some(Ok(Ok(grant))) => {
                set.abort_all();
                break Ok(grant);
            }
            Some(Ok(Err(e))) => last_err = e,
            Some(Err(e)) => last_err = e.to_string(),
            None => break Err(last_err.into()),
        }
    };
    endpoint.close(0u32.into(), b"done");
    result
}

/// Discover this machine's local tailnet info and build a `PairingGrant` for
/// `app`, ready to pass to `accept_pairing`.
pub fn local_pairing_grant(
    app: &str,
    explicit_secret: Option<String>,
) -> Result<(SocketAddr, PairingGrant)> {
    let mesh_port = app_port(app);
    let pair_port = pairing_port(app);
    let tailnet = crate::tailnet::Tailnet::discover(mesh_port)?;
    let secret = explicit_secret.unwrap_or_else(|| tailnet.secret(app));
    let mut peers = vec![tailnet.me.to_string()];
    for p in &tailnet.peers {
        peers.push(p.to_string());
    }
    let host = crate::identity::default_device_name();
    let bind = SocketAddr::new(tailnet.me.ip(), pair_port);
    Ok((
        bind,
        PairingGrant {
            app: app.to_string(),
            secret,
            tailnet_id: tailnet.id,
            peers,
            host,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn free_addr() -> SocketAddr {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pairing_transfers_grant_on_matching_code_and_rejects_wrong_code() {
        let bind = free_addr();
        let code = "482913";
        let grant = PairingGrant {
            app: "shroom".into(),
            secret: crate::new_secret(),
            tailnet_id: "fox.ts.net".into(),
            peers: vec!["100.64.0.2:30549".into()],
            host: "workstation".into(),
        };
        let expected = grant.clone();
        let server = tokio::spawn(async move {
            accept_pairing(bind, code, grant, Duration::from_secs(10)).await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Wrong code must be rejected at mutual TLS.
        let bad = request_pairing(
            "shroom",
            "000000",
            "intruder",
            vec![Peer::new(bind)],
            Duration::from_secs(2),
        )
        .await;
        assert!(bad.is_err(), "wrong pairing code must fail");

        // Right code (even with spaces) succeeds and transfers the exact grant.
        let got = request_pairing(
            "shroom",
            "482 913",
            "vibro-phone",
            vec![Peer::new(bind)],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(got, expected);
        let who = server.await.unwrap().unwrap();
        assert_eq!(who, "vibro-phone");
    }
}
