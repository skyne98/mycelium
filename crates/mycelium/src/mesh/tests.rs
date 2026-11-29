use super::*;
use crate::{Client, Node, Peer};

fn free_addr() -> SocketAddr {
    let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    s.local_addr().unwrap()
}

fn fresh_dir(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("mycelium-mesh-{}-{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..200 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("not within 5 s: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_to_client_direct_and_relayed_via_member() {
    let dir = fresh_dir("c2c");
    let node = Node::bind(free_addr())
        .with_data_dir(&dir)
        .start()
        .await
        .unwrap();
    let n_id = DeviceId::from_addr(node.addr);

    let a = Client::to(node.addr).connect().await.unwrap();
    let b = Client::to(node.addr).connect().await.unwrap();
    let a_addr = a.addr().unwrap();
    let b_addr = b.addr().unwrap();
    let b_id = b.device_id();

    a.add_peer(Peer::local(b_addr));

    // Direct route first.
    let got = a.mesh_ping(&b_id, b"hello direct").await.unwrap();
    assert_eq!(got, b"hello direct");
    assert_eq!(a.route(&b_id), Some(Route::Direct));

    // Cut the direct link between the two clients: traffic relays through the member.
    crate::faults::block(a_addr, b_addr);
    let got = a.mesh_ping(&b_id, b"hello relayed").await.unwrap();
    assert_eq!(got, b"hello relayed");
    assert_eq!(a.route(&b_id), Some(Route::Via(n_id.clone())));

    // Heal the direct link; after the probe interval it switches back to direct.
    crate::faults::unblock(a_addr, b_addr);
    tokio::time::sleep(PROBE_EVERY + Duration::from_millis(100)).await;
    let got = a.mesh_ping(&b_id, b"back direct").await.unwrap();
    assert_eq!(got, b"back direct");
    assert_eq!(a.route(&b_id), Some(Route::Direct));

    node.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_to_client_with_cluster_secret() {
    let dir = fresh_dir("c2c-secret");
    let secret = crate::new_secret();
    let node = Node::bind(free_addr())
        .with_secret(&secret)
        .with_data_dir(&dir)
        .start()
        .await
        .unwrap();
    let n_id = DeviceId::from_addr(node.addr);

    let a = Client::to(node.addr)
        .with_secret(&secret)
        .connect()
        .await
        .unwrap();
    let b = Client::to(node.addr)
        .with_secret(&secret)
        .connect()
        .await
        .unwrap();
    let a_addr = a.addr().unwrap();
    let b_addr = b.addr().unwrap();
    let b_id = b.device_id();

    a.add_peer(Peer::new(b_addr));

    let got = a.mesh_ping(&b_id, b"secret direct").await.unwrap();
    assert_eq!(got, b"secret direct");
    assert_eq!(a.route(&b_id), Some(Route::Direct));

    crate::faults::block(a_addr, b_addr);
    let got = a.mesh_ping(&b_id, b"secret relayed").await.unwrap();
    assert_eq!(got, b"secret relayed");
    assert_eq!(a.route(&b_id), Some(Route::Via(n_id)));

    crate::faults::unblock(a_addr, b_addr);
    node.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_connections_close_unless_subscribed() {
    let dir = fresh_dir("idle");
    let node = Node::bind(free_addr())
        .with_data_dir(&dir)
        .start()
        .await
        .unwrap();
    let n_id = DeviceId::from_addr(node.addr);

    let client = Client::to(node.addr)
        .with_idle_timeout(Duration::from_millis(250))
        .connect()
        .await
        .unwrap();
    assert!(client.is_connected(&n_id));

    // A live subscription must keep the connection open past the idle timeout.
    let s = client.stream::<u64>("idle-test");
    let rx = s.watch(0).await.unwrap();
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(
        client.is_connected(&n_id),
        "active subscription must prevent idle close"
    );

    // Once the subscription ends, the idle reaper closes the connection.
    drop(rx);
    eventually("idle connection closes", || !client.is_connected(&n_id)).await;

    // Next request transparently reconnects on demand.
    assert_eq!(s.len().await.unwrap(), 0);
    assert!(client.is_connected(&n_id));

    node.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn protocol_version_mismatch_is_refused_cleanly() {
    // 1. A mycelium/2 client dialing a mycelium/1 server gets a clear version error.
    let key = transport::reset_key(None).unwrap();
    let old_ep = transport::server_endpoint_local_alpn(free_addr(), &key, "mycelium/1").unwrap();
    let old_addr = old_ep.local_addr().unwrap();
    tokio::spawn(async move {
        while let Some(inc) = old_ep.accept().await {
            let _ = inc.await;
        }
    });
    let err = Client::to(old_addr)
        .connect()
        .await
        .err()
        .expect("mismatched protocol must fail");
    let msg = err.to_string();
    assert!(
        msg.contains("this node speaks mycelium/2"),
        "expected protocol version error, got: {msg}"
    );

    // 2. A mycelium/99 client dialing a mycelium/2 node is refused at handshake.
    let dir = fresh_dir("alpn");
    let node = Node::bind(free_addr())
        .with_data_dir(&dir)
        .start()
        .await
        .unwrap();
    let ep = transport::client_endpoint(node.addr).unwrap();
    let bad_cfg = transport::client_config_alpn(false, None, "mycelium/99").unwrap();
    let res = ep
        .connect_with(bad_cfg, node.addr, "localhost")
        .unwrap()
        .await
        .map_err(transport::connect_err);
    let err = res.expect_err("wrong ALPN must be refused").to_string();
    assert!(
        err.contains("this node speaks mycelium/2"),
        "expected protocol version error, got: {err}"
    );
    node.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
