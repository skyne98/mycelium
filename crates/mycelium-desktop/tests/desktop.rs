use mycelium::{colour_for, Client, DeviceKey, DeviceKind, Mycelium, Node, User, UserId};
use mycelium_desktop::{
    app_key, get_app, input_channel, overview_snapshot, CompositorCommand, ControlEvent,
    DesktopBridge, DesktopEvent, DesktopHost, HostConfig, InputEvent, RemoteWindowHandle,
    StreamProfile, WindowInfo,
};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn start_cluster() -> (mycelium::Running, SocketAddr, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let running = Node::bind("127.0.0.1:0".parse().unwrap())
        .with_data_dir(dir.path())
        .start()
        .await
        .unwrap();
    let addr = running.addr;
    (running, addr, dir)
}

async fn connect_device(
    addr: SocketAddr,
    dir: &std::path::Path,
    user: &str,
    device_name: &str,
) -> Mycelium {
    let key = DeviceKey::load_or_create(dir).unwrap();
    let db = Client::to(addr)
        .with_device_key(key)
        .connect()
        .await
        .unwrap();
    let u = User {
        id: UserId::from(user),
        name: user.to_string(),
        colour: colour_for(user),
    };
    db.register_identity(u, device_name, DeviceKind::Desktop)
        .await
        .unwrap();
    db
}

fn wait_bridge_event<F, T>(bridge: &DesktopBridge, timeout: Duration, mut pred: F) -> T
where
    F: FnMut(DesktopEvent) -> Option<T>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(Instant::now());
        if let Some(ev) = bridge.recv_timeout(rem.min(Duration::from_millis(100))) {
            if let Some(found) = pred(ev) {
                return found;
            }
        }
    }
    panic!("timed out waiting for expected DesktopEvent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_headless_compositors_overview_remote_window_and_controller_only_input() {
    let (node, addr, _ndir) = start_cluster().await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_eve = tempfile::tempdir().unwrap();

    let wake_a = Arc::new(AtomicUsize::new(0));
    let wake_a_c = wake_a.clone();
    let wake_b = Arc::new(AtomicUsize::new(0));
    let wake_b_c = wake_b.clone();

    let path_a = dir_a.path().to_path_buf();
    let bridge_a = DesktopBridge::spawn_connector(
        move || {
            Box::pin(async move {
                Ok(connect_device(addr, &path_a, "alice", "alice-workstation").await)
            })
        },
        HostConfig::default(),
        Some(Arc::new(move || {
            wake_a_c.fetch_add(1, Ordering::Relaxed);
        })),
    );

    let path_b = dir_b.path().to_path_buf();
    let bridge_b = DesktopBridge::spawn_connector(
        move || {
            Box::pin(async move { Ok(connect_device(addr, &path_b, "bob", "bob-laptop").await) })
        },
        HostConfig::default(),
        Some(Arc::new(move || {
            wake_b_c.fetch_add(1, Ordering::Relaxed);
        })),
    );

    let dev_a = wait_bridge_event(&bridge_a, Duration::from_secs(5), |ev| match ev {
        DesktopEvent::Ready { device_id } => Some(device_id),
        _ => None,
    });
    let dev_b = wait_bridge_event(&bridge_b, Duration::from_secs(5), |ev| match ev {
        DesktopEvent::Ready { device_id } => Some(device_id),
        _ => None,
    });

    // Compositor A publishes two windows.
    bridge_a.send(CompositorCommand::PublishWindow(WindowInfo {
        window_id: "w1".to_string(),
        app_id: "Alacritty".to_string(),
        title: "shell".to_string(),
        size: (1280, 720),
        scale: 1.0,
        profile: StreamProfile::App,
    }));
    bridge_a.send(CompositorCommand::PublishWindow(WindowInfo {
        window_id: "w2".to_string(),
        app_id: "firefox".to_string(),
        title: "Docs".to_string(),
        size: (1600, 900),
        scale: 2.0,
        profile: StreamProfile::App,
    }));

    // Compositor B receives overview grouped by machine with host name & owner colour.
    let groups = wait_bridge_event(&bridge_b, Duration::from_secs(5), |ev| match ev {
        DesktopEvent::OverviewUpdated(g)
            if g.iter().any(|m| m.host == dev_a && m.apps.len() == 2) =>
        {
            Some(g)
        }
        _ => None,
    });
    let grp_a = groups.iter().find(|m| m.host == dev_a).unwrap();
    assert_eq!(grp_a.host_name, "alice-workstation");
    assert_eq!(grp_a.owner_name, "alice");
    assert_eq!(grp_a.owner_colour, colour_for("alice"));

    let target_key = app_key(&dev_a, "w1");

    // Compositor B opens w1 as a remote placeholder window.
    bridge_b.send(CompositorCommand::OpenRemoteWindow {
        app_key: target_key.clone(),
    });
    let opened = wait_bridge_event(&bridge_b, Duration::from_secs(5), |ev| match ev {
        DesktopEvent::RemoteWindowOpened(rec) if rec.key == target_key => Some(rec),
        _ => None,
    });
    assert_eq!(opened.app_id, "Alacritty");

    // Compositor B requests control -> granted immediately since window is idle.
    bridge_b.send(CompositorCommand::RequestControl {
        app_key: target_key.clone(),
        timeout: Duration::from_secs(5),
    });
    let reply = wait_bridge_event(&bridge_b, Duration::from_secs(5), |ev| match ev {
        DesktopEvent::ControlReply { app_key: k, reply } if k == target_key => Some(reply),
        _ => None,
    });
    assert!(reply.granted);
    assert_eq!(reply.controller.as_ref(), Some(&dev_b));

    // Unauthorized device `eve` tries injecting input directly onto `input/<app>` -> MUST be ignored.
    let eve_db = connect_device(addr, dir_eve.path(), "eve", "eve-box").await;
    let fake_key = serde_json::to_string(&InputEvent::Key {
        keycode: 999,
        pressed: true,
        time_ms: 1,
    })
    .unwrap();
    eve_db
        .channel::<String>(&input_channel(&target_key))
        .type_tag("mycelium_desktop::input")
        .publish(&fake_key)
        .await
        .unwrap();

    // Give subscriptions a brief moment, then authorized controller B sends a real key event.
    tokio::time::sleep(Duration::from_millis(120)).await;
    bridge_b.send(CompositorCommand::SendInput {
        app_key: target_key.clone(),
        event: InputEvent::Key {
            keycode: 42,
            pressed: true,
            time_ms: 100,
        },
    });

    let (from, ev) = wait_bridge_event(&bridge_a, Duration::from_secs(5), |ev| match ev {
        DesktopEvent::InputReceived {
            window_id,
            from,
            event,
        } if window_id == "w1" => Some((from, event)),
        _ => None,
    });
    assert_eq!(from, dev_b, "host must only accept input from controller B");
    assert_eq!(
        ev,
        InputEvent::Key {
            keycode: 42,
            pressed: true,
            time_ms: 100
        }
    );

    // Wake callbacks fired on both compositor threads.
    assert!(wake_a.load(Ordering::Relaxed) > 0);
    assert!(wake_b.load(Ordering::Relaxed) > 0);

    // Verify viewer list recorded B on desktop/apps.
    let rec = get_app(&eve_db, &target_key).await.unwrap().unwrap();
    assert!(rec.viewers.contains(&dev_b));
    assert_eq!(rec.controller, Some(dev_b));

    bridge_b.shutdown();
    bridge_a.shutdown();
    drop(eve_db);
    node.stop().await;
}

#[tokio::test]
async fn control_handover_owner_always_wins_and_non_owner_requires_approval() {
    let (node, addr, _ndir) = start_cluster().await;
    let d_host = tempfile::tempdir().unwrap();
    let d_alice2 = tempfile::tempdir().unwrap();
    let d_bob = tempfile::tempdir().unwrap();
    let d_carol = tempfile::tempdir().unwrap();

    let host_db = connect_device(addr, d_host.path(), "alice", "alice-desktop").await;
    let alice_phone = connect_device(addr, d_alice2.path(), "alice", "alice-phone").await;
    let bob_db = connect_device(addr, d_bob.path(), "bob", "bob-laptop").await;
    let carol_db = connect_device(addr, d_carol.path(), "carol", "carol-tablet").await;

    let host = DesktopHost::start(host_db.clone(), HostConfig::default())
        .await
        .unwrap();
    let mut host_events = host.subscribe_events();

    let app = host
        .publish_window(WindowInfo {
            window_id: "editor".to_string(),
            app_id: "zed".to_string(),
            title: "main.rs".to_string(),
            size: (1400, 900),
            scale: 1.0,
            profile: StreamProfile::App,
        })
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(120)).await;

    // 1. Bob (non-owner) opens and requests control while idle -> granted.
    let bob_win = RemoteWindowHandle::open(bob_db.clone(), app.clone())
        .await
        .unwrap();
    let r_bob = bob_win
        .request_control(Duration::from_secs(5))
        .await
        .unwrap();
    assert!(r_bob.granted);
    assert_eq!(r_bob.controller, Some(bob_db.device_id()));

    // 2. Alice on her phone (app owner!) requests control -> owner ALWAYS wins, preempting Bob!
    let alice_win = RemoteWindowHandle::open(alice_phone.clone(), app.clone())
        .await
        .unwrap();
    let r_alice = alice_win
        .request_control(Duration::from_secs(5))
        .await
        .unwrap();
    assert!(r_alice.granted);
    assert_eq!(r_alice.controller, Some(alice_phone.device_id()));

    // 3. Carol (non-owner) requests control while Alice holds it -> requires host approval.
    let carol_win = RemoteWindowHandle::open(carol_db.clone(), app.clone())
        .await
        .unwrap();

    // First attempt: host DENIES.
    let carol_req_1 = tokio::spawn({
        let db = carol_db.clone();
        let app = app.clone();
        async move { mycelium_desktop::request_control(&db, &app, Duration::from_secs(5)).await }
    });
    let req_id_1 = loop {
        match tokio::time::timeout(Duration::from_secs(5), host_events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ControlEvent::ApprovalNeeded {
                request_id,
                requester_device,
                ..
            } if requester_device == carol_db.device_id() => break request_id,
            _ => {}
        }
    };
    assert!(host.decide_control(&req_id_1, false));
    let r_carol_1 = carol_req_1.await.unwrap().unwrap();
    assert!(!r_carol_1.granted);
    assert_eq!(r_carol_1.controller, Some(alice_phone.device_id()));

    // Second attempt: host APPROVES.
    let carol_req_2 = tokio::spawn({
        let db = carol_db.clone();
        let app = app.clone();
        async move { mycelium_desktop::request_control(&db, &app, Duration::from_secs(5)).await }
    });
    let req_id_2 = loop {
        match tokio::time::timeout(Duration::from_secs(5), host_events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ControlEvent::ApprovalNeeded {
                request_id,
                requester_device,
                ..
            } if requester_device == carol_db.device_id() => break request_id,
            _ => {}
        }
    };
    assert!(host.decide_control(&req_id_2, true));
    let r_carol_2 = carol_req_2.await.unwrap().unwrap();
    assert!(r_carol_2.granted);
    assert_eq!(r_carol_2.controller, Some(carol_db.device_id()));

    carol_win.close().await.unwrap();
    alice_win.close().await.unwrap();
    bob_win.close().await.unwrap();
    host.shutdown().await.unwrap();
    drop(carol_db);
    drop(bob_db);
    drop(alice_phone);
    drop(host_db);
    node.stop().await;
}

#[tokio::test]
async fn controller_disconnect_auto_reclaims_control() {
    let (node, addr, _ndir) = start_cluster().await;
    let d_host = tempfile::tempdir().unwrap();
    let d_bob = tempfile::tempdir().unwrap();

    let host_db = connect_device(addr, d_host.path(), "alice", "alice-host").await;
    let bob_db = connect_device(addr, d_bob.path(), "bob", "bob-client").await;
    let bob_id = bob_db.device_id();

    let host = DesktopHost::start(
        host_db.clone(),
        HostConfig {
            controller_lease_ttl: Duration::from_millis(300),
            approval_timeout: Duration::from_secs(5),
        },
    )
    .await
    .unwrap();
    let mut events = host.subscribe_events();

    let app = host
        .publish_window(WindowInfo {
            window_id: "game".to_string(),
            app_id: "factorio".to_string(),
            title: "Factory".to_string(),
            size: (1920, 1080),
            scale: 1.0,
            profile: StreamProfile::Game,
        })
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(120)).await;

    let bob_win = RemoteWindowHandle::open_with_lease_interval(
        bob_db.clone(),
        app.clone(),
        Duration::from_millis(80),
    )
    .await
    .unwrap();
    let reply = bob_win
        .request_control(Duration::from_secs(5))
        .await
        .unwrap();
    assert!(reply.granted);
    assert_eq!(
        host.get_window("game").unwrap().controller.as_ref(),
        Some(&bob_id)
    );

    // While heartbeating past TTL, control stays with Bob.
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert_eq!(
        host.get_window("game").unwrap().controller.as_ref(),
        Some(&bob_id)
    );

    // Simulate Bob crashing/disconnecting without releasing control.
    drop(bob_win);
    drop(bob_db);

    // Host automatically takes control back.
    let reclaimed = loop {
        if let ControlEvent::Reclaimed {
            app_key,
            previous_controller,
            ..
        } = tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .expect("host must reclaim control after disconnect")
            .unwrap()
        {
            break (app_key, previous_controller);
        }
    };
    assert_eq!(reclaimed.0, app.key);
    assert_eq!(reclaimed.1, bob_id);
    assert_eq!(host.get_window("game").unwrap().controller, None);
    assert_eq!(
        get_app(&host_db, &app.key)
            .await
            .unwrap()
            .unwrap()
            .controller,
        None
    );

    host.shutdown().await.unwrap();
    drop(host_db);
    node.stop().await;
}

#[tokio::test]
async fn host_restart_cleans_stale_windows_without_touching_other_hosts() {
    let (node, addr, _ndir) = start_cluster().await;
    let d_host_a = tempfile::tempdir().unwrap();
    let d_host_b = tempfile::tempdir().unwrap();

    // Host B stays alive the entire time with its own window.
    let db_b = connect_device(addr, d_host_b.path(), "bob", "bob-box").await;
    let host_b = DesktopHost::start(db_b.clone(), HostConfig::default())
        .await
        .unwrap();
    let win_b = host_b
        .publish_window(WindowInfo {
            window_id: "b1".to_string(),
            app_id: "kitty".to_string(),
            title: "Bob shell".to_string(),
            size: (800, 600),
            scale: 1.0,
            profile: StreamProfile::App,
        })
        .await
        .unwrap();

    // Host A publishes two windows, then "crashes" (dropped without calling shutdown()).
    let host_a_id = {
        let db_a1 = connect_device(addr, d_host_a.path(), "alice", "alice-box").await;
        let id = db_a1.device_id();
        let host_a1 = DesktopHost::start(db_a1.clone(), HostConfig::default())
            .await
            .unwrap();
        host_a1
            .publish_window(WindowInfo {
                window_id: "stale-1".to_string(),
                app_id: "code".to_string(),
                title: "old 1".to_string(),
                size: (1000, 700),
                scale: 1.0,
                profile: StreamProfile::App,
            })
            .await
            .unwrap();
        host_a1
            .publish_window(WindowInfo {
                window_id: "stale-2".to_string(),
                app_id: "firefox".to_string(),
                title: "old 2".to_string(),
                size: (1000, 700),
                scale: 1.0,
                profile: StreamProfile::App,
            })
            .await
            .unwrap();
        // Drop without shutdown() so stale-1 and stale-2 remain in desktop/apps!
        drop(host_a1);
        drop(db_a1);
        id
    };

    // Confirm stale entries exist in desktop/apps right after crash.
    assert!(get_app(&db_b, &app_key(&host_a_id, "stale-1"))
        .await
        .unwrap()
        .is_some());
    assert!(get_app(&db_b, &app_key(&host_a_id, "stale-2"))
        .await
        .unwrap()
        .is_some());

    // Host A restarts with the SAME persistent DeviceKey and publishes only fresh-3.
    let db_a2 = connect_device(addr, d_host_a.path(), "alice", "alice-box").await;
    assert_eq!(db_a2.device_id(), host_a_id);
    let host_a2 = DesktopHost::start(db_a2.clone(), HostConfig::default())
        .await
        .unwrap();
    host_a2
        .publish_window(WindowInfo {
            window_id: "fresh-3".to_string(),
            app_id: "alacritty".to_string(),
            title: "fresh".to_string(),
            size: (1200, 800),
            scale: 1.0,
            profile: StreamProfile::App,
        })
        .await
        .unwrap();

    // Stale keys from Host A are gone; fresh-3 is present; Host B's win_b is untouched!
    let mut converged = false;
    for _ in 0..40 {
        let groups = overview_snapshot(&db_b).await.unwrap();
        let a_apps: Vec<String> = groups
            .iter()
            .find(|g| g.host == host_a_id)
            .map(|g| g.apps.iter().map(|a| a.window_id.clone()).collect())
            .unwrap_or_default();
        let b_has_win = groups
            .iter()
            .find(|g| g.host == db_b.device_id())
            .is_some_and(|g| g.apps.iter().any(|a| a.key == win_b.key));
        if a_apps == vec!["fresh-3".to_string()] && b_has_win {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        converged,
        "Host A restart did not clean stale windows while preserving Host B"
    );

    host_a2.shutdown().await.unwrap();
    host_b.shutdown().await.unwrap();
    drop(db_a2);
    drop(db_b);
    node.stop().await;
}
