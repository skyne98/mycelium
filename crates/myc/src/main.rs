//! The mycelium command line.
//!
//!   myc                              # one process, no sockets
//!   myc serve   [bind]               # standalone node
//!   myc cluster <addr> <peer>...     # one node of a new cluster
//!   myc add     <addr> <via>...      # join a running cluster
//!   myc tailnet <port>               # cluster with every tailnet machine
//!   myc join    <addr>[=name]...     # attach (fails over) and use
//!   myc status  <addr>[=name]        # role, term, commit, lag
//!   myc accept  [app]                # show a 6-digit code to pair a phone/device
//!   myc secret                       # a new cluster secret
//!
//! A peer is `addr` or `addr=name` (verified against a certificate name).
//! MYCELIUM_SECRET: secure nodes and clients with a shared secret; peers are
//!   addresses, on any network. No certificates.
//! MYCELIUM_CERT / MYCELIUM_KEY: serve with real certificates (tailscale cert).
//! Neither: unverified, loopback only.
//! MYCELIUM_DATA: where the log and maps live.

use mycelium::{Client, Mycelium, Node, Peer};
use serde::{Deserialize, Serialize};
use std::error::Error;

#[derive(Serialize, Deserialize, Debug)]
struct Msg {
    who: String,
    #[serde(default)]
    text: String,
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
enum Status {
    Up,
    Down,
}

fn peer(spec: &str) -> Peer {
    match spec.split_once('=') {
        Some((addr, name)) => Peer::verified(addr.parse().expect("peer address"), name),
        None => Peer::local(spec.parse().expect("peer address")),
    }
}

fn secret() -> Option<String> {
    std::env::var("MYCELIUM_SECRET").ok()
}

fn client(c: Client) -> Client {
    match secret() {
        Some(s) => c.with_secret(s),
        None => c,
    }
}

fn configured(mut node: Node) -> Node {
    if let Some(s) = secret() {
        node = node.with_secret(s);
    }
    if let (Ok(cert), Ok(key)) = (
        std::env::var("MYCELIUM_CERT"),
        std::env::var("MYCELIUM_KEY"),
    ) {
        node = node.with_tls(cert, key);
    }
    if let Ok(dir) = std::env::var("MYCELIUM_DATA") {
        node = node.with_data_dir(dir);
    }
    node
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().collect();
    let arg = |i: usize, d: &str| args.get(i).map(String::as_str).unwrap_or(d).to_string();

    match args.get(1).map(String::as_str) {
        Some("serve") => {
            configured(Node::bind(arg(2, "127.0.0.1:7777").parse()?))
                .serve()
                .await?
        }
        Some("cluster") => {
            let peers = args[3..].iter().map(|s| peer(s)).collect();
            configured(Node::cluster(arg(2, "127.0.0.1:7777").parse()?, peers))
                .serve()
                .await?
        }
        Some("add") => {
            let via = args[3..].iter().map(|s| peer(s)).collect();
            configured(Node::join(arg(2, "127.0.0.1:7777").parse()?, via))
                .serve()
                .await?
        }
        Some("tailnet") => {
            let port: u16 = arg(2, "7777").parse()?;
            let me = mycelium::tailnet_self(port)?;
            let mut peers = mycelium::tailnet_peers(port)?;
            if secret().is_some() {
                // With a secret, peers are addresses; their names come from those.
                peers = peers.into_iter().map(|p| Peer::new(p.addr)).collect();
            }
            println!("cluster: {} + {} peers", me.addr, peers.len());
            configured(Node::cluster(me.addr, peers)).serve().await?
        }
        Some("status") => {
            let spec = arg(2, "127.0.0.1:7777");
            let node = client(Client::any([peer(&spec)])).connect().await?;
            println!("{}", node.status().await?);
        }
        Some("devices") => match args.get(2).map(String::as_str) {
            Some("approve") => {
                let code = args
                    .get(3)
                    .ok_or("usage: myc devices approve <6-digit-code> [addr]")?;
                let spec = arg(4, "127.0.0.1:7777");
                let db = client(Client::any([peer(&spec)])).connect().await?;
                let dev = db.approve_device(code).await?;
                println!("approved {} ({}) for {}", dev.id, dev.name, dev.user);
            }
            _ => {
                let spec = arg(3, "127.0.0.1:7777");
                let db = client(Client::any([peer(&spec)])).connect().await?;
                for d in db.devices().await? {
                    println!(
                        "{}  user={}  name={}  kind={:?}  platform={}",
                        d.id, d.user, d.name, d.kind, d.platform
                    );
                }
            }
        },
        Some("join") => {
            let specs = if args.len() > 2 {
                args[2..].to_vec()
            } else {
                vec!["127.0.0.1:7777".into()]
            };
            run(client(Client::any(specs.iter().map(|s| peer(s))))
                .connect()
                .await?)
            .await?
        }
        Some("accept") => {
            let app = arg(2, "shroom");
            let (bind, grant) = mycelium::local_pairing_grant(&app, secret())?;
            let code = mycelium::generate_pairing_code();
            let spaced = format!("{} {}", &code[..3], &code[3..]);
            println!("Pairing code for {app}:  {spaced}");
            println!(
                "Listening on {bind} (expires in {}s)",
                mycelium::PAIRING_TTL.as_secs()
            );
            println!("Enter this code on your phone to copy the cluster key.");
            let who = mycelium::accept_pairing(bind, &code, grant, mycelium::PAIRING_TTL).await?;
            println!("Paired with {who}! Cluster key transferred.");
        }
        Some("secret") => println!("{}", mycelium::new_secret()),
        _ => run(Mycelium::local()).await?,
    }
    Ok(())
}

async fn run(node: Mycelium) -> Result<(), Box<dyn Error + Send + Sync>> {
    let chat = node.stream::<Msg>("chat");
    let presence = node.map::<String, Status>("presence");

    let first = chat
        .append(&Msg {
            who: "laptop".into(),
            text: "hello".into(),
        })
        .await?;
    chat.append(&Msg {
        who: "vps".into(),
        text: "hi back".into(),
    })
    .await?;
    presence.set(&"laptop".into(), &Status::Up).await?;
    presence.set(&"vps".into(), &Status::Down).await?;

    let mut rx = chat.watch(first).await?;
    for _ in 0..2 {
        let (idx, msg) = rx.recv().await.ok_or("stream closed")?;
        println!("  [{idx}] {}: {}", msg.who, msg.text);
    }
    for (who, status) in presence.entries().await? {
        println!("  {who} is {status:?}");
    }
    println!(
        "ok: {} entries, {} skipped",
        chat.len().await?,
        chat.skipped()
    );
    Ok(())
}
