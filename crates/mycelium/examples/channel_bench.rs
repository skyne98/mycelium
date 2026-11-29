//! Channel benchmark: same-host QUIC latency and single-publisher throughput.
//!
//!   cargo run --release -p mycelium --example channel_bench

use mycelium::{ChannelEvent, Client, Node};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

fn free_addr() -> SocketAddr {
    let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    s.local_addr().unwrap()
}

fn pct(v: &mut [Duration], q: f64) -> f64 {
    v.sort();
    v[((v.len() as f64 - 1.0) * q) as usize].as_secs_f64() * 1e3
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let dir = std::env::temp_dir().join(format!("mycelium-chan-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let node = Node::bind(free_addr()).with_data_dir(&dir).start().await?;

    let pub_c = Client::to(node.addr).connect().await?;
    let sub_c = Client::to(node.addr).connect().await?;

    // 1. Same-host QUIC reliable latency (target: p50 < 0.5 ms)
    let mut rx = sub_c.channel::<u64>("bench/lat").subscribe().await?;
    let ch = pub_c.channel::<u64>("bench/lat");
    // Warm up the persistent uni-stream.
    ch.publish(&0).await?;
    let _ = rx.recv().await;

    const LAT_N: usize = 500;
    let mut lats = Vec::with_capacity(LAT_N);
    for i in 1..=LAT_N as u64 {
        let t = Instant::now();
        ch.publish(&i).await?;
        match rx.recv().await {
            Some(ChannelEvent::Message(_, v)) if v == i => lats.push(t.elapsed()),
            other => panic!("unexpected: {other:?}"),
        }
    }
    println!(
        "same-host reliable latency ({LAT_N} msgs): p50 {:.3} ms, p99 {:.3} ms",
        pct(&mut lats, 0.50),
        pct(&mut lats, 0.99),
    );

    // 2. Single-publisher small-message throughput (target: >= 100,000 msgs/s)
    const BURST: u64 = 100_000;
    let mut trx = sub_c
        .channel::<u64>("bench/tput")
        .capacity(65_536)
        .subscribe()
        .await?;
    let tch = pub_c.channel::<u64>("bench/tput");
    // Warm up stream.
    tch.publish(&0).await?;
    let _ = trx.recv().await;

    let reader = tokio::spawn(async move {
        let mut received = 0u64;
        let mut gaps = 0u64;
        while received + gaps < BURST {
            match tokio::time::timeout(Duration::from_secs(5), trx.recv()).await {
                Ok(Some(ChannelEvent::Message(_, _))) => received += 1,
                Ok(Some(ChannelEvent::Gap(n))) => gaps += n,
                _ => break,
            }
        }
        (received, gaps)
    });

    let t0 = Instant::now();
    for i in 1..=BURST {
        tch.publish(&i).await?;
    }
    let pub_elapsed = t0.elapsed();
    let (received, gaps) = reader.await?;
    let total_elapsed = t0.elapsed();

    println!(
        "1 publisher -> 1 subscriber ({BURST} small msgs): publish {:.0} msgs/s ({:?}), e2e {:.0} msgs/s (recv {received}, gaps {gaps})",
        BURST as f64 / pub_elapsed.as_secs_f64(),
        pub_elapsed,
        (received + gaps) as f64 / total_elapsed.as_secs_f64(),
    );

    node.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
