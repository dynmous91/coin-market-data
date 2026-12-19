//! Opens many SSE streams against a node and reports what customers would see.
//!
//! Usage: `loadgen [address] [clients] [seconds] [slow percent]`
//!
//! Latency is the age of a trade when its update arrives, from the exchange's
//! timestamp. It is only meaningful when the simulator, the node, and this
//! tool share a clock. Indodax timestamps have whole seconds and are skipped.
//! Slow clients stop reading after the snapshot.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpSocket, TcpStream},
    time::{Instant, sleep},
};

#[derive(Default)]
struct Stats {
    open: AtomicU64,
    failed: AtomicU64,
    closed: AtomicU64,
    updates: AtomicU64,
    resnapshots: AtomicU64,
    bytes: AtomicU64,
    sequence_errors: AtomicU64,
    version_regressions: AtomicU64,
    measuring: AtomicBool,
    latencies_ms: Mutex<Vec<u32>>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, default: &str| args.get(i).cloned().unwrap_or_else(|| default.into());
    let addr = arg(0, "127.0.0.1:8090");
    let clients: u64 = arg(1, "1000").parse().context("invalid client count")?;
    let seconds: u64 = arg(2, "30").parse().context("invalid duration")?;
    let slow_percent: u64 = arg(3, "0").parse().context("invalid slow percentage")?;

    let stats = Arc::new(Stats::default());
    let started = Instant::now();
    for i in 0..clients {
        let slow = i % 100 < slow_percent;
        let (addr, stats) = (addr.clone(), stats.clone());
        tokio::spawn(async move {
            match client(&addr, slow, &stats).await {
                Ok(()) => stats.closed.fetch_add(1, Relaxed),
                Err(_) => stats.failed.fetch_add(1, Relaxed),
            };
        });
        if i % 100 == 99 {
            sleep(Duration::from_millis(20)).await;
        }
    }
    while stats.open.load(Relaxed) + stats.failed.load(Relaxed) < clients {
        anyhow::ensure!(started.elapsed() < Duration::from_secs(120), "clients did not connect in time");
        sleep(Duration::from_millis(50)).await;
    }
    println!("{clients} clients ({slow_percent} % slow) connected in {:.1} s", started.elapsed().as_secs_f64());

    sleep(Duration::from_secs(2)).await;
    let bytes_before = stats.bytes.load(Relaxed);
    stats.measuring.store(true, Relaxed);
    sleep(Duration::from_secs(seconds)).await;
    stats.measuring.store(false, Relaxed);
    let bytes = stats.bytes.load(Relaxed) - bytes_before;

    let mut latencies = std::mem::take(&mut *stats.latencies_ms.lock().expect("latency lock"));
    latencies.sort_unstable();
    let percentile = |p: f64| latencies.get((latencies.len() as f64 * p) as usize).copied().unwrap_or(0);
    let readers = (clients - clients * slow_percent / 100).max(1);
    println!("updates received      {}", stats.updates.load(Relaxed));
    println!("latency ms p50/p95/p99 {} / {} / {}", percentile(0.5), percentile(0.95), percentile(0.99));
    println!("bytes per client-second {}", bytes / readers / seconds.max(1));
    println!("resnapshots after lag {}", stats.resnapshots.load(Relaxed));
    println!("failed / closed       {} / {}", stats.failed.load(Relaxed), stats.closed.load(Relaxed));
    println!("sequence errors       {}", stats.sequence_errors.load(Relaxed));
    println!("version regressions   {}", stats.version_regressions.load(Relaxed));
    Ok(())
}

async fn client(addr: &str, slow: bool, stats: &Stats) -> Result<()> {
    let socket = TcpSocket::new_v4()?;
    if slow {
        socket.set_recv_buffer_size(4_096)?;
    }
    let mut stream: TcpStream = socket.connect(addr.parse()?).await?;
    let request = format!("GET /v1/stream?convert=IDR HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut reader = BufReader::with_capacity(8 * 1024, stream);
    let mut line = String::new();
    let mut event = String::new();
    let (mut seq, mut versions) = (0, HashMap::<String, u64>::new());

    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Ok(());
        }
        let now = Utc::now().timestamp_millis();
        stats.bytes.fetch_add(n as u64, Relaxed);
        if let Some(name) = line.strip_prefix("event: ") {
            event = name.trim().to_string();
        }
        let Some(data) = line.strip_prefix("data: ") else { continue };
        let data: Value = serde_json::from_str(data)?;
        if let Some(got) = data["seq"].as_u64() {
            if got != seq + 1 {
                stats.sequence_errors.fetch_add(1, Relaxed);
            }
            seq = got;
        }
        if event == "snapshot" {
            versions.clear();
            if seq > 1 {
                stats.resnapshots.fetch_add(1, Relaxed);
                continue;
            }
            stats.open.fetch_add(1, Relaxed);
            if slow {
                std::future::pending::<()>().await;
            }
        }
        if event != "update" {
            continue;
        }
        stats.updates.fetch_add(1, Relaxed);
        for (market, quote) in data["q"].as_object().into_iter().flatten() {
            let Some(version) = quote["v"].as_u64() else { continue };
            if versions.insert(market.clone(), version).is_some_and(|old| version < old) {
                stats.version_regressions.fetch_add(1, Relaxed);
            }
            if stats.measuring.load(Relaxed) && !market.starts_with("indodax") {
                let age = now - quote["t"].as_i64().unwrap_or(now);
                stats.latencies_ms.lock().expect("latency lock").push(age.max(0) as u32);
            }
        }
    }
}
