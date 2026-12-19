//! Simulated viewers and what they measure.

use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpSocket, TcpStream},
    sync::watch,
    time::{Instant, sleep, timeout},
};

/// Room for every probe trade in a run of about six hours.
const PROBES: usize = 1_000_000;
const PROBE_BASE: u64 = 871_000_000;
/// Delays are counted per millisecond; the last slot holds everything longer.
const SLOTS: usize = 60_000;
/// As in `web/src/stream.ts`.
const LATE: Duration = Duration::from_secs(8);
const SETTLE: Duration = Duration::from_secs(4);

/// When each probe trade was made at the exchange.
pub struct Clock {
    started: Instant,
    probes: Vec<AtomicU64>,
    last: AtomicU64,
    trades: AtomicU64,
}

impl Clock {
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            probes: (0..PROBES).map(|_| AtomicU64::new(0)).collect(),
            last: AtomicU64::new(0),
            trades: AtomicU64::new(0),
        }
    }

    fn micros(&self) -> u64 {
        self.started.elapsed().as_micros() as u64
    }

    pub fn probe_sent(&self) {
        let n = self.last.load(Relaxed) + 1;
        self.probes[n as usize].store(self.micros(), Relaxed);
        self.last.store(n, Relaxed);
    }

    pub fn last_probe(&self) -> u64 {
        self.last.load(Relaxed)
    }

    pub fn count(&self) {
        self.trades.fetch_add(1, Relaxed);
    }

    pub fn trades(&self) -> u64 {
        self.trades.load(Relaxed)
    }
}

pub struct Delays(Vec<AtomicU64>);

impl Default for Delays {
    fn default() -> Self {
        Self((0..SLOTS).map(|_| AtomicU64::new(0)).collect())
    }
}

impl Delays {
    fn record(&self, micros: u64) {
        self.0[(micros.div_ceil(1000) as usize).min(SLOTS - 1)].fetch_add(1, Relaxed);
    }

    fn take(&self) -> Self {
        Self(self.0.iter().map(|n| n.swap(0, Relaxed).into()).collect())
    }

    pub fn count(&self) -> u64 {
        self.0.iter().map(|n| n.load(Relaxed)).sum()
    }

    /// Milliseconds within which this share was delivered.
    pub fn percentile(&self, share: f64) -> u64 {
        let wanted = (self.count() as f64 * share).ceil() as u64;
        let mut seen = 0;
        let slot = self.0.iter().position(|n| {
            seen += n.load(Relaxed);
            seen >= wanted
        });
        slot.unwrap_or(SLOTS - 1) as u64
    }

    pub fn max(&self) -> u64 {
        self.0
            .iter()
            .rposition(|n| n.load(Relaxed) > 0)
            .unwrap_or(0) as u64
    }
}

#[derive(Default)]
pub struct Stats {
    measuring: AtomicBool,
    total: Delays,
    window: Delays,
    lost: AtomicU64,
    wrong: AtomicU64,
    longest_silence: AtomicU64,
    /// Age of the messages slow but moving viewers receive.
    pub slow_ages: Delays,
    pub trickling_restarts: AtomicU64,
    pub stalled_lost: AtomicU64,
    stalled_disconnected: Mutex<HashSet<usize>>,
}

impl Stats {
    pub fn unique_stalled_disconnected(&self) -> usize {
        self.stalled_disconnected.lock().unwrap().len()
    }

    pub fn start_measuring(&self) {
        self.measuring.store(true, Relaxed);
    }

    pub fn stop_measuring(&self) {
        self.measuring.store(false, Relaxed);
    }

    pub fn take_window(&self) -> Delays {
        self.window.take()
    }

    pub fn total(&self) -> &Delays {
        &self.total
    }

    pub fn lost(&self) -> u64 {
        self.lost.load(Relaxed)
    }

    pub fn wrong(&self) -> u64 {
        self.wrong.load(Relaxed)
    }

    pub fn longest_silence(&self) -> Duration {
        Duration::from_micros(self.longest_silence.load(Relaxed))
    }

    /// Notes how old the newest complete message is, then forgets it.
    fn received_by_slow(&self, text: &mut String) -> Duration {
        const FIELDS: [&str; 2] = ["\"generatedAt\":\"", "\"serverTime\":\""];
        let newest = FIELDS
            .iter()
            .filter_map(|f| Some(text.rfind(f)? + f.len()))
            .max();
        let Some(start) = newest else {
            return Duration::ZERO;
        };
        let Some(length) = text[start..].find('"') else {
            return Duration::ZERO;
        };
        let made: DateTime<Utc> = text[start..start + length].parse().unwrap();
        let age = (Utc::now() - made).to_std().unwrap_or_default();
        if self.measuring.load(Relaxed) {
            self.slow_ages.record(age.as_micros() as u64);
        }
        text.drain(..start + length);
        age
    }

    fn delivered(&self, micros: u64) {
        if self.measuring.load(Relaxed) {
            self.total.record(micros);
            self.window.record(micros);
        }
    }
}

#[derive(Deserialize)]
struct Message<'a> {
    version: u64,
    #[serde(borrow, default)]
    quotes: Vec<Quote<'a>>,
}

#[derive(Deserialize)]
struct Quote<'a> {
    exchange: &'a str,
    pair: &'a str,
    price: Option<&'a str>,
}

fn probe(message: &Message) -> Option<u64> {
    let quote = message
        .quotes
        .iter()
        .find(|q| q.exchange == "indodax" && q.pair == "BTC/IDR")?;
    let price: u64 = quote.price?.parse().ok()?;
    price.checked_sub(PROBE_BASE)
}

/// Each viewer has its own address, as behind the production proxy.
fn address_of(n: usize) -> String {
    format!("10.0.{}.{}", n / 250, n % 250 + 1)
}

/// Reads as fast as it can and checks everything it receives. Returns the last probe trade
/// it saw, some seconds after trading stopped.
pub async fn healthy(
    address: SocketAddr,
    n: usize,
    stats: Arc<Stats>,
    clock: Arc<Clock>,
    mut stopped: watch::Receiver<bool>,
) -> Option<u64> {
    let mut seen: Option<u64> = None;
    let watching = async {
        loop {
            follow(address, n, &stats, &clock, &mut seen).await;
            stats.lost.fetch_add(1, Relaxed);
            sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        () = watching => {}
        () = async {
            let _ = stopped.wait_for(|s| *s).await;
            sleep(SETTLE).await;
        } => {}
    }
    seen
}

async fn follow(
    address: SocketAddr,
    n: usize,
    stats: &Stats,
    clock: &Clock,
    seen: &mut Option<u64>,
) {
    let Ok(mut response) = reqwest::Client::new()
        .get(format!("http://{address}/v1/stream"))
        .header("x-forwarded-for", address_of(n))
        .send()
        .await
    else {
        return;
    };
    if response.status() != 200 {
        return;
    }
    let mut buffer: Vec<u8> = Vec::new();
    let mut version = None;
    let mut last_event = clock.micros();
    while let Ok(Some(chunk)) = response.chunk().await {
        buffer.extend_from_slice(&chunk);
        while let Some(end) = buffer.windows(2).position(|w| w == b"\n\n") {
            let now = clock.micros();
            stats.longest_silence.fetch_max(now - last_event, Relaxed);
            last_event = now;
            let frame = std::str::from_utf8(&buffer[..end]).unwrap();
            let (name, data) = frame.split_once('\n').unwrap();
            let name = name.trim_start_matches("event: ");
            let message: Message = serde_json::from_str(data.trim_start_matches("data: ")).unwrap();
            let in_order = match (name, version) {
                ("snapshot", None) => true,
                ("snapshot", Some(v)) => message.version > v,
                ("update", Some(v)) => message.version == v + 1,
                ("heartbeat", Some(v)) => message.version == v,
                _ => false,
            };
            version = Some(message.version);
            let shown = probe(&message);
            let backwards = shown < *seen && shown.is_some();
            if !in_order || backwards {
                stats.wrong.fetch_add(1, Relaxed);
            }
            if let Some(shown) = shown {
                // Every trade since the last one shown waited until now to be replaced on
                // screen, so each counts with its own delay, not just the newest.
                for trade in seen.map_or(shown, |s| s + 1)..=shown {
                    let sent = clock.probes[trade as usize].load(Relaxed);
                    if sent > 0 {
                        stats.delivered(now - sent);
                    }
                }
                *seen = Some(shown);
            }
            buffer.drain(..end + 2);
        }
    }
}

async fn connect_slowly(address: SocketAddr, n: usize) -> std::io::Result<TcpStream> {
    let socket = TcpSocket::new_v4()?;
    socket.set_recv_buffer_size(4096)?;
    let mut stream = socket.connect(address).await?;
    let from = address_of(n);
    let request =
        format!("GET /v1/stream HTTP/1.1\r\nHost: {address}\r\nX-Forwarded-For: {from}\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    Ok(stream)
}

/// A poor connection: always moving, but too slow for this much data. It must keep receiving
/// current prices, less often, instead of being cut off.
pub async fn trickling(address: SocketAddr, n: usize, bytes_per_second: usize, stats: Arc<Stats>) {
    const READS_PER_SECOND: usize = 4;
    let mut buffer = vec![0; bytes_per_second / READS_PER_SECOND];
    loop {
        if let Ok(mut stream) = connect_slowly(address, n).await {
            let mut text = String::new();
            while let Ok(n) = stream.read(&mut buffer).await
                && n > 0
            {
                text.push_str(&String::from_utf8_lossy(&buffer[..n]));
                // The page gives up on late prices and starts again from a snapshot.
                if stats.received_by_slow(&mut text) > LATE {
                    break;
                }
                sleep(Duration::from_secs(1) / READS_PER_SECOND as u32).await;
            }
            stats.trickling_restarts.fetch_add(1, Relaxed);
        }
        sleep(Duration::from_secs(1)).await;
    }
}

/// A phone that went to sleep: reads nothing for two minutes, then catches up or reconnects.
pub async fn stalled(address: SocketAddr, n: usize, stats: Arc<Stats>) {
    let mut buffer = [0; 65_536];
    loop {
        if let Ok(mut stream) = connect_slowly(address, n).await {
            loop {
                sleep(Duration::from_secs(120)).await;
                let closed = loop {
                    match timeout(Duration::from_secs(1), stream.read(&mut buffer)).await {
                        Ok(Ok(n)) if n > 0 => {}
                        Ok(_) => break true,
                        Err(_) => break false,
                    }
                };
                if closed {
                    stats.stalled_lost.fetch_add(1, Relaxed);
                    stats.stalled_disconnected.lock().unwrap().insert(n);
                    break;
                }
            }
        }
        sleep(Duration::from_secs(1)).await;
    }
}
