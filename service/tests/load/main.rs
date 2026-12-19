//! AC-07: 1,000 viewers, 50 of them slow, at five times the observed peak trading.
//!
//! Runs the real service in its own process against simulated exchanges, with recording on and
//! the production limits. Needs `DATABASE_URL`; creates and drops its own database.
//!
//! `LOAD_MINUTES` shortens the run (default 30). The report refreshes during the run.

#[path = "../support/mod.rs"]
mod support;

mod report;
mod viewers;

use std::{
    collections::BTreeMap,
    env, fs,
    net::{SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{ConnectOptions, Connection, PgConnection, PgPool, postgres::PgConnectOptions};
use support::{
    Exchanges, eventually,
    exchange::{Bar, SimTrade, SimulatedExchange},
};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep};

use report::{Check, Report, Sample};
use viewers::{Clock, Stats};

const HEALTHY_VIEWERS: usize = 950;
const TRICKLING_VIEWERS: usize = 25;
const STALLED_VIEWERS: usize = 25;
const RAMP: Duration = Duration::from_secs(30);
const SAMPLE_EVERY: Duration = Duration::from_secs(5);
const DATABASE: &str = "market_load_test";

/// The busiest second in the recorded history of 2026-12-19, in trades per second.
const OBSERVED_PEAK: f64 = 1646.0;
/// Trades per second for each quotation, in the order of their database keys: five times the
/// busiest second seen for each. Every quotation changes in every 500 ms window, so messages
/// are also as large and as frequent as they can be.
const RATES: [f64; 9] = [45.0, 5.0, 25.0, 35.0, 4115.0, 25.0, 35.0, 4115.0, 25.0];
/// Indodax BTC/IDR. Its price counts its trades, so viewers can tell which trade they see.
const PROBE: usize = 0;

type Recorded = BTreeMap<(usize, i64), Bar>;

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let minutes: f64 = env::var("LOAD_MINUTES").map_or(30.0, |m| m.parse().unwrap());
    let steady = Duration::from_secs_f64(minutes * 60.0);

    let admin: PgConnectOptions = env::var("DATABASE_URL")
        .expect("DATABASE_URL is not set")
        .parse()
        .unwrap();
    recreate_database(&admin).await;
    let database = admin.clone().database(DATABASE).to_url_lossy().to_string();

    let sims = Exchanges::start().await;
    for sim in [&sims.indodax, &sims.binance, &sims.tokocrypto] {
        sim.keep_last(50_000);
    }
    let dir = tempfile::tempdir().unwrap();
    let service = ServiceProcess::start(&sims, dir.path(), &database).await;
    eventually("all current", Duration::from_secs(20), || {
        service.all_current()
    })
    .await;

    let clock = Arc::new(Clock::new());
    let stats = Arc::new(Stats::default());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let trading = tokio::spawn(trade(
        [
            sims.indodax.clone(),
            sims.binance.clone(),
            sims.tokocrypto.clone(),
        ],
        clock.clone(),
        stopped.clone(),
    ));

    println!("connecting {HEALTHY_VIEWERS} viewers and 50 slow ones over {RAMP:?}");
    let total = HEALTHY_VIEWERS + TRICKLING_VIEWERS + STALLED_VIEWERS;
    let trickle = env::var("TRICKLE_BYTES").map_or(2048, |b| b.parse().unwrap());
    let slow_every = total / (TRICKLING_VIEWERS + STALLED_VIEWERS);
    let mut healthy = Vec::new();
    for n in 0..total {
        let (address, stats, clock) = (service.public, stats.clone(), clock.clone());
        match (n % slow_every, n / slow_every % 2) {
            (0, 0) => drop(tokio::spawn(viewers::trickling(address, n, trickle, stats))),
            (0, _) => drop(tokio::spawn(viewers::stalled(address, n, stats))),
            _ => healthy.push(tokio::spawn(viewers::healthy(
                address,
                n,
                stats,
                clock,
                stopped.clone(),
            ))),
        }
        sleep(RAMP / total as u32).await;
    }
    assert_eq!(healthy.len(), HEALTHY_VIEWERS);
    sleep(Duration::from_secs(3)).await;

    let mut report = Report::new(minutes, RATES.iter().sum(), OBSERVED_PEAK);
    println!("live report: {}", report.page().display());
    let before = service.metrics().await;
    let started = Instant::now();
    let mut last = (started, service.usage(), clock.trades());
    let first_usage = last.1;
    let first_trades = last.2;
    stats.start_measuring();
    let mut not_current = 0;
    let mut tick = interval(SAMPLE_EVERY);
    tick.tick().await;
    while started.elapsed() < steady {
        tick.tick().await;
        let (now, usage, trades) = (Instant::now(), service.usage(), clock.trades());
        let seconds = (now - last.0).as_secs_f64();
        not_current += u32::from(!service.all_current().await);
        let window = stats.take_window();
        report.add(Sample {
            at: (now - started).as_secs_f64().round(),
            p50: window.percentile(0.5),
            p95: window.percentile(0.95),
            max: window.max(),
            memory_mb: usage.memory_mb,
            cpu_percent: (usage.cpu_seconds - last.1.cpu_seconds) / seconds * 100.0,
            trades_per_second: (trades - last.2) as f64 / seconds,
            viewers: service.viewers().await,
        });
        last = (now, usage, trades);
    }
    stats.stop_measuring();
    let measured = (last.0 - started).as_secs_f64();
    let cpu = (last.1.cpu_seconds - first_usage.cpu_seconds) / measured * 100.0;
    let offered = (last.2 - first_trades) as f64 / measured;
    let after = service.metrics().await;

    // Trading stops, so every healthy viewer must end on the same last price.
    stop.send_replace(true);
    let expected = trading.await.unwrap();
    let last_trade = clock.last_probe();
    let mut behind = 0;
    for viewer in healthy {
        behind += u32::from(viewer.await.unwrap() != Some(last_trade));
    }

    println!("checking the recorded history");
    let history = check_history(&database, &expected).await;
    let exit = service.stop();

    let grown = |name: &str| after.get(name).unwrap_or(&0.0) - before.get(name).unwrap_or(&0.0);
    let delays = stats.total();
    let bytes = grown("update_bytes_sum") / grown("update_bytes_count");
    let updates = grown("updates_published_total") / measured;
    let memory = report.peak_memory();
    report.facts = vec![
        (
            "Measured time".into(),
            format!("{:.1} min", measured / 60.0),
        ),
        (
            "Median delivery".into(),
            format!("{} ms", delays.percentile(0.5)),
        ),
        (
            "99% delivered within".into(),
            format!("{} ms", delays.percentile(0.99)),
        ),
        ("Slowest delivery".into(), format!("{} ms", delays.max())),
        ("Deliveries measured".into(), delays.count().to_string()),
        (
            "Updates per second, each viewer".into(),
            format!("{updates:.2}"),
        ),
        ("Average update size".into(), format!("{bytes:.0} bytes")),
        (
            "Outgoing data, 1,000 viewers".into(),
            format!("{:.1} MB/s", updates * bytes * total as f64 / 1e6),
        ),
        (
            "Fresh snapshots sent to viewers that fell behind".into(),
            format!("{:.0}", grown("viewer_resyncs_total")),
        ),
        (
            "Blocked viewers disconnected by the service".into(),
            format!("{:.0}", grown("slow_viewer_disconnects_total")),
        ),
        (
            "Reconnections by slow but moving viewers".into(),
            stats.trickling_restarts.load(Ordering::Relaxed).to_string(),
        ),
        (
            "Age of messages received by slow but moving viewers".into(),
            format!(
                "median {:.1} s, highest {:.1} s",
                stats.slow_ages.percentile(0.5) as f64 / 1000.0,
                stats.slow_ages.max() as f64 / 1000.0
            ),
        ),
        (
            "Trades recorded and checked".into(),
            history.trades.to_string(),
        ),
    ];
    let stalled = stats.unique_stalled_disconnected();
    report.facts.push((
        "Stalled disconnect events (including repeat disconnects)".into(),
        stats.stalled_lost.load(Ordering::Relaxed).to_string(),
    ));
    let count = |n: u64| n.to_string();
    report.checks = vec![
        Check::new(
            "Trading load",
            "at least 5 times the observed peak",
            format!(
                "{offered:.0} trades/s, {:.2} times",
                offered / OBSERVED_PEAK
            ),
            // Allows for rounding of the measured window.
            offered >= OBSERVED_PEAK * 5.0 * 0.999,
        ),
        Check::new(
            "Delivery of price changes",
            "95% within 1,000 ms",
            format!("95% within {} ms", delays.percentile(0.95)),
            delays.count() > 0 && delays.percentile(0.95) <= 1000,
        ),
        Check::new(
            "Healthy viewers disconnected or refused",
            "0",
            count(stats.lost()),
            stats.lost() == 0,
        ),
        Check::new(
            "Prices that went backwards, or missed updates without a fresh snapshot",
            "0",
            count(stats.wrong()),
            stats.wrong() == 0,
        ),
        Check::new(
            "Longest silence seen by a healthy viewer",
            "under 8 s, when the page declares itself offline",
            format!("{:.1} s", stats.longest_silence().as_secs_f64()),
            stats.longest_silence() < Duration::from_secs(8),
        ),
        Check::new(
            "Healthy viewers not on the final price at the end",
            "0",
            behind.to_string(),
            behind == 0,
        ),
        Check::new(
            "Checks finding a quotation that was not current",
            "0",
            not_current.to_string(),
            not_current == 0,
        ),
        Check::new(
            "Stalled viewers disconnected",
            "at least once each",
            stalled.to_string(),
            stalled == STALLED_VIEWERS,
        ),
        Check::new(
            "Memory, highest",
            "256 MB (proposed)",
            format!("{memory:.0} MB"),
            memory <= 256.0,
        ),
        Check::new(
            "Processor, average",
            "50% of one core (proposed)",
            format!("{cpu:.0}%"),
            cpu <= 50.0,
        ),
        Check::new(
            "Recorded seconds that differ from the trades sent",
            "0",
            format!("{} of {}", history.different, history.seconds),
            history.different == 0 && history.seconds > 0,
        ),
        Check::new(
            "Recording gaps",
            "0",
            history.gaps.to_string(),
            history.gaps == 0,
        ),
        Check::new("Service stopped cleanly", "yes", exit.to_string(), exit),
    ];
    let passed = report.finish();
    drop_database(&admin).await;
    println!("report: {}", report.page().display());
    if !passed {
        std::process::exit(1);
    }
}

/// Trades at a steady rate until told to stop; returns what must have been recorded.
async fn trade(
    sims: [SimulatedExchange; 3],
    clock: Arc<Clock>,
    stopped: tokio::sync::watch::Receiver<bool>,
) -> Recorded {
    const SYMBOLS: [(&str, u64, u32); 3] = [
        ("btcidr", 871_000_000, 0),
        ("btcusdt", 4_718_594, 2),
        ("usdtidr", 18_470, 0),
    ];
    let mut sent = [0u64; 9];
    let mut recorded = Recorded::new();
    let started = Instant::now();
    let mut tick = interval(Duration::from_millis(5));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    while !*stopped.borrow() {
        tick.tick().await;
        let elapsed = started.elapsed().as_secs_f64();
        for (i, rate) in RATES.iter().enumerate() {
            let (symbol, base, scale) = SYMBOLS[i % 3];
            while (sent[i] as f64) < elapsed * rate {
                sent[i] += 1;
                let step = if i == PROBE {
                    sent[i]
                } else {
                    // Wanders by up to 0.1%, the same way on Binance and Tokocrypto.
                    sent[i].wrapping_mul(7919) % (base / 1000)
                };
                let price = Decimal::new((base + step) as i64, scale).to_string();
                if i == PROBE {
                    clock.probe_sent();
                }
                let trade = sims[i / 3].trade(symbol, &price, "0.001");
                clock.count();
                record(&mut recorded, i, &trade);
            }
        }
    }
    recorded
}

fn record(recorded: &mut Recorded, quotation: usize, t: &SimTrade) {
    recorded
        .entry((quotation, t.time.timestamp()))
        .and_modify(|b| {
            b.1 = b.1.max(t.price);
            b.2 = b.2.min(t.price);
            b.3 = t.price;
            b.4 += t.quantity;
            b.5 += 1;
        })
        .or_insert((t.price, t.price, t.price, t.price, t.quantity, 1));
}

struct HistoryResult {
    seconds: usize,
    different: usize,
    gaps: i64,
    trades: i64,
}

async fn check_history(database: &str, expected: &Recorded) -> HistoryResult {
    let pool = PgPool::connect(database).await.unwrap();
    let end = Utc::now();
    eventually("recording catches up", Duration::from_secs(60), || async {
        let (behind,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM quotation WHERE recorded_through IS NULL OR recorded_through < $1",
        )
        .bind(end)
        .fetch_one(&pool)
        .await
        .unwrap();
        behind == 0
    })
    .await;
    let mut result = HistoryResult {
        seconds: 0,
        different: 0,
        gaps: 0,
        trades: 0,
    };
    for quotation in 0..RATES.len() {
        let (started,): (DateTime<Utc>,) =
            sqlx::query_as("SELECT recording_started_at FROM quotation WHERE id = $1")
                .bind(quotation as i16 + 1)
                .fetch_one(&pool)
                .await
                .unwrap();
        type Row = (
            DateTime<Utc>,
            Decimal,
            Decimal,
            Decimal,
            Decimal,
            Decimal,
            i32,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT second, open, high, low, close, base_volume, trade_count FROM price_1s
             WHERE quotation_id = $1 AND second >= $2",
        )
        .bind(quotation as i16 + 1)
        .bind(started)
        .fetch_all(&pool)
        .await
        .unwrap();
        let stored: BTreeMap<i64, Bar> = rows
            .into_iter()
            .map(|r| (r.0.timestamp(), (r.1, r.2, r.3, r.4, r.5, r.6)))
            .collect();
        let sent: BTreeMap<i64, Bar> = expected
            .range((quotation, started.timestamp())..(quotation + 1, 0))
            .map(|((_, second), bar)| (*second, *bar))
            .collect();
        result.seconds += sent.len();
        result.trades += stored.values().map(|b| i64::from(b.5)).sum::<i64>();
        result.different += sent
            .iter()
            .filter(|(s, bar)| stored.get(s) != Some(bar))
            .count();
        result.different += stored.keys().filter(|s| !sent.contains_key(s)).count();
    }
    (result.gaps,) = sqlx::query_as("SELECT count(*) FROM recording_gap")
        .fetch_one(&pool)
        .await
        .unwrap();
    pool.close().await;
    result
}

async fn recreate_database(admin: &PgConnectOptions) {
    drop_database(admin).await;
    let mut connection = PgConnection::connect_with(admin).await.unwrap();
    let create = format!("CREATE DATABASE {DATABASE}");
    sqlx::query(&create).execute(&mut connection).await.unwrap();
}

async fn drop_database(admin: &PgConnectOptions) {
    let mut connection = PgConnection::connect_with(admin).await.unwrap();
    let drop = format!("DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)");
    sqlx::query(&drop).execute(&mut connection).await.unwrap();
}

#[derive(Clone, Copy)]
struct Usage {
    memory_mb: f64,
    cpu_seconds: f64,
}

/// The release binary, started the way an operator starts it.
struct ServiceProcess {
    child: Child,
    public: SocketAddr,
    private: SocketAddr,
    http: reqwest::Client,
}

impl ServiceProcess {
    async fn start(sims: &Exchanges, dir: &Path, database: &str) -> Self {
        let (public, private) = (free_address(), free_address());
        let queue = dir.join("queue");
        // The default configuration, limits included, with other addresses. Viewers name
        // their own address, as they do behind the production proxy.
        let mut config: toml::Table = include_str!("../../config/default.toml").parse().unwrap();
        let server = config["server"].as_table_mut().unwrap();
        server.insert("public_addr".into(), public.to_string().into());
        server.insert("private_addr".into(), private.to_string().into());
        server.insert("trust_forwarded_for".into(), true.into());
        server.remove("static_dir");
        let recording = config["recording"].as_table_mut().unwrap();
        recording.insert("queue_dir".into(), queue.display().to_string().into());
        let exchanges = config["exchanges"].as_array_mut().unwrap();
        for (exchange, sim) in
            exchanges
                .iter_mut()
                .zip([&sims.indodax, &sims.binance, &sims.tokocrypto])
        {
            let exchange = exchange.as_table_mut().unwrap();
            exchange.insert("ws_url".into(), sim.ws_url().into());
            exchange.insert("rest_url".into(), sim.rest_url().into());
        }
        let path = dir.join("load.toml");
        fs::write(&path, config.to_string()).unwrap();

        let binary = env!("CARGO_BIN_EXE_market-data");
        let migrated = Command::new(binary)
            .arg("migrate")
            .env("MIGRATION_DATABASE_URL", database)
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(migrated.success());
        let log = fs::File::create(report::directory().join("service.log")).unwrap();
        let child = Command::new(binary)
            .arg("serve")
            .env("CONFIG_FILE", &path)
            .env("RECORDER_DATABASE_URL", database)
            .env("HISTORY_DATABASE_URL", database)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let service = Self {
            child,
            public,
            private,
            http: reqwest::Client::new(),
        };
        eventually("the service is ready", Duration::from_secs(10), || async {
            let url = format!("http://{private}/readyz");
            let reply = service.http.get(url).send().await;
            reply.is_ok_and(|r| r.status() == 200)
        })
        .await;
        service
    }

    async fn status(&self) -> Value {
        let url = format!("http://{}/ops/status", self.private);
        let reply = self.http.get(url).send().await.unwrap();
        reply.json().await.unwrap()
    }

    async fn all_current(&self) -> bool {
        let status = self.status().await;
        let quotations = status["quotations"].as_array().unwrap();
        quotations.len() == 9 && quotations.iter().all(|q| q["status"] == "current")
    }

    async fn viewers(&self) -> u64 {
        self.status().await["viewers"].as_u64().unwrap()
    }

    /// Metrics without labels.
    async fn metrics(&self) -> BTreeMap<String, f64> {
        let url = format!("http://{}/metrics", self.private);
        let text = self.http.get(url).send().await.unwrap();
        let text = text.text().await.unwrap();
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .filter_map(|l| l.split_once(' '))
            .filter_map(|(name, value)| Some((name.to_owned(), value.parse().ok()?)))
            .collect()
    }

    /// Resident memory and total processor time, from `ps`.
    fn usage(&self) -> Usage {
        let pid = self.child.id().to_string();
        let out = Command::new("ps")
            .args(["-o", "rss=,time=", "-p", &pid])
            .output()
            .unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        let mut fields = text.split_whitespace();
        let kilobytes: f64 = fields
            .next()
            .expect("the service is running")
            .parse()
            .unwrap();
        let cpu_seconds = fields
            .next()
            .unwrap()
            .split([':', '-'])
            .fold(0.0, |total, part| {
                total * 60.0 + part.parse::<f64>().unwrap()
            });
        Usage {
            memory_mb: kilobytes / 1024.0,
            cpu_seconds,
        }
    }

    fn stop(mut self) -> bool {
        let pid = self.child.id().to_string();
        Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        self.child.wait().unwrap().success()
    }
}

impl Drop for ServiceProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

fn free_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}
