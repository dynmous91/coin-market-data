//! Acceptance criteria from ANALYSIS.md, checked end to end: simulated
//! exchange -> real node -> real HTTP stream -> contract-following client.

mod common;

use std::time::Duration;

use market_data::{config::AuthConfig, sim::Sim};
use common::{Client, Rig, config, fast};
use jsonwebtoken::{EncodingKey, Header, encode};
use rust_decimal::dec;
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

const SEC: Duration = Duration::from_secs(1);

#[tokio::test]
async fn ac01_stream_opens_with_a_full_snapshot() {
    let rig = Rig::start(fast).await;
    let start = Instant::now();
    let client = rig.stream("markets=*&convert=IDR").await;
    assert!(start.elapsed() < 2 * SEC);
    assert_eq!(client.quotes.len(), 9);
    for quote in client.quotes.values() {
        for field in ["exchange", "base", "quote", "price_type", "price", "source_time", "received_at", "last_trade_at"]
        {
            assert!(quote[field].is_string(), "{field} missing in {quote}");
        }
        assert_eq!(quote["status"], "current");
    }
    assert_eq!(client.exchanges.len(), 3);
    let rest = rig.json("/v1/snapshot?markets=*&convert=IDR").await;
    assert_eq!(rest["quotes"].as_array().unwrap().len(), 9);
    assert_eq!(rest["quotes"][4]["price"], "92450.1");
}

#[tokio::test]
async fn ac02_trade_reaches_the_customer_at_production_cadence() {
    let rig = Rig::start(|c| {
        fast(c);
        c.delivery.conflation_interval = Duration::from_millis(500);
    })
    .await;
    let mut client = rig.stream("markets=binance:BTC-IDR").await;
    assert_eq!(client.quotes.len(), 1);
    for i in 0..5 {
        let price = dec!(1502000000) + rust_decimal::Decimal::from(i);
        rig.sim.trade("binance", "btcidr", price);
        let shown = |c: &Client| c.quotes["binance:BTC-IDR"]["price"] == json!(price.to_string());
        let took = client.until(2 * SEC, "new price", shown).await;
        assert!(took < SEC, "took {took:?}");
    }
}

#[tokio::test]
async fn ac03_conversion_follows_the_rate_sources() {
    let rig = Rig::start(fast).await;
    rig.sim.trade("binance", "usdtidr", dec!(16240));
    rig.sim.trade("tokocrypto", "usdtidr", dec!(16250));
    let mut client = rig.stream("convert=IDR").await;
    let market = "binance:BTC-USDT";

    // Indodax trades at 16245. Tokocrypto repeats Binance, so it adds nothing.
    let two_sources = json!(["indodax:USDT-IDR", "binance:USDT-IDR"]);
    let both = |c: &Client| c.rate["value"] == "16242.5" && c.rate["inputs"] == two_sources;
    client.until(2 * SEC, "median of two sources", both).await;
    assert_eq!(client.rate["reason"], Value::Null);
    assert_eq!(client.quotes[market]["converted"]["value"], "1501620749", "1501620749.25, rounded");

    rig.sim.silence("indodax", true);
    client.until(4 * SEC, "single source", |c| c.rate["reason"] == "single_source").await;
    assert_eq!(client.quotes["tokocrypto:USDT-IDR"]["status"], "current", "two exchanges, still one source");
    assert_eq!(client.rate["value"], "16240");
    assert_eq!(client.rate["status"], "current");

    rig.sim.silence("binance", true);
    let fallback = |c: &Client| c.rate["inputs"] == json!(["tokocrypto:USDT-IDR"]);
    client.until(4 * SEC, "republisher stands in", fallback).await;
    assert_eq!(client.rate["reason"], "single_source");

    rig.sim.silence("tokocrypto", true);
    client.until(4 * SEC, "no source", |c| c.rate["status"] == "unavailable").await;
    let quote = &client.quotes[market];
    assert_eq!(quote["converted"]["status"], "unavailable");
    assert_eq!(quote["converted"]["value"], Value::Null);
    assert_eq!(quote["price"], "92450.1", "the original price stays");

    let comparison = rig.json("/v1/snapshot?convert=IDR").await["comparison"].clone();
    for group in comparison.as_array().unwrap() {
        assert_eq!(group["members"], json!([]), "no stale price takes part in a comparison");
        assert_eq!(group["spread"], Value::Null);
    }
}

/// Uses the shipped thresholds, so it takes about 35 seconds.
#[tokio::test]
async fn ac04_silence_is_shown_within_ten_seconds_and_stays_isolated() {
    let rig = Rig::start(|_| {}).await;
    let mut client = rig.stream("markets=*").await;
    rig.sim.silence("indodax", true);
    let silent_since = Instant::now();
    client.until(12 * SEC, "stale", |c| c.status("indodax:BTC-IDR") == "stale").await;
    assert!(silent_since.elapsed() <= 10 * SEC, "stale after {:?}", silent_since.elapsed());
    assert_eq!(client.reason("indodax:BTC-IDR"), "feed_silent");
    assert_eq!(client.exchanges["indodax"]["status"], "stale");
    assert_eq!(client.quotes["indodax:BTC-IDR"]["price"], "1500000000", "last price stays visible");

    rig.sim.trade("binance", "btcidr", dec!(1499000000));
    let shown = |c: &Client| c.quotes["binance:BTC-IDR"]["price"] == "1499000000";
    assert!(client.until(2 * SEC, "healthy exchange still live", shown).await < SEC);

    client.until(25 * SEC, "unavailable", |c| c.status("indodax:BTC-IDR") == "unavailable").await;
    let age = silent_since.elapsed();
    assert!((29 * SEC..33 * SEC).contains(&age), "unavailable after {age:?}");
    for exchange in ["binance", "tokocrypto"] {
        for pair in ["BTC-IDR", "BTC-USDT", "USDT-IDR"] {
            assert_eq!(client.history[&format!("{exchange}:{pair}")], ["current"]);
        }
    }
}

#[tokio::test]
async fn ac05_lost_binance_trade_degrades_only_that_market_until_resynced() {
    let rig = Rig::start(fast).await;
    let mut client = rig.stream("markets=*").await;
    // Without REST the gap cannot be repaired, which keeps it observable.
    rig.sim.fail_rest("binance", Some(503));
    rig.sim.lose_trade("binance", "btcidr", dec!(1));
    rig.sim.trade("binance", "btcidr", dec!(1510000000));
    let stale = |c: &Client| c.status("binance:BTC-IDR") == "stale";
    client.until(2 * SEC, "gap", stale).await;
    assert_eq!(client.reason("binance:BTC-IDR"), "gap_detected");
    assert_eq!(client.status("binance:BTC-USDT"), "current");

    rig.sim.fail_rest("binance", None);
    client.until(10 * SEC, "resync", |c| c.status("binance:BTC-IDR") == "current").await;
    assert_eq!(client.reason("binance:BTC-IDR"), "recovered");
    assert_eq!(client.quotes["binance:BTC-IDR"]["price"], "1510000000");
}

#[tokio::test]
async fn ac05_ticker_reveals_a_lost_trade_on_a_quiet_market() {
    let rig = Rig::start(fast).await;
    let mut client = rig.stream("markets=*").await;
    for (exchange, price) in [("binance", dec!(16111)), ("tokocrypto", dec!(16222))] {
        rig.sim.lose_trade(exchange, "usdtidr", price);
        let market = format!("{exchange}:USDT-IDR");
        let shown = |c: &Client| c.quotes[&market]["price"] == json!(price.to_string());
        client.until(5 * SEC, "price repaired over REST", shown).await;
    }
}

#[tokio::test]
async fn ac05_lost_indodax_trade_is_repaired_from_channel_history() {
    let rig = Rig::start(fast).await;
    let mut client = rig.stream("markets=*").await;
    rig.sim.fail_rest("indodax", Some(503));
    rig.sim.lose_trade("indodax", "btcidr", dec!(1));
    rig.sim.trade("indodax", "btcidr", dec!(1520000000));
    let repaired =
        |c: &Client| c.quotes["indodax:BTC-IDR"]["price"] == "1520000000" && c.status("indodax:BTC-IDR") == "current";
    client.until(3 * SEC, "repair without REST", repaired).await;
    let feeds = rig.ops_json("/ops/v1/feeds").await;
    let gaps: u64 = feeds["connections"].as_array().unwrap().iter().map(|c| c["gaps"].as_u64().unwrap()).sum();
    assert_eq!(gaps, 2, "both connections saw the gap");
}

#[tokio::test]
async fn reconciliation_finds_a_trade_the_stream_never_mentioned() {
    let rig = Rig::start(|c| {
        fast(c);
        c.exchanges[0].reconcile_interval = Duration::from_secs(1);
    })
    .await;
    let mut client = rig.stream("markets=*").await;
    sleep(SEC).await;
    // Indodax has no ticker check, so only REST can reveal this one.
    rig.sim.lose_trade("indodax", "usdtidr", dec!(16333));
    let shown = |c: &Client| c.quotes["indodax:USDT-IDR"]["price"] == "16333";
    client.until(8 * SEC, "reconciled price", shown).await;
}

#[tokio::test]
async fn ac05b_planned_and_single_disconnects_are_invisible() {
    let rig = Rig::start(|c| {
        fast(c);
        for e in &mut c.exchanges {
            e.connection_lifetime = Duration::from_secs(2);
        }
    })
    .await;
    let mut client = rig.stream("markets=*").await;
    let before = rig.sim.connections("binance");
    for exchange in ["indodax", "binance", "tokocrypto"] {
        rig.sim.kill_one(exchange);
    }
    client.watch(2 * SEC).await;
    rig.sim.announce_shutdown_of_one("binance");
    client.watch(5 * SEC).await;
    for (market, history) in &client.history {
        assert_eq!(history, &["current"], "{market}");
    }
    let after = rig.sim.connections("binance");
    assert!(after.iter().all(|id| !before.contains(id)), "every connection was replaced");
    assert!((2..=4).contains(&after.len()), "old connections are closed: {after:?}");
}

#[tokio::test]
async fn ac06_ac08_outage_and_recovery_are_visible_to_customers_and_operators() {
    let rig = Rig::start(fast).await;
    let mut client = rig.stream("markets=*").await;
    rig.sim.refuse("tokocrypto", Some(503));
    rig.sim.kill_all("tokocrypto");
    client.until(2 * SEC, "stale", |c| c.status("tokocrypto:BTC-IDR") == "stale").await;
    assert_eq!(client.reason("tokocrypto:BTC-IDR"), "disconnected");
    client.until(6 * SEC, "unavailable", |c| c.status("tokocrypto:BTC-IDR") == "unavailable").await;

    rig.sim.trade("tokocrypto", "btcidr", dec!(1490000000));
    rig.sim.refuse("tokocrypto", None);
    let all_back = |c: &Client| c.exchanges["tokocrypto"]["status"] == "current";
    client.until(5 * SEC, "recovery", all_back).await;
    assert_eq!(client.quotes["tokocrypto:BTC-IDR"]["price"], "1490000000");
    assert_eq!(client.history["tokocrypto:BTC-IDR"], ["current", "stale", "unavailable", "current"]);

    let log = rig.ops_json("/ops/v1/events?scope=exchange&id=tokocrypto").await;
    let timeline: Vec<_> = log["events"].as_array().unwrap().iter().rev().collect();
    let to: Vec<_> = timeline.iter().map(|e| e["to_status"].as_str().unwrap()).collect();
    assert_eq!(to, ["current", "stale", "unavailable", "current"]);
    assert_eq!(timeline[1]["reason"], "disconnected");
    assert_eq!(timeline[3]["reason"], "recovered");
    assert!(timeline.iter().all(|e| e["at"].is_string()));
}

#[tokio::test]
async fn ac07_many_customers_get_the_same_state_as_the_rest_snapshot() {
    let rig = Rig::start(fast).await;
    let mut clients = Vec::new();
    for _ in 0..50 {
        clients.push(rig.stream("convert=IDR").await);
    }
    for i in 0..200u32 {
        for exchange in ["indodax", "binance", "tokocrypto"] {
            rig.sim.trade(exchange, "btcusdt", dec!(90000) + rust_decimal::Decimal::from(i));
            rig.sim.trade(exchange, "usdtidr", dec!(16000) + rust_decimal::Decimal::from(i % 7));
        }
        if i == 100 {
            rig.sim.kill_one("binance");
        }
        sleep(Duration::from_millis(5)).await;
    }
    sleep(Duration::from_millis(300)).await;
    let truth = rig.json("/v1/snapshot?convert=IDR").await;
    for client in &mut clients {
        client.watch(Duration::from_millis(20)).await;
        for quote in truth["quotes"].as_array().unwrap() {
            let mine = &client.quotes[quote["market"].as_str().unwrap()];
            for field in ["price", "version", "status"] {
                assert_eq!(mine[field], quote[field]);
            }
            for field in ["value", "status"] {
                assert_eq!(mine["converted"][field], quote["converted"][field]);
            }
        }
        assert_eq!(client.rate["value"], truth["rates"][0]["value"]);
    }
}

#[tokio::test]
async fn ac09_quiet_market_stays_current_without_new_trades() {
    let rig = Rig::start(fast).await;
    let mut client = rig.stream("markets=*").await;
    let before = client.quotes.clone();
    // Several unavailable thresholds long; only other markets' tickers flow.
    client.watch(9 * SEC).await;
    for (market, quote) in &client.quotes {
        assert_eq!(client.history[market], ["current"], "{market}");
        assert_eq!(quote["version"], before[market]["version"]);
    }
}

#[tokio::test]
async fn exchange_that_is_down_at_startup_does_not_block_readiness() {
    let sim = Sim::start("127.0.0.1:0".parse().unwrap()).await.unwrap();
    sim.refuse("indodax", Some(503));
    let config = config(&sim, |c| {
        fast(c);
        c.server.ready_after = 2 * SEC;
    });
    let rig = Rig::with(sim, config, None).await;
    assert_eq!(reqwest::get(format!("http://{}/readyz", rig.ops)).await.unwrap().status(), 503);
    rig.wait_ready().await;
    let client = rig.stream("markets=*").await;
    assert_eq!(client.status("indodax:BTC-IDR"), "unavailable");
    assert_eq!(client.reason("indodax:BTC-IDR"), "initializing");
    assert_eq!(client.status("binance:BTC-IDR"), "current");
}

#[tokio::test]
async fn rate_limit_response_pauses_connection_attempts() {
    let rig = Rig::start(fast).await;
    rig.sim.refuse("binance", Some(418));
    rig.sim.kill_all("binance");
    sleep(3 * SEC).await;
    let feeds = rig.ops_json("/ops/v1/feeds").await;
    let binance = feeds["limits"].as_array().unwrap().iter().find(|l| l["exchange"] == "binance").unwrap();
    assert!(binance["connect_cooldown_ms"].as_u64().unwrap() > 50_000, "{binance}");
    let used = 10_000 - binance["connect_budget_remaining"].as_u64().unwrap();
    assert!(used <= 4, "two initial connections plus at most one retry each, used {used}");
}

#[tokio::test]
async fn halted_pair_is_marked_and_others_continue() {
    let rig = Rig::start(|c| {
        fast(c);
        c.exchanges.iter_mut().for_each(|e| e.symbols_interval = Duration::from_millis(500));
    })
    .await;
    let mut client = rig.stream("markets=*").await;
    for exchange in ["indodax", "binance"] {
        rig.sim.halt(exchange, "btcidr", true);
        let market = format!("{exchange}:BTC-IDR");
        client.until(3 * SEC, "halt", |c| c.reason(&market) == "market_halted").await;
        assert_eq!(client.status(&market), "unavailable");
        assert_eq!(client.exchanges[exchange]["status"], "current");
        rig.sim.halt(exchange, "btcidr", false);
        client.until(3 * SEC, "resume", |c| c.status(&market) == "current").await;
    }
}

#[tokio::test]
async fn invalid_requests_get_problem_responses_before_any_stream_starts() {
    let rig = Rig::start(fast).await;
    for (path, status) in [
        ("/v1/stream?markets=binance:DOGE-IDR", 400),
        ("/v1/stream?convert=USD", 400),
        ("/v1/snapshot?markets=", 400),
        ("/v1/nothing", 404),
        ("/ops/v1/feeds", 404),
    ] {
        let response = rig.request(path).send().await.unwrap();
        assert_eq!(response.status(), status, "{path}");
        assert_eq!(response.headers()["content-type"], "application/problem+json", "{path}");
    }
    let foreign = rig.request("/v1/stream").header("Origin", "https://evil.example").send().await.unwrap();
    assert_eq!(foreign.status(), 403);
    let own = rig.request("/v1/stream").header("Origin", "http://localhost:5173").send().await.unwrap();
    assert_eq!(own.status(), 200);
    assert_eq!(own.headers()["access-control-allow-origin"], "http://localhost:5173");
}

#[tokio::test]
async fn authenticated_streams_are_capped_and_end_with_the_token() {
    const SECRET: &str = "integration-test-secret-0123456789";
    // SAFETY: the variable name is unique to this test.
    unsafe { std::env::set_var("ACCEPTANCE_JWT_SECRET", SECRET) };
    let rig = Rig::start(|c| {
        fast(c);
        c.auth = AuthConfig::Jwt { secret_env: "ACCEPTANCE_JWT_SECRET".into() };
        c.server.max_streams_per_user = 1;
    })
    .await;
    let token = |user: &str, secs: i64| {
        let claims = json!({"sub": user, "exp": chrono::Utc::now().timestamp() + secs});
        encode(&Header::default(), &claims, &EncodingKey::from_secret(SECRET.as_bytes())).unwrap()
    };
    let open = |token: String| rig.request("/v1/stream").bearer_auth(token).send();

    assert_eq!(rig.request("/v1/stream").send().await.unwrap().status(), 401);
    assert_eq!(rig.request("/v1/snapshot").send().await.unwrap().status(), 200, "snapshot is anonymous");

    let mut first = Client::open(open(token("budi", 3)).await.unwrap()).await;
    assert_eq!(open(token("budi", 60)).await.unwrap().status(), 429);
    assert_eq!(open(token("rina", 60)).await.unwrap().status(), 200);
    let last = loop {
        match first.next().await {
            Some((event, data)) if event == "error" => break data,
            Some(_) => {}
            None => panic!("stream closed without saying why"),
        }
    };
    assert_eq!(last["code"], "auth_expired");
    assert!(first.next().await.is_none());
    assert_eq!(open(token("budi", 60)).await.unwrap().status(), 200, "the slot was released");
}

#[tokio::test]
async fn shutdown_tells_customers_to_reconnect_and_exits() {
    let mut rig = Rig::start(fast).await;
    let mut client = rig.stream("markets=*").await;
    rig.stop.take().unwrap().send(()).unwrap();
    let mut events = Vec::new();
    while let Some((event, data)) = client.next().await {
        events.push((event, data));
    }
    let (event, data) = events.last().unwrap();
    assert_eq!(event, "reconnect");
    assert!(data["retry_after_ms"].as_u64().unwrap() <= 5_000);
    tokio::time::timeout(5 * SEC, rig.node).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn heartbeat_is_sent_when_nothing_changes() {
    let rig = Rig::start(|c| {
        fast(c);
        c.delivery.heartbeat_interval = Duration::from_millis(300);
    })
    .await;
    let mut client = rig.stream("markets=binance:BTC-IDR").await;
    let (event, data) = client.next().await.unwrap();
    assert_eq!(event, "heartbeat");
    assert!(data["server_time"].is_string());
}

#[tokio::test]
async fn thresholds_and_enabled_markets_reload_without_restart() {
    let path = std::env::temp_dir().join(format!("market-reload-{}.toml", std::process::id()));
    let sim = Sim::start("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let text = include_str!("../config/sim.toml")
        .replace("127.0.0.1:8091", &sim.addr.to_string())
        .replace("127.0.0.1:8090", "127.0.0.1:0")
        .replace("127.0.0.1:9090", "127.0.0.1:0");
    std::fs::write(&path, &text).unwrap();
    let config = market_data::config::Config::load(&path).unwrap();
    let rig = Rig::with(sim, config, Some(path.clone())).await;
    rig.wait_ready().await;
    let mut client = rig.stream("markets=*").await;

    sleep(SEC).await;
    std::fs::write(&path, text.replacen("symbol = \"btcidr\"", "symbol = \"btcidr\"\nenabled = false", 1)).unwrap();
    client.until(6 * SEC, "disabled", |c| c.reason("indodax:BTC-IDR") == "market_disabled").await;
    assert_eq!(client.exchanges["indodax"]["status"], "current");
    let log = rig.ops_json("/ops/v1/events?scope=node").await;
    assert_eq!(log["events"][0]["reason"], "config_changed");
    std::fs::remove_file(&path).unwrap();
}

#[tokio::test]
async fn client_that_stops_reading_is_disconnected_without_affecting_others() {
    let rig = Rig::start(|c| {
        fast(c);
        c.server.max_streams = 2;
        c.delivery.conflation_interval = Duration::from_millis(5);
        c.delivery.write_timeout = SEC;
    })
    .await;
    let mut healthy = rig.stream("convert=IDR").await;
    let stalled = tokio::net::TcpStream::connect(rig.public).await.unwrap();
    stalled.writable().await.unwrap();
    stalled.try_write(b"GET /v1/stream?convert=IDR HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.request("/v1/stream").send().await.unwrap().status(), 503, "both places are taken");

    let sim = rig.sim.clone();
    let trading = tokio::spawn(async move {
        for i in 0u32.. {
            for exchange in ["indodax", "binance", "tokocrypto"] {
                for symbol in ["btcidr", "btcusdt", "usdtidr"] {
                    sim.trade(exchange, symbol, rust_decimal::Decimal::from(i + 1));
                }
            }
            sleep(Duration::from_millis(4)).await;
        }
    });
    let start = Instant::now();
    loop {
        healthy.watch(Duration::from_millis(200)).await;
        if rig.request("/v1/stream").send().await.unwrap().status() == 200 {
            break;
        }
        assert!(start.elapsed() < 30 * SEC, "stalled client still holds its place");
    }
    trading.abort();
    healthy.until(SEC, "healthy client still served", |c| c.status("binance:BTC-IDR") == "current").await;
    drop(stalled);
}
