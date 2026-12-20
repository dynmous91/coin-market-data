//! Acceptance checks of the live view against simulated exchanges, with production limits.

mod support;

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use market_data::{
    app::Databases,
    feeds::{self, ExchangeApi},
    history::RecorderHandle,
    market::{Catalog, Market, Status},
};
use rust_decimal::Decimal;
use socket2::SockRef;
use support::{Exchanges, PAIRS, Service, eventually, find_quote, text};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

const DETECTION: Duration = Duration::from_secs(10);
const RECOVERY: Duration = Duration::from_secs(30);

async fn start() -> (Exchanges, Service, tempfile::TempDir) {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), Databases::default()).await;
    eventually("all nine quotations are current", DETECTION, || {
        service.all_current()
    })
    .await;
    (sims, service, dir)
}

#[tokio::test(flavor = "multi_thread")]
async fn ac01_snapshot_and_stream_show_all_quotations() {
    let (_sims, service, _dir) = start().await;
    let (status, body) = service.get("/v1/markets").await;
    assert_eq!(status, 200);
    assert_eq!(body["quotes"].as_array().unwrap().len(), 9);
    for exchange in ["indodax", "binance", "tokocrypto"] {
        for (pair, _, price) in PAIRS {
            let q = find_quote(&body, exchange, pair).unwrap();
            assert_eq!(text(&q["price"]), price);
            assert_eq!(q["priceType"], "last_trade");
            assert!(q["lastTradeAt"].is_string() && q["feedConfirmedAt"].is_string());
        }
    }
    let btc = &body["comparisons"][0];
    assert_eq!(
        (btc["asset"].as_str(), btc["available"].as_bool()),
        (Some("BTC"), Some(true))
    );

    let mut viewer = service.stream().await;
    let first = viewer.next().await;
    assert_eq!(first.name, "snapshot");
    assert_eq!(first.data["quotes"].as_array().unwrap().len(), 9);
    // Nothing changes, so the next event is a heartbeat after three seconds.
    let next = viewer.next().await;
    assert_eq!(next.name, "heartbeat");
    assert!(next.at - first.at < Duration::from_secs(4));
    service.app.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ac02_ac07_price_changes_reach_every_viewer_within_a_second() {
    let (sims, service, _dir) = start().await;
    let mut viewers = Vec::new();
    for _ in 0..20 {
        viewers.push(service.stream().await);
    }
    let mut delays = Vec::new();
    for i in 0..30 {
        let price = (871_000_100 + i).to_string();
        let sent = Instant::now();
        sims.indodax.trade("btcidr", &price, "0.1");
        for viewer in &mut viewers {
            let event = viewer
                .until("indodax", "BTC/IDR", |q| text(&q["price"]) == price)
                .await;
            delays.push(event.at - sent);
        }
        sleep(Duration::from_millis(37 * (i as u64 % 7))).await;
    }
    delays.sort();
    let p95 = delays[delays.len() * 95 / 100];
    println!("delivery p50 {:?}, p95 {p95:?}", delays[delays.len() / 2]);
    assert!(p95 < Duration::from_secs(1));
    service.app.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ac04_ac06_ac08_silent_exchange_is_isolated_and_recovers() {
    let (sims, service, _dir) = start().await;
    sims.binance.go_silent(true);
    let detected = eventually("binance turns stale", DETECTION, || async {
        service.statuses().await["binance"]
            .iter()
            .all(|s| s == "stale")
    })
    .await;
    println!("silence detected after {detected:?}");
    let statuses = service.statuses().await;
    assert!(statuses["indodax"].iter().all(|s| s == "current"));
    assert!(statuses["tokocrypto"].iter().all(|s| s == "current"));
    // The last price stays visible, but no longer counts.
    let quote = service.quote("binance", "BTC/IDR").await;
    assert_eq!(text(&quote["price"]), "871000000");
    assert_eq!(quote["comparable"], false);
    assert_eq!(quote["statusReason"], "connection_silent");

    eventually(
        "binance turns unavailable",
        Duration::from_secs(33),
        || async {
            service.statuses().await["binance"]
                .iter()
                .all(|s| s == "unavailable")
        },
    )
    .await;
    sims.binance.trade_unseen("btcidr", "872000000", "0.1");
    sims.binance.go_silent(false);
    let recovered = eventually("binance recovers", RECOVERY, || service.all_current()).await;
    println!("recovered after {recovered:?}");
    let quote = service.quote("binance", "BTC/IDR").await;
    assert_eq!(text(&quote["price"]), "872000000");

    // An operator can name the exchange, the cause, the start and the recovery.
    let ops = service.ops().await;
    let disruption = &ops["disruptions"][0];
    assert_eq!(disruption["exchange"], "binance");
    assert_eq!(disruption["cause"], "connection_silent");
    assert!(disruption["startedAt"].is_string() && disruption["endedAt"].is_string());
    assert_eq!(ops["disruptions"].as_array().unwrap().len(), 1);
    service.app.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ac05_dropped_subscription_is_noticed_and_repaired() {
    let (sims, service, _dir) = start().await;
    for (sim, name) in [(&sims.indodax, "indodax"), (&sims.tokocrypto, "tokocrypto")] {
        sim.drop_subscription("btcidr");
        // Indodax REST and stream trades can only be told apart by whole seconds.
        sleep(Duration::from_millis(1100)).await;
        sim.trade_unseen("btcidr", "873000000", "0.1");
        let mut viewer = service.stream().await;
        let started = Instant::now();
        let stale = viewer
            .until(name, "BTC/IDR", |q| q["status"] == "stale")
            .await;
        println!(
            "{name} dropped subscription detected after {:?}",
            stale.at - started
        );
        assert!(stale.at - started < DETECTION);
        let quote = find_quote(&stale.data, name, "BTC/IDR").unwrap();
        assert_eq!(quote["statusReason"], "subscription_silent");
        assert!(find_quote(&stale.data, name, "USDT/IDR").is_none_or(|q| q["status"] == "current"));
        viewer
            .until(name, "BTC/IDR", |q| {
                q["status"] == "current" && text(&q["price"]) == "873000000"
            })
            .await;
        // The renewed subscription delivers again.
        sim.trade("btcidr", "873000001", "0.1");
        viewer
            .until(name, "BTC/IDR", |q| text(&q["price"]) == "873000001")
            .await;
    }
    service.app.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn closed_connection_is_visible_at_once() {
    let (sims, service, _dir) = start().await;
    let mut viewer = service.stream().await;
    viewer.next().await;
    let started = Instant::now();
    sims.indodax.disconnect();
    let event = viewer
        .until("indodax", "BTC/IDR", |q| q["status"] == "stale")
        .await;
    assert!(event.at - started < Duration::from_secs(1));
    viewer
        .until("indodax", "BTC/IDR", |q| q["status"] == "current")
        .await;
    assert!(started.elapsed() < RECOVERY);
    service.app.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn implausible_price_is_shown_only_after_confirmation() {
    let (sims, service, _dir) = start().await;
    // A real crash: the stream and REST agree.
    sims.binance.trade("btcidr", "600000000", "0.1");
    eventually("the confirmed price is shown", DETECTION, || async {
        text(&service.quote("binance", "BTC/IDR").await["price"]) == "600000000"
    })
    .await;
    // A bad message: REST has a later trade at the normal price.
    let mut viewer = service.stream().await;
    sims.tokocrypto.trade("btcidr", "1", "0.1");
    sims.tokocrypto.trade_unseen("btcidr", "871000001", "0.1");
    viewer
        .until("tokocrypto", "BTC/IDR", |q| {
            assert_ne!(text(&q["price"]), "1");
            text(&q["price"]) == "871000001"
        })
        .await;
    service.app.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn live_prices_work_without_history_and_bad_requests_are_explained() {
    let (_sims, service, _dir) = start().await;
    let at = "/v1/history/at?exchange=indodax&pair=BTC/IDR&at=2026-12-19T00:00:00Z";
    let (status, body) = service.get(at).await;
    assert_eq!(
        (status, text(&body["error"]["code"])),
        (503, "history_unavailable".into())
    );
    assert!(service.all_current().await);
    let ready = format!("http://{}/readyz", service.app.private_addr);
    assert_eq!(service.http.get(ready).send().await.unwrap().status(), 200);
    service.app.stop().await;
}

/// What the service queues for a viewer that stops reading is what that viewer sees as old
/// prices afterwards, so it must be little.
#[tokio::test(flavor = "multi_thread")]
async fn slow_viewer_gets_a_fresh_snapshot_instead_of_a_long_backlog() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = sims.config(&dir);
    // Fast enough to fill the viewer's own receive buffer within seconds.
    config.market.publish_interval = Duration::from_millis(5);
    let service = Service::start(config, Databases::default()).await;
    eventually("all current", DETECTION, || service.all_current()).await;

    let mut viewer = TcpStream::connect(service.app.public_addr).await.unwrap();
    viewer
        .write_all(b"GET /v1/stream HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .unwrap();
    let trading = tokio::spawn({
        let sims = [
            sims.indodax.clone(),
            sims.binance.clone(),
            sims.tokocrypto.clone(),
        ];
        async move {
            for i in 0u64.. {
                for sim in &sims {
                    for (_, symbol, price) in PAIRS {
                        let price: Decimal = price.parse().unwrap();
                        sim.trade(symbol, &(price + Decimal::from(i % 10)).to_string(), "0.1");
                    }
                }
                sleep(Duration::from_millis(4)).await;
            }
        }
    });
    sleep(Duration::from_secs(8)).await;
    let own_buffer = SockRef::from(&viewer).recv_buffer_size().unwrap();

    // The first snapshot opens the stream; the second replaces everything that was missed.
    let mut received = Vec::new();
    let mut chunk = vec![0; 65_536];
    let backlog = loop {
        let n = timeout(DETECTION, viewer.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0, "disconnected although it read again in time");
        received.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&received);
        if let Some((at, _)) = text.match_indices("event: snapshot").nth(1) {
            break at;
        }
    };
    trading.abort();
    let queued = backlog.saturating_sub(own_buffer);
    println!("backlog {backlog} bytes, of which {own_buffer} fit in the viewer's buffer");
    // Linux fills a whole segment, up to 64 KB, before it applies the limit of 16 KB.
    let system = if cfg!(target_os = "linux") { 64 } else { 16 };
    // Up to 16 messages also wait in the HTTP layer.
    let allowed = (system + 94) * 1024;
    assert!(queued < allowed, "the service queued {queued} bytes");
    service.app.stop().await;
}

/// An exchange that cannot be reached from the start must not hold back the others.
#[tokio::test(flavor = "multi_thread")]
async fn unreachable_exchange_does_not_hold_back_the_others() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = sims.config(&dir);
    config.exchanges[2].ws_url = "ws://127.0.0.1:9/ws".into();
    config.exchanges[2].rest_url = "http://127.0.0.1:9".into();
    let service = Service::start(config, Databases::default()).await;
    eventually("the others are current", DETECTION, || async {
        let statuses = service.statuses().await;
        ["indodax", "binance"]
            .iter()
            .all(|e| statuses[*e].iter().all(|s| s == "current"))
    })
    .await;
    let missing = service.quote("tokocrypto", "BTC/IDR").await;
    assert_eq!(missing["status"], "unavailable");
    assert!(missing["price"].is_null() && missing["idr"].is_null());
    let (_, body) = service.get("/v1/markets").await;
    assert_eq!(body["comparisons"][0]["available"], true);
    let ready = format!("http://{}/readyz", service.app.private_addr);
    assert_eq!(service.http.get(ready).send().await.unwrap().status(), 200);
    service.app.stop().await;
}

/// Binance closes every connection after 24 hours, so the service replaces it beforehand.
#[tokio::test(flavor = "multi_thread")]
async fn planned_reconnection_is_invisible_to_customers() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = sims.config(&dir);
    config.exchanges[1].rotate_after_ms = Some(1000);
    let service = Service::start(config, Databases::default()).await;
    eventually("all current", DETECTION, || service.all_current()).await;
    let mut viewer = service.stream().await;
    let started = Instant::now();
    let mut last = 0;
    while started.elapsed() < Duration::from_secs(6) {
        last += 1;
        let price = (871_000_000 + last).to_string();
        sims.binance.trade("btcidr", &price, "0.1");
        viewer
            .until("binance", "BTC/IDR", |q| {
                assert_eq!(q["status"], "current");
                text(&q["price"]) == price
            })
            .await;
    }
    assert!(sims.binance.connections() >= 3, "connections were replaced");
    let ops = service.ops().await;
    assert_eq!(ops["disruptions"].as_array().unwrap().len(), 0);
    service.app.stop().await;
}

/// Two clocks watch for silence. When only the market's own one has run out, the connection
/// survives, and its prices must still become current again.
#[tokio::test]
async fn a_pause_that_the_connection_survives_does_not_leave_prices_stale() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let config = sims.config(&dir);
    let catalog = Arc::new(Catalog::from_config(&config));
    let (status_log, _statuses) = mpsc::unbounded_channel();
    let market = Arc::new(Market::new(
        catalog.clone(),
        config.market.clone(),
        config.feeds.silence_timeout,
        status_log,
        Utc::now(),
    ));
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let http = reqwest::Client::new();
    let apis: Vec<_> = config
        .exchanges
        .iter()
        .map(|e| Arc::new(ExchangeApi::new(e, http.clone())))
        .collect();
    let (mut tasks, cancel) = (JoinSet::new(), CancellationToken::new());
    let recorder = RecorderHandle::disabled();
    feeds::spawn_all(&mut tasks, &config, &apis, &market, &recorder, &cancel);
    let all = async |status| catalog.iter().all(|(q, _)| market.status(q) == status);
    eventually("all current", DETECTION, || all(Status::Current)).await;
    let connections = || [&sims.indodax, &sims.binance, &sims.tokocrypto].map(|s| s.connections());
    let before = connections();

    // What the market's clock does when a pause ends just before the feed's own clock runs out.
    market.evaluate(Utc::now() + config.feeds.silence_timeout + Duration::from_secs(1));
    assert!(all(Status::Stale).await);
    eventually("all current again", DETECTION, || all(Status::Current)).await;
    assert_eq!(connections(), before, "nothing had to reconnect");
    cancel.cancel();
}
