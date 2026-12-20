//! Recording, repair and lookup against a real PostgreSQL server.
//!
//! Needs `DATABASE_URL`; each test gets its own temporary database.

mod support;

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use market_data::{
    app::Databases,
    config::Config,
    history::{
        Detail, Doubt, Entry, History, HistoryError, HistoryStore, Interval, PeriodQuery,
        SecondRecord,
    },
    market::{Catalog, RateIssue},
};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{ConnectOptions, PgPool};
use support::{
    Exchanges, PAIRS, Service, eventually,
    exchange::{Bar, SimTrade, bars},
    text,
};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    time::sleep,
};

const LIMIT: Duration = Duration::from_secs(60);
const INDODAX_BTCIDR: i16 = 1;
const BINANCE_BTCUSDT: i16 = 5;
const BINANCE_USDTIDR: i16 = 6;

fn at(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

/// A moment in the current month, which always has a partition.
fn this_month(second: i64) -> DateTime<Utc> {
    let start = Utc::now().format("%Y-%m-01T00:00:00Z").to_string();
    at(&start) + TimeDelta::seconds(second)
}

fn price(quotation: i16, second: DateTime<Utc>, price: &str, trades: i32) -> Entry {
    let price: Decimal = price.parse().unwrap();
    Entry::Price(SecondRecord {
        quotation,
        second,
        open: price,
        high: price,
        low: price,
        close: price,
        volume: trades.into(),
        trades,
    })
}

fn resumed(quotation: i16, at: DateTime<Utc>) -> Entry {
    Entry::Resumed { quotation, at }
}

fn through(quotation: i16, at: DateTime<Utc>) -> Entry {
    Entry::Through { quotation, at }
}

async fn history(pool: &PgPool) -> (HistoryStore, History, Arc<Catalog>) {
    let config = Config::parse(include_str!("../config/default.toml")).unwrap();
    let catalog = Arc::new(Catalog::from_config(&config));
    let store = HistoryStore::new(pool.clone(), catalog.clone());
    store.prepare().await.unwrap();
    let history = History::new(pool.clone(), catalog.clone(), config.market.max_rate_age);
    (store, history, catalog)
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(pool).await.unwrap();
    n
}

#[sqlx::test]
async fn ac13_past_prices_are_exact_before_on_and_between_trades(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("indodax", "BTC/IDR").unwrap();
    let t = this_month;
    store
        .apply(vec![
            resumed(INDODAX_BTCIDR, t(0)),
            price(INDODAX_BTCIDR, t(10), "871000000", 1),
            price(INDODAX_BTCIDR, t(20), "872000000.5", 2),
            through(INDODAX_BTCIDR, t(100)),
        ])
        .await
        .unwrap();
    let ask = async |s: i64| history.price_at(q, t(s), t(1000)).await;

    let before = ask(5).await.unwrap();
    assert_eq!((before.price, before.certain), (None, true));
    for (asked, expected, traded) in [
        (10, "871000000", 10),
        (19, "871000000", 10),
        (20, "872000000.5", 20),
        (99, "872000000.5", 20),
    ] {
        let found = ask(asked).await.unwrap();
        assert_eq!(found.price.as_deref(), Some(expected), "at {asked}");
        assert_eq!(found.price_at, Some(t(traded)));
        assert!(found.certain);
    }
    assert_eq!(
        ask(20).await.unwrap().idr.value.as_deref(),
        Some("872000001")
    );

    let late = ask(100).await.unwrap();
    assert_eq!(
        (late.certain, late.reason),
        (false, Some(Doubt::RecordingInterrupted))
    );
    assert!(matches!(ask(-1).await, Err(HistoryError::BeforeRecording(Some(s))) if s == t(0)));
    assert!(matches!(ask(1001).await, Err(HistoryError::Invalid(_))));
}

#[sqlx::test]
async fn records_are_idempotent_and_never_replaced_by_less_complete_ones(pool: PgPool) {
    let (store, _, _) = history(&pool).await;
    let t = this_month;
    let batch = vec![
        resumed(INDODAX_BTCIDR, t(0)),
        price(INDODAX_BTCIDR, t(59), "10", 1),
        price(INDODAX_BTCIDR, t(59), "11", 3), // corrected by a late trade
        price(INDODAX_BTCIDR, t(60), "20", 1),
        resumed(INDODAX_BTCIDR, t(500)),
        through(INDODAX_BTCIDR, t(600)),
    ];
    store.apply(batch.clone()).await.unwrap();
    store.apply(batch).await.unwrap();
    store
        .apply(vec![price(INDODAX_BTCIDR, t(59), "99", 2)])
        .await
        .unwrap();

    let rows: Vec<(DateTime<Utc>, Decimal, i32)> =
        sqlx::query_as("SELECT second, close, trade_count FROM price_1s ORDER BY second")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [(t(59), 11.into(), 3), (t(60), 20.into(), 1)]);
    assert_eq!(count(&pool, "SELECT count(*) FROM recording_gap").await, 1);
    let (open, close, trades): (Decimal, Decimal, i32) =
        sqlx::query_as("SELECT open, close, trade_count FROM price_1d")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((open, close, trades), (11.into(), 20.into(), 4));
    assert_eq!(count(&pool, "SELECT count(*) FROM price_1m").await, 2);
}

#[sqlx::test]
async fn gaps_make_answers_uncertain_and_cut_conversion(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("binance", "BTC/USDT").unwrap();
    let t = this_month;
    let mut entries = vec![
        resumed(BINANCE_BTCUSDT, t(0)),
        resumed(BINANCE_USDTIDR, t(0)),
        price(BINANCE_BTCUSDT, t(10), "47185.94", 5),
        price(BINANCE_USDTIDR, t(5), "18470", 1),
        price(BINANCE_BTCUSDT, t(200), "47000", 5),
        price(BINANCE_BTCUSDT, t(400), "47100", 5),
        through(BINANCE_BTCUSDT, t(1000)),
        through(BINANCE_USDTIDR, t(1000)),
    ];
    entries.push(Entry::Gap {
        quotation: BINANCE_BTCUSDT,
        from: t(50),
        to: t(60),
        reason: "test".into(),
    });
    store.apply(entries).await.unwrap();

    let now = t(1000);
    let certain = history.price_at(q, t(49), now).await.unwrap();
    assert!(certain.certain);
    assert_eq!(certain.idr.value.as_deref(), Some("871524312"));
    assert_eq!(certain.idr.rate_at, Some(t(5)));
    let doubtful = history.price_at(q, t(55), now).await.unwrap();
    assert_eq!(
        (doubtful.certain, doubtful.reason),
        (false, Some(Doubt::RecordingGap))
    );
    assert!(history.price_at(q, t(200), now).await.unwrap().certain);
    let old_rate = history.price_at(q, t(400), now).await.unwrap();
    assert_eq!(old_rate.price.as_deref(), Some("47100"));
    assert_eq!(
        (old_rate.idr.value, old_rate.idr.reason),
        (None, Some(RateIssue::RateTooOld))
    );

    let query = |interval, in_idr| PeriodQuery {
        from: t(0),
        to: t(600),
        interval,
        in_idr,
    };
    let period = history
        .period(q, query(Interval::Second, true), now)
        .await
        .unwrap();
    let body = serde_json::to_value(&period).unwrap();
    assert_eq!(body["points"][0]["close"], "871524312");
    assert!(body["points"][0].get("high").is_none());
    assert_eq!(body["points"][2]["close"], Value::Null);
    assert_eq!(body["gaps"][0]["state"], "open");
    let original = history
        .period(q, query(Interval::Minute, false), now)
        .await
        .unwrap();
    let body = serde_json::to_value(&original).unwrap();
    assert_eq!(body["points"].as_array().unwrap().len(), 3);
    assert_eq!(body["points"][0]["high"], "47185.94");
}

/// Recording is interrupted, so the time since it stopped is an open gap. The future is not.
#[sqlx::test]
async fn a_future_period_is_empty_and_never_a_gap(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("indodax", "BTC/IDR").unwrap();
    let t = this_month;
    store
        .apply(vec![
            resumed(INDODAX_BTCIDR, t(0)),
            price(INDODAX_BTCIDR, t(10), "871000000", 1),
            through(INDODAX_BTCIDR, t(100)),
        ])
        .await
        .unwrap();
    let ask = async |from, to| {
        let query = PeriodQuery {
            from: t(from),
            to: t(to),
            interval: Interval::Second,
            in_idr: false,
        };
        let period = history.period(q, query, t(1000)).await.unwrap();
        let gaps: Vec<_> = period.gaps.iter().map(|g| (g.from, g.to)).collect();
        (period.points.len(), gaps)
    };
    assert_eq!(ask(0, 2000).await, (1, vec![(t(100), t(1000))]));
    assert_eq!(ask(1000, 2000).await, (0, vec![]));
    assert_eq!(ask(1500, 2000).await, (0, vec![]));
}

#[sqlx::test]
async fn long_periods_continue_where_they_stopped_across_months(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("indodax", "BTC/IDR").unwrap();
    // 1,500 seconds around the start of this month, so two partitions are involved.
    let t = this_month;
    let mut entries = vec![resumed(INDODAX_BTCIDR, t(-750))];
    entries.extend((-750..750).map(|s| price(INDODAX_BTCIDR, t(s), &(s + 1000).to_string(), 1)));
    entries.push(through(INDODAX_BTCIDR, t(750)));
    store.apply(entries).await.unwrap();

    let mut from = t(-750);
    let mut seen = Vec::new();
    loop {
        let query = PeriodQuery {
            from,
            to: t(750),
            interval: Interval::Second,
            in_idr: false,
        };
        let page = history.period(q, query, t(751)).await.unwrap();
        assert!(page.points.len() <= 1000);
        let body = serde_json::to_value(&page).unwrap();
        for p in body["points"].as_array().unwrap() {
            seen.push(text(&p["close"]).parse::<i64>().unwrap());
        }
        match page.next_from {
            Some(next) => from = next,
            None => break,
        }
    }
    assert_eq!(seen, (250..1750).collect::<Vec<_>>());
}

#[sqlx::test]
async fn accounts_have_only_the_permissions_they_need(pool: PgPool) {
    history(&pool).await;
    let allowed = async |role: &str, sql: &str| {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(&format!("SET LOCAL ROLE {role}"))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query(sql).execute(&mut *tx).await.is_ok()
    };
    let (recorder, reader) = ("market_recorder", "market_history_reader");
    assert!(allowed(recorder, "SELECT ensure_price_partitions(3)").await);
    assert!(allowed(recorder, "UPDATE quotation SET recorded_through = now()").await);
    assert!(!allowed(recorder, "DELETE FROM price_1s").await);
    assert!(!allowed(recorder, "TRUNCATE price_1s").await);
    assert!(allowed(reader, "SELECT * FROM price_1s").await);
    assert!(!allowed(reader, "UPDATE quotation SET recorded_through = now()").await);
    assert!(!allowed(reader, "DELETE FROM price_1d").await);
}

/// Random-looking but reproducible trades in every pair of every exchange.
async fn trade_for(sims: &Exchanges, seconds: u64, seen: bool) {
    for i in 0..seconds * 10 {
        for sim in [&sims.indodax, &sims.binance, &sims.tokocrypto] {
            for (n, (_, symbol, base)) in PAIRS.iter().enumerate() {
                if (i + n as u64) % 4 == 0 {
                    let base: Decimal = base.parse().unwrap();
                    let price = base + Decimal::from((i * 7919 + n as u64) % 97);
                    if seen {
                        sim.trade(symbol, &price.to_string(), "0.01");
                    } else {
                        sim.trade_unseen(symbol, &price.to_string(), "0.01");
                    }
                }
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
}

async fn recorded(pool: &PgPool, quotation: i16) -> BTreeMap<i64, Bar> {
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
        "SELECT second, open, high, low, close, base_volume, trade_count FROM price_1s p
         JOIN quotation q ON q.id = quotation_id AND second >= recording_started_at
         WHERE quotation_id = $1",
    )
    .bind(quotation)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter()
        .map(|r| (r.0.timestamp(), (r.1, r.2, r.3, r.4, r.5, r.6)))
        .collect()
}

/// Every trade since recording began must be in the history exactly once.
async fn assert_history_is_complete(pool: &PgPool, sims: &Exchanges) {
    let exchanges = [&sims.indodax, &sims.binance, &sims.tokocrypto];
    for (e, sim) in exchanges.into_iter().enumerate() {
        for (p, (pair, symbol, _)) in PAIRS.iter().enumerate() {
            let quotation = (e * 3 + p + 1) as i16;
            let (started,): (DateTime<Utc>,) =
                sqlx::query_as("SELECT recording_started_at FROM quotation WHERE id = $1")
                    .bind(quotation)
                    .fetch_one(pool)
                    .await
                    .unwrap();
            let trades: Vec<SimTrade> = sim
                .trades(symbol)
                .into_iter()
                .filter(|t| t.time >= started)
                .collect();
            let expected = bars(&trades, 1);
            assert!(!expected.is_empty());
            assert_eq!(
                recorded(pool, quotation).await,
                expected,
                "exchange {e} {pair}"
            );
        }
    }
}

async fn wait_until_stored(pool: &PgPool, after: DateTime<Utc>) {
    eventually("recording catches up and gaps are repaired", LIMIT, || async {
        let behind: (i64,) =
            sqlx::query_as("SELECT count(*) FROM quotation WHERE recorded_through IS NULL OR recorded_through < $1")
                .bind(after)
                .fetch_one(pool)
                .await
                .unwrap();
        behind.0 == 0
            && count(pool, "SELECT count(*) FROM recording_gap WHERE state = 'open'").await == 0
    })
    .await;
}

fn url(pool: &PgPool) -> String {
    pool.connect_options().to_url_lossy().to_string()
}

fn databases(url: String) -> Databases {
    Databases {
        recorder: Some(url.clone()),
        history: Some(url),
    }
}

#[sqlx::test]
async fn ac14_everything_missed_while_stopped_is_repaired(pool: PgPool) {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 6, true).await;
    service.app.stop().await;
    assert!(count(&pool, "SELECT count(*) FROM price_1s").await > 0);

    trade_for(&sims, 5, false).await;
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 3, true).await;
    // A connection lost for a moment, with trades meanwhile.
    for sim in [&sims.indodax, &sims.binance, &sims.tokocrypto] {
        sim.disconnect();
    }
    trade_for(&sims, 1, false).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 2, true).await;

    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    let gaps = "SELECT count(*) FROM recording_gap WHERE repaired_detail = 'second'";
    assert!(count(&pool, gaps).await >= 18);
    let statuses = "SELECT count(*) FROM status_period WHERE ended_at IS NULL";
    assert_eq!(count(&pool, statuses).await, 9);

    let (status, body) = service
        .get(&format!(
            "/v1/history/at?exchange=binance&pair=BTC/IDR&at={}",
            (Utc::now() - TimeDelta::seconds(8)).format("%Y-%m-%dT%H:%M:%SZ")
        ))
        .await;
    assert_eq!(
        (status, body["certain"].as_bool()),
        (200, Some(true)),
        "{body}"
    );
    service.app.stop().await;
}

/// Replayed Indodax messages fill the interruption without needing a repair.
#[sqlx::test]
async fn indodax_replay_leaves_no_gap(pool: PgPool) {
    let sims = Exchanges::start().await;
    sims.indodax.allow_recovery(true);
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 4, true).await;
    sims.indodax.disconnect();
    // All of these fall before the earliest reconnection (0.5 s). Any later, and they would
    // be lost on the new subscription, which is rightly recorded as a gap.
    for (_, symbol, base) in PAIRS {
        for _ in 0..3 {
            sims.indodax.trade_unseen(symbol, base, "0.01");
        }
    }
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 2, true).await;
    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    let gaps: Vec<(i16, String, DateTime<Utc>, DateTime<Utc>)> = sqlx::query_as(
        "SELECT quotation_id, reason, started_at, ended_at FROM recording_gap
         WHERE quotation_id <= 3",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(gaps.is_empty(), "{gaps:?}");
    service.app.stop().await;
}

/// A gap older than Indodax's recent trades is restored by the minute and says so.
#[sqlx::test]
async fn ac14_long_indodax_gap_is_labelled_with_minute_detail(pool: PgPool) {
    let sims = Exchanges::start().await;
    let (store, history, catalog) = history(&pool).await;
    let now = Utc::now();
    let started = now - TimeDelta::minutes(30);
    // Trades every 2 s for 30 minutes: only the last 500 remain available one by one.
    for s in 0..900 {
        let price = (871_000_000 + s).to_string();
        sims.indodax.trade_past(
            "btcidr",
            &price,
            "0.01",
            started + TimeDelta::seconds(s * 2),
        );
    }
    store
        .apply(vec![resumed(INDODAX_BTCIDR, started)])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    wait_until_stored(&pool, now).await;

    let details: Vec<(String,)> = sqlx::query_as(
        "SELECT repaired_detail FROM recording_gap WHERE quotation_id = 1 AND reason = 'not_recording'
         ORDER BY started_at",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(details, [("minute".into(),), ("second".into(),)]);

    let q = catalog.find("indodax", "BTC/IDR").unwrap();
    let asked = started + TimeDelta::minutes(5);
    let found = history.price_at(q, asked, Utc::now()).await.unwrap();
    assert_eq!(found.detail, Some(Detail::Minute));
    let recent = history
        .price_at(q, now - TimeDelta::minutes(5), Utc::now())
        .await
        .unwrap();
    assert_eq!(
        (recent.detail, recent.certain),
        (Some(Detail::Second), true)
    );
    let query = PeriodQuery {
        from: started,
        to: now,
        interval: Interval::Minute,
        in_idr: false,
    };
    let body = serde_json::to_value(history.period(q, query, now).await.unwrap()).unwrap();
    let points = body["points"].as_array().unwrap();
    assert!(points.len() >= 30);
    assert_eq!(points[3]["detail"], "minute");
    assert_eq!(points[3]["trades"], Value::Null);
    assert_eq!(points[points.len() - 3]["detail"], "second");
    service.app.stop().await;
}

/// Forwards connections to PostgreSQL until told to stop.
async fn breakable_database(pool: &PgPool) -> (String, Arc<AtomicBool>) {
    let options = pool.connect_options();
    let target = format!("{}:{}", options.get_host(), options.get_port());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: SocketAddr = listener.local_addr().unwrap();
    let up = Arc::new(AtomicBool::new(true));
    let state = up.clone();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let (target, state) = (target.clone(), state.clone());
            tokio::spawn(async move {
                if !state.load(Ordering::Relaxed) {
                    return;
                }
                let mut server = TcpStream::connect(target).await.unwrap();
                let broken = async {
                    while state.load(Ordering::Relaxed) {
                        sleep(Duration::from_millis(20)).await;
                    }
                };
                tokio::select! {
                    _ = copy_bidirectional(&mut client, &mut server) => {}
                    () = broken => {}
                }
            });
        }
    });
    let through_proxy = (*options).clone().host("127.0.0.1").port(address.port());
    (through_proxy.to_url_lossy().to_string(), up)
}

#[sqlx::test]
async fn ac15_database_outage_loses_and_duplicates_nothing(pool: PgPool) {
    let (url, up) = breakable_database(&pool).await;
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url)).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 4, true).await;

    up.store(false, Ordering::Relaxed);
    trade_for(&sims, 8, true).await;
    assert!(
        service.all_current().await,
        "live prices must not depend on the database"
    );
    let at = "/v1/history/at?exchange=indodax&pair=BTC/IDR&at=2026-12-19T00:00:00Z";
    assert_eq!(service.get(at).await.0, 503);
    let queued = service.ops().await["recording"]["queueBytes"].as_u64();
    assert!(queued.unwrap() > 1000);
    // The outage outlasts a restart.
    service.app.stop().await;
    let (restored, _up) = breakable_database(&pool).await;
    let service = Service::start(sims.config(&dir), databases(restored)).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 2, true).await;

    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    service.app.stop().await;
}

async fn role(service: &Service) -> String {
    text(&service.ops().await["recording"]["role"])
}

/// Two copies may run at once, for example while a new version replaces the old one.
#[sqlx::test]
async fn overlapping_copies_hand_over_recording_without_a_gap(pool: PgPool) {
    let sims = Exchanges::start().await;
    let (first_dir, second_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let first = Service::start(sims.config(&first_dir), databases(url(&pool))).await;
    eventually("first records", LIMIT, || async {
        role(&first).await == "recording"
    })
    .await;
    let second = Service::start(sims.config(&second_dir), databases(url(&pool))).await;
    eventually("both current", LIMIT, || async {
        first.all_current().await && second.all_current().await
    })
    .await;
    trade_for(&sims, 5, true).await;
    assert_eq!(role(&second).await, "waiting");
    first.app.stop().await;
    eventually("second records", LIMIT, || async {
        role(&second).await == "recording"
    })
    .await;
    trade_for(&sims, 3, true).await;

    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    assert_eq!(count(&pool, "SELECT count(*) FROM recording_gap").await, 0);
    second.app.stop().await;
}

/// A copy that stood by for long stores nothing, then takes over and repairs what is missing.
#[sqlx::test]
async fn standby_copy_takes_over_and_repairs_the_interruption(pool: PgPool) {
    let sims = Exchanges::start().await;
    let (first_dir, second_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let first = Service::start(sims.config(&first_dir), databases(url(&pool))).await;
    eventually("first records", LIMIT, || async {
        role(&first).await == "recording"
    })
    .await;
    let second = Service::start(sims.config(&second_dir), databases(url(&pool))).await;
    eventually("second stands by", LIMIT, || async {
        role(&second).await == "standby"
    })
    .await;
    trade_for(&sims, 3, true).await;
    assert!(
        second.all_current().await,
        "standing by must not affect live prices"
    );
    assert_eq!(second.ops().await["recording"]["queueBytes"], 0);

    first.app.stop().await;
    trade_for(&sims, 4, true).await;
    eventually("second records", LIMIT, || async {
        role(&second).await == "recording"
    })
    .await;
    trade_for(&sims, 3, true).await;

    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    second.app.stop().await;
}

/// Losing the lock's connection must not lose records or stop recording for good.
#[sqlx::test]
async fn recording_survives_a_broken_lock_connection(pool: PgPool) {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("recording", LIMIT, || async {
        role(&service).await == "recording"
    })
    .await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 3, true).await;
    let kill = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
                WHERE application_name = 'market-recorder' AND datname = current_database()";
    assert_eq!(count(&pool, kill).await, 1);
    trade_for(&sims, 4, true).await;
    eventually("recording again", LIMIT, || async {
        role(&service).await == "recording"
    })
    .await;
    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    assert_eq!(count(&pool, "SELECT count(*) FROM recording_gap").await, 0);
    service.app.stop().await;
}

/// A trade dated 1970 fits nowhere in the history and must not stop the trades after it.
#[sqlx::test]
async fn a_trade_with_an_absurd_date_does_not_block_recording(pool: PgPool) {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 2, true).await;
    for sim in [&sims.indodax, &sims.binance, &sims.tokocrypto] {
        sim.trade_dated("btcidr", "871000000", "0.01", DateTime::UNIX_EPOCH);
    }
    trade_for(&sims, 3, true).await;
    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    let ancient = "SELECT count(*) FROM recording_gap WHERE started_at < now() - interval '1 day'";
    assert_eq!(count(&pool, ancient).await, 0);
    service.app.stop().await;
}

/// Messages lost on a connection that stays up must be noticed and refilled.
#[sqlx::test]
async fn ac05_skipped_messages_are_noticed_and_refilled(pool: PgPool) {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), databases(url(&pool))).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    trade_for(&sims, 3, true).await;
    for sim in [&sims.indodax, &sims.binance, &sims.tokocrypto] {
        sim.trade_unseen("btcidr", "869000000", "0.01");
        sim.trade("btcidr", "871000007", "0.01");
    }
    eventually("the latest price is shown", LIMIT, || async {
        text(&service.quote("indodax", "BTC/IDR").await["price"]) == "871000007"
    })
    .await;
    trade_for(&sims, 2, true).await;
    wait_until_stored(&pool, Utc::now()).await;
    assert_history_is_complete(&pool, &sims).await;
    let noticed = "SELECT count(DISTINCT quotation_id) FROM recording_gap
                   WHERE reason = 'missed_trades' AND state = 'repaired'";
    assert_eq!(count(&pool, noticed).await, 3);
    service.app.stop().await;
}

/// Summaries must agree with the seconds they summarise, and `to` is excluded.
#[sqlx::test]
async fn hour_and_day_summaries_match_their_seconds(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("indodax", "BTC/IDR").unwrap();
    let t = this_month;
    let mut entries = vec![resumed(INDODAX_BTCIDR, t(0))];
    for (second, p) in [
        (3599, "100"),
        (3600, "105"),
        (5000, "90"),
        (7199, "103"),
        (7200, "110"),
        (86_399, "120"),
        (86_400, "999"),
    ] {
        entries.push(price(INDODAX_BTCIDR, t(second), p, 2));
    }
    entries.push(through(INDODAX_BTCIDR, t(90_000)));
    store.apply(entries).await.unwrap();

    let bars = async |interval, from, to| {
        let query = PeriodQuery {
            from: t(from),
            to: t(to),
            interval,
            in_idr: false,
        };
        let period = history.period(q, query, t(90_000)).await.unwrap();
        let body = serde_json::to_value(&period).unwrap();
        let points = body["points"].as_array().unwrap().clone();
        let field = |p: &Value, name: &str| text(&p[name]);
        points
            .iter()
            .map(|p| {
                let [o, h, l, c] = ["open", "high", "low", "close"].map(|n| field(p, n));
                (format!("{o} {h} {l} {c}"), p["trades"].as_i64().unwrap())
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        bars(Interval::Hour, 3600, 7200).await,
        [("105 105 90 103".into(), 6)]
    );
    assert_eq!(
        bars(Interval::Day, 0, 86_400).await,
        [("100 120 90 120".into(), 12)]
    );
    assert_eq!(bars(Interval::Second, 3600, 7199).await.len(), 2);
}

/// The price pair is recorded normally; only its rate stopped. A converted chart must be as
/// careful as a single lookup.
#[sqlx::test]
async fn an_interrupted_rate_is_not_used_in_a_converted_period(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("binance", "BTC/USDT").unwrap();
    let t = this_month;
    store
        .apply(vec![
            resumed(BINANCE_BTCUSDT, t(0)),
            resumed(BINANCE_USDTIDR, t(0)),
            price(BINANCE_USDTIDR, t(5), "18470", 1),
            price(BINANCE_BTCUSDT, t(10), "47185.94", 5),
            price(BINANCE_BTCUSDT, t(100), "47100", 5),
            through(BINANCE_USDTIDR, t(50)),
            through(BINANCE_BTCUSDT, t(200)),
        ])
        .await
        .unwrap();
    let ask = async |now| {
        let query = PeriodQuery {
            from: t(0),
            to: t(150),
            interval: Interval::Second,
            in_idr: true,
        };
        let period = history.period(q, query, now).await.unwrap();
        serde_json::to_value(period).unwrap()["points"].clone()
    };

    let points = ask(t(200)).await;
    assert_eq!(points[0]["close"], "871524312");
    assert_eq!(points[1]["close"], Value::Null);
    assert_eq!(points[1]["reason"], "rate_uncertain");
    let single = history.price_at(q, t(100), t(200)).await.unwrap();
    assert_eq!(single.idr.reason, Some(RateIssue::RateUncertain));

    // A few seconds behind is normal, so the newest point keeps its value.
    assert_eq!(ask(t(60)).await[1]["close"], "869937000");
}

#[sqlx::test]
async fn more_gaps_than_fit_in_an_answer_are_joined_not_dropped(pool: PgPool) {
    let (store, history, catalog) = history(&pool).await;
    let q = catalog.find("indodax", "BTC/IDR").unwrap();
    let t = this_month;
    let mut entries = vec![
        resumed(INDODAX_BTCIDR, t(0)),
        price(INDODAX_BTCIDR, t(1), "871000000", 1),
    ];
    let starts = (0..1200).map(|i| 10 + i * 10);
    entries.extend(starts.clone().map(|s| Entry::Gap {
        quotation: INDODAX_BTCIDR,
        from: t(s),
        to: t(s + 2),
        reason: "test".into(),
    }));
    entries.push(through(INDODAX_BTCIDR, t(20_000)));
    store.apply(entries).await.unwrap();

    let query = PeriodQuery {
        from: t(0),
        to: t(15_000),
        interval: Interval::Minute,
        in_idr: false,
    };
    let gaps = history.period(q, query, t(20_000)).await.unwrap().gaps;
    assert_eq!(gaps.len(), 1000);
    for start in starts {
        assert!(
            gaps.iter()
                .any(|g| g.from <= t(start) && g.to >= t(start + 2)),
            "the gap at {start} is missing"
        );
    }
    assert_eq!(gaps[998].to, t(9_992));
    assert_eq!(gaps[999].to, t(12_002));
}
