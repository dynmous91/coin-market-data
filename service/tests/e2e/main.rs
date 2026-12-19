//! The environment for the browser tests in `../qa`.
//!
//! Runs the real service, page and PostgreSQL against simulated exchanges. The browser uses a
//! fixed page address; tests make things happen through a separate control address. Every
//! test starts with `POST /reset`, which replaces the service, the exchanges and the database.
//!
//! Needs `DATABASE_URL`. Listens on loopback only.

#[path = "../support/mod.rs"]
mod support;

mod wire;

use std::{env, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use chrono::{DateTime, TimeDelta, Utc};
use market_data::{
    app::Databases,
    config::Config,
    history::{Entry, HistoryStore, SecondRecord},
    market::Catalog,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{ConnectOptions, Connection, PgConnection, PgPool, postgres::PgConnectOptions};
use support::{
    Exchanges, PAIRS, Service, eventually,
    exchange::{Kind, SimulatedExchange},
};
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::Mutex};
use wire::{Network, Wire};

const DATABASE: &str = "market_e2e_test";
const START_LIMIT: Duration = Duration::from_secs(15);

struct Environment {
    admin: PgConnectOptions,
    static_dir: PathBuf,
    page: Wire,
    database: Wire,
    world: Mutex<Option<World>>,
}

struct World {
    sims: Exchanges,
    queue: TempDir,
    recording: bool,
    service: Option<Service>,
}

#[tokio::main]
async fn main() {
    let admin: PgConnectOptions = env::var("DATABASE_URL")
        .expect("DATABASE_URL is not set")
        .parse()
        .unwrap();
    let static_dir = env::var("E2E_STATIC_DIR").map_or("../web/dist".into(), PathBuf::from);
    assert!(
        static_dir.join("index.html").is_file(),
        "build the page first: {}",
        static_dir.display()
    );
    let postgres = tokio::net::lookup_host((admin.get_host(), admin.get_port()))
        .await
        .unwrap()
        .next()
        .expect("the database host has an address");
    let database = Wire::listen(local(0)).await;
    database.lead_to(postgres);
    let environment = Arc::new(Environment {
        admin,
        static_dir,
        page: Wire::listen(local(port("E2E_PAGE_PORT", 18181))).await,
        database,
        world: Mutex::new(None),
    });

    let router = Router::new()
        .route("/", get(|| async { "ready" }))
        .route("/reset", post(reset))
        .route("/trade", post(trade))
        .route("/exchange", post(exchange))
        .route("/network", post(network))
        .route("/service", post(service))
        .route("/operator", get(operator))
        .with_state(environment.clone());
    let control = TcpListener::bind(local(port("E2E_CONTROL_PORT", 18182)))
        .await
        .unwrap();
    println!("page http://{}", environment.page.address);
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    tokio::select! {
        served = axum::serve(control, router) => served.unwrap(),
        _ = terminate.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    if let Some(World {
        service: Some(s), ..
    }) = environment.world.lock().await.take()
    {
        s.app.stop().await;
    }
    environment.drop_database().await;
}

fn local(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}

fn port(name: &str, default: u16) -> u16 {
    env::var(name).map_or(default, |p| p.parse().unwrap())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Reset {
    /// Trades known when the service starts. Without this, every quotation has a fresh one.
    trades: Option<Vec<TradeRequest>>,
    history: Option<Seed>,
    #[serde(default = "yes")]
    recording: bool,
}

fn yes() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TradeRequest {
    exchange: String,
    pair: String,
    price: String,
    at: Option<DateTime<Utc>>,
    /// The trade happens, but the stream does not deliver it.
    #[serde(default)]
    unseen: bool,
}

/// What was recorded before the service started.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Seed {
    started_at: DateTime<Utc>,
    prices: Vec<SeedPrice>,
    #[serde(default)]
    gaps: Vec<SeedGap>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedPrice {
    exchange: String,
    pair: String,
    at: DateTime<Utc>,
    price: Decimal,
}

/// A gap that could not be repaired.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedGap {
    exchange: String,
    pair: String,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
}

type Env = State<Arc<Environment>>;

impl World {
    fn sim(&self, name: &str) -> &SimulatedExchange {
        match name {
            "indodax" => &self.sims.indodax,
            "binance" => &self.sims.binance,
            "tokocrypto" => &self.sims.tokocrypto,
            _ => panic!("unknown exchange {name}"),
        }
    }

    fn trade(&self, t: &TradeRequest) {
        let sim = self.sim(&t.exchange);
        let symbol = symbol(&t.pair);
        match (t.unseen, t.at) {
            (true, None) => drop(sim.trade_unseen(symbol, &t.price, "0.01")),
            (true, Some(at)) => sim.trade_past(symbol, &t.price, "0.01", at),
            (false, at) => {
                drop(sim.trade_dated(symbol, &t.price, "0.01", at.unwrap_or_else(Utc::now)));
            }
        }
    }
}

fn symbol(pair: &str) -> &'static str {
    let known = PAIRS.iter().find(|(name, _, _)| *name == pair);
    known.unwrap_or_else(|| panic!("unknown pair {pair}")).1
}

impl Environment {
    async fn start_service(&self, world: &mut World) {
        let mut config = world.sims.config(&world.queue);
        config.server.static_dir = Some(self.static_dir.clone());
        let url = || {
            let through_wire = self.admin.clone().database(DATABASE);
            let through_wire = through_wire
                .host("127.0.0.1")
                .port(self.database.address.port());
            through_wire.to_url_lossy().to_string()
        };
        let databases = Databases {
            recorder: world.recording.then(url),
            history: world.recording.then(url),
        };
        let service = Service::start(config, databases).await;
        self.page.lead_to(local(service.app.public_addr.port()));
        world.service = Some(service);
    }

    async fn recreate_database(&self) -> PgPool {
        self.drop_database().await;
        let mut connection = PgConnection::connect_with(&self.admin).await.unwrap();
        let create = format!("CREATE DATABASE {DATABASE}");
        sqlx::query(&create).execute(&mut connection).await.unwrap();
        let pool = PgPool::connect_with(self.admin.clone().database(DATABASE))
            .await
            .unwrap();
        sqlx::migrate!().run(&pool).await.unwrap();
        pool
    }

    async fn drop_database(&self) {
        let mut connection = PgConnection::connect_with(&self.admin).await.unwrap();
        let drop = format!("DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)");
        sqlx::query(&drop).execute(&mut connection).await.unwrap();
    }
}

async fn fill(pool: &PgPool, seed: Seed) {
    let config = Config::parse(include_str!("../../config/default.toml")).unwrap();
    let catalog = Arc::new(Catalog::from_config(&config));
    let store = HistoryStore::new(pool.clone(), catalog.clone());
    store.prepare().await.unwrap();
    let id = |exchange: &str, pair: &str| {
        let quote = catalog.find(exchange, pair).expect("a known quotation");
        catalog.get(quote).id
    };
    let mut entries: Vec<Entry> = catalog
        .iter()
        .map(|(_, q)| Entry::Resumed {
            quotation: q.id,
            at: seed.started_at,
        })
        .collect();
    entries.extend(seed.prices.iter().map(|p| {
        Entry::Price(SecondRecord {
            quotation: id(&p.exchange, &p.pair),
            second: p.at,
            open: p.price,
            high: p.price,
            low: p.price,
            close: p.price,
            volume: Decimal::ONE,
            trades: 1,
        })
    }));
    entries.extend(seed.gaps.iter().map(|g| Entry::Gap {
        quotation: id(&g.exchange, &g.pair),
        from: g.from,
        to: g.to,
        reason: "test".into(),
    }));
    // Reaches past the start of the service, which follows at once. Ending it now would leave a
    // real gap of one second whenever a new second begins in between.
    let through = Utc::now() + TimeDelta::seconds(3);
    entries.extend(catalog.iter().map(|(_, q)| Entry::Through {
        quotation: q.id,
        at: through,
    }));
    store.apply(entries).await.unwrap();
    sqlx::query("UPDATE recording_gap SET state = 'permanent' WHERE reason = 'test'")
        .execute(pool)
        .await
        .unwrap();
}

async fn reset(State(environment): Env, Json(request): Json<Reset>) -> StatusCode {
    let mut slot = environment.world.lock().await;
    environment.page.set(Network::Cut);
    environment.database.set(Network::Open);
    if let Some(World {
        service: Some(s), ..
    }) = slot.take()
    {
        s.app.stop().await;
    }
    if request.recording {
        let pool = environment.recreate_database().await;
        if let Some(seed) = request.history {
            fill(&pool, seed).await;
        }
        pool.close().await;
    }
    let sims = match request.trades {
        None => Exchanges::start().await,
        Some(_) => Exchanges {
            indodax: SimulatedExchange::start(Kind::Indodax).await,
            binance: SimulatedExchange::start(Kind::Binance).await,
            tokocrypto: SimulatedExchange::start(Kind::Binance).await,
        },
    };
    let mut world = World {
        sims,
        queue: tempfile::tempdir().unwrap(),
        recording: request.recording,
        service: None,
    };
    for t in request.trades.iter().flatten() {
        world.trade(t);
    }
    environment.start_service(&mut world).await;
    let expected = request.trades.map_or(9, |t| t.len());
    let service = world.service.as_ref().unwrap();
    eventually(
        "quotations with a trade are current",
        START_LIMIT,
        || async {
            let statuses = service.statuses().await;
            statuses
                .values()
                .flatten()
                .filter(|s| *s == "current")
                .count()
                == expected
        },
    )
    .await;
    *slot = Some(world);
    StatusCode::NO_CONTENT
}

async fn trade(State(environment): Env, Json(request): Json<TradeRequest>) -> StatusCode {
    let world = environment.world.lock().await;
    world.as_ref().expect("reset first").trade(&request);
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Fault {
    /// Connections stay open, but nothing is answered.
    Silent,
    Answering,
    Disconnect,
    /// The connection is healthy, but this pair stops arriving.
    Drop,
}

#[derive(Deserialize)]
struct FaultRequest {
    exchange: String,
    fault: Fault,
    pair: Option<String>,
}

async fn exchange(State(environment): Env, Json(request): Json<FaultRequest>) -> StatusCode {
    let world = environment.world.lock().await;
    let sim = world.as_ref().expect("reset first").sim(&request.exchange);
    match request.fault {
        Fault::Silent => sim.go_silent(true),
        Fault::Answering => sim.go_silent(false),
        Fault::Disconnect => sim.disconnect(),
        Fault::Drop => sim.drop_subscription(symbol(&request.pair.expect("a pair to drop"))),
    }
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
struct NetworkRequest {
    viewer: Option<Network>,
    database: Option<Network>,
}

async fn network(State(environment): Env, Json(request): Json<NetworkRequest>) -> StatusCode {
    if let Some(state) = request.viewer {
        environment.page.set(state);
    }
    if let Some(state) = request.database {
        environment.database.set(state);
    }
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
struct ServiceRequest {
    running: bool,
}

async fn service(State(environment): Env, Json(request): Json<ServiceRequest>) -> StatusCode {
    let mut slot = environment.world.lock().await;
    let world = slot.as_mut().expect("reset first");
    if let Some(service) = world.service.take() {
        service.app.stop().await;
    }
    if request.running {
        environment.start_service(world).await;
    }
    StatusCode::NO_CONTENT
}

/// What an operator sees on the private port.
async fn operator(State(environment): Env) -> Json<Value> {
    let world = environment.world.lock().await;
    match world.as_ref().and_then(|w| w.service.as_ref()) {
        Some(service) => Json(service.ops().await),
        None => Json(json!(null)),
    }
}
