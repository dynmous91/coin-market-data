//! Development tool: simulates the public interfaces of all three exchanges,
//! with fault injection. Message shapes follow recordings of the live feeds.
//!
//! Used in-process by the integration tests and standalone by the
//! `exchange-sim` binary. The market node never depends on it.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::Result;
use axum::{
    Json, Router,
    extract::{
        Path, Query, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::Utc;
use futures_util::StreamExt;
use rust_decimal::{Decimal, dec};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::broadcast, time::interval};

const HISTORY: usize = 200;

#[derive(Clone)]
pub struct Sim {
    exchanges: Arc<HashMap<&'static str, Exchange>>,
    pub addr: SocketAddr,
}

struct Exchange {
    inner: Mutex<Inner>,
    wire: broadcast::Sender<Wire>,
}

struct Inner {
    markets: Vec<SimMarket>,
    connections: BTreeSet<u64>,
    next_connection: u64,
    silent: bool,
    refuse: Option<u16>,
    rest_status: Option<u16>,
}

#[derive(Clone)]
struct SimMarket {
    symbol: String,
    sequence: u64,
    offset: u64,
    price: Decimal,
    time_ms: i64,
    history: VecDeque<Value>,
    changed: bool,
    halted: bool,
}

#[derive(Clone)]
enum Wire {
    Trade(SimMarket),
    Ticker(SimMarket),
    Summary,
    /// Ends one connection, or all of them.
    Kill(Option<u64>),
    /// Binance's notice that it is about to close a connection.
    ShutdownNotice(u64),
}

impl SimMarket {
    fn advance(&mut self, price: Decimal) {
        self.sequence += 1;
        self.offset += 1;
        self.price = price;
        self.time_ms = Utc::now().timestamp_millis();
        self.changed = true;
        self.history.push_back(json!({ "data": [self.indodax_row()], "offset": self.offset }));
        if self.history.len() > HISTORY {
            self.history.pop_front();
        }
    }

    fn indodax_row(&self) -> Value {
        let price: Value = serde_json::from_str(&self.price.to_string()).expect("a decimal is a JSON number");
        json!([self.symbol, self.time_ms / 1_000, self.sequence, "buy", price, "1000.00000000", "0.001"])
    }

    fn binance_trade(&self) -> String {
        let s = self.symbol.to_lowercase();
        json!({"stream": format!("{s}@trade"), "data": {"e": "trade", "E": self.time_ms, "s": self.symbol,
            "t": self.sequence, "p": self.price.to_string(), "q": "0.001", "T": self.time_ms, "m": true, "M": true}})
        .to_string()
    }

    fn binance_ticker(&self, mini: bool) -> String {
        let s = self.symbol.to_lowercase();
        let price = self.price.to_string();
        if mini {
            json!({"stream": format!("{s}@miniTicker"), "data": {"e": "24hrMiniTicker", "s": self.symbol, "c": price}})
        } else {
            json!({"stream": format!("{s}@ticker"),
                "data": {"e": "24hrTicker", "s": self.symbol, "c": price, "L": self.sequence}})
        }
        .to_string()
    }
}

impl Exchange {
    fn new(uppercase: bool) -> Self {
        let market = |symbol: &str, price| {
            let symbol = if uppercase { symbol.to_uppercase() } else { symbol.to_string() };
            SimMarket {
                symbol,
                sequence: 1_000,
                offset: 500,
                price,
                time_ms: Utc::now().timestamp_millis() - 5_000,
                // Starts without history, like a quiet live channel.
                history: VecDeque::new(),
                changed: false,
                halted: false,
            }
        };
        Self {
            inner: Mutex::new(Inner {
                markets: vec![
                    market("btcidr", dec!(1500000000)),
                    market("btcusdt", dec!(92450.10)),
                    market("usdtidr", dec!(16245)),
                ],
                connections: BTreeSet::new(),
                next_connection: 0,
                silent: false,
                refuse: None,
                rest_status: None,
            }),
            wire: broadcast::channel(4_096).0,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("sim lock")
    }

    fn tick(&self) {
        let mut inner = self.lock();
        if inner.silent {
            return;
        }
        let _ = self.wire.send(Wire::Summary);
        for market in &mut inner.markets {
            // Live tickers are only pushed on change. BTC/USDT always changes.
            if std::mem::take(&mut market.changed) || market.symbol.eq_ignore_ascii_case("btcusdt") {
                let _ = self.wire.send(Wire::Ticker(market.clone()));
            }
        }
    }
}

impl Sim {
    pub async fn start(addr: SocketAddr) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let sim = Self {
            exchanges: Arc::new(HashMap::from([
                ("indodax", Exchange::new(false)),
                ("binance", Exchange::new(true)),
                ("tokocrypto", Exchange::new(true)),
            ])),
            addr: listener.local_addr()?,
        };
        let router = Router::new()
            .route("/indodax/ws/", get(indodax_ws))
            .route("/indodax/api/trades/{symbol}", get(indodax_trades))
            .route("/indodax/api/pairs", get(indodax_pairs))
            .route("/{exchange}/stream", get(binance_ws))
            .route("/{exchange}/api/v3/trades", get(binance_trades))
            .route("/{exchange}/api/v3/exchangeInfo", get(binance_info))
            .route("/sim/{exchange}/{action}", post(control))
            .with_state(sim.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let ticking = sim.clone();
        tokio::spawn(async move {
            let mut tick = interval(Duration::from_millis(500));
            loop {
                tick.tick().await;
                ticking.exchanges.values().for_each(Exchange::tick);
            }
        });
        Ok(sim)
    }

    fn at(&self, exchange: &str) -> &Exchange {
        self.exchanges.get(exchange).expect("unknown simulated exchange")
    }

    /// Executes a trade and streams it.
    pub fn trade(&self, exchange: &str, symbol: &str, price: Decimal) {
        self.execute(exchange, symbol, price, true);
    }

    /// Executes a trade that the stream loses.
    pub fn lose_trade(&self, exchange: &str, symbol: &str, price: Decimal) {
        self.execute(exchange, symbol, price, false);
    }

    fn execute(&self, exchange: &str, symbol: &str, price: Decimal, streamed: bool) {
        let x = self.at(exchange);
        let mut inner = x.lock();
        let silent = inner.silent;
        let market = inner.markets.iter_mut().find(|m| m.symbol.eq_ignore_ascii_case(symbol)).expect("unknown symbol");
        market.advance(price);
        if streamed && !silent {
            let _ = x.wire.send(Wire::Trade(market.clone()));
        }
    }

    pub fn price(&self, exchange: &str, symbol: &str) -> Decimal {
        let inner = self.at(exchange).lock();
        inner.markets.iter().find(|m| m.symbol.eq_ignore_ascii_case(symbol)).expect("unknown symbol").price
    }

    /// Connections stay open but carry no data.
    pub fn silence(&self, exchange: &str, silent: bool) {
        self.at(exchange).lock().silent = silent;
    }

    /// Refuses new connections with an HTTP status.
    pub fn refuse(&self, exchange: &str, status: Option<u16>) {
        self.at(exchange).lock().refuse = status;
    }

    pub fn fail_rest(&self, exchange: &str, status: Option<u16>) {
        self.at(exchange).lock().rest_status = status;
    }

    pub fn halt(&self, exchange: &str, symbol: &str, halted: bool) {
        let mut inner = self.at(exchange).lock();
        for market in inner.markets.iter_mut().filter(|m| m.symbol.eq_ignore_ascii_case(symbol)) {
            market.halted = halted;
        }
    }

    pub fn kill_all(&self, exchange: &str) {
        let _ = self.at(exchange).wire.send(Wire::Kill(None));
    }

    pub fn kill_one(&self, exchange: &str) {
        let oldest = self.at(exchange).lock().connections.first().copied();
        if let Some(id) = oldest {
            let _ = self.at(exchange).wire.send(Wire::Kill(Some(id)));
        }
    }

    pub fn announce_shutdown_of_one(&self, exchange: &str) {
        let oldest = self.at(exchange).lock().connections.first().copied();
        if let Some(id) = oldest {
            let _ = self.at(exchange).wire.send(Wire::ShutdownNotice(id));
        }
    }

    pub fn connections(&self, exchange: &str) -> Vec<u64> {
        self.at(exchange).lock().connections.iter().copied().collect()
    }
}

type Params = Query<HashMap<String, String>>;

fn status(code: u16) -> Response {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR).into_response()
}

/// Deregisters a connection however its handler ends.
struct Connected {
    sim: Sim,
    exchange: String,
    id: u64,
}

impl Connected {
    fn register(sim: &Sim, exchange: &str) -> (Self, broadcast::Receiver<Wire>) {
        let x = sim.at(exchange);
        let mut inner = x.lock();
        let id = inner.next_connection;
        inner.next_connection += 1;
        inner.connections.insert(id);
        (Self { sim: sim.clone(), exchange: exchange.to_string(), id }, x.wire.subscribe())
    }
}

impl Drop for Connected {
    fn drop(&mut self) {
        self.sim.at(&self.exchange).lock().connections.remove(&self.id);
    }
}

async fn binance_ws(
    State(sim): State<Sim>,
    Path(exchange): Path<String>,
    Query(params): Params,
    upgrade: WebSocketUpgrade,
) -> Response {
    let Some(x) = sim.exchanges.get(exchange.as_str()) else { return status(404) };
    if let Some(code) = x.lock().refuse {
        return status(code);
    }
    let mini = params.get("streams").is_some_and(|s| s.contains("miniTicker"));
    upgrade.on_upgrade(async move |mut ws| {
        let (me, mut wire) = Connected::register(&sim, &exchange);
        loop {
            let text = tokio::select! {
                event = wire.recv() => match event {
                    Ok(Wire::Trade(m)) => m.binance_trade(),
                    Ok(Wire::Ticker(m)) => m.binance_ticker(mini),
                    Ok(Wire::ShutdownNotice(id)) if id == me.id => json!({"e": "serverShutdown", "E": 0}).to_string(),
                    Ok(Wire::Kill(target)) if target.is_none_or(|id| id == me.id) => return,
                    Ok(_) => continue,
                    Err(_) => return,
                },
                message = ws.next() => match message {
                    Some(Ok(_)) => continue,
                    _ => return,
                },
            };
            if ws.send(Message::text(text)).await.is_err() {
                return;
            }
        }
    })
}

async fn indodax_ws(State(sim): State<Sim>, upgrade: WebSocketUpgrade) -> Response {
    if let Some(code) = sim.at("indodax").lock().refuse {
        return status(code);
    }
    upgrade.on_upgrade(async move |ws| indodax_session(sim, ws).await)
}

async fn indodax_session(sim: Sim, mut ws: WebSocket) {
    let (me, mut wire) = Connected::register(&sim, "indodax");
    let mut channels = BTreeSet::new();
    loop {
        let text = tokio::select! {
            event = wire.recv() => match event {
                Ok(Wire::Trade(m)) => {
                    let channel = format!("market:trade-activity-{}", m.symbol);
                    if !channels.contains(&channel) {
                        continue;
                    }
                    json!({"result": {"channel": channel, "data": m.history.back()}}).to_string() + "\n"
                }
                Ok(Wire::Summary) if channels.contains("market:summary-24h") => {
                    json!({"result": {"channel": "market:summary-24h", "data": {"data": [], "offset": 1}}}).to_string() + "\n"
                }
                Ok(Wire::Kill(target)) if target.is_none_or(|id| id == me.id) => {
                    let reason = r#"{"reason":"rebalancing","reconnect":true}"#.into();
                    let _ = ws.send(Message::Close(Some(CloseFrame { code: 3000, reason }))).await;
                    return;
                }
                Ok(_) => continue,
                Err(_) => return,
            },
            message = ws.next() => match message {
                Some(Ok(Message::Text(text))) => indodax_reply(&sim, &text, &mut channels) + "\n",
                Some(Ok(Message::Close(_)) | Err(_)) | None => return,
                Some(Ok(_)) => continue,
            },
        };
        if ws.send(Message::text(text)).await.is_err() {
            return;
        }
    }
}

fn indodax_reply(sim: &Sim, text: &str, channels: &mut BTreeSet<String>) -> String {
    let command: Value = serde_json::from_str(text).unwrap_or_default();
    let id = &command["id"];
    let channel = command["params"]["channel"].as_str().unwrap_or_default().to_string();
    match command["method"].as_u64() {
        None => json!({"id": id, "result": {"client": "sim", "version": "2.8.7"}}),
        Some(1) if channels.contains(&channel) => {
            json!({"id": id, "error": {"code": 105, "message": "already subscribed"}})
        }
        Some(1) => {
            let inner = sim.at("indodax").lock();
            let market = inner.markets.iter().find(|m| channel == format!("market:trade-activity-{}", m.symbol));
            let after = command["params"]["offset"].as_u64().unwrap_or(u64::MAX);
            let publications: Vec<_> = market
                .iter()
                .flat_map(|m| &m.history)
                .filter(|p| p["offset"].as_u64().is_some_and(|o| o > after))
                .collect();
            let offset = market.map_or(0, |m| m.offset);
            let reply = json!({"id": id, "result": {"recoverable": true, "epoch": "1", "offset": offset,
                "publications": publications}});
            channels.insert(channel);
            reply
        }
        Some(2) => {
            channels.remove(&channel);
            json!({"id": id, "result": {}})
        }
        Some(_) => json!({"id": id}),
    }
    .to_string()
}

async fn indodax_trades(State(sim): State<Sim>, Path(symbol): Path<String>) -> Response {
    let inner = sim.at("indodax").lock();
    if let Some(code) = inner.rest_status {
        return status(code);
    }
    let trades: Vec<_> = inner
        .markets
        .iter()
        .filter(|m| m.symbol == symbol)
        .map(|m| {
            json!({"tid": (72_057_594_000_000_000 + m.sequence).to_string(), "type": "buy",
                "price": m.price.to_string(), "amount": "0.001", "date": (m.time_ms / 1_000).to_string()})
        })
        .collect();
    Json(trades).into_response()
}

async fn indodax_pairs(State(sim): State<Sim>) -> Response {
    let inner = sim.at("indodax").lock();
    let pairs: Vec<_> = inner
        .markets
        .iter()
        .map(|m| json!({"id": m.symbol, "is_maintenance": 0, "is_market_suspended": u8::from(m.halted)}))
        .collect();
    Json(pairs).into_response()
}

async fn binance_trades(State(sim): State<Sim>, Path(exchange): Path<String>, Query(params): Params) -> Response {
    let Some(x) = sim.exchanges.get(exchange.as_str()) else { return status(404) };
    let inner = x.lock();
    if let Some(code) = inner.rest_status {
        return status(code);
    }
    let trades: Vec<_> = inner
        .markets
        .iter()
        .filter(|m| Some(&m.symbol) == params.get("symbol"))
        .map(|m| json!({"id": m.sequence, "price": m.price.to_string(), "time": m.time_ms}))
        .collect();
    Json(trades).into_response()
}

async fn binance_info(State(sim): State<Sim>, Path(exchange): Path<String>, Query(params): Params) -> Response {
    let Some(x) = sim.exchanges.get(exchange.as_str()) else { return status(404) };
    let inner = x.lock();
    match inner.markets.iter().find(|m| Some(&m.symbol) == params.get("symbol")) {
        Some(m) => {
            let status = if m.halted { "BREAK" } else { "TRADING" };
            Json(json!({"symbols": [{"symbol": m.symbol, "status": status}]})).into_response()
        }
        None => (StatusCode::BAD_REQUEST, Json(json!({"code": -1121, "msg": "Invalid symbol."}))).into_response(),
    }
}

/// `POST /sim/<exchange>/<action>`, so faults can be injected with curl.
async fn control(
    State(sim): State<Sim>,
    Path((exchange, action)): Path<(String, String)>,
    Query(params): Params,
) -> Response {
    if !sim.exchanges.contains_key(exchange.as_str()) {
        return (StatusCode::NOT_FOUND, "unknown exchange\n").into_response();
    }
    let code = params.get("status").and_then(|s| s.parse().ok());
    match action.as_str() {
        "silence" => sim.silence(&exchange, true),
        "restore" => {
            sim.silence(&exchange, false);
            sim.refuse(&exchange, None);
            sim.fail_rest(&exchange, None);
        }
        "kill-one" => sim.kill_one(&exchange),
        "kill-all" => sim.kill_all(&exchange),
        "refuse" => sim.refuse(&exchange, code.or(Some(503))),
        "fail-rest" => sim.fail_rest(&exchange, code.or(Some(503))),
        "outage" => {
            sim.refuse(&exchange, code.or(Some(503)));
            sim.fail_rest(&exchange, code.or(Some(503)));
            sim.kill_all(&exchange);
        }
        _ => {
            let help = "actions: silence restore kill-one kill-all refuse fail-rest outage\n";
            return (StatusCode::NOT_FOUND, help).into_response();
        }
    }
    (StatusCode::OK, format!("{exchange}: {action}\n")).into_response()
}
