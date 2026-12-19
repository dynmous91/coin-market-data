//! An exchange that behaves like the real feeds were measured to behave, and fails on demand.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use axum::{
    Json, Router,
    extract::{
        Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
};

#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Binance,
    Indodax,
}

#[derive(Clone, Debug)]
pub struct SimTrade {
    pub id: u64,
    pub price: Decimal,
    pub quantity: Decimal,
    pub time: DateTime<Utc>,
}

#[derive(Clone)]
enum Push {
    Trade {
        symbol: String,
        trade: SimTrade,
    },
    /// Every open connection silently forgets this subscription.
    Drop(String),
    Disconnect,
}

struct Shared {
    kind: Kind,
    /// Doubles as the Indodax offset: one trade per message.
    trades: Mutex<HashMap<String, Vec<SimTrade>>>,
    pushes: broadcast::Sender<Push>,
    silent: watch::Sender<bool>,
    can_recover: Mutex<bool>,
    /// Trades kept per symbol. Long runs limit this to save memory.
    keep: AtomicUsize,
    /// Streams opened so far.
    connections: AtomicUsize,
}

#[derive(Clone)]
pub struct SimulatedExchange {
    shared: Arc<Shared>,
    address: SocketAddr,
}

impl SimulatedExchange {
    pub async fn start(kind: Kind) -> Self {
        let shared = Arc::new(Shared {
            kind,
            trades: Mutex::default(),
            pushes: broadcast::Sender::new(65_536),
            silent: watch::Sender::new(false),
            can_recover: Mutex::new(false),
            keep: AtomicUsize::new(usize::MAX),
            connections: AtomicUsize::new(0),
        });
        let router = Router::new()
            .route("/ws", get(socket))
            .route("/api/v3/trades", get(binance_trades))
            .route("/api/v3/klines", get(binance_candles))
            .route("/api/trades/{symbol}", get(indodax_trades))
            .route("/tradingview/history_v2", get(indodax_candles))
            .with_state(shared.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await });
        Self { shared, address }
    }

    pub fn ws_url(&self) -> String {
        format!("ws://{}/ws", self.address)
    }

    pub fn rest_url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// A trade happens now and is pushed to subscribers.
    pub fn trade(&self, symbol: &str, price: &str, quantity: &str) -> SimTrade {
        self.trade_dated(symbol, price, quantity, Utc::now())
    }

    /// Like `trade`, but the exchange claims that it happened at `time`.
    pub fn trade_dated(
        &self,
        symbol: &str,
        price: &str,
        quantity: &str,
        time: DateTime<Utc>,
    ) -> SimTrade {
        let trade = self.add(symbol, price, quantity, time);
        let _ = self.shared.pushes.send(Push::Trade {
            symbol: symbol.to_owned(),
            trade: trade.clone(),
        });
        trade
    }

    /// A trade happens, but no stream delivers it.
    pub fn trade_unseen(&self, symbol: &str, price: &str, quantity: &str) -> SimTrade {
        self.add(symbol, price, quantity, Utc::now())
    }

    /// A trade that happened earlier than the trades added after it.
    pub fn trade_past(&self, symbol: &str, price: &str, quantity: &str, time: DateTime<Utc>) {
        self.add(symbol, price, quantity, time);
        // Keep the list in time order, with the numbering to match.
        let mut trades = self.shared.trades.lock().unwrap();
        if let Some(list) = trades.get_mut(symbol) {
            list.sort_by_key(|t| t.time);
            for (i, t) in list.iter_mut().enumerate() {
                t.id = 1000 + i as u64;
            }
        }
    }

    fn add(&self, symbol: &str, price: &str, quantity: &str, time: DateTime<Utc>) -> SimTrade {
        let mut trades = self.shared.trades.lock().unwrap();
        let list = trades.entry(symbol.to_owned()).or_default();
        let time = match self.shared.kind {
            Kind::Binance => DateTime::from_timestamp_millis(time.timestamp_millis()).unwrap(),
            Kind::Indodax => DateTime::from_timestamp(time.timestamp(), 0).unwrap(),
        };
        let trade = SimTrade {
            id: list.last().map_or(1000, |t| t.id + 1),
            price: price.parse().unwrap(),
            quantity: quantity.parse().unwrap(),
            time,
        };
        list.push(trade.clone());
        let keep = self.shared.keep.load(Ordering::Relaxed);
        if list.len() / 2 > keep {
            list.drain(..list.len() - keep);
        }
        trade
    }

    pub fn trades(&self, symbol: &str) -> Vec<SimTrade> {
        self.shared.trades.lock().unwrap()[symbol].clone()
    }

    /// How many streams have been opened so far.
    pub fn connections(&self) -> usize {
        self.shared.connections.load(Ordering::Relaxed)
    }

    /// Connections stay open but nothing is answered any more, like a broken network path.
    pub fn go_silent(&self, silent: bool) {
        self.shared.silent.send_replace(silent);
    }

    pub fn drop_subscription(&self, symbol: &str) {
        let _ = self.shared.pushes.send(Push::Drop(symbol.to_owned()));
    }

    pub fn disconnect(&self) {
        let _ = self.shared.pushes.send(Push::Disconnect);
    }

    /// Forgets all but roughly the last `trades` trades of each symbol.
    pub fn keep_last(&self, trades: usize) {
        self.shared.keep.store(trades, Ordering::Relaxed);
    }

    /// Whether Indodax can replay everything missed since a given offset.
    pub fn allow_recovery(&self, allowed: bool) {
        *self.shared.can_recover.lock().unwrap() = allowed;
    }
}

impl Shared {
    async fn wait_until_answering(&self) {
        let _ = self.silent.subscribe().wait_for(|silent| !silent).await;
    }

    fn list(&self, symbol: &str) -> Vec<SimTrade> {
        let key = symbol.to_lowercase();
        self.trades
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_default()
    }
}

async fn socket(State(shared): State<Arc<Shared>>, upgrade: WebSocketUpgrade) -> Response {
    shared.wait_until_answering().await;
    shared.connections.fetch_add(1, Ordering::Relaxed);
    upgrade.on_upgrade(move |socket| serve(shared, socket))
}

async fn serve(shared: Arc<Shared>, mut socket: WebSocket) {
    let mut pushes = shared.pushes.subscribe();
    let mut subscribed: HashSet<String> = HashSet::new();
    loop {
        shared.wait_until_answering().await;
        tokio::select! {
            push = pushes.recv() => match push {
                Ok(Push::Trade { symbol, trade }) if subscribed.contains(&symbol) => {
                    let text = match shared.kind {
                        Kind::Binance => binance_push(&symbol, &trade),
                        Kind::Indodax => json!({ "result": {
                            "channel": format!("market:trade-activity-{symbol}"),
                            "data": publication(&symbol, &trade),
                        }}).to_string() + "\n",
                    };
                    if socket.send(Message::text(text)).await.is_err() { return; }
                }
                Ok(Push::Drop(symbol)) => { subscribed.remove(&symbol); }
                Ok(Push::Disconnect) | Err(_) => return,
                Ok(_) => {}
            },
            message = socket.recv() => {
                let Some(Ok(message)) = message else { return };
                let Message::Text(text) = message else { continue };
                let request: Value = serde_json::from_str(&text).unwrap();
                let reply = match shared.kind {
                    Kind::Binance => binance_request(&request, &mut subscribed),
                    Kind::Indodax => indodax_request(&shared, &request, &mut subscribed),
                };
                if socket.send(Message::text(reply.to_string())).await.is_err() { return; }
            }
        }
    }
}

fn binance_push(symbol: &str, t: &SimTrade) -> String {
    let time = t.time.timestamp_millis();
    json!({ "stream": format!("{symbol}@trade"), "data": {
        "e": "trade", "E": time, "s": symbol.to_uppercase(), "t": t.id,
        "p": t.price.to_string(), "q": t.quantity.to_string(), "T": time, "m": false, "M": true,
    }})
    .to_string()
}

fn binance_request(request: &Value, subscribed: &mut HashSet<String>) -> Value {
    for stream in request["params"].as_array().unwrap() {
        let symbol = stream.as_str().unwrap().trim_end_matches("@trade");
        if request["method"] == "SUBSCRIBE" {
            subscribed.insert(symbol.to_owned());
        } else {
            subscribed.remove(symbol);
        }
    }
    json!({ "result": null, "id": request["id"] })
}

fn publication(symbol: &str, t: &SimTrade) -> Value {
    // The real exchange sends the price as a bare number.
    let price: serde_json::Number = t.price.to_string().parse().unwrap();
    json!({
        "data": [[symbol, t.time.timestamp(), t.id, "buy", price, "1", t.quantity.to_string()]],
        "offset": t.id,
    })
}

fn indodax_request(shared: &Shared, request: &Value, subscribed: &mut HashSet<String>) -> Value {
    let id = &request["id"];
    let channel = request["params"]["channel"].as_str().unwrap_or_default();
    let symbol = channel.trim_start_matches("market:trade-activity-");
    match request["method"].as_u64() {
        None => json!({ "id": id, "result": { "client": "simulated" } }),
        Some(1) => {
            subscribed.insert(symbol.to_owned());
            let trades = shared.list(symbol);
            let offset = trades.last().map_or(0, |t| t.id);
            let mut result = json!({ "recoverable": true, "epoch": "1", "offset": offset });
            if request["params"]["recover"] == true {
                let from = request["params"]["offset"].as_u64().unwrap();
                let missed = trades.iter().filter(|t| t.id > from);
                result["publications"] = missed.map(|t| publication(symbol, t)).collect();
                if *shared.can_recover.lock().unwrap() {
                    result["recovered"] = true.into();
                }
            }
            json!({ "id": id, "result": result })
        }
        Some(2) => {
            subscribed.remove(symbol);
            json!({ "id": id, "result": {} })
        }
        Some(_) => json!({ "id": id }),
    }
}

type Params = Query<HashMap<String, String>>;

async fn binance_trades(State(shared): State<Arc<Shared>>, Query(q): Params) -> Response {
    shared.wait_until_answering().await;
    let trades = shared.list(&q["symbol"]);
    let last: Vec<Value> = trades
        .iter()
        .rev()
        .take(1)
        .map(|t| {
            json!({ "id": t.id, "price": t.price.to_string(), "qty": t.quantity.to_string(),
                    "quoteQty": "1", "time": t.time.timestamp_millis(),
                    "isBuyerMaker": true, "isBestMatch": true })
        })
        .collect();
    Json(last).into_response()
}

/// open, high, low, close, volume, trades
pub type Bar = (Decimal, Decimal, Decimal, Decimal, Decimal, i32);

/// Groups trades into periods of `step` seconds; the expected truth for recorded history.
pub fn bars(trades: &[SimTrade], step: i64) -> BTreeMap<i64, Bar> {
    let mut bars: BTreeMap<i64, Bar> = BTreeMap::new();
    for t in trades {
        let start = t.time.timestamp() / step * step;
        bars.entry(start)
            .and_modify(|b| {
                b.1 = b.1.max(t.price);
                b.2 = b.2.min(t.price);
                b.3 = t.price;
                b.4 += t.quantity;
                b.5 += 1;
            })
            .or_insert((t.price, t.price, t.price, t.price, t.quantity, 1));
    }
    bars
}

async fn binance_candles(State(shared): State<Arc<Shared>>, Query(q): Params) -> Response {
    shared.wait_until_answering().await;
    let step = if q["interval"] == "1s" { 1 } else { 60 };
    let number = |name: &str| q[name].parse::<i64>().unwrap();
    let (from, to, limit) = (number("startTime"), number("endTime"), number("limit"));
    let bars = bars(&shared.list(&q["symbol"]), step);
    let rows: Vec<Value> = (from / 1000 / step..=to / 1000 / step)
        .map(|n| n * step)
        .filter(|start| start * 1000 >= from)
        .take(limit as usize)
        .map(|start| {
            let zero = (
                Decimal::ONE,
                Decimal::ONE,
                Decimal::ONE,
                Decimal::ONE,
                Decimal::ZERO,
                0,
            );
            let b = bars.get(&start).copied().unwrap_or(zero);
            json!([
                start * 1000,
                b.0.to_string(),
                b.1.to_string(),
                b.2.to_string(),
                b.3.to_string(),
                b.4.to_string(),
                (start + step) * 1000 - 1,
                "1",
                b.5,
                "0",
                "0",
                "0"
            ])
        })
        .collect();
    Json(rows).into_response()
}

async fn indodax_trades(State(shared): State<Arc<Shared>>, Path(symbol): Path<String>) -> Response {
    shared.wait_until_answering().await;
    let rows: Vec<Value> = shared
        .list(&symbol)
        .iter()
        .rev()
        .take(500)
        .map(|t| {
            json!({ "tid": (t.id + 7_000_000).to_string(), "type": "buy",
                    "price": t.price.to_string(), "amount": t.quantity.to_string(),
                    "date": t.time.timestamp().to_string() })
        })
        .collect();
    Json(rows).into_response()
}

async fn indodax_candles(State(shared): State<Arc<Shared>>, Query(q): Params) -> Response {
    shared.wait_until_answering().await;
    let number = |d: Decimal| d.to_string().parse::<serde_json::Number>().unwrap();
    let (from, to): (i64, i64) = (q["from"].parse().unwrap(), q["to"].parse().unwrap());
    let rows: Vec<Value> = bars(&shared.list(&q["symbol"]), 60)
        .range(from / 60 * 60..=to)
        .map(|(start, b)| {
            json!({ "Time": start, "Open": number(b.0), "High": number(b.1), "Low": number(b.2),
                    "Close": number(b.3), "Volume": b.4.to_string() })
        })
        .collect();
    Json(rows).into_response()
}
