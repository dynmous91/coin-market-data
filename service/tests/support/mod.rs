//! Simulated exchanges and helpers shared by the integration tests.
#![allow(dead_code)]

pub mod exchange;

use std::{collections::HashMap, time::Duration};

use market_data::{
    app::{App, Databases},
    config::Config,
};
use exchange::{Kind, SimulatedExchange};
use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    sync::mpsc,
    time::{Instant, sleep, timeout},
};

pub const PAIRS: [(&str, &str, &str); 3] = [
    ("BTC/IDR", "btcidr", "871000000"),
    ("BTC/USDT", "btcusdt", "47185.94"),
    ("USDT/IDR", "usdtidr", "18470"),
];

pub struct Exchanges {
    pub indodax: SimulatedExchange,
    pub binance: SimulatedExchange,
    pub tokocrypto: SimulatedExchange,
}

impl Exchanges {
    /// Three exchanges, each with one recent trade in every pair.
    pub async fn start() -> Self {
        let sims = Self {
            indodax: SimulatedExchange::start(Kind::Indodax).await,
            binance: SimulatedExchange::start(Kind::Binance).await,
            tokocrypto: SimulatedExchange::start(Kind::Binance).await,
        };
        for sim in [&sims.indodax, &sims.binance, &sims.tokocrypto] {
            for (_, symbol, price) in PAIRS {
                sim.trade(symbol, price, "0.5");
            }
        }
        sims
    }

    pub fn config(&self, queue: &TempDir) -> Config {
        let mut config = Config::parse(include_str!("../../config/default.toml")).unwrap();
        config.server.public_addr = "127.0.0.1:0".parse().unwrap();
        config.server.private_addr = "127.0.0.1:0".parse().unwrap();
        config.server.static_dir = None;
        config.recording.queue_dir = queue.path().join("queue");
        for (exchange, sim) in
            config
                .exchanges
                .iter_mut()
                .zip([&self.indodax, &self.binance, &self.tokocrypto])
        {
            exchange.ws_url = sim.ws_url();
            exchange.rest_url = sim.rest_url();
        }
        config
    }
}

pub struct Service {
    pub app: App,
    pub http: reqwest::Client,
}

impl Service {
    pub async fn start(config: Config, databases: Databases) -> Self {
        let app = App::start(config, databases, None).await.unwrap();
        Self {
            app,
            http: reqwest::Client::new(),
        }
    }

    pub async fn get(&self, path: &str) -> (u16, Value) {
        let url = format!("http://{}{path}", self.app.public_addr);
        let response = self.http.get(url).send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    /// Reads from the private port, which answers with status, content type and body.
    pub async fn private(&self, path: &str) -> reqwest::Response {
        let url = format!("http://{}{path}", self.app.private_addr);
        self.http.get(url).send().await.unwrap()
    }

    pub async fn ops(&self) -> Value {
        let url = format!("http://{}/ops/status", self.app.private_addr);
        let response = self.http.get(url).send().await.unwrap();
        response.json().await.unwrap()
    }

    pub async fn quote(&self, exchange: &str, pair: &str) -> Value {
        let (_, body) = self.get("/v1/markets").await;
        find_quote(&body, exchange, pair).cloned().unwrap()
    }

    /// Statuses of every quotation, by exchange.
    pub async fn statuses(&self) -> HashMap<String, Vec<String>> {
        let (_, body) = self.get("/v1/markets").await;
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        for q in body["quotes"].as_array().unwrap() {
            map.entry(text(&q["exchange"]))
                .or_default()
                .push(text(&q["status"]));
        }
        map
    }

    pub async fn all_current(&self) -> bool {
        let statuses = self.statuses().await;
        statuses.values().flatten().all(|s| s == "current")
    }

    pub async fn stream(&self) -> Viewer {
        let url = format!("http://{}/v1/stream", self.app.public_addr);
        let response = self.http.get(url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        let (tx, events) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut response = response;
            let mut buffer = String::new();
            while let Ok(Some(chunk)) = response.chunk().await {
                buffer.push_str(std::str::from_utf8(&chunk).unwrap());
                while let Some(end) = buffer.find("\n\n") {
                    let frame: String = buffer.drain(..end + 2).collect();
                    let (name, data) = frame.trim().split_once('\n').unwrap();
                    let event = Event {
                        name: name.trim_start_matches("event: ").to_owned(),
                        data: serde_json::from_str(data.trim_start_matches("data: ")).unwrap(),
                        at: Instant::now(),
                    };
                    if tx.send(event).is_err() {
                        return;
                    }
                }
            }
        });
        Viewer { events }
    }
}

pub struct Event {
    pub name: String,
    pub data: Value,
    pub at: Instant,
}

pub struct Viewer {
    events: mpsc::UnboundedReceiver<Event>,
}

impl Viewer {
    pub async fn next(&mut self) -> Event {
        timeout(Duration::from_secs(10), self.events.recv())
            .await
            .expect("no event within 10 s")
            .expect("stream ended")
    }

    /// Waits for an event carrying a quotation that satisfies `test`.
    pub async fn until(
        &mut self,
        exchange: &str,
        pair: &str,
        test: impl Fn(&Value) -> bool,
    ) -> Event {
        loop {
            let event = self.next().await;
            if find_quote(&event.data, exchange, pair).is_some_and(&test) {
                return event;
            }
        }
    }
}

pub fn find_quote<'a>(body: &'a Value, exchange: &str, pair: &str) -> Option<&'a Value> {
    body["quotes"]
        .as_array()?
        .iter()
        .find(|q| q["exchange"] == exchange && q["pair"] == pair)
}

pub fn text(value: &Value) -> String {
    value.as_str().unwrap_or_default().to_owned()
}

/// Polls until `check` holds and returns how long that took.
pub async fn eventually<F, Fut>(what: &str, limit: Duration, check: F) -> Duration
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let started = Instant::now();
    while !check().await {
        assert!(started.elapsed() < limit, "not within {limit:?}: {what}");
        sleep(Duration::from_millis(50)).await;
    }
    started.elapsed()
}
