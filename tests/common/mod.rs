//! A real node connected to a simulated exchange, and a reference client that
//! follows the published stream contract.

use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    time::Duration,
};

use market_data::{config::Config, node::Node, sim::Sim};
use futures_util::{StreamExt, stream::BoxStream};
use metrics_exporter_prometheus::PrometheusBuilder;
use reqwest::{RequestBuilder, Response};
use serde_json::{Value, json};
use tokio::{
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};

pub struct Rig {
    pub sim: Sim,
    pub public: SocketAddr,
    pub ops: SocketAddr,
    pub stop: Option<oneshot::Sender<()>>,
    pub node: JoinHandle<anyhow::Result<()>>,
}

/// Shipped simulator configuration on free ports, with short thresholds.
pub fn fast(config: &mut Config) {
    for e in &mut config.exchanges {
        e.liveness_window = Duration::from_millis(1_500);
        e.unavailable_after = Duration::from_secs(4);
        e.backoff_cap = Duration::from_secs(1);
        e.reconcile_interval = Duration::from_secs(3_600);
        e.rest_per_minute = 10_000;
        e.connects_per_5min = 10_000;
    }
    config.freshness.evaluation_interval = Duration::from_millis(100);
    config.delivery.conflation_interval = Duration::from_millis(50);
}

pub fn config(sim: &Sim, adjust: impl FnOnce(&mut Config)) -> Config {
    let text = include_str!("../../config/sim.toml").replace("127.0.0.1:8091", &sim.addr.to_string());
    let mut config = Config::parse(&text).unwrap();
    config.server.public_addr = "127.0.0.1:0".parse().unwrap();
    config.server.ops_addr = "127.0.0.1:0".parse().unwrap();
    adjust(&mut config);
    config
}

impl Rig {
    pub async fn start(adjust: impl FnOnce(&mut Config)) -> Self {
        let rig = Self::start_cold(adjust).await;
        rig.wait_ready().await;
        rig
    }

    /// Does not wait for the node to be ready.
    pub async fn start_cold(adjust: impl FnOnce(&mut Config)) -> Self {
        let sim = Sim::start("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let config = config(&sim, adjust);
        Self::with(sim, config, None).await
    }

    pub async fn with(sim: Sim, config: Config, path: Option<std::path::PathBuf>) -> Self {
        let _ = tracing_subscriber::fmt().with_env_filter("warn").with_test_writer().try_init();
        let metrics = PrometheusBuilder::new().build_recorder().handle();
        let node = Node::start(config, path, metrics).await.unwrap();
        let (public, ops) = (node.public_addr, node.ops_addr);
        let (stop, stopped) = oneshot::channel::<()>();
        let node = tokio::spawn(node.run_until(async move {
            let _ = stopped.await;
        }));
        Self { sim, public, ops, stop: Some(stop), node }
    }

    pub async fn wait_ready(&self) {
        let url = format!("http://{}/readyz", self.ops);
        for _ in 0..200 {
            if reqwest::get(&url).await.is_ok_and(|r| r.status() == 200) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("node did not become ready");
    }

    pub fn request(&self, path: &str) -> RequestBuilder {
        reqwest::Client::new().get(format!("http://{}{path}", self.public))
    }

    pub async fn json(&self, path: &str) -> Value {
        serde_json::from_str(&self.request(path).send().await.unwrap().text().await.unwrap()).unwrap()
    }

    pub async fn ops_json(&self, path: &str) -> Value {
        let body = reqwest::get(format!("http://{}{path}", self.ops)).await.unwrap().text().await.unwrap();
        serde_json::from_str(&body).unwrap()
    }

    pub async fn stream(&self, query: &str) -> Client {
        let response = self.request(&format!("/v1/stream?{query}")).send().await.unwrap();
        Client::open(response).await
    }
}

/// Applies snapshots and updates exactly as the contract tells client teams.
pub struct Client {
    body: BoxStream<'static, reqwest::Result<axum::body::Bytes>>,
    buffer: String,
    queued: VecDeque<(String, Value)>,
    seq: u64,
    pub quotes: BTreeMap<String, Value>,
    pub exchanges: BTreeMap<String, Value>,
    pub rate: Value,
    /// Every status seen per market, without repeats.
    pub history: BTreeMap<String, Vec<String>>,
}

impl Client {
    pub async fn open(response: Response) -> Self {
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        assert_eq!(response.headers()["cache-control"], "no-store");
        let mut client = Self {
            body: response.bytes_stream().boxed(),
            buffer: String::new(),
            queued: VecDeque::new(),
            seq: 0,
            quotes: BTreeMap::new(),
            exchanges: BTreeMap::new(),
            rate: Value::Null,
            history: BTreeMap::new(),
        };
        assert_eq!(client.next().await.unwrap().0, "snapshot", "a stream starts with a snapshot");
        client
    }

    /// The next event, or `None` when the server closes the stream.
    pub async fn next(&mut self) -> Option<(String, Value)> {
        while self.queued.is_empty() {
            let chunk = timeout(Duration::from_secs(15), self.body.next()).await.expect("stream went silent")?;
            self.buffer.push_str(std::str::from_utf8(&chunk.ok()?).unwrap());
            while let Some(end) = self.buffer.find("\n\n") {
                let raw: String = self.buffer.drain(..end + 2).collect();
                let field = |name: &str| raw.lines().find_map(|l| l.strip_prefix(name).map(str::to_string));
                if let (Some(event), Some(data)) = (field("event: "), field("data: ")) {
                    self.queued.push_back((event, serde_json::from_str(&data).unwrap()));
                }
            }
        }
        let (event, data) = self.queued.pop_front()?;
        if let Some(seq) = data["seq"].as_u64() {
            assert_eq!(seq, self.seq + 1, "seq increases by one per event");
            self.seq = seq;
        }
        match event.as_str() {
            "snapshot" => self.replace(&data),
            "update" => self.apply(&data),
            _ => {}
        }
        Some((event, data))
    }

    fn replace(&mut self, data: &Value) {
        let by = |list: &Value, key: &str| -> BTreeMap<String, Value> {
            list.as_array().unwrap().iter().map(|v| (v[key].as_str().unwrap().to_string(), v.clone())).collect()
        };
        self.quotes = by(&data["quotes"], "market");
        self.exchanges = by(&data["exchanges"], "id");
        self.rate = data["rates"].get(0).cloned().unwrap_or(Value::Null);
        self.record();
    }

    fn apply(&mut self, data: &Value) {
        let empty = serde_json::Map::new();
        let part = |key: &str| data[key].as_object().unwrap_or(&empty).clone();
        for (market, delta) in part("q") {
            let quote = self.quotes.get_mut(&market).expect("update for a market that was not requested");
            if let Some(price) = delta.get("p") {
                assert!(delta["v"].as_u64() >= quote["version"].as_u64(), "version went backwards");
                quote["price"] = price.clone();
                quote["version"] = delta["v"].clone();
                quote["t"] = delta["t"].clone();
            }
            if let Some(status) = delta.get("s") {
                quote["status"] = status.clone();
                quote["reason"] = delta["r"].clone();
            }
        }
        for (market, delta) in part("c") {
            let converted = &mut self.quotes.get_mut(&market).unwrap()["converted"];
            converted["value"] = delta["cv"].clone();
            if let Some(status) = delta.get("s") {
                converted["status"] = status.clone();
            }
            if let Some(rate) = delta.get("rv") {
                converted["rate"]["value"] = rate.clone();
            }
        }
        for (exchange, delta) in part("x") {
            let e = self.exchanges.get_mut(&exchange).unwrap();
            e["status"] = delta["s"].clone();
            e["reason"] = delta["r"].clone();
        }
        if let Some(fx) = part("fx").get("USDT-IDR") {
            self.rate["value"] = fx["v"].clone();
            self.rate["inputs"] = fx["i"].clone();
            self.rate["status"] = fx["s"].clone();
            self.rate["reason"] = fx["r"].clone();
        }
        self.record();
    }

    fn record(&mut self) {
        for (market, quote) in &self.quotes {
            let status = quote["status"].as_str().unwrap();
            let seen = self.history.entry(market.clone()).or_default();
            if seen.last().map(String::as_str) != Some(status) {
                seen.push(status.to_string());
            }
        }
    }

    pub fn status(&self, market: &str) -> &str {
        self.quotes[market]["status"].as_str().unwrap()
    }

    pub fn reason(&self, market: &str) -> &Value {
        &self.quotes[market]["reason"]
    }

    /// Reads events until `done` holds, and returns how long that took.
    pub async fn until(&mut self, limit: Duration, what: &str, done: impl Fn(&Client) -> bool) -> Duration {
        let start = Instant::now();
        while !done(self) {
            match timeout_at(start + limit, self.next()).await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("stream ended while waiting for: {what}"),
                Err(_) => panic!("timed out waiting for: {what}\n{:#}", json!(self.quotes)),
            }
        }
        start.elapsed()
    }

    /// Reads whatever arrives during `period`.
    pub async fn watch(&mut self, period: Duration) {
        let end = Instant::now() + period;
        while let Ok(Some(_)) = timeout_at(end, self.next()).await {}
    }
}
