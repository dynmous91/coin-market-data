//! The public contract: errors, limits, headers, message numbering and what stays private.

mod support;

use std::{collections::BTreeSet, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use market_data::{app::Databases, contract};
use futures_util::future::join_all;
use reqwest::{Response, StatusCode};
use serde_json::Value;
use sqlx::{ConnectOptions, PgPool};
use support::{Exchanges, Service, eventually, find_quote, text};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(15);

async fn get(service: &Service, path: &str) -> Response {
    let url = format!("http://{}{path}", service.app.public_addr);
    service.http.get(url).send().await.unwrap()
}

async fn error(service: &Service, path: &str) -> (u16, String) {
    let (status, body) = service.get(path).await;
    (status, text(&body["error"]["code"]))
}

#[sqlx::test]
async fn bad_history_requests_get_a_clear_error(pool: PgPool) {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let url = pool.connect_options().to_url_lossy().to_string();
    let databases = Databases {
        recorder: Some(url.clone()),
        history: Some(url),
    };
    let mut config = sims.config(&dir);
    config.history.burst = 1000.0; // waiting for recording to start asks many times
    let service = Service::start(config, databases).await;
    let at = "/v1/history/at?exchange=indodax&pair=BTC/IDR&at=2026-12-19T00:00:00Z";
    eventually("recording has started", LIMIT, || async {
        service.get(at).await.1["error"]["recordingStartedAt"].is_string()
    })
    .await;

    assert_eq!(error(&service, at).await, (404, "before_recording".into()));
    let period = |tail: &str| format!("/v1/history?exchange=indodax&pair=BTC/IDR&{tail}");
    for (path, status, code) in [
        (at.replace("indodax", "kraken"), 404, "not_found"),
        (at.replace("BTC/IDR", "ETH/IDR"), 404, "not_found"),
        (at.replace("2026-12-19T00", "yesterday"), 400, "bad_request"),
        (at.replace("2026", "2126"), 400, "bad_request"),
        (at.replace("&at=", "&when="), 400, "bad_request"),
        (
            period("from=2026-12-19T00:00:00Z&to=2026-12-19T00:00:00Z&interval=1m"),
            400,
            "bad_request",
        ),
        (
            period("from=2026-12-19T00:00:00Z&to=2026-12-20T00:00:00Z&interval=5m"),
            400,
            "bad_request",
        ),
    ] {
        assert_eq!(
            error(&service, &path).await,
            (status, code.into()),
            "{path}"
        );
    }
    service.app.stop().await;
}

#[tokio::test]
async fn history_requests_are_limited_without_affecting_live_prices() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), Databases::default()).await;
    let at = "/v1/history/at?exchange=indodax&pair=BTC/IDR&at=2026-12-19T00:00:00Z";
    let mut refused = None;
    for _ in 0..40 {
        let response = get(&service, at).await;
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            refused = Some(response);
            break;
        }
    }
    let refused = refused.expect("40 requests at once exceed the allowance of 20");
    assert_eq!(refused.headers()["retry-after"], "1");
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body["error"]["code"], "too_many_requests");
    assert_eq!(get(&service, "/v1/markets").await.status(), 200);
    service.app.stop().await;
}

#[tokio::test]
async fn full_service_refuses_viewers_politely_and_frees_places() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = sims.config(&dir);
    config.server.max_streams = 2;
    config.server.max_streams_per_address = 10;
    let service = Service::start(config, Databases::default()).await;
    let first = get(&service, "/v1/stream").await;
    let _second = get(&service, "/v1/stream").await;
    let refused = get(&service, "/v1/stream").await;
    assert_eq!(refused.status(), 503);
    assert_eq!(refused.headers()["retry-after"], "5");
    drop(first);
    eventually("the freed place is usable", LIMIT, || async {
        get(&service, "/v1/stream").await.status() == 200
    })
    .await;
    service.app.stop().await;

    let mut config = sims.config(&dir);
    config.server.max_streams_per_address = 1;
    let service = Service::start(config, Databases::default()).await;
    let _first = get(&service, "/v1/stream").await;
    assert_eq!(get(&service, "/v1/stream").await.status(), 429);
    service.app.stop().await;
}

#[tokio::test]
async fn operator_endpoints_are_not_public_and_responses_are_hardened() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), Databases::default()).await;
    let operations = ["/ops/status", "/metrics", "/livez", "/readyz"];
    for path in operations.into_iter().chain(["/docs/", contract::PATH]) {
        assert_eq!(get(&service, path).await.status(), 404, "{path}");
        assert_eq!(service.private(path).await.status(), 200, "{path}");
    }
    let response = get(&service, "/v1/markets").await;
    let headers = response.headers();
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers["referrer-policy"], "no-referrer");
    let policy = headers["content-security-policy"].to_str().unwrap();
    assert!(policy.contains("default-src 'none'") && policy.contains("frame-ancestors 'none'"));
    service.app.stop().await;
}

#[tokio::test]
async fn updates_are_numbered_and_carry_only_what_changed() {
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let service = Service::start(sims.config(&dir), Databases::default()).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    let mut viewer = service.stream().await;
    let mut version = viewer.next().await.data["version"].as_u64().unwrap();
    for i in 1..=5 {
        let price = (871_000_000 + i).to_string();
        sims.indodax.trade("btcidr", &price, "0.1");
        loop {
            let event = viewer.next().await;
            if event.name == "heartbeat" {
                continue;
            }
            assert_eq!(event.name, "update");
            assert_eq!(event.data["version"], version + 1);
            version += 1;
            let quote = find_quote(&event.data, "indodax", "BTC/IDR");
            if quote.is_some_and(|q| text(&q["price"]) == price) {
                assert_eq!(event.data["quotes"].as_array().unwrap().len(), 1);
                break;
            }
        }
    }
    // A new viewer starts from the same state that the snapshot endpoint returns.
    let mut late = service.stream().await;
    let snapshot = late.next().await;
    assert_eq!(snapshot.name, "snapshot");
    assert_eq!(snapshot.data["version"], version);
    let (_, body) = service.get("/v1/markets").await;
    assert_eq!(body["version"], version);
    assert_eq!(
        find_quote(&snapshot.data, "indodax", "BTC/IDR").unwrap()["price"],
        "871000005"
    );
    service.app.stop().await;
}

/// The contract, and which of its answers have been seen.
struct Contract {
    api: Value,
    seen: BTreeSet<(String, String)>,
}

impl Contract {
    fn new() -> Self {
        let mut api = serde_json::to_value(contract::openapi()).unwrap();
        // Clients must accept new fields, but here a field nobody described is a mistake.
        fn close(schema: &mut Value) {
            match schema {
                Value::Object(map) => {
                    map.values_mut().for_each(close);
                    if map.get("properties").is_some_and(Value::is_object) {
                        map.insert("additionalProperties".into(), false.into());
                    }
                }
                Value::Array(items) => items.iter_mut().for_each(close),
                _ => {}
            }
        }
        close(&mut api["components"]["schemas"]);
        let seen = BTreeSet::new();
        Self { api, seen }
    }

    fn check(&self, schema: &Value, body: &Value, what: &str) {
        let mut schema = schema.clone();
        schema["components"] = self.api["components"].clone();
        let validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&schema)
            .unwrap();
        let errors: Vec<String> = validator
            .iter_errors(body)
            .map(|e| format!("{e} at {}", e.instance_path()))
            .collect();
        assert!(errors.is_empty(), "{what}: {errors:#?}\n{body:#}");
    }

    fn check_event(&self, name: &str, body: &Value) {
        let schema = match name {
            "snapshot" | "update" => "MarketMessage",
            "heartbeat" => "Heartbeat",
            _ => panic!("undocumented event {name}"),
        };
        let schema = serde_json::json!({ "$ref": format!("#/components/schemas/{schema}") });
        self.check(&schema, body, name);
    }

    /// Checks status, headers, content type and body. Event streams are left unread.
    async fn answer(&mut self, path: &str, response: Response) -> Value {
        let path = path.split('?').next().unwrap();
        let status = response.status().as_u16().to_string();
        let what = format!("{path} {status}");
        let described = self.api["paths"][path]["get"]["responses"][&status].clone();
        assert!(described.is_object(), "undocumented: {what}");
        self.seen.insert((path.to_owned(), status));

        for (name, header) in described["headers"].as_object().into_iter().flatten() {
            let sent = response.headers()[name.as_str()].to_str().unwrap();
            let sent = match header["schema"]["type"].as_str() {
                Some("string") => sent.into(),
                _ => serde_json::from_str(sent).unwrap(),
            };
            self.check(&header["schema"], &sent, &format!("{what} {name}"));
        }
        let sent = response.headers()["content-type"].to_str().unwrap();
        let (kind, content) = described["content"]
            .as_object()
            .and_then(|content| content.iter().next())
            .unwrap();
        assert!(sent.starts_with(kind.as_str()), "{what} is {sent}");
        if kind != "application/json" {
            return Value::Null;
        }
        let body = response.json().await.unwrap();
        self.check(&content["schema"], &body, &what);
        body
    }

    async fn get(&mut self, service: &Service, path: &str) -> Value {
        self.answer(path, get(service, path).await).await
    }

    /// Asks until the request limit refuses, and checks that refusal. Asking once more could be
    /// allowed again already.
    async fn check_refusal(&mut self, service: &Service, path: &str) {
        let refusal = timeout(LIMIT, async {
            loop {
                // Together, so that a slow machine still asks faster than the allowance refills.
                let answers = join_all((0..50).map(|_| get(service, path))).await;
                if let Some(refusal) = answers.into_iter().find(|a| a.status() == 429) {
                    return refusal;
                }
            }
        });
        self.answer(path, refusal.await.expect("no request was refused"))
            .await;
    }

    /// Every documented answer that no request produced.
    fn unseen(&self) -> Vec<String> {
        let paths = self.api["paths"].as_object().unwrap();
        let all = paths.iter().flat_map(|(path, item)| {
            let answers = item["get"]["responses"].as_object().unwrap();
            answers.keys().map(|s| (path.clone(), s.clone()))
        });
        all.filter(|answer| !self.seen.contains(answer))
            .map(|(path, status)| format!("{path} {status}"))
            .collect()
    }
}

#[sqlx::test]
async fn every_documented_answer_is_real_and_matches_the_contract(pool: PgPool) {
    let mut contract = Contract::new();
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let url = pool.connect_options().to_url_lossy().to_string();
    let databases = Databases {
        recorder: Some(url.clone()),
        history: Some(url),
    };
    let mut config = sims.config(&dir);
    config.history.burst = 1000.0;
    let service = Service::start(config, databases).await;
    let mut viewer = service.stream().await;
    contract.get(&service, "/v1/stream").await;

    let usdt = "exchange=binance&pair=BTC/USDT";
    let seconds = |at: DateTime<Utc>| at.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    // Recording starts at the next whole second; trades before it are not part of the history.
    for quote in [
        usdt,
        "exchange=binance&pair=USDT/IDR",
        "exchange=indodax&pair=BTC/IDR",
    ] {
        let early = format!("/v1/history/at?{quote}&at=2020-01-01T00:00:00Z");
        eventually("recording has started", LIMIT, || async {
            let body = service.get(&early).await.1;
            let started = text(&body["error"]["recordingStartedAt"]);
            started
                .parse::<DateTime<Utc>>()
                .is_ok_and(|at| at < Utc::now())
        })
        .await;
    }
    eventually("all current", LIMIT, || service.all_current()).await;
    sims.indodax.trade("btcidr", "871000001", "0.1");
    sims.binance.trade("usdtidr", "18471", "0.1");
    sims.binance.trade("btcusdt", "47190.5", "0.1");
    let traded = seconds(Utc::now() + TimeDelta::seconds(1));
    let after_trade = format!("/v1/history/at?{usdt}&at={traded}");
    eventually("a converted price is in the history", LIMIT, || async {
        service.get(&after_trade).await.1["idr"]["value"].is_string()
    })
    .await;
    let mut events = BTreeSet::new();
    while events.len() < 3 {
        let event = viewer.next().await;
        contract.check_event(&event.name, &event.data);
        events.insert(event.name);
    }
    contract.get(&service, "/v1/markets").await;

    let (from, now) = (
        seconds(Utc::now() - TimeDelta::hours(1)),
        seconds(Utc::now()),
    );
    for quote in [usdt, "exchange=indodax&pair=BTC/IDR"] {
        let at = format!("/v1/history/at?{quote}&at={traded}");
        assert!(contract.get(&service, &at).await["price"].is_string());
        contract.get(&service, &at.replace(&traded, &now)).await;
        contract
            .get(&service, &at.replace("/at?", "/at?at=yesterday&"))
            .await;
        for interval in ["1s", "1m", "1h", "1d"] {
            for currency in ["", "&currency=original", "&currency=idr"] {
                let period = format!("from={from}&to={now}&interval={interval}{currency}");
                let path = format!("/v1/history?{quote}&{period}");
                let body = contract.get(&service, &path).await;
                // Summaries are written after the second they belong to.
                if interval == "1s" {
                    assert_ne!(body["points"].as_array().unwrap().len(), 0, "{path}");
                }
            }
        }
    }
    for (path, code) in [
        (
            "/v1/history/at?exchange=indodax&pair=BTC/IDR&at=2020-01-01T00:00:00Z",
            "before_recording",
        ),
        (
            "/v1/history/at?exchange=kraken&pair=BTC/IDR&at=2020-01-01T00:00:00Z",
            "not_found",
        ),
        (
            "/v1/history?exchange=indodax&pair=BTC/IDR&from=2020-01-01T00:00:00Z&to=2020-01-02T00:00:00Z&interval=1h",
            "before_recording",
        ),
        ("/v1/history?exchange=indodax&pair=BTC/IDR", "bad_request"),
    ] {
        assert_eq!(contract.get(&service, path).await["error"]["code"], code);
    }
    service.app.stop().await;

    // An interrupted exchange fills the fields that explain problems.
    let mut config = sims.config(&dir);
    config.history.burst = 2.0;
    config.server.max_streams_per_address = 1;
    let limited = Service::start(config, Databases::default()).await;
    eventually("all current", LIMIT, || limited.all_current()).await;
    sims.binance.go_silent(true);
    eventually("an interruption is reported", LIMIT, || async {
        limited.ops().await["disruptions"].as_array().unwrap().len() == 1
    })
    .await;
    let markets = contract.get(&limited, "/v1/markets").await;
    assert_ne!(
        find_quote(&markets, "binance", "BTC/USDT").unwrap()["statusReason"],
        Value::Null
    );
    for path in ["/livez", "/readyz", "/metrics", "/ops/status"] {
        contract.answer(path, limited.private(path).await).await;
    }
    let _viewer = limited.stream().await;
    contract.get(&limited, "/v1/stream").await;
    let history = "/v1/history?exchange=indodax&pair=BTC/IDR";
    for path in [history, &history.replace("y?", "y/at?")] {
        contract.get(&limited, path).await;
    }
    for path in [history, &history.replace("y?", "y/at?")] {
        contract.check_refusal(&limited, path).await;
    }
    contract.check_refusal(&limited, "/v1/markets").await;
    limited.app.stop().await;

    let mut config = sims.config(&dir);
    config.server.max_streams = 0;
    let full = Service::start(config, Databases::default()).await;
    contract.get(&full, "/v1/stream").await;
    full.app.stop().await;

    // The ports open just before initialisation ends, too briefly to ask in between.
    assert_eq!(contract.unseen(), ["/readyz 503"]);
}

#[test]
fn documented_examples_have_the_documented_form() {
    let contract = Contract::new();
    let mut checked = 0;
    for (path, item) in contract.api["paths"].as_object().unwrap() {
        for (status, answer) in item["get"]["responses"].as_object().unwrap() {
            let content = &answer["content"]["application/json"];
            if content.is_null() {
                continue;
            }
            let named = content["examples"].as_object().into_iter().flatten();
            let examples: Vec<&Value> = content
                .get("example")
                .into_iter()
                .chain(named.map(|(_, example)| &example["value"]))
                .collect();
            assert!(!examples.is_empty(), "{path} {status} has no example");
            for example in examples {
                contract.check(&content["schema"], example, &format!("{path} {status}"));
                checked += 1;
            }
        }
    }
    assert!(checked > 0);
}

/// Makes every change to the contract visible in review.
#[test]
fn the_published_contract_is_up_to_date() {
    let published = include_str!("../../docs/openapi.json");
    let generated = contract::openapi().to_pretty_json().unwrap();
    assert!(
        published.trim_end() == generated,
        "run `cargo run -- openapi > ../docs/openapi.json` and review the difference"
    );
}
