//! What an operator can find out from the log and the metrics, read as they are really written.

mod support;

use std::{
    collections::BTreeSet,
    io,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use market_data::{
    app::{App, Databases},
    ops,
    telemetry::{LogFormat, identity, output, subscriber},
};
use metrics_exporter_prometheus::PrometheusHandle;
use serde_json::Value;
use sqlx::{ConnectOptions, PgPool};
use support::{Exchanges, Service, eventually, text};
use tracing_subscriber::EnvFilter;

const LIMIT: Duration = Duration::from_secs(60);

/// Everything logged by this test program. Tests share it, because a process has one log.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// Every line must be a JSON object with the fields that searches rely on.
    fn events(&self, name: &str) -> Vec<Value> {
        let text = self.text();
        let lines = text.lines().map(|line| {
            let event: Value = serde_json::from_str(line).unwrap();
            for field in [
                "timestamp",
                "level",
                "message",
                "service.name",
                "service.version",
                "service.instance.id",
                "deployment.environment.name",
            ] {
                assert!(event[field].is_string(), "{field} is missing: {line}");
            }
            event
        });
        lines.filter(|e| e["event"] == name).collect()
    }
}

fn start_telemetry() -> (Log, PrometheusHandle) {
    static STARTED: OnceLock<(Log, PrometheusHandle)> = OnceLock::new();
    STARTED
        .get_or_init(|| {
            let log = Log::default();
            let writer = log.clone();
            let filter = EnvFilter::new("info,market_data::live=debug");
            let output = output(LogFormat::Json, move || writer.clone());
            tracing::subscriber::set_global_default(subscriber(filter, vec![output])).unwrap();
            (log, ops::install_metrics().unwrap())
        })
        .clone()
}

#[tokio::test]
async fn a_request_number_leads_to_the_cause_of_a_failure() {
    let (log, metrics) = start_telemetry();
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let databases = Databases {
        recorder: None,
        // Nothing listens there.
        history: Some("postgres://reader:secret-password@127.0.0.1:1/market".into()),
    };
    let app = App::start(sims.config(&dir), databases, Some(metrics))
        .await
        .unwrap();
    let service = Service {
        app,
        http: reqwest::Client::new(),
    };
    let at = "/v1/history/at?exchange=indodax&pair=BTC/IDR&at=2026-12-19T00:00:00Z";
    let ask = async |path: &str| {
        let url = format!("http://{}{path}", service.app.public_addr);
        let request = service
            .http
            .get(url)
            .header("x-request-id", "chosen-by-client");
        let response = request.send().await.unwrap();
        let id = response.headers()["x-request-id"].to_str().unwrap();
        (response.status().as_u16(), id.to_owned())
    };
    // At the same time, so that mixed-up numbers would show.
    let answers = futures_util::future::join_all((0..5).map(|_| ask(at))).await;
    let ids: BTreeSet<&String> = answers.iter().map(|(_, id)| id).collect();
    assert_eq!(ids.len(), 5, "every request has its own number: {ids:?}");
    for (status, id) in &answers {
        assert_eq!(*status, 503);
        let of_request = |name| {
            let mut events = log.events(name);
            events.retain(|e| e["span"]["request_id"] == **id);
            assert_eq!(events.len(), 1, "{name} for {id}");
            events.remove(0)
        };
        let cause = of_request("history.query.failed");
        assert_eq!(cause["level"], "WARN");
        assert!(!text(&cause["error"]).is_empty());
        assert_eq!(cause["span"]["endpoint"], "/v1/history/at");
        assert_eq!(of_request("http.request.completed")["status"], 503);
    }
    assert_eq!(ask("/v1/unknown").await.0, 404);

    let measured = service.private("/metrics").await.text().await.unwrap();
    for line in [
        r#"http_requests_total{endpoint="/v1/history/at",status="503"} 5"#,
        // Addresses that do not exist must not each become a measurement of their own.
        r#"http_requests_total{endpoint="page",status="404"} 1"#,
    ] {
        assert!(measured.contains(line), "{line} is not in\n{measured}");
    }
    let build = format!(
        r#"service_build_info{{version="{}",revision=""#,
        identity().version
    );
    assert!(measured.contains(&build), "{build} is not in\n{measured}");
    for line in measured.lines() {
        if let Some(name) = line
            .strip_prefix("# TYPE ")
            .and_then(|l| l.split(' ').next())
        {
            let help = format!("# HELP {name} ");
            assert!(measured.contains(&help), "{name} is not explained");
        }
    }
    service.app.stop().await;
    let log = log.text();
    assert!(!log.contains("secret-password") && !log.contains("chosen-by-client"));
}

#[sqlx::test]
async fn an_interruption_can_be_followed_until_its_repair(pool: PgPool) {
    let (log, _) = start_telemetry();
    let sims = Exchanges::start().await;
    let dir = tempfile::tempdir().unwrap();
    let url = pool.connect_options().to_url_lossy().to_string();
    let databases = Databases {
        recorder: Some(url.clone()),
        history: Some(url),
    };
    let service = Service::start(sims.config(&dir), databases).await;
    eventually("all current", LIMIT, || service.all_current()).await;
    let recorded = "SELECT count(*) FROM quotation WHERE recorded_through < now()";
    let count = async |sql: &str| {
        let (n,): (i64,) = sqlx::query_as(sql).fetch_one(&pool).await.unwrap();
        n
    };
    eventually("recording has begun", LIMIT, || async {
        count(recorded).await == 9
    })
    .await;

    sims.tokocrypto.disconnect();
    sims.tokocrypto.trade_unseen("btcusdt", "47190.5", "0.1");
    eventually("the gaps are repaired", LIMIT, || async {
        count("SELECT count(*) FROM recording_gap WHERE state = 'repaired'").await >= 3
    })
    .await;
    service.app.stop().await;

    let of_exchange = |name| {
        let mut events = log.events(name);
        events.retain(|e| e["exchange"] == "tokocrypto");
        assert!(!events.is_empty(), "{name}\n{}", log.text());
        events
    };
    let lost = &of_exchange("feed.disconnected")[0];
    let connection = lost["connection"].as_u64().unwrap();
    assert!(lost["lasted_ms"].is_u64() && lost["retry_in_ms"].is_u64());
    let connected = of_exchange("feed.connected");
    for expected in [connection, connection + 1] {
        assert!(connected.iter().any(|e| e["connection"] == expected));
    }
    of_exchange("exchange.disruption.started");
    assert!(of_exchange("exchange.disruption.ended")[0]["duration_ms"].is_i64());

    // The same number from the beginning of a gap to its end.
    let repaired = of_exchange("recording.gap.repaired");
    for opened in of_exchange("recording.gap.opened") {
        let end = repaired.iter().find(|e| e["gap"] == opened["gap"]);
        let end = end.unwrap_or_else(|| panic!("no repair of {opened}"));
        assert_eq!(end["pair"], opened["pair"]);
        assert_eq!(end["detail"], "second");
        assert!(text(&opened["timestamp"]) < text(&end["timestamp"]));
    }
}
