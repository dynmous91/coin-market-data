//! PT-02: bounded admission spike, overload isolation and recovery. Local simulators only.
//! Run separately from capacity/soak tests; requires at least 4096 open file descriptors.
mod support;

use market_data::app::Databases;
use futures_util::{StreamExt, stream};
use reqwest::{Response, StatusCode};
use std::time::Duration;
use support::{Exchanges, Service, eventually, text};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, timeout},
};

const DEADLINE: Duration = Duration::from_secs(30);
const BASELINE: usize = 1000;
const CAP: usize = 1200;
const EXCESS: usize = 300;

async fn request(service: &Service, id: usize) -> Response {
    let address = format!("10.1.{}.{}", id / 250, id % 250 + 1);
    timeout(
        Duration::from_secs(5),
        service
            .http
            .get(format!("http://{}/v1/stream", service.app.public_addr))
            .header("x-forwarded-for", address)
            .send(),
    )
    .await
    .expect("stream request timed out")
    .expect("stream request failed")
}

async fn admit(service: &Service, ids: std::ops::Range<usize>, readers: &mut JoinSet<()>) {
    let mut responses = stream::iter(ids)
        .map(|id| request(service, id))
        .buffer_unordered(64);
    while let Some(mut response) = responses.next().await {
        assert_eq!(response.status(), StatusCode::OK);
        readers.spawn(async move { while let Ok(Some(_)) = response.chunk().await {} });
    }
}

async fn reject_wave(service: &Service) -> usize {
    let mut responses = stream::iter(CAP..CAP + EXCESS)
        .map(|id| request(service, id))
        .buffer_unordered(64);
    let mut rejected = 0;
    while let Some(response) = responses.next().await {
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["retry-after"], "5");
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], "at_capacity");
        rejected += 1;
    }
    rejected
}

#[tokio::test(flavor = "multi_thread")]
async fn spike_above_production_stream_limit_preserves_live_service_and_recovers() {
    // Bound all phases, including network reads; no actual exchange or production DB is used.
    timeout(Duration::from_secs(180), async {
        let sims = Exchanges::start().await;
        let dir = tempfile::tempdir().unwrap();
        let mut config = sims.config(&dir);
        assert_eq!(config.server.max_streams, CAP, "review workload when the default changes");
        config.server.trust_forwarded_for = true;
        let service = Service::start(config, Databases::default()).await;
        eventually("all markets current", DEADLINE, || service.all_current()).await;
        let mut canary = service.stream().await;
        assert_eq!(canary.next().await.name, "snapshot");
        let mut baseline = JoinSet::new();
        let mut surge = JoinSet::new();
        admit(&service, 1..BASELINE, &mut baseline).await;
        assert_eq!(service.ops().await["viewers"], BASELINE);
        // A simultaneous burst reaches the actual configured admission ceiling.
        admit(&service, BASELINE..CAP, &mut surge).await;
        assert_eq!(service.ops().await["viewers"], CAP);
        let mut delays = Vec::new();
        let mut rejected = 0;
        for i in 1..=20 {
            let price = (871_000_000_u64 + i).to_string();
            let start = Instant::now();
            sims.indodax.trade("btcidr", &price, "0.1");
            let (event, refusals) = tokio::join!(
                canary.until("indodax", "BTC/IDR", |q| text(&q["price"]) == price),
                reject_wave(&service),
            );
            delays.push(event.at.duration_since(start).as_millis());
            rejected += refusals;
            assert_eq!(service.ops().await["viewers"], CAP);
            assert!(service.all_current().await);
            // Check that no admitted reader has ended (including task panics).
            assert!(baseline.try_join_next().is_none(), "baseline viewer disconnected");
            assert!(surge.try_join_next().is_none(), "surge viewer disconnected");
            sleep(Duration::from_millis(100)).await;
        }
        delays.sort_unstable();
        let p95 = delays[18]; // nearest-rank p95 of 20 changes
        assert!(p95 <= 1000, "canary SSE p95 {p95} ms");
        assert_eq!(rejected, 20 * EXCESS);
        // Remove the 200 surge viewers, then prove those exact slots can be reused.
        let recovery_started = Instant::now();
        surge.shutdown().await;
        eventually("surge slots released", DEADLINE, || async {
            service.ops().await["viewers"] == BASELINE
        }).await;
        admit(&service, BASELINE..CAP, &mut surge).await;
        let recovery = recovery_started.elapsed();
        assert!(recovery <= DEADLINE, "readmission took {recovery:?}");
        assert_eq!(service.ops().await["viewers"], CAP);
        assert!(service.all_current().await);
        assert!(baseline.try_join_next().is_none(), "baseline viewer disconnected after recovery");
        println!("PT-02: admitted={CAP}, rejected={rejected}, canary_sse_p95_ms={p95}, readmission_ms={}", recovery.as_millis());
        surge.shutdown().await;
        baseline.shutdown().await;
        drop(canary);
        service.app.stop().await;
    }).await.expect("stress test exceeded its 180-second safety limit");
}
