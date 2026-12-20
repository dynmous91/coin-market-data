//! Private endpoints for operators: health, metrics and exchange status.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use serde::Serialize;
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};

use crate::{
    contract,
    history::{CurrentRole, Queue, Role},
    live::StreamLimits,
    market::{Disruption, ExchangeHealth, Market, Reason, Status},
    telemetry::identity,
};

pub const OPERATIONS: &str = "Operations";

#[derive(Clone)]
pub struct OpsState {
    pub market: Arc<Market>,
    pub streams: Arc<StreamLimits>,
    /// `None` when the service runs without recording.
    pub queue: Option<Arc<Queue>>,
    pub role: CurrentRole,
    pub metrics: Option<PrometheusHandle>,
    pub ready: Arc<AtomicBool>,
    pub started_at: DateTime<Utc>,
}

pub fn install_metrics() -> anyhow::Result<PrometheusHandle> {
    const DELAYS: &[f64] = &[
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 2.0, 5.0, 10.0,
    ];
    const SIZES: &[f64] = &[256.0, 512.0, 1024.0, 2048.0, 4096.0, 8192.0];
    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Suffix("_seconds".into()), DELAYS)?
        .set_buckets_for_metric(Matcher::Suffix("_bytes".into()), SIZES)?
        .install_recorder()?;
    describe_metrics();
    let identity = identity();
    gauge!("service_build_info",
        "version" => identity.version,
        "revision" => identity.revision.as_str(),
        "environment" => identity.environment.as_str(),
        "service_instance" => identity.instance.as_str(),
    )
    .set(1.0);
    gauge!("service_start_time_seconds").set(Utc::now().timestamp() as f64);
    Ok(handle)
}

/// `/metrics` carries these explanations, so they cannot get lost.
fn describe_metrics() {
    for (name, meaning) in [
        (
            "process_cpu_seconds_total",
            "Processor time used by this copy",
        ),
        (
            "disruptions_total",
            "Interruptions of an exchange, by first cause",
        ),
        (
            "feed_audit_mismatches_total",
            "Subscriptions that had silently stopped, found by asking the exchange",
        ),
        (
            "feed_gaps_total",
            "Times that trades were missed on a working connection",
        ),
        (
            "feed_reconnects_total",
            "Lost connections and failed attempts to connect",
        ),
        (
            "feed_rejected_total",
            "Messages and trades refused as malformed, implausible or unconfirmed",
        ),
        (
            "gap_repair_errors_total",
            "Faults in the database during gap repair; not outages",
        ),
        ("gap_repairs_total", "Steps of gap repair, by result"),
        (
            "history_query_errors_total",
            "History requests that the database failed",
        ),
        (
            "history_write_errors_total",
            "Failed attempts to store records; they stay queued",
        ),
        (
            "http_requests_total",
            "Answers on the public port, by endpoint and status; `page` is everything outside the API",
        ),
        (
            "log_lines_dropped_total",
            "Log lines lost because nothing read them in time",
        ),
        (
            "recorder_overloads_total",
            "Times that trades arrived faster than they could be recorded",
        ),
        (
            "recorder_queue_errors_total",
            "Failed writes to the disk queue",
        ),
        (
            "shared_market_trades_total",
            "Trades seen on both Binance and Tokocrypto, by whether the prices match",
        ),
        (
            "slow_viewer_disconnects_total",
            "Connections closed because the viewer stopped reading",
        ),
        ("updates_published_total", "Updates sent to viewers"),
        (
            "viewer_resyncs_total",
            "Snapshots sent to viewers that fell behind",
        ),
    ] {
        describe_counter!(name, meaning);
    }
    for (name, meaning) in [
        (
            "audit_available",
            "1 if the exchange's REST service answered the last check",
        ),
        (
            "daily_check_differences",
            "Minutes of yesterday that differ from the exchange's own history",
        ),
        (
            "history_completeness_ratio",
            "Recorded share of the time since recording began",
        ),
        (
            "history_database_up",
            "1 if the last attempt to use the recording database worked",
        ),
        (
            "history_last_write_timestamp_seconds",
            "When records were last stored",
        ),
        (
            "quotation_confirmed_age_seconds",
            "Time since the feed was last known to work",
        ),
        ("quotation_current", "1 if the quotation is current"),
        (
            "quotation_trade_age_seconds",
            "Time since the last trade; high in a quiet market",
        ),
        ("process_resident_memory_bytes", "Memory used by this copy"),
        ("process_open_fds", "Open files and connections"),
        ("process_max_fds", "Most files and connections allowed"),
        ("recorder_active", "1 if this copy of the service records"),
        (
            "recorder_queue_bytes",
            "Records on disk that the database does not have yet",
        ),
        (
            "recorder_queue_failed",
            "1 if the disk queue cannot be written",
        ),
        ("recording_delay_seconds", "How far the history is behind"),
        ("recording_open_gaps", "Gaps waiting for repair"),
        (
            "service_build_info",
            "Always 1; the labels say which copy, version and commit is running, and where",
        ),
        ("service_start_time_seconds", "When this copy started"),
        ("viewers_connected", "Open streams"),
    ] {
        describe_gauge!(name, meaning);
    }
    for (name, meaning) in [
        (
            "exchange_delay_seconds",
            "From the exchange's trade time to receipt",
        ),
        ("history_query_seconds", "Successful history lookups"),
        ("history_write_seconds", "Storing one batch of records"),
        (
            "http_request_seconds",
            "From request to the start of the answer, by endpoint",
        ),
        (
            "publish_delay_seconds",
            "From receipt of a trade to sending it",
        ),
        ("update_bytes", "Size of an update"),
    ] {
        describe_histogram!(name, meaning);
    }
}

/// Under the names that Prometheus's own client libraries use. What the system does not tell is
/// left out.
fn measure_process() {
    let process = metrics_process::collector::collect();
    if let Some(seconds) = process.cpu_seconds_total {
        // Whole seconds: a counter here cannot hold fractions.
        counter!("process_cpu_seconds_total").absolute(seconds as u64);
    }
    for (name, value) in [
        (
            "process_resident_memory_bytes",
            process.resident_memory_bytes,
        ),
        ("process_open_fds", process.open_fds),
        ("process_max_fds", process.max_fds),
    ] {
        if let Some(value) = value {
            gauge!(name).set(value as f64);
        }
    }
}

/// Every private endpoint, with its description.
pub fn routes() -> OpenApiRouter<OpsState> {
    OpenApiRouter::new()
        .routes(routes!(livez))
        .routes(routes!(readyz))
        .routes(routes!(metrics))
        .routes(routes!(status))
}

pub fn router(state: OpsState) -> Router {
    Router::from(routes())
        .with_state(state)
        .merge(contract::reference())
}

/// Is the process alive?
///
/// Restart the service when this does not answer.
///
/// Requirements: FR-09.
#[utoipa::path(get, path = "/livez", tag = OPERATIONS,
    responses((status = 200, description = "Alive.", body = String, example = "ok\n")))]
async fn livez() -> &'static str {
    "ok\n"
}

/// Can it receive requests?
///
/// Ready once initialised. Exchange and database outages do not change this, because they must not
/// take the whole service out; see `/ops/status` for those.
///
/// Requirements: FR-07, FR-09; AC-04, AC-15.
#[utoipa::path(get, path = "/readyz", tag = OPERATIONS, responses(
    (status = 200, description = "Ready.", body = String, example = "ready\n"),
    (status = 503, description = "Still starting.", body = String, example = "starting\n"),
))]
async fn readyz(State(state): State<OpsState>) -> Response {
    if state.ready.load(Ordering::Relaxed) {
        "ready\n".into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "starting\n").into_response()
    }
}

/// Measurements for Prometheus
///
/// Requirements: FR-09.
#[utoipa::path(get, path = "/metrics", tag = OPERATIONS,
    responses((status = 200, description = "Prometheus text format.", body = String)))]
async fn metrics(State(state): State<OpsState>) -> Response {
    measure_process();
    let text = state.metrics.map(|m| m.render()).unwrap_or_default();
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}

/// This copy of the service, as an operator sees it.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct ServiceStatus {
    started_at: DateTime<Utc>,
    exchanges: Vec<ExchangeHealth>,
    quotations: Vec<QuotationHealth>,
    /// Recent interruptions since this copy started, including any that still last.
    disruptions: Vec<Disruption>,
    /// Open streams.
    viewers: usize,
    recording: Recording,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct QuotationHealth {
    #[schema(value_type = String, example = "binance")]
    exchange: Arc<str>,
    #[schema(example = "BTC/USDT")]
    pair: String,
    status: Status,
    /// Null when current.
    #[schema(required)]
    reason: Option<Reason>,
    /// When `status` last changed.
    since: DateTime<Utc>,
    /// When the feed was last known to be working.
    #[schema(required)]
    last_confirmed_at: Option<DateTime<Utc>>,
    #[schema(required)]
    last_trade_at: Option<DateTime<Utc>>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct Recording {
    /// False when the service runs without a recording database.
    enabled: bool,
    /// Null when recording is not enabled.
    #[schema(required)]
    role: Option<Role>,
    /// Records on disk that the database does not have yet. Growth means it is not accepting
    /// them. Null when recording is not enabled.
    #[schema(required)]
    queue_bytes: Option<u64>,
}

/// What is wrong, since when, and did it recover?
///
/// Requirements: FR-09, FR-10; AC-08.
#[utoipa::path(get, path = "/ops/status", tag = OPERATIONS,
    responses((status = 200, description = "The state now.", body = ServiceStatus,
        example = json!(contract::examples::interrupted_service()))))]
async fn status(State(state): State<OpsState>) -> Json<ServiceStatus> {
    let view = state.market.view(Utc::now());
    let quotations = view.quotes.into_iter().map(|q| QuotationHealth {
        exchange: q.exchange,
        pair: q.pair,
        status: q.status,
        reason: q.status_reason,
        since: q.status_since,
        last_confirmed_at: q.feed_confirmed_at,
        last_trade_at: q.last_trade_at,
    });
    Json(ServiceStatus {
        started_at: state.started_at,
        exchanges: state.market.exchange_health(),
        quotations: quotations.collect(),
        disruptions: state.market.disruptions(),
        viewers: state.streams.open(),
        recording: Recording {
            enabled: state.queue.is_some(),
            role: state.queue.as_ref().map(|_| state.role.get()),
            queue_bytes: state.queue.map(|q| q.bytes()),
        },
    })
}
