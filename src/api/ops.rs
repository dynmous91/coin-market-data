//! Operator API, metrics, and probes. Bound to an internal address.

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Utc};
use metrics_exporter_prometheus::PrometheusHandle;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};

use super::problem::Problem;
use crate::{exchange::Feed, state};

pub struct OpsApi {
    pub node_id: String,
    pub state: mpsc::Sender<state::Query>,
    pub feeds: Vec<Arc<Feed>>,
    pub ready: watch::Receiver<bool>,
    pub metrics: PrometheusHandle,
}

pub fn router(api: OpsApi) -> Router {
    Router::new()
        .route("/healthz", get(async || "ok"))
        .route("/readyz", get(readyz))
        .route("/metrics", get(async |State(api): State<Arc<OpsApi>>| api.metrics.render()))
        .route("/ops/v1/feeds", get(feeds))
        .route("/ops/v1/events", get(events))
        .with_state(Arc::new(api))
}

async fn readyz(State(api): State<Arc<OpsApi>>) -> Response {
    match *api.ready.borrow() {
        true => "ready".into_response(),
        false => (StatusCode::SERVICE_UNAVAILABLE, "not ready").into_response(),
    }
}

impl OpsApi {
    async fn ask<T>(&self, query: impl FnOnce(oneshot::Sender<T>) -> state::Query) -> Result<T, Problem> {
        let stopped = || Problem::new(StatusCode::SERVICE_UNAVAILABLE, "state task is not running");
        let (tx, rx) = oneshot::channel();
        self.state.send(query(tx)).await.map_err(|_| stopped())?;
        rx.await.map_err(|_| stopped())
    }
}

async fn feeds(State(api): State<Arc<OpsApi>>) -> Result<Response, Problem> {
    let connections = api.ask(state::Query::Connections).await?;
    let limits: Vec<_> = api.feeds.iter().map(|f| f.limits()).collect();
    Ok(Json(json!({ "node_id": api.node_id, "connections": connections, "limits": limits })).into_response())
}

#[derive(Deserialize)]
struct EventFilter {
    scope: Option<String>,
    id: Option<String>,
    since: Option<DateTime<Utc>>,
}

/// Newest first, at most 1,000 per response.
async fn events(
    State(api): State<Arc<OpsApi>>,
    filter: Result<Query<EventFilter>, QueryRejection>,
) -> Result<Response, Problem> {
    let Query(filter) = filter.map_err(|e| Problem::bad_request(e.body_text()))?;
    let mut events = api.ask(state::Query::Events).await?;
    events.reverse();
    events.retain(|e| {
        filter.scope.as_ref().is_none_or(|s| e.scope == s)
            && filter.id.as_ref().is_none_or(|id| e.scope_id == *id)
            && filter.since.is_none_or(|at| e.at >= at)
    });
    events.truncate(1_000);
    Ok(Json(json!({ "node_id": api.node_id, "events": events })).into_response())
}
