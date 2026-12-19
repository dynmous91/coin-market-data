//! Customer API: SSE stream and REST snapshot under `/v1`.

use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::Utc;
use rand::Rng;
use serde::Deserialize;
use serde_json::json;
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;
use tower_http::cors::{AllowOrigin, CorsLayer};

use super::{auth::Authenticator, limits::StreamLimits, problem::Problem};
use crate::{
    delivery::{
        Hub,
        wire::{self, Selection},
    },
    market::Markets,
};

const MAX_MARKETS: usize = 50;

pub struct PublicApi {
    pub hub: Hub,
    pub markets: Markets,
    pub auth: Authenticator,
    pub limits: Arc<StreamLimits>,
    pub allowed_origins: Vec<String>,
    pub heartbeat_interval: Duration,
    pub reconnect_spread: Duration,
    /// Cancelled when the node starts draining.
    pub drain: CancellationToken,
}

pub fn router(api: PublicApi) -> anyhow::Result<Router> {
    let origins: Vec<HeaderValue> = api.allowed_origins.iter().map(|o| o.parse()).collect::<Result<_, _>>()?;
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods([Method::GET])
        .allow_headers([header::AUTHORIZATION])
        .allow_credentials(true);
    Ok(Router::new()
        .route("/v1/stream", get(stream))
        .route("/v1/snapshot", get(snapshot))
        .route("/v1/markets", get(markets))
        .route("/v1/exchanges", get(exchanges))
        .fallback(async || Problem::new(StatusCode::NOT_FOUND, "no such resource"))
        .layer(cors)
        .with_state(Arc::new(api)))
}

#[derive(Deserialize)]
struct Subscribe {
    markets: Option<String>,
    convert: Option<String>,
}

type Params = Result<Query<Subscribe>, QueryRejection>;

impl PublicApi {
    fn selection(&self, params: Params) -> Result<Selection, Problem> {
        let Query(params) = params.map_err(|e| Problem::bad_request(e.body_text()))?;
        let convert = match params.convert.as_deref() {
            None => false,
            Some("IDR") => true,
            Some(_) => return Err(Problem::bad_request("convert supports only IDR")),
        };
        let list = params.markets.as_deref().unwrap_or("*");
        if list == "*" {
            return Ok(Selection { convert, ..Selection::all(self.markets.len()) });
        }
        if list.split(',').count() > MAX_MARKETS {
            return Err(Problem::bad_request(format!("at most {MAX_MARKETS} markets per request")));
        }
        let mut markets = 0;
        for id in list.split(',') {
            let index = self.markets.iter().position(|m| m.id == id);
            markets |= 1 << index.ok_or_else(|| Problem::bad_request("unknown market in the markets list"))?;
        }
        Ok(Selection { markets, convert })
    }

    /// A browser page on another site must not open a stream with the
    /// customer's cookie. Non-browser clients send no `Origin`.
    fn check_origin(&self, headers: &HeaderMap) -> Result<(), Problem> {
        match headers.get(header::ORIGIN) {
            Some(origin) if !self.allowed_origins.iter().any(|o| origin == o.as_str()) => {
                Err(Problem::new(StatusCode::FORBIDDEN, "origin not allowed"))
            }
            _ => Ok(()),
        }
    }
}

async fn stream(State(api): State<Arc<PublicApi>>, headers: HeaderMap, params: Params) -> Result<Response, Problem> {
    api.check_origin(&headers)?;
    let identity = api.auth.authenticate(&headers)?;
    let selection = api.selection(params)?;
    if api.drain.is_cancelled() {
        return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "this node is shutting down"));
    }
    let permit = api.limits.admit(identity.user)?;
    let lifetime = identity.expires_at.map(|at| (at - Utc::now()).to_std().unwrap_or_default());

    let mut subscription = api.hub.subscribe(selection);
    let sent_events = metrics::counter!("events_sent_total");
    let sent_bytes = metrics::counter!("bytes_sent_total");
    let events = async_stream::stream! {
        let _permit = permit;
        yield Bytes::from_static(b"retry: 2000\n\n");
        yield subscription.snapshot();
        let expired = async {
            match lifetime {
                Some(left) => sleep(left).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(expired);
        loop {
            let heartbeat_at = Instant::now() + api.heartbeat_interval;
            let (event, last) = tokio::select! {
                biased;
                () = api.drain.cancelled() => (reconnect(api.reconnect_spread), true),
                () = &mut expired => (Bytes::from_static(b"event: error\ndata: {\"code\":\"auth_expired\"}\n\n"), true),
                event = subscription.next() => match event {
                    Some(event) => (event, false),
                    None => break,
                },
                () = sleep_until(heartbeat_at) => (subscription.heartbeat(), false),
            };
            sent_events.increment(1);
            sent_bytes.increment(event.len() as u64);
            yield event;
            if last {
                break;
            }
        }
    };
    use futures_util::StreamExt;
    let headers = [
        (header::CONTENT_TYPE, "text/event-stream"),
        (header::CACHE_CONTROL, "no-store"),
        // Stops nginx-style proxies from buffering the stream.
        (HeaderName::from_static("x-accel-buffering"), "no"),
    ];
    Ok((headers, Body::from_stream(events.map(Ok::<_, Infallible>))).into_response())
}

/// Spreads customers of a draining node over time, so they do not all land on
/// the remaining nodes at once.
fn reconnect(spread: Duration) -> Bytes {
    let ms = rand::rng().random_range(0..=spread.as_millis() as u64);
    format!("event: reconnect\ndata: {{\"reason\":\"deploy\",\"retry_after_ms\":{ms}}}\n\n").into()
}

async fn snapshot(State(api): State<Arc<PublicApi>>, params: Params) -> Result<Response, Problem> {
    let selection = api.selection(params)?;
    let body = api.hub.baseline().snapshot(selection, 1);
    Ok((cache("public, max-age=1"), [(header::CONTENT_TYPE, "application/json")], body).into_response())
}

async fn markets(State(api): State<Arc<PublicApi>>) -> Response {
    let markets: Vec<_> = api.markets.iter().map(|m| wire::market(m)).collect();
    (cache("public, max-age=60"), Json(json!({ "markets": markets }))).into_response()
}

async fn exchanges(State(api): State<Arc<PublicApi>>) -> Response {
    let baseline = api.hub.baseline();
    let exchanges = wire::exchanges(&baseline.view, Selection::all(api.markets.len()));
    (cache("public, max-age=1"), Json(json!({ "exchanges": exchanges }))).into_response()
}

fn cache(value: &'static str) -> [(HeaderName, &'static str); 1] {
    [(header::CACHE_CONTROL, value)]
}
