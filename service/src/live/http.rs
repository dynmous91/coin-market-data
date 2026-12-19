//! The public API.

use std::{
    convert::Infallible,
    net::IpAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    body::Body,
    extract::{ConnectInfo, MatchedPath, Query, Request, State, rejection::QueryRejection},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::Stream;
use metrics::{counter, histogram};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time::sleep};
use tokio_util::sync::CancellationToken;
use tower_http::{services::ServeDir, set_header::SetResponseHeaderLayer};
use tracing::Instrument;
use utoipa::{IntoParams, IntoResponses, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};

use super::{
    limits::{Peer, RateLimit, StreamLimits, StreamPermit, StreamRefusal},
    publisher::{Heartbeat, MarketMessage, Published, event, json},
};
use crate::{
    config::Config,
    contract::examples,
    history::{History, HistoryError, Interval, Period, PeriodQuery, PriceAt},
    market::{Catalog, QuoteIdx},
    telemetry::millis,
};

const CONTENT_SECURITY_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
     img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; \
     frame-ancestors 'none'";
pub const LIVE: &str = "Live prices";
pub const HISTORY: &str = "Price history";
/// Snapshot requests are cheap, but still bounded per address.
const SNAPSHOTS_PER_SECOND: f64 = 20.0;
const SNAPSHOT_BURST: f64 = 100.0;
const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

#[derive(Clone)]
pub struct ApiState(Arc<Inner>);

struct Inner {
    catalog: Arc<Catalog>,
    published: watch::Receiver<Published>,
    history: Option<History>,
    streams: Arc<StreamLimits>,
    snapshot_rate: RateLimit,
    history_rate: RateLimit,
    heartbeat: Duration,
    trust_forwarded_for: bool,
    cancel: CancellationToken,
}

impl ApiState {
    pub fn new(
        config: &Config,
        catalog: Arc<Catalog>,
        published: watch::Receiver<Published>,
        history: Option<History>,
        streams: Arc<StreamLimits>,
        cancel: CancellationToken,
    ) -> Self {
        Self(Arc::new(Inner {
            catalog,
            published,
            history,
            streams,
            snapshot_rate: RateLimit::new(SNAPSHOTS_PER_SECOND, SNAPSHOT_BURST),
            history_rate: RateLimit::new(config.history.requests_per_second, config.history.burst),
            heartbeat: config.market.heartbeat_interval,
            trust_forwarded_for: config.server.trust_forwarded_for,
            cancel,
        }))
    }
}

/// Every public endpoint, with its description.
pub fn routes() -> OpenApiRouter<ApiState> {
    OpenApiRouter::new()
        .routes(routes!(markets))
        .routes(routes!(stream))
        .routes(routes!(history))
        .routes(routes!(history_at))
}

pub fn router(state: ApiState, config: &Config) -> Router {
    let mut router = Router::from(routes()).with_state(state);
    if let Some(dir) = &config.server.static_dir {
        router = router.fallback_service(ServeDir::new(dir));
    }
    let set = |name, value| SetResponseHeaderLayer::if_not_present(name, value);
    router
        .layer(set(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(CONTENT_SECURITY_POLICY),
        ))
        .layer(set(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ))
        .layer(set(
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        ))
        .layer(middleware::from_fn(observe))
}

/// Numbers and measures every request. Whatever a handler logs carries the same number as the
/// answer, so a customer's report leads to its cause.
async fn observe(request: Request, next: Next) -> Response {
    // Always our own: a client could send a misleading one.
    let id = format!("{:016x}", rand::random::<u64>());
    let endpoint = match request.extensions().get::<MatchedPath>() {
        Some(path) => path.as_str().to_owned(),
        None => "page".to_owned(), // files, and addresses that do not exist
    };
    // The highest level, so that the number is present however little is logged.
    let span = tracing::error_span!("request", request_id = %id, %endpoint);
    let started = Instant::now();
    let mut response = next.run(request).instrument(span.clone()).await;
    let (elapsed, status) = (started.elapsed(), response.status().as_u16());

    histogram!("http_request_seconds", "endpoint" => endpoint.clone()).record(elapsed);
    counter!("http_requests_total", "endpoint" => endpoint, "status" => status.to_string())
        .increment(1);
    // Only on request: at full load this would be thousands of lines a second.
    span.in_scope(|| {
        tracing::debug!(
            event = "http.request.completed",
            status,
            duration_ms = millis(elapsed),
            "answered"
        );
    });
    if let Ok(id) = HeaderValue::from_str(&id) {
        response.headers_mut().insert(REQUEST_ID, id);
    }
    response
}

enum ApiError {
    BadRequest(String),
    NotFound(String),
    BeforeRecording(Option<DateTime<Utc>>),
    TooManyRequests,
    AtCapacity,
    HistoryUnavailable,
}

/// The body of every error.
#[derive(Serialize, ToSchema)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct ErrorDetail {
    /// Decide by this, not by `message`.
    code: ErrorCode,
    /// An explanation for developers. The wording may change.
    message: String,
    /// Only with `before_recording`: the earliest moment that can be asked about, or null if
    /// nothing was recorded yet.
    #[schema(value_type = Option<DateTime<Utc>>)]
    #[serde(skip_serializing_if = "Option::is_none")]
    recording_started_at: Option<Option<DateTime<Utc>>>,
}

/// `bad_request`: a parameter is missing or invalid, or `at` is in the future.
/// `not_found`: this exchange and pair are not supported.
/// `before_recording`: supported, but the time is before its recording began.
/// `too_many_requests`: this client's allowance is used up.
/// `at_capacity`: the service has no room for another viewer.
/// `history_unavailable`: history cannot be read now; live prices still work.
#[derive(Clone, Copy, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ErrorCode {
    BadRequest,
    NotFound,
    BeforeRecording,
    TooManyRequests,
    AtCapacity,
    HistoryUnavailable,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let retry_after = match self {
            Self::TooManyRequests => Some("1"),
            Self::AtCapacity | Self::HistoryUnavailable => Some("5"),
            _ => None,
        };
        let recording_started_at = match self {
            Self::BeforeRecording(started) => Some(started),
            _ => None,
        };
        let (status, code, message) = match self {
            Self::BadRequest(why) => (StatusCode::BAD_REQUEST, ErrorCode::BadRequest, why),
            Self::NotFound(what) => (StatusCode::NOT_FOUND, ErrorCode::NotFound, what),
            Self::BeforeRecording(_) => (
                StatusCode::NOT_FOUND,
                ErrorCode::BeforeRecording,
                "no prices were recorded at that time".into(),
            ),
            Self::TooManyRequests => (
                StatusCode::TOO_MANY_REQUESTS,
                ErrorCode::TooManyRequests,
                "slow down and try again".into(),
            ),
            Self::AtCapacity => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::AtCapacity,
                "the service is full; try again shortly".into(),
            ),
            Self::HistoryUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::HistoryUnavailable,
                "price history is temporarily unavailable; live prices still work".into(),
            ),
        };
        let error = ErrorDetail {
            code,
            message,
            recording_started_at,
        };
        let mut response = (status, Json(ErrorBody { error })).into_response();
        if let Some(seconds) = retry_after {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static(seconds));
        }
        response
    }
}

/// What both history endpoints can refuse with.
#[derive(IntoResponses)]
#[allow(dead_code)] // describes responses; `ApiError` sends them
enum HistoryRefusal {
    /// A parameter is missing or invalid (`bad_request`).
    #[response(status = 400, example = json!(examples::error("bad_request",
        "the requested time is in the future")))]
    Invalid(ErrorBody),
    /// The exchange and pair are not supported (`not_found`), or recording had not started yet
    /// (`before_recording`).
    #[response(status = 404, examples(
        ("Before recording" = (value = json!(examples::before_recording()))),
        ("Not supported" = (value = json!(examples::error("not_found",
            "ETH/IDR on indodax is not supported")))),
    ))]
    Missing(ErrorBody),
    /// More than 5 requests a second from one address, after a first 20 (`too_many_requests`).
    #[response(status = 429, headers(("Retry-After" = u32, description = "Seconds to wait")),
        example = json!(examples::error("too_many_requests", "slow down and try again")))]
    TooMany(ErrorBody),
    /// The database does not answer, or the service runs without history
    /// (`history_unavailable`).
    #[response(status = 503, headers(("Retry-After" = u32, description = "Seconds to wait")),
        example = json!(examples::error("history_unavailable",
            "price history is temporarily unavailable; live prices still work")))]
    Unavailable(ErrorBody),
}

impl From<HistoryError> for ApiError {
    fn from(error: HistoryError) -> Self {
        match error {
            HistoryError::Invalid(why) => Self::BadRequest(why.into()),
            HistoryError::BeforeRecording(started) => Self::BeforeRecording(started),
            HistoryError::Unavailable(error) => {
                counter!("history_query_errors_total").increment(1);
                tracing::warn!(event = "history.query.failed", %error, "history query failed");
                Self::HistoryUnavailable
            }
        }
    }
}

impl From<QueryRejection> for ApiError {
    fn from(error: QueryRejection) -> Self {
        Self::BadRequest(error.body_text())
    }
}

impl Inner {
    fn client(&self, Peer(peer): Peer, headers: &HeaderMap) -> IpAddr {
        // The last entry is the one our own proxy appended; earlier ones can be forged.
        let forwarded = || {
            let value = headers.get_all("x-forwarded-for").iter().next_back()?;
            value.to_str().ok()?.rsplit(',').next()?.trim().parse().ok()
        };
        self.trust_forwarded_for
            .then(forwarded)
            .flatten()
            .unwrap_or(peer.ip())
    }

    fn quote(&self, exchange: &str, pair: &str) -> Result<QuoteIdx, ApiError> {
        self.catalog
            .find(exchange, pair)
            .ok_or_else(|| ApiError::NotFound(format!("{pair} on {exchange} is not supported")))
    }

    fn history(&self, client: IpAddr) -> Result<&History, ApiError> {
        if !self.history_rate.allow(client, Instant::now()) {
            return Err(ApiError::TooManyRequests);
        }
        self.history.as_ref().ok_or(ApiError::HistoryUnavailable)
    }
}

/// All current prices
///
/// Everything a market view needs, in one answer: each quotation with its status and rupiah
/// value, and the comparison between exchanges. An interrupted exchange does not affect the
/// others. To follow changes, use `/v1/stream` instead of repeating this request.
///
/// Requirements: FR-01, FR-02, FR-04, FR-05, FR-06, FR-07; AC-01, AC-03, AC-04.
#[utoipa::path(
    get,
    path = "/v1/markets",
    tag = LIVE,
    responses(
        (status = 200, description = "The market now. Never cached.", body = MarketMessage,
            example = json!(examples::markets())),
        (status = 429, body = ErrorBody,
            description = "More than 20 requests a second from one address, after a first 100 \
                (`too_many_requests`).",
            headers(("Retry-After" = u32, description = "Seconds to wait")),
            example = json!(examples::error("too_many_requests", "slow down and try again"))),
    )
)]
async fn markets(
    State(ApiState(state)): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    if !state
        .snapshot_rate
        .allow(state.client(peer, &headers), Instant::now())
    {
        return Err(ApiError::TooManyRequests);
    }
    let body = state.published.borrow().snapshot.clone();
    Ok((
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response())
}

/// Follow prices as they change
///
/// Server-Sent Events. The `data` of each event is one JSON object:
///
/// - `snapshot`: a `MarketMessage` with everything. First on every connection, and again if you
///   fell behind.
/// - `update`: a `MarketMessage` with what changed. At most every 500 ms.
/// - `heartbeat`: a `Heartbeat`, after 3 s without another event.
///
/// Replace your whole state on `snapshot`. Within a connection, each `update` has the next
/// `version`. Only the latest state is sent, not every trade.
///
/// Treat all prices as not live and reconnect, after a short random delay, when nothing arrives
/// for 8 s. There is nothing to resume: a new connection starts with a `snapshot`. A viewer that
/// cannot receive for 10 s is disconnected.
///
/// Requirements: FR-03, FR-06, FR-08; AC-02, AC-05, AC-06, AC-07.
#[utoipa::path(
    get,
    path = "/v1/stream",
    tag = LIVE,
    responses(
        (status = 200, description = "Events until either side disconnects.",
            body = String, content_type = "text/event-stream",
            example = "event: heartbeat\ndata: {\"version\":18342,\"serverTime\":\"2026-12-19T02:15:00.500Z\"}\n\n"),
        (status = 429, body = ErrorBody,
            description = "One address has 100 open streams (`too_many_requests`).",
            headers(("Retry-After" = u32, description = "Seconds to wait")),
            example = json!(examples::error("too_many_requests", "slow down and try again"))),
        (status = 503, body = ErrorBody,
            description = "All 1,200 places are taken (`at_capacity`).",
            headers(("Retry-After" = u32, description = "Seconds to wait")),
            example = json!(examples::error("at_capacity", "the service is full; try again shortly"))),
    )
)]
async fn stream(
    State(ApiState(state)): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let permit =
        state
            .streams
            .admit(state.client(peer, &headers))
            .map_err(|refusal| match refusal {
                StreamRefusal::AtCapacity => ApiError::AtCapacity,
                StreamRefusal::TooManyFromAddress => ApiError::TooManyRequests,
            })?;
    let events = viewer_events(
        state.published.clone(),
        state.heartbeat,
        state.cancel.clone(),
        permit,
    );
    Ok((
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-store"),
            // Proxies must pass each event on immediately.
            (header::HeaderName::from_static("x-accel-buffering"), "no"),
        ],
        Body::from_stream(events),
    )
        .into_response())
}

/// Events for one viewer. Nothing is queued: a viewer that fell behind gets a new snapshot
/// instead of the updates it missed.
fn viewer_events(
    published: watch::Receiver<Published>,
    heartbeat: Duration,
    cancel: CancellationToken,
    permit: StreamPermit,
) -> impl Stream<Item = Result<Bytes, Infallible>> {
    let start = (published, None::<u64>, permit);
    futures_util::stream::unfold(start, move |(mut published, seen, permit)| {
        let cancel = cancel.clone();
        async move {
            let Some(seen) = seen else {
                let now = published.borrow_and_update().clone();
                return Some((
                    Ok(now.snapshot_event),
                    (published, Some(now.version), permit),
                ));
            };
            tokio::select! {
                () = cancel.cancelled() => None,
                changed = published.changed() => {
                    changed.ok()?; // the publisher stopped
                    let now = published.borrow_and_update().clone();
                    let message = if now.version == seen + 1 {
                        now.update_event
                    } else {
                        counter!("viewer_resyncs_total").increment(1);
                        now.snapshot_event
                    };
                    Some((Ok(message), (published, Some(now.version), permit)))
                }
                () = sleep(heartbeat) => {
                    let beat = Heartbeat { version: seen, server_time: Utc::now() };
                    let message = event("heartbeat", &json(&beat));
                    Some((Ok(message), (published, Some(seen), permit)))
                }
            }
        }
    })
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct AtParams {
    /// Exchange name, as in `/v1/markets`.
    #[param(example = "indodax")]
    exchange: String,
    /// Pair, as in `/v1/markets`.
    #[param(example = "BTC/IDR")]
    pair: String,
    /// The moment. Not in the future.
    #[param(example = "2026-12-22T07:05:30Z")]
    at: DateTime<Utc>,
}

/// The price at a past moment
///
/// The last trade at or before the moment, exact to the second. If part of the time before it was
/// not recorded, the answer still holds the last known price but says `certain: false` and why.
///
/// Requirements: FR-04, FR-10, FR-11; AC-13, AC-14, AC-15.
#[utoipa::path(
    get,
    path = "/v1/history/at",
    tag = HISTORY,
    params(AtParams),
    responses((status = 200, description = "The price, or null before the first trade.",
        body = PriceAt, examples(
            ("Certain" = (value = json!(examples::certain_price()))),
            ("Inside a recording gap" = (value = json!(examples::uncertain_price()))),
        )), HistoryRefusal)
)]
async fn history_at(
    State(ApiState(state)): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
    params: Result<Query<AtParams>, QueryRejection>,
) -> Result<Response, ApiError> {
    let history = state.history(state.client(peer, &headers))?;
    let Query(params) = params?;
    let quote = state.quote(&params.exchange, &params.pair)?;
    let started = Instant::now();
    let result = history.price_at(quote, params.at, Utc::now()).await?;
    histogram!("history_query_seconds", "endpoint" => "at").record(started.elapsed());
    Ok(no_store(result))
}

/// `original`: the pair's own quote currency. `idr`: rupiah.
#[derive(Clone, Copy, Default, Deserialize, ToSchema)]
#[schema(default = "original")]
#[serde(rename_all = "lowercase")]
enum Currency {
    #[default]
    Original,
    Idr,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct PeriodParams {
    /// Exchange name, as in `/v1/markets`.
    #[param(example = "indodax")]
    exchange: String,
    /// Pair, as in `/v1/markets`.
    #[param(example = "BTC/IDR")]
    pair: String,
    /// Start, included.
    #[param(example = "2026-12-22T07:00:00Z")]
    from: DateTime<Utc>,
    /// End, excluded. Must be after `from`; may be in the future.
    #[param(example = "2026-12-22T08:00:00Z")]
    to: DateTime<Utc>,
    #[param(inline)]
    interval: Interval,
    /// Points have a different form when this converts them; see `PricePoint`. Pairs quoted in
    /// rupiah are never converted.
    #[param(inline)]
    #[serde(default)]
    currency: Currency,
}

/// Prices over a period
///
/// Open, high, low, close and volume per interval, with everything that was not recorded listed in
/// `gaps`. Long periods arrive in parts of at most 1,000 points: continue from `nextFrom` until it
/// is null. Recent points can still be corrected by a repair.
///
/// Requirements: FR-04, FR-10, FR-11; AC-14, AC-15.
#[utoipa::path(
    get,
    path = "/v1/history",
    tag = HISTORY,
    params(PeriodParams),
    responses((status = 200, description = "The recorded part of the period.", body = Period,
        examples(
            ("Original currency" = (value = json!(examples::original_period()))),
            ("Converted to rupiah" = (value = json!(examples::converted_period()))),
        )),
        HistoryRefusal)
)]
async fn history(
    State(ApiState(state)): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
    params: Result<Query<PeriodParams>, QueryRejection>,
) -> Result<Response, ApiError> {
    let history = state.history(state.client(peer, &headers))?;
    let Query(params) = params?;
    let quote = state.quote(&params.exchange, &params.pair)?;
    let query = PeriodQuery {
        from: params.from,
        to: params.to,
        interval: params.interval,
        in_idr: matches!(params.currency, Currency::Idr),
    };
    let started = Instant::now();
    let result = history.period(quote, query, Utc::now()).await?;
    histogram!("history_query_seconds", "endpoint" => "period").record(started.elapsed());
    Ok(no_store(result))
}

/// Recent history can still be corrected by repairs, so it is not cached.
fn no_store(body: impl serde::Serialize) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}
