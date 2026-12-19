//! Public REST endpoints: latest trades for auditing and price history for repairs.

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Number;

use super::exact;
use crate::{
    config::{ExchangeConfig, ProtocolKind},
    market::{Trade, TradeOrder},
};

/// Largest number of candles Binance returns at once.
pub const CANDLES_PER_REQUEST: i64 = 1000;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error)]
pub enum RestError {
    #[error("request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("exchange asked us to slow down")]
    RateLimited,
    #[error("unexpected response: {0}")]
    Unexpected(String),
}

/// Prices over one period, as the exchange recorded them.
#[derive(Clone, Debug, PartialEq)]
pub struct Candle {
    pub start: DateTime<Utc>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    /// Indodax does not supply one.
    pub trades: Option<i32>,
}

pub struct ExchangeApi {
    kind: ProtocolKind,
    base: String,
    http: reqwest::Client,
    blocked_until: Mutex<Option<Instant>>,
}

#[derive(Deserialize)]
struct BinanceTrade {
    id: u64,
    price: Decimal,
    qty: Decimal,
    time: i64,
}

#[derive(Deserialize)]
struct IndodaxTrade {
    price: Decimal,
    amount: Decimal,
    date: String,
}

/// open time, open, high, low, close, volume, close time, quote volume, trades, and three unused
#[derive(Deserialize)]
#[allow(dead_code)]
struct BinanceCandle(
    i64,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    i64,
    serde::de::IgnoredAny,
    i32,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
);

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct IndodaxCandle {
    time: i64,
    open: Number,
    high: Number,
    low: Number,
    close: Number,
    volume: Decimal,
}

impl ExchangeApi {
    pub fn new(config: &ExchangeConfig, http: reqwest::Client) -> Self {
        Self {
            kind: config.protocol,
            base: config.rest_url.trim_end_matches('/').to_owned(),
            http,
            blocked_until: Mutex::new(None),
        }
    }

    pub fn kind(&self) -> ProtocolKind {
        self.kind
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
        timeout: Duration,
    ) -> Result<T, RestError> {
        let blocked = *self.blocked_until.lock().unwrap_or_else(|e| e.into_inner());
        if blocked.is_some_and(|until| until > Instant::now()) {
            return Err(RestError::RateLimited);
        }
        let mut response = self
            .http
            .get(format!("{}{path}", self.base))
            .query(query)
            .timeout(timeout)
            .send()
            .await?;
        // 418 is a temporary ban for ignoring 429.
        if matches!(response.status().as_u16(), 429 | 418) {
            let wait = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()?.parse().ok())
                .map_or(DEFAULT_RETRY_AFTER, Duration::from_secs);
            *self.blocked_until.lock().unwrap_or_else(|e| e.into_inner()) =
                Some(Instant::now() + wait);
            return Err(RestError::RateLimited);
        }
        if !response.status().is_success() {
            return Err(RestError::Unexpected(format!("HTTP {}", response.status())));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(RestError::Unexpected("response is too large".into()));
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|e| RestError::Unexpected(e.to_string()))
    }

    pub async fn latest_trade(
        &self,
        symbol: &str,
        timeout: Duration,
    ) -> Result<Option<Trade>, RestError> {
        match self.kind {
            ProtocolKind::Binance => {
                let query = [("symbol", symbol.to_uppercase()), ("limit", "1".to_owned())];
                let trades: Vec<BinanceTrade> = self.get("/api/v3/trades", &query, timeout).await?;
                trades
                    .into_iter()
                    .next_back()
                    .map(|t| {
                        Ok(Trade {
                            order: TradeOrder::Id(t.id),
                            price: positive(t.price)?,
                            quantity: t.qty,
                            time: DateTime::from_timestamp_millis(t.time)
                                .ok_or_else(|| RestError::Unexpected("bad time".into()))?,
                        })
                    })
                    .transpose()
            }
            ProtocolKind::Indodax => Ok(self.recent_trades(symbol, timeout).await?.pop()),
        }
    }

    /// The last 500 Indodax trades, oldest first.
    pub async fn recent_trades(
        &self,
        symbol: &str,
        timeout: Duration,
    ) -> Result<Vec<Trade>, RestError> {
        let path = format!("/api/trades/{symbol}");
        let trades: Vec<IndodaxTrade> = self.get(&path, &[], timeout).await?;
        trades
            .into_iter()
            .rev()
            .map(|t| {
                let second = t.date.parse().ok();
                Ok(Trade {
                    order: TradeOrder::TimeOnly,
                    price: positive(t.price)?,
                    quantity: t.amount,
                    time: second
                        .and_then(|s| DateTime::from_timestamp(s, 0))
                        .ok_or_else(|| RestError::Unexpected("bad time".into()))?,
                })
            })
            .collect()
    }

    /// Candles starting in `[from, to)`. Binance includes periods without trades.
    pub async fn candles(
        &self,
        symbol: &str,
        step: CandleStep,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Vec<Candle>, RestError> {
        let symbol = symbol.to_uppercase();
        let candles: Vec<Candle> = match (self.kind, step) {
            (ProtocolKind::Binance, _) => {
                let interval = match step {
                    CandleStep::Second => "1s",
                    CandleStep::Minute => "1m",
                };
                let query = [
                    ("symbol", symbol),
                    ("interval", interval.to_owned()),
                    ("startTime", from.timestamp_millis().to_string()),
                    ("endTime", (to.timestamp_millis() - 1).to_string()),
                    ("limit", CANDLES_PER_REQUEST.to_string()),
                ];
                let rows: Vec<BinanceCandle> = self.get("/api/v3/klines", &query, timeout).await?;
                rows.into_iter()
                    .map(|c| {
                        Ok(Candle {
                            start: DateTime::from_timestamp_millis(c.0)
                                .ok_or_else(|| RestError::Unexpected("bad time".into()))?,
                            open: c.1,
                            high: c.2,
                            low: c.3,
                            close: c.4,
                            volume: c.5,
                            trades: Some(c.8),
                        })
                    })
                    .collect::<Result<_, RestError>>()?
            }
            (ProtocolKind::Indodax, CandleStep::Minute) => {
                let query = [
                    ("from", from.timestamp().to_string()),
                    ("to", to.timestamp().to_string()),
                    ("tf", "1".to_owned()),
                    ("symbol", symbol),
                ];
                let rows: Vec<IndodaxCandle> =
                    self.get("/tradingview/history_v2", &query, timeout).await?;
                rows.into_iter()
                    .map(|c| {
                        let read = |n: &Number| {
                            exact(n)
                                .ok_or_else(|| RestError::Unexpected("bad price".into()))
                                .and_then(positive)
                        };
                        Ok(Candle {
                            start: DateTime::from_timestamp(c.time, 0)
                                .ok_or_else(|| RestError::Unexpected("bad time".into()))?,
                            open: read(&c.open)?,
                            high: read(&c.high)?,
                            low: read(&c.low)?,
                            close: read(&c.close)?,
                            volume: c.volume,
                            trades: None,
                        })
                    })
                    .collect::<Result<_, RestError>>()?
            }
            (ProtocolKind::Indodax, CandleStep::Second) => {
                return Err(RestError::Unexpected(
                    "Indodax has no one-second history".into(),
                ));
            }
        };
        Ok(candles
            .into_iter()
            .filter(|c| c.start >= from && c.start < to)
            .collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandleStep {
    Second,
    Minute,
}

fn positive(price: Decimal) -> Result<Decimal, RestError> {
    if price > Decimal::ZERO {
        Ok(price)
    } else {
        Err(RestError::Unexpected("price is not positive".into()))
    }
}
