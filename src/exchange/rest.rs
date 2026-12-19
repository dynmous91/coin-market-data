//! REST fallback: latest trade for baselines and reconciliation, and whether
//! a symbol is still tradable.

use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::{StatusCode, header::RETRY_AFTER};
use serde::Deserialize;

use super::{
    limits::{Budget, Cooldown},
    venue::{Received, millis, positive_price},
};
use crate::{
    config::{ExchangeConfig, Protocol},
    market::Trade,
};

const TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(60);

pub struct RestClient {
    http: reqwest::Client,
    exchange: String,
    base: String,
    protocol: Protocol,
    pub budget: Budget,
    pub cooldown: Cooldown,
}

#[derive(Deserialize)]
struct BinanceTrade {
    id: u64,
    price: String,
    time: i64,
}

#[derive(Deserialize)]
struct IndodaxTrade {
    price: String,
    date: String,
}

#[derive(Deserialize)]
struct BinanceInfo {
    symbols: Vec<BinanceSymbol>,
}

#[derive(Deserialize)]
struct BinanceSymbol {
    symbol: String,
    status: String,
}

#[derive(Deserialize)]
struct IndodaxPair {
    id: String,
    #[serde(default)]
    is_maintenance: u8,
    #[serde(default)]
    is_market_suspended: u8,
}

impl RestClient {
    pub fn new(config: &ExchangeConfig) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(TIMEOUT)
                // A timeout drops an HTTP/1.1 connection. An HTTP/2 connection
                // whose network path died stays pooled and was seen to fail
                // every request for minutes.
                .http1_only()
                .user_agent("market-node")
                .build()
                .context("cannot build HTTP client")?,
            exchange: config.id.clone(),
            base: config.rest_url.clone(),
            protocol: config.protocol,
            budget: Budget::new(config.rest_per_minute, Duration::from_secs(60)),
            cooldown: Cooldown::default(),
        })
    }

    pub async fn last_trade(&self, symbol: &str) -> Result<Trade> {
        let path = match self.protocol {
            Protocol::Indodax => format!("/api/trades/{symbol}"),
            _ => format!("/api/v3/trades?symbol={symbol}&limit=1"),
        };
        let (status, body) = self.get(&path).await?;
        if !status.is_success() {
            bail!("HTTP {status} from {path}");
        }
        self.parse_trade(&body)
    }

    fn parse_trade(&self, body: &str) -> Result<Trade> {
        let rx = Received::now();
        let (price, version, time) = match self.protocol {
            Protocol::Indodax => {
                let trades: Vec<IndodaxTrade> = serde_json::from_str(body)?;
                let mut newest: Option<(i64, String)> = None;
                for trade in trades {
                    let secs: i64 = trade.date.parse().context("invalid trade date")?;
                    // The list is newest first, so keep the first of a second.
                    if newest.as_ref().is_none_or(|(s, _)| secs > *s) {
                        newest = Some((secs, trade.price));
                    }
                }
                let (secs, price) = newest.ok_or_else(|| anyhow!("no trades"))?;
                let time = secs.checked_mul(1_000).context("invalid trade date")?;
                (price, None, time)
            }
            _ => {
                let trades: Vec<BinanceTrade> = serde_json::from_str(body)?;
                let trade = trades.into_iter().max_by_key(|t| t.id).ok_or_else(|| anyhow!("no trades"))?;
                (trade.price, Some(trade.id), trade.time)
            }
        };
        Ok(Trade {
            price: positive_price(&price)?,
            version,
            source_time: millis(time)?,
            received_at: rx.wall,
            received: rx.at,
        })
    }

    /// Whether each symbol is delisted, suspended, or otherwise not trading.
    pub async fn halted(&self, symbols: &[String]) -> Result<Vec<bool>> {
        match self.protocol {
            Protocol::Indodax => {
                let (status, body) = self.get("/api/pairs").await?;
                if !status.is_success() {
                    bail!("HTTP {status} from /api/pairs");
                }
                let pairs: Vec<IndodaxPair> = serde_json::from_str(&body)?;
                let tradable = |p: &IndodaxPair| p.is_maintenance == 0 && p.is_market_suspended == 0;
                Ok(symbols.iter().map(|s| !pairs.iter().any(|p| p.id == *s && tradable(p))).collect())
            }
            _ => {
                let mut halted = Vec::with_capacity(symbols.len());
                for symbol in symbols {
                    // One request per symbol: a delisted symbol makes a
                    // combined request fail for all of them.
                    let (status, body) = self.get(&format!("/api/v3/exchangeInfo?symbol={symbol}")).await?;
                    halted.push(if status == StatusCode::BAD_REQUEST && body.contains("-1121") {
                        true
                    } else if status.is_success() {
                        let info: BinanceInfo = serde_json::from_str(&body)?;
                        !info.symbols.iter().any(|s| s.symbol == *symbol && s.status == "TRADING")
                    } else {
                        bail!("HTTP {status} from exchangeInfo");
                    });
                }
                Ok(halted)
            }
        }
    }

    async fn get(&self, path: &str) -> Result<(StatusCode, String)> {
        self.cooldown.wait().await;
        self.budget.acquire().await;
        metrics::gauge!("rest_budget_remaining", "exchange" => self.exchange.clone())
            .set(self.budget.remaining() as f64);
        let response = self.http.get(format!("{}{path}", self.base)).send().await?;
        let status = response.status();
        metrics::counter!("exchange_http_status_total", "exchange" => self.exchange.clone(), "code" => status.as_str().to_string())
            .increment(1);
        if is_rate_limited(status.as_u16()) {
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse().ok())
                .map_or(DEFAULT_COOLDOWN, Duration::from_secs);
            tracing::warn!(exchange = self.exchange, %status, ?retry_after, "REST cooling down");
            self.cooldown.start(retry_after);
        }
        Ok((status, response.text().await?))
    }
}

/// 429 asks to slow down, 418 is an IP ban, 403 is a firewall block.
pub fn is_rate_limited(status: u16) -> bool {
    matches!(status, 429 | 418 | 403)
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;

    use super::*;
    use crate::config::Config;

    fn client(exchange: usize) -> RestClient {
        let config = Config::parse(include_str!("../../config/live.toml")).unwrap();
        RestClient::new(&config.exchanges[exchange]).unwrap()
    }

    #[test]
    fn indodax_trades_have_no_comparable_version() {
        let body = r#"[{"tid":"72057594153135276","type":"buy","price":"837912000","amount":"0.1","date":"1797557232"},
                       {"tid":"72057594153135271","type":"buy","price":"837797000","amount":"0.1","date":"1797557232"}]"#;
        let trade = client(0).parse_trade(body).unwrap();
        assert_eq!((trade.price, trade.version), (dec!(837912000), None));
        assert!(client(0).parse_trade("[]").is_err());
    }

    #[test]
    fn binance_trades_share_the_stream_ids() {
        let body = r#"[{"id":1299879,"price":"837781431.00","qty":"0.005","quoteQty":"4","time":1797557155331,"isBuyerMaker":false,"isBestMatch":true}]"#;
        let trade = client(1).parse_trade(body).unwrap();
        assert_eq!((trade.price, trade.version), (dec!(837781431), Some(1299879)));
    }
}
