//! Configuration file model, validation, and the subset that can be reloaded
//! without a restart.

use std::{collections::HashSet, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

use crate::market::{Market, Markets};

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub node_id: String,
    pub server: ServerConfig,
    pub auth: AuthConfig,
    pub freshness: FreshnessConfig,
    pub delivery: DeliveryConfig,
    #[serde(rename = "exchange")]
    pub exchanges: Vec<ExchangeConfig>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub public_addr: SocketAddr,
    /// Operator API and metrics. Must never be exposed publicly.
    pub ops_addr: SocketAddr,
    /// Web origins allowed to call the API from a browser.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    pub max_streams: usize,
    pub max_streams_per_user: usize,
    /// The node reports ready after this long even if an exchange is down, so
    /// an exchange outage cannot block a deployment.
    #[serde(with = "humantime_serde")]
    pub ready_after: Duration,
    /// Time allowed for customers to leave during shutdown.
    #[serde(with = "humantime_serde")]
    pub drain_deadline: Duration,
    /// Reconnect delays sent during a drain are spread over this window.
    #[serde(with = "humantime_serde")]
    pub reconnect_spread: Duration,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case", tag = "mode", deny_unknown_fields)]
pub enum AuthConfig {
    /// Development only. Rejected unless the public listener is loopback.
    Disabled,
    /// HS256 JWT with `sub` and `exp`, signed with the secret in `secret_env`.
    Jwt { secret_env: String },
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FreshnessConfig {
    #[serde(with = "humantime_serde")]
    pub evaluation_interval: Duration,
    /// Operator signal only: a price further than this from the median of its
    /// peers is logged. It is never suppressed.
    pub deviation_alert_percent: f64,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DeliveryConfig {
    #[serde(with = "humantime_serde")]
    pub conflation_interval: Duration,
    #[serde(with = "humantime_serde")]
    pub heartbeat_interval: Duration,
    /// A socket that accepts no bytes for this long is closed.
    #[serde(with = "humantime_serde")]
    pub write_timeout: Duration,
    /// Updates a customer may fall behind before getting a fresh snapshot.
    pub lag_capacity: usize,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    /// Binance combined streams. The `ticker` carries the last trade id.
    Binance,
    /// Tokocrypto type 1 symbols: Binance messages, but only `miniTicker`.
    Tokocrypto,
    Indodax,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExchangeConfig {
    pub id: String,
    pub name: String,
    pub protocol: Protocol,
    /// Id of the exchange whose prices this one repeats, if any. Both then
    /// count as one source in the reference rate.
    #[serde(default)]
    pub price_source: Option<String>,
    pub ws_url: String,
    pub rest_url: String,
    /// Published static token of the Indodax public feed. Not a secret.
    #[serde(default)]
    pub ws_token: Option<String>,
    #[serde(with = "humantime_serde")]
    pub liveness_window: Duration,
    #[serde(with = "humantime_serde")]
    pub unavailable_after: Duration,
    /// Planned connection lifetime, below the exchange's forced disconnect.
    #[serde(with = "humantime_serde")]
    pub connection_lifetime: Duration,
    #[serde(with = "humantime_serde")]
    pub reconcile_interval: Duration,
    #[serde(with = "humantime_serde")]
    pub symbols_interval: Duration,
    #[serde(with = "humantime_serde")]
    pub backoff_cap: Duration,
    pub rest_per_minute: usize,
    pub connects_per_5min: usize,
    #[serde(rename = "market")]
    pub markets: Vec<MarketConfig>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MarketConfig {
    pub base: String,
    pub quote: String,
    pub symbol: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
}

fn enabled() -> bool {
    true
}

/// Settings that apply to a running node.
#[derive(Debug, Clone, PartialEq)]
pub struct Tunables {
    pub conflation_interval: Duration,
    pub deviation_alert_percent: f64,
    /// Indexed by exchange.
    pub thresholds: Vec<Thresholds>,
    /// Indexed by market.
    pub enabled: Vec<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Thresholds {
    pub liveness_window: Duration,
    pub unavailable_after: Duration,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("cannot read config {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("invalid config {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let config: Config = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.auth == AuthConfig::Disabled && !self.server.public_addr.ip().is_loopback() {
            bail!("auth.mode = \"disabled\" is only allowed on a loopback public_addr");
        }
        ensure!(self.delivery.lag_capacity > 0, "delivery.lag_capacity must be positive");
        ensure!(self.server.max_streams > 0, "server.max_streams must be positive");
        for (name, value) in [
            ("freshness.evaluation_interval", self.freshness.evaluation_interval),
            ("delivery.conflation_interval", self.delivery.conflation_interval),
            ("delivery.heartbeat_interval", self.delivery.heartbeat_interval),
            ("delivery.write_timeout", self.delivery.write_timeout),
        ] {
            ensure!(!value.is_zero(), "{name} must be positive");
        }
        let mut ids = HashSet::new();
        for exchange in &self.exchanges {
            let id = &exchange.id;
            ensure!(ids.insert(id.clone()), "duplicate exchange {id}");
            ensure!(!exchange.markets.is_empty(), "{id} has no markets");
            ensure!(!exchange.liveness_window.is_zero(), "{id}: liveness_window must be positive");
            ensure!(
                exchange.unavailable_after > exchange.liveness_window,
                "{id}: unavailable_after must exceed liveness_window"
            );
            for (name, value) in [
                ("connection_lifetime", exchange.connection_lifetime),
                ("reconcile_interval", exchange.reconcile_interval),
                ("symbols_interval", exchange.symbols_interval),
                ("backoff_cap", exchange.backoff_cap),
            ] {
                ensure!(!value.is_zero(), "{id}: {name} must be positive");
            }
            ensure!(exchange.rest_per_minute > 0, "{id}: rest_per_minute must be positive");
            ensure!(exchange.connects_per_5min > 0, "{id}: connects_per_5min must be positive");
            ensure!(
                exchange.protocol != Protocol::Indodax || exchange.ws_token.is_some(),
                "{id}: the indodax protocol needs ws_token"
            );
            let (mut pairs, mut symbols) = (HashSet::new(), HashSet::new());
            for m in &exchange.markets {
                ensure!(
                    pairs.insert((&m.base, &m.quote)) && symbols.insert(&m.symbol),
                    "{id}: duplicate market {}-{}",
                    m.base,
                    m.quote
                );
            }
        }
        for exchange in &self.exchanges {
            let Some(source) = &exchange.price_source else { continue };
            ensure!(
                self.exchanges.iter().any(|e| e.id == *source && e.id != exchange.id && e.price_source.is_none()),
                "{}: price_source must name another exchange that has no price_source itself",
                exchange.id
            );
        }
        let count = self.exchanges.iter().map(|e| e.markets.len()).sum::<usize>();
        ensure!((1..=64).contains(&count), "between 1 and 64 markets are supported, got {count}");
        Ok(())
    }

    /// All configured markets, in a stable order, including disabled ones.
    pub fn markets(&self) -> Markets {
        self.exchanges
            .iter()
            .enumerate()
            .flat_map(|(exchange_idx, e)| {
                e.markets.iter().map(move |m| {
                    Arc::new(Market {
                        id: format!("{}:{}-{}", e.id, m.base, m.quote),
                        exchange: e.id.clone(),
                        exchange_idx,
                        price_source: e.price_source.clone().unwrap_or_else(|| e.id.clone()),
                        base: m.base.clone(),
                        quote: m.quote.clone(),
                        venue_symbol: m.symbol.clone(),
                    })
                })
            })
            .collect()
    }

    pub fn tunables(&self) -> Tunables {
        Tunables {
            conflation_interval: self.delivery.conflation_interval,
            deviation_alert_percent: self.freshness.deviation_alert_percent,
            thresholds: self
                .exchanges
                .iter()
                .map(|e| Thresholds { liveness_window: e.liveness_window, unavailable_after: e.unavailable_after })
                .collect(),
            enabled: self.exchanges.iter().flat_map(|e| e.markets.iter().map(|m| m.enabled)).collect(),
        }
    }

    /// True when `other` differs only in settings covered by [`Tunables`].
    pub fn reloadable_to(&self, other: &Config) -> bool {
        let mut neutral = other.clone();
        neutral.delivery.conflation_interval = self.delivery.conflation_interval;
        neutral.freshness.deviation_alert_percent = self.freshness.deviation_alert_percent;
        if neutral.exchanges.len() != self.exchanges.len() {
            return false;
        }
        for (a, b) in neutral.exchanges.iter_mut().zip(&self.exchanges) {
            a.liveness_window = b.liveness_window;
            a.unavailable_after = b.unavailable_after;
            for (ma, mb) in a.markets.iter_mut().zip(&b.markets) {
                ma.enabled = mb.enabled;
            }
        }
        neutral == *self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIVE: &str = include_str!("../config/live.toml");
    const SIM: &str = include_str!("../config/sim.toml");

    #[test]
    fn shipped_configs_are_valid_and_cover_nine_markets() {
        for text in [LIVE, SIM] {
            let config = Config::parse(text).unwrap();
            let ids: Vec<_> = config.markets().iter().map(|m| m.id.clone()).collect();
            assert_eq!(ids.len(), 9);
            assert!(ids.contains(&"binance:BTC-IDR".to_string()));
        }
    }

    #[test]
    fn disabled_auth_requires_loopback() {
        let text = LIVE.replace("127.0.0.1:8090", "0.0.0.0:8090");
        assert!(Config::parse(&text).is_err());
    }

    #[test]
    fn shared_price_source_must_name_an_independent_exchange() {
        for text in [LIVE, SIM] {
            let markets = Config::parse(text).unwrap().markets();
            let source = |id: &str| markets.iter().find(|m| m.exchange == id).unwrap().price_source.clone();
            assert_eq!([source("indodax"), source("binance"), source("tokocrypto")], ["indodax", "binance", "binance"]);
        }
        for wrong in ["binanse", "tokocrypto"] {
            let text = LIVE.replace("price_source = \"binance\"", &format!("price_source = \"{wrong}\""));
            assert!(Config::parse(&text).is_err(), "{wrong}");
        }
    }

    #[test]
    fn only_tunables_are_reloadable() {
        let config = Config::parse(LIVE).unwrap();
        let mut tuned = config.clone();
        tuned.exchanges[0].markets[0].enabled = false;
        tuned.delivery.conflation_interval = Duration::from_millis(250);
        assert!(config.reloadable_to(&tuned));
        let mut structural = config.clone();
        structural.exchanges[0].ws_url.push('x');
        assert!(!config.reloadable_to(&structural));
    }
}
