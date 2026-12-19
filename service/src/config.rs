//! Service configuration, validated once at startup.

use std::{collections::HashSet, net::SocketAddr, path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server: ServerConfig,
    pub market: MarketConfig,
    pub feeds: FeedConfig,
    pub recording: RecordingConfig,
    pub history: HistoryConfig,
    pub exchanges: Vec<ExchangeConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub public_addr: SocketAddr,
    pub private_addr: SocketAddr,
    pub static_dir: Option<PathBuf>,
    #[serde(default)]
    pub trust_forwarded_for: bool,
    pub max_streams: usize,
    pub max_streams_per_address: usize,
    #[serde(rename = "slow_viewer_timeout_ms", with = "millis")]
    pub slow_viewer_timeout: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketConfig {
    #[serde(rename = "publish_interval_ms", with = "millis")]
    pub publish_interval: Duration,
    #[serde(rename = "heartbeat_interval_ms", with = "millis")]
    pub heartbeat_interval: Duration,
    #[serde(rename = "unavailable_after_ms", with = "millis")]
    pub unavailable_after: Duration,
    #[serde(rename = "max_trade_age_ms", with = "millis")]
    pub max_trade_age: Duration,
    #[serde(rename = "max_rate_age_ms", with = "millis")]
    pub max_rate_age: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedConfig {
    #[serde(rename = "connect_timeout_ms", with = "millis")]
    pub connect_timeout: Duration,
    #[serde(rename = "ping_interval_ms", with = "millis")]
    pub ping_interval: Duration,
    #[serde(rename = "silence_timeout_ms", with = "millis")]
    pub silence_timeout: Duration,
    #[serde(rename = "audit_after_quiet_ms", with = "millis")]
    pub audit_after_quiet: Duration,
    #[serde(rename = "audit_grace_ms", with = "millis")]
    pub audit_grace: Duration,
    #[serde(rename = "rest_timeout_ms", with = "millis")]
    pub rest_timeout: Duration,
    #[serde(rename = "reconnect_max_ms", with = "millis")]
    pub reconnect_max: Duration,
    pub max_price_jump_percent: Decimal,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordingConfig {
    pub queue_dir: PathBuf,
    pub queue_max_bytes: u64,
    #[serde(rename = "close_after_ms", with = "millis")]
    pub close_after: Duration,
    #[serde(rename = "repair_interval_ms", with = "millis")]
    pub repair_interval: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryConfig {
    pub max_connections: u32,
    #[serde(rename = "query_timeout_ms", with = "millis")]
    pub query_timeout: Duration,
    pub requests_per_second: f64,
    pub burst: f64,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ProtocolKind {
    Indodax,
    Binance,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExchangeConfig {
    pub id: String,
    pub protocol: ProtocolKind,
    pub ws_url: String,
    pub rest_url: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default, rename = "rotate_after_ms")]
    pub rotate_after_ms: Option<u64>,
    pub pairs: Vec<PairConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PairConfig {
    pub id: i16,
    pub base: String,
    pub quote: String,
    pub symbol: String,
    pub liquidity_group: String,
}

mod millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        u64::deserialize(d).map(Duration::from_millis)
    }
}

impl Config {
    pub fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text).context("invalid configuration")?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        let limits = [
            ("market.publish_interval_ms", self.market.publish_interval),
            (
                "market.heartbeat_interval_ms",
                self.market.heartbeat_interval,
            ),
            ("feeds.connect_timeout_ms", self.feeds.connect_timeout),
            ("feeds.ping_interval_ms", self.feeds.ping_interval),
            ("feeds.audit_after_quiet_ms", self.feeds.audit_after_quiet),
            ("feeds.rest_timeout_ms", self.feeds.rest_timeout),
            ("feeds.reconnect_max_ms", self.feeds.reconnect_max),
            (
                "recording.repair_interval_ms",
                self.recording.repair_interval,
            ),
            ("history.query_timeout_ms", self.history.query_timeout),
        ];
        for (name, value) in limits {
            ensure!(!value.is_zero(), "{name} must be positive");
        }
        ensure!(
            self.feeds.silence_timeout > self.feeds.ping_interval,
            "feeds.silence_timeout_ms must exceed feeds.ping_interval_ms"
        );
        ensure!(
            self.feeds.max_price_jump_percent > Decimal::ZERO,
            "feeds.max_price_jump_percent must be positive"
        );
        ensure!(
            !self.exchanges.is_empty(),
            "configure at least one exchange"
        );

        let mut exchanges = HashSet::new();
        let mut ids = HashSet::new();
        for exchange in &self.exchanges {
            ensure!(
                exchanges.insert(&exchange.id),
                "exchange {} is configured twice",
                exchange.id
            );
            ensure!(!exchange.pairs.is_empty(), "{} has no pairs", exchange.id);
            ensure!(
                exchange.protocol != ProtocolKind::Indodax || exchange.token.is_some(),
                "{} needs its public token",
                exchange.id
            );
            let mut pairs = HashSet::new();
            for pair in &exchange.pairs {
                ensure!(ids.insert(pair.id), "quotation id {} is reused", pair.id);
                ensure!(
                    pairs.insert((&pair.base, &pair.quote)),
                    "{} lists {}/{} twice",
                    exchange.id,
                    pair.base,
                    pair.quote
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFAULT: &str = include_str!("../config/default.toml");

    #[test]
    fn default_configuration_lists_nine_quotations() {
        let config = Config::parse(DEFAULT).unwrap();
        let pairs: usize = config.exchanges.iter().map(|e| e.pairs.len()).sum();
        assert_eq!(pairs, 9);
    }

    #[test]
    fn rejects_reused_quotation_ids_and_unknown_settings() {
        assert!(Config::parse(&DEFAULT.replace("id = 9,", "id = 8,")).is_err());
        assert!(Config::parse(&DEFAULT.replace("max_streams =", "max_stream =")).is_err());
    }
}
