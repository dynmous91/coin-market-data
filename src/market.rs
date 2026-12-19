//! Domain vocabulary shared by every stage of the pipeline.

use std::{fmt, sync::Arc};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use tokio::time::Instant;

/// Position of a market in the configured market list. Stable for the life of
/// the process, so it can index vectors and subscription bit masks.
pub type MarketIdx = usize;
/// Position of an exchange in the configured exchange list.
pub type ExchangeIdx = usize;

/// The only price definition in release 1 (design decision D-1).
pub const PRICE_TYPE: &str = "last_trade";

/// Static description of one market on one exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Market {
    /// Canonical id, `<exchange>:<BASE>-<QUOTE>`.
    pub id: String,
    pub exchange: String,
    pub exchange_idx: ExchangeIdx,
    /// Exchange whose order book sets the price. Differs from `exchange` when
    /// this exchange republishes another one's trades.
    pub price_source: String,
    pub base: String,
    pub quote: String,
    pub venue_symbol: String,
}

/// A trade as reported by an exchange, after normalisation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trade {
    pub price: Decimal,
    /// The exchange's own monotonic trade number. `None` when the source does
    /// not carry one comparable with the stream (Indodax REST `tid` uses a
    /// different id space from its WebSocket sequence number).
    pub version: Option<u64>,
    pub source_time: DateTime<Utc>,
    /// Wall clock, for display only. Never used for freshness.
    pub received_at: DateTime<Utc>,
    /// Monotonic clock, for latency measurement.
    pub received: Instant,
}

/// Ordered from best to worst so that `max` yields the worst status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Current,
    Stale,
    Unavailable,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Current => "current",
            Status::Stale => "stale",
            Status::Unavailable => "unavailable",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    Initializing,
    FeedSilent,
    GapDetected,
    Disconnected,
    MarketHalted,
    MarketDisabled,
    Recovered,
    SingleSource,
    NoCurrentSource,
    ConfigChanged,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Initializing => "initializing",
            Reason::FeedSilent => "feed_silent",
            Reason::GapDetected => "gap_detected",
            Reason::Disconnected => "disconnected",
            Reason::MarketHalted => "market_halted",
            Reason::MarketDisabled => "market_disabled",
            Reason::Recovered => "recovered",
            Reason::SingleSource => "single_source",
            Reason::NoCurrentSource => "no_current_source",
            Reason::ConfigChanged => "config_changed",
        }
    }
}

/// Identifies one physical connection. `generation` distinguishes a
/// replacement connection from the one it takes over from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnId {
    pub exchange: ExchangeIdx,
    pub slot: u8,
    pub generation: u32,
}

impl fmt::Display for ConnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.slot + 1, self.generation)
    }
}

pub type Markets = Arc<[Arc<Market>]>;
