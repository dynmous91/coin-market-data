//! The live market: what each quotation is worth now and whether it can be trusted.

mod shared_market;
mod store;
mod view;

use std::{cmp::Ordering, fmt, sync::Arc};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

pub use store::{Disruption, ExchangeHealth, Market, StatusChange};
pub use view::{
    ComparisonIssue, ComparisonView, IdrView, MarketView, Method, PriceType, QuoteView, RateIssue,
    Side, convert_to_idr, decimal, optional_time_ms, time_ms,
};

use crate::config::Config;

pub const IDR: &str = "IDR";

/// Position of a quotation in the catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QuoteIdx(pub usize);

#[derive(Debug)]
pub struct Quotation {
    /// Permanent database key.
    pub id: i16,
    pub exchange: Arc<str>,
    pub base: String,
    pub quote: String,
    pub pair: String,
    pub symbol: String,
    pub liquidity_group: String,
    /// The same exchange's rate into IDR, when this quotation needs one.
    pub rate: Option<QuoteIdx>,
}

/// Every configured quotation. Fixed for the life of the process.
#[derive(Debug)]
pub struct Catalog {
    quotations: Vec<Quotation>,
}

impl Catalog {
    pub fn from_config(config: &Config) -> Self {
        let mut quotations = Vec::new();
        for exchange in &config.exchanges {
            let name: Arc<str> = exchange.id.as_str().into();
            let first = quotations.len();
            for pair in &exchange.pairs {
                let rate = (pair.quote != IDR)
                    .then(|| {
                        exchange
                            .pairs
                            .iter()
                            .position(|p| p.base == pair.quote && p.quote == IDR)
                    })
                    .flatten()
                    .map(|i| QuoteIdx(first + i));
                quotations.push(Quotation {
                    id: pair.id,
                    exchange: name.clone(),
                    base: pair.base.clone(),
                    quote: pair.quote.clone(),
                    pair: format!("{}/{}", pair.base, pair.quote),
                    symbol: pair.symbol.clone(),
                    liquidity_group: pair.liquidity_group.clone(),
                    rate,
                });
            }
        }
        Self { quotations }
    }

    pub fn get(&self, idx: QuoteIdx) -> &Quotation {
        &self.quotations[idx.0]
    }

    pub fn iter(&self) -> impl Iterator<Item = (QuoteIdx, &Quotation)> {
        self.quotations
            .iter()
            .enumerate()
            .map(|(i, q)| (QuoteIdx(i), q))
    }

    pub fn len(&self) -> usize {
        self.quotations.len()
    }

    pub fn is_empty(&self) -> bool {
        self.quotations.is_empty()
    }

    pub fn of_exchange(&self, exchange: &str) -> Vec<QuoteIdx> {
        self.iter()
            .filter(|(_, q)| &*q.exchange == exchange)
            .map(|(i, _)| i)
            .collect()
    }

    pub fn find(&self, exchange: &str, pair: &str) -> Option<QuoteIdx> {
        self.iter()
            .find(|(_, q)| &*q.exchange == exchange && q.pair == pair)
            .map(|(i, _)| i)
    }
}

/// How a trade is ordered against others of the same quotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeOrder {
    /// Consecutive exchange trade ID, shared by stream and REST.
    Id(u64),
    /// Stream sequence number that REST does not know.
    Sequence(u64),
    /// Only the time is comparable.
    TimeOnly,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Trade {
    pub order: TradeOrder,
    pub price: Decimal,
    pub quantity: Decimal,
    pub time: DateTime<Utc>,
}

impl Trade {
    /// Trades are accepted only if newer. When only time can be compared, the stream wins ties.
    pub fn is_newer_than(&self, last: &Trade) -> bool {
        use TradeOrder::*;
        match (self.order, last.order) {
            (Id(new), Id(old)) | (Sequence(new), Sequence(old)) => new > old,
            (TimeOnly, _) => self.time > last.time,
            (_, TimeOnly) => self.time >= last.time,
            _ => self.time.cmp(&last.time) == Ordering::Greater,
        }
    }
}

/// `current`: the feed is confirmed to be working. `stale`: the feed was interrupted less than
/// 30 s ago (default); the price may be out of date. `unavailable`: interrupted for longer, or no
/// price was ever received.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Current,
    Stale,
    Unavailable,
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Current => "current",
            Self::Stale => "stale",
            Self::Unavailable => "unavailable",
        })
    }
}

/// Why a quotation is not current. `connecting`: not confirmed yet.
/// `connection_closed` and `connection_silent`: the whole exchange is affected.
/// `subscription_silent`: only this pair stopped arriving.
/// `price_unconfirmed`: an implausible price could not be confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[schema(as = StatusReason)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// The service has not confirmed this quotation yet.
    Connecting,
    ConnectionClosed,
    ConnectionSilent,
    /// The connection is alive but this pair stopped arriving.
    SubscriptionSilent,
    /// An implausible price could not be confirmed.
    PriceUnconfirmed,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::ConnectionClosed => "connection_closed",
            Self::ConnectionSilent => "connection_silent",
            Self::SubscriptionSilent => "subscription_silent",
            Self::PriceUnconfirmed => "price_unconfirmed",
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn trade(order: TradeOrder, second: i64) -> Trade {
        Trade {
            order,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            time: Utc.timestamp_opt(second, 0).unwrap(),
        }
    }

    #[test]
    fn orders_by_id_or_sequence_before_time() {
        assert!(trade(TradeOrder::Id(2), 1).is_newer_than(&trade(TradeOrder::Id(1), 1)));
        assert!(!trade(TradeOrder::Id(1), 9).is_newer_than(&trade(TradeOrder::Id(1), 1)));
        assert!(
            !trade(TradeOrder::Sequence(1), 9).is_newer_than(&trade(TradeOrder::Sequence(2), 1))
        );
    }

    #[test]
    fn stream_wins_ties_against_rest() {
        let stream = trade(TradeOrder::Sequence(5), 10);
        let rest = trade(TradeOrder::TimeOnly, 10);
        assert!(stream.is_newer_than(&rest));
        assert!(!rest.is_newer_than(&stream));
        assert!(trade(TradeOrder::TimeOnly, 11).is_newer_than(&stream));
    }
}
