//! The immutable market view published to the delivery stage, plus the values
//! derived from quotes: reference rate, conversions, and comparisons.

use chrono::{DateTime, Utc};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::{Markets, Reason, Status, Trade};

pub const RATE_ID: &str = "USDT-IDR";

#[derive(Debug, Clone)]
pub struct MarketView {
    pub markets: Markets,
    /// Indexed by market.
    pub quotes: Vec<QuoteView>,
    /// Indexed by exchange.
    pub exchanges: Vec<ExchangeView>,
    pub rate: RateView,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuoteView {
    pub trade: Option<Trade>,
    pub status: Status,
    pub reason: Option<Reason>,
    pub since: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeView {
    pub id: String,
    pub name: String,
    pub status: Status,
    pub reason: Option<Reason>,
    pub since: DateTime<Utc>,
    pub synced_connections: usize,
}

/// USDT/IDR reference rate: the median of current, independent prices (D-6).
#[derive(Debug, Clone, PartialEq)]
pub struct RateView {
    /// Last computed value. Kept for display when `status` is unavailable.
    pub value: Option<Decimal>,
    /// One market per independent price source.
    pub inputs: Vec<usize>,
    pub computed_at: Option<DateTime<Utc>>,
    pub status: Status,
    pub reason: Option<Reason>,
}

impl RateView {
    pub fn initial() -> Self {
        Self {
            value: None,
            inputs: Vec::new(),
            computed_at: None,
            status: Status::Unavailable,
            reason: Some(Reason::Initializing),
        }
    }

    /// Recomputes the rate, keeping the previous one when nothing changed so
    /// that `computed_at` is the time the rate last actually moved.
    pub fn next(&self, markets: &Markets, quotes: &[QuoteView], now: DateTime<Utc>) -> Self {
        // Exchanges that share a price source add one price, not one each. The
        // source itself is preferred; a republisher stands in while it is not
        // current.
        let mut inputs: Vec<usize> = Vec::new();
        let mut prices: Vec<Decimal> = Vec::new();
        for (i, quote) in quotes.iter().enumerate() {
            let market = &markets[i];
            let Some(trade) = quote.trade.as_ref().filter(|_| quote.status == Status::Current) else { continue };
            if market.base != "USDT" || market.quote != "IDR" {
                continue;
            }
            match inputs.iter().position(|&j| markets[j].price_source == market.price_source) {
                None => {
                    inputs.push(i);
                    prices.push(trade.price);
                }
                Some(at) if market.exchange == market.price_source => {
                    inputs[at] = i;
                    prices[at] = trade.price;
                }
                Some(_) => {}
            }
        }

        let Some(value) = median(&mut prices) else {
            return Self {
                status: Status::Unavailable,
                reason: Some(match self.value {
                    Some(_) => Reason::NoCurrentSource,
                    None => Reason::Initializing,
                }),
                inputs: Vec::new(),
                ..self.clone()
            };
        };
        let reason = (inputs.len() == 1).then_some(Reason::SingleSource);
        let unchanged = self.value == Some(value) && self.inputs == inputs && self.status == Status::Current;
        Self {
            value: Some(value),
            inputs,
            computed_at: if unchanged { self.computed_at } else { Some(now) },
            status: Status::Current,
            reason,
        }
    }
}

fn median(prices: &mut [Decimal]) -> Option<Decimal> {
    prices.sort_unstable();
    let mid = prices.len() / 2;
    match prices.len() {
        0 => None,
        n if n % 2 == 1 => Some(prices[mid]),
        // Normalised like every other price: 16242.5, not 16242.50.
        _ => Some(((prices[mid - 1] + prices[mid]) / Decimal::TWO).normalize()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Converted {
    /// `None` when there is no usable rate: a converted price is never guessed.
    pub value: Option<Decimal>,
    pub status: Status,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Comparison {
    pub asset: String,
    pub currency: String,
    pub basis: Basis,
    pub members: Vec<Member>,
    pub excluded: Vec<(usize, Status, Option<Reason>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Basis {
    /// Only prices the exchanges quoted in this currency.
    Native,
    /// Native prices plus USDT prices converted at the reference rate.
    Normalized,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Member {
    pub market: usize,
    pub price: Decimal,
    pub converted: bool,
}

impl Comparison {
    pub fn min(&self) -> Option<&Member> {
        self.members.iter().min_by_key(|m| m.price)
    }

    pub fn max(&self) -> Option<&Member> {
        self.members.iter().max_by_key(|m| m.price)
    }

    pub fn spread(&self) -> Option<Decimal> {
        Some(self.max()?.price - self.min()?.price)
    }

    pub fn contains(&self, market: usize) -> bool {
        self.members.iter().any(|m| m.market == market) || self.excluded.iter().any(|(m, ..)| *m == market)
    }
}

impl MarketView {
    /// Every market that can trade is current.
    pub fn is_complete(&self) -> bool {
        self.quotes.iter().all(|q| {
            q.status == Status::Current || matches!(q.reason, Some(Reason::MarketHalted | Reason::MarketDisabled))
        })
    }

    /// IDR value of a USDT-quoted market. `None` for other markets.
    pub fn converted(&self, market: usize) -> Option<Converted> {
        if self.markets[market].quote != "USDT" {
            return None;
        }
        let quote = &self.quotes[market];
        let rate = match self.rate.status {
            Status::Unavailable => None,
            _ => self.rate.value,
        };
        let value = quote.trade.as_ref().zip(rate).and_then(|(trade, rate)| {
            let exact = trade.price.checked_mul(rate)?;
            Some(exact.round_dp_with_strategy(0, RoundingStrategy::MidpointNearestEven))
        });
        Some(Converted {
            value,
            status: match value {
                Some(_) => quote.status.max(self.rate.status),
                None => Status::Unavailable,
            },
        })
    }

    /// Groups of like-for-like prices. Only `current` prices become members;
    /// everything else is listed as excluded, so a stale price can never be
    /// presented as the best one.
    pub fn comparisons(&self, with_conversion: bool) -> Vec<Comparison> {
        let mut groups: Vec<Comparison> = Vec::new();
        for (i, market) in self.markets.iter().enumerate() {
            let quote = &self.quotes[i];
            let price = quote.trade.as_ref().map(|t| t.price);
            add(&mut groups, market, &market.quote, Basis::Native, i, price, quote.status, quote.reason);
            if !with_conversion || market.base == "USDT" {
                continue;
            }
            match self.converted(i) {
                Some(c) => {
                    let reason = if quote.status == Status::Current { self.rate.reason } else { quote.reason };
                    add(&mut groups, market, "IDR", Basis::Normalized, i, c.value, c.status, reason)
                }
                None => {
                    add(&mut groups, market, &market.quote, Basis::Normalized, i, price, quote.status, quote.reason)
                }
            }
        }
        groups
    }
}

#[allow(clippy::too_many_arguments)]
fn add(
    groups: &mut Vec<Comparison>,
    market: &crate::market::Market,
    currency: &str,
    basis: Basis,
    idx: usize,
    price: Option<Decimal>,
    status: Status,
    reason: Option<Reason>,
) {
    let found = groups.iter().position(|g| g.asset == market.base && g.currency == currency && g.basis == basis);
    let group = match found {
        Some(i) => &mut groups[i],
        None => {
            groups.push(Comparison {
                asset: market.base.clone(),
                currency: currency.to_string(),
                basis,
                members: Vec::new(),
                excluded: Vec::new(),
            });
            groups.last_mut().expect("just pushed")
        }
    };
    match price {
        Some(price) if status == Status::Current => {
            group.members.push(Member { market: idx, price, converted: market.quote != currency })
        }
        _ => group.excluded.push((idx, status, reason)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rust_decimal::dec;
    use tokio::time::Instant;

    use super::*;
    use crate::market::Market;

    /// An exchange written as `t@b` republishes the prices of `b`.
    fn view(rows: &[(&str, &str, &str, Decimal, Status)]) -> MarketView {
        let now = Utc::now();
        let markets: Markets = rows
            .iter()
            .map(|(e, b, q, ..)| {
                let (e, source) = e.split_once('@').unwrap_or((e, e));
                Arc::new(Market {
                    id: format!("{e}:{b}-{q}"),
                    exchange: e.to_string(),
                    exchange_idx: 0,
                    price_source: source.to_string(),
                    base: b.to_string(),
                    quote: q.to_string(),
                    venue_symbol: String::new(),
                })
            })
            .collect();
        let quotes: Vec<_> = rows
            .iter()
            .map(|(.., price, status)| QuoteView {
                trade: Some(Trade {
                    price: *price,
                    version: Some(1),
                    source_time: now,
                    received_at: now,
                    received: Instant::now(),
                }),
                status: *status,
                reason: None,
                since: now,
            })
            .collect();
        let rate = RateView::initial().next(&markets, &quotes, now);
        MarketView { markets, quotes, exchanges: vec![], rate }
    }

    use Status::*;

    #[test]
    fn rate_is_the_median_of_current_sources_only() {
        let rows = |a, b, c| {
            view(&[
                ("i", "USDT", "IDR", dec!(16250), a),
                ("b", "USDT", "IDR", dec!(16240), b),
                ("t", "USDT", "IDR", dec!(16000), c),
            ])
            .rate
        };
        assert_eq!(rows(Current, Current, Current).value, Some(dec!(16240)));
        assert_eq!(rows(Current, Current, Stale).value, Some(dec!(16245)));
        let single = rows(Current, Stale, Unavailable);
        assert_eq!(
            (single.value, single.status, single.reason),
            (Some(dec!(16250)), Current, Some(Reason::SingleSource))
        );
        assert_eq!(rows(Stale, Stale, Stale).status, Unavailable);
    }

    #[test]
    fn exchanges_sharing_a_source_count_once_in_the_rate() {
        // The republisher comes first to show that order does not matter.
        let rate = |i, b, t| {
            let rate = view(&[
                ("t@b", "USDT", "IDR", dec!(16000), t),
                ("i", "USDT", "IDR", dec!(16250), i),
                ("b", "USDT", "IDR", dec!(16240), b),
            ])
            .rate;
            (rate.value.unwrap(), rate.inputs, rate.reason)
        };
        assert_eq!(rate(Current, Current, Current), (dec!(16245), vec![2, 1], None));
        assert_eq!(rate(Current, Stale, Current), (dec!(16125), vec![0, 1], None));
        assert_eq!(rate(Stale, Current, Current), (dec!(16240), vec![2], Some(Reason::SingleSource)));
        assert_eq!(rate(Stale, Stale, Current), (dec!(16000), vec![0], Some(Reason::SingleSource)));
    }

    #[test]
    fn unavailable_rate_keeps_last_value_but_stops_conversion() {
        let mut v = view(&[("i", "USDT", "IDR", dec!(16250), Current), ("b", "BTC", "USDT", dec!(92450.10), Current)]);
        assert_eq!(v.converted(1).unwrap().value, Some(dec!(1502314125)));
        v.quotes[0].status = Stale;
        v.rate = v.rate.next(&v.markets, &v.quotes, Utc::now());
        assert_eq!(v.rate.value, Some(dec!(16250)));
        assert_eq!(v.rate.reason, Some(Reason::NoCurrentSource));
        assert_eq!(v.converted(1).unwrap(), Converted { value: None, status: Unavailable });
        assert_eq!(v.quotes[1].trade.as_ref().unwrap().price, dec!(92450.10));
    }

    #[test]
    fn conversion_rounds_half_even_and_carries_the_worst_status() {
        let even = view(&[("i", "USDT", "IDR", dec!(1), Current), ("b", "BTC", "USDT", dec!(2.5), Stale)]);
        assert_eq!(even.converted(1).unwrap(), Converted { value: Some(dec!(2)), status: Stale });
        let odd = view(&[("i", "USDT", "IDR", dec!(1), Current), ("b", "BTC", "USDT", dec!(3.5), Current)]);
        assert_eq!(odd.converted(1).unwrap().value, Some(dec!(4)));
        assert_eq!(odd.converted(0), None);
    }

    #[test]
    fn comparison_excludes_prices_that_are_not_current() {
        let v = view(&[
            ("i", "BTC", "IDR", dec!(100), Stale),
            ("b", "BTC", "IDR", dec!(110), Current),
            ("t", "BTC", "IDR", dec!(105), Current),
            ("b", "BTC", "USDT", dec!(10), Current),
            ("b", "USDT", "IDR", dec!(12), Current),
        ]);
        let groups = v.comparisons(true);
        let native =
            groups.iter().find(|g| g.asset == "BTC" && g.currency == "IDR" && g.basis == Basis::Native).unwrap();
        assert_eq!(native.min().unwrap().market, 2);
        assert_eq!(native.spread(), Some(dec!(5)));
        assert_eq!(native.excluded, vec![(0, Stale, None)]);
        let normalized = groups.iter().find(|g| g.basis == Basis::Normalized).unwrap();
        let best = normalized.max().unwrap();
        assert_eq!((best.market, best.price, best.converted), (3, dec!(120), true));
    }
}
