//! Checks continuously that exchanges labelled as one market really print the same trades.

use std::collections::{HashMap, VecDeque};

use rust_decimal::Decimal;

const REMEMBERED_TRADES: usize = 4096;

#[derive(Default)]
struct RecentTrades {
    prices: HashMap<u64, Decimal>,
    order: VecDeque<u64>,
}

impl RecentTrades {
    fn insert(&mut self, id: u64, price: Decimal) {
        if self.prices.insert(id, price).is_none() {
            self.order.push_back(id);
        }
        if self.order.len() > REMEMBERED_TRADES
            && let Some(old) = self.order.pop_front()
        {
            self.prices.remove(&old);
        }
    }
}

/// Recent trades by (liquidity group, pair) and then exchange.
#[derive(Default)]
pub struct SharedMarketCheck {
    recent: HashMap<(String, String), HashMap<String, RecentTrades>>,
}

impl SharedMarketCheck {
    /// Returns whether the same trade ID on another exchange carried the same price,
    /// or `None` while no other exchange has reported it.
    pub fn observe(
        &mut self,
        group: &str,
        pair: &str,
        exchange: &str,
        id: u64,
        price: Decimal,
    ) -> Option<bool> {
        let venues = self
            .recent
            .entry((group.to_owned(), pair.to_owned()))
            .or_default();
        let matched = venues
            .iter()
            .filter(|(name, _)| *name != exchange)
            .find_map(|(_, trades)| trades.prices.get(&id))
            .map(|other| *other == price);
        venues
            .entry(exchange.to_owned())
            .or_default()
            .insert(id, price);
        matched
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_the_same_trade_across_exchanges() {
        let mut check = SharedMarketCheck::default();
        let (ten, eleven) = (Decimal::from(10), Decimal::from(11));
        assert_eq!(check.observe("g", "BTC/IDR", "binance", 1, ten), None);
        assert_eq!(
            check.observe("g", "BTC/IDR", "tokocrypto", 1, ten),
            Some(true)
        );
        assert_eq!(check.observe("g", "BTC/IDR", "binance", 2, ten), None);
        assert_eq!(
            check.observe("g", "BTC/IDR", "tokocrypto", 2, eleven),
            Some(false)
        );
    }
}
