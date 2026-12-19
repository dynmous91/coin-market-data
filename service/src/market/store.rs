//! Latest accepted trade and feed state of every quotation.
//!
//! Feed health alone decides status. Trade age never does; it only affects whether a
//! price may be compared.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
};

use chrono::{DateTime, TimeDelta, Utc};
use metrics::{counter, gauge};
use rust_decimal::Decimal;
use serde::Serialize;
use tokio::sync::{Notify, mpsc};
use utoipa::ToSchema;

use super::{
    Catalog, MarketView, QuoteIdx, Reason, Status, Trade, TradeOrder,
    shared_market::SharedMarketCheck, view,
};
use crate::config::MarketConfig;

const REMEMBERED_DISRUPTIONS: usize = 100;

#[derive(Clone, Debug)]
pub struct StatusChange {
    pub quote: QuoteIdx,
    pub status: Status,
    pub reason: Option<Reason>,
    pub at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub(super) struct QuoteState {
    pub last: Option<Trade>,
    pub received_at: Option<DateTime<Utc>>,
    pub status: Status,
    pub reason: Option<Reason>,
    pub status_since: DateTime<Utc>,
    /// When the feed was last confirmed healthy.
    pub confirmed_at: Option<DateTime<Utc>>,
}

/// One interruption of an exchange, from the first affected quotation to the last recovery.
#[derive(Clone, Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Disruption {
    #[schema(value_type = String, example = "binance")]
    pub exchange: Arc<str>,
    /// Every pair affected so far.
    #[schema(value_type = Vec<String>, example = json!(["BTC/IDR"]))]
    pub pairs: BTreeSet<String>,
    /// Why the first pair was interrupted.
    pub cause: Reason,
    pub started_at: DateTime<Utc>,
    /// Null while the interruption lasts.
    #[schema(required)]
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeHealth {
    #[schema(value_type = String, example = "binance")]
    pub exchange: Arc<str>,
    /// The worst status among the exchange's quotations.
    pub status: Status,
    pub since: DateTime<Utc>,
    #[schema(required)]
    pub last_confirmed_at: Option<DateTime<Utc>>,
    #[schema(required)]
    pub last_recovered_at: Option<DateTime<Utc>>,
}

struct Inner {
    quotes: Vec<QuoteState>,
    disruptions: VecDeque<Disruption>,
    shared: SharedMarketCheck,
}

pub struct Market {
    catalog: Arc<Catalog>,
    config: MarketConfig,
    silence_timeout: TimeDelta,
    inner: Mutex<Inner>,
    changed: Notify,
    status_log: mpsc::UnboundedSender<StatusChange>,
}

impl Market {
    /// Every status change is also sent to `status_log`, starting with the initial state.
    pub fn new(
        catalog: Arc<Catalog>,
        config: MarketConfig,
        silence_timeout: std::time::Duration,
        status_log: mpsc::UnboundedSender<StatusChange>,
        now: DateTime<Utc>,
    ) -> Self {
        let quotes = catalog
            .iter()
            .map(|(quote, _)| {
                let _ = status_log.send(StatusChange {
                    quote,
                    status: Status::Unavailable,
                    reason: Some(Reason::Connecting),
                    at: now,
                });
                QuoteState {
                    last: None,
                    received_at: None,
                    status: Status::Unavailable,
                    reason: Some(Reason::Connecting),
                    status_since: now,
                    confirmed_at: None,
                }
            })
            .collect();
        Self {
            catalog,
            config,
            silence_timeout: delta(silence_timeout),
            inner: Mutex::new(Inner {
                quotes,
                disruptions: VecDeque::new(),
                shared: SharedMarketCheck::default(),
            }),
            changed: Notify::new(),
            status_log,
        }
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Resolves when a price or status has changed since the last call.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // No code panics while holding the lock in a way that leaves state half-written.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Stores a trade if it is newer than the one shown. Does not change status.
    pub fn apply(&self, quote: QuoteIdx, trade: Trade, received_at: DateTime<Utc>) -> bool {
        let mut inner = self.lock();
        let q = self.catalog.get(quote);
        if let TradeOrder::Id(id) = trade.order
            && let Some(matches) =
                inner
                    .shared
                    .observe(&q.liquidity_group, &q.pair, &q.exchange, id, trade.price)
        {
            let result = if matches { "match" } else { "mismatch" };
            counter!("shared_market_trades_total", "pair" => q.pair.clone(), "result" => result)
                .increment(1);
        }
        let state = &mut inner.quotes[quote.0];
        if state.last.as_ref().is_some_and(|l| !trade.is_newer_than(l)) {
            return false;
        }
        state.last = Some(trade);
        state.received_at = Some(received_at);
        drop(inner);
        self.changed.notify_one();
        true
    }

    /// Whether `trade` is newer than the trade shown now.
    pub fn is_behind(&self, quote: QuoteIdx, trade: &Trade) -> bool {
        self.lock().quotes[quote.0]
            .last
            .as_ref()
            .is_none_or(|last| trade.is_newer_than(last))
    }

    pub fn last_price(&self, quote: QuoteIdx) -> Option<Decimal> {
        self.lock().quotes[quote.0].last.as_ref().map(|t| t.price)
    }

    pub fn status(&self, quote: QuoteIdx) -> Status {
        self.lock().quotes[quote.0].status
    }

    /// The connection is alive, the subscription is acknowledged and the latest trade is known.
    pub fn confirm(&self, quote: QuoteIdx, now: DateTime<Utc>) {
        let mut inner = self.lock();
        let state = &mut inner.quotes[quote.0];
        if state.last.is_none() {
            return;
        }
        state.confirmed_at = Some(now);
        self.set_status(&mut inner, quote, Status::Current, None, now);
    }

    /// Something arrived on a live connection, which re-confirms its current quotations.
    pub fn heard_from(&self, quotes: &[QuoteIdx], now: DateTime<Utc>) {
        let mut inner = self.lock();
        for quote in quotes {
            let state = &mut inner.quotes[quote.0];
            if state.status == Status::Current {
                state.confirmed_at = Some(now);
            }
        }
    }

    /// The quotation can no longer be trusted as the latest.
    pub fn degrade(&self, quote: QuoteIdx, reason: Reason, now: DateTime<Utc>) {
        let mut inner = self.lock();
        if inner.quotes[quote.0].status == Status::Current {
            self.set_status(&mut inner, quote, Status::Stale, Some(reason), now);
        }
    }

    /// Moves quotations between states as time passes. Also a backstop in case an adapter hangs.
    pub fn evaluate(&self, now: DateTime<Utc>) {
        let mut inner = self.lock();
        for (quote, q) in self.catalog.iter() {
            let state = &inner.quotes[quote.0];
            let silent_for = state.confirmed_at.map(|at| now - at);
            match state.status {
                Status::Current if silent_for.is_none_or(|age| age > self.silence_timeout) => {
                    let reason = Some(Reason::ConnectionSilent);
                    self.set_status(&mut inner, quote, Status::Stale, reason, now);
                }
                Status::Stale
                    if now - state.status_since >= delta(self.config.unavailable_after) =>
                {
                    let reason = state.reason;
                    self.set_status(&mut inner, quote, Status::Unavailable, reason, now);
                }
                _ => {}
            }
            let state = &inner.quotes[quote.0];
            let labels = [
                ("exchange", q.exchange.to_string()),
                ("pair", q.pair.clone()),
            ];
            gauge!("quotation_current", &labels)
                .set(f64::from(u8::from(state.status == Status::Current)));
            if let Some(at) = state.confirmed_at {
                gauge!("quotation_confirmed_age_seconds", &labels).set(seconds(now - at));
            }
            if let Some(last) = &state.last {
                gauge!("quotation_trade_age_seconds", &labels).set(seconds(now - last.time));
            }
        }
    }

    fn set_status(
        &self,
        inner: &mut Inner,
        quote: QuoteIdx,
        status: Status,
        reason: Option<Reason>,
        now: DateTime<Utc>,
    ) {
        let state = &mut inner.quotes[quote.0];
        if state.status == status {
            return;
        }
        let previous = state.status;
        state.status = status;
        state.reason = reason;
        state.status_since = now;

        let q = self.catalog.get(quote);
        tracing::info!(
            event = "quotation.status.changed",
            exchange = %q.exchange,
            pair = %q.pair,
            %previous,
            %status,
            reason = reason.map(Reason::as_str),
            "status changed"
        );
        self.log_disruption(inner, quote, status, reason, now);
        // The log is optional; without a recorder nobody listens.
        let _ = self.status_log.send(StatusChange {
            quote,
            status,
            reason,
            at: now,
        });
        self.changed.notify_one();
    }

    fn log_disruption(
        &self,
        inner: &mut Inner,
        quote: QuoteIdx,
        status: Status,
        reason: Option<Reason>,
        now: DateTime<Utc>,
    ) {
        let q = self.catalog.get(quote);
        let open = inner
            .disruptions
            .iter()
            .position(|d| d.ended_at.is_none() && d.exchange == q.exchange);
        match (status, reason) {
            (Status::Current, _) => {
                let recovered = self
                    .catalog
                    .iter()
                    .filter(|(_, other)| other.exchange == q.exchange)
                    .all(|(i, _)| inner.quotes[i.0].status == Status::Current);
                if recovered && let Some(i) = open {
                    let disruption = &mut inner.disruptions[i];
                    disruption.ended_at = Some(now);
                    tracing::info!(
                        event = "exchange.disruption.ended",
                        exchange = %q.exchange,
                        cause = disruption.cause.as_str(),
                        pairs = disruption.pairs.len(),
                        duration_ms = (now - disruption.started_at).num_milliseconds(),
                        "every quotation is current again"
                    );
                }
            }
            (_, Some(cause)) => {
                if let Some(i) = open {
                    inner.disruptions[i].pairs.insert(q.pair.clone());
                } else {
                    counter!("disruptions_total", "exchange" => q.exchange.to_string(), "cause" => cause.as_str())
                        .increment(1);
                    tracing::warn!(
                        event = "exchange.disruption.started",
                        exchange = %q.exchange,
                        pair = %q.pair,
                        cause = cause.as_str(),
                        "prices can no longer be trusted as the latest"
                    );
                    inner.disruptions.push_front(Disruption {
                        exchange: q.exchange.clone(),
                        pairs: BTreeSet::from([q.pair.clone()]),
                        cause,
                        started_at: now,
                        ended_at: None,
                    });
                    inner.disruptions.truncate(REMEMBERED_DISRUPTIONS);
                }
            }
            _ => {}
        }
    }

    pub fn view(&self, now: DateTime<Utc>) -> MarketView {
        view::build(&self.catalog, &self.lock().quotes, &self.config, now)
    }

    /// Receipt time of the trade shown, for measuring delivery delay.
    pub fn received_at(&self, quote: QuoteIdx) -> Option<DateTime<Utc>> {
        self.lock().quotes[quote.0].received_at
    }

    /// Most recent first.
    pub fn disruptions(&self) -> Vec<Disruption> {
        self.lock().disruptions.iter().cloned().collect()
    }

    pub fn exchange_health(&self) -> Vec<ExchangeHealth> {
        let inner = self.lock();
        let mut health: Vec<ExchangeHealth> = Vec::new();
        for (quote, q) in self.catalog.iter() {
            let state = &inner.quotes[quote.0];
            let Some(row) = health.iter_mut().find(|h| h.exchange == q.exchange) else {
                health.push(ExchangeHealth {
                    exchange: q.exchange.clone(),
                    status: state.status,
                    since: state.status_since,
                    last_confirmed_at: state.confirmed_at,
                    last_recovered_at: inner
                        .disruptions
                        .iter()
                        .filter(|d| d.exchange == q.exchange)
                        .filter_map(|d| d.ended_at)
                        .max(),
                });
                continue;
            };
            if severity(state.status) > severity(row.status) {
                row.status = state.status;
                row.since = state.status_since;
            }
            row.last_confirmed_at = row.last_confirmed_at.max(state.confirmed_at);
        }
        health
    }
}

fn severity(status: Status) -> u8 {
    match status {
        Status::Current => 0,
        Status::Stale => 1,
        Status::Unavailable => 2,
    }
}

pub(super) fn delta(duration: std::time::Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or(TimeDelta::MAX)
}

fn seconds(delta: TimeDelta) -> f64 {
    delta.num_milliseconds() as f64 / 1000.0
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;
    use crate::config::Config;

    fn at(second: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000 + second, 0).unwrap()
    }

    fn market() -> (Market, mpsc::UnboundedReceiver<StatusChange>) {
        let config = Config::parse(include_str!("../../config/default.toml")).unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let catalog = Arc::new(Catalog::from_config(&config));
        let silence = config.feeds.silence_timeout;
        (Market::new(catalog, config.market, silence, tx, at(0)), rx)
    }

    fn trade(id: u64, second: i64) -> Trade {
        Trade {
            order: TradeOrder::Id(id),
            price: Decimal::from(id),
            quantity: Decimal::ONE,
            time: at(second),
        }
    }

    #[test]
    fn follows_the_status_rules() {
        let (market, _rx) = market();
        let q = QuoteIdx(3);
        // A live feed without a known trade is not current.
        market.confirm(q, at(0));
        assert_eq!(market.status(q), Status::Unavailable);

        market.apply(q, trade(1, 0), at(0));
        market.confirm(q, at(1));
        assert_eq!(market.status(q), Status::Current);

        market.degrade(q, Reason::ConnectionClosed, at(2));
        assert_eq!(market.status(q), Status::Stale);
        market.evaluate(at(31));
        assert_eq!(market.status(q), Status::Stale);
        market.evaluate(at(32));
        assert_eq!(market.status(q), Status::Unavailable);

        market.confirm(q, at(40));
        assert_eq!(market.status(q), Status::Current);
        let log = market.disruptions();
        assert_eq!(log.len(), 1);
        assert_eq!(log[0].cause, Reason::ConnectionClosed);
    }

    #[test]
    fn a_quiet_market_stays_current_while_the_feed_answers() {
        let (market, _rx) = market();
        let q = QuoteIdx(0);
        market.apply(q, trade(1, 0), at(0));
        market.confirm(q, at(0));
        for s in 1..600 {
            market.heard_from(&[q], at(s));
            market.evaluate(at(s));
        }
        assert_eq!(market.status(q), Status::Current);
    }

    #[test]
    fn silence_is_noticed_even_if_the_adapter_hangs() {
        let (market, _rx) = market();
        let q = QuoteIdx(0);
        market.apply(q, trade(1, 0), at(0));
        market.confirm(q, at(0));
        market.evaluate(at(7));
        assert_eq!(market.status(q), Status::Current);
        market.evaluate(at(8));
        assert_eq!(market.status(q), Status::Stale);
    }

    #[test]
    fn never_replaces_a_trade_with_an_older_one() {
        let (market, _rx) = market();
        let q = QuoteIdx(4);
        assert!(market.apply(q, trade(5, 10), at(10)));
        assert!(!market.apply(q, trade(5, 10), at(11)));
        assert!(!market.apply(q, trade(4, 20), at(20)));
        assert_eq!(market.last_price(q), Some(Decimal::from(5)));
    }

    #[test]
    fn one_disruption_covers_every_pair_until_all_recover() {
        let (market, _rx) = market();
        let binance = market.catalog().of_exchange("binance");
        for q in &binance {
            market.apply(*q, trade(1, 0), at(0));
            market.confirm(*q, at(0));
        }
        market.degrade(binance[0], Reason::SubscriptionSilent, at(10));
        market.degrade(binance[1], Reason::ConnectionClosed, at(12));
        market.confirm(binance[0], at(20));
        let open = market.disruptions();
        assert_eq!((open.len(), open[0].ended_at), (1, None));
        assert_eq!((open[0].pairs.len(), open[0].started_at), (2, at(10)));
        let health = |m: &Market| {
            let all = m.exchange_health();
            all.into_iter().find(|h| &*h.exchange == "binance").unwrap()
        };
        assert_eq!(health(&market).status, Status::Stale);

        market.confirm(binance[1], at(25));
        assert_eq!(market.disruptions()[0].ended_at, Some(at(25)));
        let recovered = health(&market);
        assert_eq!(recovered.status, Status::Current);
        assert_eq!(recovered.last_recovered_at, Some(at(25)));
    }
}
