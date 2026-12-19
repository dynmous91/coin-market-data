//! The freshness state machine. Pure: it performs no I/O and takes the clock
//! as an argument, so every rule here can be tested deterministically.
//!
//! Invariant (NFR-02): a market is `current` only while at least one of its
//! exchange's connections is synced for that market *and* has produced
//! evidence within the liveness window. Trade age is never an input.

use std::collections::{BTreeMap, VecDeque};

use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use serde::Serialize;
use tokio::time::Instant;

use super::view::{ExchangeView, MarketView, QuoteView, RateView};
use crate::{
    config::Tunables,
    market::{ConnId, ExchangeIdx, MarketIdx, Markets, Reason, Status, Trade},
};

/// What adapters report to the state task.
#[derive(Debug, Clone)]
pub enum FeedEvent {
    Opened(ConnId),
    Closed(ConnId),
    /// Any valid data message from the exchange.
    Evidence(ConnId, Instant),
    Trade(MarketIdx, Trade),
    /// The connection is continuous for this market since its last
    /// reconciliation, so its data may be trusted.
    Synced(ConnId, MarketIdx),
    /// The connection may have missed updates for this market.
    Gap(ConnId, MarketIdx),
    /// The exchange lists the market as tradable (`false`) or not (`true`).
    Halted(MarketIdx, bool),
}

const EVENT_LOG_CAPACITY: usize = 10_000;
/// How long `recovered` is shown on a quote before it reads as plain current.
const RECOVERED_NOTICE: chrono::Duration = chrono::Duration::seconds(60);

#[derive(Debug)]
struct Connection {
    opened_at: DateTime<Utc>,
    last_evidence: Option<Instant>,
    /// Indexed by market; only this exchange's entries are used.
    synced: Vec<bool>,
    /// The market lost sync because of a gap, as opposed to never having it.
    gapped: Vec<bool>,
    gaps: u64,
    resyncs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusEvent {
    pub id: String,
    pub node_id: String,
    pub scope: &'static str,
    pub scope_id: String,
    pub from_status: Option<String>,
    pub to_status: String,
    pub reason: Option<Reason>,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionReport {
    pub exchange: String,
    pub connection: String,
    pub state: &'static str,
    pub opened_at: DateTime<Utc>,
    pub last_evidence_age_ms: Option<u64>,
    pub unsynced_markets: Vec<String>,
    pub gaps: u64,
    pub resyncs: u64,
}

pub struct Core {
    node_id: String,
    markets: Markets,
    tunables: Tunables,
    /// Ordered so that reports and logs are stable.
    connections: BTreeMap<ConnId, Connection>,
    /// Most recent evidence per exchange, kept after its connections close.
    last_evidence: Vec<Option<Instant>>,
    halted: Vec<bool>,
    quotes: Vec<QuoteView>,
    /// Time of the stored trade when it came without a sequence number.
    baselines: Vec<Option<DateTime<Utc>>>,
    exchanges: Vec<ExchangeView>,
    rate: RateView,
    deviating: Vec<bool>,
    events: VecDeque<StatusEvent>,
    event_seq: u64,
}

impl Core {
    pub fn new(
        node_id: String,
        markets: Markets,
        exchanges: &[(String, String)],
        tunables: Tunables,
        now: DateTime<Utc>,
    ) -> Self {
        let quote =
            QuoteView { trade: None, status: Status::Unavailable, reason: Some(Reason::Initializing), since: now };
        Self {
            node_id,
            connections: BTreeMap::new(),
            last_evidence: vec![None; exchanges.len()],
            halted: vec![false; markets.len()],
            quotes: vec![quote; markets.len()],
            baselines: vec![None; markets.len()],
            exchanges: exchanges
                .iter()
                .map(|(id, name)| ExchangeView {
                    id: id.clone(),
                    name: name.clone(),
                    status: Status::Unavailable,
                    reason: Some(Reason::Initializing),
                    since: now,
                    synced_connections: 0,
                })
                .collect(),
            rate: RateView::initial(),
            deviating: vec![false; markets.len()],
            events: VecDeque::new(),
            event_seq: 0,
            markets,
            tunables,
        }
    }

    pub fn apply(&mut self, event: FeedEvent, wall: DateTime<Utc>) {
        match event {
            FeedEvent::Opened(id) => {
                let n = self.markets.len();
                self.connections.insert(
                    id,
                    Connection {
                        opened_at: wall,
                        last_evidence: None,
                        synced: vec![false; n],
                        gapped: vec![false; n],
                        gaps: 0,
                        resyncs: 0,
                    },
                );
                self.log_connection(id, "open", None, wall);
            }
            FeedEvent::Closed(id) => {
                if self.connections.remove(&id).is_some() {
                    self.log_connection(id, "closed", Some(Reason::Disconnected), wall);
                }
            }
            FeedEvent::Evidence(id, at) => {
                if let Some(c) = self.connections.get_mut(&id) {
                    c.last_evidence = c.last_evidence.max(Some(at));
                    let seen = &mut self.last_evidence[id.exchange];
                    *seen = (*seen).max(Some(at));
                }
            }
            FeedEvent::Trade(market, trade) => {
                let current = &mut self.quotes[market].trade;
                let baseline = &mut self.baselines[market];
                if supersedes(&trade, current.as_ref(), *baseline) {
                    *baseline = trade.version.is_none().then_some(trade.source_time);
                    // A baseline without a sequence number keeps the highest
                    // one seen, so the published version never decreases.
                    let version = trade.version.or(current.as_ref().and_then(|t| t.version));
                    *current = Some(Trade { version, ..trade });
                }
            }
            FeedEvent::Synced(id, market) => {
                if let Some(c) = self.connections.get_mut(&id) {
                    c.resyncs += u64::from(c.gapped[market]);
                    c.synced[market] = true;
                    c.gapped[market] = false;
                }
            }
            FeedEvent::Gap(id, market) => {
                if let Some(c) = self.connections.get_mut(&id) {
                    c.synced[market] = false;
                    c.gapped[market] = true;
                    c.gaps += 1;
                }
            }
            FeedEvent::Halted(market, halted) => self.halted[market] = halted,
        }
    }

    pub fn set_tunables(&mut self, tunables: Tunables, wall: DateTime<Utc>) {
        self.tunables = tunables;
        self.log("node", self.node_id.clone(), None, "config", Some(Reason::ConfigChanged), wall);
    }

    /// Re-derives every status from connection evidence. Returns whether
    /// anything other than a price changed.
    pub fn evaluate(&mut self, now: Instant, wall: DateTime<Utc>) -> bool {
        let mut changed = false;
        for market in 0..self.markets.len() {
            let (status, reason) = self.judge(market, now);
            let quote = &mut self.quotes[market];
            if quote.status != status {
                let from = quote.status;
                let first_sync = from == Status::Unavailable && quote.reason == Some(Reason::Initializing);
                let logged = match status {
                    Status::Current if !first_sync => Some(Reason::Recovered),
                    _ => reason,
                };
                *quote = QuoteView { trade: quote.trade.take(), status, reason: logged, since: wall };
                changed = true;
                let id = self.markets[market].id.clone();
                self.log("market", id, Some(from), status.as_str(), logged, wall);
            } else if status != Status::Current && quote.reason != reason {
                quote.reason = reason;
                changed = true;
            } else if status == Status::Current && quote.reason.is_some() && wall - quote.since > RECOVERED_NOTICE {
                quote.reason = None;
                changed = true;
            }
        }
        changed |= self.evaluate_exchanges(now, wall);

        let rate = self.rate.next(&self.markets, &self.quotes, wall);
        if rate.status != self.rate.status {
            let from = self.rate.status;
            self.log("rate", super::view::RATE_ID.into(), Some(from), rate.status.as_str(), rate.reason, wall);
        }
        changed |= rate != self.rate;
        self.rate = rate;
        self.warn_on_deviation();
        changed
    }

    fn warn_on_deviation(&mut self) {
        let limit = self.tunables.deviation_alert_percent;
        let mut deviating = vec![false; self.markets.len()];
        for (market, percent) in self.deviations() {
            deviating[market] = percent > limit;
            if percent > limit && !self.deviating[market] {
                tracing::warn!(market = self.markets[market].id, percent, "price deviates from its peers");
            }
        }
        self.deviating = deviating;
    }

    fn judge(&self, market: MarketIdx, now: Instant) -> (Status, Option<Reason>) {
        let exchange = self.markets[market].exchange_idx;
        if !self.tunables.enabled[market] {
            return (Status::Unavailable, Some(Reason::MarketDisabled));
        }
        if self.halted[market] {
            return (Status::Unavailable, Some(Reason::MarketHalted));
        }
        let quote = &self.quotes[market];
        let mut gapped_but_live = false;
        for (_, c) in self.of(exchange) {
            if self.live(exchange, c, now) {
                if c.synced[market] && quote.trade.is_some() {
                    return (Status::Current, None);
                }
                gapped_but_live |= c.gapped[market];
            }
        }
        let reason = match quote.reason {
            Some(Reason::Initializing) => return (Status::Unavailable, Some(Reason::Initializing)),
            // The first cause explains the incident. Reconnect attempts made
            // while recovering must not relabel it.
            Some(r @ (Reason::FeedSilent | Reason::GapDetected | Reason::Disconnected))
                if quote.status != Status::Current =>
            {
                r
            }
            _ if gapped_but_live => Reason::GapDetected,
            _ if self.of(exchange).any(|(_, c)| c.synced[market]) => Reason::FeedSilent,
            _ => Reason::Disconnected,
        };
        let unavailable_after = self.tunables.thresholds[exchange].unavailable_after;
        let lost = self.last_evidence[exchange].is_none_or(|at| now.saturating_duration_since(at) >= unavailable_after);
        // Once unavailable, only a completed resync restores the market.
        if lost || quote.status == Status::Unavailable {
            (Status::Unavailable, Some(reason))
        } else {
            (Status::Stale, Some(reason))
        }
    }

    fn of(&self, exchange: ExchangeIdx) -> impl Iterator<Item = (&ConnId, &Connection)> {
        self.connections.iter().filter(move |(id, _)| id.exchange == exchange)
    }

    fn live(&self, exchange: ExchangeIdx, c: &Connection, now: Instant) -> bool {
        let window = self.tunables.thresholds[exchange].liveness_window;
        c.last_evidence.is_some_and(|at| now.saturating_duration_since(at) <= window)
    }

    /// Markets that are tradable. Halted and disabled markets say nothing
    /// about the health of the exchange itself.
    fn active(&self, exchange: ExchangeIdx) -> impl Iterator<Item = MarketIdx> + '_ {
        (0..self.markets.len())
            .filter(move |&m| self.markets[m].exchange_idx == exchange && self.tunables.enabled[m] && !self.halted[m])
    }

    fn evaluate_exchanges(&mut self, now: Instant, wall: DateTime<Utc>) -> bool {
        let mut changed = false;
        for x in 0..self.exchanges.len() {
            let worst = self
                .active(x)
                .map(|m| &self.quotes[m])
                .max_by_key(|q| q.status)
                .map_or((Status::Unavailable, Some(Reason::MarketDisabled)), |q| (q.status, q.reason));
            let synced =
                self.of(x).filter(|(_, c)| self.live(x, c, now) && self.active(x).all(|m| c.synced[m])).count();
            let view = &mut self.exchanges[x];
            changed |= (view.status, view.reason, view.synced_connections) != (worst.0, worst.1, synced);
            view.synced_connections = synced;
            view.reason = worst.1;
            if view.status != worst.0 {
                let from = std::mem::replace(&mut view.status, worst.0);
                view.since = wall;
                let id = view.id.clone();
                self.log("exchange", id, Some(from), worst.0.as_str(), worst.1, wall);
            }
        }
        changed
    }

    /// Independent audit of NFR-02: markets still published as `current` whose
    /// evidence is older than the window plus `slack` (a late evaluation).
    pub fn freshness_violations(&self, now: Instant, slack: std::time::Duration) -> usize {
        (0..self.markets.len())
            .filter(|&m| self.quotes[m].status == Status::Current)
            .filter(|&m| {
                let x = self.markets[m].exchange_idx;
                let limit = self.tunables.thresholds[x].liveness_window + slack;
                self.last_evidence[x].is_none_or(|at| now.saturating_duration_since(at) > limit)
            })
            .count()
    }

    /// Distance of each current price from the median of its native peers.
    /// Operator signal only: real dislocations are what traders look for.
    pub fn deviations(&self) -> Vec<(MarketIdx, f64)> {
        let mut out = Vec::new();
        for group in self.view().comparisons(false) {
            let mut prices: Vec<_> = group.members.iter().map(|m| m.price).collect();
            if prices.len() < 3 {
                continue;
            }
            prices.sort_unstable();
            let median = prices[prices.len() / 2];
            out.extend(group.members.iter().map(|m| {
                let ratio = (m.price - median).abs() / median;
                (m.market, ratio.to_f64().unwrap_or_default() * 100.0)
            }));
        }
        out
    }

    pub fn view(&self) -> MarketView {
        MarketView {
            markets: self.markets.clone(),
            quotes: self.quotes.clone(),
            exchanges: self.exchanges.clone(),
            rate: self.rate.clone(),
        }
    }

    pub fn connection_reports(&self, now: Instant) -> Vec<ConnectionReport> {
        self.connections
            .iter()
            .map(|(id, c)| {
                let unsynced: Vec<_> =
                    self.active(id.exchange).filter(|&m| !c.synced[m]).map(|m| self.markets[m].id.clone()).collect();
                let state = match () {
                    _ if c.last_evidence.is_some() && !self.live(id.exchange, c, now) => "silent",
                    _ if unsynced.is_empty() && c.last_evidence.is_some() => "synced",
                    _ => "syncing",
                };
                ConnectionReport {
                    exchange: self.exchanges[id.exchange].id.clone(),
                    connection: id.to_string(),
                    state,
                    opened_at: c.opened_at,
                    last_evidence_age_ms: c
                        .last_evidence
                        .map(|at| now.saturating_duration_since(at).as_millis() as u64),
                    unsynced_markets: unsynced,
                    gaps: c.gaps,
                    resyncs: c.resyncs,
                }
            })
            .collect()
    }

    pub fn events(&self) -> impl DoubleEndedIterator<Item = &StatusEvent> {
        self.events.iter()
    }

    fn log_connection(&mut self, id: ConnId, to: &str, reason: Option<Reason>, at: DateTime<Utc>) {
        let scope_id = format!("{}/{id}", self.exchanges[id.exchange].id);
        self.log("connection", scope_id, None, to, reason, at);
    }

    fn log(
        &mut self,
        scope: &'static str,
        scope_id: String,
        from: Option<Status>,
        to: &str,
        reason: Option<Reason>,
        at: DateTime<Utc>,
    ) {
        self.event_seq += 1;
        tracing::info!(
            node = self.node_id,
            scope,
            scope_id,
            from = from.map(Status::as_str),
            to,
            reason = reason.map(Reason::as_str),
            "status_event"
        );
        if scope != "connection" {
            metrics::counter!("status_transitions_total", "scope" => scope, "id" => scope_id.clone(),
                "to" => to.to_string(), "reason" => reason.map_or("none", Reason::as_str))
            .increment(1);
        }
        if self.events.len() == EVENT_LOG_CAPACITY {
            self.events.pop_front();
        }
        self.events.push_back(StatusEvent {
            id: format!("{}-{}", self.node_id, self.event_seq),
            node_id: self.node_id.clone(),
            scope,
            scope_id,
            from_status: from.map(|s| s.as_str().to_string()),
            to_status: to.to_string(),
            reason,
            at,
        });
    }
}

/// Whether `new` should replace `current`.
///
/// Sequenced trades compare by the exchange's own number, which makes the
/// duplicate copy from the redundant connection a no-op. Trades without a
/// comparable number (the Indodax REST fallback) can only compare by time, and
/// while one is stored (`baseline`) so must the sequenced trade replacing it.
fn supersedes(new: &Trade, current: Option<&Trade>, baseline: Option<DateTime<Utc>>) -> bool {
    let Some(current) = current else { return true };
    match new.version {
        Some(version) => current.version.is_none_or(|c| version > c) && baseline.is_none_or(|at| new.source_time >= at),
        None => new.source_time > current.source_time,
    }
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
