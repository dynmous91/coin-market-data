//! Ingest: per exchange, two redundant supervised connections plus periodic
//! reconciliation over REST. Nothing here is shared between exchanges, so a
//! failing exchange cannot affect another one (FR-07).

mod binance;
mod indodax;
mod limits;
mod rest;
mod session;
pub mod venue;

use std::{sync::Arc, time::Duration};

use anyhow::Result;
use serde::Serialize;
use tokio::{
    sync::{broadcast, mpsc, watch},
    task::JoinSet,
    time::{interval, sleep},
};
use tokio_util::task::AbortOnDropHandle;

use self::{
    binance::{Binance, Ticker},
    indodax::Indodax,
    limits::{Backoff, Budget, Cooldown},
    rest::RestClient,
    session::{Phase, Session},
    venue::{GRACE, Venue},
};
use crate::{
    config::{ExchangeConfig, Protocol},
    market::{ConnId, ExchangeIdx, MarketIdx, Markets, Trade},
    state::{FeedEvent, view::MarketView},
};

const SLOTS: u8 = 2;

/// Everything the tasks of one exchange share.
pub struct Feed {
    id: String,
    idx: ExchangeIdx,
    config: ExchangeConfig,
    markets: Vec<(MarketIdx, String)>,
    events: mpsc::Sender<FeedEvent>,
    rest: RestClient,
    connects: Budget,
    connect_cooldown: Cooldown,
    /// Tells the sessions that a market is behind REST.
    resync: broadcast::Sender<MarketIdx>,
    view: watch::Receiver<Arc<MarketView>>,
    /// A connection without data for this long is replaced.
    silence_limit: Duration,
}

/// Where this node stands against the exchange's rate limits.
#[derive(Debug, Serialize)]
pub struct LimitsReport {
    exchange: String,
    rest_budget_remaining: usize,
    connect_budget_remaining: usize,
    rest_cooldown_ms: Option<u64>,
    connect_cooldown_ms: Option<u64>,
}

impl Feed {
    pub fn new(
        config: ExchangeConfig,
        idx: ExchangeIdx,
        markets: &Markets,
        events: mpsc::Sender<FeedEvent>,
        view: watch::Receiver<Arc<MarketView>>,
    ) -> Result<Self> {
        Ok(Self {
            id: config.id.clone(),
            idx,
            markets: markets
                .iter()
                .enumerate()
                .filter(|(_, m)| m.exchange_idx == idx)
                .map(|(i, m)| (i, m.venue_symbol.clone()))
                .collect(),
            events,
            rest: RestClient::new(&config)?,
            connects: Budget::new(config.connects_per_5min, Duration::from_secs(300)),
            connect_cooldown: Cooldown::default(),
            resync: broadcast::channel(16).0,
            view,
            silence_limit: config.liveness_window * 2,
            config,
        })
    }

    /// Runs every task of this exchange until the state task goes away.
    pub async fn run(self: Arc<Self>) {
        let feed = self;
        let mut tasks = JoinSet::new();
        for slot in 0..SLOTS {
            tasks.spawn(supervise(feed.clone(), slot));
        }
        tasks.spawn(reconcile(feed.clone()));
        tasks.spawn(watch_symbols(feed.clone()));
        // These tasks only end by panicking or when the node stops.
        if let Some(Err(error)) = tasks.join_next().await {
            tracing::error!(exchange = feed.id, %error, "ingest task failed");
        }
    }

    pub fn limits(&self) -> LimitsReport {
        let ms = |c: &Cooldown| c.remaining().map(|d| d.as_millis() as u64);
        LimitsReport {
            exchange: self.id.clone(),
            rest_budget_remaining: self.rest.budget.remaining(),
            connect_budget_remaining: self.connects.remaining(),
            rest_cooldown_ms: ms(&self.rest.cooldown),
            connect_cooldown_ms: ms(&self.connect_cooldown),
        }
    }

    fn venue(&self) -> Box<dyn Venue> {
        let ws = self.config.ws_url.clone();
        match self.config.protocol {
            Protocol::Binance => Box::new(Binance::new(ws, Ticker::Full, &self.markets)),
            Protocol::Tokocrypto => Box::new(Binance::new(ws, Ticker::Mini, &self.markets)),
            Protocol::Indodax => {
                let token = self.config.ws_token.clone().unwrap_or_default();
                Box::new(Indodax::new(ws, token, &self.markets))
            }
        }
    }

    fn symbol(&self, market: MarketIdx) -> &str {
        let found = self.markets.iter().find(|(m, _)| *m == market);
        found.map(|(_, s)| s.as_str()).expect("market belongs to this exchange")
    }

    /// Waits when the state task is busy, which slows the socket reader.
    async fn report(&self, event: FeedEvent) {
        let _ = self.events.send(event).await;
    }
}

struct Running {
    id: ConnId,
    phase: watch::Receiver<Phase>,
    task: AbortOnDropHandle<String>,
}

/// Keeps one connection slot alive: restarts with backoff after a failure, and
/// replaces a retiring connection only after its successor is ready.
async fn supervise(feed: Arc<Feed>, slot: u8) {
    let mut backoff = Backoff::new(feed.config.backoff_cap);
    let mut generation = 0;
    let mut start = async |lifetime: Duration| {
        feed.connect_cooldown.wait().await;
        feed.connects.acquire().await;
        let id = ConnId { exchange: feed.idx, slot, generation };
        generation += 1;
        let (phase_tx, phase) = watch::channel(Phase::Starting);
        let session = Session { feed: feed.clone(), id, lifetime, phase: phase_tx };
        Running { id, phase, task: AbortOnDropHandle::new(tokio::spawn(session.run())) }
    };
    let lifetime = feed.config.connection_lifetime;
    // The second slot retires half a lifetime earlier the first time, so the
    // two slots never roll over together afterwards.
    let first = if slot == 0 { lifetime } else { lifetime / 2 };
    let mut active = start(first).await;

    loop {
        let ended = tokio::select! {
            ended = &mut active.task => Some(ended),
            Ok(_) = active.phase.wait_for(|p| *p == Phase::Retiring) => None,
        };
        match ended {
            Some(ended) => {
                if *active.phase.borrow() != Phase::Starting {
                    backoff.reset();
                }
                let why = ended.unwrap_or_else(|e| format!("session panicked: {e}"));
                feed.report(FeedEvent::Closed(active.id)).await;
                let delay = backoff.next();
                tracing::warn!(exchange = feed.id, connection = %active.id, why, ?delay, "connection ended");
                sleep(delay).await;
                active = start(lifetime).await;
            }
            None => {
                let mut next = start(lifetime).await;
                let ready = tokio::select! {
                    r = next.phase.wait_for(|p| *p != Phase::Starting) => r.is_ok(),
                    // The old connection died first: the successor takes over
                    // as it is and becomes ready on its own.
                    _ = &mut active.task => true,
                };
                let retired = if ready { std::mem::replace(&mut active, next) } else { next };
                tracing::info!(exchange = feed.id, connection = %retired.id, ready, "connection retired");
                retired.task.abort();
                feed.report(FeedEvent::Closed(retired.id)).await;
                if ready {
                    backoff.reset();
                } else {
                    sleep(backoff.next()).await;
                }
            }
        }
    }
}

/// Compares each market with REST, to catch a stream that silently diverged.
async fn reconcile(feed: Arc<Feed>) {
    let pause = feed.config.reconcile_interval / feed.markets.len() as u32;
    loop {
        for (market, symbol) in &feed.markets {
            sleep(pause).await;
            let reference = match feed.rest.last_trade(symbol).await {
                Ok(trade) => trade,
                Err(error) => {
                    tracing::warn!(exchange = feed.id, symbol, error = format!("{error:#}"), "reconciliation skipped");
                    continue;
                }
            };
            if !feed.is_behind(*market, &reference) {
                continue;
            }
            // The stream may simply deliver the same trade a moment later.
            sleep(GRACE).await;
            if feed.is_behind(*market, &reference) {
                tracing::warn!(exchange = feed.id, symbol, "stream is behind REST");
                metrics::counter!("reconcile_mismatch_total", "exchange" => feed.id.clone()).increment(1);
                let _ = feed.resync.send(*market);
            }
        }
    }
}

impl Feed {
    fn is_behind(&self, market: MarketIdx, reference: &Trade) -> bool {
        let view = self.view.borrow();
        // Without a price the sessions are already fetching a baseline.
        view.quotes[market].trade.as_ref().is_some_and(|held| match (reference.version, held.version) {
            (Some(r), Some(h)) => r > h,
            _ => reference.source_time > held.source_time,
        })
    }
}

/// Detects delisted or suspended pairs. A failed poll changes nothing.
async fn watch_symbols(feed: Arc<Feed>) {
    let symbols: Vec<String> = feed.markets.iter().map(|(_, s)| s.clone()).collect();
    let mut tick = interval(feed.config.symbols_interval);
    loop {
        tick.tick().await;
        match feed.rest.halted(&symbols).await {
            Ok(halted) => {
                for ((market, _), halted) in feed.markets.iter().zip(halted) {
                    feed.report(FeedEvent::Halted(*market, halted)).await;
                }
            }
            Err(error) => tracing::warn!(exchange = feed.id, error = format!("{error:#}"), "symbol status poll failed"),
        }
    }
}
