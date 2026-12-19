//! The state task: single owner and only writer of market state.

mod core;
pub mod view;

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, MissedTickBehavior, interval},
};

pub use self::core::{ConnectionReport, Core, FeedEvent, StatusEvent};
use self::view::MarketView;
use crate::config::Tunables;

/// Adapters block when the queue is full, which pushes back on the exchange
/// socket. One ordered queue (rather than a latest-value slot per market plus
/// a separate signal channel) guarantees that `Synced` is never processed
/// before the trade it vouches for. Bursts still collapse: the task drains a
/// batch and publishes one view.
pub const FEED_QUEUE: usize = 1_024;
const BATCH: usize = 256;

pub enum Query {
    Connections(oneshot::Sender<Vec<ConnectionReport>>),
    Events(oneshot::Sender<Vec<StatusEvent>>),
}

pub struct StateTask {
    pub core: Core,
    pub feed: mpsc::Receiver<FeedEvent>,
    pub queries: mpsc::Receiver<Query>,
    pub tunables: watch::Receiver<Tunables>,
    pub view: watch::Sender<Arc<MarketView>>,
    pub evaluation_interval: Duration,
}

impl StateTask {
    pub async fn run(mut self) {
        let mut tick = interval(self.evaluation_interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let slack = self.evaluation_interval + Duration::from_secs(1);
        let mut batch = Vec::with_capacity(BATCH);
        loop {
            tokio::select! {
                n = self.feed.recv_many(&mut batch, BATCH) => {
                    if n == 0 {
                        return;
                    }
                    let wall = Utc::now();
                    let mut dirty = false;
                    for event in batch.drain(..) {
                        // Evidence alone never changes what customers see
                        // while healthy, so it does not force a publication.
                        dirty |= !matches!(event, FeedEvent::Evidence(..));
                        self.core.apply(event, wall);
                    }
                    if dirty {
                        self.core.evaluate(Instant::now(), wall);
                        self.publish();
                    }
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    let violations = self.core.freshness_violations(now, slack);
                    if violations > 0 {
                        tracing::error!(violations, "freshness invariant violated: evaluation ran late");
                    }
                    metrics::counter!("freshness_violation_total").increment(violations as u64);
                    if self.core.evaluate(now, Utc::now()) {
                        self.publish();
                    }
                    self.record_gauges(now);
                }
                Some(query) = self.queries.recv() => match query {
                    Query::Connections(reply) => {
                        let _ = reply.send(self.core.connection_reports(Instant::now()));
                    }
                    Query::Events(reply) => {
                        let _ = reply.send(self.core.events().cloned().collect());
                    }
                },
                Ok(()) = self.tunables.changed() => {
                    let tunables = self.tunables.borrow_and_update().clone();
                    self.core.set_tunables(tunables, Utc::now());
                    self.core.evaluate(Instant::now(), Utc::now());
                    self.publish();
                }
            }
        }
    }

    fn publish(&self) {
        self.view.send_replace(Arc::new(self.core.view()));
    }

    fn record_gauges(&self, now: Instant) {
        for c in self.core.connection_reports(now) {
            // The slot, not the generation, keeps label cardinality fixed.
            let slot = c.connection.split('.').next().unwrap_or_default().to_string();
            let labels = [("exchange", c.exchange), ("connection", slot)];
            metrics::gauge!("feed_connection_state", &labels).set(f64::from(u8::from(c.state == "synced")));
            if let Some(age) = c.last_evidence_age_ms {
                metrics::gauge!("feed_last_evidence_age_seconds", &labels).set(age as f64 / 1_000.0);
            }
        }
        let view = self.core.view();
        for (market, quote) in view.markets.iter().zip(&view.quotes) {
            metrics::gauge!("market_status", "market" => market.id.clone()).set(f64::from(quote.status as u8));
        }
        for (market, percent) in self.core.deviations() {
            metrics::gauge!("price_deviation_percent", "market" => view.markets[market].id.clone()).set(percent);
        }
    }
}
