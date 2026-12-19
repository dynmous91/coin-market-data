//! Turns market changes into numbered, pre-encoded messages shared by every viewer.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use metrics::{counter, histogram};
use serde::Serialize;
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, sleep_until},
};
use tokio_util::sync::CancellationToken;
use utoipa::ToSchema;

use crate::market::{ComparisonView, Market, MarketView, QuoteView, time_ms};

/// How often trade age and status are re-evaluated without a new trade.
const EVALUATE_EVERY: Duration = Duration::from_secs(1);

/// The market, or what changed in it. A snapshot holds everything. An `update` holds only what
/// changed since the version before, each item whole: replace yours, never merge fields.
#[derive(Serialize, ToSchema)]
#[schema(as = MarketMessage)]
#[serde(rename_all = "camelCase")]
pub struct MarketMessage<'a> {
    /// Goes up by one with every change. Starts again when the service restarts or another copy
    /// of it answers, so compare versions only within one connection.
    #[schema(minimum = 1, example = 18342)]
    version: u64,
    /// When the service calculated this. Not the time of any trade.
    #[serde(serialize_with = "time_ms")]
    generated_at: DateTime<Utc>,
    /// Identified by `exchange` and `pair`.
    #[schema(value_type = Vec<QuoteView>)]
    quotes: Vec<&'a QuoteView>,
    /// Identified by `asset`.
    #[schema(value_type = Vec<ComparisonView>)]
    comparisons: Vec<&'a ComparisonView>,
}

/// Sent when nothing changed for a while, so that a silent connection can be told from a quiet
/// market.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Heartbeat {
    /// The version this connection already has.
    #[schema(minimum = 1, example = 18342)]
    pub version: u64,
    #[serde(serialize_with = "time_ms")]
    pub server_time: DateTime<Utc>,
}

/// The market at one version, ready to send.
#[derive(Clone)]
pub struct Published {
    pub version: u64,
    /// Body of `GET /v1/markets`.
    pub snapshot: Bytes,
    pub snapshot_event: Bytes,
    /// Changes since `version - 1`.
    pub update_event: Bytes,
}

pub struct Publisher {
    market: Arc<Market>,
    publish_interval: Duration,
    last: MarketView,
    sender: watch::Sender<Published>,
}

impl Publisher {
    pub fn new(market: Arc<Market>, publish_interval: Duration) -> Self {
        let last = market.view(Utc::now());
        let sender = watch::Sender::new(encode(1, &last, Bytes::new()));
        Self {
            market,
            publish_interval,
            last,
            sender,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<Published> {
        self.sender.subscribe()
    }

    /// The first change after a quiet period goes out at once; later ones wait for the window.
    pub async fn run(mut self, cancel: CancellationToken) {
        let mut evaluate = interval(EVALUATE_EVERY);
        evaluate.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut window_ends = Instant::now();
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                () = self.market.changed() => {}
                _ = evaluate.tick() => self.market.evaluate(Utc::now()),
            }
            if Instant::now() < window_ends {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = sleep_until(window_ends) => {}
                }
            }
            if self.publish(Utc::now()) {
                window_ends = Instant::now() + self.publish_interval;
            }
        }
    }

    /// Sends what changed. Returns whether anything did.
    fn publish(&mut self, now: DateTime<Utc>) -> bool {
        let view = self.market.view(now);
        let quotes: Vec<(usize, &QuoteView)> = view
            .quotes
            .iter()
            .zip(&self.last.quotes)
            .enumerate()
            .filter(|(_, (new, old))| new.differs_from(old))
            .map(|(i, (new, _))| (i, new))
            .collect();
        let comparisons: Vec<&ComparisonView> = view
            .comparisons
            .iter()
            .zip(&self.last.comparisons)
            .filter(|(new, old)| new != old)
            .map(|(new, _)| new)
            .collect();
        let version = self.sender.borrow().version;
        let changed = !quotes.is_empty() || !comparisons.is_empty();
        if changed {
            for (i, quote) in &quotes {
                if quote.last_trade_at != self.last.quotes[*i].last_trade_at
                    && let Some(at) = self.market.received_at(crate::market::QuoteIdx(*i))
                {
                    histogram!("publish_delay_seconds")
                        .record((now - at).num_microseconds().unwrap_or(0).max(0) as f64 / 1e6);
                }
            }
            let update = MarketMessage {
                version: version + 1,
                generated_at: now,
                quotes: quotes.into_iter().map(|(_, q)| q).collect(),
                comparisons,
            };
            let event = event("update", &json(&update));
            counter!("updates_published_total").increment(1);
            histogram!("update_bytes").record(event.len() as f64);
            self.sender.send_replace(encode(version + 1, &view, event));
        } else {
            // Refresh the confirmation times new viewers receive, without waking anyone.
            self.sender.send_if_modified(|published| {
                let update = published.update_event.clone();
                *published = encode(version, &view, update);
                false
            });
        }
        self.last = view;
        changed
    }
}

fn encode(version: u64, view: &MarketView, update_event: Bytes) -> Published {
    let snapshot = json(&MarketMessage {
        version,
        generated_at: view.generated_at,
        quotes: view.quotes.iter().collect(),
        comparisons: view.comparisons.iter().collect(),
    });
    Published {
        version,
        snapshot_event: event("snapshot", &snapshot),
        snapshot: snapshot.into(),
        update_event,
    }
}

pub fn json(value: &impl Serialize) -> Vec<u8> {
    // These types hold only strings, numbers and lists, which always serialise.
    serde_json::to_vec(value).expect("view types serialise to JSON")
}

/// Formats a server-sent event. JSON contains no raw line breaks, so one data line is enough.
pub fn event(name: &str, data: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(name.len() + data.len() + 16);
    out.extend_from_slice(b"event: ");
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(b"\ndata: ");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\n\n");
    out.into()
}
