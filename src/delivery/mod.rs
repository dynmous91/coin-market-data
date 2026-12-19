//! Delivery: turns state changes into at most one compact update per interval,
//! encoded once and shared by every stream.

pub mod wire;

use std::{
    collections::HashMap,
    fmt::Write,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use chrono::Utc;
use tokio::{
    sync::{broadcast, broadcast::error::RecvError, watch},
    time::{Instant, MissedTickBehavior, interval},
};

use self::wire::Selection;
use crate::{config::Tunables, state::view::MarketView};

/// The state customers have been told about after frame `number`.
pub struct Baseline {
    number: u64,
    pub view: Arc<MarketView>,
    snapshots: Mutex<HashMap<Selection, Bytes>>,
}

impl Baseline {
    fn new(number: u64, view: Arc<MarketView>) -> Arc<Self> {
        Arc::new(Self { number, view, snapshots: Mutex::default() })
    }

    fn body(&self, selection: Selection) -> Bytes {
        let mut cache = self.snapshots.lock().expect("snapshot cache lock");
        cache.entry(selection).or_insert_with(|| wire::snapshot(&self.view, selection).into()).clone()
    }

    /// The complete snapshot object, as served over REST and in the stream.
    pub fn snapshot(&self, selection: Selection, seq: u64) -> String {
        let body = self.body(selection);
        let mut out = String::with_capacity(body.len() + 64);
        write!(out, r#"{{"seq":{seq},"server_time":"{}","#, wire::time(Utc::now())).expect("write to string");
        out.push_str(std::str::from_utf8(&body).expect("bodies are JSON"));
        out
    }
}

/// One conflated change, from the previous baseline to the next.
struct Frame {
    number: u64,
    old: Arc<MarketView>,
    new: Arc<MarketView>,
    /// Receive time of the oldest trade in this frame.
    received: Option<Instant>,
    bodies: Mutex<HashMap<Selection, Option<Bytes>>>,
}

impl Frame {
    fn body(&self, selection: Selection) -> Option<Bytes> {
        let mut cache = self.bodies.lock().expect("frame cache lock");
        cache.entry(selection).or_insert_with(|| wire::update(&self.old, &self.new, selection).map(Bytes::from)).clone()
    }
}

#[derive(Clone)]
pub struct Hub {
    frames: broadcast::Sender<Arc<Frame>>,
    baseline: watch::Receiver<Arc<Baseline>>,
}

pub struct Conflator {
    frames: broadcast::Sender<Arc<Frame>>,
    baseline: watch::Sender<Arc<Baseline>>,
    view: watch::Receiver<Arc<MarketView>>,
    tunables: watch::Receiver<Tunables>,
}

pub fn channel(
    view: watch::Receiver<Arc<MarketView>>,
    tunables: watch::Receiver<Tunables>,
    lag_capacity: usize,
) -> (Conflator, Hub) {
    let frames = broadcast::channel(lag_capacity).0;
    let (tx, rx) = watch::channel(Baseline::new(0, view.borrow().clone()));
    (Conflator { frames: frames.clone(), baseline: tx, view, tunables }, Hub { frames, baseline: rx })
}

impl Conflator {
    pub async fn run(mut self) {
        loop {
            let period = self.tunables.borrow_and_update().conflation_interval;
            let mut tick = interval(period);
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = tick.tick() => self.emit(),
                    changed = self.tunables.changed() => match changed {
                        Ok(()) => break,
                        Err(_) => return,
                    },
                }
            }
        }
    }

    fn emit(&mut self) {
        let old = self.baseline.borrow().clone();
        let new = self.view.borrow().clone();
        if Arc::ptr_eq(&old.view, &new) {
            return;
        }
        let changed = old.view.quotes.iter().zip(&new.quotes).filter_map(|(a, b)| {
            let trade = b.trade.as_ref()?;
            (a.trade.as_ref() != Some(trade)).then_some(trade.received)
        });
        let frame = Arc::new(Frame {
            number: old.number + 1,
            received: changed.min(),
            old: old.view.clone(),
            new: new.clone(),
            bodies: Mutex::default(),
        });
        if frame.body(Selection::all(new.markets.len())).is_none() {
            return;
        }
        for (market, (a, b)) in new.markets.iter().zip(old.view.quotes.iter().zip(&new.quotes)) {
            if let Some(trade) = b.trade.as_ref().filter(|t| a.trade.as_ref() != Some(t)) {
                let age = (Utc::now() - trade.source_time).to_std().unwrap_or_default();
                metrics::histogram!("source_to_delivery_seconds", "exchange" => market.exchange.clone()).record(age);
            }
        }
        // Publish the baseline before the frame: a stream that subscribes in
        // between sees the frame as already included and skips it.
        self.baseline.send_replace(Baseline::new(frame.number, new));
        let _ = self.frames.send(frame);
    }
}

impl Hub {
    pub fn baseline(&self) -> Arc<Baseline> {
        self.baseline.borrow().clone()
    }

    /// Resolves once customers would be served a complete view.
    pub async fn complete(&self) {
        let mut baseline = self.baseline.clone();
        let _ = baseline.wait_for(|b| b.view.is_complete()).await;
    }

    pub fn subscribe(&self, selection: Selection) -> Subscription {
        // Subscribe first, so no frame can fall between snapshot and updates.
        let frames = self.frames.subscribe();
        Subscription {
            frames,
            baseline: self.baseline.clone(),
            selection,
            seen: 0,
            seq: 0,
            latency: metrics::histogram!("update_delivery_seconds"),
            lagged: metrics::counter!("sse_lagged_total"),
        }
    }
}

/// One customer's position in the update sequence.
pub struct Subscription {
    frames: broadcast::Receiver<Arc<Frame>>,
    baseline: watch::Receiver<Arc<Baseline>>,
    selection: Selection,
    /// Number of the last frame reflected in what this customer knows.
    seen: u64,
    seq: u64,
    latency: metrics::Histogram,
    lagged: metrics::Counter,
}

impl Subscription {
    pub fn snapshot(&mut self) -> Bytes {
        let baseline = self.baseline.borrow().clone();
        self.seen = baseline.number;
        self.seq += 1;
        format!("event: snapshot\ndata: {}\n\n", baseline.snapshot(self.selection, self.seq)).into()
    }

    /// The next update, or a new snapshot after falling behind. Returns
    /// `None` when the node stops. Cancel-safe.
    pub async fn next(&mut self) -> Option<Bytes> {
        loop {
            match self.frames.recv().await {
                Ok(frame) if frame.number <= self.seen => {}
                Ok(frame) => {
                    self.seen = frame.number;
                    let Some(body) = frame.body(self.selection) else { continue };
                    if let Some(received) = frame.received {
                        self.latency.record(received.elapsed());
                    }
                    self.seq += 1;
                    let mut event = Vec::with_capacity(body.len() + 48);
                    event.extend_from_slice(format!("event: update\ndata: {{\"seq\":{},", self.seq).as_bytes());
                    event.extend_from_slice(&body);
                    event.extend_from_slice(b"\n\n");
                    return Some(event.into());
                }
                Err(RecvError::Lagged(missed)) => {
                    tracing::debug!(missed, "slow consumer gets a fresh snapshot");
                    self.lagged.increment(1);
                    // Skip to the live end before taking the snapshot, or the
                    // retained frames would soon overflow again.
                    self.frames = self.frames.resubscribe();
                    return Some(self.snapshot());
                }
                Err(RecvError::Closed) => return None,
            }
        }
    }

    pub fn heartbeat(&mut self) -> Bytes {
        self.seq += 1;
        let now = wire::time(Utc::now());
        format!("event: heartbeat\ndata: {{\"seq\":{},\"server_time\":\"{now}\"}}\n\n", self.seq).into()
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        config::Config,
        market::Trade,
        state::{Core, FeedEvent},
    };

    struct Rig {
        core: Core,
        view: watch::Sender<Arc<MarketView>>,
        conflator: Conflator,
        hub: Hub,
        _tunables: watch::Sender<Tunables>,
    }

    impl Rig {
        fn new(lag_capacity: usize) -> Self {
            let config = Config::parse(include_str!("../../config/sim.toml")).unwrap();
            let names: Vec<_> = config.exchanges.iter().map(|e| (e.id.clone(), e.name.clone())).collect();
            let core = Core::new("test".into(), config.markets(), &names, config.tunables(), Utc::now());
            let (view, view_rx) = watch::channel(Arc::new(core.view()));
            let (_tunables, tunables_rx) = watch::channel(config.tunables());
            let (conflator, hub) = channel(view_rx, tunables_rx, lag_capacity);
            Self { core, view, conflator, hub, _tunables }
        }

        fn trade(&mut self, market: usize, version: u64) {
            let trade = Trade {
                price: Decimal::from(version),
                version: Some(version),
                source_time: Utc::now(),
                received_at: Utc::now(),
                received: Instant::now(),
            };
            self.core.apply(FeedEvent::Trade(market, trade), Utc::now());
            self.view.send_replace(Arc::new(self.core.view()));
        }
    }

    fn text(event: Bytes) -> String {
        String::from_utf8(event.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn burst_collapses_into_one_update_with_the_latest_price() {
        let mut rig = Rig::new(4);
        let mut customer = rig.hub.subscribe(Selection::all(9));
        customer.snapshot();
        for version in 1..=100 {
            rig.trade(0, version);
        }
        rig.conflator.emit();
        rig.conflator.emit();
        let event = text(customer.next().await.unwrap());
        assert!(
            event.starts_with("event: update\ndata: {\"seq\":2,\"q\":{\"indodax:BTC-IDR\":{\"p\":\"100\",\"v\":100,"),
            "{event}"
        );
        assert!(customer.frames.is_empty(), "an unchanged view sends nothing");
    }

    #[tokio::test]
    async fn lagging_customer_gets_a_snapshot_and_then_continues() {
        let mut rig = Rig::new(2);
        let mut customer = rig.hub.subscribe(Selection::all(9));
        customer.snapshot();
        for version in 1..=10 {
            rig.trade(0, version);
            rig.conflator.emit();
        }
        let event = text(customer.next().await.unwrap());
        assert!(event.starts_with("event: snapshot\ndata: {\"seq\":2,"), "{event}");
        assert!(event.contains("\"version\":10"));
        rig.trade(0, 11);
        rig.conflator.emit();
        let event = text(customer.next().await.unwrap());
        assert!(
            event.starts_with("event: update\ndata: {\"seq\":3,"),
            "frames covered by the snapshot are skipped: {event}"
        );
        assert!(event.contains("\"v\":11"));
    }

    #[tokio::test]
    async fn equal_selections_share_one_encoding_and_filtered_ones_see_only_their_markets() {
        let mut rig = Rig::new(4);
        let only_first = Selection { markets: 1, convert: false };
        let mut filtered = rig.hub.subscribe(only_first);
        filtered.snapshot();
        rig.trade(5, 7);
        rig.conflator.emit();
        rig.trade(0, 8);
        rig.conflator.emit();
        let event = text(filtered.next().await.unwrap());
        assert!(event.contains("\"seq\":2") && event.contains("indodax:BTC-IDR"), "no gap for skipped frames: {event}");
        let baseline = rig.hub.baseline();
        assert_eq!(baseline.body(only_first).as_ptr(), baseline.body(only_first).as_ptr());
    }
}
