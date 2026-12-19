//! Builds one-second records from every trade, before the live view skips any.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use metrics::{counter, gauge};
use tokio::{
    sync::mpsc,
    time::{MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;

use super::{
    SECOND, ceil, floor,
    queue::{Entry, Queue, SecondRecord},
    role::{CurrentRole, Role},
};
use crate::market::{Catalog, QuoteIdx, StatusChange, Trade, TradeOrder};

const CHANNEL_CAPACITY: usize = 65_536;
/// Closed seconds stay in memory this long, so a late trade can still correct its record.
const REVISABLE: TimeDelta = TimeDelta::seconds(120);

enum Event {
    Trade(QuoteIdx, Trade),
    Resumed(QuoteIdx, DateTime<Utc>),
    Continued(QuoteIdx),
    Interrupted(Vec<QuoteIdx>),
    Alive(Vec<QuoteIdx>, DateTime<Utc>),
    Missed(QuoteIdx, DateTime<Utc>, DateTime<Utc>, &'static str),
}

/// Lets adapters report to the recorder without ever waiting for it.
#[derive(Clone)]
pub struct RecorderHandle(Option<Link>);

#[derive(Clone)]
struct Link {
    events: mpsc::Sender<Event>,
    overloaded: Arc<AtomicBool>,
}

impl RecorderHandle {
    /// For running the live view without history.
    pub fn disabled() -> Self {
        Self(None)
    }

    fn send(&self, event: impl FnOnce() -> Event) {
        if let Some(link) = &self.0
            && link.events.try_send(event()).is_err()
        {
            // The recorder marks the whole period as a gap when it catches up.
            link.overloaded.store(true, Ordering::Relaxed);
        }
    }

    pub fn trade(&self, quote: QuoteIdx, trade: &Trade) {
        self.send(|| Event::Trade(quote, trade.clone()));
    }

    /// Every trade from `at` onwards will be reported; earlier ones may be missing.
    pub fn resumed(&self, quote: QuoteIdx, at: DateTime<Utc>) {
        self.send(|| Event::Resumed(quote, at));
    }

    /// Reconnected, and everything missed meanwhile was replayed.
    pub fn continued(&self, quote: QuoteIdx) {
        self.send(|| Event::Continued(quote));
    }

    pub fn interrupted(&self, quotes: &[QuoteIdx]) {
        self.send(|| Event::Interrupted(quotes.to_vec()));
    }

    /// The connection carrying these quotations was working at `at`.
    pub fn alive(&self, quotes: &[QuoteIdx], at: DateTime<Utc>) {
        self.send(|| Event::Alive(quotes.to_vec(), at));
    }

    /// Trades between these moments, both included, may be missing.
    pub fn missed(
        &self,
        quote: QuoteIdx,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        reason: &'static str,
    ) {
        self.send(|| Event::Missed(quote, from, to, reason));
    }
}

/// Position of a trade within its second.
type Position = (DateTime<Utc>, u64);

struct Building {
    record: SecondRecord,
    first: Position,
    last: Position,
    changed: bool,
}

#[derive(Default)]
struct Track {
    seconds: BTreeMap<DateTime<Utc>, Building>,
    /// Whether trades are arriving without interruption.
    recording: bool,
    alive_at: Option<DateTime<Utc>>,
    through: Option<DateTime<Utc>>,
    status: Option<StatusChange>,
}

pub struct Recorder {
    catalog: Arc<Catalog>,
    close_after: TimeDelta,
    tracks: Vec<Track>,
    out: Vec<Entry>,
    /// The queue refused entries, so a gap must be opened when it works again.
    queue_failed: bool,
    role: CurrentRole,
    /// Another copy recorded until now, so this one starts afresh when it takes over.
    stood_by: bool,
}

impl Recorder {
    pub fn new(catalog: Arc<Catalog>, close_after: Duration, role: CurrentRole) -> Self {
        let tracks = catalog.iter().map(|_| Track::default()).collect();
        Self {
            catalog,
            close_after: TimeDelta::from_std(close_after).unwrap_or(SECOND),
            tracks,
            out: Vec::new(),
            queue_failed: false,
            role,
            stood_by: false,
        }
    }

    fn id(&self, quote: QuoteIdx) -> i16 {
        self.catalog.get(quote).id
    }

    fn gap(&mut self, quote: QuoteIdx, from: DateTime<Utc>, to: DateTime<Utc>, reason: &str) {
        let from = floor(from, SECOND);
        self.out.push(Entry::Gap {
            quotation: self.id(quote),
            from,
            to: (floor(to, SECOND) + SECOND).max(from + SECOND),
            reason: reason.to_owned(),
        });
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::Trade(quote, trade) => self.on_trade(quote, &trade),
            Event::Resumed(quote, at) => {
                // The second in progress is only partly covered, and the exchange may still
                // be reporting trades from just before the subscription.
                let at = ceil(at, SECOND) + SECOND;
                let track = &mut self.tracks[quote.0];
                track.recording = true;
                track.through = Some(at);
                track.alive_at = Some(at);
                let quotation = self.id(quote);
                self.out.push(Entry::Resumed { quotation, at });
            }
            Event::Continued(quote) => {
                if self.tracks[quote.0].through.is_some() {
                    self.tracks[quote.0].recording = true;
                } else {
                    self.on_event(Event::Resumed(quote, Utc::now()));
                }
            }
            Event::Interrupted(quotes) => {
                for quote in quotes {
                    self.tracks[quote.0].recording = false;
                }
            }
            Event::Alive(quotes, at) => {
                for quote in quotes {
                    let track = &mut self.tracks[quote.0];
                    track.alive_at = track.alive_at.max(Some(at));
                }
            }
            Event::Missed(quote, from, to, reason) => self.gap(quote, from, to, reason),
        }
    }

    fn on_trade(&mut self, quote: QuoteIdx, trade: &Trade) {
        let quotation = self.id(quote);
        let second = floor(trade.time, SECOND);
        let number = match trade.order {
            TradeOrder::Id(n) | TradeOrder::Sequence(n) => n,
            TradeOrder::TimeOnly => 0,
        };
        let position = (trade.time, number);
        let track = &mut self.tracks[quote.0];
        if !track.seconds.contains_key(&second)
            && track.through.is_some_and(|t| second < t - REVISABLE)
        {
            // Its record has left memory, so it cannot be corrected here.
            self.gap(quote, second, second, "late_trade");
            return;
        }
        let building = track.seconds.entry(second).or_insert_with(|| Building {
            record: SecondRecord {
                quotation,
                second,
                open: trade.price,
                high: trade.price,
                low: trade.price,
                close: trade.price,
                volume: Default::default(),
                trades: 0,
            },
            first: position,
            last: position,
            changed: true,
        });
        let record = &mut building.record;
        if position < building.first {
            building.first = position;
            record.open = trade.price;
        }
        if position >= building.last {
            building.last = position;
            record.close = trade.price;
        }
        record.high = record.high.max(trade.price);
        record.low = record.low.min(trade.price);
        record.volume += trade.quantity;
        record.trades += 1;
        building.changed = true;
    }

    fn on_status(&mut self, change: StatusChange) {
        self.tracks[change.quote.0].status = Some(change.clone());
        self.out.push(Entry::Status {
            quotation: self.id(change.quote),
            status: change.status.to_string(),
            reason: change.reason.map(|r| r.as_str().to_owned()),
            at: change.at,
        });
    }

    /// Everything since the last known complete second is in doubt.
    fn on_overload(&mut self, now: DateTime<Utc>) {
        counter!("recorder_overloads_total").increment(1);
        tracing::error!(
            event = "recording.overloaded",
            "trades arrived faster than they could be recorded; a gap is opened"
        );
        for i in 0..self.tracks.len() {
            if let Some(through) = self.tracks[i].through {
                self.gap(QuoteIdx(i), through, now, "recorder_overloaded");
            }
        }
    }

    /// Closes finished seconds and returns everything that must be stored.
    fn take(&mut self, now: DateTime<Utc>) -> Vec<Entry> {
        for (i, track) in self.tracks.iter_mut().enumerate() {
            for building in track.seconds.values_mut() {
                let closes = building.record.second + SECOND + self.close_after;
                if building.changed && closes <= now {
                    building.changed = false;
                    self.out.push(Entry::Price(building.record.clone()));
                }
            }
            if !track.recording {
                continue;
            }
            let Some((through, alive_at)) = track.through.zip(track.alive_at) else {
                continue;
            };
            let complete = floor(now.min(alive_at) - self.close_after, SECOND);
            if complete > through {
                track.through = Some(complete);
                self.out.push(Entry::Through {
                    quotation: self.catalog.get(QuoteIdx(i)).id,
                    at: complete,
                });
                track
                    .seconds
                    .retain(|second, b| b.changed || *second >= complete - REVISABLE);
            }
        }
        std::mem::take(&mut self.out)
    }

    /// After a period without storing, declares recording resumed. Whatever nobody recorded
    /// then becomes a gap.
    fn restart(&mut self, now: DateTime<Utc>) {
        for i in 0..self.tracks.len() {
            if self.tracks[i].recording {
                self.on_event(Event::Resumed(QuoteIdx(i), now));
            } else {
                // Even a complete replay on reconnecting cannot cover this period.
                self.tracks[i].through = None;
            }
        }
    }

    async fn store(&mut self, queue: &Arc<Queue>, now: DateTime<Utc>) {
        if self.role.get() == Role::Standby {
            self.take(now);
            self.stood_by = true;
            return;
        }
        let takes_over = std::mem::take(&mut self.stood_by);
        if takes_over {
            for i in 0..self.tracks.len() {
                if let Some(status) = self.tracks[i].status.clone() {
                    self.on_status(StatusChange { at: now, ..status });
                }
            }
        }
        if self.queue_failed || takes_over {
            self.restart(now);
        }
        let entries = self.take(now);
        let target = queue.clone();
        let result = tokio::task::spawn_blocking(move || target.append(&entries)).await;
        match result.unwrap_or_else(|e| Err(std::io::Error::other(e))) {
            Ok(()) => {
                if std::mem::take(&mut self.queue_failed) {
                    tracing::info!(
                        event = "recording.queue.recovered",
                        "recording queue works again"
                    );
                }
            }
            Err(error) => {
                counter!("recorder_queue_errors_total").increment(1);
                if !std::mem::replace(&mut self.queue_failed, true) {
                    tracing::error!(event = "recording.queue.failed", %error, "cannot write the recording queue; a gap will be opened");
                }
            }
        }
        gauge!("recorder_queue_bytes").set(queue.bytes() as f64);
        gauge!("recorder_queue_failed").set(f64::from(u8::from(self.queue_failed)));
    }

    /// Starts recording. The returned task ends after `cancel` and a final write.
    pub fn spawn(
        mut self,
        queue: Arc<Queue>,
        mut statuses: mpsc::UnboundedReceiver<StatusChange>,
        cancel: CancellationToken,
    ) -> (RecorderHandle, tokio::task::JoinHandle<()>) {
        let (events, mut inbox) = mpsc::channel(CHANNEL_CAPACITY);
        let overloaded = Arc::new(AtomicBool::new(false));
        let handle = RecorderHandle(Some(Link {
            events,
            overloaded: overloaded.clone(),
        }));
        let task = tokio::spawn(async move {
            let mut tick = interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        while let Ok(event) = inbox.try_recv() {
                            self.on_event(event);
                        }
                        self.store(&queue, Utc::now()).await;
                        return;
                    }
                    _ = tick.tick() => {
                        let now = Utc::now();
                        if overloaded.swap(false, Ordering::Relaxed) {
                            self.on_overload(now);
                        }
                        self.store(&queue, now).await;
                    }
                    Some(change) = statuses.recv() => self.on_status(change),
                    Some(event) = inbox.recv() => self.on_event(event),
                }
            }
        });
        (handle, task)
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;
    use crate::config::Config;

    const Q: QuoteIdx = QuoteIdx(0);

    fn at(ms: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(1_800_000_000_000 + ms).unwrap()
    }

    fn recorder() -> Recorder {
        let config = Config::parse(include_str!("../../config/default.toml")).unwrap();
        let catalog = Arc::new(Catalog::from_config(&config));
        Recorder::new(
            catalog,
            config.recording.close_after,
            CurrentRole::default(),
        )
    }

    fn trade(r: &mut Recorder, id: u64, ms: i64, price: i64) {
        let trade = Trade {
            order: TradeOrder::Id(id),
            price: price.into(),
            quantity: 2.into(),
            time: at(ms),
        };
        r.on_event(Event::Trade(Q, trade));
    }

    fn prices(entries: &[Entry]) -> Vec<(i64, [i64; 4], i32)> {
        use rust_decimal::prelude::ToPrimitive;
        entries
            .iter()
            .filter_map(|e| match e {
                Entry::Price(p) => Some((
                    (p.second - at(0)).num_seconds(),
                    [p.open, p.high, p.low, p.close].map(|d| d.to_i64().unwrap()),
                    p.trades,
                )),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn keeps_every_extreme_and_closes_two_seconds_later() {
        let mut r = recorder();
        for (i, (ms, price)) in [(100, 10), (200, 15), (300, 5), (999, 12)]
            .into_iter()
            .enumerate()
        {
            trade(&mut r, i as u64, ms, price);
        }
        assert!(prices(&r.take(at(2999))).is_empty());
        assert_eq!(prices(&r.take(at(3000))), [(0, [10, 15, 5, 12], 4)]);
        assert!(prices(&r.take(at(4000))).is_empty());
    }

    #[test]
    fn a_late_trade_corrects_its_record() {
        let mut r = recorder();
        trade(&mut r, 2, 500, 10);
        r.take(at(3000));
        trade(&mut r, 1, 400, 7);
        assert_eq!(prices(&r.take(at(4000))), [(0, [7, 10, 7, 10], 2)]);
    }

    #[test]
    fn progress_stops_when_the_connection_goes_quiet_and_a_gap_follows() {
        let mut r = recorder();
        r.on_event(Event::Resumed(Q, at(0)));
        r.on_event(Event::Alive(vec![Q], at(10_000)));
        let through = |entries: Vec<Entry>| {
            entries.into_iter().find_map(|e| match e {
                Entry::Through { at, .. } => Some(at),
                _ => None,
            })
        };
        // Alive until 10 s although the clock says 30 s: only 8 s are certain.
        assert_eq!(through(r.take(at(30_000))), Some(at(8_000)));
        r.on_event(Event::Interrupted(vec![Q]));
        r.on_event(Event::Alive(vec![Q], at(40_000)));
        assert_eq!(through(r.take(at(50_000))), None);
        r.on_event(Event::Resumed(Q, at(60_500)));
        let resumed = Entry::Resumed {
            quotation: 1,
            at: at(62_000),
        };
        assert_eq!(r.take(at(60_600)), [resumed]);
    }

    #[test]
    fn a_trade_too_old_to_correct_opens_a_gap() {
        let mut r = recorder();
        r.on_event(Event::Resumed(Q, at(0)));
        r.on_event(Event::Alive(vec![Q], at(600_000)));
        r.take(at(600_000));
        trade(&mut r, 1, 1_000, 10);
        let entries = r.take(at(601_000));
        assert!(matches!(&entries[0], Entry::Gap { from, to, .. }
            if *from == at(1_000) && *to == at(2_000)));
    }

    #[tokio::test]
    async fn a_full_queue_becomes_a_gap_once_it_works_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut r = recorder();
        r.on_event(Event::Resumed(Q, at(0)));
        let full = Arc::new(Queue::open(&dir.path().join("a"), 10).unwrap());
        r.store(&full, at(1_000)).await;
        assert!(r.queue_failed);
        let working = Arc::new(Queue::open(&dir.path().join("b"), 1 << 20).unwrap());
        r.store(&working, at(5_000)).await;
        assert!(!r.queue_failed);
        let entries = Queue::read(&working.oldest().unwrap().unwrap()).unwrap();
        assert!(entries.contains(&Entry::Resumed {
            quotation: 1,
            at: at(6_000)
        }));
    }

    /// Moments from which recording was declared complete.
    fn resumed(entries: &[Entry]) -> Vec<DateTime<Utc>> {
        entries
            .iter()
            .filter_map(|e| match e {
                Entry::Resumed { at, .. } => Some(*at),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn taking_over_never_hides_the_time_spent_standing_by() {
        let dir = tempfile::tempdir().unwrap();
        let queue = Arc::new(Queue::open(dir.path(), 1 << 20).unwrap());
        let other = QuoteIdx(1);
        let mut r = recorder();
        r.on_event(Event::Resumed(Q, at(0)));
        r.on_event(Event::Resumed(other, at(0)));
        r.role.set(Role::Standby);
        trade(&mut r, 1, 5_000, 10);
        r.store(&queue, at(20_000)).await;
        assert_eq!(queue.bytes(), 0, "the recording copy stores these");

        // The second quotation is disconnected while this copy takes over, and the exchange
        // replays only what was missed since the disconnection.
        r.on_event(Event::Interrupted(vec![other]));
        r.role.set(Role::Recording);
        r.store(&queue, at(30_000)).await;
        r.on_event(Event::Continued(other));
        let mut entries = Queue::read(&queue.oldest().unwrap().unwrap()).unwrap();
        entries.extend(r.take(at(31_000)));
        let resumed = resumed(&entries);
        assert_eq!(resumed.len(), 2);
        assert!(resumed[0] >= at(30_000));
    }
}
