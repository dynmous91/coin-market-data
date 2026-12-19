use std::time::Duration;

use proptest::prelude::*;
use rust_decimal::Decimal;

use super::*;
use crate::config::Config;

const A: ConnId = ConnId { exchange: 0, slot: 0, generation: 0 };
const B: ConnId = ConnId { exchange: 0, slot: 1, generation: 0 };
const OTHER: ConnId = ConnId { exchange: 1, slot: 0, generation: 0 };

/// Drives a core with a hand-operated clock. Exchange 0 is Indodax (markets
/// 0-2), exchange 1 is Binance (markets 3-5).
struct Rig {
    core: Core,
    now: Instant,
    wall: DateTime<Utc>,
}

impl Rig {
    fn new() -> Self {
        let mut config = Config::parse(include_str!("../../config/sim.toml")).unwrap();
        config.exchanges[0].liveness_window = Duration::from_secs(5);
        let names: Vec<_> = config.exchanges.iter().map(|e| (e.id.clone(), e.name.clone())).collect();
        let wall = Utc::now();
        let core = Core::new("test".into(), config.markets(), &names, config.tunables(), wall);
        Self { core, now: Instant::now(), wall }
    }

    fn synced() -> Self {
        let mut rig = Self::new();
        for conn in [A, B] {
            rig.open(conn);
        }
        rig.eval();
        rig
    }

    fn open(&mut self, conn: ConnId) {
        self.send(FeedEvent::Opened(conn));
        self.send(FeedEvent::Evidence(conn, self.now));
        for m in 0..3 {
            let market = conn.exchange * 3 + m;
            self.trade(market, Some(1), 0);
            self.send(FeedEvent::Synced(conn, market));
        }
    }

    fn send(&mut self, event: FeedEvent) {
        self.core.apply(event, self.wall);
    }

    fn trade(&mut self, market: usize, version: Option<u64>, at_secs: i64) {
        let trade = Trade {
            price: Decimal::from(version.unwrap_or(999)),
            version,
            source_time: DateTime::from_timestamp(1_000_000 + at_secs, 0).unwrap(),
            received_at: self.wall,
            received: self.now,
        };
        self.send(FeedEvent::Trade(market, trade));
    }

    fn advance(&mut self, secs: u64) {
        self.now += Duration::from_secs(secs);
        self.wall += Duration::from_secs(secs);
        self.eval();
    }

    fn eval(&mut self) {
        self.core.evaluate(self.now, self.wall);
    }

    fn quote(&self, market: usize) -> (Status, Option<Reason>) {
        let q = &self.core.quotes[market];
        (q.status, q.reason)
    }

    fn price(&self, market: usize) -> Decimal {
        self.core.quotes[market].trade.as_ref().unwrap().price
    }
}

#[test]
fn starts_unavailable_and_becomes_current_once_synced() {
    let mut rig = Rig::new();
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Unavailable, Some(Reason::Initializing)));
    rig.send(FeedEvent::Opened(A));
    rig.send(FeedEvent::Evidence(A, rig.now));
    rig.trade(0, Some(1), 0);
    rig.eval();
    assert_eq!(rig.quote(0).0, Status::Unavailable, "a price alone is not enough");
    rig.send(FeedEvent::Synced(A, 0));
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Current, None));
}

#[test]
fn silence_goes_stale_then_unavailable_without_touching_other_exchanges() {
    let mut rig = Rig::synced();
    rig.open(OTHER);
    for _ in 0..5 {
        rig.advance(1);
        rig.send(FeedEvent::Evidence(OTHER, rig.now));
    }
    assert_eq!(rig.quote(0).0, Status::Current, "exactly at the window is still live");
    rig.advance(1);
    assert_eq!(rig.quote(0), (Status::Stale, Some(Reason::FeedSilent)));
    for _ in 0..24 {
        rig.send(FeedEvent::Evidence(OTHER, rig.now));
        rig.advance(1);
    }
    assert_eq!(rig.quote(0), (Status::Unavailable, Some(Reason::FeedSilent)));
    assert_eq!(rig.price(0), Decimal::ONE, "last known price stays visible");
    assert_eq!(rig.quote(3).0, Status::Current);
    assert_eq!(rig.core.exchanges[0].status, Status::Unavailable);
    assert_eq!(rig.core.exchanges[1].status, Status::Current);
}

#[test]
fn recovery_needs_a_resync_and_never_passes_through_stale() {
    let mut rig = Rig::synced();
    rig.send(FeedEvent::Closed(A));
    rig.send(FeedEvent::Closed(B));
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Stale, Some(Reason::Disconnected)));
    rig.advance(30);
    assert_eq!(rig.quote(0), (Status::Unavailable, Some(Reason::Disconnected)));
    let again = ConnId { generation: 1, ..A };
    rig.send(FeedEvent::Opened(again));
    rig.send(FeedEvent::Evidence(again, rig.now));
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Unavailable, Some(Reason::Disconnected)));
    rig.send(FeedEvent::Synced(again, 0));
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Current, Some(Reason::Recovered)));
    for _ in 0..61 {
        rig.send(FeedEvent::Evidence(again, rig.now));
        rig.advance(1);
    }
    assert_eq!(rig.quote(0), (Status::Current, None), "the recovery notice expires");
}

#[test]
fn one_healthy_connection_hides_a_gap_or_drop_on_the_other() {
    let mut rig = Rig::synced();
    rig.send(FeedEvent::Gap(A, 0));
    rig.eval();
    assert_eq!(rig.quote(0).0, Status::Current);
    rig.send(FeedEvent::Closed(B));
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Stale, Some(Reason::GapDetected)));
    assert_eq!(rig.quote(1).0, Status::Current, "only the affected market degrades");
    rig.send(FeedEvent::Synced(A, 0));
    rig.eval();
    assert_eq!(rig.quote(0), (Status::Current, Some(Reason::Recovered)));
}

#[test]
fn quiet_market_stays_current_while_its_feed_is_live() {
    let mut rig = Rig::synced();
    for _ in 0..600 {
        rig.send(FeedEvent::Evidence(A, rig.now));
        rig.advance(1);
    }
    assert_eq!(rig.quote(1), (Status::Current, None));
}

#[test]
fn unsequenced_baseline_fills_gaps_but_never_rewinds() {
    let mut rig = Rig::new();
    rig.trade(0, Some(10), 100);
    rig.trade(0, None, 100);
    assert_eq!(rig.price(0), Decimal::from(10), "same second: the sequenced trade wins");
    rig.trade(0, None, 105);
    assert_eq!(rig.price(0), Decimal::from(999));
    assert_eq!(rig.core.quotes[0].trade.as_ref().unwrap().version, Some(10));
    rig.trade(0, Some(11), 103);
    assert_eq!(rig.price(0), Decimal::from(999), "older than the baseline");
    rig.trade(0, Some(12), 105);
    assert_eq!(rig.price(0), Decimal::from(12));
}

#[test]
fn halted_market_does_not_drag_its_exchange_down() {
    let mut rig = Rig::synced();
    rig.send(FeedEvent::Halted(1, true));
    rig.eval();
    assert_eq!(rig.quote(1), (Status::Unavailable, Some(Reason::MarketHalted)));
    assert_eq!(rig.core.exchanges[0].status, Status::Current);
}

#[derive(Debug, Clone)]
enum Step {
    Open(u8),
    Close(u8),
    Evidence(u8),
    Trade(Option<u64>, i64),
    Sync(u8),
    Gap(u8),
    Halt(bool),
    Wait(u64),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        (0..2u8).prop_map(Step::Open),
        (0..2u8).prop_map(Step::Close),
        (0..2u8).prop_map(Step::Evidence),
        (proptest::option::weighted(0.8, 1..50u64), 0..50i64).prop_map(|(v, t)| Step::Trade(v, t)),
        (0..2u8).prop_map(Step::Sync),
        (0..2u8).prop_map(Step::Gap),
        any::<bool>().prop_map(Step::Halt),
        (0..12_000u64).prop_map(Step::Wait),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    /// NFR-02 checked against an independent model of two connections, with
    /// random interleavings of every event the adapters can send.
    #[test]
    fn current_if_and_only_if_synced_and_live(steps in proptest::collection::vec(step(), 1..80)) {
        #[derive(Default, Clone, Copy)]
        struct Model { open: bool, synced: bool, evidence: Option<Instant> }
        let mut rig = Rig::new();
        let mut model = [Model::default(); 2];
        let (mut halted, mut has_price, mut last_version) = (false, false, None);

        for step in steps {
            match step {
                Step::Open(i) => { rig.send(FeedEvent::Opened([A, B][i as usize])); model[i as usize] = Model { open: true, ..Default::default() }; }
                Step::Close(i) => { rig.send(FeedEvent::Closed([A, B][i as usize])); model[i as usize] = Model::default(); }
                Step::Evidence(i) => { rig.send(FeedEvent::Evidence([A, B][i as usize], rig.now)); if model[i as usize].open { model[i as usize].evidence = Some(rig.now); } }
                Step::Trade(v, t) => { rig.trade(0, v, t); has_price = true; }
                Step::Sync(i) => { rig.send(FeedEvent::Synced([A, B][i as usize], 0)); model[i as usize].synced = model[i as usize].open; }
                Step::Gap(i) => { rig.send(FeedEvent::Gap([A, B][i as usize], 0)); model[i as usize].synced = false; }
                Step::Halt(h) => { rig.send(FeedEvent::Halted(0, h)); halted = h; }
                Step::Wait(ms) => { rig.now += Duration::from_millis(ms); rig.wall += Duration::from_millis(ms); }
            }
            let before = rig.quote(0).0;
            rig.eval();
            let after = rig.quote(0).0;
            let trusted = !halted && has_price && model.iter().any(|m| {
                m.synced && m.evidence.is_some_and(|at| rig.now - at <= Duration::from_secs(5))
            });
            prop_assert_eq!(after == Status::Current, trusted);
            prop_assert!(!(before == Status::Unavailable && after == Status::Stale));

            let version = rig.core.quotes[0].trade.as_ref().and_then(|t| t.version);
            prop_assert!(version >= last_version, "version went backwards");
            last_version = version;
        }
    }

    /// Duplicate delivery from the redundant connection changes nothing.
    #[test]
    fn duplicate_trades_are_idempotent(versions in proptest::collection::vec(1..100u64, 1..60)) {
        let (mut once, mut twice) = (Rig::new(), Rig::new());
        for v in &versions {
            once.trade(0, Some(*v), *v as i64);
            twice.trade(0, Some(*v), *v as i64);
            twice.trade(0, Some(*v), *v as i64);
        }
        prop_assert_eq!(once.price(0), twice.price(0));
        prop_assert_eq!(once.price(0), Decimal::from(*versions.iter().max().unwrap()));
    }
}
