//! Binance combined streams, and Tokocrypto type 1 symbols which use the same
//! messages but only offer `miniTicker`.
//!
//! Continuity per market: trade ids must be contiguous, and the ticker must
//! not know about a trade this connection has not seen. Tickers are pushed
//! only when a market changes, so a quiet market has no heartbeat of its own;
//! liveness is therefore judged for the connection as a whole.

use std::{collections::VecDeque, time::Duration};

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::time::Instant;

use super::venue::{Action, GRACE, Received, Venue, VenueError, millis, positive_price};
use crate::market::{MarketIdx, Trade};

/// Window in which a miniTicker close may match an already replaced trade.
const RECENT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ticker {
    /// `@ticker`: carries the last trade id.
    Full,
    /// `@miniTicker`: carries only the last price.
    Mini,
}

pub struct Binance {
    ws_url: String,
    ticker: Ticker,
    markets: Vec<State>,
}

struct State {
    market: MarketIdx,
    symbol: String,
    /// Last trade id seen on this stream.
    streamed: Option<u64>,
    /// Highest trade id known from the stream or REST.
    applied: Option<u64>,
    recent: VecDeque<(Instant, Decimal)>,
    synced: bool,
    awaiting_rest: bool,
    claim: Option<Claim>,
}

/// What the ticker says the last trade is, while the trades disagree.
struct Claim {
    last: Last,
    since: Instant,
}

#[derive(Clone, Copy)]
enum Last {
    Id(u64),
    Price(Decimal),
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(tag = "e")]
enum Event {
    #[serde(rename = "trade")]
    Trade {
        #[serde(rename = "s")]
        symbol: String,
        #[serde(rename = "t")]
        id: u64,
        #[serde(rename = "p")]
        price: String,
        #[serde(rename = "T")]
        time: i64,
    },
    #[serde(rename = "24hrTicker")]
    Ticker {
        #[serde(rename = "s")]
        symbol: String,
        /// -1 when there was no trade in the last 24 hours.
        #[serde(rename = "L")]
        last_id: i64,
    },
    #[serde(rename = "24hrMiniTicker")]
    MiniTicker {
        #[serde(rename = "s")]
        symbol: String,
        #[serde(rename = "c")]
        close: String,
    },
    #[serde(rename = "serverShutdown")]
    ServerShutdown,
}

impl Binance {
    pub fn new(ws_url: String, ticker: Ticker, markets: &[(MarketIdx, String)]) -> Self {
        let markets = markets
            .iter()
            .map(|(market, symbol)| State {
                market: *market,
                symbol: symbol.clone(),
                streamed: None,
                applied: None,
                recent: VecDeque::new(),
                synced: false,
                awaiting_rest: false,
                claim: None,
            })
            .collect();
        Self { ws_url, ticker, markets }
    }

    fn by_symbol(&mut self, symbol: &str) -> Result<&mut State, VenueError> {
        self.markets
            .iter_mut()
            .find(|m| m.symbol == symbol)
            .ok_or_else(|| VenueError::Rejected(format!("unknown symbol {symbol}")))
    }

    fn by_market(&mut self, market: MarketIdx) -> Option<&mut State> {
        self.markets.iter_mut().find(|m| m.market == market)
    }
}

impl State {
    fn knows(&self, last: Last) -> bool {
        match last {
            Last::Id(id) => self.applied.is_some_and(|a| a >= id),
            Last::Price(price) => self.recent.iter().any(|(_, p)| *p == price),
        }
    }

    fn remember(&mut self, at: Instant, price: Decimal) {
        while self.recent.front().is_some_and(|(t, _)| at.saturating_duration_since(*t) > RECENT) {
            self.recent.pop_front();
        }
        // A burst at one price needs only one entry.
        match self.recent.back_mut() {
            Some((t, p)) if *p == price => *t = at,
            _ => self.recent.push_back((at, price)),
        }
    }

    fn claim(&mut self, last: Last, now: Instant) {
        self.claim = match (&self.claim, self.knows(last)) {
            (_, true) => None,
            (Some(c), false) => Some(Claim { last, since: c.since }),
            (None, false) => Some(Claim { last, since: now }),
        };
    }

    fn lose_sync(&mut self, out: &mut Vec<Action>) {
        if std::mem::take(&mut self.synced) {
            out.push(Action::Gap(self.market));
        }
        if !std::mem::replace(&mut self.awaiting_rest, true) {
            out.push(Action::Fetch(self.market, Duration::ZERO));
        }
    }
}

impl Venue for Binance {
    fn url(&self) -> String {
        let ticker = match self.ticker {
            Ticker::Full => "ticker",
            Ticker::Mini => "miniTicker",
        };
        let streams: Vec<_> = self
            .markets
            .iter()
            .map(|m| {
                let s = m.symbol.to_lowercase();
                format!("{s}@trade/{s}@{ticker}")
            })
            .collect();
        format!("{}/stream?streams={}", self.ws_url, streams.join("/"))
    }

    fn on_open(&mut self, out: &mut Vec<Action>) {
        for m in &mut self.markets {
            m.lose_sync(out);
        }
    }

    fn on_message(&mut self, text: &str, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError> {
        let envelope: Envelope = serde_json::from_str(text)?;
        let event: Event = serde_json::from_str(envelope.data.map_or(text, RawValue::get))?;
        match event {
            Event::Trade { symbol, id, price, time } => {
                let (price, source_time) = (positive_price(&price)?, millis(time)?);
                let m = self.by_symbol(&symbol)?;
                out.push(Action::Evidence);
                if m.streamed.is_some_and(|last| id <= last) {
                    return Ok(());
                }
                // Compared with the REST baseline too, so a trade lost before
                // the first streamed one is also noticed.
                let missed = m.applied.is_some_and(|last| id > last + 1);
                m.streamed = Some(id);
                m.remember(rx.at, price);
                if m.applied.is_none_or(|a| id > a) {
                    m.applied = Some(id);
                    out.push(Action::Trade(
                        m.market,
                        Trade { price, version: Some(id), source_time, received_at: rx.wall, received: rx.at },
                    ));
                }
                if m.claim.as_ref().is_some_and(|c| m.knows(c.last)) {
                    m.claim = None;
                }
                if missed {
                    m.lose_sync(out);
                }
            }
            Event::Ticker { symbol, last_id } => {
                let m = self.by_symbol(&symbol)?;
                out.push(Action::Evidence);
                if let Ok(id) = u64::try_from(last_id) {
                    m.claim(Last::Id(id), rx.at);
                }
            }
            Event::MiniTicker { symbol, close } => {
                let close = positive_price(&close)?;
                let m = self.by_symbol(&symbol)?;
                out.push(Action::Evidence);
                m.claim(Last::Price(close), rx.at);
            }
            Event::ServerShutdown => out.push(Action::Rollover),
        }
        Ok(())
    }

    fn on_timer(&mut self, now: Instant, out: &mut Vec<Action>) -> Result<(), VenueError> {
        for m in &mut self.markets {
            let expired = m.claim.as_ref().is_some_and(|c| now.saturating_duration_since(c.since) > GRACE);
            if expired && !m.awaiting_rest {
                m.lose_sync(out);
            }
        }
        Ok(())
    }

    fn on_rest(&mut self, market: MarketIdx, trade: Trade, out: &mut Vec<Action>) {
        let Some(m) = self.by_market(market) else { return };
        m.remember(trade.received, trade.price);
        if trade.version > m.applied {
            m.applied = trade.version;
            out.push(Action::Trade(market, trade));
        }
        match m.claim {
            // REST answered from before the trade the ticker told us about.
            Some(Claim { last: last @ Last::Id(_), .. }) if !m.knows(last) => {
                out.push(Action::Fetch(market, Duration::from_secs(1)));
            }
            _ => {
                m.claim = None;
                m.awaiting_rest = false;
                m.synced = true;
                out.push(Action::Synced(market));
            }
        }
    }

    fn on_mismatch(&mut self, market: MarketIdx, out: &mut Vec<Action>) {
        if let Some(m) = self.by_market(market) {
            m.lose_sync(out);
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use rust_decimal::dec;

    use super::*;

    fn venue(ticker: Ticker) -> Binance {
        Binance::new("wss://x".into(), ticker, &[(3, "BTCIDR".into()), (4, "BTCUSDT".into())])
    }

    fn trade_msg(id: u64, price: &str) -> String {
        format!(
            r#"{{"stream":"btcidr@trade","data":{{"e":"trade","E":1,"s":"BTCIDR","t":{id},"p":"{price}","q":"1","T":1797557278151,"m":true,"M":true}}}}"#
        )
    }

    fn rest(id: u64, price: Decimal, at: Instant) -> Trade {
        Trade { price, version: Some(id), source_time: Utc::now(), received_at: Utc::now(), received: at }
    }

    fn feed(v: &mut Binance, text: &str, at: Instant) -> Vec<Action> {
        let mut out = vec![];
        v.on_message(text, Received { wall: Utc::now(), at }, &mut out).unwrap();
        out
    }

    fn timer(v: &mut Binance, at: Instant) -> Vec<Action> {
        let mut out = vec![];
        v.on_timer(at, &mut out).unwrap();
        out
    }

    fn synced(ticker: Ticker, t0: Instant) -> Binance {
        let mut v = venue(ticker);
        let mut out = vec![];
        v.on_open(&mut out);
        assert_eq!(out, vec![Action::Fetch(3, Duration::ZERO), Action::Fetch(4, Duration::ZERO)]);
        v.on_rest(3, rest(100, dec!(500), t0), &mut out);
        assert!(out.contains(&Action::Synced(3)));
        v
    }

    #[test]
    fn subscribes_to_trades_and_ticker_on_one_connection() {
        assert_eq!(
            venue(Ticker::Mini).url(),
            "wss://x/stream?streams=btcidr@trade/btcidr@miniTicker/btcusdt@trade/btcusdt@miniTicker"
        );
    }

    #[test]
    fn missing_trade_id_is_a_gap_until_rest_answers() {
        let t0 = Instant::now();
        let mut v = synced(Ticker::Full, t0);
        assert!(!feed(&mut v, &trade_msg(101, "501.00"), t0).contains(&Action::Gap(3)));
        let out = feed(&mut v, &trade_msg(103, "503"), t0);
        assert!(matches!(&out[1], Action::Trade(3, t) if t.price == dec!(503)));
        assert_eq!(out[2..], [Action::Gap(3), Action::Fetch(3, Duration::ZERO)]);
        let mut out = vec![];
        v.on_rest(3, rest(103, dec!(503), t0), &mut out);
        assert_eq!(out, vec![Action::Synced(3)]);
    }

    #[test]
    fn first_streamed_trade_must_continue_the_rest_baseline() {
        let t0 = Instant::now();
        assert!(feed(&mut synced(Ticker::Full, t0), &trade_msg(102, "5"), t0).contains(&Action::Gap(3)));
        assert!(!feed(&mut synced(Ticker::Full, t0), &trade_msg(99, "5"), t0).contains(&Action::Gap(3)));
    }

    #[test]
    fn ticker_ahead_of_trades_is_a_gap_only_after_the_grace_period() {
        let t0 = Instant::now();
        let mut v = synced(Ticker::Full, t0);
        let ticker = r#"{"stream":"btcidr@ticker","data":{"e":"24hrTicker","s":"BTCIDR","c":"505","L":105}}"#;
        assert_eq!(feed(&mut v, ticker, t0), vec![Action::Evidence]);
        assert!(timer(&mut v, t0 + GRACE).is_empty());
        let late = t0 + GRACE + Duration::from_millis(1);
        assert_eq!(timer(&mut v, late), vec![Action::Gap(3), Action::Fetch(3, Duration::ZERO)]);
        let mut out = vec![];
        v.on_rest(3, rest(104, dec!(504), late), &mut out);
        assert_eq!(out.last(), Some(&Action::Fetch(3, Duration::from_secs(1))), "REST is behind the ticker");
        out.clear();
        v.on_rest(3, rest(105, dec!(505), late), &mut out);
        assert_eq!(out.last(), Some(&Action::Synced(3)));
    }

    #[test]
    fn mini_ticker_accepts_a_recently_replaced_price() {
        let t0 = Instant::now();
        let mut v = synced(Ticker::Mini, t0);
        feed(&mut v, &trade_msg(101, "501"), t0);
        feed(&mut v, &trade_msg(102, "502"), t0);
        let mini = |c: &str| format!(r#"{{"stream":"x","data":{{"e":"24hrMiniTicker","s":"BTCIDR","c":"{c}"}}}}"#);
        feed(&mut v, &mini("501.0"), t0);
        assert!(timer(&mut v, t0 + GRACE * 2).is_empty());
        feed(&mut v, &mini("777"), t0);
        assert!(timer(&mut v, t0 + GRACE * 2).contains(&Action::Gap(3)));
    }

    #[test]
    fn bad_messages_are_rejected_without_evidence() {
        let mut v = venue(Ticker::Full);
        let rx = Received::now();
        for bad in [
            "not json".to_string(),
            trade_msg(1, "0"),
            trade_msg(1, "-5"),
            trade_msg(1, "abc"),
            trade_msg(1, "5").replace("BTCIDR", "DOGE"),
            r#"{"stream":"x","data":{"e":"somethingNew"}}"#.into(),
        ] {
            let mut out = vec![];
            assert!(matches!(v.on_message(&bad, rx, &mut out), Err(VenueError::Rejected(_))), "{bad}");
            assert!(out.is_empty(), "{bad}");
        }
    }

    #[test]
    fn server_shutdown_requests_a_rollover() {
        let mut v = venue(Ticker::Full);
        assert_eq!(feed(&mut v, r#"{"e":"serverShutdown","E":1}"#, Instant::now()), vec![Action::Rollover]);
    }
}
