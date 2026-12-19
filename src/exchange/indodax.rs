//! Indodax market data: a Centrifugo-style JSON protocol over WebSocket.
//!
//! Behaviour confirmed against the live feed on 2026-12-18:
//! - a frame may hold several newline-separated messages;
//! - `recover` with offset N returns publications *after* N (exclusive);
//! - channel history lasts minutes, so a quiet market can have none and needs
//!   a REST baseline;
//! - REST `tid` and the WebSocket sequence number are unrelated id spaces, so
//!   REST trades carry no version.

use std::{collections::HashMap, time::Duration};

use chrono::DateTime;
use serde::{Deserialize, de::IgnoredAny};
use serde_json::{json, value::RawValue};
use tokio::time::Instant;

use super::venue::{Action, Received, Venue, VenueError, raw_price};
use crate::market::{MarketIdx, Trade};

const PING_EVERY: Duration = Duration::from_secs(3);
const PONG_WITHIN: Duration = Duration::from_secs(10);
const SUMMARY: &str = "market:summary-24h";
const TRADES: &str = "market:trade-activity-";
const SUBSCRIBE: u8 = 1;
const UNSUBSCRIBE: u8 = 2;
const PING: u8 = 7;

pub struct Indodax {
    ws_url: String,
    token: String,
    next_id: u64,
    pending: HashMap<u64, Command>,
    ping: Option<(u64, Instant)>,
    last_ping: Option<Instant>,
    markets: Vec<State>,
}

struct State {
    market: MarketIdx,
    symbol: String,
    /// Offset of the last publication received in this channel.
    offset: Option<u64>,
    subscribed: bool,
    synced: bool,
}

#[derive(Debug, Clone, Copy)]
enum Command {
    Connect,
    Summary,
    Unsubscribe,
    Subscribe(usize),
}

#[derive(Deserialize)]
struct Message<'a> {
    id: Option<u64>,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    error: Option<ErrorReply>,
}

#[derive(Deserialize)]
struct ErrorReply {
    code: i64,
    message: String,
}

#[derive(Deserialize)]
struct Push<'a> {
    channel: &'a str,
    #[serde(borrow)]
    data: Publication<'a>,
}

#[derive(Deserialize)]
struct Publication<'a> {
    #[serde(borrow)]
    data: &'a RawValue,
    offset: u64,
}

#[derive(Deserialize)]
struct Subscribed<'a> {
    #[serde(default)]
    offset: u64,
    #[serde(borrow, default)]
    publications: Vec<Publication<'a>>,
}

/// pair, epoch seconds, sequence number, side, price, quote volume, base volume
type Row<'a> = (&'a str, i64, u64, IgnoredAny, &'a RawValue, IgnoredAny, IgnoredAny);

impl Indodax {
    pub fn new(ws_url: String, token: String, markets: &[(MarketIdx, String)]) -> Self {
        let markets = markets
            .iter()
            .map(|(market, symbol)| State {
                market: *market,
                symbol: symbol.clone(),
                offset: None,
                subscribed: false,
                synced: false,
            })
            .collect();
        Self { ws_url, token, next_id: 1, pending: HashMap::new(), ping: None, last_ping: None, markets }
    }

    fn command(&mut self, command: Command, mut body: serde_json::Value, out: &mut Vec<Action>) {
        let id = self.next_id;
        self.next_id += 1;
        body["id"] = json!(id);
        self.pending.insert(id, command);
        out.push(Action::Send(body.to_string()));
    }

    fn subscribe(&mut self, index: usize, out: &mut Vec<Action>) {
        let m = &self.markets[index];
        // Without a known position, ask for everything the channel still has:
        // the newest publication is the sequenced baseline.
        let offset = m.offset.unwrap_or(1);
        let channel = format!("{TRADES}{}", m.symbol);
        let body = json!({"method": SUBSCRIBE, "params": {"channel": channel, "recover": true, "offset": offset}});
        self.command(Command::Subscribe(index), body, out);
    }

    fn on_line(&mut self, line: &str, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError> {
        let message: Message = serde_json::from_str(line)?;
        match (message.id, message.result) {
            (Some(id), _) => self.on_reply(id, &message, rx, out),
            (None, Some(raw)) => self.on_push(serde_json::from_str(raw.get())?, rx, out),
            (None, None) => Err(VenueError::Rejected(line.chars().take(200).collect())),
        }
    }

    fn on_reply(&mut self, id: u64, msg: &Message, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError> {
        if self.ping.is_some_and(|(ping, _)| ping == id) {
            self.ping = None;
            return Ok(());
        }
        let command =
            self.pending.remove(&id).ok_or_else(|| VenueError::Rejected(format!("reply to unknown command {id}")))?;
        if let Some(e) = &msg.error {
            return Err(VenueError::Fatal(format!("{command:?} refused: {} {}", e.code, e.message)));
        }
        match command {
            Command::Connect => {
                for index in 0..self.markets.len() {
                    self.subscribe(index, out);
                }
                self.command(Command::Summary, json!({"method": SUBSCRIBE, "params": {"channel": SUMMARY}}), out);
            }
            Command::Summary | Command::Unsubscribe => {}
            Command::Subscribe(index) => {
                let raw = msg.result.ok_or_else(|| VenueError::Fatal("subscribe reply without result".into()))?;
                // Without a readable reply the channel position is unknown, so
                // start over with a new connection instead of staying stuck.
                let fatal = |e: VenueError| VenueError::Fatal(format!("unusable subscribe reply: {e}"));
                let reply: Subscribed = serde_json::from_str(raw.get()).map_err(|e| fatal(e.into()))?;
                let m = &mut self.markets[index];
                let newest = reply.publications.last().map(|p| p.offset);
                for publication in &reply.publications {
                    m.apply(publication, rx, out).map_err(fatal)?;
                }
                let known = newest.or(m.offset) == Some(reply.offset);
                m.subscribed = true;
                m.offset = Some(reply.offset.max(newest.unwrap_or(0)));
                if known {
                    m.sync(out);
                } else {
                    out.push(Action::Fetch(m.market, Duration::ZERO));
                }
            }
        }
        Ok(())
    }

    fn on_push(&mut self, push: Push, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError> {
        if push.channel == SUMMARY {
            out.push(Action::Evidence);
            return Ok(());
        }
        let index = push
            .channel
            .strip_prefix(TRADES)
            .and_then(|symbol| self.markets.iter().position(|m| m.symbol == symbol))
            .ok_or_else(|| VenueError::Rejected(format!("unknown channel {}", push.channel)))?;
        let m = &mut self.markets[index];
        let offset = push.data.offset;
        if !m.subscribed {
            // Between unsubscribe and resubscribe; the recovery reply covers it.
            return Ok(());
        }
        if m.offset.is_some_and(|last| offset <= last) {
            out.push(Action::Evidence);
            return Ok(());
        }
        m.apply(&push.data, rx, out)?;
        out.push(Action::Evidence);
        if m.offset == Some(offset - 1) {
            m.offset = Some(offset);
            // The next publication in order is the latest trade by definition,
            // which also completes a baseline REST could not provide.
            m.sync(out);
            return Ok(());
        }
        if std::mem::take(&mut m.synced) {
            out.push(Action::Gap(m.market));
        }
        m.subscribed = false;
        let channel = format!("{TRADES}{}", m.symbol);
        let unsubscribe = json!({"method": UNSUBSCRIBE, "params": {"channel": channel}});
        self.command(Command::Unsubscribe, unsubscribe, out);
        self.subscribe(index, out);
        Ok(())
    }
}

impl State {
    /// Emits the newest trade of a publication.
    fn apply(&self, publication: &Publication, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError> {
        let rows: Vec<Row> = serde_json::from_str(publication.data.get())?;
        let Some((pair, secs, sequence, _, price, ..)) = rows.into_iter().max_by_key(|r| r.2) else {
            return Ok(());
        };
        if pair != self.symbol {
            return Err(VenueError::Rejected(format!("{pair} trade in the {} channel", self.symbol)));
        }
        let trade = Trade {
            price: raw_price(price)?,
            version: Some(sequence),
            source_time: DateTime::from_timestamp(secs, 0)
                .ok_or_else(|| VenueError::Rejected(format!("invalid time {secs}")))?,
            received_at: rx.wall,
            received: rx.at,
        };
        out.push(Action::Trade(self.market, trade));
        Ok(())
    }

    fn sync(&mut self, out: &mut Vec<Action>) {
        if !std::mem::replace(&mut self.synced, true) {
            out.push(Action::Synced(self.market));
        }
    }
}

impl Venue for Indodax {
    fn url(&self) -> String {
        self.ws_url.clone()
    }

    fn on_open(&mut self, out: &mut Vec<Action>) {
        let body = json!({"params": {"token": self.token}});
        self.command(Command::Connect, body, out);
    }

    fn on_message(&mut self, text: &str, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError> {
        let mut rejected = Ok(());
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            match self.on_line(line, rx, out) {
                Err(e @ VenueError::Rejected(_)) => rejected = Err(e),
                other => other?,
            }
        }
        rejected
    }

    fn on_timer(&mut self, now: Instant, out: &mut Vec<Action>) -> Result<(), VenueError> {
        match self.ping {
            Some((_, sent)) if now.saturating_duration_since(sent) > PONG_WITHIN => {
                return Err(VenueError::Fatal("ping timeout".into()));
            }
            Some(_) => return Ok(()),
            None => {}
        }
        if self.last_ping.is_none_or(|at| now.saturating_duration_since(at) >= PING_EVERY) {
            let id = self.next_id;
            self.next_id += 1;
            self.ping = Some((id, now));
            self.last_ping = Some(now);
            out.push(Action::Send(json!({"method": PING, "id": id}).to_string()));
        }
        Ok(())
    }

    fn on_rest(&mut self, market: MarketIdx, trade: Trade, out: &mut Vec<Action>) {
        if let Some(m) = self.markets.iter_mut().find(|m| m.market == market) {
            out.push(Action::Trade(market, trade));
            m.sync(out);
        }
    }

    fn on_mismatch(&mut self, market: MarketIdx, out: &mut Vec<Action>) {
        if let Some(m) = self.markets.iter_mut().find(|m| m.market == market) {
            if std::mem::take(&mut m.synced) {
                out.push(Action::Gap(market));
            }
            out.push(Action::Fetch(market, Duration::ZERO));
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use rust_decimal::{Decimal, dec};

    use super::*;

    fn feed(v: &mut Indodax, text: &str) -> Vec<Action> {
        let mut out = vec![];
        v.on_message(text, Received::now(), &mut out).unwrap();
        out
    }

    fn sent(out: &[Action]) -> Vec<serde_json::Value> {
        out.iter()
            .filter_map(|a| match a {
                Action::Send(s) => Some(serde_json::from_str(s).unwrap()),
                _ => None,
            })
            .collect()
    }

    fn row(seq: u64, price: &str) -> String {
        format!(r#"["btcidr",1797557257,{seq},"buy",{price},"199598.00000000","0.00023835"]"#)
    }

    fn push(offset: u64, rows: &[String]) -> String {
        format!(
            r#"{{"result":{{"channel":"market:trade-activity-btcidr","data":{{"data":[{}],"offset":{offset}}}}}}}"#,
            rows.join(",")
        )
    }

    fn prices(out: &[Action]) -> Vec<(Decimal, Option<u64>)> {
        out.iter().filter_map(|a| if let Action::Trade(_, t) = a { Some((t.price, t.version)) } else { None }).collect()
    }

    fn connected() -> Indodax {
        let mut v = Indodax::new("wss://x".into(), "tok".into(), &[(0, "btcidr".into())]);
        let mut out = vec![];
        v.on_open(&mut out);
        assert_eq!(sent(&out)[0], json!({"params": {"token": "tok"}, "id": 1}));
        let out = feed(&mut v, r#"{"id":1,"result":{"client":"c","version":"2.8.7"}}"#);
        assert_eq!(sent(&out)[0]["params"]["recover"], json!(true));
        v
    }

    fn synced() -> Indodax {
        let mut v = connected();
        let reply = format!(
            r#"{{"id":2,"result":{{"recoverable":true,"offset":50,"publications":[{{"data":[{}],"offset":50}}]}}}}"#,
            row(900, "837419000")
        );
        let out = feed(&mut v, &reply);
        assert_eq!(prices(&out), vec![(dec!(837419000), Some(900))]);
        assert_eq!(out.last(), Some(&Action::Synced(0)));
        v
    }

    #[test]
    fn channel_without_history_needs_a_rest_baseline() {
        let mut v = connected();
        let out = feed(&mut v, r#"{"id":2,"result":{"recoverable":true,"epoch":"1","offset":242573}}"#);
        assert_eq!(out, vec![Action::Fetch(0, Duration::ZERO)]);
        let trade = Trade {
            price: dec!(5),
            version: None,
            source_time: Utc::now(),
            received_at: Utc::now(),
            received: Instant::now(),
        };
        let mut out = vec![];
        v.on_rest(0, trade, &mut out);
        assert_eq!(out.last(), Some(&Action::Synced(0)));
    }

    #[test]
    fn takes_the_newest_row_and_keeps_decimal_prices_exact() {
        let mut v = synced();
        let out = feed(&mut v, &push(51, &[row(901, "45557.830833"), row(902, "45557.830834")]));
        assert_eq!(prices(&out), vec![(dec!(45557.830834), Some(902))]);
    }

    #[test]
    fn offset_jump_is_a_gap_repaired_from_channel_history() {
        let mut v = synced();
        let out = feed(&mut v, &push(53, &[row(905, "10")]));
        assert!(out.contains(&Action::Gap(0)));
        let commands = sent(&out);
        assert_eq!(commands[0]["method"], json!(UNSUBSCRIBE));
        assert_eq!(commands[1]["params"]["offset"], json!(50));
        assert!(feed(&mut v, &push(54, &[row(906, "11")])).is_empty(), "ignored until resubscribed");
        let id = commands[1]["id"].as_u64().unwrap();
        let reply = format!(
            r#"{{"id":{id},"result":{{"recovered":true,"offset":54,"publications":[{{"data":[{}],"offset":51}},{{"data":[{}],"offset":54}}]}}}}"#,
            row(901, "9"),
            row(906, "11")
        );
        let out = feed(&mut v, &reply);
        assert_eq!(prices(&out).last(), Some(&(dec!(11), Some(906))));
        assert_eq!(out.last(), Some(&Action::Synced(0)));
    }

    #[test]
    fn several_messages_in_one_frame_and_duplicates() {
        let mut v = synced();
        let frame = format!("{}\n{}\n", push(50, &[row(900, "1")]), push(51, &[row(901, "2")]));
        let out = feed(&mut v, &frame);
        assert_eq!(prices(&out), vec![(dec!(2), Some(901))]);
    }

    #[test]
    fn unanswered_ping_ends_the_session() {
        let mut v = synced();
        let (t0, mut out) = (Instant::now(), vec![]);
        v.on_timer(t0, &mut out).unwrap();
        let id = sent(&out)[0]["id"].as_u64().unwrap();
        assert!(v.on_timer(t0 + PONG_WITHIN, &mut out).is_ok());
        assert!(v.on_timer(t0 + PONG_WITHIN + Duration::from_secs(1), &mut out).is_err());
        feed(&mut v, &format!(r#"{{"id":{id}}}"#));
        assert!(v.on_timer(t0 + PONG_WITHIN + Duration::from_secs(1), &mut out).is_ok());
    }
}
