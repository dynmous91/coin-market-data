//! Indodax market data stream.
//!
//! Continuity is checked by the offset of each message, not by trades: one message can
//! hold several trades under one offset.

use std::collections::HashMap;

use chrono::DateTime;
use rust_decimal::Decimal;
use serde::{Deserialize, de::IgnoredAny};
use serde_json::{Number, Value, json};
use tokio_tungstenite::tungstenite::Message;

use super::{DecodeError, FeedEvent, Protocol, exact};
use crate::market::{QuoteIdx, Trade, TradeOrder};

const AUTHENTICATE: u64 = 1;
const SUBSCRIBE: u8 = 1;
const UNSUBSCRIBE: u8 = 2;
const PING: u8 = 7;

#[derive(Deserialize)]
struct Frame {
    id: Option<u64>,
    result: Option<Body>,
    error: Option<Value>,
}

#[derive(Default, Deserialize)]
struct Body {
    // Push messages. `type` is absent for data and set when the server ends something.
    #[serde(rename = "type")]
    kind: Option<u8>,
    channel: Option<String>,
    data: Option<Publication>,
    // Subscription replies.
    epoch: Option<String>,
    offset: Option<u64>,
    #[serde(default)]
    publications: Vec<Publication>,
    #[serde(default)]
    recovered: bool,
}

#[derive(Deserialize)]
struct Publication {
    #[serde(default)]
    data: Vec<RawTrade>,
    #[serde(default)]
    offset: u64,
}

/// pair, epoch second, sequence, side, price, quote volume, base volume
#[derive(Deserialize)]
struct RawTrade(
    IgnoredAny,
    i64,
    u64,
    IgnoredAny,
    Number,
    IgnoredAny,
    Decimal,
);

struct Position {
    epoch: String,
    offset: u64,
}

pub struct Indodax {
    symbols: Vec<(QuoteIdx, String)>,
    token: String,
    next_id: u64,
    pending: HashMap<u64, QuoteIdx>,
    /// Last message seen per quotation. Kept across connections so missed ones can be replayed.
    positions: HashMap<QuoteIdx, Position>,
}

impl Indodax {
    pub fn new(symbols: Vec<(QuoteIdx, String)>, token: String) -> Self {
        Self {
            symbols,
            token,
            next_id: AUTHENTICATE + 1,
            pending: HashMap::new(),
            positions: HashMap::new(),
        }
    }

    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn subscribe(&mut self, quote: QuoteIdx) -> Option<String> {
        let mut params = json!({ "channel": self.channel(quote)? });
        if let Some(last) = self.positions.get(&quote) {
            params["recover"] = true.into();
            params["epoch"] = last.epoch.clone().into();
            params["offset"] = last.offset.into();
        }
        let id = self.next_id();
        self.pending.insert(id, quote);
        Some(json!({ "method": SUBSCRIBE, "params": params, "id": id }).to_string())
    }

    fn channel(&self, quote: QuoteIdx) -> Option<String> {
        let (_, symbol) = self.symbols.iter().find(|(q, _)| *q == quote)?;
        Some(format!("market:trade-activity-{symbol}"))
    }

    fn decode_line(&mut self, line: &str, out: &mut Vec<FeedEvent>) -> Result<(), DecodeError> {
        let frame: Frame = serde_json::from_str(line)?;
        if let Some(error) = frame.error {
            out.push(FeedEvent::Refused(error.to_string()));
            return Ok(());
        }
        let body = frame.result.unwrap_or_default();
        match frame.id {
            Some(AUTHENTICATE) => {
                let quotes: Vec<_> = self.symbols.iter().map(|(q, _)| *q).collect();
                out.extend(
                    quotes
                        .into_iter()
                        .filter_map(|q| self.subscribe(q))
                        .map(FeedEvent::Send),
                );
            }
            Some(id) => {
                let Some(quote) = self.pending.remove(&id) else {
                    return Ok(()); // a ping or unsubscribe reply
                };
                // Replayed messages arrive even when the request was too old to be filled, so
                // only `recovered` proves that nothing was missed.
                for publication in &body.publications {
                    trades(quote, publication, out)?;
                }
                if let (Some(epoch), Some(offset)) = (body.epoch, body.offset) {
                    self.positions.insert(quote, Position { epoch, offset });
                }
                out.push(FeedEvent::Subscribed {
                    quote,
                    recovered: body.recovered,
                });
            }
            None => self.decode_push(body, out)?,
        }
        Ok(())
    }

    fn decode_push(&mut self, body: Body, out: &mut Vec<FeedEvent>) -> Result<(), DecodeError> {
        if let Some(kind) = body.kind.filter(|k| *k != 0) {
            out.push(FeedEvent::Refused(format!(
                "server sent control type {kind}"
            )));
            return Ok(());
        }
        let (Some(channel), Some(publication)) = (body.channel, body.data) else {
            return Err(DecodeError("push without channel or data".into()));
        };
        let quote = self
            .symbols
            .iter()
            .map(|(q, _)| *q)
            .find(|q| self.channel(*q).as_deref() == Some(&channel))
            .ok_or_else(|| DecodeError(format!("unexpected channel {channel}")))?;
        if let Some(position) = self.positions.get_mut(&quote) {
            if publication.offset <= position.offset {
                return Ok(()); // already replayed
            }
            if publication.offset > position.offset + 1 {
                out.push(FeedEvent::Missed(quote));
            }
            position.offset = publication.offset;
        }
        trades(quote, &publication, out)
    }
}

fn trades(
    quote: QuoteIdx,
    publication: &Publication,
    out: &mut Vec<FeedEvent>,
) -> Result<(), DecodeError> {
    for RawTrade(_, second, sequence, _, price, _, quantity) in &publication.data {
        let trade = Trade {
            order: TradeOrder::Sequence(*sequence),
            price: exact(price).ok_or_else(|| DecodeError("price is not a decimal".into()))?,
            quantity: *quantity,
            time: DateTime::from_timestamp(*second, 0)
                .ok_or_else(|| DecodeError("time out of range".into()))?,
        };
        out.push(FeedEvent::Trade { quote, trade });
    }
    Ok(())
}

impl Protocol for Indodax {
    fn open(&mut self) -> Vec<String> {
        self.pending.clear();
        self.next_id = AUTHENTICATE + 1;
        vec![json!({ "params": { "token": self.token }, "id": AUTHENTICATE }).to_string()]
    }

    /// One frame can hold several messages separated by newlines.
    fn decode(&mut self, text: &str) -> Result<Vec<FeedEvent>, DecodeError> {
        let mut out = Vec::new();
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            self.decode_line(line, &mut out)?;
        }
        Ok(out)
    }

    fn resubscribe(&mut self, quote: QuoteIdx) -> Vec<String> {
        let Some(channel) = self.channel(quote) else {
            return Vec::new();
        };
        let id = self.next_id();
        let leave = json!({ "method": UNSUBSCRIBE, "params": { "channel": channel }, "id": id });
        let mut requests = vec![leave.to_string()];
        requests.extend(self.subscribe(quote));
        requests
    }

    fn ping(&mut self) -> Message {
        let id = self.next_id();
        Message::text(json!({ "method": PING, "id": id }).to_string())
    }

    fn duplicate(&self) -> Option<Self> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BTCIDR: QuoteIdx = QuoteIdx(0);

    fn subscribed() -> Indodax {
        let mut p = Indodax::new(vec![(BTCIDR, "btcidr".into())], "token".into());
        p.open();
        let events = p.decode(r#"{"id":1,"result":{"client":"x"}}"#).unwrap();
        assert!(matches!(events[0], FeedEvent::Send(_)));
        let reply =
            r#"{"id":3,"result":{"recoverable":true,"epoch":"1633996541","offset":15070113}}"#;
        assert_eq!(
            p.decode(reply).unwrap(),
            [FeedEvent::Subscribed {
                quote: BTCIDR,
                recovered: false
            }]
        );
        p
    }

    /// Recorded from the live stream on 2026-12-19: three trades under one offset.
    const THREE_TRADES: &str = r#"{"result":{"channel":"market:trade-activity-btcidr","data":{"data":[["btcidr",1797648488,45797840,"buy",865651000,"90027.00000000","0.000104"],["btcidr",1797648488,45797841,"buy",865651000,"25103.00000000","0.000029"],["btcidr",1797648488,45797842,"buy",865651000,"173130.00000000","0.0002"]],"offset":15070114}}}
"#;

    #[test]
    fn several_trades_under_one_offset_are_not_a_gap() {
        let mut p = subscribed();
        let events = p.decode(THREE_TRADES).unwrap();
        assert_eq!(events.len(), 3);
        let next = THREE_TRADES.replace("15070114", "15070115");
        assert_eq!(p.decode(&next).unwrap().len(), 3);
    }

    #[test]
    fn a_skipped_offset_is_a_gap_and_a_repeated_one_is_ignored() {
        let mut p = subscribed();
        let skipped = THREE_TRADES.replace("15070114", "15070116");
        assert_eq!(p.decode(&skipped).unwrap()[0], FeedEvent::Missed(BTCIDR));
        assert!(p.decode(THREE_TRADES).unwrap().is_empty());
    }

    #[test]
    fn reads_fractional_json_numbers_exactly() {
        let mut p = subscribed();
        let text = THREE_TRADES.replace(",865651000,", ",47153.556205,");
        let FeedEvent::Trade { trade, .. } = &p.decode(&text).unwrap()[0] else {
            panic!();
        };
        assert_eq!(trade.price.to_string(), "47153.556205");
    }

    #[test]
    fn replay_counts_as_recovered_only_when_the_exchange_says_so() {
        let mut p = subscribed();
        p.open();
        let sent = p.decode(r#"{"id":1,"result":{"client":"y"}}"#).unwrap();
        let FeedEvent::Send(request) = &sent[0] else {
            panic!();
        };
        assert!(request.contains(r#""recover":true"#) && request.contains("1633996541"));
        let reply = r#"{"id":3,"result":{"epoch":"1633996541","offset":15070300,"publications":[{"data":[["btcidr",1797648500,45798000,"buy",1,"1","1"]],"offset":15070300}]RECOVERED}}"#;
        let unfilled = p.decode(&reply.replace("RECOVERED", "")).unwrap();
        assert_eq!(unfilled.len(), 2);
        assert!(matches!(
            unfilled[1],
            FeedEvent::Subscribed {
                recovered: false,
                ..
            }
        ));
        p.open();
        p.decode(r#"{"id":1,"result":{"client":"y"}}"#).unwrap();
        let filled = p
            .decode(&reply.replace("RECOVERED", r#","recovered":true"#))
            .unwrap();
        assert!(matches!(
            filled[1],
            FeedEvent::Subscribed {
                recovered: true,
                ..
            }
        ));
    }
}
