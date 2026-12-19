//! Binance trade streams. Tokocrypto speaks the same protocol for the pairs in scope.

use std::collections::HashMap;

use chrono::DateTime;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use super::{DecodeError, FeedEvent, Protocol};
use crate::market::{QuoteIdx, Trade, TradeOrder};

#[derive(Deserialize)]
struct Frame {
    data: Option<Payload>,
    id: Option<u64>,
    error: Option<Value>,
    #[serde(rename = "e")]
    event: Option<String>,
}

#[derive(Deserialize)]
struct Payload {
    #[serde(rename = "e")]
    event: String,
    #[serde(rename = "s")]
    symbol: Option<String>,
    #[serde(rename = "t")]
    id: Option<u64>,
    #[serde(rename = "p")]
    price: Option<Decimal>,
    #[serde(rename = "q")]
    quantity: Option<Decimal>,
    #[serde(rename = "T")]
    time: Option<i64>,
}

pub struct Binance {
    symbols: Vec<(QuoteIdx, String)>,
    next_id: u64,
    pending: HashMap<u64, Vec<QuoteIdx>>,
}

impl Binance {
    pub fn new(symbols: Vec<(QuoteIdx, String)>) -> Self {
        Self {
            symbols,
            next_id: 1,
            pending: HashMap::new(),
        }
    }

    fn request(&mut self, method: &str, streams: Vec<String>) -> (u64, String) {
        let id = self.next_id;
        self.next_id += 1;
        let body = json!({ "method": method, "params": streams, "id": id });
        (id, body.to_string())
    }
}

impl Protocol for Binance {
    fn open(&mut self) -> Vec<String> {
        self.pending.clear();
        let streams = self.symbols.iter().map(|(_, s)| stream(s)).collect();
        let (id, request) = self.request("SUBSCRIBE", streams);
        let quotes = self.symbols.iter().map(|(q, _)| *q).collect();
        self.pending.insert(id, quotes);
        vec![request]
    }

    fn decode(&mut self, text: &str) -> Result<Vec<FeedEvent>, DecodeError> {
        let frame: Frame = serde_json::from_str(text)?;
        if let Some(error) = frame.error {
            return Ok(vec![FeedEvent::Refused(error.to_string())]);
        }
        let event = frame.data.as_ref().map(|d| d.event.as_str());
        if event.or(frame.event.as_deref()) == Some("serverShutdown") {
            return Ok(vec![FeedEvent::ShuttingDown]);
        }
        if let Some(quotes) = frame.id.and_then(|id| self.pending.remove(&id)) {
            return Ok(quotes
                .into_iter()
                .map(|quote| FeedEvent::Subscribed {
                    quote,
                    recovered: false,
                })
                .collect());
        }
        let Some(data) = frame.data.filter(|d| d.event == "trade") else {
            return Ok(Vec::new());
        };
        let missing = || DecodeError("trade is missing a field".into());
        let symbol = data.symbol.ok_or_else(missing)?;
        let (quote, _) = self
            .symbols
            .iter()
            .find(|(_, s)| s.eq_ignore_ascii_case(&symbol))
            .ok_or_else(|| DecodeError(format!("unexpected symbol {symbol}")))?;
        let trade = Trade {
            order: TradeOrder::Id(data.id.ok_or_else(missing)?),
            price: data.price.ok_or_else(missing)?,
            quantity: data.quantity.ok_or_else(missing)?,
            time: data
                .time
                .and_then(DateTime::from_timestamp_millis)
                .ok_or_else(missing)?,
        };
        Ok(vec![FeedEvent::Trade {
            quote: *quote,
            trade,
        }])
    }

    fn resubscribe(&mut self, quote: QuoteIdx) -> Vec<String> {
        let streams: Vec<String> = self
            .symbols
            .iter()
            .filter(|(q, _)| *q == quote)
            .map(|(_, s)| stream(s))
            .collect();
        let (_, leave) = self.request("UNSUBSCRIBE", streams.clone());
        let (id, join) = self.request("SUBSCRIBE", streams);
        self.pending.insert(id, vec![quote]);
        vec![leave, join]
    }

    fn ping(&mut self) -> Message {
        Message::Ping(Default::default())
    }

    fn duplicate(&self) -> Option<Self> {
        Some(Self::new(self.symbols.clone()))
    }
}

fn stream(symbol: &str) -> String {
    format!("{}@trade", symbol.to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn protocol() -> Binance {
        Binance::new(vec![
            (QuoteIdx(3), "btcidr".into()),
            (QuoteIdx(4), "btcusdt".into()),
        ])
    }

    /// Recorded from the live stream on 2026-12-19.
    const TRADE: &str = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1797648451997,"s":"BTCUSDT","t":7051907510,"p":"46858.23000000","q":"0.10889000","T":1797648451997,"m":false,"M":true}}"#;

    #[test]
    fn decodes_a_recorded_trade() {
        let events = protocol().decode(TRADE).unwrap();
        let [FeedEvent::Trade { quote, trade }] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert_eq!(*quote, QuoteIdx(4));
        assert_eq!(trade.order, TradeOrder::Id(7051907510));
        assert_eq!(trade.price, "46858.23".parse().unwrap());
        assert_eq!(trade.time.timestamp_millis(), 1797648451997);
    }

    #[test]
    fn acknowledges_only_its_own_subscription() {
        let mut p = protocol();
        p.open();
        assert!(p.decode(r#"{"result":null,"id":9}"#).unwrap().is_empty());
        assert_eq!(p.decode(r#"{"result":null,"id":1}"#).unwrap().len(), 2);
        assert!(p.decode(r#"{"result":null,"id":1}"#).unwrap().is_empty());
    }

    #[test]
    fn recognises_shutdown_refusal_and_malformed_messages() {
        let mut p = protocol();
        let shutdown = p.decode(r#"{"e":"serverShutdown","E":1}"#).unwrap();
        assert_eq!(shutdown, [FeedEvent::ShuttingDown]);
        let refused = p
            .decode(r#"{"error":{"code":2,"msg":"bad"},"id":1}"#)
            .unwrap();
        assert!(matches!(refused[0], FeedEvent::Refused(_)));
        assert!(p.decode("not json").is_err());
        assert!(p.decode(&TRADE.replace("\"p\"", "\"x\"")).is_err());
        assert!(p.decode(&TRADE.replace("BTCUSDT", "ETHUSDT")).is_err());
    }
}
