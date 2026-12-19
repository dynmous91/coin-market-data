//! Exchange adapters. Each exchange runs in its own task so one can fail alone.

mod binance;
mod indodax;
mod rest;
mod runner;

use std::sync::Arc;

use rust_decimal::Decimal;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

pub use rest::{CANDLES_PER_REQUEST, Candle, CandleStep, ExchangeApi, RestError};

use crate::{
    config::{Config, ProtocolKind},
    history::RecorderHandle,
    market::{Market, QuoteIdx, Trade},
};
use binance::Binance;
use indodax::Indodax;
use runner::FeedRunner;

/// What an exchange message means to the runner.
#[derive(Debug, PartialEq)]
enum FeedEvent {
    /// The protocol needs this sent before it can continue.
    Send(String),
    /// The exchange acknowledged a subscription. `recovered` means it also proved that
    /// every message missed since the previous connection was replayed.
    Subscribed {
        quote: QuoteIdx,
        recovered: bool,
    },
    Trade {
        quote: QuoteIdx,
        trade: Trade,
    },
    /// Messages for this quotation were skipped just before this point.
    Missed(QuoteIdx),
    /// The exchange announced that it will close this connection.
    ShuttingDown,
    /// The exchange rejected a request; the connection cannot be used.
    Refused(String),
}

/// Encodes requests and decodes messages for one connection at a time.
trait Protocol: Send + Sized + 'static {
    /// Requests to send as soon as a connection opens. Forgets unfinished requests.
    fn open(&mut self) -> Vec<String>;
    fn decode(&mut self, text: &str) -> Result<Vec<FeedEvent>, DecodeError>;
    fn resubscribe(&mut self, quote: QuoteIdx) -> Vec<String>;
    fn ping(&mut self) -> Message;
    /// A second instance for overlapping connections, if the protocol supports it.
    fn duplicate(&self) -> Option<Self>;
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(String);

impl From<serde_json::Error> for DecodeError {
    fn from(e: serde_json::Error) -> Self {
        Self(e.to_string())
    }
}

/// Reads an exact decimal from a JSON number, including scientific notation.
fn exact(number: &serde_json::Number) -> Option<Decimal> {
    let text = number.to_string();
    text.parse()
        .ok()
        .or_else(|| Decimal::from_scientific(&text).ok())
}

/// Starts one task per configured exchange.
pub fn spawn_all(
    tasks: &mut JoinSet<()>,
    config: &Config,
    apis: &[Arc<ExchangeApi>],
    market: &Arc<Market>,
    recorder: &RecorderHandle,
    cancel: &CancellationToken,
) {
    for (exchange, api) in config.exchanges.iter().zip(apis) {
        let quotes = market.catalog().of_exchange(&exchange.id);
        let symbols: Vec<(QuoteIdx, String)> = quotes
            .iter()
            .map(|q| (*q, market.catalog().get(*q).symbol.clone()))
            .collect();
        macro_rules! run {
            ($protocol:expr) => {
                tasks.spawn(
                    FeedRunner::new(
                        exchange,
                        config.feeds.clone(),
                        $protocol,
                        symbols.clone(),
                        api.clone(),
                        market.clone(),
                        recorder.clone(),
                        cancel.clone(),
                    )
                    .run(),
                )
            };
        }
        match exchange.protocol {
            ProtocolKind::Binance => run!(Binance::new(symbols.clone())),
            ProtocolKind::Indodax => run!(Indodax::new(
                symbols.clone(),
                exchange.token.clone().unwrap_or_default(),
            )),
        };
    }
}
