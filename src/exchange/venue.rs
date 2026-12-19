//! Contract between a connection session and an exchange's wire protocol.
//!
//! Protocol machines perform no I/O: they turn messages and time into
//! [`Action`]s. That keeps continuity rules testable with recorded messages.

use std::{str::FromStr, time::Duration};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::value::RawValue;
use tokio::time::Instant;

use crate::market::{MarketIdx, Trade};

/// How long the feed may contradict itself (ticker ahead of trades) before it
/// counts as a gap. Absorbs reordering between streams of one connection.
pub const GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// A valid data message arrived.
    Evidence,
    Trade(MarketIdx, Trade),
    Synced(MarketIdx),
    Gap(MarketIdx),
    /// Get the latest trade over REST after a delay, then call `on_rest`.
    Fetch(MarketIdx, Duration),
    Send(String),
    /// The exchange announced it will close this connection.
    Rollover,
}

#[derive(Debug, thiserror::Error)]
pub enum VenueError {
    /// The message is rejected; nothing advances and the session continues.
    #[error("rejected message: {0}")]
    Rejected(String),
    /// The session cannot continue.
    #[error("session failed: {0}")]
    Fatal(String),
}

impl From<serde_json::Error> for VenueError {
    fn from(e: serde_json::Error) -> Self {
        VenueError::Rejected(e.to_string())
    }
}

/// Receive time of a message on both clocks.
#[derive(Debug, Clone, Copy)]
pub struct Received {
    pub wall: DateTime<Utc>,
    pub at: Instant,
}

impl Received {
    pub fn now() -> Self {
        Self { wall: Utc::now(), at: Instant::now() }
    }
}

pub trait Venue: Send {
    fn url(&self) -> String;
    fn on_open(&mut self, out: &mut Vec<Action>);
    fn on_message(&mut self, text: &str, rx: Received, out: &mut Vec<Action>) -> Result<(), VenueError>;
    fn on_timer(&mut self, now: Instant, out: &mut Vec<Action>) -> Result<(), VenueError>;
    /// The latest trade according to REST.
    fn on_rest(&mut self, market: MarketIdx, trade: Trade, out: &mut Vec<Action>);
    /// Reconciliation found this market behind REST.
    fn on_mismatch(&mut self, market: MarketIdx, out: &mut Vec<Action>);
}

pub fn positive_price(text: &str) -> Result<Decimal, VenueError> {
    let parsed = Decimal::from_str(text).or_else(|_| Decimal::from_scientific(text));
    match parsed {
        Ok(price) if price > Decimal::ZERO => Ok(price.normalize()),
        _ => Err(VenueError::Rejected(format!("invalid price {text:?}"))),
    }
}

/// Reads a JSON number or string without passing through floating point.
pub fn raw_price(raw: &RawValue) -> Result<Decimal, VenueError> {
    positive_price(raw.get().trim_matches('"'))
}

pub fn millis(ms: i64) -> Result<DateTime<Utc>, VenueError> {
    DateTime::from_timestamp_millis(ms).ok_or_else(|| VenueError::Rejected(format!("invalid time {ms}")))
}
