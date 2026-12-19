//! Refills recording gaps from the exchanges' own history and compares each finished day.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use metrics::{counter, gauge};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

use super::{
    DAY, MINUTE, SECOND, ceil, floor,
    queue::SecondRecord,
    role::{CurrentRole, Role},
    store::{Detail, HistoryStore, MinuteRecord, OpenGap, Source},
};
use crate::{
    config::ProtocolKind,
    feeds::{CANDLES_PER_REQUEST, Candle, CandleStep, ExchangeApi, RestError},
    market::{Quotation, Trade},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const GAPS_PER_PASS: i64 = 20;
const MAX_RETRY: TimeDelta = TimeDelta::minutes(10);
/// How long to keep asking an exchange that has no data for a period.
const GIVE_UP_AFTER: TimeDelta = TimeDelta::hours(24);
/// One-minute history is read in pieces this long.
const MINUTE_CHUNK: TimeDelta = TimeDelta::hours(12);
/// Time an exchange gets to finish its latest one-minute candle.
const MINUTE_SETTLES: TimeDelta = TimeDelta::seconds(30);
const DAILY_CHECK_EVERY: Duration = Duration::from_secs(15 * 60);
/// Yesterday is compared once its late corrections have settled.
const DAILY_CHECK_DELAY: TimeDelta = TimeDelta::minutes(10);

#[derive(Debug, thiserror::Error)]
enum RepairError {
    #[error(transparent)]
    Exchange(#[from] RestError),
    #[error("the exchange has no data for this period")]
    NoData,
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

enum Outcome {
    /// Everything before this moment is stored.
    RepairedThrough(DateTime<Utc>, Detail),
    /// The part from this moment on is now a gap of its own.
    Split(DateTime<Utc>),
    /// Nothing is wrong, but the data is not ready before this moment.
    NotBefore(DateTime<Utc>),
}

pub struct Repairer {
    store: HistoryStore,
    apis: Vec<(String, Arc<ExchangeApi>)>,
    interval: Duration,
    role: CurrentRole,
}

impl Repairer {
    pub fn new(
        store: HistoryStore,
        apis: Vec<(String, Arc<ExchangeApi>)>,
        interval: Duration,
        role: CurrentRole,
    ) -> Self {
        Self {
            store,
            apis,
            interval,
            role,
        }
    }

    pub async fn run(self, cancel: CancellationToken) {
        let mut next_check = Instant::now() + self.interval;
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                () = sleep(self.interval) => {}
            }
            if self.role.get() != Role::Recording {
                continue; // the copy that records also repairs
            }
            let work = async {
                self.repair_due_gaps().await?;
                self.store.report_completeness().await?;
                if Instant::now() >= next_check {
                    self.compare_yesterday().await?;
                    next_check = Instant::now() + DAILY_CHECK_EVERY;
                }
                Ok::<_, sqlx::Error>(())
            };
            tokio::select! {
                // Every step commits or rolls back as a whole, so stopping here is safe.
                () = cancel.cancelled() => return,
                result = work => match result {
                    Ok(()) => {}
                    // The database answered, so this is a fault here and will not pass by itself.
                    Err(error @ sqlx::Error::Database(_)) => {
                        counter!("gap_repair_errors_total").increment(1);
                        tracing::error!(event = "recording.repair.failed", %error, "gap repair failed");
                    }
                    // The writer already reports an outage.
                    Err(error) => tracing::debug!(event = "recording.repair.waiting", %error, "gap repair is waiting for the database"),
                }
            }
        }
    }

    fn find(&self, quotation: i16) -> Option<(&Quotation, &Arc<ExchangeApi>)> {
        let (_, q) = self
            .store
            .catalog()
            .iter()
            .find(|(_, q)| q.id == quotation)?;
        let (_, api) = self.apis.iter().find(|(name, _)| **name == *q.exchange)?;
        Some((q, api))
    }

    pub async fn repair_due_gaps(&self) -> sqlx::Result<()> {
        for gap in self.store.due_gaps(GAPS_PER_PASS).await? {
            let Some((q, api)) = self.find(gap.quotation_id) else {
                continue; // a quotation that is no longer configured
            };
            let now = Utc::now();
            match self.repair(&gap, q, api).await {
                Ok(Outcome::NotBefore(at)) => {
                    self.store.postpone_gap(&gap, at, None, false).await?;
                }
                Ok(done) => {
                    counter!("gap_repairs_total", "exchange" => q.exchange.to_string(), "result" => "ok")
                        .increment(1);
                    report_progress(&gap, q, &done);
                }
                Err(RepairError::Database(error)) => return Err(error),
                Err(error) => {
                    counter!("gap_repairs_total", "exchange" => q.exchange.to_string(), "result" => "failed")
                        .increment(1);
                    let permanent =
                        matches!(error, RepairError::NoData) && now - gap.ended_at > GIVE_UP_AFTER;
                    let wait = TimeDelta::seconds(10 << gap.attempts.clamp(0, 10)).min(MAX_RETRY);
                    self.store
                        .postpone_gap(&gap, now + wait, Some(&error.to_string()), permanent)
                        .await?;
                    if permanent {
                        tracing::error!(event = "recording.gap.abandoned", gap = gap.id, exchange = %q.exchange, pair = %q.pair, from = %gap.started_at, to = %gap.ended_at, %error, "a gap can never be repaired");
                    } else {
                        tracing::warn!(event = "recording.gap.repair_failed", gap = gap.id, exchange = %q.exchange, pair = %q.pair, attempt = gap.attempts + 1, retry_in_ms = wait.num_milliseconds(), %error, "could not repair a gap; will retry");
                    }
                }
            }
        }
        Ok(())
    }

    async fn repair(
        &self,
        gap: &OpenGap,
        q: &Quotation,
        api: &ExchangeApi,
    ) -> Result<Outcome, RepairError> {
        let from = gap.repaired_through.unwrap_or(gap.started_at);
        match api.kind() {
            ProtocolKind::Binance => self.repair_by_seconds(gap, q, api, from).await,
            ProtocolKind::Indodax => {
                if gap.repaired_through.is_none() {
                    let trades = api.recent_trades(&q.symbol, REQUEST_TIMEOUT).await?;
                    let oldest = trades.first().ok_or(RepairError::NoData)?.time;
                    // The oldest second may be cut off, so it does not count as covered.
                    let covered_from = floor(oldest, SECOND) + SECOND;
                    if covered_from <= from {
                        let records = seconds_from_trades(q.id, &trades, from, gap.ended_at);
                        self.store
                            .repair_seconds(gap, records, Source::ExchangeTrades, gap.ended_at)
                            .await?;
                        return Ok(Outcome::RepairedThrough(gap.ended_at, Detail::Second));
                    }
                    if covered_from < gap.ended_at {
                        self.store.split_gap(gap, covered_from).await?;
                        return Ok(Outcome::Split(covered_from));
                    }
                }
                self.repair_by_minutes(gap, q, api, from).await
            }
        }
    }

    async fn repair_by_seconds(
        &self,
        gap: &OpenGap,
        q: &Quotation,
        api: &ExchangeApi,
        from: DateTime<Utc>,
    ) -> Result<Outcome, RepairError> {
        let to = gap
            .ended_at
            .min(from + TimeDelta::seconds(CANDLES_PER_REQUEST));
        let candles = api
            .candles(&q.symbol, CandleStep::Second, from, to, REQUEST_TIMEOUT)
            .await?;
        // Quiet seconds are returned with zero trades, so anything missing is missing data.
        if candles.len() as i64 != (to - from).num_seconds() {
            return Err(RepairError::NoData);
        }
        let records = candles
            .into_iter()
            .filter_map(|c| {
                let trades = c.trades.filter(|n| *n > 0)?;
                Some(SecondRecord {
                    quotation: q.id,
                    second: c.start,
                    open: c.open,
                    high: c.high,
                    low: c.low,
                    close: c.close,
                    volume: c.volume,
                    trades,
                })
            })
            .collect();
        self.store
            .repair_seconds(gap, records, Source::ExchangeSeconds, to)
            .await?;
        Ok(Outcome::RepairedThrough(to, Detail::Second))
    }

    async fn repair_by_minutes(
        &self,
        gap: &OpenGap,
        q: &Quotation,
        api: &ExchangeApi,
        from: DateTime<Utc>,
    ) -> Result<Outcome, RepairError> {
        let to = gap.ended_at.min(from + MINUTE_CHUNK);
        let (first, end) = (floor(from, MINUTE), ceil(to, MINUTE));
        let ready = end + MINUTE_SETTLES;
        if Utc::now() < ready {
            return Ok(Outcome::NotBefore(ready));
        }
        // Minutes without trades are simply absent. Asking for the day before as well tells a
        // quiet period apart from one the exchange cannot serve.
        let candles = api
            .candles(
                &q.symbol,
                CandleStep::Minute,
                first - DAY,
                end,
                REQUEST_TIMEOUT,
            )
            .await?;
        if candles.is_empty() {
            return Err(RepairError::NoData);
        }
        let records = candles
            .into_iter()
            .filter(|c| c.start >= first)
            .map(|candle| MinuteRecord {
                quotation: q.id,
                candle,
            })
            .collect();
        self.store.repair_minutes(gap, records, to).await?;
        Ok(Outcome::RepairedThrough(to, Detail::Minute))
    }

    /// Finds losses the live checks did not notice.
    async fn compare_yesterday(&self) -> sqlx::Result<()> {
        let today = floor(Utc::now() - DAILY_CHECK_DELAY, DAY);
        let day = (today - DAY).date_naive();
        for (quotation, from) in self.store.unchecked(day).await? {
            let Some((q, api)) = self.find(quotation) else {
                continue;
            };
            let from = ceil(from, MINUTE);
            let expected = match read_minutes(api, &q.symbol, from, today).await {
                Ok(candles) if !candles.is_empty() => candles,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(event = "history.daily_check.postponed", exchange = %q.exchange, pair = %q.pair, %day, %error, "daily comparison will be retried");
                    continue;
                }
            };
            let recorded = self.store.minutes(quotation, from, today).await?;
            let different = differing_minutes(&expected, &recorded);
            gauge!("daily_check_differences", "exchange" => q.exchange.to_string(), "pair" => q.pair.clone())
                .set(different.len() as f64);
            self.store
                .finish_check(
                    quotation,
                    day,
                    different.len() as i32,
                    &merge_minutes(&different),
                )
                .await?;
            let (compared, differing) = (expected.len(), different.len());
            if different.is_empty() {
                tracing::info!(event = "history.daily_check.passed", exchange = %q.exchange, pair = %q.pair, %day, compared, "recorded prices match the exchange");
            } else {
                tracing::warn!(event = "history.daily_check.differs", exchange = %q.exchange, pair = %q.pair, %day, compared, differing, "recorded prices differ from the exchange");
            }
        }
        Ok(())
    }
}

fn report_progress(gap: &OpenGap, q: &Quotation, done: &Outcome) {
    match done {
        Outcome::RepairedThrough(through, detail) if *through >= gap.ended_at => {
            tracing::info!(event = "recording.gap.repaired", gap = gap.id, exchange = %q.exchange, pair = %q.pair, from = %gap.started_at, to = %gap.ended_at, detail = detail.as_str(), failed_attempts = gap.attempts, "a gap is repaired");
        }
        Outcome::RepairedThrough(through, _) => {
            tracing::info!(event = "recording.gap.progressed", gap = gap.id, exchange = %q.exchange, pair = %q.pair, %through, to = %gap.ended_at, "a gap is partly repaired");
        }
        Outcome::Split(at) => {
            tracing::info!(event = "recording.gap.split", gap = gap.id, exchange = %q.exchange, pair = %q.pair, %at, to = %gap.ended_at, "the later part of a gap can be repaired in more detail");
        }
        Outcome::NotBefore(_) => {}
    }
}

async fn read_minutes(
    api: &ExchangeApi,
    symbol: &str,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<Vec<Candle>, RestError> {
    let mut candles = Vec::new();
    let mut start = from;
    while start < to {
        let end = to.min(start + MINUTE_CHUNK);
        candles.extend(
            api.candles(symbol, CandleStep::Minute, start, end, REQUEST_TIMEOUT)
                .await?,
        );
        start = end;
    }
    Ok(candles)
}

/// Minutes where the exchange shows activity that was not recorded.
fn differing_minutes(
    expected: &[Candle],
    recorded: &BTreeMap<DateTime<Utc>, Candle>,
) -> Vec<DateTime<Utc>> {
    expected
        .iter()
        .filter(|e| e.trades != Some(0))
        .filter(|e| {
            recorded.get(&e.start).is_none_or(|r| {
                r.high < e.high
                    || r.low > e.low
                    || r.volume < e.volume
                    || r.open != e.open
                    || r.close != e.close
                    || e.trades.zip(r.trades).is_some_and(|(e, r)| r < e)
            })
        })
        .map(|e| e.start)
        .collect()
}

/// Joins neighbouring minutes into periods.
fn merge_minutes(minutes: &[DateTime<Utc>]) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    let mut periods: Vec<(DateTime<Utc>, DateTime<Utc>)> = Vec::new();
    for minute in minutes {
        match periods.last_mut() {
            Some((_, end)) if *end == *minute => *end = *minute + MINUTE,
            _ => periods.push((*minute, *minute + MINUTE)),
        }
    }
    periods
}

/// Rebuilds one-second records in `[from, to)` from trades ordered oldest first.
fn seconds_from_trades(
    quotation: i16,
    trades: &[Trade],
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Vec<SecondRecord> {
    let mut records: Vec<SecondRecord> = Vec::new();
    for trade in trades.iter().filter(|t| t.time >= from && t.time < to) {
        let second = floor(trade.time, SECOND);
        match records.last_mut().filter(|r| r.second == second) {
            Some(r) => {
                r.high = r.high.max(trade.price);
                r.low = r.low.min(trade.price);
                r.close = trade.price;
                r.volume += trade.quantity;
                r.trades += 1;
            }
            None => records.push(SecondRecord {
                quotation,
                second,
                open: trade.price,
                high: trade.price,
                low: trade.price,
                close: trade.price,
                volume: trade.quantity,
                trades: 1,
            }),
        }
    }
    records
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;

    use super::*;
    use crate::market::TradeOrder;

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + second, 0).unwrap()
    }

    fn candle(second: i64, close: i64, trades: Option<i32>) -> Candle {
        Candle {
            start: at(second),
            open: 10.into(),
            high: 20.into(),
            low: 5.into(),
            close: close.into(),
            volume: Decimal::ONE,
            trades,
        }
    }

    #[test]
    fn rebuilds_seconds_inside_the_gap_only() {
        let trades: Vec<Trade> = [(0, 1), (1, 5), (1, 9), (1, 7), (3, 2), (4, 8)]
            .into_iter()
            .map(|(second, price)| Trade {
                order: TradeOrder::TimeOnly,
                price: price.into(),
                quantity: Decimal::ONE,
                time: at(second),
            })
            .collect();
        let records = seconds_from_trades(1, &trades, at(1), at(4));
        assert_eq!(records.len(), 2);
        let r = &records[0];
        assert_eq!(
            (r.open, r.high, r.low, r.close, r.trades),
            (5.into(), 9.into(), 5.into(), 7.into(), 3)
        );
    }

    #[test]
    fn finds_and_joins_unrecorded_minutes() {
        let expected = [
            candle(0, 10, Some(3)),
            candle(60, 10, Some(3)),
            candle(120, 10, Some(0)),
            candle(180, 10, Some(3)),
            candle(240, 11, Some(3)),
        ];
        let recorded = BTreeMap::from([
            (at(0), candle(0, 10, Some(3))),
            (at(240), candle(240, 10, Some(3))),
        ]);
        let different = differing_minutes(&expected, &recorded);
        assert_eq!(
            merge_minutes(&different),
            [(at(60), at(120)), (at(180), at(300))]
        );
    }
}
