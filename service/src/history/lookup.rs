//! Reads past prices, and says so whenever a recording gap makes an answer uncertain.

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, Serializer};
use sqlx::{PgPool, Postgres, Transaction, postgres::PgPoolOptions};
use utoipa::ToSchema;

use super::{DAY, HOUR, MINUTE, SECOND, floor, store::Detail};
use crate::{
    config::HistoryConfig,
    market::{Catalog, IDR, Method, Quotation, QuoteIdx, RateIssue, convert_to_idr, decimal},
};

pub const MAX_POINTS: i64 = 1000;
const MAX_GAPS: i64 = 1000;
/// Normal time for a trade to reach the database.
const USUAL_DELAY: TimeDelta = TimeDelta::seconds(15);

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("recording had not started at that time")]
    BeforeRecording(Option<DateTime<Utc>>),
    #[error("price history is unavailable")]
    Unavailable(#[from] sqlx::Error),
}

/// Length of the period that each point summarises. Days start at 00:00 UTC.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub enum Interval {
    #[serde(rename = "1s")]
    Second,
    #[serde(rename = "1m")]
    Minute,
    #[serde(rename = "1h")]
    Hour,
    #[serde(rename = "1d")]
    Day,
}

impl Interval {
    fn step(self) -> TimeDelta {
        match self {
            Self::Second => SECOND,
            Self::Minute => MINUTE,
            Self::Hour => HOUR,
            Self::Day => DAY,
        }
    }
}

/// The price at a past moment, and whether the record is complete enough to be sure (FR-11).
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PriceAt {
    #[schema(value_type = String, example = "indodax")]
    pub exchange: Arc<str>,
    #[schema(example = "BTC/IDR")]
    pub pair: String,
    /// The moment asked about. Prices are recorded by the second, so it means the whole second
    /// that contains it.
    #[serde(serialize_with = "time")]
    pub requested_at: DateTime<Utc>,
    /// Price of the last trade at or before that second, as a decimal string in `currency`. Null
    /// when nothing had been traded since recording began.
    #[schema(required, example = "871346000")]
    pub price: Option<String>,
    /// The pair's own quote currency.
    #[schema(example = "IDR")]
    pub currency: String,
    /// The second of that trade. With `detail` = `minute`, the start of the minute containing it.
    #[schema(required)]
    #[serde(serialize_with = "optional_time")]
    pub price_at: Option<DateTime<Utc>>,
    /// Null without a price.
    #[schema(required)]
    pub detail: Option<Detail>,
    /// False when a later trade may exist that was not recorded. Then do not present `price` as
    /// the price at that moment without saying so.
    pub certain: bool,
    /// Why the answer is uncertain. Null when it is certain.
    #[schema(required)]
    pub reason: Option<Doubt>,
    pub idr: HistoricIdr,
}

/// Why an answer about the past is uncertain. `not_yet_recorded`: too recent; ask again in a few
/// seconds. `recording_interrupted`: recording has stopped and may catch up later.
/// `recording_gap`: part of the time before the moment was not recorded. `minute_detail_only`:
/// the moment lies inside a minute that was restored only as a whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Doubt {
    NotYetRecorded,
    RecordingInterrupted,
    RecordingGap,
    MinuteDetailOnly,
}

/// The rupiah value of a past price, calculated with the rate recorded for that time (FR-04).
#[derive(Debug, Serialize, ToSchema)]
#[schema(as = HistoricIdrValue)]
#[serde(rename_all = "camelCase")]
pub struct HistoricIdr {
    /// Whole rupiah, rounded half up. Null without a price or a reliable rate.
    #[schema(required, example = "871346000")]
    pub value: Option<String>,
    pub method: Method,
    /// Rupiah per unit of `currency`. Null for `direct`, or without a reliable rate.
    #[schema(required, example = "18470")]
    pub rate: Option<String>,
    /// When the trade behind `rate` was made.
    #[schema(required)]
    #[serde(serialize_with = "optional_time")]
    pub rate_at: Option<DateTime<Utc>>,
    /// Why the price could not be converted. Null otherwise.
    #[schema(required)]
    pub reason: Option<RateIssue>,
}

/// Recorded prices over a period, with everything that is missing from them (FR-11).
#[derive(Debug, Serialize, ToSchema)]
#[schema(as = PricePeriod)]
#[serde(rename_all = "camelCase")]
pub struct Period {
    #[schema(value_type = String, example = "indodax")]
    pub exchange: Arc<str>,
    #[schema(example = "BTC/IDR")]
    pub pair: String,
    pub interval: Interval,
    /// Currency of the prices in `points`.
    #[schema(example = "IDR")]
    pub currency: String,
    /// Start of this quotation's history. Nothing earlier exists.
    #[serde(serialize_with = "time")]
    pub recording_started_at: DateTime<Utc>,
    /// In time order, at most 1,000. A time without trades has no point. The last price may be
    /// carried forward, but never across a gap.
    #[schema(max_items = 1000)]
    pub points: Vec<Point>,
    /// Times that were not fully recorded, limited to the period these points cover. If there are
    /// more than 1,000, the last ones are joined, so that none is left out.
    pub gaps: Vec<GapView>,
    /// When not null, there are more points: repeat the request with this as `from`.
    #[schema(required)]
    #[serde(serialize_with = "optional_time")]
    pub next_from: Option<DateTime<Utc>>,
}

/// One second, minute, hour or day. All prices are decimal strings.
#[derive(Debug, Serialize, ToSchema)]
#[schema(as = PricePoint)]
#[serde(untagged)]
pub enum Point {
    /// In the pair's own currency.
    #[serde(rename_all = "camelCase")]
    Original {
        /// Start of the interval.
        #[serde(serialize_with = "time")]
        at: DateTime<Utc>,
        #[schema(example = "871212000")]
        open: String,
        #[schema(example = "871412000")]
        high: String,
        #[schema(example = "870837000")]
        low: String,
        #[schema(example = "871346000")]
        close: String,
        /// Amount traded, in the base asset.
        #[schema(example = "0.0412")]
        volume: String,
        /// Number of trades. Null when the exchange's history does not say.
        #[schema(required)]
        trades: Option<i32>,
        /// The least precise detail in the interval.
        detail: Detail,
    },
    /// Converted to rupiah. Only the closing price: its high and the rate's high may be at
    /// different moments.
    #[serde(rename_all = "camelCase")]
    Converted {
        /// Start of the interval.
        #[serde(serialize_with = "time")]
        at: DateTime<Utc>,
        /// Whole rupiah at the rate that applied when the interval ended. Null without a
        /// reliable rate.
        #[schema(required, example = "871524312")]
        close: Option<String>,
        #[schema(required, example = "18470")]
        rate: Option<String>,
        #[schema(required)]
        #[serde(serialize_with = "optional_time")]
        rate_at: Option<DateTime<Utc>>,
        /// Why `close` is null. Null when it is not.
        #[schema(required)]
        reason: Option<RateIssue>,
        /// The least precise detail in the interval.
        detail: Detail,
    },
}

/// A time that was not fully recorded (FR-10).
#[derive(Clone, Debug, PartialEq, Serialize, sqlx::FromRow, ToSchema)]
#[schema(as = RecordingGap)]
#[serde(rename_all = "camelCase")]
pub struct GapView {
    /// Included.
    #[serde(serialize_with = "time")]
    #[sqlx(rename = "started_at")]
    pub from: DateTime<Utc>,
    /// Excluded.
    #[serde(serialize_with = "time")]
    #[sqlx(rename = "ended_at")]
    pub to: DateTime<Utc>,
    pub state: GapState,
    /// Detail that could be restored. Null when nothing was restored.
    #[sqlx(rename = "repaired_detail")]
    #[schema(required, value_type = Option<Detail>)]
    pub detail: Option<String>,
}

/// `open`: may still be repaired. `permanent`: the exchange no longer has the data.
/// `repaired`: restored by the minute only; listed only with `interval=1s`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, sqlx::Type, ToSchema)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum GapState {
    Open,
    Permanent,
    Repaired,
}

#[derive(Debug)]
pub struct PeriodQuery {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub interval: Interval,
    pub in_idr: bool,
}

#[derive(Clone, Copy)]
struct Coverage {
    started: DateTime<Utc>,
    through: DateTime<Utc>,
}

#[derive(Clone, Copy)]
struct Found {
    price: Decimal,
    /// For minute detail, the start of the minute that contains the trade.
    at: DateTime<Utc>,
    detail: Detail,
}

impl Found {
    /// First moment not described by this price.
    fn end(self) -> DateTime<Utc> {
        match self.detail {
            Detail::Second => self.at + SECOND,
            Detail::Minute => self.at + MINUTE,
        }
    }
}

impl Coverage {
    /// The part of a period that is still being missed. It has no row yet because its end is
    /// unknown. The future is not missing, so a period that starts after `now` has none.
    fn interruption(
        self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Option<GapView> {
        let (from, to) = (self.through.max(from), to.min(now));
        (now - self.through >= USUAL_DELAY && to > from).then_some(GapView {
            from,
            to,
            state: GapState::Open,
            detail: None,
        })
    }
}

struct Lookup {
    found: Option<Found>,
    doubt: Option<Doubt>,
}

#[derive(Clone)]
pub struct History {
    pool: PgPool,
    catalog: Arc<Catalog>,
    max_rate_age: TimeDelta,
}

type PointRow = (
    DateTime<Utc>,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    Option<i32>,
    i16,
);

type Snapshot<'a> = Transaction<'a, Postgres>;

impl History {
    pub fn new(pool: PgPool, catalog: Arc<Catalog>, max_rate_age: Duration) -> Self {
        Self {
            pool,
            catalog,
            max_rate_age: TimeDelta::from_std(max_rate_age).unwrap_or(TimeDelta::MAX),
        }
    }

    /// A separate, bounded pool, so history queries cannot slow the recorder or live view.
    pub fn pool(url: &str, config: &HistoryConfig) -> sqlx::Result<PgPool> {
        let timeout = config.query_timeout.as_millis().to_string();
        let options = url
            .parse::<sqlx::postgres::PgConnectOptions>()?
            .application_name("market-history")
            .options([("statement_timeout", timeout)]);
        Ok(PgPoolOptions::new()
            .max_connections(config.max_connections)
            .acquire_timeout(config.query_timeout)
            .connect_lazy_with(options))
    }

    /// One unchanging view for all reads behind an answer. Without it, a repair finishing
    /// between reading prices and reading gaps could make an incomplete answer look certain.
    async fn snapshot(&self) -> sqlx::Result<Snapshot<'static>> {
        self.pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
    }

    fn check(&self, quote: QuoteIdx) -> &Quotation {
        self.catalog.get(quote)
    }

    async fn coverage(
        &self,
        tx: &mut Snapshot<'_>,
        quotation: i16,
    ) -> Result<Coverage, HistoryError> {
        type Recorded = (Option<DateTime<Utc>>, Option<DateTime<Utc>>);
        let row: Option<Recorded> = sqlx::query_as(
            "SELECT recording_started_at, recorded_through FROM quotation WHERE id = $1",
        )
        .bind(quotation)
        .fetch_optional(&mut **tx)
        .await?;
        match row {
            Some((Some(started), Some(through))) => Ok(Coverage { started, through }),
            _ => Err(HistoryError::BeforeRecording(None)),
        }
    }

    /// The last trade at or before `at`, to the second.
    async fn last_at(
        &self,
        tx: &mut Snapshot<'_>,
        quotation: i16,
        cover: Coverage,
        at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Lookup, HistoryError> {
        let second: Option<(DateTime<Utc>, Decimal)> = sqlx::query_as(
            "SELECT second, close FROM price_1s
             WHERE quotation_id = $1 AND second >= $2 AND second <= $3
             ORDER BY second DESC LIMIT 1",
        )
        .bind(quotation)
        .bind(cover.started)
        .bind(at)
        .fetch_optional(&mut **tx)
        .await?;
        // Only a later minute, or the minute that second belongs to, can be more recent.
        let since = floor(second.map_or(cover.started, |s| s.0), MINUTE);
        let minutes: Vec<(DateTime<Utc>, Decimal)> = sqlx::query_as(
            "SELECT bucket, close FROM price_1m
             WHERE quotation_id = $1 AND detail = 2 AND bucket >= $2 AND bucket <= $3
             ORDER BY bucket DESC LIMIT 2",
        )
        .bind(quotation)
        .bind(since)
        .bind(at)
        .fetch_all(&mut **tx)
        .await?;

        let (whole, partial): (Vec<_>, Vec<_>) = minutes
            .into_iter()
            .partition(|(bucket, _)| *bucket + MINUTE <= at + SECOND);
        let minute = whole.first().map(|(at, price)| Found {
            price: *price,
            at: *at,
            detail: Detail::Minute,
        });
        let second = second.map(|(at, price)| Found {
            price,
            at,
            detail: Detail::Second,
        });
        let found = match (minute, second) {
            (Some(m), Some(s)) if s.at >= m.end() => Some(s),
            (Some(m), _) => Some(m),
            (None, s) => s,
        };

        let doubt = if at >= cover.through {
            Some(if now - cover.through < USUAL_DELAY {
                Doubt::NotYetRecorded
            } else {
                Doubt::RecordingInterrupted
            })
        } else if self
            .has_gap(tx, quotation, found.map_or(cover.started, Found::end), at)
            .await?
        {
            Some(Doubt::RecordingGap)
        } else if !partial.is_empty() {
            Some(Doubt::MinuteDetailOnly)
        } else {
            None
        };
        Ok(Lookup { found, doubt })
    }

    /// Whether anything after `from`, up to and including second `at`, was not recorded.
    async fn has_gap(
        &self,
        tx: &mut Snapshot<'_>,
        quotation: i16,
        from: DateTime<Utc>,
        at: DateTime<Utc>,
    ) -> Result<bool, HistoryError> {
        let (exists,): (bool,) = sqlx::query_as(
            "SELECT EXISTS (SELECT FROM recording_gap WHERE quotation_id = $1
                 AND state <> 'repaired' AND started_at <= $3 AND ended_at > $2)",
        )
        .bind(quotation)
        .bind(from)
        .bind(at)
        .fetch_one(&mut **tx)
        .await?;
        Ok(exists)
    }

    pub async fn price_at(
        &self,
        quote: QuoteIdx,
        requested: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<PriceAt, HistoryError> {
        if requested > now {
            return Err(HistoryError::Invalid("the requested time is in the future"));
        }
        let tx = &mut self.snapshot().await?;
        let q = self.check(quote);
        let cover = self.coverage(tx, q.id).await?;
        // Records hold whole seconds, so a moment means the second that contains it.
        let at = floor(requested, SECOND);
        if at < cover.started {
            return Err(HistoryError::BeforeRecording(Some(cover.started)));
        }
        let Lookup { found, doubt } = self.last_at(tx, q.id, cover, at, now).await?;
        let idr = match (found, q.quote == IDR) {
            (Some(f), true) => HistoricIdr {
                value: Some(decimal(convert_to_idr(f.price, Decimal::ONE))),
                method: Method::Direct,
                rate: None,
                rate_at: None,
                reason: None,
            },
            (found, _) => {
                let rate = match q.rate.map(|r| self.check(r)) {
                    Some(r) => match self.coverage(tx, r.id).await {
                        Ok(cover) => Some(self.last_at(tx, r.id, cover, at, now).await?),
                        Err(HistoryError::BeforeRecording(_)) => None,
                        Err(e) => return Err(e),
                    },
                    None => None,
                };
                let method = if q.quote == IDR {
                    Method::Direct
                } else {
                    Method::Converted
                };
                self.convert(found, rate, at, method)
            }
        };
        Ok(PriceAt {
            exchange: q.exchange.clone(),
            pair: q.pair.clone(),
            requested_at: requested,
            price: found.map(|f| decimal(f.price)),
            currency: q.quote.clone(),
            price_at: found.map(|f| f.at),
            detail: found.map(|f| f.detail),
            certain: doubt.is_none(),
            reason: doubt,
            idr,
        })
    }

    fn convert(
        &self,
        found: Option<Found>,
        rate: Option<Lookup>,
        at: DateTime<Utc>,
        method: Method,
    ) -> HistoricIdr {
        let usable = match rate {
            Some(Lookup {
                found: Some(rate),
                doubt,
            }) => {
                if doubt.is_some() {
                    Err(RateIssue::RateUncertain)
                } else if at - rate.at > self.max_rate_age {
                    Err(RateIssue::RateTooOld)
                } else {
                    Ok(rate)
                }
            }
            _ => Err(RateIssue::RateMissing),
        };
        let reason = usable.as_ref().err().copied();
        let rate = usable.ok();
        HistoricIdr {
            value: found
                .zip(rate)
                .map(|(f, r)| decimal(convert_to_idr(f.price, r.price))),
            method,
            rate: rate.map(|r| decimal(r.price)),
            rate_at: rate.map(|r| r.at),
            // Without a price there is nothing to convert, so the rate is not the problem.
            reason: reason.filter(|_| found.is_some() && method == Method::Converted),
        }
    }

    pub async fn period(
        &self,
        quote: QuoteIdx,
        query: PeriodQuery,
        now: DateTime<Utc>,
    ) -> Result<Period, HistoryError> {
        if query.from >= query.to {
            return Err(HistoryError::Invalid("`from` must be before `to`"));
        }
        let tx = &mut self.snapshot().await?;
        let q = self.check(quote);
        let cover = self.coverage(tx, q.id).await?;
        if query.to <= cover.started {
            return Err(HistoryError::BeforeRecording(Some(cover.started)));
        }
        let interval = query.interval;
        // The first period is included even if recording started partway through it.
        let from = query.from.max(floor(cover.started, interval.step()));
        let mut rows = self.rows(tx, q.id, interval, from, query.to).await?;
        let next_from = (rows.len() as i64 > MAX_POINTS)
            .then(|| rows.pop().map(|r| r.0))
            .flatten();
        let end = next_from.unwrap_or(query.to).min(now);
        let mut gaps = self
            .gaps(tx, q.id, from, end, interval == Interval::Second)
            .await?;
        gaps.extend(cover.interruption(from, end, now));

        let convert = query.in_idr && q.quote != IDR;
        let points = if convert {
            self.converted_points(tx, q, interval, &rows, now).await?
        } else {
            rows.into_iter().map(original_point).collect()
        };
        Ok(Period {
            exchange: q.exchange.clone(),
            pair: q.pair.clone(),
            interval,
            currency: if convert {
                IDR.to_owned()
            } else {
                q.quote.clone()
            },
            recording_started_at: cover.started,
            points,
            gaps,
            next_from,
        })
    }

    async fn rows(
        &self,
        tx: &mut Snapshot<'_>,
        quotation: i16,
        interval: Interval,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<PointRow>, HistoryError> {
        let sql = match interval {
            Interval::Second => {
                "SELECT second, open, high, low, close, base_volume, trade_count, 1::smallint
                 FROM price_1s WHERE quotation_id = $1 AND second >= $2 AND second < $3
                 ORDER BY second LIMIT $4"
            }
            Interval::Minute => {
                "SELECT bucket, open, high, low, close, base_volume, trade_count, detail
                 FROM price_1m WHERE quotation_id = $1 AND bucket >= $2 AND bucket < $3
                 ORDER BY bucket LIMIT $4"
            }
            Interval::Hour => {
                "SELECT bucket, open, high, low, close, base_volume, trade_count, detail
                 FROM price_1h WHERE quotation_id = $1 AND bucket >= $2 AND bucket < $3
                 ORDER BY bucket LIMIT $4"
            }
            Interval::Day => {
                "SELECT bucket, open, high, low, close, base_volume, trade_count, detail
                 FROM price_1d WHERE quotation_id = $1 AND bucket >= $2 AND bucket < $3
                 ORDER BY bucket LIMIT $4"
            }
        };
        Ok(sqlx::query_as(sql)
            .bind(quotation)
            .bind(from)
            .bind(to)
            .bind(MAX_POINTS + 1)
            .fetch_all(&mut **tx)
            .await?)
    }

    async fn gaps(
        &self,
        tx: &mut Snapshot<'_>,
        quotation: i16,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        include_minute_repairs: bool,
    ) -> Result<Vec<GapView>, HistoryError> {
        // Gaps that do not fit are joined into the last one: too much is then marked as missing,
        // but never too little. Its state is the least complete, which is the first by name.
        Ok(sqlx::query_as(
            "WITH gap AS (
                 SELECT greatest(started_at, $2) AS started_at, least(ended_at, $3) AS ended_at,
                        state, repaired_detail,
                        least(row_number() OVER (ORDER BY started_at, id), $5) AS place
                 FROM recording_gap
                 WHERE quotation_id = $1 AND started_at < $3 AND ended_at > $2
                   AND (state <> 'repaired' OR ($4 AND repaired_detail = 'minute')))
             SELECT min(started_at) AS started_at, max(ended_at) AS ended_at, min(state) AS state,
                    CASE WHEN count(*) = count(repaired_detail) THEN min(repaired_detail) END
                        AS repaired_detail
             FROM gap GROUP BY place ORDER BY place",
        )
        .bind(quotation)
        .bind(from)
        .bind(to)
        .bind(include_minute_repairs)
        .bind(MAX_GAPS)
        .fetch_all(&mut **tx)
        .await?)
    }

    async fn converted_points(
        &self,
        tx: &mut Snapshot<'_>,
        q: &Quotation,
        interval: Interval,
        rows: &[PointRow],
        now: DateTime<Utc>,
    ) -> Result<Vec<Point>, HistoryError> {
        // A closing price is converted with the rate at the end of its period.
        let moments: Vec<DateTime<Utc>> = rows
            .iter()
            .map(|r| (r.0 + interval.step()).min(now) - SECOND)
            .collect();
        let rates = match q.rate {
            Some(rate) => self.rates_at(tx, self.check(rate).id, &moments).await?,
            None => vec![None; moments.len()],
        };
        let gaps = match (q.rate, moments.first(), moments.last()) {
            (Some(rate), Some(first), Some(last)) => {
                let rate = self.check(rate).id;
                let (from, to) = (*first - self.max_rate_age, *last + SECOND);
                let mut gaps = self.gaps(tx, rate, from, to, false).await?;
                match self.coverage(tx, rate).await {
                    Ok(cover) => gaps.extend(cover.interruption(from, to, now)),
                    // Then there are no rates either.
                    Err(HistoryError::BeforeRecording(_)) => {}
                    Err(error) => return Err(error),
                }
                gaps
            }
            _ => Vec::new(),
        };
        Ok(rows
            .iter()
            .zip(moments)
            .zip(rates)
            .map(|((row, at), rate)| {
                let in_gap = |f: &Found| gaps.iter().any(|g| g.from <= at && g.to > f.end());
                let lookup = rate.map(|f| Lookup {
                    found: Some(f),
                    doubt: in_gap(&f).then_some(Doubt::RecordingGap),
                });
                let price = Found {
                    price: row.4,
                    at,
                    detail: Detail::Second,
                };
                let idr = self.convert(Some(price), lookup, at, Method::Converted);
                Point::Converted {
                    at: row.0,
                    close: idr.value,
                    rate: idr.rate,
                    rate_at: idr.rate_at,
                    reason: idr.reason,
                    detail: recorded_detail(row.7),
                }
            })
            .collect())
    }

    /// For each moment, the last recorded rate no older than the permitted age.
    async fn rates_at(
        &self,
        tx: &mut Snapshot<'_>,
        quotation: i16,
        moments: &[DateTime<Utc>],
    ) -> Result<Vec<Option<Found>>, HistoryError> {
        type Row = (
            Option<DateTime<Utc>>,
            Option<Decimal>,
            Option<DateTime<Utc>>,
            Option<Decimal>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT s.second, s.close, m.bucket, m.close
             FROM unnest($2::timestamptz[]) WITH ORDINALITY AS t (at, n)
             LEFT JOIN LATERAL (
                 SELECT second, close FROM price_1s
                 WHERE quotation_id = $1 AND second <= t.at AND second >= t.at - $3
                 ORDER BY second DESC LIMIT 1) s ON true
             LEFT JOIN LATERAL (
                 SELECT bucket, close FROM price_1m
                 WHERE quotation_id = $1 AND detail = 2 AND bucket >= t.at - $3
                   AND bucket <= t.at - interval '59 seconds'
                 ORDER BY bucket DESC LIMIT 1) m ON true
             ORDER BY t.n",
        )
        .bind(quotation)
        .bind(moments)
        .bind(self.max_rate_age)
        .fetch_all(&mut **tx)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(second, close, bucket, minute_close)| {
                let second = second.zip(close).map(|(at, price)| Found {
                    price,
                    at,
                    detail: Detail::Second,
                });
                let minute = bucket.zip(minute_close).map(|(at, price)| Found {
                    price,
                    at,
                    detail: Detail::Minute,
                });
                match (second, minute) {
                    (Some(s), Some(m)) => Some(if s.at >= m.end() { s } else { m }),
                    (s, m) => s.or(m),
                }
            })
            .collect())
    }
}

fn recorded_detail(detail: i16) -> Detail {
    if detail == Detail::Minute as i16 {
        Detail::Minute
    } else {
        Detail::Second
    }
}

fn original_point((at, open, high, low, close, volume, trades, detail): PointRow) -> Point {
    Point::Original {
        at,
        open: decimal(open),
        high: decimal(high),
        low: decimal(low),
        close: decimal(close),
        volume: decimal(volume),
        trades,
        detail: recorded_detail(detail),
    }
}

fn time<S: Serializer>(at: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

fn optional_time<S: Serializer>(at: &Option<DateTime<Utc>>, s: S) -> Result<S::Ok, S::Error> {
    match at {
        Some(at) => time(at, s),
        None => s.serialize_none(),
    }
}
