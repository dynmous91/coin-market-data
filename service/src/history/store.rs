//! Everything the recorder and repairer write to PostgreSQL.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, bail, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use metrics::{counter, gauge, histogram};
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::{Connection, PgConnection, PgPool, Postgres, Transaction};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use utoipa::ToSchema;

use super::{
    DAY, HOUR, MINUTE, floor,
    queue::{Entry, Queue, SecondRecord},
    role::{self, CurrentRole, Role, STAND_BY_AFTER},
};
use crate::{feeds::Candle, market::Catalog, telemetry::millis};

/// Serialises writers so that summaries always include each other's records.
const WRITE_LOCK: i64 = 0x434a_4d44;
const PARTITION_MONTHS_AHEAD: i32 = 3;
const PARTITION_CHECK: Duration = Duration::from_secs(6 * 3600);
const MAX_RETRY: Duration = Duration::from_secs(10);
const CLAIM_EVERY: Duration = Duration::from_secs(2);
/// A connection can die without any error, so no single step may wait longer than this.
const ANSWER_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum Source {
    Live = 1,
    ExchangeSeconds = 2,
    ExchangeTrades = 3,
}

/// How precisely a price was recorded. `minute`: restored from the exchange's minute summaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
#[repr(i16)]
pub enum Detail {
    Second = 1,
    Minute = 2,
}

impl Detail {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Minute => "minute",
        }
    }
}

#[derive(Clone, Debug)]
pub struct MinuteRecord {
    pub quotation: i16,
    pub candle: Candle,
}

#[derive(Clone, Debug, sqlx::FromRow)]
pub struct OpenGap {
    pub id: i64,
    pub quotation_id: i16,
    pub started_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub repaired_through: Option<DateTime<Utc>>,
    pub attempts: i32,
}

#[derive(Clone)]
pub struct HistoryStore {
    pool: PgPool,
    catalog: Arc<Catalog>,
}

/// A gap that was not known before.
struct NewGap {
    id: i64,
    quotation: i16,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    reason: String,
}

type Buckets = BTreeSet<(i16, DateTime<Utc>)>;

impl HistoryStore {
    pub fn new(pool: PgPool, catalog: Arc<Catalog>) -> Self {
        Self { pool, catalog }
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Registers configured quotations and refuses to reuse a key for a different market.
    pub async fn prepare(&self) -> anyhow::Result<()> {
        for (_, q) in self.catalog.iter() {
            sqlx::query(
                "INSERT INTO quotation (id, exchange, pair, liquidity_group) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (id) DO UPDATE SET liquidity_group = excluded.liquidity_group
                 WHERE quotation.liquidity_group <> excluded.liquidity_group",
            )
            .bind(q.id)
            .bind(&*q.exchange)
            .bind(&q.pair)
            .bind(&q.liquidity_group)
            .execute(&self.pool)
            .await?;
            let (exchange, pair): (String, String) =
                sqlx::query_as("SELECT exchange, pair FROM quotation WHERE id = $1")
                    .bind(q.id)
                    .fetch_one(&self.pool)
                    .await?;
            ensure!(
                exchange == *q.exchange && pair == q.pair,
                "quotation {} is {exchange} {pair} in the database but {} {} in the configuration",
                q.id,
                q.exchange,
                q.pair
            );
        }
        self.ensure_partitions().await?;
        Ok(())
    }

    pub async fn ensure_partitions(&self) -> sqlx::Result<()> {
        sqlx::query("SELECT ensure_price_partitions($1)")
            .bind(PARTITION_MONTHS_AHEAD)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn begin(&self) -> sqlx::Result<Transaction<'static, Postgres>> {
        let mut tx = self.pool.begin().await?;
        wait_for_turn(&mut tx).await?;
        Ok(tx)
    }

    /// Stores queued entries in one transaction. Applying them again changes nothing.
    pub async fn apply(&self, entries: Vec<Entry>) -> sqlx::Result<()> {
        self.apply_on(&mut *self.pool.acquire().await?, entries)
            .await
    }

    async fn apply_on(
        &self,
        connection: &mut PgConnection,
        entries: Vec<Entry>,
    ) -> sqlx::Result<()> {
        let mut tx = connection.begin().await?;
        wait_for_turn(&mut tx).await?;
        let mut records = Vec::new();
        let mut gaps = Vec::new();
        for entry in entries {
            match entry {
                Entry::Price(record) => records.push(record),
                other => gaps.extend(apply_event(&mut tx, other).await?),
            }
        }
        write_seconds(&mut tx, records, Source::Live).await?;
        tx.commit().await?;
        for gap in gaps {
            self.report_gap(&gap);
        }
        Ok(())
    }

    fn report_gap(&self, gap: &NewGap) {
        let Some((_, q)) = self.catalog.iter().find(|(_, q)| q.id == gap.quotation) else {
            return;
        };
        tracing::warn!(
            event = "recording.gap.opened",
            gap = gap.id,
            exchange = %q.exchange,
            pair = %q.pair,
            from = %gap.from,
            to = %gap.to,
            reason = gap.reason,
            "a period was not recorded; it will be repaired"
        );
    }

    pub async fn due_gaps(&self, limit: i64) -> sqlx::Result<Vec<OpenGap>> {
        sqlx::query_as(
            "SELECT id, quotation_id, started_at, ended_at, repaired_through, attempts
             FROM recording_gap
             WHERE state = 'open' AND next_attempt_at <= now()
               AND ended_at < now() - interval '10 seconds'
             ORDER BY next_attempt_at, id LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    /// Stores replacement seconds and records how far the repair has come.
    pub async fn repair_seconds(
        &self,
        gap: &OpenGap,
        records: Vec<SecondRecord>,
        source: Source,
        through: DateTime<Utc>,
    ) -> sqlx::Result<()> {
        let mut tx = self.begin().await?;
        write_seconds(&mut tx, records, source).await?;
        advance_gap(&mut tx, gap, through, Detail::Second).await?;
        tx.commit().await
    }

    pub async fn repair_minutes(
        &self,
        gap: &OpenGap,
        records: Vec<MinuteRecord>,
        through: DateTime<Utc>,
    ) -> sqlx::Result<()> {
        let mut tx = self.begin().await?;
        write_minutes(&mut tx, records).await?;
        advance_gap(&mut tx, gap, through, Detail::Minute).await?;
        tx.commit().await
    }

    /// Divides a gap whose later part can be repaired in more detail than its earlier part.
    pub async fn split_gap(&self, gap: &OpenGap, at: DateTime<Utc>) -> sqlx::Result<()> {
        let mut tx = self.begin().await?;
        sqlx::query(
            "INSERT INTO recording_gap (quotation_id, started_at, ended_at, reason)
             SELECT quotation_id, $2, ended_at, reason FROM recording_gap WHERE id = $1
             ON CONFLICT DO NOTHING",
        )
        .bind(gap.id)
        .bind(at)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE recording_gap SET ended_at = $2 WHERE id = $1")
            .bind(gap.id)
            .bind(at)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    }

    pub async fn postpone_gap(
        &self,
        gap: &OpenGap,
        until: DateTime<Utc>,
        error: Option<&str>,
        permanent: bool,
    ) -> sqlx::Result<()> {
        sqlx::query(
            "UPDATE recording_gap SET next_attempt_at = $2, last_error = $3,
                 attempts = attempts + CASE WHEN $3 IS NULL THEN 0 ELSE 1 END,
                 state = CASE WHEN $4 THEN 'permanent' ELSE state END
             WHERE id = $1",
        )
        .bind(gap.id)
        .bind(until)
        .bind(error)
        .bind(permanent)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Quotations that were being recorded on `day` and have not been compared yet, with the
    /// first moment to compare.
    pub async fn unchecked(&self, day: NaiveDate) -> sqlx::Result<Vec<(i16, DateTime<Utc>)>> {
        sqlx::query_as(
            "SELECT q.id, greatest(q.recording_started_at, $1::timestamp AT TIME ZONE 'UTC')
             FROM quotation q
             WHERE q.recording_started_at < ($1 + 1)::timestamp AT TIME ZONE 'UTC'
               AND NOT EXISTS (SELECT FROM daily_check c WHERE c.quotation_id = q.id AND c.day = $1)
             ORDER BY q.id",
        )
        .bind(day)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn minutes(
        &self,
        quotation: i16,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> sqlx::Result<BTreeMap<DateTime<Utc>, Candle>> {
        type Row = (
            DateTime<Utc>,
            Decimal,
            Decimal,
            Decimal,
            Decimal,
            Decimal,
            Option<i32>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT bucket, open, high, low, close, base_volume, trade_count FROM price_1m
             WHERE quotation_id = $1 AND bucket >= $2 AND bucket < $3",
        )
        .bind(quotation)
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(start, open, high, low, close, volume, trades)| {
                let candle = Candle {
                    start,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    trades,
                };
                (start, candle)
            })
            .collect())
    }

    /// Saves the result of a daily comparison and opens gaps for the periods that differ.
    pub async fn finish_check(
        &self,
        quotation: i16,
        day: NaiveDate,
        differences: i32,
        gaps: &[(DateTime<Utc>, DateTime<Utc>)],
    ) -> sqlx::Result<()> {
        let mut tx = self.begin().await?;
        for (from, to) in gaps {
            insert_gap(&mut tx, quotation, *from, *to, "daily_comparison").await?;
        }
        sqlx::query(
            "INSERT INTO daily_check (quotation_id, day, differences) VALUES ($1, $2, $3)
             ON CONFLICT DO NOTHING",
        )
        .bind(quotation)
        .bind(day)
        .bind(differences)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
    }

    /// Publishes how complete and how current the history is.
    pub async fn report_completeness(&self) -> sqlx::Result<()> {
        let rows: Vec<(i16, f64, i64, f64)> = sqlx::query_as(
            "SELECT q.id,
                    extract(epoch FROM now() - q.recorded_through)::float8,
                    count(g.id) FILTER (WHERE g.state = 'open'),
                    (1 - coalesce(extract(epoch FROM sum(g.ended_at - g.started_at)), 0)
                       / greatest(extract(epoch FROM now() - q.recording_started_at), 1))::float8
             FROM quotation q
             LEFT JOIN recording_gap g ON g.quotation_id = q.id AND g.state <> 'repaired'
             WHERE q.recording_started_at IS NOT NULL AND q.recorded_through IS NOT NULL
             GROUP BY q.id",
        )
        .fetch_all(&self.pool)
        .await?;
        for (_, q) in self.catalog.iter() {
            let Some((_, delay, open, complete)) = rows.iter().find(|r| r.0 == q.id) else {
                continue;
            };
            let labels = [
                ("exchange", q.exchange.to_string()),
                ("pair", q.pair.clone()),
            ];
            gauge!("recording_delay_seconds", &labels).set(*delay);
            gauge!("recording_open_gaps", &labels).set(*open as f64);
            gauge!("history_completeness_ratio", &labels).set(complete.max(0.0));
        }
        Ok(())
    }
}

/// Writers take turns, and this one keeps its turn until its transaction ends.
async fn wait_for_turn(tx: &mut Transaction<'_, Postgres>) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(WRITE_LOCK)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn apply_event(
    tx: &mut Transaction<'_, Postgres>,
    entry: Entry,
) -> sqlx::Result<Option<NewGap>> {
    let mut gap = None;
    match entry {
        Entry::Price(_) => {} // written in bulk by the caller
        Entry::Through { quotation, at } => {
            sqlx::query(
                "UPDATE quotation SET recorded_through = $2 WHERE id = $1 AND recorded_through < $2",
            )
            .bind(quotation)
            .bind(at)
            .execute(&mut **tx)
            .await?;
        }
        Entry::Resumed { quotation, at } => {
            let (through,): (Option<DateTime<Utc>>,) =
                sqlx::query_as("SELECT recorded_through FROM quotation WHERE id = $1 FOR UPDATE")
                    .bind(quotation)
                    .fetch_one(&mut **tx)
                    .await?;
            if let Some(from) = through.filter(|t| *t < at) {
                gap = insert_gap(tx, quotation, from, at, "not_recording").await?;
            }
            sqlx::query(
                "UPDATE quotation SET recorded_through = greatest(recorded_through, $2),
                     recording_started_at = coalesce(recording_started_at, $2)
                 WHERE id = $1",
            )
            .bind(quotation)
            .bind(at)
            .execute(&mut **tx)
            .await?;
        }
        Entry::Gap {
            quotation,
            from,
            to,
            reason,
        } => gap = insert_gap(tx, quotation, from, to, &reason).await?,
        Entry::Status {
            quotation,
            status,
            reason,
            at,
        } => {
            sqlx::query(
                "UPDATE status_period SET ended_at = $2
                 WHERE quotation_id = $1 AND ended_at IS NULL AND started_at < $2",
            )
            .bind(quotation)
            .bind(at)
            .execute(&mut **tx)
            .await?;
            sqlx::query(
                "INSERT INTO status_period (quotation_id, status, reason, started_at)
                 VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
            )
            .bind(quotation)
            .bind(status)
            .bind(reason)
            .bind(at)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(gap)
}

async fn insert_gap(
    tx: &mut Transaction<'_, Postgres>,
    quotation: i16,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    reason: &str,
) -> sqlx::Result<Option<NewGap>> {
    let inserted: Option<(i64,)> = sqlx::query_as(
        "INSERT INTO recording_gap (quotation_id, started_at, ended_at, reason)
         VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(quotation)
    .bind(from)
    .bind(to)
    .bind(reason)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(inserted.map(|(id,)| NewGap {
        id,
        quotation,
        from,
        to,
        reason: reason.to_owned(),
    }))
}

async fn advance_gap(
    tx: &mut Transaction<'_, Postgres>,
    gap: &OpenGap,
    through: DateTime<Utc>,
    detail: Detail,
) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE recording_gap SET repaired_through = $2, last_error = NULL, repaired_detail = $3,
             state = CASE WHEN $2 >= ended_at THEN 'repaired' ELSE state END
         WHERE id = $1",
    )
    .bind(gap.id)
    .bind(through)
    .bind(detail.as_str())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Inserts one-second records. An existing record is replaced only by one with at least as
/// many trades. Summaries of every touched minute are rebuilt.
async fn write_seconds(
    tx: &mut Transaction<'_, Postgres>,
    records: Vec<SecondRecord>,
    source: Source,
) -> sqlx::Result<()> {
    // One statement may not touch a row twice, and a corrected record follows its original.
    let mut unique: BTreeMap<(i16, DateTime<Utc>), SecondRecord> = BTreeMap::new();
    for record in records {
        let key = (record.quotation, record.second);
        if unique.get(&key).is_none_or(|r| record.trades >= r.trades) {
            unique.insert(key, record);
        }
    }
    if unique.is_empty() {
        return Ok(());
    }
    let column = |f: fn(&SecondRecord) -> Decimal| unique.values().map(f).collect::<Vec<_>>();
    sqlx::query(
        "INSERT INTO price_1s
             (quotation_id, second, open, high, low, close, base_volume, trade_count, source)
         SELECT *, $9 FROM unnest($1::smallint[], $2::timestamptz[], $3::numeric[], $4::numeric[],
                                  $5::numeric[], $6::numeric[], $7::numeric[], $8::integer[])
         ON CONFLICT (quotation_id, second) DO UPDATE SET
             open = excluded.open, high = excluded.high, low = excluded.low, close = excluded.close,
             base_volume = excluded.base_volume, trade_count = excluded.trade_count,
             source = excluded.source
         WHERE excluded.trade_count > price_1s.trade_count
            OR (excluded.trade_count = price_1s.trade_count
                AND (excluded.open, excluded.high, excluded.low, excluded.close, excluded.base_volume)
                    IS DISTINCT FROM
                    (price_1s.open, price_1s.high, price_1s.low, price_1s.close, price_1s.base_volume))",
    )
    .bind(unique.keys().map(|k| k.0).collect::<Vec<_>>())
    .bind(unique.keys().map(|k| k.1).collect::<Vec<_>>())
    .bind(column(|r| r.open))
    .bind(column(|r| r.high))
    .bind(column(|r| r.low))
    .bind(column(|r| r.close))
    .bind(column(|r| r.volume))
    .bind(unique.values().map(|r| r.trades).collect::<Vec<_>>())
    .bind(source as i16)
    .execute(&mut **tx)
    .await?;

    let minutes: Buckets = unique
        .keys()
        .map(|(q, s)| (*q, floor(*s, MINUTE)))
        .collect();
    summarise(tx, "price_1s", "second", "price_1m", "1 minute", &minutes).await?;
    summarise_hours_and_days(tx, &minutes).await
}

/// Stores the exchange's one-minute history where it differs from what the seconds give.
async fn write_minutes(
    tx: &mut Transaction<'_, Postgres>,
    records: Vec<MinuteRecord>,
) -> sqlx::Result<()> {
    let minutes: Buckets = records
        .iter()
        .map(|r| (r.quotation, r.candle.start))
        .collect();
    for MinuteRecord { quotation, candle } in records {
        sqlx::query(
            "INSERT INTO price_1m
                 (quotation_id, bucket, open, high, low, close, base_volume, trade_count, detail)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 2)
             ON CONFLICT (quotation_id, bucket) DO UPDATE SET
                 open = excluded.open, high = excluded.high, low = excluded.low,
                 close = excluded.close, base_volume = excluded.base_volume,
                 trade_count = excluded.trade_count, detail = excluded.detail
             WHERE (excluded.open, excluded.high, excluded.low, excluded.close, excluded.base_volume)
                   IS DISTINCT FROM
                   (price_1m.open, price_1m.high, price_1m.low, price_1m.close, price_1m.base_volume)",
        )
        .bind(quotation)
        .bind(candle.start)
        .bind(candle.open)
        .bind(candle.high)
        .bind(candle.low)
        .bind(candle.close)
        .bind(candle.volume)
        .bind(candle.trades)
        .execute(&mut **tx)
        .await?;
    }
    summarise_hours_and_days(tx, &minutes).await
}

async fn summarise_hours_and_days(
    tx: &mut Transaction<'_, Postgres>,
    minutes: &Buckets,
) -> sqlx::Result<()> {
    let hours: Buckets = minutes.iter().map(|(q, m)| (*q, floor(*m, HOUR))).collect();
    summarise(tx, "price_1m", "bucket", "price_1h", "1 hour", &hours).await?;
    let days: Buckets = hours.iter().map(|(q, h)| (*q, floor(*h, DAY))).collect();
    summarise(tx, "price_1h", "bucket", "price_1d", "24 hours", &days).await
}

/// Rebuilds whole periods of `target` from the next finer table. Names are constants above.
async fn summarise(
    tx: &mut Transaction<'_, Postgres>,
    source: &str,
    time: &str,
    target: &str,
    step: &str,
    buckets: &Buckets,
) -> sqlx::Result<()> {
    // A minute taken from exchange history is more complete than its recorded seconds.
    let (detail, keep) = if source == "price_1s" {
        ("1::smallint", "WHERE price_1m.detail = 1")
    } else {
        ("max(p.detail)", "")
    };
    let sql = format!(
        "INSERT INTO {target}
             (quotation_id, bucket, open, high, low, close, base_volume, trade_count, detail)
         SELECT b.q, b.start,
                (array_agg(p.open ORDER BY p.{time}))[1], max(p.high), min(p.low),
                (array_agg(p.close ORDER BY p.{time} DESC))[1], sum(p.base_volume),
                CASE WHEN bool_or(p.trade_count IS NULL) THEN NULL
                     ELSE sum(p.trade_count)::integer END,
                {detail}
         FROM unnest($1::smallint[], $2::timestamptz[]) AS b (q, start)
         JOIN {source} p ON p.quotation_id = b.q
             AND p.{time} >= b.start AND p.{time} < b.start + interval '{step}'
         GROUP BY b.q, b.start
         ON CONFLICT (quotation_id, bucket) DO UPDATE SET
             open = excluded.open, high = excluded.high, low = excluded.low, close = excluded.close,
             base_volume = excluded.base_volume, trade_count = excluded.trade_count,
             detail = excluded.detail
         {keep}"
    );
    sqlx::query(&sql)
        .bind(buckets.iter().map(|b| b.0).collect::<Vec<_>>())
        .bind(buckets.iter().map(|b| b.1).collect::<Vec<_>>())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Moves queued entries into the database about once a second until cancelled, as long as
/// this copy of the service is the one that records.
pub async fn writer(
    store: HistoryStore,
    queue: Arc<Queue>,
    role: CurrentRole,
    cancel: CancellationToken,
) {
    let mut held: Option<PgConnection> = None;
    let mut refused_since: Option<Instant> = None;
    let mut prepared_at: Option<Instant> = None;
    let mut retry = Duration::from_secs(1);
    let mut failing_since: Option<Instant> = None;
    loop {
        let stopping = cancel.is_cancelled();
        let result = async {
            if held.is_none() {
                held = answered(role::claim(&store.pool))
                    .await
                    .context("cannot connect")?;
            }
            let Some(connection) = &mut held else {
                let since = *refused_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= STAND_BY_AFTER {
                    role.set(Role::Standby);
                    drain(&store, &queue, None).await?;
                }
                return Ok(());
            };
            refused_since = None;
            if prepared_at.is_none_or(|at| at.elapsed() > PARTITION_CHECK) {
                answered(store.prepare())
                    .await
                    .context("cannot prepare the database")?;
                prepared_at = Some(Instant::now());
            }
            role.set(Role::Recording);
            drain(&store, &queue, Some(connection)).await
        }
        .await;
        gauge!("history_database_up").set(f64::from(u8::from(result.is_ok())));
        let wait = match result {
            Ok(()) => {
                retry = Duration::from_secs(1);
                if let Some(since) = failing_since.take() {
                    tracing::info!(
                        event = "history.storing.recovered",
                        duration_ms = millis(since.elapsed()),
                        "the database works again"
                    );
                }
                // Looking for the lock opens a connection each time, so not too often.
                if held.is_some() { retry } else { CLAIM_EVERY }
            }
            Err(error) => {
                counter!("history_write_errors_total").increment(1);
                let since = *failing_since.get_or_insert_with(Instant::now);
                tracing::warn!(
                    event = "history.storing.failed",
                    error = format!("{error:#}"),
                    failing_for_ms = millis(since.elapsed()),
                    queue_bytes = queue.bytes(),
                    "history is not being stored; records stay queued"
                );
                // The lock may be gone with the connection, so both are taken anew.
                held = None;
                refused_since = None;
                if role.get() == Role::Recording {
                    role.set(Role::Waiting);
                }
                retry = (retry * 2).min(MAX_RETRY);
                retry
            }
        };
        if stopping {
            if let Some(connection) = held {
                // Frees the lock at once for a copy that is waiting.
                let _ = timeout(Duration::from_secs(1), connection.close()).await;
            }
            return;
        }
        tokio::select! {
            () = cancel.cancelled() => {}
            () = sleep(wait) => {}
        }
    }
}

async fn answered<T, E: Into<anyhow::Error>>(
    step: impl Future<Output = Result<T, E>>,
) -> anyhow::Result<T> {
    match timeout(ANSWER_LIMIT, step).await {
        Ok(result) => result.map_err(Into::into),
        Err(_) => bail!("the database does not answer"),
    }
}

/// Stores everything queued. Without the recording connection only prices are stored: they
/// can complete what the recording copy has, while progress and gaps are for that copy to report.
async fn drain(
    store: &HistoryStore,
    queue: &Arc<Queue>,
    mut recording: Option<&mut PgConnection>,
) -> anyhow::Result<()> {
    loop {
        let source = queue.clone();
        let next = tokio::task::spawn_blocking(move || {
            source
                .oldest()?
                .map(|path| Queue::read(&path).map(|entries| (path, entries)))
                .transpose()
        })
        .await??;
        let Some((path, mut entries)) = next else {
            return Ok(());
        };
        let started = Instant::now();
        match recording.as_deref_mut() {
            Some(connection) => answered(store.apply_on(connection, entries)).await?,
            None => {
                entries.retain(|e| matches!(e, Entry::Price(_)));
                answered(store.apply(entries)).await?;
            }
        }
        histogram!("history_write_seconds").record(started.elapsed().as_secs_f64());
        gauge!("history_last_write_timestamp_seconds").set(Utc::now().timestamp() as f64);
        queue.remove(&path)?;
    }
}
