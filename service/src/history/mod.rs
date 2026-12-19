//! Permanent price history: recording, repair and lookup.

mod lookup;
mod queue;
mod recorder;
mod repair;
mod role;
mod store;

use chrono::{DateTime, TimeDelta, Utc};

pub use lookup::{
    Doubt, GapState, GapView, HistoricIdr, History, HistoryError, Interval, Period, PeriodQuery,
    Point, PriceAt,
};
pub use queue::{Entry, Queue, SecondRecord};
pub use recorder::{Recorder, RecorderHandle};
pub use repair::Repairer;
pub use role::{CurrentRole, Role, STAND_BY_AFTER};
pub use store::{Detail, HistoryStore, MinuteRecord, Source, writer};

/// Start of the period of `step` containing `at`, counted from 1970 in UTC.
fn floor(at: DateTime<Utc>, step: TimeDelta) -> DateTime<Utc> {
    let step = step.num_seconds();
    let second = at.timestamp().div_euclid(step) * step;
    DateTime::from_timestamp(second, 0).unwrap_or(at)
}

fn ceil(at: DateTime<Utc>, step: TimeDelta) -> DateTime<Utc> {
    let start = floor(at, step);
    if start == at { at } else { start + step }
}

const SECOND: TimeDelta = TimeDelta::seconds(1);
const MINUTE: TimeDelta = TimeDelta::minutes(1);
const HOUR: TimeDelta = TimeDelta::hours(1);
const DAY: TimeDelta = TimeDelta::days(1);
