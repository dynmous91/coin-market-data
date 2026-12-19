//! Makes sure that only one running copy of the service records prices.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use metrics::gauge;
use serde::Serialize;
use sqlx::{ConnectOptions, Connection, PgConnection, PgPool};
use utoipa::ToSchema;

/// Held for as long as one database connection lives. PostgreSQL releases it when the holder
/// stops, crashes or disappears, and then another copy takes over.
const RECORDING_LOCK: i64 = 0x434a_5245;
/// Another copy must hold the lock this long before this one stops queueing. It bridges
/// restarts with overlapping copies and short database outages without leaving a gap.
pub const STAND_BY_AFTER: Duration = Duration::from_secs(30);

/// What this copy does with prices. `waiting`: undecided, for example because the database is
/// unreachable; prices are queued. `recording`: it writes the history. `standby`: another copy does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = RecordingRole)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum Role {
    /// Not decided, for example because the database is unreachable. Prices are queued.
    Waiting,
    /// This copy writes the history.
    Recording,
    /// Another copy writes the history.
    Standby,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Recording => "recording",
            Self::Standby => "standby",
        }
    }
}

/// The current role, decided by the writer and followed by the recorder and repairer.
#[derive(Clone, Default)]
pub struct CurrentRole(Arc<AtomicU8>);

impl CurrentRole {
    pub fn get(&self) -> Role {
        match self.0.load(Ordering::Relaxed) {
            n if n == Role::Recording as u8 => Role::Recording,
            n if n == Role::Standby as u8 => Role::Standby,
            _ => Role::Waiting,
        }
    }

    pub(super) fn set(&self, role: Role) {
        let before = self.0.swap(role as u8, Ordering::Relaxed);
        if before != role as u8 {
            tracing::info!(
                event = "recording.role.changed",
                role = role.as_str(),
                "recording role changed"
            );
        }
        gauge!("recorder_active").set(f64::from(u8::from(role == Role::Recording)));
    }
}

/// Opens a connection and tries to take the lock on it. History is written through this same
/// connection, so a copy that lost the lock without noticing cannot write any more.
pub(super) async fn claim(pool: &PgPool) -> sqlx::Result<Option<PgConnection>> {
    let options = pool.connect_options();
    let mut connection = options
        .as_ref()
        .clone()
        .application_name("market-recorder")
        // A holder whose machine vanished is noticed within about 25 s.
        .options([
            ("tcp_keepalives_idle", "10"),
            ("tcp_keepalives_interval", "5"),
            ("tcp_keepalives_count", "3"),
        ])
        .connect()
        .await?;
    let (claimed,): (bool,) = sqlx::query_as("SELECT pg_try_advisory_lock($1)")
        .bind(RECORDING_LOCK)
        .fetch_one(&mut connection)
        .await?;
    if claimed {
        return Ok(Some(connection));
    }
    connection.close().await?;
    Ok(None)
}
