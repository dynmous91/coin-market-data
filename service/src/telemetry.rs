//! Log output. Every event has a stable `event` name; docs/OPERATIONS.md explains them.

use std::{env, io, time::Duration};

use anyhow::{Result, bail};
use metrics::counter;
use tokio::time::{Instant, sleep};
use tracing::Subscriber;
use tracing_appender::non_blocking::{ErrorCounter, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::{EnvFilter, fmt::MakeWriter};

/// Lines kept while the terminal or collector does not read. Later ones are dropped and counted.
const BUFFERED_LINES: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    /// For people.
    Text,
    /// One JSON object per line, for tools.
    Json,
}

impl LogFormat {
    fn parse(value: Option<&str>) -> Result<Self> {
        match value {
            None | Some("" | "text") => Ok(Self::Text),
            Some("json") => Ok(Self::Json),
            Some(other) => bail!("LOG_FORMAT must be text or json, not {other:?}"),
        }
    }
}

/// Keep this until the process ends; dropping it writes the last lines.
pub struct Logging {
    _guard: WorkerGuard,
    dropped: ErrorCounter,
}

impl Logging {
    /// Logs to standard output as `LOG_FORMAT` and `RUST_LOG` say.
    pub fn start() -> Result<Self> {
        let format = LogFormat::parse(env::var("LOG_FORMAT").ok().as_deref())?;
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        // A paused terminal or stuck collector must never hold up live prices.
        let (writer, guard) = NonBlockingBuilder::default()
            .lossy(true)
            .buffered_lines_limit(BUFFERED_LINES)
            .finish(io::stdout());
        let dropped = writer.error_counter();
        tracing::subscriber::set_global_default(subscriber(format, filter, writer))?;
        Ok(Self {
            _guard: guard,
            dropped,
        })
    }

    /// Publishes how many lines were dropped, for as long as the service runs.
    pub fn report_dropped_lines(&self) {
        let dropped = self.dropped.clone();
        tokio::spawn(async move {
            loop {
                counter!("log_lines_dropped_total").absolute(dropped.dropped_lines() as u64);
                sleep(Duration::from_secs(5)).await;
            }
        });
    }
}

pub fn subscriber<W>(
    format: LogFormat,
    filter: EnvFilter,
    writer: W,
) -> Box<dyn Subscriber + Send + Sync>
where
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    let output = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer);
    match format {
        LogFormat::Text => Box::new(output.finish()),
        LogFormat::Json => Box::new(
            output
                .json()
                .flatten_event(true)
                .with_span_list(false)
                .finish(),
        ),
    }
}

pub fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

/// Lets an event that can repeat very fast be logged once per period.
pub struct Throttle {
    period: Duration,
    next: Option<Instant>,
    suppressed: u64,
}

impl Throttle {
    pub fn new(period: Duration) -> Self {
        Self {
            period,
            next: None,
            suppressed: 0,
        }
    }

    /// `Some` if the event may be logged now, with how many were not logged since the last one.
    pub fn admit(&mut self, now: Instant) -> Option<u64> {
        if self.next.is_some_and(|next| now < next) {
            self.suppressed += 1;
            return None;
        }
        self.next = Some(now + self.period);
        Some(std::mem::take(&mut self.suppressed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_event_is_logged_once_per_period_and_counted() {
        let start = Instant::now();
        let mut throttle = Throttle::new(Duration::from_secs(10));
        assert_eq!(throttle.admit(start), Some(0));
        for i in 1..=500 {
            assert_eq!(throttle.admit(start + Duration::from_millis(i)), None);
        }
        assert_eq!(throttle.admit(start + Duration::from_secs(10)), Some(500));
        assert_eq!(throttle.admit(start + Duration::from_secs(20)), Some(0));
    }

    #[test]
    fn an_unknown_log_format_is_refused() {
        assert_eq!(LogFormat::parse(None).unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::parse(Some("json")).unwrap(), LogFormat::Json);
        assert!(LogFormat::parse(Some("jsno")).is_err());
    }
}
