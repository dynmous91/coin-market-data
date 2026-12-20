//! Who this copy of the service is, and its log output. Every event has a stable `event` name;
//! docs/OPERATIONS.md explains them.

use std::{
    env, io,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::{Result, bail};
use metrics::counter;
use tokio::time::{Instant, sleep};
use tracing::Subscriber;
use tracing_appender::{
    non_blocking::{ErrorCounter, NonBlocking, NonBlockingBuilder, WorkerGuard},
    rolling::{RollingFileAppender, Rotation},
};
use tracing_subscriber::{EnvFilter, Layer, Registry, fmt::MakeWriter, layer::SubscriberExt};

/// Lines kept while the terminal or collector does not read. Later ones are dropped and counted.
const BUFFERED_LINES: usize = 10_000;
/// One log file a day; older ones are deleted.
const LOG_FILES: usize = 14;

/// What tells this copy apart in logs and metrics. The image and the scripts set the variables.
pub struct Identity {
    pub service: &'static str,
    pub version: &'static str,
    /// The commit this copy was built from. Read when it runs, so that a new commit alone does
    /// not cause the service to be compiled again.
    pub revision: String,
    pub environment: String,
    /// The container's or machine's name, and the process number.
    pub instance: String,
}

pub fn identity() -> &'static Identity {
    static IDENTITY: OnceLock<Identity> = OnceLock::new();
    let read = |name, default: &str| {
        let value = env::var(name).ok().filter(|v| !v.is_empty());
        value.unwrap_or_else(|| default.into())
    };
    IDENTITY.get_or_init(|| Identity {
        service: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
        revision: read("GIT_REVISION", "unknown"),
        environment: read("DEPLOYMENT_ENVIRONMENT", "unknown"),
        instance: format!("{}:{}", read("HOSTNAME", "host"), std::process::id()),
    })
}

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
    _guards: Vec<WorkerGuard>,
    dropped: Vec<ErrorCounter>,
}

impl Logging {
    /// Logs to standard output as `LOG_FORMAT` and `RUST_LOG` say, and as JSON to a file a day in
    /// `LOG_DIR` if that is set.
    pub fn start() -> Result<Self> {
        let format = LogFormat::parse(env::var("LOG_FORMAT").ok().as_deref())?;
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        let mut logging = Self {
            _guards: Vec::new(),
            dropped: Vec::new(),
        };
        let mut outputs = vec![output(format, logging.unhurried(io::stdout()))];
        let dir = env::var_os("LOG_DIR")
            .filter(|d| !d.is_empty())
            .map(PathBuf::from);
        let file = dir.as_ref().map(|dir| {
            RollingFileAppender::builder()
                .rotation(Rotation::DAILY)
                .filename_prefix("service")
                .filename_suffix("jsonl")
                .max_log_files(LOG_FILES)
                .build(dir)
        });
        let mut unusable = None;
        match file {
            Some(Ok(file)) => outputs.push(output(LogFormat::Json, logging.unhurried(file))),
            Some(Err(error)) => unusable = Some(error),
            None => {}
        }
        tracing::subscriber::set_global_default(subscriber(filter, outputs))?;
        // Live prices matter more than a stored log.
        if let Some(error) = unusable {
            tracing::warn!(event = "log.file_failed", %error, "cannot write to LOG_DIR; logging to standard output only");
        }
        Ok(logging)
    }

    /// A paused terminal or full disk must never hold up live prices.
    fn unhurried(&mut self, writer: impl io::Write + Send + 'static) -> NonBlocking {
        let (writer, guard) = NonBlockingBuilder::default()
            .lossy(true)
            .buffered_lines_limit(BUFFERED_LINES)
            .finish(writer);
        self._guards.push(guard);
        self.dropped.push(writer.error_counter());
        writer
    }

    /// Publishes how many lines were dropped, for as long as the service runs.
    pub fn report_dropped_lines(&self) {
        let dropped = self.dropped.clone();
        tokio::spawn(async move {
            loop {
                let lines: usize = dropped.iter().map(ErrorCounter::dropped_lines).sum();
                counter!("log_lines_dropped_total").absolute(lines as u64);
                sleep(Duration::from_secs(5)).await;
            }
        });
    }
}

pub type Output = Box<dyn Layer<Registry> + Send + Sync>;

pub fn subscriber(filter: EnvFilter, outputs: Vec<Output>) -> impl Subscriber + Send + Sync {
    tracing_subscriber::registry().with(outputs).with(filter)
}

pub fn output<W>(format: LogFormat, writer: W) -> Output
where
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    let layer = tracing_subscriber::fmt::layer();
    match format {
        LogFormat::Text => layer.with_writer(writer).boxed(),
        LogFormat::Json => layer
            .json()
            .flatten_event(true)
            .with_span_list(false)
            .with_writer(Identified::new(writer))
            .boxed(),
    }
}

/// Begins every JSON line with this copy's identity, under the names that OpenTelemetry uses, so
/// that lines from several copies and versions can be told apart wherever they are stored.
struct Identified<W> {
    writer: W,
    start: Arc<str>,
}

impl<W> Identified<W> {
    fn new(writer: W) -> Self {
        let identity = identity();
        let fields = serde_json::json!({
            "service.name": identity.service,
            "service.version": identity.version,
            "service.instance.id": identity.instance,
            "deployment.environment.name": identity.environment,
        });
        let mut start = fields.to_string();
        start.pop();
        start.push(',');
        Self {
            writer,
            start: start.into(),
        }
    }
}

impl<'w, W: MakeWriter<'w>> MakeWriter<'w> for Identified<W> {
    type Writer = IdentifiedLine<W::Writer>;

    fn make_writer(&'w self) -> Self::Writer {
        IdentifiedLine {
            writer: self.writer.make_writer(),
            start: self.start.clone(),
        }
    }
}

struct IdentifiedLine<W> {
    writer: W,
    start: Arc<str>,
}

impl<W: io::Write> io::Write for IdentifiedLine<W> {
    /// Receives one whole line, and passes it on as one.
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        match line.strip_prefix(b"{") {
            Some(rest) => self
                .writer
                .write_all(&[self.start.as_bytes(), rest].concat())?,
            None => self.writer.write_all(line)?,
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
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
