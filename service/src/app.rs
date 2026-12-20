//! Wires the parts together and runs them until cancelled.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::Utc;
use metrics_exporter_prometheus::PrometheusHandle;
use sqlx::postgres::PgPoolOptions;
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::{JoinError, JoinHandle, JoinSet},
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

use crate::{
    config::Config,
    feeds::{self, ExchangeApi},
    history::{
        CurrentRole, History, HistoryStore, Queue, Recorder, RecorderHandle, Repairer, writer,
    },
    live::{self, ApiState, Peer, Publisher, SlowViewerListener, StreamLimits},
    market::{Catalog, Market},
    ops::{self, OpsState},
    telemetry::{identity, millis},
};

const SHUTDOWN_LIMIT: Duration = Duration::from_secs(8);
const RECORDER_CONNECTIONS: u32 = 4;

/// Database addresses. They contain passwords, so they never appear in configuration files.
#[derive(Clone, Default)]
pub struct Databases {
    pub recorder: Option<String>,
    pub history: Option<String>,
}

pub struct App {
    pub public_addr: SocketAddr,
    pub private_addr: SocketAddr,
    cancel: CancellationToken,
    /// Everything that produces or serves data.
    tasks: JoinSet<()>,
    recorder: Option<JoinHandle<()>>,
    writer: Option<JoinHandle<()>>,
    stop_writing: CancellationToken,
}

impl App {
    pub async fn start(
        config: Config,
        databases: Databases,
        metrics: Option<PrometheusHandle>,
    ) -> Result<Self> {
        // Fails only if a provider is already installed, which is equally fine.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let cancel = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let catalog = Arc::new(Catalog::from_config(&config));
        let http = reqwest::Client::builder()
            .user_agent(concat!("market-data/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(config.feeds.rest_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let apis: Vec<Arc<ExchangeApi>> = config
            .exchanges
            .iter()
            .map(|e| Arc::new(ExchangeApi::new(e, http.clone())))
            .collect();

        let public = TcpListener::bind(config.server.public_addr)
            .await
            .context("cannot open the public port")?;
        let private = TcpListener::bind(config.server.private_addr)
            .await
            .context("cannot open the private port")?;
        let (public_addr, private_addr) = (public.local_addr()?, private.local_addr()?);

        let (status_log, statuses) = mpsc::unbounded_channel();
        let market = Arc::new(Market::new(
            catalog.clone(),
            config.market.clone(),
            config.feeds.silence_timeout,
            status_log,
            Utc::now(),
        ));

        let mut queue = None;
        let mut recorder = None;
        let mut writing = None;
        let role = CurrentRole::default();
        // Writing stops last, after the recorder has queued its final records.
        let stop_writing = CancellationToken::new();
        let handle =
            if let Some(url) = &databases.recorder {
                let dir = &config.recording.queue_dir;
                let opened = Arc::new(
                    Queue::open(dir, config.recording.queue_max_bytes)
                        .with_context(|| format!("cannot open the queue in {}", dir.display()))?,
                );
                // Connects on first use, so a database outage does not stop live prices.
                let pool = PgPoolOptions::new()
                    .max_connections(RECORDER_CONNECTIONS)
                    .acquire_timeout(Duration::from_secs(5))
                    .connect_lazy(url)
                    .context("RECORDER_DATABASE_URL is not valid")?;
                let store = HistoryStore::new(pool, catalog.clone());
                let close_after = config.recording.close_after;
                let (handle, task) = Recorder::new(catalog.clone(), close_after, role.clone())
                    .spawn(opened.clone(), statuses, cancel.clone());
                recorder = Some(task);

                let names = config.exchanges.iter().map(|e| e.id.clone());
                let repairer = Repairer::new(
                    store.clone(),
                    names.zip(apis.iter().cloned()).collect(),
                    config.recording.repair_interval,
                    role.clone(),
                );
                tasks.spawn(repairer.run(cancel.clone()));
                let task = tokio::spawn(writer(
                    store,
                    opened.clone(),
                    role.clone(),
                    stop_writing.clone(),
                ));
                writing = Some(task);
                queue = Some(opened);
                handle
            } else {
                tracing::warn!(
                    event = "recording.disabled",
                    "RECORDER_DATABASE_URL is not set; prices are not being recorded"
                );
                RecorderHandle::disabled()
            };
        let history = databases
            .history
            .as_deref()
            .map(|url| History::pool(url, &config.history))
            .transpose()
            .context("HISTORY_DATABASE_URL is not valid")?
            .map(|pool| History::new(pool, catalog.clone(), config.market.max_rate_age));

        if history.is_none() {
            tracing::warn!(
                event = "history.disabled",
                "HISTORY_DATABASE_URL is not set; history requests are refused"
            );
        }
        let (recording, serves_history) = (queue.is_some(), history.is_some());

        feeds::spawn_all(&mut tasks, &config, &apis, &market, &handle, &cancel);

        let publisher = Publisher::new(market.clone(), config.market.publish_interval);
        let streams = StreamLimits::new(
            config.server.max_streams,
            config.server.max_streams_per_address,
        );
        let api = live::router(
            ApiState::new(
                &config,
                catalog,
                publisher.subscribe(),
                history,
                streams.clone(),
                cancel.clone(),
            ),
            &config,
        );
        tasks.spawn(publisher.run(cancel.clone()));

        let ready = Arc::new(AtomicBool::new(false));
        let operations = ops::router(OpsState {
            market,
            streams,
            queue,
            role,
            metrics: metrics.clone(),
            ready: ready.clone(),
            started_at: Utc::now(),
        });
        let public = SlowViewerListener::new(public, config.server.slow_viewer_timeout);
        let stop = cancel.clone();
        tasks.spawn(async move {
            let service = api.into_make_service_with_connect_info::<Peer>();
            let served = axum::serve(public, service)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await;
            if let Err(error) = served {
                tracing::error!(event = "http.server.failed", port = "public", %error, "public server stopped");
            }
        });
        let stop = cancel.clone();
        tasks.spawn(async move {
            let served = axum::serve(private, operations)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await;
            if let Err(error) = served {
                tracing::error!(event = "http.server.failed", port = "private", %error, "private server stopped");
            }
        });
        if let Some(metrics) = metrics {
            let stop = cancel.clone();
            tasks.spawn(async move {
                // Keeps histogram memory bounded between scrapes.
                while timeout(Duration::from_secs(5), stop.cancelled())
                    .await
                    .is_err()
                {
                    metrics.run_upkeep();
                }
            });
        }
        ready.store(true, Ordering::Relaxed);
        tracing::info!(
            event = "service.started",
            version = identity().version,
            revision = identity().revision,
            pid = std::process::id(),
            %public_addr,
            %private_addr,
            recording,
            history = serves_history,
            "started"
        );
        Ok(Self {
            public_addr,
            private_addr,
            cancel,
            tasks,
            recorder,
            writer: writing,
            stop_writing,
        })
    }

    /// Resolves if any part stops unexpectedly. Restarting is safer than running without it.
    pub async fn failed(&mut self) {
        loop {
            let result = tokio::select! {
                Some(result) = self.tasks.join_next() => result,
                result = ended(&mut self.recorder) => {
                    self.recorder = None;
                    result
                }
                result = ended(&mut self.writer) => {
                    self.writer = None;
                    result
                }
            };
            if self.cancel.is_cancelled() {
                continue;
            }
            match result {
                Ok(()) => {
                    tracing::error!(
                        event = "service.part_failed",
                        "a part of the service stopped"
                    );
                }
                Err(error) => {
                    tracing::error!(event = "service.part_failed", %error, "a part of the service crashed");
                }
            }
            return;
        }
    }

    /// Closes streams, queues the last records and stores them if the database answers.
    pub async fn stop(mut self) {
        let started = Instant::now();
        self.cancel.cancel();
        let finish = async {
            if let Some(recorder) = self.recorder.take() {
                let _ = recorder.await;
            }
            self.stop_writing.cancel();
            if let Some(writer) = self.writer.take() {
                let _ = writer.await;
            }
            while self.tasks.join_next().await.is_some() {}
        };
        if timeout(SHUTDOWN_LIMIT, finish).await.is_err() {
            tracing::warn!(
                event = "service.stop_incomplete",
                "some connections did not close in time"
            );
        }
        tracing::info!(
            event = "service.stopped",
            duration_ms = millis(started.elapsed()),
            "stopped"
        );
    }
}

/// Waits for a task to end; forever if there is none.
async fn ended(task: &mut Option<JoinHandle<()>>) -> Result<(), JoinError> {
    match task {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    async fn app() -> App {
        let mut config = Config::parse(include_str!("../config/default.toml")).unwrap();
        config.server.public_addr = "127.0.0.1:0".parse().unwrap();
        config.server.private_addr = "127.0.0.1:0".parse().unwrap();
        config.server.static_dir = None;
        config.exchanges.clear();
        App::start(config, Databases::default(), None)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_crashed_recorder_or_writer_is_noticed() {
        let mut healthy = app().await;
        let wait = Duration::from_millis(300);
        assert!(timeout(wait, healthy.failed()).await.is_err());
        healthy.recorder = Some(tokio::spawn(async { panic!("crash on purpose") }));
        assert!(timeout(wait, healthy.failed()).await.is_ok());
        healthy.writer = Some(tokio::spawn(async {}));
        assert!(timeout(wait, healthy.failed()).await.is_ok());
        healthy.stop().await;
    }
}
