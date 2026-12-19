//! Wires one market node together and controls its lifecycle.

use std::{future::Future, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow};
use chrono::Utc;
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{mpsc, watch},
    task::JoinSet,
    time::{Instant, sleep},
};
use tokio_util::sync::CancellationToken;

use crate::{
    api::{
        auth::Authenticator,
        limits::StreamLimits,
        ops::{self, OpsApi},
        public::{self, PublicApi},
        server,
    },
    config::{Config, Tunables},
    delivery,
    exchange::Feed,
    state::{Core, FEED_QUEUE, StateTask},
};

/// Connections beyond the stream limit, for REST calls and refusals.
const SPARE_CONNECTIONS: usize = 1_000;
const LISTEN_BACKLOG: u32 = 4_096;
/// Kernel send buffer per customer connection. Bounds the memory a stalled
/// client can hold outside this process, and makes the write timeout start
/// soon after it stalls instead of after ~128 KB. It must hold a snapshot
/// (about 5 KB).
const SEND_BUFFER: u32 = 16 * 1024;
const RELOAD_POLL: Duration = Duration::from_secs(2);

pub struct Node {
    pub public_addr: SocketAddr,
    pub ops_addr: SocketAddr,
    tasks: JoinSet<&'static str>,
    drain: CancellationToken,
    ready: watch::Sender<bool>,
    limits: Arc<StreamLimits>,
    drain_deadline: Duration,
}

/// Installs the process-wide metrics recorder. Call once.
pub fn install_metrics() -> Result<PrometheusHandle> {
    const BUCKETS: &[f64] = &[0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0];
    let recorder = PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Suffix("_seconds".into()), BUCKETS)?
        .install_recorder()?;
    // Exists from the start, so "0" is distinguishable from "not measured".
    metrics::counter!("freshness_violation_total").absolute(0);
    Ok(recorder)
}

impl Node {
    /// `config_path` enables reloading of tunable settings when it changes.
    pub async fn start(config: Config, config_path: Option<PathBuf>, metrics: PrometheusHandle) -> Result<Self> {
        config.validate()?;
        let auth = Authenticator::from_config(&config.auth)?;
        let markets = config.markets();
        let names: Vec<_> = config.exchanges.iter().map(|e| (e.id.clone(), e.name.clone())).collect();
        let core = Core::new(config.node_id.clone(), markets.clone(), &names, config.tunables(), Utc::now());

        let public_listener = listen(config.server.public_addr, Some(SEND_BUFFER))?;
        let ops_listener = listen(config.server.ops_addr, None)?;
        let (public_addr, ops_addr) = (public_listener.local_addr()?, ops_listener.local_addr()?);

        let (feed_tx, feed_rx) = mpsc::channel(FEED_QUEUE);
        let (query_tx, query_rx) = mpsc::channel(16);
        let (view_tx, view_rx) = watch::channel(Arc::new(core.view()));
        let (tunables_tx, tunables_rx) = watch::channel(config.tunables());
        let ready = watch::channel(false).0;
        let drain = CancellationToken::new();
        let limits = StreamLimits::new(config.server.max_streams, config.server.max_streams_per_user);
        let (conflator, hub) = delivery::channel(view_rx.clone(), tunables_rx.clone(), config.delivery.lag_capacity);

        let feeds = config
            .exchanges
            .iter()
            .enumerate()
            .map(|(i, e)| Feed::new(e.clone(), i, &markets, feed_tx.clone(), view_rx.clone()).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;
        let public = public::router(PublicApi {
            hub: hub.clone(),
            markets: markets.clone(),
            auth,
            limits: limits.clone(),
            allowed_origins: config.server.allowed_origins.clone(),
            heartbeat_interval: config.delivery.heartbeat_interval,
            reconnect_spread: config.server.reconnect_spread,
            drain: drain.clone(),
        })?;
        let ops = ops::router(OpsApi {
            node_id: config.node_id.clone(),
            state: query_tx,
            feeds: feeds.clone(),
            ready: ready.subscribe(),
            metrics: metrics.clone(),
        });

        let mut tasks = JoinSet::new();
        let state = StateTask {
            core,
            feed: feed_rx,
            queries: query_rx,
            tunables: tunables_rx,
            view: view_tx,
            evaluation_interval: config.freshness.evaluation_interval,
        };
        spawn(&mut tasks, "state", state.run());
        spawn(&mut tasks, "delivery", conflator.run());
        for feed in feeds {
            spawn(&mut tasks, "ingest", feed.run());
        }
        let connections = config.server.max_streams + SPARE_CONNECTIONS;
        let write_timeout = config.delivery.write_timeout;
        // Accepting stops with the drain; open streams finish on their own.
        let stop = drain.clone();
        spawn(&mut tasks, "public API", async move {
            server::serve(public_listener, public, write_timeout, connections, stop.clone()).await;
            std::future::pending().await
        });
        spawn(&mut tasks, "ops API", async move {
            if let Err(error) = axum::serve(ops_listener, ops).await {
                tracing::error!(%error, "ops listener failed");
            }
        });
        spawn(&mut tasks, "readiness", report_ready(hub.clone(), config.server.ready_after, ready.clone()));
        spawn(&mut tasks, "maintenance", async move {
            loop {
                sleep(Duration::from_secs(5)).await;
                metrics.run_upkeep();
            }
        });
        let drain_deadline = config.server.drain_deadline;
        spawn(&mut tasks, "config reload", reload(config, config_path, tunables_tx));

        tracing::info!(%public_addr, %ops_addr, "market node started");
        Ok(Self { public_addr, ops_addr, tasks, drain, ready, limits, drain_deadline })
    }

    /// Runs until `shutdown` resolves, then drains. Any internal task ending
    /// early is an error: the process should restart rather than serve a view
    /// nobody is keeping fresh.
    pub async fn run_until(mut self, shutdown: impl Future<Output = ()>) -> Result<()> {
        tokio::select! {
            ended = self.tasks.join_next() => {
                return Err(match ended {
                    Some(Ok(name)) => anyhow!("{name} task stopped unexpectedly"),
                    Some(Err(error)) => anyhow!("internal task failed: {error}"),
                    None => anyhow!("no tasks"),
                });
            }
            () = shutdown => {}
        }
        self.ready.send_replace(false);
        tracing::info!(streams = self.limits.total(), "draining");
        self.drain.cancel();
        let deadline = Instant::now() + self.drain_deadline;
        while self.limits.total() > 0 && Instant::now() < deadline {
            sleep(Duration::from_millis(50)).await;
        }
        tracing::info!(abandoned_streams = self.limits.total(), "stopped");
        Ok(())
    }
}

fn spawn(tasks: &mut JoinSet<&'static str>, name: &'static str, task: impl Future<Output = ()> + Send + 'static) {
    tasks.spawn(async move {
        task.await;
        name
    });
}

/// Accepted connections inherit `send_buffer` from the listener.
fn listen(addr: SocketAddr, send_buffer: Option<u32>) -> Result<TcpListener> {
    let socket = if addr.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
    socket.set_reuseaddr(true)?;
    if let Some(bytes) = send_buffer {
        socket.set_send_buffer_size(bytes)?;
    }
    socket.bind(addr).with_context(|| format!("cannot bind {addr}"))?;
    Ok(socket.listen(LISTEN_BACKLOG)?)
}

async fn report_ready(hub: delivery::Hub, limit: Duration, ready: watch::Sender<bool>) {
    let complete = tokio::time::timeout(limit, hub.complete()).await.is_ok();
    tracing::info!(complete, "ready");
    ready.send_replace(true);
    std::future::pending().await
}

async fn reload(mut config: Config, path: Option<PathBuf>, tunables: watch::Sender<Tunables>) {
    let Some(path) = path else { return std::future::pending().await };
    let modified = |p: &PathBuf| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    let mut last = modified(&path);
    loop {
        sleep(RELOAD_POLL).await;
        let now = modified(&path);
        if now.is_none() || now == last {
            continue;
        }
        last = now;
        match Config::load(&path) {
            Ok(new) if new == config => {}
            Ok(new) if config.reloadable_to(&new) => {
                tracing::info!("configuration reloaded");
                tunables.send_replace(new.tunables());
                config = new;
            }
            Ok(_) => tracing::warn!("configuration change needs a restart; keeping the running settings"),
            Err(error) => tracing::warn!(error = format!("{error:#}"), "configuration rejected"),
        }
    }
}
