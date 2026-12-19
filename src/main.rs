use std::path::PathBuf;

use anyhow::Result;
use market_data::{
    config::Config,
    node::{Node, install_metrics},
};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let logs = tracing_subscriber::fmt().with_env_filter(filter);
    if std::env::var("LOG_FORMAT").is_ok_and(|f| f == "json") {
        logs.json().init();
    } else {
        logs.init();
    }

    let path = PathBuf::from(std::env::args().nth(1).unwrap_or_else(|| "config/sim.toml".into()));
    let node = Node::start(Config::load(&path)?, Some(path), install_metrics()?).await?;
    let mut terminate = signal(SignalKind::terminate())?;
    node.run_until(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    })
    .await
}
