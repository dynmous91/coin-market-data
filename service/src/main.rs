use std::{env, path::PathBuf};

use anyhow::{Context, Result, bail};
use market_data::{
    app::{App, Databases},
    config::Config,
    contract, ops,
    telemetry::Logging,
};
use tokio::signal::unix::{SignalKind, signal};

const USAGE: &str = "usage: market-data [serve | migrate | openapi]";

#[tokio::main]
async fn main() -> Result<()> {
    let logging = Logging::start()?;

    match env::args().nth(1).as_deref() {
        None | Some("serve") => serve(&logging).await,
        Some("migrate") => migrate().await,
        Some("openapi") => {
            println!("{}", contract::openapi().to_pretty_json()?);
            Ok(())
        }
        Some(_) => bail!(USAGE),
    }
}

async fn migrate() -> Result<()> {
    let url = env::var("MIGRATION_DATABASE_URL").context("MIGRATION_DATABASE_URL is not set")?;
    let pool = sqlx::PgPool::connect(&url)
        .await
        .context("cannot connect to the database")?;
    sqlx::migrate!().run(&pool).await?;
    tracing::info!(event = "database.migrated", "the database is up to date");
    Ok(())
}

async fn serve(logging: &Logging) -> Result<()> {
    let path = env::var_os("CONFIG_FILE")
        .map_or_else(|| PathBuf::from("config/default.toml"), PathBuf::from);
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("cannot read {}", path.display()))?;
    let config = Config::parse(&text)?;
    let read = |name| env::var(name).ok().filter(|v: &String| !v.is_empty());
    let databases = Databases {
        recorder: read("RECORDER_DATABASE_URL"),
        history: read("HISTORY_DATABASE_URL"),
    };
    let metrics = ops::install_metrics()?;
    logging.report_dropped_lines();
    let mut app = App::start(config, databases, Some(metrics)).await?;

    let mut terminate = signal(SignalKind::terminate())?;
    let failed = tokio::select! {
        result = tokio::signal::ctrl_c() => { result?; false }
        _ = terminate.recv() => false,
        () = app.failed() => true,
    };
    let reason = if failed { "part_failed" } else { "requested" };
    tracing::info!(event = "service.stopping", reason, "stopping");
    app.stop().await;
    if failed {
        bail!("stopped because a part of the service failed");
    }
    Ok(())
}
