//! Simulated exchanges with random trading, for local development.
//!
//! Usage: `exchange-sim [address] [trades per second and market]`

use std::time::Duration;

use anyhow::{Context, Result};
use market_data::sim::Sim;
use rand::Rng;
use rust_decimal::Decimal;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:8091".into()).parse().context("invalid address")?;
    let rate: f64 = args.next().map_or(Ok(2.0), |r| r.parse()).context("invalid rate")?;
    anyhow::ensure!(rate > 0.0 && rate <= 1_000.0, "rate must be between 0 and 1000");

    let sim = Sim::start(addr).await?;
    println!("simulating indodax, binance, tokocrypto on http://{}", sim.addr);
    println!("inject a fault: curl -X POST http://{}/sim/indodax/silence (undo with /restore)", sim.addr);

    for exchange in ["indodax", "binance", "tokocrypto"] {
        for symbol in ["btcidr", "btcusdt", "usdtidr"] {
            let sim = sim.clone();
            tokio::spawn(async move {
                let start = sim.price(exchange, symbol);
                loop {
                    let pause = rand::rng().random_range(0.0..2.0 / rate);
                    tokio::time::sleep(Duration::from_secs_f64(pause)).await;
                    // Moves up to 0.5 % around the starting price.
                    let offset = Decimal::new(rand::rng().random_range(-50..=50), 4);
                    let digits = if symbol == "btcusdt" { 2 } else { 0 };
                    sim.trade(exchange, symbol, (start + start * offset).round_dp(digits));
                }
            });
        }
    }
    tokio::signal::ctrl_c().await?;
    Ok(())
}
