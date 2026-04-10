mod alerts;
mod config;
mod features;
mod models;
mod scorer;
mod wallet;
mod ws;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;

use config::AppConfig;
use ws::WsListener;

#[tokio::main]
async fn main() -> Result<()> {
    let config = AppConfig::parse();

    let filter = EnvFilter::try_new(&config.log_level)
        .unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    tracing::info!(
        threshold = config.threshold,
        markets = config.markets,
        "Starting Polymarket Whale Monitor"
    );

    let listener = WsListener::new(config);
    listener.run().await?;

    Ok(())
}
