use clap::Parser;

#[derive(Parser, Debug, Clone)]
#[command(name = "polymarket-whale-monitor")]
#[command(about = "Real-time Polymarket whale trade detector")]
pub struct AppConfig {
    /// Minimum composite signal score to emit an alert (0.0–1.0)
    #[arg(long, default_value_t = 0.65)]
    pub threshold: f64,

    /// Maximum number of active markets to monitor
    #[arg(long, default_value_t = 50)]
    pub markets: usize,

    /// Seconds after trade to evaluate win/loss outcome
    #[arg(long, default_value_t = 3600)]
    pub eval_window: u64,

    /// SQLite database file path
    #[arg(long, default_value = "whale.db")]
    pub db_path: String,

    /// Discord webhook URL for alert delivery
    #[arg(long)]
    pub discord_url: Option<String>,

    /// Tracing log level (trace/debug/info/warn/error)
    #[arg(long, default_value = "info")]
    pub log_level: String,

    /// EMA alpha for price velocity calculation
    #[arg(long, default_value_t = 0.1)]
    pub ema_alpha: f64,
}
