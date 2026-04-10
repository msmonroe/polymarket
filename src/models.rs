use serde::{Deserialize, Serialize};

/// Normalised trade struct — populated from `last_trade_price` WS events.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Trade {
    pub event_type: String,
    /// Token ID (asset_id from WS event)
    pub market: String,
    pub outcome: Option<String>,
    pub price: f64,
    pub size: f64,
    pub side: String,
    /// Unix seconds
    pub timestamp: u64,
    pub trader_address: Option<String>,
    /// transaction_hash used as dedup key
    pub id: Option<String>,
}

/// Raw `last_trade_price` message from the Polymarket CLOB WebSocket.
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct LastTradePriceEvent {
    pub asset_id: String,
    pub event_type: String,
    pub market: String,
    pub price: String,
    pub side: String,
    pub size: String,
    /// Millisecond timestamp as a string
    pub timestamp: String,
    pub transaction_hash: String,
    pub fee_rate_bps: Option<String>,
}

impl From<LastTradePriceEvent> for Trade {
    fn from(e: LastTradePriceEvent) -> Self {
        let price = e.price.parse::<f64>().unwrap_or(0.0);
        let size = e.size.parse::<f64>().unwrap_or(0.0);
        let timestamp_ms = e.timestamp.parse::<u64>().unwrap_or(0);
        Self {
            event_type: e.event_type,
            market: e.asset_id,
            outcome: None,
            price,
            size,
            side: e.side,
            timestamp: timestamp_ms / 1000,
            trader_address: None,
            id: Some(e.transaction_hash),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiMarket {
    pub question: Option<String>,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    pub volume24hr: Option<f64>,
    pub end_date_iso: Option<String>,
    /// JSON-encoded array of token IDs e.g. "[\"abc\", \"def\"]"
    pub clob_token_ids: Option<String>,
    /// JSON-encoded array of outcome labels e.g. "[\"Yes\", \"No\"]"
    pub outcomes: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MarketInfo {
    pub token_id: String,
    pub question: String,
    pub outcome: String,
    pub volume_24h: f64,
    pub end_date_iso: Option<String>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct TradeFeatures {
    pub notional_usdc: f64,
    pub price: f64,
    pub side_buy: f64,
    pub trade_pct_of_volume: f64,
    pub price_impact: f64,
    pub bid_ask_imbalance: f64,
    pub time_to_resolution_days: f64,
    pub trades_last_5min: f64,
    pub price_velocity: f64,
    pub trader_win_rate: f64,
    pub trader_trade_count: f64,
}

#[derive(Debug, Clone)]
pub struct WhaleAlert {
    pub trade: Trade,
    pub market_question: String,
    pub outcome: String,
    pub features: TradeFeatures,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscordEmbed {
    pub title: String,
    pub description: String,
    pub color: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscordWebhookPayload {
    pub username: String,
    pub embeds: Vec<DiscordEmbed>,
}
