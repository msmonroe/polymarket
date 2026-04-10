use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

use crate::alerts::{emit_alert, emit_discord};
use crate::config::AppConfig;
use crate::features::FeatureBuilder;
use crate::models::{ApiMarket, LastTradePriceEvent, MarketInfo, Trade, WhaleAlert};
use crate::scorer::OnlineSignalScorer;
use crate::wallet::WalletStore;

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const GAMMA_API: &str = "https://gamma-api.polymarket.com/markets";
const TOKENS_PER_CONNECTION: usize = 10;
const MARKET_REFRESH_SECS: u64 = 1800; // 30 minutes

/// Deferred win/loss evaluation entry
#[derive(Debug, Clone)]
struct PendingEval {
    pub trader_address: String,
    pub price_at_trade: f64,
    pub size: f64,
    pub direction_sign: f64, // +1 BUY, -1 SELL
    pub token_id: String,
    pub eval_at: u64, // unix timestamp
}

pub struct WsListener {
    config: AppConfig,
    scorer: Arc<Mutex<OnlineSignalScorer>>,
    wallet_store: Arc<Mutex<WalletStore>>,
    feature_builder: Arc<Mutex<FeatureBuilder>>,
    seen_trades: Arc<Mutex<HashSet<String>>>,
    price_cache: Arc<Mutex<HashMap<String, f64>>>,
    pending_evals: Arc<Mutex<Vec<PendingEval>>>,
}

impl WsListener {
    pub fn new(config: AppConfig) -> Self {
        let ema_alpha = config.ema_alpha;
        let db_path = config.db_path.clone();
        Self {
            config,
            scorer: Arc::new(Mutex::new(OnlineSignalScorer::new())),
            wallet_store: Arc::new(Mutex::new(WalletStore::new(db_path))),
            feature_builder: Arc::new(Mutex::new(FeatureBuilder::new(ema_alpha))),
            seen_trades: Arc::new(Mutex::new(HashSet::new())),
            price_cache: Arc::new(Mutex::new(HashMap::new())),
            pending_evals: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub async fn run(&self) -> Result<()> {
        // Load wallet reputation from DB
        {
            let mut ws = self.wallet_store.lock().await;
            if let Err(e) = ws.load_from_db() {
                warn!(error = %e, "Failed to load wallet reputation from DB, starting fresh");
            }
        }

        // Spawn deferred evaluation background task
        let pending_evals = Arc::clone(&self.pending_evals);
        let wallet_store = Arc::clone(&self.wallet_store);
        let price_cache = Arc::clone(&self.price_cache);
        let db_path = self.config.db_path.clone();
        tokio::spawn(async move {
            Self::eval_loop(pending_evals, wallet_store, price_cache, db_path).await;
        });

        // Market refresh loop (runs market fetching + WS connections)
        loop {
            match self.fetch_markets().await {
                Ok(markets) => {
                    if markets.is_empty() {
                        warn!("No active markets found, retrying in 60s");
                        sleep(Duration::from_secs(60)).await;
                        continue;
                    }

                    let max_markets = self.config.markets.min(markets.len());
                    let markets: Vec<MarketInfo> = markets.into_iter().take(max_markets).collect();

                    info!(count = markets.len(), "Fetched active markets");

                    // Group tokens into batches of 10 (Polymarket WS limit)
                    let token_batches: Vec<Vec<MarketInfo>> = markets
                        .chunks(TOKENS_PER_CONNECTION)
                        .map(|c| c.to_vec())
                        .collect();

                    let markets_map: Arc<HashMap<String, MarketInfo>> = Arc::new(
                        markets
                            .into_iter()
                            .map(|m| (m.token_id.clone(), m))
                            .collect(),
                    );

                    // Spawn one connection per batch
                    let mut handles = Vec::new();
                    for batch in token_batches {
                        let token_ids: Vec<String> =
                            batch.iter().map(|m| m.token_id.clone()).collect();
                        let markets_map = Arc::clone(&markets_map);
                        let scorer = Arc::clone(&self.scorer);
                        let wallet_store = Arc::clone(&self.wallet_store);
                        let feature_builder = Arc::clone(&self.feature_builder);
                        let seen_trades = Arc::clone(&self.seen_trades);
                        let price_cache = Arc::clone(&self.price_cache);
                        let pending_evals = Arc::clone(&self.pending_evals);
                        let config = self.config.clone();

                        let handle = tokio::spawn(async move {
                            Self::ws_connection_loop(
                                token_ids,
                                markets_map,
                                scorer,
                                wallet_store,
                                feature_builder,
                                seen_trades,
                                price_cache,
                                pending_evals,
                                config,
                            )
                            .await;
                        });
                        handles.push(handle);
                    }

                    // Wait for market refresh interval, then restart all connections
                    sleep(Duration::from_secs(MARKET_REFRESH_SECS)).await;

                    // Cancel existing connections on next market refresh iteration
                    for h in handles {
                        h.abort();
                    }

                    info!("Refreshing market list");
                }
                Err(e) => {
                    error!(error = %e, "Failed to fetch markets, retrying in 30s");
                    sleep(Duration::from_secs(30)).await;
                }
            }
        }
    }

    async fn fetch_markets(&self) -> Result<Vec<MarketInfo>> {
        let client = reqwest::Client::new();
        let response = client
            .get(GAMMA_API)
            .query(&[("active", "true"), ("limit", "500")])
            .send()
            .await?;

        let markets: Vec<ApiMarket> = response.json().await?;
        let mut result = Vec::new();

        for m in markets {
            let active = m.active.unwrap_or(false);
            let closed = m.closed.unwrap_or(true);
            if !active || closed {
                continue;
            }

            let question = m.question.unwrap_or_default();
            let volume_24h = m.volume24hr.unwrap_or(0.0);
            let end_date_iso = m.end_date_iso;

            // clobTokenIds and outcomes are JSON-encoded strings inside the response
            let token_ids: Vec<String> = m
                .clob_token_ids
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();

            let outcomes: Vec<String> = m
                .outcomes
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();

            for (i, token_id) in token_ids.into_iter().enumerate() {
                let outcome = outcomes.get(i).cloned().unwrap_or_default();
                result.push(MarketInfo {
                    token_id,
                    question: question.clone(),
                    outcome,
                    volume_24h,
                    end_date_iso: end_date_iso.clone(),
                });
            }
        }

        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    async fn ws_connection_loop(
        token_ids: Vec<String>,
        markets_map: Arc<HashMap<String, MarketInfo>>,
        scorer: Arc<Mutex<OnlineSignalScorer>>,
        wallet_store: Arc<Mutex<WalletStore>>,
        feature_builder: Arc<Mutex<FeatureBuilder>>,
        seen_trades: Arc<Mutex<HashSet<String>>>,
        price_cache: Arc<Mutex<HashMap<String, f64>>>,
        pending_evals: Arc<Mutex<Vec<PendingEval>>>,
        config: AppConfig,
    ) {
        let mut backoff_secs: u64 = 1;

        loop {
            match Self::ws_connect_and_listen(
                &token_ids,
                &markets_map,
                &scorer,
                &wallet_store,
                &feature_builder,
                &seen_trades,
                &price_cache,
                &pending_evals,
                &config,
            )
            .await
            {
                Ok(()) => {
                    warn!("WS connection closed cleanly, reconnecting");
                }
                Err(e) => {
                    error!(
                        error = %e,
                        backoff_secs,
                        "WS error, reconnecting after backoff"
                    );
                }
            }

            sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(30);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn ws_connect_and_listen(
        token_ids: &[String],
        markets_map: &Arc<HashMap<String, MarketInfo>>,
        scorer: &Arc<Mutex<OnlineSignalScorer>>,
        wallet_store: &Arc<Mutex<WalletStore>>,
        feature_builder: &Arc<Mutex<FeatureBuilder>>,
        seen_trades: &Arc<Mutex<HashSet<String>>>,
        price_cache: &Arc<Mutex<HashMap<String, f64>>>,
        pending_evals: &Arc<Mutex<Vec<PendingEval>>>,
        config: &AppConfig,
    ) -> Result<()> {
        let (ws_stream, _) = connect_async(WS_URL).await?;
        info!(tokens = token_ids.len(), "WebSocket connected");

        let (mut write, mut read) = ws_stream.split();

        // Send a single subscription message with all token IDs for this batch.
        // Polymarket CLOB WS protocol: { "assets_ids": [...], "type": "market" }
        let subscribe_msg = serde_json::json!({
            "assets_ids": token_ids,
            "type": "market"
        });
        write
            .send(Message::Text(subscribe_msg.to_string().into()))
            .await?;

        info!(tokens = token_ids.len(), "Subscribed to market tokens");

        while let Some(msg_result) = read.next().await {
            let msg = match msg_result {
                Ok(m) => m,
                Err(e) => {
                    error!(error = %e, "WS receive error");
                    return Err(e.into());
                }
            };

            let text = match msg {
                Message::Text(t) => t.to_string(),
                Message::Ping(data) => {
                    if let Err(e) = write.send(Message::Pong(data)).await {
                        error!(error = %e, "Failed to send pong");
                    }
                    continue;
                }
                Message::Close(_) => {
                    warn!("WS close frame received");
                    return Ok(());
                }
                _ => continue,
            };

            // Messages may be arrays or single objects
            let parsed: Value = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(e) => {
                    error!(error = %e, raw = %text, "Failed to parse WS message");
                    continue;
                }
            };

            let messages = if parsed.is_array() {
                parsed
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .collect::<Vec<_>>()
            } else {
                vec![parsed]
            };

            for msg_val in messages {
                if let Err(e) = Self::handle_message(
                    msg_val,
                    markets_map,
                    scorer,
                    wallet_store,
                    feature_builder,
                    seen_trades,
                    price_cache,
                    pending_evals,
                    config,
                )
                .await
                {
                    error!(error = %e, "Error handling WS message");
                }
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_message(
        msg: Value,
        markets_map: &Arc<HashMap<String, MarketInfo>>,
        scorer: &Arc<Mutex<OnlineSignalScorer>>,
        wallet_store: &Arc<Mutex<WalletStore>>,
        feature_builder: &Arc<Mutex<FeatureBuilder>>,
        seen_trades: &Arc<Mutex<HashSet<String>>>,
        price_cache: &Arc<Mutex<HashMap<String, f64>>>,
        pending_evals: &Arc<Mutex<Vec<PendingEval>>>,
        config: &AppConfig,
    ) -> Result<()> {
        let event_type = msg.get("event_type").and_then(|v| v.as_str()).unwrap_or("");

        // Process price_change events — each item in price_changes[] represents a trade
        if event_type == "price_change" {
            let outer_ts = msg
                .get("timestamp")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                / 1000;

            let changes = match msg.get("price_changes").and_then(|v| v.as_array()) {
                Some(c) => c.clone(),
                None => return Ok(()),
            };

            for change in &changes {
                let asset_id = match change.get("asset_id").and_then(|v| v.as_str()) {
                    Some(id) => id.to_string(),
                    None => continue,
                };
                let price: f64 = change
                    .get("price")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let size: f64 = change
                    .get("size")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let side = change
                    .get("side")
                    .and_then(|v| v.as_str())
                    .unwrap_or("BUY")
                    .to_string();
                let hash = change
                    .get("hash")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let best_bid: f64 = change
                    .get("best_bid")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let best_ask: f64 = change
                    .get("best_ask")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);

                // Update price cache and bid/ask
                {
                    let mut pc = price_cache.lock().await;
                    pc.insert(asset_id.clone(), price);
                    // store best_bid and best_ask with suffixed keys for feature builder
                    pc.insert(format!("{asset_id}:bid"), best_bid);
                    pc.insert(format!("{asset_id}:ask"), best_ask);
                }

                // Deduplication
                let trade_id = hash
                    .clone()
                    .unwrap_or_else(|| format!("{asset_id}_{outer_ts}_{price}"));
                {
                    let mut seen = seen_trades.lock().await;
                    if !seen.insert(trade_id) {
                        continue;
                    }
                }

                let market_info = match markets_map.get(&asset_id) {
                    Some(m) => m.clone(),
                    None => continue,
                };

                let trade = Trade {
                    event_type: "price_change".to_string(),
                    market: asset_id.clone(),
                    outcome: Some(market_info.outcome.clone()),
                    price,
                    size,
                    side: side.clone(),
                    timestamp: outer_ts,
                    trader_address: None,
                    id: hash,
                };

                let now_ts = outer_ts;

                // Read bid/ask from price cache (stored with :bid/:ask suffix keys)
                let (bid_val, ask_val) = {
                    let pc = price_cache.lock().await;
                    (
                        pc.get(&format!("{asset_id}:bid")).copied(),
                        pc.get(&format!("{asset_id}:ask")).copied(),
                    )
                };

                // Build features
                let features = {
                    let ws = wallet_store.lock().await;
                    let mut fb = feature_builder.lock().await;
                    fb.build_with_book(&trade, &market_info, &ws, bid_val, ask_val)
                };

                // Score trade
                let score = {
                    let mut sc = scorer.lock().await;
                    sc.score(&trade.market, &features)
                };

                // Emit alert if above threshold
                if score >= config.threshold {
                    let alert = WhaleAlert {
                        trade: trade.clone(),
                        market_question: market_info.question.clone(),
                        outcome: market_info.outcome.clone(),
                        features,
                        score,
                    };

                    emit_alert(&alert);

                    if let Some(url) = &config.discord_url {
                        if let Err(e) = emit_discord(&alert, url).await {
                            error!(error = %e, "Failed to send Discord alert");
                        }
                    }
                }

                // Enqueue deferred eval (trader_address absent from WS feed)
                let _ = (now_ts, pending_evals);
            }

            return Ok(());
        }

        // Also support last_trade_price events if they appear
        if event_type == "last_trade_price" {
            let raw_event: LastTradePriceEvent = match serde_json::from_value(msg) {
                Ok(t) => t,
                Err(e) => {
                    error!(error = %e, "Failed to deserialize last_trade_price event");
                    return Ok(());
                }
            };

            let price = raw_event.price.parse::<f64>().unwrap_or(0.0);
            {
                let mut pc = price_cache.lock().await;
                pc.insert(raw_event.asset_id.clone(), price);
            }

            let mut trade: Trade = raw_event.into();

            let trade_id = trade
                .id
                .clone()
                .unwrap_or_else(|| format!("{}_{}", trade.market, trade.timestamp));
            {
                let mut seen = seen_trades.lock().await;
                if !seen.insert(trade_id) {
                    return Ok(());
                }
            }

            let market_info = match markets_map.get(&trade.market) {
                Some(m) => m.clone(),
                None => return Ok(()),
            };
            trade.outcome = Some(market_info.outcome.clone());

            let features = {
                let ws = wallet_store.lock().await;
                let mut fb = feature_builder.lock().await;
                fb.build(&trade, &market_info, &ws)
            };
            let score = {
                let mut sc = scorer.lock().await;
                sc.score(&trade.market, &features)
            };
            if score >= config.threshold {
                let alert = WhaleAlert {
                    trade: trade.clone(),
                    market_question: market_info.question.clone(),
                    outcome: market_info.outcome.clone(),
                    features,
                    score,
                };
                emit_alert(&alert);
                if let Some(url) = &config.discord_url {
                    if let Err(e) = emit_discord(&alert, url).await {
                        error!(error = %e, "Failed to send Discord alert");
                    }
                }
            }
        }

        Ok(())
    }

    async fn eval_loop(
        pending_evals: Arc<Mutex<Vec<PendingEval>>>,
        wallet_store: Arc<Mutex<WalletStore>>,
        price_cache: Arc<Mutex<HashMap<String, f64>>>,
        db_path: String,
    ) {
        loop {
            sleep(Duration::from_secs(10)).await;

            let now_ts = chrono::Utc::now().timestamp() as u64;

            let ready: Vec<PendingEval> = {
                let mut pe = pending_evals.lock().await;
                let (ready, remaining): (Vec<_>, Vec<_>) =
                    pe.drain(..).partition(|e| e.eval_at <= now_ts);
                *pe = remaining;
                ready
            };

            for eval in ready {
                let current_price = {
                    let pc = price_cache.lock().await;
                    pc.get(&eval.token_id).copied()
                };

                if let Some(price_now) = current_price {
                    let price_delta = (price_now - eval.price_at_trade) * eval.direction_sign;
                    let won = price_delta >= 0.03;
                    let pnl = (price_now - eval.price_at_trade) * eval.size * eval.direction_sign;

                    {
                        let mut ws = wallet_store.lock().await;
                        ws.record_outcome(&eval.trader_address, won, pnl, now_ts);
                        if let Err(e) = ws.persist_wallet(&eval.trader_address) {
                            error!(error = %e, wallet = %eval.trader_address, "Failed to persist wallet to DB");
                        }
                    }
                }
            }

            // Recreate DB schema if needed (idempotent)
            if let Ok(conn) = rusqlite::Connection::open(&db_path) {
                let _ = conn.execute_batch(
                    "CREATE TABLE IF NOT EXISTS wallet_reputation (
                        address TEXT PRIMARY KEY,
                        win_count INTEGER NOT NULL DEFAULT 0,
                        total_trades INTEGER NOT NULL DEFAULT 0,
                        total_pnl REAL NOT NULL DEFAULT 0.0,
                        last_seen INTEGER NOT NULL DEFAULT 0
                    );",
                );
            }
        }
    }
}
