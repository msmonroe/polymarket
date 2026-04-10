use std::collections::HashMap;
use chrono::NaiveDate;
use crate::models::{Trade, MarketInfo, TradeFeatures};
use crate::wallet::WalletStore;

pub struct FeatureBuilder {
    price_cache: HashMap<String, f64>,
    price_velocity: HashMap<String, f64>,
    trade_timestamps: HashMap<String, Vec<u64>>,
    ema_alpha: f64,
}

impl FeatureBuilder {
    pub fn new(ema_alpha: f64) -> Self {
        Self {
            price_cache: HashMap::new(),
            price_velocity: HashMap::new(),
            trade_timestamps: HashMap::new(),
            ema_alpha,
        }
    }

    pub fn build(
        &mut self,
        trade: &Trade,
        market: &MarketInfo,
        wallet_store: &WalletStore,
    ) -> TradeFeatures {
        self.build_with_book(trade, market, wallet_store, None, None)
    }

    pub fn build_with_book(
        &mut self,
        trade: &Trade,
        market: &MarketInfo,
        wallet_store: &WalletStore,
        best_bid: Option<f64>,
        best_ask: Option<f64>,
    ) -> TradeFeatures {
        let notional_usdc = trade.price * trade.size;
        let side_buy = if trade.side.to_uppercase() == "BUY" { 1.0 } else { 0.0 };

        let trade_pct_of_volume = if market.volume_24h > 0.0 {
            notional_usdc / market.volume_24h
        } else {
            0.0
        };

        let price_impact = if let Some(prev_price) = self.price_cache.get(&trade.market) {
            (trade.price - prev_price).abs()
        } else {
            0.0
        };

        // Update price cache after computing impact
        self.price_cache.insert(trade.market.clone(), trade.price);

        // Update EMA price velocity
        let velocity = if let Some(prev_vel) = self.price_velocity.get(&trade.market).copied() {
            self.ema_alpha * price_impact + (1.0 - self.ema_alpha) * prev_vel
        } else {
            0.0
        };
        self.price_velocity.insert(trade.market.clone(), velocity);

        // Trades in the last 5 minutes (300 seconds)
        let timestamps = self.trade_timestamps.entry(trade.market.clone()).or_default();
        timestamps.push(trade.timestamp);
        timestamps.retain(|&ts| trade.timestamp.saturating_sub(ts) <= 300);
        let trades_last_5min = timestamps.len() as f64;

        let time_to_resolution_days = market
            .end_date_iso
            .as_deref()
            .and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
            .map(|end| {
                let now_date = chrono::DateTime::from_timestamp(trade.timestamp as i64, 0)
                    .map(|dt| dt.date_naive())
                    .unwrap_or_else(|| chrono::Utc::now().date_naive());
                (end - now_date).num_days().max(0) as f64
            })
            .unwrap_or(0.0);

        let (trader_win_rate, trader_trade_count) =
            if let Some(addr) = trade.trader_address.as_deref() {
                (
                    wallet_store.get_win_rate(addr),
                    wallet_store.get_trade_count(addr),
                )
            } else {
                (0.5, 0.0)
            };

        // Bid/ask imbalance: (bid_depth - ask_depth) / total — approximated via spread midpoint
        let bid_ask_imbalance = match (best_bid, best_ask) {
            (Some(bid), Some(ask)) if (bid + ask) > 0.0 => (bid - ask) / (bid + ask),
            _ => 0.0,
        };

        TradeFeatures {
            notional_usdc,
            price: trade.price,
            side_buy,
            trade_pct_of_volume,
            price_impact,
            bid_ask_imbalance,
            time_to_resolution_days,
            trades_last_5min,
            price_velocity: velocity,
            trader_win_rate,
            trader_trade_count,
        }
    }
}
