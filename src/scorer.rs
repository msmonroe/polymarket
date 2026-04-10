use std::collections::HashMap;
use crate::models::TradeFeatures;

/// Welford online algorithm state per market token
#[derive(Debug, Default)]
struct WelfordStats {
    count: u64,
    mean: f64,
    m2: f64,
}

impl WelfordStats {
    fn update(&mut self, value: f64) {
        self.count += 1;
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        let delta2 = value - self.mean;
        self.m2 += delta * delta2;
    }

    fn variance(&self) -> f64 {
        if self.count < 2 {
            return 0.0;
        }
        self.m2 / (self.count - 1) as f64
    }

    fn std_dev(&self) -> f64 {
        self.variance().sqrt()
    }

    fn z_score(&self, value: f64) -> f64 {
        let sd = self.std_dev();
        if sd == 0.0 || self.count < 10 {
            return 0.0;
        }
        (value - self.mean) / sd
    }
}

pub struct OnlineSignalScorer {
    stats: HashMap<String, WelfordStats>,
}

impl OnlineSignalScorer {
    pub fn new() -> Self {
        Self {
            stats: HashMap::new(),
        }
    }

    pub fn score(&mut self, token_id: &str, features: &TradeFeatures) -> f64 {
        let stats = self.stats.entry(token_id.to_string()).or_default();

        // Update running stats with current notional
        stats.update(features.notional_usdc);

        // z_score_norm: clamped to [0, 5] then divided by 5
        let raw_z = stats.z_score(features.notional_usdc).max(0.0);
        let z_score_norm = (raw_z.min(5.0)) / 5.0;

        // price_impact_norm: clamped to [0, 1], 5% = max
        let price_impact_norm = (features.price_impact / 0.05).clamp(0.0, 1.0);

        // trader_win_rate: already 0.0–1.0
        let trader_win_rate = features.trader_win_rate;

        0.40 * z_score_norm + 0.35 * price_impact_norm + 0.25 * trader_win_rate
    }
}

impl Default for OnlineSignalScorer {
    fn default() -> Self {
        Self::new()
    }
}
