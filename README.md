# Polymarket Whale Monitor

Real-time trading intelligence tool that detects and scores large "informed" trades on the [Polymarket](https://polymarket.com) prediction market platform.

Connects to Polymarket's CLOB WebSocket feed, scores each trade using an online ML composite signal, and emits high-confidence alerts to the console and optionally to Discord.

## Features

- **Real-time WebSocket feed** — persistent connections to `wss://ws-subscriptions-clob.polymarket.com/ws/market`
- **Multi-connection pool** — automatically spawns parallel WS connections in batches of 10 tokens (Polymarket limit)
- **Online ML scoring** — Welford running statistics per market with z-score + price impact + wallet win rate composite
- **Whale alerts** — fires when composite score exceeds configurable threshold (default 0.65)
- **Deduplication** — same trade hash never triggers two alerts per run
- **Market auto-refresh** — fetches active markets from Gamma API on startup and every 30 minutes
- **Exponential backoff reconnect** — 1s → 2s → 4s → 8s → capped at 30s
- **SQLite persistence** — wallet reputation data persisted to `whale.db` (Phase 2)
- **Discord webhook** — optional alert delivery via `--discord-url`

## Requirements

- Rust 1.75+ (`curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`)
- OpenSSL dev headers (`sudo apt install libssl-dev pkg-config` on Debian/Ubuntu)

## Build

```bash
cargo build --release
```

Binary output: `target/release/polymarket-whale-monitor`

## Usage

```bash
# Default — alerts when composite score ≥ 0.65
./target/release/polymarket-whale-monitor

# Lower threshold to see more alerts
./target/release/polymarket-whale-monitor --threshold 0.5

# Monitor more markets (default 50)
./target/release/polymarket-whale-monitor --markets 100

# Send alerts to Discord
./target/release/polymarket-whale-monitor --discord-url https://discord.com/api/webhooks/YOUR_ID/YOUR_TOKEN

# Debug logging
./target/release/polymarket-whale-monitor --log-level debug
```

## CLI Options

| Flag | Type | Default | Description |
|---|---|---|---|
| `--threshold` | f64 | `0.65` | Minimum composite score to emit an alert |
| `--markets` | usize | `50` | Max active markets to monitor |
| `--eval-window` | u64 | `3600` | Seconds after a trade to evaluate win/loss outcome |
| `--db-path` | String | `whale.db` | SQLite file path for wallet reputation persistence |
| `--discord-url` | String | — | Discord webhook URL for alert delivery |
| `--log-level` | String | `info` | Tracing log level: `trace` / `debug` / `info` / `warn` / `error` |

## Alert Output

```
╔══════════════════════════════════════════════════════╗
║  WHALE ALERT  score=0.821
║  Market : Will Trump be re-elected in 2028?
║  Outcome: Yes  Side: BUY  Price: 0.6200  Notional: $24500
║  Trader : unknown
╚══════════════════════════════════════════════════════╝
```

## Scoring Model

Each trade is scored on a 0.0–1.0 composite scale:

```
composite = 0.40 × z_score_norm + 0.35 × price_impact_norm + 0.25 × trader_win_rate
```

| Component | Description |
|---|---|
| `z_score_norm` | Notional z-score vs running market avg, clamped `[0, 5]` ÷ 5. Returns 0 for first 9 samples (cold-start guard). |
| `price_impact_norm` | `abs(price_delta) / 0.05`, clamped `[0, 1]`. 5% price move = max score. |
| `trader_win_rate` | Historical win rate from wallet reputation store. Defaults to `0.5` when unknown. |

### Feature Vector

| Field | Description |
|---|---|
| `notional_usdc` | `price × size` — true dollar exposure |
| `price` | Raw price (0.0–1.0 implied probability) |
| `side_buy` | 1.0 if BUY, 0.0 if SELL |
| `trade_pct_of_volume` | Notional as fraction of 24h market volume |
| `price_impact` | Absolute price change vs prior trade |
| `bid_ask_imbalance` | `(best_bid - best_ask) / (best_bid + best_ask)` |
| `time_to_resolution_days` | Days until market resolves |
| `trades_last_5min` | Burst counter — trades in the last 5 minutes |
| `price_velocity` | EMA rate of price change (alpha = 0.1) |
| `trader_win_rate` | From wallet reputation store |
| `trader_trade_count` | Total trades seen for this wallet |

## Architecture

```
Gamma API (startup + 30min refresh)
        │
        ▼
  Market List (token_ids)
        │  batch of 10 per connection
        ▼
  WS Connection Pool ──────────────────────────────┐
        │                                           │
  price_change events                     price cache (bid/ask)
        │
        ▼
  TradeParser (LastTradePriceEvent → Trade)
        │
        ▼
  FeatureBuilder (price impact, EMA velocity, burst counter)
        │
        ▼
  OnlineSignalScorer (Welford stats, z-score, composite)
        │
        ▼
  AlertEmitter ──► stdout
                └──► Discord webhook (optional)
```

## Module Structure

| File | Responsibility |
|---|---|
| `src/main.rs` | CLI parsing, tokio runtime initialisation |
| `src/config.rs` | `AppConfig` — all CLI flags via `clap` |
| `src/models.rs` | `Trade`, `LastTradePriceEvent`, `ApiMarket`, `TradeFeatures`, `WhaleAlert` |
| `src/ws.rs` | WS connection pool, reconnect loop, message dispatch, deferred eval queue |
| `src/features.rs` | `FeatureBuilder` — builds `TradeFeatures` from raw trade + market context |
| `src/scorer.rs` | `OnlineSignalScorer` — Welford online stats and composite score |
| `src/alerts.rs` | Console and Discord webhook alert emission |
| `src/wallet.rs` | `WalletStore` + `WalletReputation` — win rate tracking and SQLite persistence |

## Dependencies

| Crate | Purpose |
|---|---|
| `tokio` | Async runtime |
| `tokio-tungstenite` | WebSocket client |
| `futures-util` | Stream utilities |
| `reqwest` | Gamma API market bootstrap |
| `serde` / `serde_json` | JSON serialisation |
| `clap` | CLI argument parsing |
| `tracing` / `tracing-subscriber` | Structured logging |
| `chrono` | Date parsing for market resolution times |
| `rusqlite` | SQLite wallet reputation persistence |
| `anyhow` | Error propagation |

## Notes

- `trader_address` is not present in Polymarket WebSocket events. Wallet win-rate scoring defaults to `0.5` universally until Phase 2 enrichment is added.
- The z-score component returns `0.0` for the first 9 trades per market token (cold-start guard). Score will rise as the running distribution builds up.
- This tool covers **read-only monitoring only** — no order placement.

---

*Vektas IT Solutions — Polymarket Whale Monitor v0.1.0 — April 2026*
