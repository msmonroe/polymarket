use std::collections::HashMap;
use anyhow::Result;
use rusqlite::{Connection, params};

#[derive(Debug, Clone)]
pub struct WalletReputation {
    pub address: String,
    pub win_count: u64,
    pub total_trades: u64,
    pub total_pnl: f64,
    pub last_seen: u64,
}

impl WalletReputation {
    pub fn new(address: String) -> Self {
        Self {
            address,
            win_count: 0,
            total_trades: 0,
            total_pnl: 0.0,
            last_seen: 0,
        }
    }

    pub fn win_rate(&self) -> f64 {
        if self.total_trades == 0 {
            return 0.5;
        }
        self.win_count as f64 / self.total_trades as f64
    }
}

pub struct WalletStore {
    pub reputations: HashMap<String, WalletReputation>,
    db_path: String,
}

impl WalletStore {
    pub fn new(db_path: String) -> Self {
        Self {
            reputations: HashMap::new(),
            db_path,
        }
    }

    pub fn get_win_rate(&self, address: &str) -> f64 {
        self.reputations
            .get(address)
            .map(|r| r.win_rate())
            .unwrap_or(0.5)
    }

    pub fn get_trade_count(&self, address: &str) -> f64 {
        self.reputations
            .get(address)
            .map(|r| r.total_trades as f64)
            .unwrap_or(0.0)
    }

    pub fn record_outcome(&mut self, address: &str, won: bool, pnl: f64, now_ts: u64) {
        let rep = self
            .reputations
            .entry(address.to_string())
            .or_insert_with(|| WalletReputation::new(address.to_string()));
        if won {
            rep.win_count += 1;
        }
        rep.total_pnl += pnl;
        rep.last_seen = now_ts;
    }

    pub fn load_from_db(&mut self) -> Result<()> {
        let conn = Connection::open(&self.db_path)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS wallet_reputation (
                address TEXT PRIMARY KEY,
                win_count INTEGER NOT NULL DEFAULT 0,
                total_trades INTEGER NOT NULL DEFAULT 0,
                total_pnl REAL NOT NULL DEFAULT 0.0,
                last_seen INTEGER NOT NULL DEFAULT 0
            );",
        )?;

        let mut stmt = conn.prepare(
            "SELECT address, win_count, total_trades, total_pnl, last_seen FROM wallet_reputation",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(WalletReputation {
                address: row.get(0)?,
                win_count: row.get(1)?,
                total_trades: row.get(2)?,
                total_pnl: row.get(3)?,
                last_seen: row.get(4)?,
            })
        })?;

        for row in rows {
            let rep = row?;
            self.reputations.insert(rep.address.clone(), rep);
        }
        Ok(())
    }

    pub fn persist_wallet(&self, address: &str) -> Result<()> {
        let Some(rep) = self.reputations.get(address) else {
            return Ok(());
        };
        let conn = Connection::open(&self.db_path)?;
        conn.execute(
            "INSERT INTO wallet_reputation (address, win_count, total_trades, total_pnl, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(address) DO UPDATE SET
               win_count = excluded.win_count,
               total_trades = excluded.total_trades,
               total_pnl = excluded.total_pnl,
               last_seen = excluded.last_seen",
            params![
                rep.address,
                rep.win_count,
                rep.total_trades,
                rep.total_pnl,
                rep.last_seen
            ],
        )?;
        Ok(())
    }
}
